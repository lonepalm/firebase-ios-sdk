/*
 * Copyright 2018 Google
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "Firestore/core/src/remote/watch_stream.h"

#include <utility>
#include <algorithm>
#include <cstring>
#include <map>
#include "Firestore/core/src/local/target_data.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"

#include "Firestore/core/src/model/mutation.h"
#include "Firestore/core/src/nanopb/message.h"
#include "Firestore/core/src/nanopb/reader.h"
#include "Firestore/core/src/remote/grpc_nanopb.h"
#include "Firestore/core/src/util/hard_assert.h"
#include "Firestore/core/src/util/log.h"
#include "Firestore/core/src/util/status.h"

namespace firebase {
namespace firestore {
namespace remote {

using credentials::AuthCredentialsProvider;
using credentials::AuthToken;
using local::TargetData;
using model::TargetId;
using remote::ByteBufferReader;
using util::AsyncQueue;
using util::Status;
using util::TimerId;

struct WatchStream::Diagnostics {
  struct Target {
    double sent_at;
    bool acknowledged = false;
    bool current = false;
  };
  uint64_t generation;
  uint64_t stream_id = NextDiagnosticID();
  int attempt = 0;
  const char* phase = "existing_stream";
  double started_at = 0;
  double backoff_at = 0;
  double last_response_at = 0;
  double timer_due_at = 0;
  double window_at = 0;
  int window_events = 0;
  int suppressed_events = 0;
  int responses = 0;
  int pending_count = 0;
  int consistent_snapshots = 0;
  int responses_since_snapshot = 0;
  double last_snapshot_at = 0;
  // CURRENT does not itself release snapshots; a global read_time does.
  bool awaiting_snapshot = false;
  int last_error = 0;
  bool target_tracking_complete = false;
  std::map<TargetId, Target> targets;
  // Mirrors WatchChangeAggregator pending add/remove ack counts per target ID
  // so stale replies from a detached listen cannot acknowledge a replacement.
  std::map<TargetId, int> pending_acks;
};

WatchStream::~WatchStream() { diagnostic_timer_.Cancel(); }

WatchStream::Diagnostics* WatchStream::GetDiagnostics() {
  const auto generation = DiagnosticGeneration();
  if (!generation) {
    if (diagnostics_) {
      diagnostic_timer_.Cancel();
      diagnostics_.reset();
    }
    return nullptr;  // No clocks, allocation, target tracking or timers.
  }
  if (!diagnostics_ || diagnostics_->generation != generation) {
    diagnostic_timer_.Cancel();
    // Only preserve pending_acks across a direct handler replacement (+2);
    // a disable/re-enable gap (+4 or more) may have missed wire replies.
    std::map<TargetId, int> pending_acks;
    if (diagnostics_ && diagnostics_->generation + 2 == generation) {
      pending_acks = std::move(diagnostics_->pending_acks);
    }
    diagnostics_.reset(new Diagnostics{});
    diagnostics_->generation = generation;
    diagnostics_->pending_acks = std::move(pending_acks);
  }
  return diagnostics_.get();
}

void WatchStream::ScheduleDiagnostic() {
  if (diagnostic_timer_) return;
  auto* d = GetDiagnostics();
  if (!d) return;
  const bool pending = d->pending_count > 0 || d->awaiting_snapshot;
  if (!pending && std::strcmp(d->phase, "start") != 0 &&
      std::strcmp(d->phase, "credentials_ready") != 0 &&
      std::strcmp(d->phase, "backoff") != 0) return;
  const auto generation = d->generation;
  d->timer_due_at = DiagnosticNow() + 10;
  std::weak_ptr<Stream> weak_this = shared_from_this();
  diagnostic_timer_ = worker_queue_->EnqueueAfterDelay(
      std::chrono::seconds(10), TimerId::ListenStreamDiagnostic, [weak_this, generation] {
        auto stream = weak_this.lock();
        if (!stream) return;
        auto* self = static_cast<WatchStream*>(stream.get());
        self->diagnostic_timer_ = {};
        if (generation != DiagnosticGeneration()) return;
        self->RecordStreamDiagnostic("progress");
      });
}

void WatchStream::RecordStreamDiagnostic(const char* stage, int error_code) {
  auto* d = GetDiagnostics();
  if (!d) return;
  const double now = DiagnosticNow();
  const double backoff_ms = d->backoff_at ? (now - d->backoff_at) * 1000 : 0;
  if (std::strcmp(stage, "start") == 0) {
    d->backoff_at = 0;
    d->started_at = now;
    ++d->attempt;
    d->responses = 0;
    d->last_response_at = 0;
    d->consistent_snapshots = 0;
    d->responses_since_snapshot = 0;
    d->last_snapshot_at = 0;
    d->awaiting_snapshot = false;
    d->targets.clear();
    d->pending_acks.clear();
    d->pending_count = 0;
    d->target_tracking_complete = true;
  }
  if (std::strcmp(stage, "backoff") == 0) d->backoff_at = now;
  if (std::strcmp(stage, "backoff_cancelled") == 0) d->backoff_at = 0;
  if (std::strcmp(stage, "close") == 0) d->last_error = error_code;
  if (std::strcmp(stage, "progress") != 0 && std::strcmp(stage, "first_response") != 0 &&
      std::strcmp(stage, "targets_current") != 0 &&
      std::strcmp(stage, "consistent_snapshot") != 0) d->phase = stage;

  int pending = 0, unacknowledged = 0;
  double oldest = 0;
  for (const auto& entry : d->targets) {
    const auto& target = entry.second;
    if (!target.acknowledged) ++unacknowledged;
    if (!target.current) { ++pending; oldest = std::max(oldest, now - target.sent_at); }
  }
  // Bounded lifecycle volume even during a rapid reconnect loop; progress is one event / 10 s.
  if (now - d->window_at >= 10) { d->window_at = now; d->window_events = 0; }
  if (d->window_events++ < 20) {
    const auto* transport = grpc_stream_ ? grpc_stream_->buffered_writer_.GetDiagnostics() : nullptr;
    // -1 means the transport predates this diagnostic session (or does not yet
    // exist), not that it has an empty queue. No partial transport collection.
    const internal::BufferedWriter::Diagnostics empty{};
    const auto& t = transport ? *transport : empty;
    EmitDiagnostic(d->generation, "stream", stage, {
      {"schema_version", 3},
      {"stream_id", static_cast<double>(d->stream_id)}, {"attempt", double(d->attempt)},
      {"error_code", double(error_code)}, {"last_close_error_code", double(d->last_error)},
      {"stream_open", IsOpen()}, {"stream_started", IsStarted()},
      {"waiting_for_credentials", std::strcmp(d->phase, "start") == 0},
      {"waiting_for_stream_open", std::strcmp(d->phase, "credentials_ready") == 0},
      {"in_backoff", std::strcmp(d->phase, "backoff") == 0},
      {"attempt_age_ms", d->started_at ? (now - d->started_at) * 1000 : -1},
      {"backoff_elapsed_ms", backoff_ms}, {"response_count", double(d->responses)},
      {"last_response_age_ms", d->last_response_at ? (now - d->last_response_at) * 1000 : -1},
      {"observed_targets", double(d->targets.size())}, {"pending_current_targets", double(pending)},
      {"unacknowledged_targets", double(unacknowledged)}, {"oldest_pending_target_ms", oldest * 1000},
      {"target_tracking_complete", d->target_tracking_complete},
      {"consistent_snapshot_count", double(d->consistent_snapshots)},
      {"responses_since_consistent_snapshot", double(d->responses_since_snapshot)},
      {"last_consistent_snapshot_age_ms", d->last_snapshot_at ? (now - d->last_snapshot_at) * 1000 : -1},
      {"awaiting_consistent_snapshot", d->awaiting_snapshot},
      {"grpc_tracking_complete", transport != nullptr},
      {"grpc_writes_enqueued", transport ? double(t.enqueued) : -1},
      {"grpc_writes_started", transport ? double(t.started) : -1},
      {"grpc_writes_completed", transport ? double(t.completed) : -1},
      {"grpc_queued_writes", transport ? double(t.enqueued - t.started) : -1},
      {"grpc_write_in_flight", transport ? double(t.started - t.completed) : -1},
      {"grpc_write_age_ms", transport && t.active_at ? (now - t.active_at) * 1000 : -1},
      {"grpc_busy_age_ms", transport && t.busy_at ? (now - t.busy_at) * 1000 : -1},
      {"grpc_last_write_completed_age_ms", transport && t.last_completed_at ? (now - t.last_completed_at) * 1000 : -1},
      {"grpc_last_write_ms", transport ? t.last_write_ms : -1},
      {"grpc_max_write_ms", transport ? t.max_write_ms : -1},
      {"grpc_max_queued_writes", transport ? double(t.max_queued) : -1},
      {"timer_lateness_ms", std::strcmp(stage, "progress") == 0 ? std::max(0.0, now - d->timer_due_at) * 1000 : 0},
      {"suppressed_events", double(d->suppressed_events)}
    });
    d->suppressed_events = 0;
  } else { ++d->suppressed_events; }
  if (std::strcmp(stage, "close") == 0 || std::strcmp(stage, "backoff_cancelled") == 0 ||
      (IsOpen() && pending == 0 && !d->awaiting_snapshot)) diagnostic_timer_.Cancel();
  if (std::strcmp(stage, "close") != 0 && std::strcmp(stage, "backoff_cancelled") != 0)
    ScheduleDiagnostic();
}

WatchStream::WatchStream(
    const std::shared_ptr<AsyncQueue>& async_queue,
    std::shared_ptr<credentials::AuthCredentialsProvider>
        auth_credentials_provider,
    std::shared_ptr<credentials::AppCheckCredentialsProvider>
        app_check_credentials_provider,
    Serializer serializer,
    GrpcConnection* grpc_connection,
    WatchStreamCallback* callback)
    : Stream{async_queue,
             std::move(auth_credentials_provider),
             std::move(app_check_credentials_provider),
             grpc_connection,
             TimerId::ListenStreamConnectionBackoff,
             TimerId::ListenStreamIdle,
             TimerId::HealthCheckTimeout},
      watch_serializer_{std::move(serializer)},
      callback_{NOT_NULL(callback)} {
}

void WatchStream::RecordWatchRequest(TargetId target_id) {
  if (auto* d = GetDiagnostics()) {
    ++d->pending_acks[target_id];
    auto it = d->targets.find(target_id);
    if (it == d->targets.end() || it->second.current) ++d->pending_count;
    d->targets[target_id] = {DiagnosticNow(), false, false};
    d->awaiting_snapshot = true;
    ScheduleDiagnostic();
  }
}

void WatchStream::WatchQuery(const TargetData& query) {
  EnsureOnQueue();

  RecordWatchRequest(query.target_id());
  auto request = watch_serializer_.EncodeWatchRequest(query);
  LOG_DEBUG("%s watch: %s", GetDebugDescription(), request.ToString());
  Write(MakeByteBuffer(request));
}

void WatchStream::RecordUnwatchRequest(TargetId target_id) {
  if (auto* d = GetDiagnostics()) {
    ++d->pending_acks[target_id];
    auto it = d->targets.find(target_id);
    if (it != d->targets.end()) {
      if (!it->second.current) --d->pending_count;
      d->targets.erase(it);
    }
    if (d->targets.empty()) d->awaiting_snapshot = false;
    if (!d->pending_count && !d->awaiting_snapshot) diagnostic_timer_.Cancel();
  }
}

void WatchStream::UnwatchTargetId(TargetId target_id) {
  EnsureOnQueue();

  RecordUnwatchRequest(target_id);
  auto request = watch_serializer_.EncodeUnwatchRequest(target_id);

  LOG_DEBUG("%s unwatch: %s", GetDebugDescription(), request.ToString());
  Write(MakeByteBuffer(request));
}

std::unique_ptr<GrpcStream> WatchStream::CreateGrpcStream(
    GrpcConnection* grpc_connection,
    const AuthToken& auth_token,
    const std::string& app_check_token) {
  auto stream = grpc_connection->CreateStream("/google.firestore.v1.Firestore/Listen",
                                              auth_token, app_check_token, this);
  const auto generation = DiagnosticGeneration();
  if (generation) stream->buffered_writer_.EnableDiagnostics(generation);
  return stream;
}

void WatchStream::TearDown(GrpcStream* grpc_stream) {
  grpc_stream->FinishImmediately();
}

void WatchStream::NotifyStreamOpen() {
  callback_->OnWatchStreamOpen();
}

Status WatchStream::NotifyStreamResponse(const grpc::ByteBuffer& message) {
  ByteBufferReader reader{message};
  auto response = watch_serializer_.ParseResponse(&reader);
  if (!reader.ok()) {
    return reader.status();
  }

  LOG_DEBUG("%s response: %s", GetDebugDescription(), response.ToString());

  // A successful response means the stream is healthy.
  backoff_.Reset();

  auto watch_change = watch_serializer_.DecodeWatchChange(&reader, *response);
  auto version = watch_serializer_.DecodeSnapshotVersion(&reader, *response);
  if (!reader.ok()) {
    return reader.status();
  }

  RecordWatchResponse(*watch_change, version);
  callback_->OnWatchStreamChange(*watch_change, version);

  return Status::OK();
}

void WatchStream::RecordWatchResponse(const WatchChange& watch_change,
                                      const model::SnapshotVersion& version) {
  if (auto* d = GetDiagnostics()) {
    const double now = DiagnosticNow();
    ++d->responses;
    d->last_response_at = now;
    ++d->responses_since_snapshot;
    // Also detect established listeners receiving changes without a subsequent
    // consistent snapshot. Payloads and document paths are never recorded.
    if (watch_change.type() != WatchChange::Type::TargetChange)
      d->awaiting_snapshot = true;
    bool became_current = false;
    if (watch_change.type() == WatchChange::Type::TargetChange) {
      const auto& change = static_cast<const WatchTargetChange&>(watch_change);
      auto consume_pending_ack = [&](TargetId id) {
        auto it = d->pending_acks.find(id);
        if (it == d->pending_acks.end()) return true;
        if (--it->second <= 0) {
          d->pending_acks.erase(it);
          return true;
        }
        return false;
      };
      auto update = [&](Diagnostics::Target& target) {
        switch (change.state()) {
          case WatchTargetChangeState::Added: target.acknowledged = true; break;
          case WatchTargetChangeState::Current:
            if (!target.acknowledged) break;
            d->awaiting_snapshot = true;
            if (!target.current) { --d->pending_count; became_current = true; }
            target.current = true; break;
          case WatchTargetChangeState::Reset:
            if (!target.acknowledged) break;
            d->awaiting_snapshot = true;
            if (target.current) ++d->pending_count;
            target.current = false; target.sent_at = now; break;
          default: break;
        }
      };
      if (change.target_ids().empty()) {
        if (change.state() == WatchTargetChangeState::Removed && !change.cause().ok()) {
          d->targets.clear(); d->pending_acks.clear();
          d->pending_count = 0; d->awaiting_snapshot = false;
        } else {
          for (auto& entry : d->targets) {
            if (change.state() == WatchTargetChangeState::Added &&
                d->pending_acks.count(entry.first) > 0) {
              continue;
            }
            if (!entry.second.acknowledged &&
                (change.state() == WatchTargetChangeState::Current ||
                 change.state() == WatchTargetChangeState::Reset)) {
              continue;
            }
            update(entry.second);
          }
        }
      } else {
        for (auto id : change.target_ids()) {
          const bool ack_complete =
              (change.state() == WatchTargetChangeState::Added ||
               change.state() == WatchTargetChangeState::Removed)
                  ? consume_pending_ack(id)
                  : true;
          auto it = d->targets.find(id);
          if (it == d->targets.end()) continue;
          // A successful remove may acknowledge an earlier unwatch of a target
          // that has already been re-added (e.g. an existence-filter reset).
          if (change.state() == WatchTargetChangeState::Removed && !change.cause().ok()) {
            d->pending_acks.erase(id);
            if (!it->second.current) --d->pending_count;
            d->targets.erase(it);
            if (d->targets.empty()) d->awaiting_snapshot = false;
          } else if (change.state() == WatchTargetChangeState::Added) {
            if (ack_complete) update(it->second);
          } else {
            update(it->second);
          }
        }
      }
    }
    // DecodeSnapshotVersion only returns a version for a global read_time,
    // the protocol boundary RemoteStore uses to raise a consistent snapshot.
    const bool snapshot = version != model::SnapshotVersion::None();
    const bool finished_snapshot_wait = snapshot && d->awaiting_snapshot && d->pending_count == 0;
    if (snapshot) {
      ++d->consistent_snapshots;
      d->last_snapshot_at = now;
      d->responses_since_snapshot = 0;
      d->awaiting_snapshot = false;
    }
    const uint64_t expected_generation = d->generation;
    const bool first_response = d->responses == 1;
    const bool reached_targets_current =
        became_current && d->pending_count == 0;
    const bool reached_consistent_snapshot =
        snapshot && (d->consistent_snapshots == 1 || finished_snapshot_wait);
    if (first_response && DiagnosticGeneration() == expected_generation) {
      RecordStreamDiagnostic("first_response");
    }
    if (reached_targets_current &&
        DiagnosticGeneration() == expected_generation) {
      RecordStreamDiagnostic("targets_current");
    }
    if (reached_consistent_snapshot &&
        DiagnosticGeneration() == expected_generation) {
      RecordStreamDiagnostic("consistent_snapshot");
    }
    ScheduleDiagnostic();
  }
}

void WatchStream::NotifyStreamClose(const Status& status) {
  callback_->OnWatchStreamClose(status);
}

}  // namespace remote
}  // namespace firestore
}  // namespace firebase
