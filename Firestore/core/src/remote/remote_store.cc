/*
 * Copyright 2019 Google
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

#include "Firestore/core/src/remote/remote_store.h"

#include <algorithm>
#include <functional>
#include <string>
#include <utility>

#include "Firestore/core/src/core/transaction.h"
#include "Firestore/core/src/local/local_store.h"
#include "Firestore/core/src/local/target_data.h"
#include "Firestore/core/src/model/mutation_batch.h"
#include "Firestore/core/src/model/mutation_batch_result.h"
#include "Firestore/core/src/nanopb/nanopb_util.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/src/util/error_apple.h"
#include "Firestore/core/src/util/hard_assert.h"
#include "Firestore/core/src/util/log.h"
#include "Firestore/core/src/util/to_string.h"
#include "absl/memory/memory.h"

namespace firebase {
namespace firestore {
namespace remote {

using core::Transaction;
using local::LocalStore;
using local::QueryPurpose;
using local::TargetData;
using model::AggregateField;
using model::BatchId;
using model::DocumentKeySet;
using model::kBatchIdUnknown;
using model::MutationBatch;
using model::MutationBatchResult;
using model::MutationResult;
using model::OnlineState;
using model::SnapshotVersion;
using model::TargetId;
using nanopb::ByteString;
using util::AsyncQueue;
using util::Status;

/**
 * The maximum number of pending writes to allow.
 * TODO(b/35853402): Negotiate this value with the backend.
 */
constexpr int kMaxPendingWrites = 10;

namespace {

constexpr size_t kMaxDocumentsBeforeWaitingQuery = 4;

std::string TargetTrackingPath(const core::TargetOrPipeline& target_or_pipeline,
                               bool* is_document_out) {
  if (target_or_pipeline.IsPipeline()) {
    if (is_document_out) *is_document_out = false;
    return "__pipeline__";
  }
  const core::Target& target = target_or_pipeline.target();
  if (is_document_out) *is_document_out = target.IsDocumentQuery();
  if (target.collection_group()) {
    return "/[collection-group]/" + *target.collection_group();
  }
  return target.path().CanonicalString();
}

}  // namespace

RemoteStore::RemoteStore(
    LocalStore* local_store,
    std::shared_ptr<Datastore> datastore,
    const std::shared_ptr<util::AsyncQueue>& worker_queue,
    ConnectivityMonitor* connectivity_monitor,
    std::function<void(model::OnlineState)> online_state_handler)
    : local_store_{local_store},
      datastore_{std::move(datastore)},
      online_state_tracker_{worker_queue, std::move(online_state_handler)},
      connectivity_monitor_{NOT_NULL(connectivity_monitor)},
      watch_target_pacing_enabled_{WatchTargetPacingEnabled()} {
  datastore_->Start();

  // Create streams (but note they're not started yet)
  watch_stream_ = datastore_->CreateWatchStream(this);
  write_stream_ = datastore_->CreateWriteStream(this);
}

void RemoteStore::Start() {
  // For now, all setup is handled by `EnableNetwork`. We might expand on this
  // in the future.
  EnableNetwork();

  connectivity_monitor_->AddCallback(
      [this](ConnectivityMonitor::NetworkStatus network_status) {
        if (network_status == ConnectivityMonitor::NetworkStatus::Unavailable) {
          LOG_DEBUG(
              "RemoteStore %x ignoring connectivity callback for unavailable "
              "network",
              this);
          return;
        }

        if (CanUseNetwork()) {
          LOG_DEBUG("RemoteStore %x restarting streams as connectivity changed",
                    this);
          RestartNetwork();
        }
      });
}

void RemoteStore::EnableNetwork() {
  is_network_enabled_ = true;

  if (CanUseNetwork()) {
    // Load any saved stream token from persistent storage
    write_stream_->set_last_stream_token(local_store_->GetLastStreamToken());

    if (ShouldStartWatchStream()) {
      StartWatchStream();
    } else {
      online_state_tracker_.UpdateState(OnlineState::Unknown);
    }

    // This will start the write stream if necessary.
    FillWritePipeline();
  }
}

void RemoteStore::DisableNetwork() {
  is_network_enabled_ = false;
  DisableNetworkInternal();

  // Set the OnlineState to Offline so get()s return from cache, etc.
  online_state_tracker_.UpdateState(OnlineState::Offline);
}

void RemoteStore::DisableNetworkInternal() {
  watch_stream_->Stop();
  write_stream_->Stop();

  if (!write_pipeline_.empty()) {
    LOG_DEBUG("Stopping write stream with %s pending writes",
              write_pipeline_.size());
    write_pipeline_.clear();
  }

  CleanUpWatchStreamState();
}

void RemoteStore::Shutdown() {
  LOG_DEBUG("RemoteStore %x shutting down", this);
  is_network_enabled_ = false;
  DisableNetworkInternal();

  // Set the `OnlineState` to `Unknown` (rather than `Offline`) to avoid
  // potentially triggering spurious listener events with cached data, etc.
  online_state_tracker_.UpdateState(OnlineState::Unknown);

  datastore_->Shutdown();
}

// Watch Stream

void RemoteStore::Listen(TargetData target_data) {
  TargetId target_key = target_data.target_id();
  if (listen_targets_.find(target_key) != listen_targets_.end()) {
    return;
  }

  // Mark this as something the client is currently listening for.
  listen_targets_[target_key] = std::move(target_data);
  if (watch_target_pacing_enabled_) {
    watch_listen_order_[target_key] = ++next_watch_listen_order_;
  }
  if (IsCurrentListenOneShot()) {
    one_shot_watch_targets_.insert(target_key);
  }

  if (ShouldStartWatchStream()) {
    // The listen will be sent in `OnWatchStreamOpen`
    StartWatchStream();
  } else if (watch_stream_->IsOpen()) {
    if (!watch_target_pacing_enabled_) {
      SendWatchRequest(listen_targets_[target_key]);
    } else {
      // Cancel any armed idle-shutdown timer immediately, even if this target
      // must wait behind the pacing budget before WatchQuery() is written.
      watch_stream_->CancelIdleCheck();
      EnqueueWatchTarget(target_key);
    }
  }
}

void RemoteStore::StopListening(TargetId target_id) {
  auto found = listen_targets_.find(target_id);
  HARD_ASSERT(found != listen_targets_.end(),
              "StopListening: target not currently watched: %s", target_id);
  const bool was_document =
      !found->second.target_or_pipeline().IsPipeline() &&
      found->second.target_or_pipeline().target().IsDocumentQuery();
  listen_targets_.erase(found);

  if (!watch_target_is_cold_.empty()) {
    watch_target_is_cold_.erase(target_id);
    watch_target_received_doc_.erase(target_id);
    watch_targets_awaiting_current_.erase(target_id);
  }
  watch_target_resumes_.erase(target_id);
  const bool was_one_shot = one_shot_watch_targets_.erase(target_id) > 0;

  if (!watch_target_pacing_enabled_) {
    // The watch stream might not be started if we're in a disconnected state.
    if (watch_stream_->IsOpen()) {
      retired_watch_attribution_[target_id].push_back(
          {was_one_shot, was_document});
      SendUnwatchRequest(target_id);
    }
  } else {
    watch_listen_order_.erase(target_id);
    document_watch_targets_.Erase(target_id);
    high_priority_watch_targets_.Erase(target_id);
    reconnect_watch_targets_.Erase(target_id);
    deferred_reattach_targets_.erase(target_id);
    watch_purpose_overrides_.erase(target_id);
    const bool was_sent = sent_watch_targets_.erase(target_id) > 0;
    acknowledged_watch_targets_.erase(target_id);

    // The watch stream might not be started if we're in a disconnected state.
    // Pace removals for established targets through the background lane so a
    // burst of detaches cannot exhaust the pacing budget and starve foreground
    // listens; targets already in-flight reuse their existing slot immediately.
    if (watch_stream_->IsOpen()) {
      if (was_sent) {
        retired_watch_attribution_[target_id].push_back(
            {was_one_shot, was_document});
        EnqueueUnwatchTarget(target_id);
      }
    } else {
      unwatch_watch_targets_.Erase(target_id);
      in_flight_watch_targets_.erase(target_id);
      in_flight_high_priority_targets_.erase(target_id);
      in_flight_reconnect_targets_.erase(target_id);
      pending_unwatch_counts_.erase(target_id);
    }
  }
  if (listen_targets_.empty()) {
    if (watch_stream_->IsOpen()) {
      watch_stream_->MarkIdle();
    } else if (CanUseNetwork()) {
      // Revert to `OnlineState::Unknown` if the watch stream is not open and we
      // have no listeners, since without any listens to send we cannot confirm
      // if the stream is healthy and upgrade to `OnlineState::Online`.
      online_state_tracker_.UpdateState(OnlineState::Unknown);
    }
  }
}

void RemoteStore::ClearTargetOneShot(TargetId target_id) {
  one_shot_watch_targets_.erase(target_id);
}

void RemoteStore::SendWatchRequest(const TargetData& target_data) {
  // We need to increment the expected number of pending responses we're due
  // from watch so we wait for the ack to process any messages from this target.
  watch_change_aggregator_->RecordPendingTargetRequest(target_data.target_id());

  const TargetId target_id = target_data.target_id();
  const bool has_resume_token = !target_data.resume_token().empty();
  const bool tracking = ReadTrackingEnabled();
  const bool is_resumed =
      has_resume_token ||
      target_data.snapshot_version() > SnapshotVersion::None();
  const bool is_limit =
      !target_data.target_or_pipeline().IsPipeline() &&
      target_data.target_or_pipeline().target().HasLimit();
  DocumentKeySet remote_keys =
      (has_resume_token || (tracking && is_resumed && is_limit))
          ? GetRemoteKeysForTarget(target_id)
          : DocumentKeySet{};
  const int32_t expected_count = static_cast<int32_t>(remote_keys.size());
  if (tracking) {
    // Match Serializer::EncodeTarget: a target is resumed if it carries either
    // a resume_token or a read_time (snapshot_version > None).
    watch_target_is_cold_[target_id] = !is_resumed;
    watch_target_received_doc_[target_id] = false;
    watch_targets_awaiting_current_.erase(target_id);
    watch_target_resumes_.erase(target_id);
    if (is_resumed &&
        target_data.snapshot_version() > SnapshotVersion::None()) {
      WatchTargetResumeState resume_state;
      resume_state.is_limit = is_limit;
      resume_state.resume_version = target_data.snapshot_version();
      if (is_limit) {
        resume_state.cached_keys = std::move(remote_keys);
      }
      watch_target_resumes_[target_id] = std::move(resume_state);
    }
    bool is_document = false;
    std::string path =
        TargetTrackingPath(target_data.target_or_pipeline(), &is_document);
    const bool is_one_shot = one_shot_watch_targets_.count(target_id) > 0;
    EmitReadEvent(is_one_shot ? "oneshot_target_sent" : "listen_target_sent",
                  path, 1, is_document, is_resumed);
  }

  // Add expectedCount to target if there is a resume token.
  if (has_resume_token) {
    TargetData new_target_data = target_data.WithExpectedCount(expected_count);
    watch_stream_->WatchQuery(new_target_data);
  } else {
    watch_stream_->WatchQuery(target_data);
  }
}

void RemoteStore::SendUnwatchRequest(TargetId target_id) {
  // We need to increment the expected number of pending responses we're due
  // from watch so we wait for the removal on the server before we process any
  // messages from this target.
  watch_change_aggregator_->RecordPendingTargetRequest(target_id);
  if (watch_target_pacing_enabled_) {
    pending_unwatch_counts_[target_id] += 1;
    in_flight_watch_targets_.insert(target_id);
  }
  watch_stream_->UnwatchTargetId(target_id);
}

void RemoteStore::EnqueueUnwatchTarget(TargetId target_id) {
  if (!watch_stream_->IsOpen()) {
    return;
  }
  if (in_flight_watch_targets_.count(target_id) > 0) {
    // Target already holds an in-flight pacing slot; send immediately so
    // detaching in-flight adds can always free their slot without deadlocking.
    SendUnwatchRequest(target_id);
    return;
  }
  unwatch_watch_targets_.Push(target_id);
  DrainWatchTargetQueue();
}

void RemoteStore::EnqueueWatchTarget(
    TargetId target_id,
    absl::optional<QueryPurpose> purpose_override) {
  if (purpose_override.has_value()) {
    watch_purpose_overrides_[target_id] = *purpose_override;
  }
  if (ambiguous_unwatch_targets_.count(target_id)) {
    // A late REMOVE for this ID is indistinguishable from rejection of a new
    // add. Replay active listens on a fresh watch stream before reusing the ID.
    restarting_watch_stream_ = true;
    watch_stream_->Stop();
    restarting_watch_stream_ = false;
    StartWatchStream();
    return;
  }
  // Hold a replacement add until any queued or in-flight unwatch for this
  // target ID is acknowledged so rapid detach/reattach cycles on the same
  // persisted ID cannot bypass the pacing budget.
  if (pending_unwatch_counts_.count(target_id) > 0 ||
      unwatch_watch_targets_.contains(target_id)) {
    deferred_reattach_targets_.insert(target_id);
    return;
  }
  if (!sent_watch_targets_.count(target_id)) {
    QueueForegroundWatch(target_id);
  }
  DrainWatchTargetQueue();
}

void RemoteStore::QueueForegroundWatch(TargetId target_id) {
  // A listen already queued for replay retains its reconnect position.
  if (reconnect_watch_targets_.contains(target_id)) return;
  const auto& target = listen_targets_.at(target_id).target_or_pipeline();
  auto& queue = !target.IsPipeline() && target.target().IsDocumentQuery()
                    ? document_watch_targets_
                    : high_priority_watch_targets_;
  queue.Push(target_id);
}

void RemoteStore::TargetQueue::Push(TargetId id) {
  auto inserted = positions_.emplace(id, entries_.end());
  if (inserted.second) {
    inserted.first->second = entries_.insert(entries_.end(), id);
  }
}

void RemoteStore::TargetQueue::Erase(TargetId id) {
  auto it = positions_.find(id);
  if (it != positions_.end()) {
    entries_.erase(it->second);
    positions_.erase(it);
  }
}

TargetId RemoteStore::TargetQueue::Pop() {
  const TargetId id = entries_.front();
  positions_.erase(id);
  entries_.pop_front();
  return id;
}

void RemoteStore::TargetQueue::Clear() {
  positions_.clear();
  entries_.clear();
}

void RemoteStore::DrainWatchTargetQueue() {
  if (!watch_stream_->IsOpen()) {
    return;
  }

  auto dispatch_one = [&](TargetQueue& queue, bool high_priority) {
    TargetId target_id = queue.Pop();
    auto found = listen_targets_.find(target_id);
    if (found == listen_targets_.end()) {
      watch_purpose_overrides_.erase(target_id);
      return;
    }
    sent_watch_targets_.insert(target_id);
    in_flight_watch_targets_.insert(target_id);
    if (high_priority) {
      in_flight_reconnect_targets_.erase(target_id);
      in_flight_high_priority_targets_.insert(target_id);
    } else {
      in_flight_high_priority_targets_.erase(target_id);
      in_flight_reconnect_targets_.insert(target_id);
    }
    auto override_it = watch_purpose_overrides_.find(target_id);
    if (override_it != watch_purpose_overrides_.end()) {
      QueryPurpose purpose = override_it->second;
      watch_purpose_overrides_.erase(override_it);
      const TargetData& base = found->second;
      TargetData request_target_data(base.target_or_pipeline(), target_id,
                                     base.sequence_number(), purpose);
      SendWatchRequest(request_target_data);
    } else {
      SendWatchRequest(found->second);
    }
  };

  auto dispatch_unwatch = [&]() {
    TargetId target_id = unwatch_watch_targets_.Pop();
    in_flight_high_priority_targets_.erase(target_id);
    in_flight_reconnect_targets_.insert(target_id);
    SendUnwatchRequest(target_id);
  };

  const size_t max_reconnect = MaxReconnectInFlightWatchTargets();
  const size_t max_foreground = MaxForegroundInFlightWatchTargets();
  const size_t max_total = max_reconnect + max_foreground;

  bool dispatched_unwatch = false;
  while (in_flight_watch_targets_.size() < max_total) {
    const bool has_doc = !document_watch_targets_.empty();
    const bool has_query = !high_priority_watch_targets_.empty();
    const bool has_high = has_doc || has_query;
    const bool has_reconnect = !reconnect_watch_targets_.empty();
    const bool has_unwatch = !unwatch_watch_targets_.empty();
    const bool has_background = has_reconnect || has_unwatch;
    if (!has_high && !has_background) {
      break;
    }

    const size_t high_limit = has_background ? max_foreground : max_total;
    const bool can_dispatch_high =
        has_high && in_flight_high_priority_targets_.size() < high_limit;
    const bool can_dispatch_background =
        has_background &&
        in_flight_reconnect_targets_.size() < max_reconnect;

    if (!can_dispatch_high && !can_dispatch_background) {
      break;
    }

    if (can_dispatch_high) {
      // Count across drain calls: a single CURRENT often frees just one slot.
      if (has_doc && (!has_query || documents_ahead_of_query_ <
                                        kMaxDocumentsBeforeWaitingQuery)) {
        documents_ahead_of_query_ =
            has_query ? documents_ahead_of_query_ + 1 : 0;
        dispatch_one(document_watch_targets_, /*high_priority=*/true);
      } else {
        documents_ahead_of_query_ = 0;
        dispatch_one(high_priority_watch_targets_, /*high_priority=*/true);
      }
    } else if (has_reconnect && has_unwatch) {
      const bool run_unwatch = prefer_unwatch_next_;
      prefer_unwatch_next_ = !prefer_unwatch_next_;
      if (run_unwatch) {
        dispatch_unwatch();
        dispatched_unwatch = true;
      } else {
        dispatch_one(reconnect_watch_targets_, /*high_priority=*/false);
      }
    } else if (has_unwatch) {
      dispatch_unwatch();
      dispatched_unwatch = true;
    } else {
      dispatch_one(reconnect_watch_targets_, /*high_priority=*/false);
    }
  }

  // Unwatch writes cancel the idle check; re-arm idle shutdown once all queued
  // unwatches have been written if no active listeners remain.
  if (dispatched_unwatch && listen_targets_.empty() &&
      unwatch_watch_targets_.empty() && watch_stream_->IsOpen()) {
    watch_stream_->MarkIdle();
  }
}

bool RemoteStore::ShouldStartWatchStream() const {
  return CanUseNetwork() && !watch_stream_->IsStarted() &&
         !listen_targets_.empty();
}

void RemoteStore::StartWatchStream() {
  HARD_ASSERT(ShouldStartWatchStream(),
              "StartWatchStream called when ShouldStartWatchStream is false.");
  watch_change_aggregator_ = absl::make_unique<WatchChangeAggregator>(this);
  watch_stream_->Start();

  online_state_tracker_.HandleWatchStreamStart();
}

void RemoteStore::CleanUpWatchStreamState() {
  watch_change_aggregator_.reset();
  documents_ahead_of_query_ = 0;
  document_watch_targets_.Clear();
  high_priority_watch_targets_.Clear();
  reconnect_watch_targets_.Clear();
  unwatch_watch_targets_.Clear();
  sent_watch_targets_.clear();
  in_flight_watch_targets_.clear();
  in_flight_high_priority_targets_.clear();
  in_flight_reconnect_targets_.clear();
  acknowledged_watch_targets_.clear();
  pending_unwatch_counts_.clear();
  ambiguous_unwatch_targets_.clear();
  deferred_reattach_targets_.clear();
  watch_purpose_overrides_.clear();
  prefer_unwatch_next_ = false;
  watch_target_is_cold_.clear();
  watch_target_received_doc_.clear();
  watch_targets_awaiting_current_.clear();
  watch_target_resumes_.clear();
  retired_watch_attribution_.clear();
}

void RemoteStore::OnWatchStreamOpen() {
  documents_ahead_of_query_ = 0;
  document_watch_targets_.Clear();
  high_priority_watch_targets_.Clear();
  reconnect_watch_targets_.Clear();
  unwatch_watch_targets_.Clear();
  sent_watch_targets_.clear();
  in_flight_watch_targets_.clear();
  in_flight_high_priority_targets_.clear();
  in_flight_reconnect_targets_.clear();
  acknowledged_watch_targets_.clear();
  pending_unwatch_counts_.clear();
  ambiguous_unwatch_targets_.clear();
  deferred_reattach_targets_.clear();
  watch_purpose_overrides_.clear();
  prefer_unwatch_next_ = false;
  watch_target_is_cold_.clear();
  watch_target_received_doc_.clear();
  watch_targets_awaiting_current_.clear();
  watch_target_resumes_.clear();
  retired_watch_attribution_.clear();

  if (!watch_target_pacing_enabled_) {
    for (const auto& kv : listen_targets_) {
      SendWatchRequest(kv.second);
    }
    return;
  }

  // Restore existing watches most-recently-attached first through the paced
  // queue (using attachment order rather than TargetId since LevelDB reuses
  // persisted target IDs).
  std::vector<TargetId> target_ids;
  target_ids.reserve(listen_targets_.size());
  for (const auto& kv : listen_targets_) {
    target_ids.push_back(kv.first);
  }
  std::sort(target_ids.begin(), target_ids.end(),
            [&](TargetId lhs, TargetId rhs) {
              const uint64_t lhs_order = watch_listen_order_[lhs];
              const uint64_t rhs_order = watch_listen_order_[rhs];
              if (lhs_order != rhs_order) {
                return lhs_order > rhs_order;
              }
              return lhs > rhs;
            });
  for (TargetId target_id : target_ids) {
    reconnect_watch_targets_.Push(target_id);
  }
  DrainWatchTargetQueue();
}

void RemoteStore::OnWatchStreamClose(const Status& status) {
  if (restarting_watch_stream_) {
    CleanUpWatchStreamState();
    return;
  }
  if (status.ok()) {
    // Graceful stop (due to Stop() or idle timeout). Make sure that's
    // desirable.
    HARD_ASSERT(!ShouldStartWatchStream(),
                "Watch stream was stopped gracefully while still needed.");
  }

  CleanUpWatchStreamState();

  // If we still need the watch stream, retry the connection.
  if (ShouldStartWatchStream()) {
    online_state_tracker_.HandleWatchStreamFailure(status);

    StartWatchStream();
  } else {
    // We don't need to restart the watch stream because there are no active
    // targets. The online state is set to unknown because there is no active
    // attempt at establishing a connection.
    online_state_tracker_.UpdateState(OnlineState::Unknown);
  }
}

void RemoteStore::OnWatchStreamChange(const WatchChange& change,
                                      const SnapshotVersion& snapshot_version) {
  // Mark the connection as Online because we got a message from the server.
  online_state_tracker_.UpdateState(OnlineState::Online);

  bool release_watch_slots = false;
  if (change.type() == WatchChange::Type::TargetChange) {
    const WatchTargetChange& watch_target_change =
        static_cast<const WatchTargetChange&>(change);
    if (watch_target_change.state() == WatchTargetChangeState::Removed &&
        !watch_target_change.cause().ok()) {
      // There was an error on a target, don't wait for a consistent snapshot to
      // raise events
      return ProcessTargetError(watch_target_change);
    } else {
      watch_change_aggregator_->HandleTargetChange(watch_target_change);
      auto finish_current_target = [&](TargetId target_id) {
        if (!watch_change_aggregator_->IsActiveTarget(target_id)) {
          return;
        }
        watch_targets_awaiting_current_.erase(target_id);
        auto resume_it = watch_target_resumes_.find(target_id);
        if (resume_it != watch_target_resumes_.end() &&
            !resume_it->second.reached_current) {
          resume_it->second.reached_current = true;
          resume_it->second.cached_keys = DocumentKeySet{};
          if (!resume_it->second.is_limit &&
              resume_it->second.server_count < 0) {
            resume_it->second.server_count =
                watch_change_aggregator_->GetCurrentDocumentCountForTarget(
                    target_id);
          }
        }
        auto cold_it = watch_target_is_cold_.find(target_id);
        if (cold_it == watch_target_is_cold_.end()) {
          return;
        }
        const bool was_cold = cold_it->second;
        const bool received_doc = watch_target_received_doc_[target_id];
        watch_target_is_cold_.erase(cold_it);
        watch_target_received_doc_.erase(target_id);
        if (was_cold && !received_doc && ReadTrackingEnabled()) {
          auto found = listen_targets_.find(target_id);
          if (found != listen_targets_.end()) {
            bool is_document = false;
            std::string path = TargetTrackingPath(
                found->second.target_or_pipeline(), &is_document);
            const bool is_one_shot = one_shot_watch_targets_.count(target_id) > 0;
            EmitReadEvent(is_one_shot ? "oneshot_empty" : "listen_empty", path,
                          1, is_document, false);
          }
          if (resume_it != watch_target_resumes_.end()) {
            watch_target_resumes_.erase(resume_it);
          }
        }
      };
      auto release_if_complete = [&](TargetId target_id) {
        if (!watch_target_pacing_enabled_) {
          return;
        }
        acknowledged_watch_targets_.erase(target_id);
        if (pending_unwatch_counts_.count(target_id) > 0) {
          return;
        }
        in_flight_high_priority_targets_.erase(target_id);
        in_flight_reconnect_targets_.erase(target_id);
        if (in_flight_watch_targets_.erase(target_id) > 0) {
          release_watch_slots = true;
        }
      };
      if (watch_target_change.state() == WatchTargetChangeState::Added) {
        const bool tracking = ReadTrackingEnabled();
        for (TargetId target_id : watch_target_change.target_ids()) {
          if (watch_target_pacing_enabled_ &&
              in_flight_watch_targets_.count(target_id) > 0 &&
              pending_unwatch_counts_.count(target_id) == 0) {
            acknowledged_watch_targets_.insert(target_id);
          }
          if (tracking && watch_target_is_cold_.count(target_id) > 0 &&
              watch_change_aggregator_->IsActiveTarget(target_id)) {
            watch_targets_awaiting_current_.insert(target_id);
          }
        }
      } else if (watch_target_change.state() == WatchTargetChangeState::Reset) {
        if (ReadTrackingEnabled()) {
          auto mark_reset_cold = [&](TargetId target_id) {
            if (!watch_change_aggregator_->IsActiveTarget(target_id)) return;
            auto resume_it = watch_target_resumes_.find(target_id);
            if (resume_it != watch_target_resumes_.end() &&
                !resume_it->second.reached_current &&
                resume_it->second.is_limit) {
              // Limit queries receive Reset on both fresh (<30m, unbilled) and
              // stale (>=30m, billed) resumes; defer accounting to
              // RaiseWatchSnapshot where server snapshot_version is known.
              resume_it->second.docs_counted = 0;
              resume_it->second.removed_doc_billed = false;
              resume_it->second.replayed_unchanged_docs = 0;
              resume_it->second.replayed_doc_path.clear();
              watch_targets_awaiting_current_.insert(target_id);
              return;
            }
            watch_target_is_cold_[target_id] = true;
            watch_target_received_doc_[target_id] = false;
            watch_targets_awaiting_current_.insert(target_id);
          };
          if (watch_target_change.target_ids().empty()) {
            if (watch_target_pacing_enabled_) {
              for (TargetId target_id : sent_watch_targets_) {
                mark_reset_cold(target_id);
              }
            } else {
              for (const auto& kv : listen_targets_) {
                mark_reset_cold(kv.first);
              }
            }
          } else {
            for (TargetId target_id : watch_target_change.target_ids()) {
              mark_reset_cold(target_id);
            }
          }
        }
      } else if (watch_target_change.state() ==
                 WatchTargetChangeState::Removed) {
        for (TargetId target_id : watch_target_change.target_ids()) {
          auto retired_it = retired_watch_attribution_.find(target_id);
          if (retired_it != retired_watch_attribution_.end()) {
            retired_it->second.pop_front();
            if (retired_it->second.empty()) {
              retired_watch_attribution_.erase(retired_it);
            }
          }
          if (!watch_target_pacing_enabled_) {
            continue;
          }
          if (ambiguous_unwatch_targets_.erase(target_id)) {
            // The old unwatch has now replied. Its target state was already
            // removed on rejection, so discard the aggregator's unmatched ACK.
            watch_change_aggregator_->RemoveTarget(target_id);
            continue;
          }
          auto it = pending_unwatch_counts_.find(target_id);
          if (it != pending_unwatch_counts_.end()) {
            if (--it->second <= 0) {
              pending_unwatch_counts_.erase(it);
            }
          }
          if (pending_unwatch_counts_.count(target_id) == 0 &&
              sent_watch_targets_.count(target_id) == 0) {
            release_if_complete(target_id);
            if (deferred_reattach_targets_.erase(target_id) > 0 &&
                listen_targets_.count(target_id) > 0) {
              QueueForegroundWatch(target_id);
              release_watch_slots = true;
            }
          }
        }
      } else if (watch_target_change.state() ==
                 WatchTargetChangeState::Current) {
        if (watch_target_change.target_ids().empty()) {
          if (!watch_targets_awaiting_current_.empty()) {
            std::vector<TargetId> awaiting(
                watch_targets_awaiting_current_.begin(),
                watch_targets_awaiting_current_.end());
            watch_targets_awaiting_current_.clear();
            for (TargetId target_id : awaiting) {
              finish_current_target(target_id);
            }
          }
          std::vector<TargetId> acked(acknowledged_watch_targets_.begin(),
                                      acknowledged_watch_targets_.end());
          acknowledged_watch_targets_.clear();
          for (TargetId target_id : acked) {
            release_if_complete(target_id);
          }
        } else {
          for (TargetId target_id : watch_target_change.target_ids()) {
            finish_current_target(target_id);
            release_if_complete(target_id);
          }
        }
      }
    }
  } else if (change.type() == WatchChange::Type::Document) {
    const auto& doc_change = static_cast<const DocumentWatchChange&>(change);
    watch_change_aggregator_->HandleDocumentChange(doc_change);
    if (ReadTrackingEnabled()) {
      auto is_doc_target = [&](TargetId target_id) {
        auto found = listen_targets_.find(target_id);
        return found != listen_targets_.end() &&
               !found->second.target_or_pipeline().IsPipeline() &&
               found->second.target_or_pipeline().target().IsDocumentQuery();
      };
      auto target_attribution = [&](TargetId target_id) -> RetiredWatchAttribution {
        auto retired_it = retired_watch_attribution_.find(target_id);
        if (retired_it != retired_watch_attribution_.end() &&
            !retired_it->second.empty()) {
          return retired_it->second.front();
        }
        return {one_shot_watch_targets_.count(target_id) > 0,
                is_doc_target(target_id)};
      };
      if (doc_change.new_document().has_value()) {
        if (doc_change.new_document()->is_found_document() &&
            (!doc_change.updated_target_ids().empty() ||
             !doc_change.removed_target_ids().empty())) {
          std::string doc_path = doc_change.document_key().ToString();
          const SnapshotVersion& doc_version =
              doc_change.new_document()->version();
          auto has_retired_attribution = [&](TargetId target_id) {
            auto retired_it = retired_watch_attribution_.find(target_id);
            return retired_it != retired_watch_attribution_.end() &&
                   !retired_it->second.empty();
          };
          for (TargetId target_id : doc_change.updated_target_ids()) {
            if (!has_retired_attribution(target_id) &&
                watch_change_aggregator_->IsActiveTarget(target_id)) {
              if (watch_target_is_cold_.count(target_id) > 0) {
                watch_target_received_doc_[target_id] = true;
              }
              auto resume_it = watch_target_resumes_.find(target_id);
              if (resume_it != watch_target_resumes_.end() &&
                  !resume_it->second.reached_current) {
                auto& resume_state = resume_it->second;
                if (resume_state.is_limit &&
                    doc_version <= resume_state.resume_version &&
                    resume_state.cached_keys.contains(
                        doc_change.document_key())) {
                  // Unchanged cached docs replayed on a resumed limit query are
                  // only billed if the resume token is stale (>=30m).
                  resume_state.replayed_unchanged_docs += 1;
                  if (resume_state.replayed_doc_path.empty()) {
                    resume_state.replayed_doc_path = doc_path;
                  }
                  continue;
                }
                resume_state.docs_counted += 1;
              }
            }
            const auto attr = target_attribution(target_id);
            EmitReadEvent(attr.is_one_shot ? "oneshot_doc" : "listen_doc",
                          doc_path, 1, attr.is_document, false);
          }
          // A found document removed from a filtered query (updated out of the
          // result set) is billed as a read by Firestore.
          for (TargetId target_id : doc_change.removed_target_ids()) {
            if (!has_retired_attribution(target_id) &&
                watch_change_aggregator_->IsActiveTarget(target_id)) {
              auto resume_it = watch_target_resumes_.find(target_id);
              if (resume_it != watch_target_resumes_.end() &&
                  !resume_it->second.reached_current) {
                resume_it->second.removed_doc_billed = true;
              }
            }
            const auto attr = target_attribution(target_id);
            EmitReadEvent(attr.is_one_shot ? "oneshot_doc" : "listen_doc",
                          doc_path, 1, attr.is_document, false);
          }
        }
        // DocumentDelete (is_no_document) is not billed as a read.
      } else if (!doc_change.removed_target_ids().empty()) {
        // DocumentRemove carries no document payload, so the client cannot
        // distinguish an update-out-of-query (billed) from a delete (unbilled).
        std::string doc_path = doc_change.document_key().ToString();
        for (TargetId target_id : doc_change.removed_target_ids()) {
          const auto attr = target_attribution(target_id);
          EmitReadEvent(attr.is_one_shot ? "oneshot_removed_ambiguous"
                                         : "listen_removed_ambiguous",
                        doc_path, 1, attr.is_document, false);
        }
      }
    }
  } else {
    HARD_ASSERT(
        change.type() == WatchChange::Type::ExistenceFilter,
        "Expected WatchChange to be an instance of ExistenceFilterWatchChange");
    const auto& filter_change =
        static_cast<const ExistenceFilterWatchChange&>(change);
    watch_change_aggregator_->HandleExistenceFilter(filter_change);
    if (ReadTrackingEnabled()) {
      TargetId target_id = filter_change.target_id();
      if (watch_change_aggregator_->IsActiveTarget(target_id)) {
        auto resume_it = watch_target_resumes_.find(target_id);
        if (resume_it != watch_target_resumes_.end() &&
            !resume_it->second.reached_current) {
          resume_it->second.server_count = filter_change.filter().count();
        }
      }
    }
  }

  if (snapshot_version != SnapshotVersion::None() &&
      snapshot_version >= local_store_->GetLastRemoteSnapshotVersion()) {
    // We have received a target change with a global snapshot if the snapshot
    // version is not equal to `SnapshotVersion::None()`.
    RaiseWatchSnapshot(snapshot_version);
  }
  if (release_watch_slots) {
    DrainWatchTargetQueue();
  }
}

void RemoteStore::RaiseWatchSnapshot(const SnapshotVersion& snapshot_version) {
  HARD_ASSERT(snapshot_version != SnapshotVersion::None(),
              "Can't raise event for unknown SnapshotVersion");

  RemoteEvent remote_event =
      watch_change_aggregator_->CreateRemoteEvent(snapshot_version);

  if (!watch_target_resumes_.empty()) {
    constexpr int64_t kStaleResumeThresholdSeconds = 30 * 60;
    const bool tracking = ReadTrackingEnabled();
    for (auto it = watch_target_resumes_.begin();
         it != watch_target_resumes_.end();) {
      const TargetId target_id = it->first;
      const WatchTargetResumeState& r = it->second;
      if (!r.reached_current) {
        ++it;
        continue;
      }
      if (tracking && remote_event.target_mismatches().count(target_id) == 0) {
        const Timestamp stale_cutoff(
            r.resume_version.timestamp().seconds() +
                kStaleResumeThresholdSeconds,
            r.resume_version.timestamp().nanoseconds());
        const bool is_stale = snapshot_version.timestamp() >= stale_cutoff;
        if (is_stale) {
          auto found = listen_targets_.find(target_id);
          if (found != listen_targets_.end()) {
            bool is_document = false;
            std::string path = TargetTrackingPath(
                found->second.target_or_pipeline(), &is_document);
            const bool is_one_shot =
                one_shot_watch_targets_.count(target_id) > 0;
            if (r.is_limit) {
              if (r.replayed_unchanged_docs > 0) {
                const std::string& emit_path =
                    r.replayed_doc_path.empty() ? path : r.replayed_doc_path;
                EmitReadEvent(is_one_shot ? "oneshot_doc" : "listen_doc",
                              emit_path, r.replayed_unchanged_docs, is_document,
                              false);
              } else if (r.docs_counted == 0 && !r.removed_doc_billed) {
                EmitReadEvent(is_one_shot ? "oneshot_empty" : "listen_empty",
                              path, 1, is_document, false);
              }
            } else {
              const int32_t current_count =
                  r.server_count > 0 ? r.server_count : 0;
              if (current_count == 0) {
                if (r.docs_counted == 0 && !r.removed_doc_billed) {
                  EmitReadEvent(is_one_shot ? "oneshot_empty" : "listen_empty",
                                path, 1, is_document, false);
                }
              } else {
                const int32_t remaining = current_count - r.docs_counted;
                if (remaining > 0) {
                  EmitReadEvent(is_one_shot ? "oneshot_doc" : "listen_doc",
                                path, remaining, is_document, false);
                }
              }
            }
          }
        }
      }
      it = watch_target_resumes_.erase(it);
    }
  }

  // Update in-memory resume tokens. `LocalStore` will update the persistent
  // view of these when applying the completed `RemoteEvent`.
  for (const auto& entry : remote_event.target_changes()) {
    const TargetChange& target_change = entry.second;
    const ByteString& resume_token = target_change.resume_token();

    if (!resume_token.empty()) {
      TargetId target_id = entry.first;
      auto found = listen_targets_.find(target_id);
      absl::optional<TargetData> target_data;
      if (found != listen_targets_.end()) {
        target_data = found->second;
      }

      // A watched target might have been removed already.
      if (target_data) {
        listen_targets_[target_id] =
            target_data->WithResumeToken(resume_token, snapshot_version);
      }
    }
  }

  // Re-establish listens for the targets that have been invalidated by
  // existence filter mismatches.
  for (const auto& entry : remote_event.target_mismatches()) {
    const TargetId& target_id = entry.first;
    const QueryPurpose& purpose = entry.second;

    auto found = listen_targets_.find(target_id);
    if (found == listen_targets_.end()) {
      // A watched target might have been removed already.
      continue;
    }
    TargetData target_data = found->second;

    // Clear the resume token for the query, since we're in a known mismatch
    // state.
    target_data =
        TargetData(target_data.target_or_pipeline(), target_id,
                   target_data.sequence_number(), target_data.purpose());
    listen_targets_[target_id] = target_data;

    if (!watch_target_is_cold_.empty()) {
      watch_target_is_cold_.erase(target_id);
      watch_target_received_doc_.erase(target_id);
      watch_targets_awaiting_current_.erase(target_id);
    }
    const bool is_one_shot = one_shot_watch_targets_.count(target_id) > 0;
    const bool is_document =
        !target_data.target_or_pipeline().IsPipeline() &&
        target_data.target_or_pipeline().target().IsDocumentQuery();

    if (!watch_target_pacing_enabled_) {
      // Cause a hard reset by unwatching and rewatching immediately, but
      // deliberately don't send a resume token so that we get a full update.
      retired_watch_attribution_[target_id].push_back(
          {is_one_shot, is_document});
      SendUnwatchRequest(target_id);

      // Mark the query we send as being on behalf of an existence filter
      // mismatch, but don't actually retain that in listen_targets_. This
      // ensures that we flag the first re-listen this way without impacting
      // future listens of this target (that might happen e.g. on reconnect).
      TargetData request_target_data(target_data.target_or_pipeline(), target_id,
                                     target_data.sequence_number(), purpose);
      SendWatchRequest(request_target_data);
      continue;
    }

    // Cause a hard reset by unwatching and rewatching via the high-priority
    // queue, deliberately omitting the resume token so we get a full update.
    const bool was_sent = sent_watch_targets_.erase(target_id) > 0;
    acknowledged_watch_targets_.erase(target_id);
    if (was_sent) {
      retired_watch_attribution_[target_id].push_back(
          {is_one_shot, is_document});
      EnqueueUnwatchTarget(target_id);
    } else if (pending_unwatch_counts_.count(target_id) == 0) {
      // An outstanding unwatch still owns its slot until the server replies.
      in_flight_watch_targets_.erase(target_id);
      in_flight_high_priority_targets_.erase(target_id);
      in_flight_reconnect_targets_.erase(target_id);
    }

    // Mark the query we send as being on behalf of an existence filter
    // mismatch, without retaining that in listen_targets_.
    EnqueueWatchTarget(target_id, purpose);
  }

  // Finally handle remote event
  sync_engine_->ApplyRemoteEvent(remote_event);
}

void RemoteStore::ProcessTargetError(const WatchTargetChange& change) {
  HARD_ASSERT(!change.cause().ok(), "Handling target error without a cause");

  if (!watch_target_pacing_enabled_) {
    // Ignore targets that have been removed already.
    for (TargetId target_id : change.target_ids()) {
      auto found = listen_targets_.find(target_id);
      if (found != listen_targets_.end()) {
        if (!watch_target_is_cold_.empty()) {
          watch_target_is_cold_.erase(target_id);
          watch_target_received_doc_.erase(target_id);
          watch_targets_awaiting_current_.erase(target_id);
        }
        watch_target_resumes_.erase(target_id);
        if (!one_shot_watch_targets_.empty()) {
          one_shot_watch_targets_.erase(target_id);
        }
        auto retired_it = retired_watch_attribution_.find(target_id);
        if (retired_it != retired_watch_attribution_.end()) {
          retired_it->second.pop_front();
          if (retired_it->second.empty()) {
            retired_watch_attribution_.erase(retired_it);
          }
        }
        listen_targets_.erase(found);
        watch_change_aggregator_->RemoveTarget(target_id);
        sync_engine_->HandleRejectedListen(target_id, change.cause());
      }
    }
    return;
  }

  bool released_slot = false;
  for (TargetId target_id : change.target_ids()) {
    const bool rejected_active_listen = sent_watch_targets_.erase(target_id) > 0;
    unwatch_watch_targets_.Erase(target_id);
    if (pending_unwatch_counts_.erase(target_id)) {
      // This could be rejection of the old listen with its unwatch reply still
      // to come. Other IDs can continue using this stream.
      ambiguous_unwatch_targets_.insert(target_id);
    } else {
      ambiguous_unwatch_targets_.erase(target_id);
      retired_watch_attribution_.erase(target_id);
    }
    watch_change_aggregator_->RemoveTarget(target_id);
    acknowledged_watch_targets_.erase(target_id);
    in_flight_high_priority_targets_.erase(target_id);
    in_flight_reconnect_targets_.erase(target_id);
    if (in_flight_watch_targets_.erase(target_id)) {
      released_slot = true;
    }

    if (!rejected_active_listen) continue;

    watch_listen_order_.erase(target_id);
    watch_purpose_overrides_.erase(target_id);
    if (!watch_target_is_cold_.empty()) {
      watch_target_is_cold_.erase(target_id);
      watch_target_received_doc_.erase(target_id);
      watch_targets_awaiting_current_.erase(target_id);
    }
    watch_target_resumes_.erase(target_id);
    if (!one_shot_watch_targets_.empty()) {
      one_shot_watch_targets_.erase(target_id);
    }
    listen_targets_.erase(target_id);
    sync_engine_->HandleRejectedListen(target_id, change.cause());
  }

  for (TargetId target_id : change.target_ids()) {
    if (deferred_reattach_targets_.erase(target_id)) {
      EnqueueWatchTarget(target_id);
    }
  }
  if (released_slot) {
    DrainWatchTargetQueue();
  }
}

void RemoteStore::RunAggregateQuery(
    const core::Query& query,
    const std::vector<AggregateField>& aggregates,
    api::AggregateQueryCallback&& result_callback) {
  if (CanUseNetwork()) {
    datastore_->RunAggregateQuery(query, aggregates,
                                  std::move(result_callback));
  } else {
    result_callback(Status::FromErrno(Error::kErrorUnavailable,
                                      "Failed to get result from server."));
  }
}

void RemoteStore::RunPipeline(
    const api::Pipeline& pipeline,
    util::StatusOrCallback<api::PipelineSnapshot> result_callback) {
  if (CanUseNetwork()) {
    datastore_->RunPipeline(pipeline, std::move(result_callback));
  } else {
    result_callback(Status::FromErrno(Error::kErrorUnavailable,
                                      "Failed to get result from server."));
  }
}

// Write Stream

void RemoteStore::FillWritePipeline() {
  BatchId last_batch_id_retrieved = write_pipeline_.empty()
                                        ? kBatchIdUnknown
                                        : write_pipeline_.back().batch_id();
  while (CanAddToWritePipeline()) {
    absl::optional<MutationBatch> batch =
        local_store_->GetNextMutationBatch(last_batch_id_retrieved);
    if (!batch) {
      if (write_pipeline_.empty()) {
        write_stream_->MarkIdle();
      }
      break;
    }
    AddToWritePipeline(*batch);
    last_batch_id_retrieved = batch->batch_id();
  }

  if (ShouldStartWriteStream()) {
    StartWriteStream();
  }
}

bool RemoteStore::CanAddToWritePipeline() const {
  return CanUseNetwork() && write_pipeline_.size() < kMaxPendingWrites;
}

void RemoteStore::AddToWritePipeline(const MutationBatch& batch) {
  HARD_ASSERT(CanAddToWritePipeline(),
              "AddToWritePipeline called when pipeline is full");

  write_pipeline_.push_back(batch);

  if (write_stream_->IsOpen() && write_stream_->handshake_complete()) {
    write_stream_->WriteMutations(batch.mutations());
  }
}

bool RemoteStore::ShouldStartWriteStream() const {
  return CanUseNetwork() && !write_stream_->IsStarted() &&
         !write_pipeline_.empty();
}

void RemoteStore::StartWriteStream() {
  HARD_ASSERT(ShouldStartWriteStream(),
              "StartWriteStream called when ShouldStartWriteStream is false.");
  write_stream_->Start();
}

void RemoteStore::OnWriteStreamOpen() {
  write_stream_->WriteHandshake();
}

void RemoteStore::OnWriteStreamHandshakeComplete() {
  // Record the stream token.
  local_store_->SetLastStreamToken(write_stream_->last_stream_token());

  // Send the write pipeline now that the stream is established.
  for (const MutationBatch& write : write_pipeline_) {
    write_stream_->WriteMutations(write.mutations());
  }
}

void RemoteStore::OnWriteStreamMutationResult(
    SnapshotVersion commit_version,
    std::vector<MutationResult> mutation_results) {
  // This is a response to a write containing mutations and should be correlated
  // to the first write in our write pipeline.
  HARD_ASSERT(!write_pipeline_.empty(), "Got result for empty write pipeline");

  MutationBatch batch = write_pipeline_.front();
  write_pipeline_.erase(write_pipeline_.begin());

  MutationBatchResult batch_result(std::move(batch), commit_version,
                                   std::move(mutation_results),
                                   write_stream_->last_stream_token());
  sync_engine_->HandleSuccessfulWrite(std::move(batch_result));

  // It's possible that with the completion of this mutation another slot has
  // freed up.
  FillWritePipeline();
}

void RemoteStore::OnWriteStreamClose(const Status& status) {
  if (status.ok()) {
    // Graceful stop (due to Stop() or idle timeout). Make sure that's
    // desirable.
    HARD_ASSERT(!ShouldStartWriteStream(),
                "Write stream was stopped gracefully while still needed.");
  }

  // If the write stream closed due to an error, invoke the error callbacks if
  // there are pending writes.
  if (!status.ok() && !write_pipeline_.empty()) {
    // TODO(varconst): handle UNAUTHENTICATED status, see
    // go/firestore-client-errors
    if (write_stream_->handshake_complete()) {
      // This error affects the actual writes.
      HandleWriteError(status);
    } else {
      // If there was an error before the handshake finished, it's possible that
      // the server is unable to process the stream token we're sending.
      // (Perhaps it's too old?)
      HandleHandshakeError(status);
    }
  }

  // The write stream might have been started by refilling the write pipeline
  // for failed writes
  if (ShouldStartWriteStream()) {
    StartWriteStream();
  }
}

void RemoteStore::HandleHandshakeError(const Status& status) {
  HARD_ASSERT(!status.ok(), "Handling write error with status OK.");

  // Reset the token if it's a permanent error, signaling the write stream is
  // no longer valid. Note that the handshake does not count as a write: see
  // comments on `Datastore::IsPermanentWriteError` for details.
  if (Datastore::IsPermanentError(status)) {
    std::string token = util::ToString(write_stream_->last_stream_token());
    LOG_DEBUG(
        "RemoteStore %x error before completed handshake; resetting "
        "stream token %s: "
        "error code: '%s', details: '%s'",
        this, token, status.code(), status.error_message());
    write_stream_->set_last_stream_token({});
    local_store_->SetLastStreamToken({});
  } else {
    // Some other error, don't reset stream token. Our stream logic will just
    // retry with exponential backoff.
  }
}

void RemoteStore::HandleWriteError(const Status& status) {
  HARD_ASSERT(!status.ok(), "Handling write error with status OK.");

  // Only handle permanent errors here. If it's transient, just let the retry
  // logic kick in.
  if (!Datastore::IsPermanentWriteError(status)) {
    return;
  }

  // If this was a permanent error, the request itself was the problem so it's
  // not going to succeed if we resend it.
  MutationBatch batch = write_pipeline_.front();
  write_pipeline_.erase(write_pipeline_.begin());

  // In this case it's also unlikely that the server itself is melting
  // down--this was just a bad request so inhibit backoff on the next restart.
  write_stream_->InhibitBackoff();

  sync_engine_->HandleRejectedWrite(batch.batch_id(), status);

  // It's possible that with the completion of this mutation another slot has
  // freed up.
  FillWritePipeline();
}

bool RemoteStore::CanUseNetwork() const {
  // PORTING NOTE: This method exists mostly because web also has to take into
  // account primary vs. secondary state.
  return is_network_enabled_;
}

std::shared_ptr<Transaction> RemoteStore::CreateTransaction() {
  return std::make_shared<Transaction>(datastore_);
}

DocumentKeySet RemoteStore::GetRemoteKeysForTarget(TargetId target_id) const {
  return sync_engine_->GetRemoteKeys(target_id);
}

absl::optional<TargetData> RemoteStore::GetTargetDataForTarget(
    TargetId target_id) const {
  // The aggregator must not accept changes for a retired watch while a new
  // local listener with the same persisted ID waits for the unwatch to drain.
  if (watch_target_pacing_enabled_ && !sent_watch_targets_.count(target_id)) {
    return absl::nullopt;
  }
  auto found = listen_targets_.find(target_id);
  return found != listen_targets_.end() ? found->second
                                        : absl::optional<TargetData>{};
}

const model::DatabaseId& RemoteStore::GetDatabaseId() const {
  return datastore_->database_info().database_id();
}

void RemoteStore::RestartNetwork() {
  is_network_enabled_ = false;
  DisableNetworkInternal();
  online_state_tracker_.UpdateState(OnlineState::Unknown);
  write_stream_->InhibitBackoff();
  watch_stream_->InhibitBackoff();
  EnableNetwork();
}

void RemoteStore::HandleCredentialChange() {
  if (CanUseNetwork()) {
    // Tear down and re-create our network streams. This will ensure we get a
    // fresh auth token for the new user and re-fill the write pipeline with new
    // mutations from the `LocalStore` (since mutations are per-user).
    LOG_DEBUG("RemoteStore %x restarting streams for new credential", this);
    RestartNetwork();
  }
}

}  // namespace remote
}  // namespace firestore
}  // namespace firebase
