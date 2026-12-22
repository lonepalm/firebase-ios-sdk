/*
 * Copyright 2018 Google LLC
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

#include "Firestore/core/src/remote/grpc_stream.h"

#include <algorithm>
#include <chrono>
#include <future>
#include <optional>

#include "Firestore/core/src/remote/grpc_connection.h"
#include "Firestore/core/src/remote/grpc_util.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/src/util/hard_assert.h"
#include "Firestore/core/src/util/log.h"
#include "Firestore/core/src/util/status.h"

namespace firebase {
namespace firestore {
namespace remote {

using util::AsyncQueue;
using util::Status;
using Type = GrpcCompletion::Type;

// When invoking an async gRPC method, `GrpcStream` will create a new
// `GrpcCompletion` and use it as a tag to put on the gRPC completion queue.
// `GrpcStream` does not have a reference to the gRPC completion queue (this
// allows using the same completion queue for all streams); it expects that some
// different class (in practice, `RemoteStore`) will poll the gRPC completion
// queue and `Complete` all `GrpcCompletion`s that come out of the queue.
// `GrpcCompletion::Complete` will invoke the callback given to it by this
// `GrpcStream`. In turn, `GrpcStream` will decide whether to notify its
// observer.
//
// `GrpcStream` shares ownership of its gRPC objects (`grpc::ClientContext` and
// `call`) with every `GrpcCompletion` it issues via `CallState`. During
// shutdown, `FastFinishCompletionsBlocking` cancels all pending completions and
// waits up to a bounded deadline for them to leave the gRPC completion queue.
// If any completion fails to drain before the deadline, the wrapper detaches
// and returns without blocking `worker_queue_` indefinitely, while the still-
// queued `GrpcCompletion`s keep `CallState` alive until gRPC eventually pops
// them.

namespace internal {

void BufferedWriter::EnableDiagnostics(uint64_t generation) {
  // Only enabled when a new listen transport is created: never report a partial
  // queue as completely tracked, or mix completions from different accounts.
  if (!generation || generation != DiagnosticGeneration()) return;
  diagnostics_.reset(new Diagnostics{});
  diagnostics_->generation = generation;
}

const BufferedWriter::Diagnostics* BufferedWriter::GetDiagnostics() const {
  // Ordinary users and write streams only take the null-pointer branch.
  return diagnostics_ && diagnostics_->generation == DiagnosticGeneration()
      ? diagnostics_.get() : nullptr;
}

std::optional<BufferedWrite> BufferedWriter::EnqueueWrite(
    grpc::ByteBuffer&& message, const grpc::WriteOptions& options) {
  if (GetDiagnostics()) {
    auto& d = *diagnostics_;
    if (d.enqueued == d.completed) d.busy_at = DiagnosticNow();
    ++d.enqueued;
    // Exclude the write that will start immediately if the writer is idle.
    d.max_queued = std::max(d.max_queued, queue_.size() + (has_active_write_ ? 1 : 0));
  }
  queue_.push({std::move(message), options});
  return TryStartWrite();
}

std::optional<BufferedWrite> BufferedWriter::TryStartWrite() {
  if (queue_.empty() || has_active_write_) {
    return std::nullopt;
  }

  if (GetDiagnostics()) {
    ++diagnostics_->started;
    diagnostics_->active_at = DiagnosticNow();
  }
  has_active_write_ = true;
  BufferedWrite message = std::move(queue_.front());
  queue_.pop();
  return {std::move(message)};
}

std::optional<BufferedWrite> BufferedWriter::DequeueNextWrite() {
  if (GetDiagnostics()) {
    auto& d = *diagnostics_;
    const double now = DiagnosticNow();
    ++d.completed;
    d.last_completed_at = now;
    d.last_write_ms = (now - d.active_at) * 1000;
    d.max_write_ms = std::max(d.max_write_ms, d.last_write_ms);
    d.active_at = 0;
    if (queue_.empty()) d.busy_at = 0;
  }
  has_active_write_ = false;
  return TryStartWrite();
}

}  // namespace internal

using internal::BufferedWrite;

GrpcStream::GrpcStream(
    std::unique_ptr<grpc::ClientContext> context,
    std::unique_ptr<grpc::GenericClientAsyncReaderWriter> call,
    const std::shared_ptr<util::AsyncQueue>& worker_queue,
    GrpcConnection* grpc_connection,
    GrpcStreamObserver* observer)
    : call_state_{std::make_shared<CallState>(
          CallState{std::move(NOT_NULL(context)), std::move(NOT_NULL(call))})},
      worker_queue_{NOT_NULL(worker_queue)},
      grpc_connection_{NOT_NULL(grpc_connection)},
      observer_{NOT_NULL(observer)} {
  grpc_connection_->Register(this);
}

GrpcStream::~GrpcStream() {
  LOG_DEBUG("GrpcStream('%x'): destroying stream", this);
  HARD_ASSERT(completions_.empty(),
              "GrpcStream is being destroyed without proper shutdown");
  MaybeUnregister();
}

void GrpcStream::Start() {
  // Make starting a quick operation that avoids a roundtrip to the server by
  // skipping the wait for initial server metadata (instead, it will be
  // automatically coalesced with the first write operation).
  call_state_->context->set_initial_metadata_corked(true);
  // It's generally okay to pass a null pointer as a tag; in this case in
  // particular, the tag will never come back from the completion queue (by
  // design).
  call_state_->call->StartCall(nullptr);

  if (observer_) {
    // Start listening for new messages.
    // Order is important here -- any call to observer can potentially end this
    // stream's lifetime, so call `Read` before notifying.
    Read();
    observer_->OnStreamStart();
  }
}

void GrpcStream::Read() {
  if (!observer_) {
    return;
  }

  auto completion = NewCompletion(
      Type::Read, [this](const std::shared_ptr<GrpcCompletion>& completion) {
        OnRead(*completion->message());
      });
  call_state_->call->Read(completion->message(), completion.get());
}

void GrpcStream::Write(grpc::ByteBuffer&& message) {
  MaybeWrite(buffered_writer_.EnqueueWrite(std::move(message)));
}

void GrpcStream::WriteLast(grpc::ByteBuffer&& message) {
  grpc::WriteOptions options;
  options.set_last_message();
  MaybeWrite(buffered_writer_.EnqueueWrite(std::move(message), options));
}

void GrpcStream::MaybeWrite(std::optional<BufferedWrite> maybe_write) {
  if (!maybe_write) {
    return;
  }

  BufferedWrite write = std::move(maybe_write).value();
  auto completion = NewCompletion(
      Type::Write,
      [this](const std::shared_ptr<GrpcCompletion>&) { OnWrite(); });
  *completion->message() = write.message;

  call_state_->call->Write(*completion->message(), write.options,
                           completion.get());
}

void GrpcStream::FinishImmediately() {
  LOG_DEBUG("GrpcStream('%x'): finishing without notifying observers", this);

  Shutdown();
  UnsetObserver();
}

void GrpcStream::FinishAndNotify(const Status& status) {
  LOG_DEBUG("GrpcStream('%x'): finishing and notifying observers", this);

  Shutdown();

  if (observer_) {
    // The call to observer could end this `GrpcStream`'s lifetime, so make
    // a protective copy.
    GrpcStreamObserver* observer = observer_;
    UnsetObserver();
    observer->OnStreamFinish(status);
  }
}

void GrpcStream::Shutdown() {
  LOG_DEBUG("GrpcStream('%x'): shutting down; completions: %s, is finished: %s",
            this, completions_.size(), is_grpc_call_finished_);

  GrpcConnection* connection = grpc_connection_;
  MaybeUnregister();

  if (completions_.empty()) {
    return;
  }

  const auto deadline =
      std::chrono::steady_clock::now() + fast_finish_timeout_;
  bool all_drained = true;

  // Always cancel the context during unconditional shutdown: active streams
  // have a pending read (and possibly write) that would otherwise block, and
  // even an already-enqueued `Finish` should unblock promptly when tearing down
  // without waiting for server status.
  call_state_->context->TryCancel();

  bool timed_out_post_finish = is_grpc_call_finished_;
  if (!is_grpc_call_finished_) {
    all_drained = FinishGrpcCall({}, deadline);
    if (all_drained) {
      timed_out_post_finish = true;
    }
  }

  // Drain remaining completions (`Finish` if enqueued above or previously).
  if (all_drained) {
    all_drained = FastFinishCompletionsBlocking(deadline);
  }

  if (!all_drained) {
    HandleDrainTimeout(connection, timed_out_post_finish);
  }
}

void GrpcStream::HandleDrainTimeout(GrpcConnection* connection,
                                    bool post_finish) {
  is_detached_ = true;
  if (const auto generation = DiagnosticGeneration()) {
    EmitDiagnostic(
        generation, "stream", "shutdown_timeout",
        {
            {"schema_version", 3},
            {"timeout_ms", static_cast<double>(fast_finish_timeout_.count())},
            {"post_finish", post_finish ? 1.0 : 0.0},
        });
  }
  if (connection) {
    connection->ResetChannel();
  }
}

void GrpcStream::MaybeUnregister() {
  if (grpc_connection_) {
    grpc_connection_->Unregister(this);
    grpc_connection_ = nullptr;
  }
}

bool GrpcStream::FinishGrpcCall(
    const OnSuccess& callback,
    std::chrono::steady_clock::time_point deadline) {
  LOG_DEBUG("GrpcStream('%x'): finishing the underlying call", this);

  HARD_ASSERT(!is_grpc_call_finished_, "FinishGrpcCall called twice");
  is_grpc_call_finished_ = true;

  // All completions issued by this call must be taken off the queue before
  // finish operation can be enqueued.
  if (!FastFinishCompletionsBlocking(deadline)) {
    return false;
  }
  auto completion = NewCompletion(Type::Finish, callback);
  call_state_->call->Finish(completion->status(), completion.get());
  return true;
}

bool GrpcStream::FastFinishCompletionsBlocking(
    std::chrono::steady_clock::time_point deadline) {
  LOG_DEBUG("GrpcStream('%x'): fast finishing %s completion(s)", this,
            completions_.size());

  // TODO(varconst): reset buffered_writer_? Should not be necessary, because it
  // should never be called again after a call to Finish.

  for (const auto& completion : completions_) {
    // `GrpcStream` cannot actually remove any of the completions that already
    // have been enqueued on the worker queue, so instead turn them into no-ops.
    completion->Cancel();
  }

  bool all_drained = true;
  for (const auto& completion : completions_) {
    // Bound the wait so a wedged gRPC completion cannot deadlock
    // `worker_queue_`. Each `GrpcCompletion` retains `call_state_`, so
    // releasing this stream on timeout keeps gRPC's context/call valid until
    // the tag eventually drains.
    if (completion->WaitUntilOffQueue(deadline) != std::future_status::ready) {
      all_drained = false;
      LOG_WARN(
          "GrpcStream('%x'): timed out waiting for completion type %s to leave "
          "gRPC queue; detaching stuck call state",
          this, completion->type());
      break;
    }
  }

  // This will release all the shared pointers to GrpcCompletion, leaving it
  // up to gRPC to actually call Complete and trigger deletion.
  completions_.clear();
  return all_drained;
}

bool GrpcStream::WriteAndFinish(grpc::ByteBuffer&& message) {
  bool did_last_write = false;
  if (!is_grpc_call_finished_) {
    did_last_write = TryLastWrite(std::move(message));
  }
  FinishImmediately();
  return did_last_write;
}

bool GrpcStream::TryLastWrite(grpc::ByteBuffer&& message) {
  std::optional<BufferedWrite> maybe_write =
      buffered_writer_.EnqueueWrite(std::move(message));
  // Only bother with the last write if there is no active write at the moment.
  if (!maybe_write) {
    return false;
  }

  BufferedWrite last_write = std::move(maybe_write).value();
  auto completion = NewCompletion(Type::Write, {});
  *completion->message() = last_write.message;
  call_state_->call->WriteLast(*completion->message(), grpc::WriteOptions{},
                               completion.get());

  // Empirically, the write normally takes less than a millisecond to finish
  // (both with and without network connection), and never more than several
  // dozen milliseconds. Nevertheless, ensure `WriteAndFinish` doesn't hang if
  // there happen to be circumstances under which the write may block
  // indefinitely (in that case, rely on the fact that cancelling a gRPC call
  // makes all pending operations come back from the queue quickly).

  auto status = completion->WaitUntilOffQueue(std::chrono::steady_clock::now() +
                                            std::chrono::milliseconds(500));
  return status == std::future_status::ready;
}

GrpcStream::Metadata GrpcStream::GetResponseHeaders() const {
  if (is_detached_) {
    return {};
  }
  return call_state_->context->GetServerInitialMetadata();
}

// Callbacks

void GrpcStream::OnRead(const grpc::ByteBuffer& message) {
  if (observer_) {
    // Continue waiting for new messages indefinitely as long as there is an
    // interested observer.
    // Order is important here -- any call to observer can potentially end this
    // stream's lifetime, so call `Read` before notifying.
    Read();
    observer_->OnStreamRead(message);
  }
}

void GrpcStream::OnWrite() {
  if (observer_) {
    MaybeWrite(buffered_writer_.DequeueNextWrite());
    // Observer is not interested in this event.
  }
}

void GrpcStream::OnOperationFailed() {
  if (is_grpc_call_finished_) {
    // If a finish operation has been enqueued already (possibly by a previous
    // failed operation), there's nothing to do.
    return;
  }

  const auto deadline =
      std::chrono::steady_clock::now() + fast_finish_timeout_;
  if (!FinishGrpcCall(
          [this](const std::shared_ptr<GrpcCompletion>& completion) {
            Status status = ConvertStatus(*completion->status());
            FinishAndNotify(status);
          },
          deadline)) {
    call_state_->context->TryCancel();
    HandleDrainTimeout(grpc_connection_, /*post_finish=*/false);
    FinishAndNotify(
        Status{Error::kErrorUnavailable,
               "gRPC stream timed out draining pending operations"});
  }
}

void GrpcStream::RemoveCompletion(
    const std::shared_ptr<GrpcCompletion>& to_remove) {
  auto found = std::find(completions_.begin(), completions_.end(), to_remove);
  HARD_ASSERT(found != completions_.end(), "Missing GrpcCompletion");
  completions_.erase(found);
}

std::shared_ptr<GrpcCompletion> GrpcStream::NewCompletion(
    Type tag, const OnSuccess& on_success) {
  // Can't move into lambda until C++14.
  GrpcCompletion::Callback decorated =
      [this, on_success](bool ok,
                         const std::shared_ptr<GrpcCompletion>& completion) {
        RemoveCompletion(completion);

        if (ok) {
          if (on_success) {
            on_success(completion);
          }
        } else {
          // Use the same error-handling for all operations; all errors are
          // unrecoverable.
          LOG_DEBUG("GrpcStream('%x'): operation of type %s failed", this,
                    completion->type());
          OnOperationFailed();
        }
      };

  // For lifetime details, see `GrpcCompletion` class comment.
  auto completion = GrpcCompletion::Create(
      tag, worker_queue_, std::move(decorated), call_state_);
  completions_.push_back(completion);
  return completion;
}

}  // namespace remote
}  // namespace firestore
}  // namespace firebase
