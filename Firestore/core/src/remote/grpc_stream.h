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

#ifndef FIRESTORE_CORE_SRC_REMOTE_GRPC_STREAM_H_
#define FIRESTORE_CORE_SRC_REMOTE_GRPC_STREAM_H_

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "Firestore/core/src/remote/grpc_call.h"
#include "Firestore/core/src/remote/grpc_completion.h"
#include "Firestore/core/src/remote/grpc_stream_observer.h"
#include "Firestore/core/src/util/async_queue.h"
#include "Firestore/core/src/util/status_fwd.h"
#include "Firestore/core/src/util/warnings.h"
#include "absl/types/optional.h"
#include "grpcpp/client_context.h"
#include "grpcpp/support/byte_buffer.h"

SUPPRESS_DOCUMENTATION_WARNINGS_BEGIN()
#include "grpcpp/generic/generic_stub.h"
SUPPRESS_END()

namespace firebase {
namespace firestore {
namespace remote {

class GrpcConnection;
class GrpcStream;

namespace internal {

struct BufferedWrite {
  grpc::ByteBuffer message;
  grpc::WriteOptions options;
};

/**
 * `BufferedWriter` accepts serialized protos ("writes") on its queue and
 * writes them to the gRPC stream one by one. Only one write
 * may be in progress ("active") at any given time.
 *
 * Writes are put on the queue using `EnqueueWrite`; if no other write is
 * currently in progress, a write will be issued with the given proto
 * immediately, otherwise, the proto will be "buffered" (put on the queue in
 * this `BufferedWriter`). When a write becomes active, a `StreamWrite`
 * operation is created with the proto and immediately executed; a write is
 * active from the moment it is executed and until `DequeueNextWrite` is called
 * on the `BufferedWriter`. `DequeueNextWrite` makes the next write active, if
 * any.
 *
 * `BufferedWriter` does not store any of the operations it creates.
 *
 * This class exists to help Firestore streams adhere to the gRPC requirement
 * that only one write operation may be active at any given time.
 */
class BufferedWriter {
 public:
  // Retro-only aggregate state, allocated only for an opted-in listen stream.
  // Completion timings include delivery onto the Firestore worker queue; they
  // are NOT server acknowledgements or proof of bytes arriving at the server.
  struct Diagnostics {
    uint64_t generation = 0;
    uint64_t enqueued = 0;
    uint64_t started = 0;
    uint64_t completed = 0;
    size_t max_queued = 0;
    double busy_at = 0;
    double active_at = 0;
    double last_completed_at = 0;
    double last_write_ms = 0;
    double max_write_ms = 0;
  };
  void EnableDiagnostics(uint64_t generation);
  const Diagnostics* GetDiagnostics() const;

  // Returns the newly-created write operation if the given `write` became
  // active, null pointer otherwise.
  absl::optional<BufferedWrite> EnqueueWrite(grpc::ByteBuffer&& message,
                                             const grpc::WriteOptions& options);

  absl::optional<BufferedWrite> EnqueueWrite(grpc::ByteBuffer&& write) {
    return EnqueueWrite(std::move(write), grpc::WriteOptions{});
  }

  // Returns the newly-created write operation if there was a next write in the
  // queue, or nullptr if the queue was empty.
  absl::optional<BufferedWrite> DequeueNextWrite();

 private:
  absl::optional<BufferedWrite> TryStartWrite();

  std::unique_ptr<Diagnostics> diagnostics_;
  std::queue<BufferedWrite> queue_;
  bool has_active_write_ = false;
};

}  // namespace internal

/**
 * A gRPC bidirectional stream that notifies the given `observer` about stream
 * events.
 *
 * The stream has to be explicitly opened (via `Start`) before it can be used.
 * The stream is always listening for new messages from the server. The stream
 * can be used to send messages to the server (via `Write`); messages are queued
 * and sent out one by one. Both sent and received messages are raw bytes;
 * serialization and deserialization are left to the caller.
 *
 * The observer will be notified about the following events:
 * - stream has been started;
 * - stream has received a new message from the server;
 * - stream has been interrupted with an error. All errors are unrecoverable.
 *
 * Note that the stream will _not_ notify the observer about finish if the
 * finish was initiated by the client.
 *
 * The stream is disposable; once it finishes, it cannot be restarted.
 *
 * This class is essentially a wrapper over
 * `grpc::GenericClientAsyncReaderWriter`. See the source file for comments on
 * implementation details.
 */
class GrpcStream : public GrpcCall {
 public:
  GrpcStream(std::unique_ptr<grpc::ClientContext> context,
             std::unique_ptr<grpc::GenericClientAsyncReaderWriter> call,
             const std::shared_ptr<util::AsyncQueue>& worker_queue,
             GrpcConnection* grpc_connection,
             GrpcStreamObserver* observer);
  ~GrpcStream() override;

  void Start();

  // Can only be called once the stream has opened.
  void Write(grpc::ByteBuffer&& message);

  /**
   * Writes the given message and indicates to the server that no more write
   * operations will be sent using this stream. It is invalid to call `Write` or
   * `WriteLast` after `WriteLast` was called.
   */
  void WriteLast(grpc::ByteBuffer&& message);

  // Does not produce a notification. Once this method is called, the stream can
  // no longer be used.
  //
  // This is a blocking operation; blocking time is expected to be in the order
  // of tens of milliseconds.
  //
  // Can be called on a stream before it opens.
  void FinishImmediately() override;

  // Like `FinishImmediately`, but will notify the observer.
  void FinishAndNotify(const util::Status& status) override;

  /**
   * Writes the given message and finishes the stream as soon as this final
   * write succeeds. The final write is done on a best-effort basis; the return
   * value indicates whether the final write went through.
   *
   * This is a blocking operation; blocking time is expected to be in the order
   * of tens of milliseconds.
   *
   * Can only be called once the stream has opened.
   */
  bool WriteAndFinish(grpc::ByteBuffer&& message);

  bool IsFinished() const {
    return observer_ == nullptr;
  }

  /**
   * Returns the metadata received from the server.
   *
   * Can only be called once the stream has opened.
   */
  Metadata GetResponseHeaders() const override;

  /** For tests only */
  grpc::ClientContext* context() override {
    return call_state_->context.get();
  }

  void SetFastFinishTimeoutForTesting(std::chrono::milliseconds timeout) {
    fast_finish_timeout_ = timeout;
  }

 private:
  struct CallState {
    // gRPC requires the `context` and `call` objects to be valid until the last
    // gRPC operation associated with this stream finishes. Note that
    // `grpc::ClientContext` is _not_ reference-counted.
    //
    // Important: `call` has to be destroyed before `context`, so declaration
    // order matters here. Despite the unique pointer, `call` is actually
    // a non-owning handle, and the memory it refers to (part of a gRPC memory
    // arena) will be released once `context` (which is owning) is released.
    std::unique_ptr<grpc::ClientContext> context;
    std::unique_ptr<grpc::GenericClientAsyncReaderWriter> call;
  };

  friend class WatchStream;  // Reads opt-in counters on the same worker queue.
  void Read();
  void MaybeWrite(absl::optional<internal::BufferedWrite> maybe_write);
  bool TryLastWrite(grpc::ByteBuffer&& message);

  void Shutdown();
  void UnsetObserver() {
    observer_ = nullptr;
  }
  void MaybeUnregister();

  void OnStart();
  void OnRead(const grpc::ByteBuffer& message);
  void OnWrite();
  void OnOperationFailed();
  void RemoveCompletion(const std::shared_ptr<GrpcCompletion>& to_remove);

  using OnSuccess = std::function<void(const std::shared_ptr<GrpcCompletion>&)>;
  std::shared_ptr<GrpcCompletion> NewCompletion(GrpcCompletion::Type tag,
                                                const OnSuccess& on_success);
  // Finishes the underlying gRPC call. Must always be invoked on any call that
  // was started. Returns true if pending completions drained before `deadline`
  // and `call->Finish` was enqueued; returns false if draining timed out and
  // the stuck call state was detached.
  bool FinishGrpcCall(const OnSuccess& callback,
                      std::chrono::steady_clock::time_point deadline);

  // Blocks until `deadline` for all completions issued by this stream to come
  // off the gRPC completion queue. Returns true if all completions drained; if
  // `deadline` expires, clears `completions_` while each pending
  // `GrpcCompletion` retains `call_state_` until gRPC eventually pops it.
  bool FastFinishCompletionsBlocking(
      std::chrono::steady_clock::time_point deadline);

  void HandleDrainTimeout(GrpcConnection* connection, bool post_finish);

  std::shared_ptr<CallState> call_state_;

  std::shared_ptr<util::AsyncQueue> worker_queue_;
  GrpcConnection* grpc_connection_ = nullptr;
  std::chrono::milliseconds fast_finish_timeout_{kDefaultFastFinishTimeout};

  GrpcStreamObserver* observer_ = nullptr;
  internal::BufferedWriter buffered_writer_;

  std::vector<std::shared_ptr<GrpcCompletion>> completions_;

  // gRPC asserts that a call is finished exactly once.
  bool is_grpc_call_finished_ = false;
  // Set when draining completions times out and gRPC still owns pending ops.
  bool is_detached_ = false;
};

}  // namespace remote
}  // namespace firestore
}  // namespace firebase

#endif  // FIRESTORE_CORE_SRC_REMOTE_GRPC_STREAM_H_
