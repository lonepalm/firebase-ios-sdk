/*
 * Copyright 2026 Google LLC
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

#import <XCTest/XCTest.h>

#include "Firestore/core/src/core/query_listener.h"
#include "Firestore/core/src/remote/connectivity_monitor_apple.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/src/remote/serializer.h"
#include "Firestore/core/src/remote/watch_stream.h"
#include "Firestore/core/src/util/executor_libdispatch.h"
#include "Firestore/core/test/unit/remote/fake_credentials_provider.h"

using namespace firebase::firestore;

namespace {
class NoOpWatchCallback : public remote::WatchStreamCallback {
 public:
  void OnWatchStreamOpen() override {
  }
  void OnWatchStreamChange(const remote::WatchChange&, const model::SnapshotVersion&) override {
  }
  void OnWatchStreamClose(const util::Status&) override {
  }
};
}  // namespace

@interface FSTRetroDiagnosticsTests : XCTestCase
@end

@implementation FSTRetroDiagnosticsTests

- (void)tearDown {
  remote::SetConnectivityDiagnosticHandler(nil);
  remote::SetReadEventHandler(nil);
  [super tearDown];
}

- (void)testTimingFollowsSnapshotOntoCallbackQueueAndExpiresWithHandler {
  void (^handler)(NSDictionary<NSString*, id>*) = ^(NSDictionary<NSString*, id>*) {
  };
  remote::SetConnectivityDiagnosticHandler(handler);
  auto executor = std::make_shared<util::ExecutorLibdispatch>(dispatch_get_main_queue());
  core::QueryOrPipeline query(core::Query(model::ResourcePath::FromString("timing")));
  auto snapshot = core::ViewSnapshot::FromInitialDocuments(
      query, model::DocumentSet(query.Comparator()), model::DocumentKeySet{}, false, false, false);
  int calls = 0;
  double queuedBy = 0;
  XCTestExpectation* done = [self expectationWithDescription:@"Both user callbacks delivered"];
  std::shared_ptr<core::AsyncEventListener<core::ViewSnapshot>> listener;
  listener = core::AsyncEventListener<core::ViewSnapshot>::Create(
      executor, core::EventListener<core::ViewSnapshot>::Create(
                    [&](util::StatusOr<core::ViewSnapshot> value) {
                      XCTAssertTrue(value.ok());
                      auto context = remote::CurrentSnapshotDeliveryDiagnostic();
                      if (++calls == 1) {
                        // This snapshot was queued for the previous handler.
                        XCTAssertEqual(context.generation, 0u);
                      } else {
                        XCTAssertEqual(context.generation, remote::DiagnosticGeneration());
                        XCTAssertGreaterThan(context.ready_at, 0);
                        XCTAssertLessThanOrEqual(context.ready_at, queuedBy);
                        XCTAssertGreaterThanOrEqual(context.delivered_at, queuedBy);
                        listener->Mute();
                      }
                    }));
  listener->OnEvent(snapshot);
  remote::SetConnectivityDiagnosticHandler(handler);
  listener->OnEvent(snapshot);
  queuedBy = remote::DiagnosticNow();
  listener->OnEvent(snapshot);  // Muted from the preceding callback.
  dispatch_async(dispatch_get_main_queue(), ^{
    [done fulfill];
  });
  XCTAssertEqual(remote::CurrentSnapshotDeliveryDiagnostic().generation, 0u);
  [self waitForExpectations:@[ done ] timeout:2];
  XCTAssertEqual(calls, 2);
  XCTAssertEqual(remote::CurrentSnapshotDeliveryDiagnostic().generation, 0u);
}

- (void)testBackoffProgressAndCancellationReportOnlyTheActiveInterval {
  NSMutableArray<NSDictionary*>* events = [NSMutableArray array];
  remote::SetConnectivityDiagnosticHandler(^(NSDictionary<NSString*, id>* event) {
    [events addObject:event];
  });
  auto queue = util::AsyncQueue::Create(util::Executor::CreateSerial("test_watch_backoff"));
  auto auth = std::make_shared<
      remote::FakeCredentialsProvider<credentials::AuthToken, credentials::User>>();
  auto appCheck = std::make_shared<remote::FakeCredentialsProvider<std::string, std::string>>();
  auth->DelayGetToken();
  NoOpWatchCallback callback;
  auto stream = std::make_shared<remote::WatchStream>(
      queue, auth, appCheck, remote::Serializer(model::DatabaseId("test")), nullptr, &callback);
  queue->EnqueueBlocking([&] {
    stream->Start();
    stream->OnStreamFinish(util::Status(Error::kErrorResourceExhausted, "back off"));
    stream->Start();
  });
  queue->RunScheduledOperationsUntil(util::TimerId::ListenStreamDiagnostic);
  queue->EnqueueBlocking([&] {
    stream->Stop();            // Cancels the scheduled retry.
    stream->InhibitBackoff();  // Already stopped.
    stream->Start();
    stream->Stop();
  });
  XCTestExpectation* done = [self expectationWithDescription:@"Main queue drained"];
  dispatch_async(dispatch_get_main_queue(), ^{
    [done fulfill];
  });
  [self waitForExpectations:@[ done ] timeout:2];
  NSMutableArray* cancellations = [NSMutableArray array];
  NSDictionary* progress;
  NSDictionary* lastStart;
  for (NSDictionary* event in events) {
    if ([event[@"stage"] isEqual:@"backoff_cancelled"]) [cancellations addObject:event];
    if ([event[@"stage"] isEqual:@"progress"]) progress = event;
    if ([event[@"stage"] isEqual:@"start"]) lastStart = event;
  }
  XCTAssertEqualObjects(progress[@"in_backoff"], @YES);
  XCTAssertGreaterThan([progress[@"backoff_elapsed_ms"] doubleValue], 0);
  XCTAssertEqual(cancellations.count, 1u);
  XCTAssertGreaterThanOrEqual([cancellations.firstObject[@"backoff_elapsed_ms"] doubleValue],
                              [progress[@"backoff_elapsed_ms"] doubleValue]);
  XCTAssertEqualObjects(lastStart[@"attempt"], @2);
  XCTAssertEqualObjects(lastStart[@"backoff_elapsed_ms"], @0);
}

- (void)testActivePathsTrackEachRemoteRegistrationAcrossHandlerChanges {
  auto make = [](const char* path, core::ListenOptions options) {
    auto listener = core::QueryListener::Create(
        core::QueryOrPipeline(core::Query(model::ResourcePath::FromString(path))), options,
        [](util::StatusOr<core::ViewSnapshot>) {});
    listener->RegisterTracking();
    return listener;
  };
  const auto options = core::ListenOptions::DefaultOptions();
  auto document = make("inventory/doc", options);
  auto oneShot = make("inventory/oneShot", core::ListenOptions(false, false, true));
  auto cache =
      make("inventory/cache", core::ListenOptions::FromOptions(false, core::ListenSource::Cache));
  auto first = make("inventory", options);
  remote::SetReadEventHandler(^(NSDictionary<NSString*, id>*){
  });
  auto second = make("inventory", options);
  auto paths = remote::ActiveListenerPaths();
  XCTAssertTrue([paths[@"document"] containsObject:@"inventory/doc"]);
  XCTAssertFalse([paths[@"document"] containsObject:@"inventory/oneShot"]);
  XCTAssertFalse([paths[@"document"] containsObject:@"inventory/cache"]);
  XCTAssertEqual([[NSCountedSet setWithArray:paths[@"query"]] countForObject:@"inventory"], 2u);
  remote::SetReadEventHandler(nil);
  first->UnregisterTracking();
  document->UnregisterTracking();
  paths = remote::ActiveListenerPaths();
  XCTAssertFalse([paths[@"document"] containsObject:@"inventory/doc"]);
  XCTAssertEqual([[NSCountedSet setWithArray:paths[@"query"]] countForObject:@"inventory"], 1u);
  second->UnregisterTracking();
  XCTAssertFalse([remote::ActiveListenerPaths()[@"query"] containsObject:@"inventory"]);
}

- (void)testGrpcKeepaliveTimeoutFlagConfiguration {
  const int previousTimeout = remote::GrpcKeepaliveTimeoutMs();
  @try {
    XCTAssertEqual(previousTimeout, 10 * 1000);
    remote::SetGrpcKeepaliveTimeoutMs(0);
    XCTAssertEqual(remote::GrpcKeepaliveTimeoutMs(), 0);
    remote::SetGrpcKeepaliveTimeoutMs(-500);
    XCTAssertEqual(remote::GrpcKeepaliveTimeoutMs(), 0);
    remote::SetGrpcKeepaliveTimeoutMs(15 * 1000);
    XCTAssertEqual(remote::GrpcKeepaliveTimeoutMs(), 15 * 1000);
  } @finally {
    remote::SetGrpcKeepaliveTimeoutMs(previousTimeout);
  }
}
@end
