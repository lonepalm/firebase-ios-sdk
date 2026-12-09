/*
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

#import "Firestore/Example/Tests/SpecTests/FSTSyncEngineTestDriver.h"

#include "Firestore/core/src/local/memory_persistence.h"
#include "Firestore/core/src/local/reference_delegate.h"
#include "Firestore/core/src/remote/connectivity_monitor_apple.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/src/remote/watch_change.h"
#include "Firestore/core/test/unit/local/persistence_testing.h"

using firebase::Timestamp;
using firebase::firestore::Error;
using firebase::firestore::nanopb::ByteString;
using firebase::firestore::util::Status;
using remote::WatchTargetChangeState;

@interface FSTWatchPacingTests : XCTestCase
@end

@implementation FSTWatchPacingTests {
  FSTSyncEngineTestDriver *_driver;
  size_t _reconnectLimit;
  size_t _foregroundLimit;
}

- (void)setUp {
  [super setUp];
  _reconnectLimit = remote::MaxReconnectInFlightWatchTargets();
  _foregroundLimit = remote::MaxForegroundInFlightWatchTargets();
  remote::SetWatchTargetPacingLimits(1, 1);
  _driver = [[FSTSyncEngineTestDriver alloc]
                initWithPersistence:local::MemoryPersistenceWithLruGcForTesting()
                            eagerGC:NO
                  convertToPipeline:NO
                        initialUser:credentials::User::Unauthenticated()
                  outstandingWrites:{}
      maxConcurrentLimboResolutions:1];
  [_driver start];
}

- (void)tearDown {
  remote::SetConnectivityDiagnosticHandler(nil);
  remote::SetReadEventHandler(nil);
  [_driver shutdown];
  remote::SetWatchTargetPacingLimits(_reconnectLimit, _foregroundLimit);
  [super tearDown];
}

- (model::TargetId)listen:(const core::Query &)query {
  return [_driver addUserListenerWithQuery:query options:core::ListenOptions::DefaultOptions()];
}

- (void)send:(WatchTargetChangeState)state targets:(std::vector<model::TargetId>)ids {
  [_driver receiveWatchChange:remote::WatchTargetChange(state, std::move(ids))
              snapshotVersion:model::SnapshotVersion::None()];
}

- (void)testReattachBehindQueuedRemovalKeepsItsResumeToken {
  core::Query blocker(model::ResourcePath::FromString("blocker"));
  core::Query messages(model::ResourcePath::FromString("messages"));
  auto first = [self listen:blocker];
  auto second = [self listen:messages];
  [self send:WatchTargetChangeState::Added targets:{first, second}];
  [self send:WatchTargetChangeState::Current targets:{first, second}];
  ByteString original("before-detach");
  [_driver
      receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {}, original)
         snapshotVersion:model::SnapshotVersion(Timestamp(1, 0))];

  [_driver removeUserListenerWithQuery:blocker];
  [_driver removeUserListenerWithQuery:messages];
  auto key = model::DocumentKey::FromPathString("messages/new");
  auto version = model::SnapshotVersion(Timestamp(2, 0));
  auto doc = model::MutableDocument::FoundDocument(key, version, model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({second}, {}, key, doc)
              snapshotVersion:model::SnapshotVersion::None()];
  XCTAssertEqual([self listen:messages], second);
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("after-missed-edit"))
              snapshotVersion:version];
  [self send:WatchTargetChangeState::Removed targets:{first}];
  [self send:WatchTargetChangeState::Removed targets:{second}];
  const auto &targets = [_driver activeTargets];
  XCTAssertTrue(targets.count(second));
  if (targets.count(second)) XCTAssertTrue(targets.at(second).resume_token() == original);
}

- (void)testOldRejectionCannotTerminateReplacement {
  core::Query messages(model::ResourcePath::FromString("messages"));
  auto target = [self listen:messages];
  [_driver removeUserListenerWithQuery:messages];
  XCTAssertEqual([self listen:messages], target);
  remote::WatchTargetChange rejected(WatchTargetChangeState::Removed, {target},
                                     Status(Error::kErrorPermissionDenied, "denied"));
  [_driver receiveWatchChange:rejected snapshotVersion:model::SnapshotVersion::None()];
  XCTAssertTrue([_driver activeTargets].count(target));
  if (![_driver activeTargets].count(target)) return;
  for (FSTQueryEvent *event in [_driver capturedEventsSinceLastCall]) {
    XCTAssertNil(event.error);
  }

  // An actual rejection of the replacement still reaches its listener.
  [_driver receiveWatchChange:rejected snapshotVersion:model::SnapshotVersion::None()];
  XCTAssertEqual([_driver capturedEventsSinceLastCall].lastObject.error.code,
                 static_cast<NSInteger>(Error::kErrorPermissionDenied));
}

- (void)testRejectionBeforeQueuedRemovalIsSentReusesTheOpenStream {
  core::Query blocker(model::ResourcePath::FromString("blocker"));
  core::Query messages(model::ResourcePath::FromString("messages"));
  auto first = [self listen:blocker];
  auto second = [self listen:messages];
  [self send:WatchTargetChangeState::Added targets:{first, second}];
  [self send:WatchTargetChangeState::Current targets:{first, second}];
  [_driver removeUserListenerWithQuery:blocker];
  [_driver removeUserListenerWithQuery:messages];
  XCTAssertEqual([self listen:messages], second);
  [_driver
      receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Removed, {second},
                                                   Status(Error::kErrorPermissionDenied, "denied"))
         snapshotVersion:model::SnapshotVersion::None()];
  XCTAssertEqual(_driver.watchStreamRequestCount, 3);
  [self send:WatchTargetChangeState::Removed targets:{first}];
  XCTAssertTrue([_driver activeTargets].count(second));
  for (FSTQueryEvent *event in [_driver capturedEventsSinceLastCall]) {
    XCTAssertNil(event.error);
  }
}

- (void)checkRemovalSlotWithPendingMismatch:(BOOL)mismatch {
  core::Query messages(model::ResourcePath::FromString("messages"));
  auto original = [self listen:messages];
  [self send:WatchTargetChangeState::Added targets:{original}];
  [self send:WatchTargetChangeState::Current targets:{original}];
  if (mismatch) {
    remote::ExistenceFilterWatchChange change(remote::ExistenceFilter(1, absl::nullopt), original);
    [_driver receiveWatchChange:change snapshotVersion:model::SnapshotVersion::None()];
  }

  [_driver removeUserListenerWithQuery:messages];
  XCTAssertFalse([_driver activeTargets].count(original));
  XCTAssertEqual([self listen:messages], original);
  auto first = [self listen:core::Query(model::ResourcePath::FromString("users/first"))];
  XCTAssertTrue([_driver activeTargets].count(first));

  // Apply the snapshot while the old removal and the first document listen occupy both slots.
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("boundary"))
              snapshotVersion:model::SnapshotVersion(Timestamp(1, 0))];
  auto second = [self listen:core::Query(model::ResourcePath::FromString("users/second"))];
  XCTAssertEqual(_driver.watchStreamRequestCount, 2);
  XCTAssertFalse([_driver activeTargets].count(second));

  [self send:WatchTargetChangeState::Removed targets:{original}];
  XCTAssertEqual(_driver.watchStreamRequestCount, 3);
  [self send:WatchTargetChangeState::Added targets:{first}];
  [self send:WatchTargetChangeState::Current targets:{first}];
  XCTAssertEqual(_driver.watchStreamRequestCount, 4);
  XCTAssertTrue([_driver activeTargets].count(second));
  XCTAssertTrue([_driver activeTargets].count(original));
}

- (void)testRemovalOccupiesSlotUntilAcknowledged {
  [self checkRemovalSlotWithPendingMismatch:NO];
}

- (void)testExistenceFilterMismatchPreservesPendingRemovalSlot {
  [self checkRemovalSlotWithPendingMismatch:YES];
}

- (void)testPersistentListenerJoiningWhileTrackingIsOffClearsOneShotAttribution {
  NSMutableArray<NSString *> *kinds = [NSMutableArray array];
  void (^handler)(NSDictionary<NSString *, id> *) = ^(NSDictionary<NSString *, id> *event) {
    [kinds addObject:event[@"kind"]];
  };
  remote::SetReadEventHandler(handler);
  core::Query query(model::ResourcePath::FromString("shared"));
  auto target = [_driver addUserListenerWithQuery:query
                                          options:core::ListenOptions(false, false, true)];
  XCTAssertEqualObjects(kinds, (@[ @"oneshot_target_sent" ]));
  remote::SetReadEventHandler(nil);
  XCTAssertEqual([self listen:query], target);
  remote::SetReadEventHandler(handler);
  [self send:WatchTargetChangeState::Added targets:{target}];
  [self send:WatchTargetChangeState::Current targets:{target}];
  XCTAssertEqualObjects(kinds.lastObject, @"listen_empty");
}

- (void)testOneShotQueuedBeforeTrackingIsEnabled {
  [_driver disableNetwork];
  core::Query query(model::ResourcePath::FromString("oneShot"));
  [_driver addUserListenerWithQuery:query options:core::ListenOptions(false, false, true)];
  NSMutableArray<NSString *> *kinds = [NSMutableArray array];
  remote::SetReadEventHandler(^(NSDictionary<NSString *, id> *event) {
    [kinds addObject:event[@"kind"]];
  });
  [_driver enableNetwork];
  XCTAssertEqualObjects(kinds, (@[ @"oneshot_target_sent" ]));
  [_driver removeUserListenerWithQuery:query];
}

- (void)testBroadcastResetBeforeAddAckDoesNotRestartConsistentSnapshotWait {
  XCTestExpectation *progress = [self expectationWithDescription:@"Progress after RESET"];
  remote::SetConnectivityDiagnosticHandler(^(NSDictionary<NSString *, id> *event) {
    if ([event[@"stage"] isEqual:@"progress"]) {
      XCTAssertEqualObjects(event[@"unacknowledged_targets"], @1);
      XCTAssertEqualObjects(event[@"pending_current_targets"], @1);
      XCTAssertEqualObjects(event[@"awaiting_consistent_snapshot"], @NO);
      [progress fulfill];
    }
  });
  core::Query query(model::ResourcePath::FromString("unacknowledged"));
  [self listen:query];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {})
              snapshotVersion:model::SnapshotVersion(Timestamp(1, 0))];
  [self send:WatchTargetChangeState::Reset targets:{}];
  [_driver runTimer:firebase::firestore::util::TimerId::ListenStreamDiagnostic];
  [self waitForExpectations:@[ progress ] timeout:2];
  [_driver removeUserListenerWithQuery:query];
}

- (void)testBroadcastResetCountsOnlyAcknowledgedEmptyTargets {
  NSMutableArray<NSString *> *emptyPaths = [NSMutableArray array];
  remote::SetReadEventHandler(^(NSDictionary<NSString *, id> *event) {
    if ([event[@"kind"] isEqual:@"listen_empty"]) [emptyPaths addObject:event[@"path"]];
  });
  auto active = [self listen:core::Query(model::ResourcePath::FromString("active"))];
  [self send:WatchTargetChangeState::Added targets:{active}];
  [self send:WatchTargetChangeState::Current targets:{active}];
  [emptyPaths removeAllObjects];
  auto pending = [self listen:core::Query(model::ResourcePath::FromString("pending"))];
  [self send:WatchTargetChangeState::Reset targets:{}];
  [self send:WatchTargetChangeState::Current targets:{}];
  XCTAssertEqualObjects(emptyPaths, (@[ @"active" ]));
  [self send:WatchTargetChangeState::Added targets:{pending}];
  [self send:WatchTargetChangeState::Current targets:{pending}];
  XCTAssertEqualObjects(emptyPaths, (@[ @"active", @"pending" ]));
}

- (void)testWatchTargetPacingDisabledMatchesUpstreamAndPreservesDiagnostics {
  const bool previousEnabled = remote::WatchTargetPacingEnabled();
  remote::SetWatchTargetPacingEnabled(false);
  FSTSyncEngineTestDriver *unpaced = [[FSTSyncEngineTestDriver alloc]
                initWithPersistence:local::MemoryPersistenceWithLruGcForTesting()
                            eagerGC:NO
                  convertToPipeline:NO
                        initialUser:credentials::User::Unauthenticated()
                  outstandingWrites:{}
      maxConcurrentLimboResolutions:1];
  @try {
    [unpaced start];
    NSMutableArray<NSString *> *readKinds = [NSMutableArray array];
    remote::SetReadEventHandler(^(NSDictionary<NSString *, id> *event) {
      [readKinds addObject:event[@"kind"]];
    });

    auto listen = [&](const std::string &path) {
      return [unpaced addUserListenerWithQuery:core::Query(model::ResourcePath::FromString(path))
                                       options:core::ListenOptions::DefaultOptions()];
    };
    auto t1 = listen("a");
    auto t2 = listen("b");
    auto t3 = listen("c");
    auto t4 = listen("users/doc1");
    // Even with (1, 1) pacing limits active in setUp, all 4 targets are sent immediately.
    XCTAssertEqual(unpaced.watchStreamRequestCount, 4);
    XCTAssertEqual(unpaced.queuedWatchTargetCount, 0u);
    XCTAssertEqual([unpaced activeTargets].size(), 4u);
    XCTAssertEqualObjects(readKinds, (@[
                            @"listen_target_sent", @"listen_target_sent", @"listen_target_sent",
                            @"listen_target_sent"
                          ]));

    // Broadcast Reset + Current still attributes listen_empty read events when unpaced.
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Added,
                                                          {t1, t2, t3, t4})
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Current, {})
                snapshotVersion:model::SnapshotVersion::None()];
    [readKinds removeAllObjects];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Reset, {})
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Current, {})
                snapshotVersion:model::SnapshotVersion::None()];
    XCTAssertEqual(readKinds.count, 4u);
    for (NSString *kind in readKinds) {
      XCTAssertEqualObjects(kind, @"listen_empty");
    }

    // Reconnect replays all active targets immediately with zero queuing.
    [unpaced disableNetwork];
    [unpaced enableNetwork];
    XCTAssertEqual(unpaced.queuedWatchTargetCount, 0u);
    XCTAssertEqual([unpaced activeTargets].size(), 4u);

    // Existence-filter mismatch clears the resume token and immediately unwatch+rewatches.
    const int beforeMismatch = unpaced.watchStreamRequestCount;
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Added, {t1})
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Current, {t1})
                snapshotVersion:model::SnapshotVersion::None()];
    ByteString beforeToken("before-mismatch");
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                          beforeToken)
                snapshotVersion:model::SnapshotVersion(Timestamp(1, 0))];
    const size_t eventsBeforeMismatch = [unpaced watchStreamEvents].size();
    [unpaced receiveWatchChange:remote::ExistenceFilterWatchChange(
                                    remote::ExistenceFilter(1, absl::nullopt), t1)
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {})
                snapshotVersion:model::SnapshotVersion(Timestamp(2, 0))];
    XCTAssertEqual(unpaced.watchStreamRequestCount, beforeMismatch + 1);
    XCTAssertEqual(unpaced.queuedWatchTargetCount, 0u);
    const auto &events = [unpaced watchStreamEvents];
    XCTAssertEqual(events.size(), eventsBeforeMismatch + 2u);
    if (events.size() >= eventsBeforeMismatch + 2u) {
      XCTAssertEqual(events[eventsBeforeMismatch], "unwatch:" + std::to_string(t1));
      XCTAssertEqual(events[eventsBeforeMismatch + 1], "watch:" + std::to_string(t1));
    }
    const auto &targetsAfterMismatch = [unpaced activeTargets];
    XCTAssertTrue(targetsAfterMismatch.count(t1));
    if (targetsAfterMismatch.count(t1)) {
      XCTAssertEqual(targetsAfterMismatch.at(t1).purpose(),
                     local::QueryPurpose::ExistenceFilterMismatch);
      XCTAssertTrue(targetsAfterMismatch.at(t1).resume_token().empty());
    }

    // Rejection delivers the error and cleans up the target immediately.
    [unpaced receiveWatchChange:remote::WatchTargetChange(
                                    WatchTargetChangeState::Removed, {t4},
                                    Status(Error::kErrorPermissionDenied, "denied"))
                snapshotVersion:model::SnapshotVersion::None()];
    XCTAssertEqual([unpaced capturedEventsSinceLastCall].lastObject.error.code,
                   static_cast<NSInteger>(Error::kErrorPermissionDenied));
    XCTAssertFalse([unpaced activeTargets].count(t4));

    // Detaching remaining targets unwatches them immediately.
    [unpaced removeUserListenerWithQuery:core::Query(model::ResourcePath::FromString("a"))];
    [unpaced removeUserListenerWithQuery:core::Query(model::ResourcePath::FromString("b"))];
    [unpaced removeUserListenerWithQuery:core::Query(model::ResourcePath::FromString("c"))];
    XCTAssertTrue([unpaced activeTargets].empty());
    XCTAssertEqual(unpaced.queuedWatchTargetCount, 0u);
  } @finally {
    remote::SetReadEventHandler(nil);
    [unpaced shutdown];
    remote::SetWatchTargetPacingEnabled(previousEnabled);
  }
}

- (void)testUnpacedReattachIgnoresStaleAddAndCurrentInReadAndStreamDiagnostics {
  const bool previousEnabled = remote::WatchTargetPacingEnabled();
  remote::SetWatchTargetPacingEnabled(false);
  FSTSyncEngineTestDriver *unpaced = [[FSTSyncEngineTestDriver alloc]
                initWithPersistence:local::MemoryPersistenceWithLruGcForTesting()
                            eagerGC:NO
                  convertToPipeline:NO
                        initialUser:credentials::User::Unauthenticated()
                  outstandingWrites:{}
      maxConcurrentLimboResolutions:1];
  @try {
    [unpaced start];
    NSMutableArray<NSString *> *readKinds = [NSMutableArray array];
    remote::SetReadEventHandler(^(NSDictionary<NSString *, id> *event) {
      [readKinds addObject:event[@"kind"]];
    });
    XCTestExpectation *progressSeen =
        [self expectationWithDescription:@"Progress reports replacement awaiting CURRENT"];
    XCTestExpectation *targetsCurrentSeen =
        [self expectationWithDescription:@"Replacement reaches CURRENT"];
    remote::SetConnectivityDiagnosticHandler(^(NSDictionary<NSString *, id> *event) {
      if ([event[@"stage"] isEqual:@"progress"]) {
        XCTAssertEqualObjects(event[@"unacknowledged_targets"], @0);
        XCTAssertEqualObjects(event[@"pending_current_targets"], @1);
        [progressSeen fulfill];
      } else if ([event[@"stage"] isEqual:@"targets_current"]) {
        XCTAssertEqualObjects(event[@"pending_current_targets"], @0);
        [targetsCurrentSeen fulfill];
      }
    });

    core::Query query(model::ResourcePath::FromString("reused"));
    core::ListenOptions oneShot(false, false, true);
    // Start a persistent listen, detach it, and immediately replace with a one-shot on the same ID.
    auto first = [unpaced addUserListenerWithQuery:query
                                           options:core::ListenOptions::DefaultOptions()];
    [unpaced removeUserListenerWithQuery:query];
    auto replacement = [unpaced addUserListenerWithQuery:query options:oneShot];
    XCTAssertEqual(replacement, first);

    // Deliver stale replies (including a document) from the detached persistent listen before its
    // removal ack: document read must be attributed to the retired persistent listen, and stale
    // ADDED/CURRENT must neither emit oneshot_empty nor mark the replacement current.
    auto oldKey = model::DocumentKey::FromPathString("reused/old");
    auto oldVersion = model::SnapshotVersion(Timestamp(1, 0));
    auto oldDoc = model::MutableDocument::FoundDocument(oldKey, oldVersion, model::ObjectValue{});
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Added, {first})
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::DocumentWatchChange({first}, {}, oldKey, oldDoc)
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Current, {first})
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Removed, {first})
                snapshotVersion:model::SnapshotVersion::None()];
    XCTAssertEqualObjects(readKinds,
                          (@[ @"listen_target_sent", @"oneshot_target_sent", @"listen_doc" ]));

    // Replacement is acknowledged, but has not received CURRENT yet: progress must still show 1.
    [unpaced
        receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Added, {replacement})
           snapshotVersion:model::SnapshotVersion::None()];
    [unpaced runTimer:firebase::firestore::util::TimerId::ListenStreamDiagnostic];
    [self waitForExpectations:@[ progressSeen ] timeout:2];

    // Replacement receives a document and reaches CURRENT: attributed as oneshot_doc, no empty.
    auto key = model::DocumentKey::FromPathString("reused/doc");
    auto version = model::SnapshotVersion(Timestamp(2, 0));
    auto doc = model::MutableDocument::FoundDocument(key, version, model::ObjectValue{});
    [unpaced receiveWatchChange:remote::DocumentWatchChange({replacement}, {}, key, doc)
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced
        receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Current, {replacement})
           snapshotVersion:model::SnapshotVersion::None()];
    [self waitForExpectations:@[ targetsCurrentSeen ] timeout:2];
    XCTAssertEqualObjects(
        readKinds,
        (@[ @"listen_target_sent", @"oneshot_target_sent", @"listen_doc", @"oneshot_doc" ]));

    [unpaced removeUserListenerWithQuery:query];
  } @finally {
    remote::SetConnectivityDiagnosticHandler(nil);
    remote::SetReadEventHandler(nil);
    [unpaced shutdown];
    remote::SetWatchTargetPacingEnabled(previousEnabled);
  }
}

- (void)testDisablingAndReenablingDiagnosticsResetsStalePendingAckCounts {
  const bool previousEnabled = remote::WatchTargetPacingEnabled();
  remote::SetWatchTargetPacingEnabled(false);
  FSTSyncEngineTestDriver *unpaced = [[FSTSyncEngineTestDriver alloc]
                initWithPersistence:local::MemoryPersistenceWithLruGcForTesting()
                            eagerGC:NO
                  convertToPipeline:NO
                        initialUser:credentials::User::Unauthenticated()
                  outstandingWrites:{}
      maxConcurrentLimboResolutions:1];
  @try {
    [unpaced start];
    remote::SetConnectivityDiagnosticHandler(^(NSDictionary<NSString *, id> *){
    });

    core::Query query(model::ResourcePath::FromString("reusedAfterToggle"));
    auto first = [unpaced addUserListenerWithQuery:query
                                           options:core::ListenOptions::DefaultOptions()];
    // Disable diagnostics before ADDED arrives so WatchStream misses the reply, then detach.
    remote::SetConnectivityDiagnosticHandler(nil);
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Added, {first})
                snapshotVersion:model::SnapshotVersion::None()];
    [unpaced removeUserListenerWithQuery:query];
    [unpaced receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Removed, {first})
                snapshotVersion:model::SnapshotVersion::None()];

    // Re-enable diagnostics and reattach the same target ID: its ADDED + CURRENT must complete.
    XCTestExpectation *targetsCurrentSeen =
        [self expectationWithDescription:@"Reattached target reaches CURRENT"];
    remote::SetConnectivityDiagnosticHandler(^(NSDictionary<NSString *, id> *event) {
      if ([event[@"stage"] isEqual:@"targets_current"]) {
        XCTAssertEqualObjects(event[@"pending_current_targets"], @0);
        [targetsCurrentSeen fulfill];
      }
    });
    auto replacement = [unpaced addUserListenerWithQuery:query
                                                 options:core::ListenOptions::DefaultOptions()];
    XCTAssertEqual(replacement, first);
    [unpaced
        receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Added, {replacement})
           snapshotVersion:model::SnapshotVersion::None()];
    [unpaced
        receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::Current, {replacement})
           snapshotVersion:model::SnapshotVersion::None()];
    [self waitForExpectations:@[ targetsCurrentSeen ] timeout:2];
    [unpaced removeUserListenerWithQuery:query];
  } @finally {
    remote::SetConnectivityDiagnosticHandler(nil);
    [unpaced shutdown];
    remote::SetWatchTargetPacingEnabled(previousEnabled);
  }
}

- (void)testStaleAndFreshResumedNonLimitReadTracking {
  remote::SetWatchTargetPacingLimits(10, 10);
  NSMutableArray<NSDictionary<NSString *, id> *> *events = [NSMutableArray array];
  remote::SetReadEventHandler(^(NSDictionary<NSString *, id> *event) {
    [events addObject:event];
  });

  core::Query items(model::ResourcePath::FromString("users/u1/media/2026_49/items"));
  core::Query emptyItems(model::ResourcePath::FromString("users/u1/media/2026_50/items"));
  auto tItems = [self listen:items];
  auto tEmpty = [self listen:emptyItems];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  auto docA = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("users/u1/media/2026_49/items/a"),
      model::SnapshotVersion(Timestamp(500, 0)), model::ObjectValue{});
  auto docB = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("users/u1/media/2026_49/items/b"),
      model::SnapshotVersion(Timestamp(900, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tItems}, {}, docA.key(), docA)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tItems}, {}, docB.key(), docB)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-1000"))
              snapshotVersion:model::SnapshotVersion(Timestamp(1000, 0))];

  // Fresh resume (<30m): unchanged non-limit and empty targets emit 0 data reads.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(2, absl::nullopt), tItems)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(0, absl::nullopt), tEmpty)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-1300"))
              snapshotVersion:model::SnapshotVersion(Timestamp(1300, 0))];
  NSInteger freshDocs = 0, freshEmpty = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) freshDocs += [ev[@"count"] integerValue];
    if ([ev[@"kind"] isEqual:@"listen_empty"]) freshEmpty += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(freshDocs, 0);
  XCTAssertEqual(freshEmpty, 0);

  // Stale resume (>=30m): unchanged non-limit bills expectedCount (2); empty bills 1 empty read.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(2, absl::nullopt), tItems)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(0, absl::nullopt), tEmpty)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-3200"))
              snapshotVersion:model::SnapshotVersion(Timestamp(3200, 0))];
  NSInteger staleDocs = 0, staleEmpty = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) staleDocs += [ev[@"count"] integerValue];
    if ([ev[@"kind"] isEqual:@"listen_empty"]) staleEmpty += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(staleDocs, 2);
  XCTAssertEqual(staleEmpty, 1);

  // Stale resume with 1 modified doc on wire: bills 1 wire + 1 remaining = 2 total (no double count).
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  auto docAUpdated = model::MutableDocument::FoundDocument(
      docA.key(), model::SnapshotVersion(Timestamp(4000, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tItems}, {}, docAUpdated.key(), docAUpdated)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(2, absl::nullopt), tItems)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(0, absl::nullopt), tEmpty)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-5200"))
              snapshotVersion:model::SnapshotVersion(Timestamp(5200, 0))];
  NSInteger staleDeltaDocs = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) staleDeltaDocs += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(staleDeltaDocs, 2);

  // Stale resume with 1 newly added doc (2 cached -> 3 on server): 1 wire + 2 unchanged = 3 total.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  auto docC = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("items/c"),
      model::SnapshotVersion(Timestamp(7100, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tItems}, {}, docC.key(), docC)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(3, absl::nullopt), tItems)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(0, absl::nullopt), tEmpty)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-7200"))
              snapshotVersion:model::SnapshotVersion(Timestamp(7200, 0))];
  NSInteger staleAddedDocs = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) staleAddedDocs += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(staleAddedDocs, 3);

  // Stale resume with 1 deleted doc (3 cached -> 2 on server): delete is unbilled, bills 2 remaining.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  auto docCDeleted = model::MutableDocument::NoDocument(
      docC.key(), model::SnapshotVersion(Timestamp(9100, 0)));
  [_driver receiveWatchChange:remote::DocumentWatchChange({}, {tItems}, docC.key(), docCDeleted)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(2, absl::nullopt), tItems)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(0, absl::nullopt), tEmpty)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-9200"))
              snapshotVersion:model::SnapshotVersion(Timestamp(9200, 0))];
  NSInteger staleDeletedDocs = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) staleDeletedDocs += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(staleDeletedDocs, 2);

  // Stale resume with 1 found doc updated out of filter (2 cached -> 1 on server): 1 removed + 1 unchanged = 2.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems, tEmpty}];
  auto docBOut = model::MutableDocument::FoundDocument(
      docB.key(), model::SnapshotVersion(Timestamp(11100, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({}, {tItems}, docB.key(), docBOut)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(1, absl::nullopt), tItems)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::ExistenceFilterWatchChange(remote::ExistenceFilter(0, absl::nullopt), tEmpty)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-11200"))
              snapshotVersion:model::SnapshotVersion(Timestamp(11200, 0))];
  NSInteger staleRemovedOutDocs = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) staleRemovedOutDocs += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(staleRemovedOutDocs, 2);

  // Stale resume without ExistenceFilter where the last cached doc is deleted:
  // bills 1 empty read (not 1 stale doc read), and a post-CURRENT live add before NoChange bills 1 doc.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tItems}];
  auto docADeleted = model::MutableDocument::NoDocument(
      docA.key(), model::SnapshotVersion(Timestamp(13100, 0)));
  [_driver receiveWatchChange:remote::DocumentWatchChange({}, {tItems}, docA.key(), docADeleted)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tItems}];
  auto docLive = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("items/live"),
      model::SnapshotVersion(Timestamp(13150, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tItems}, {}, docLive.key(), docLive)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-13200"))
              snapshotVersion:model::SnapshotVersion(Timestamp(13200, 0))];
  NSInteger filterlessDocs = 0, filterlessEmpty = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) filterlessDocs += [ev[@"count"] integerValue];
    if ([ev[@"kind"] isEqual:@"listen_empty"]) filterlessEmpty += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(filterlessDocs, 1);
  XCTAssertEqual(filterlessEmpty, 1);
}

- (void)testFreshAndStaleResumedLimitQueryReadTracking {
  remote::SetWatchTargetPacingLimits(10, 10);
  NSMutableArray<NSDictionary<NSString *, id> *> *events = [NSMutableArray array];
  remote::SetReadEventHandler(^(NSDictionary<NSString *, id> *event) {
    [events addObject:event];
  });

  core::Query likes = core::Query(model::ResourcePath::FromString("receivedLikes")).WithLimitToFirst(10);
  core::Query emptyLimit = core::Query(model::ResourcePath::FromString("messages")).WithLimitToFirst(1);
  auto tLikes = [self listen:likes];
  auto tEmpty = [self listen:emptyLimit];
  [self send:WatchTargetChangeState::Added targets:{tLikes, tEmpty}];
  auto d1 = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("receivedLikes/1"),
      model::SnapshotVersion(Timestamp(500, 0)), model::ObjectValue{});
  auto d2 = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("receivedLikes/2"),
      model::SnapshotVersion(Timestamp(900, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d1.key(), d1)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d2.key(), d2)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tLikes, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-1000"))
              snapshotVersion:model::SnapshotVersion(Timestamp(1000, 0))];

  // Fresh resume (<30m): server sends Reset + 2 cached unchanged replays (d1, d2) +
  // 1 older uncached doc sliding into the limit window (dOlder, v400 <= 1000) + 1 new doc (d3);
  // empty sends Reset. Cached unchanged replays are unbilled; dOlder and d3 are billed (2).
  // Then after target CURRENT (before global NoChange), another doc with version <= resume_version
  // must also be billed (1) rather than suppressed (total = 3).
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tLikes, tEmpty}];
  [self send:WatchTargetChangeState::Reset targets:{tLikes, tEmpty}];
  auto dOlder = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("receivedLikes/older"),
      model::SnapshotVersion(Timestamp(400, 0)), model::ObjectValue{});
  auto d3 = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("receivedLikes/3"),
      model::SnapshotVersion(Timestamp(1200, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d1.key(), d1)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d2.key(), d2)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, dOlder.key(), dOlder)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d3.key(), d3)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tLikes, tEmpty}];
  // Live doc arriving after CURRENT but before the global NoChange snapshot must not be suppressed.
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d1.key(), d1)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-1300"))
              snapshotVersion:model::SnapshotVersion(Timestamp(1300, 0))];
  NSInteger freshDocs = 0, freshEmpty = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) freshDocs += [ev[@"count"] integerValue];
    if ([ev[@"kind"] isEqual:@"listen_empty"]) freshEmpty += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(freshDocs, 3);
  XCTAssertEqual(freshEmpty, 0);

  // Subsequent live update after CURRENT (even an older doc sliding back in) is billed normally.
  [events removeAllObjects];
  auto d0 = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("receivedLikes/0"),
      model::SnapshotVersion(Timestamp(400, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d0.key(), d0)
              snapshotVersion:model::SnapshotVersion::None()];
  NSInteger liveDocs = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) liveDocs += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(liveDocs, 1);

  // Stale resume (>=30m): Reset + 2 unchanged replays + 1 new doc = 3 billed reads; empty = 1 empty read.
  [events removeAllObjects];
  [_driver disableNetwork];
  [_driver enableNetwork];
  [self send:WatchTargetChangeState::Added targets:{tLikes, tEmpty}];
  [self send:WatchTargetChangeState::Reset targets:{tLikes, tEmpty}];
  auto d4 = model::MutableDocument::FoundDocument(
      model::DocumentKey::FromPathString("receivedLikes/4"),
      model::SnapshotVersion(Timestamp(3500, 0)), model::ObjectValue{});
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d1.key(), d1)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d2.key(), d2)
              snapshotVersion:model::SnapshotVersion::None()];
  [_driver receiveWatchChange:remote::DocumentWatchChange({tLikes}, {}, d4.key(), d4)
              snapshotVersion:model::SnapshotVersion::None()];
  [self send:WatchTargetChangeState::Current targets:{tLikes, tEmpty}];
  [_driver receiveWatchChange:remote::WatchTargetChange(WatchTargetChangeState::NoChange, {},
                                                        ByteString("rt-4000"))
              snapshotVersion:model::SnapshotVersion(Timestamp(4000, 0))];
  NSInteger staleDocs = 0, staleEmpty = 0;
  for (NSDictionary *ev in events) {
    if ([ev[@"kind"] isEqual:@"listen_doc"]) staleDocs += [ev[@"count"] integerValue];
    if ([ev[@"kind"] isEqual:@"listen_empty"]) staleEmpty += [ev[@"count"] integerValue];
  }
  XCTAssertEqual(staleDocs, 3);
  XCTAssertEqual(staleEmpty, 1);
}
@end
