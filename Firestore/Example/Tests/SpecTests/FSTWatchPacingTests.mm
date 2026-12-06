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
@end
