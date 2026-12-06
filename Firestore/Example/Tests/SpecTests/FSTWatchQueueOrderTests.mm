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
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/test/unit/local/persistence_testing.h"

@interface FSTWatchQueueOrderTests : XCTestCase
@end

@implementation FSTWatchQueueOrderTests {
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
  [_driver shutdown];
  remote::SetWatchTargetPacingLimits(_reconnectLimit, _foregroundLimit);
  [super tearDown];
}

- (model::TargetId)listen:(const std::string &)path {
  return [_driver addUserListenerWithQuery:core::Query(model::ResourcePath::FromString(path))
                                   options:core::ListenOptions::DefaultOptions()];
}

- (void)detach:(const std::string &)path {
  [_driver removeUserListenerWithQuery:core::Query(model::ResourcePath::FromString(path))];
}

- (void)complete:(model::TargetId)target {
  for (auto state :
       {remote::WatchTargetChangeState::Added, remote::WatchTargetChangeState::Current}) {
    [_driver receiveWatchChange:remote::WatchTargetChange(state, {target})
                snapshotVersion:model::SnapshotVersion::None()];
  }
}

- (void)testCancellationUnlinksEntriesBehindALiveTargetWhileSlotsAreFull {
  [self listen:"users/first"];
  [self listen:"users/second"];
  [self listen:"users/waiting"];
  for (int i = 0; i < 20; ++i) {
    [self listen:"users/reused"];
    [self listen:"waitingQuery"];
    XCTAssertEqual(_driver.queuedWatchTargetCount, 3u);
    [self detach:"users/reused"];
    [self detach:"waitingQuery"];
    XCTAssertEqual(_driver.queuedWatchTargetCount, 1u);
  }
  XCTAssertEqual(_driver.watchStreamRequestCount, 2);
}

- (void)testReattachedDocumentWaitsBehindContinuouslyQueuedDocuments {
  auto first = [self listen:"users/first"];
  auto second = [self listen:"users/second"];
  auto reused = [self listen:"users/reused"];
  auto waiting = [self listen:"users/waiting"];
  [self detach:"users/reused"];
  XCTAssertEqual([self listen:"users/reused"], reused);
  auto alsoWaiting = [self listen:"users/also-waiting"];
  [self detach:"users/reused"];
  XCTAssertEqual([self listen:"users/reused"], reused);
  XCTAssertEqual(_driver.watchStreamRequestCount, 2);

  [self complete:first];
  XCTAssertTrue([_driver activeTargets].count(waiting));
  XCTAssertFalse([_driver activeTargets].count(reused));
  [self complete:second];
  XCTAssertTrue([_driver activeTargets].count(alsoWaiting));
  XCTAssertFalse([_driver activeTargets].count(reused));
  if (![_driver activeTargets].count(waiting)) return;
  [self complete:waiting];
  XCTAssertTrue([_driver activeTargets].count(reused));
  XCTAssertEqual(_driver.watchStreamRequestCount, 5);
}

- (void)testReattachedDocumentCannotUseItsCanceledReconnectSlot {
  [_driver disableNetwork];
  auto oldest = [self listen:"users/oldest"];
  auto reused = [self listen:"users/reused"];
  auto newest = [self listen:"users/newest"];
  [_driver enableNetwork];
  XCTAssertTrue([_driver activeTargets].count(newest));
  auto foreground = [self listen:"users/foreground"];
  XCTAssertEqual(_driver.queuedWatchTargetCount, 2u);
  [self detach:"users/reused"];
  XCTAssertEqual(_driver.queuedWatchTargetCount, 1u);
  XCTAssertEqual([self listen:"users/reused"], reused);
  XCTAssertEqual(_driver.queuedWatchTargetCount, 2u);

  [self complete:newest];
  XCTAssertTrue([_driver activeTargets].count(oldest));
  XCTAssertFalse([_driver activeTargets].count(reused));
  [self complete:foreground];
  XCTAssertTrue([_driver activeTargets].count(reused));
}
@end
