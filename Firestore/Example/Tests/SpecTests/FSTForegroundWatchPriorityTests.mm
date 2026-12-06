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

@interface FSTForegroundWatchPriorityTests : XCTestCase
@end

@implementation FSTForegroundWatchPriorityTests
- (void)testDocumentsGetFirstSlotAndQueuedCollectionsMakeProgress {
  const auto reconnectLimit = remote::MaxReconnectInFlightWatchTargets();
  const auto foregroundLimit = remote::MaxForegroundInFlightWatchTargets();
  auto *driver = [[FSTSyncEngineTestDriver alloc]
                initWithPersistence:local::MemoryPersistenceWithLruGcForTesting()
                            eagerGC:NO
                  convertToPipeline:NO
                        initialUser:credentials::User::Unauthenticated()
                  outstandingWrites:{}
      maxConcurrentLimboResolutions:1];
  @try {
    remote::SetWatchTargetPacingLimits(1, 1);
    [driver start];
    auto listen = [&](const std::string &path) {
      return [driver addUserListenerWithQuery:core::Query(model::ResourcePath::FromString(path))
                                      options:core::ListenOptions::DefaultOptions()];
    };
    auto complete = [&](model::TargetId target) {
      for (auto state :
           {remote::WatchTargetChangeState::Added, remote::WatchTargetChangeState::Current}) {
        [driver receiveWatchChange:remote::WatchTargetChange(state, {target})
                   snapshotVersion:model::SnapshotVersion::None()];
      }
    };

    auto completing = listen("users/first");
    listen("users/second");
    auto feed = listen("feed");
    auto inbox = listen("inbox");
    std::vector<model::TargetId> documents;
    for (int i = 0; i < 9; ++i) {
      documents.push_back(listen("users/doc" + std::to_string(i)));
    }
    XCTAssertEqual(driver.watchStreamRequestCount, 2);

    auto nextDocument = documents.begin();
    for (auto collection : {feed, inbox}) {
      for (int i = 0; i < 4; ++i) {
        complete(completing);
        completing = *nextDocument++;
        XCTAssertTrue([driver activeTargets].count(completing));
        XCTAssertFalse([driver activeTargets].count(collection));
      }
      complete(completing);
      XCTAssertTrue([driver activeTargets].count(collection));
      if (![driver activeTargets].count(collection)) return;
      completing = collection;
    }
  } @finally {
    [driver shutdown];
    remote::SetWatchTargetPacingLimits(reconnectLimit, foregroundLimit);
  }
}
@end
