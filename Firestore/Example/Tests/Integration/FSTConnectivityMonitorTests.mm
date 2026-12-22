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

#include <atomic>
#include <memory>

#include "Firestore/core/src/remote/connectivity_monitor_apple.h"
#include "Firestore/core/src/remote/retro_diagnostics.h"
#include "Firestore/core/src/util/async_queue.h"
#include "Firestore/core/src/util/executor.h"

using firebase::firestore::remote::ConnectivityMonitor;
using firebase::firestore::remote::ConnectivityMonitorApple;
using firebase::firestore::util::AsyncQueue;
using firebase::firestore::util::Executor;
using firebase::firestore::util::TimerId;
using NetworkStatus = ConnectivityMonitor::NetworkStatus;

namespace {

// Helper: build a fresh AsyncQueue for an isolated test.
std::shared_ptr<AsyncQueue> MakeWorkerQueue(const char* name) {
  return AsyncQueue::Create(Executor::CreateSerial(name));
}

// Helper: construct a monitor on its AsyncQueue, satisfying the lifecycle
// invariant documented in connectivity_monitor_apple.h.
std::unique_ptr<ConnectivityMonitorApple> MakeMonitorOnQueue(
    const std::shared_ptr<AsyncQueue>& worker_queue, bool start_path_monitor = true) {
  std::unique_ptr<ConnectivityMonitorApple> monitor;
  worker_queue->EnqueueBlocking([&]() {
    monitor = std::make_unique<ConnectivityMonitorApple>(worker_queue, start_path_monitor);
  });
  return monitor;
}

// Helper: destroy a monitor on its AsyncQueue, satisfying the lifecycle
// invariant documented in connectivity_monitor_apple.h.
void DestroyOnQueue(std::unique_ptr<ConnectivityMonitorApple>& monitor,
                    const std::shared_ptr<AsyncQueue>& worker_queue) {
  worker_queue->EnqueueBlocking([&monitor]() { monitor.reset(); });
}

// Helper: read GetCurrentStatus on the AsyncQueue, satisfying the threading
// invariant documented in connectivity_monitor_apple.h.
absl::optional<NetworkStatus> GetStatusOnQueue(
    const std::unique_ptr<ConnectivityMonitorApple>& monitor,
    const std::shared_ptr<AsyncQueue>& worker_queue) {
  absl::optional<NetworkStatus> status;
  worker_queue->EnqueueBlocking([&monitor, &status]() { status = monitor->GetCurrentStatus(); });
  return status;
}

// Helper: build a monitor and wait until NWPathMonitor delivers its first
// status update. Returns a unique_ptr; caller must destroy it on the
// worker queue (see DestroyOnQueue).
//
// If the first update never arrives within `timeout_seconds`, returns nullptr.
//
// FSTConnectivityMonitorTests integration tests depend on the simulator
// having a working network. NWPathMonitor occasionally fails to deliver
// initial status updates in restricted CI environments, causing these
// tests to fail. Such failures should be retried; they do not indicate
// regressions.
std::unique_ptr<ConnectivityMonitorApple> MakeMonitorAndWaitForInitialStatus(
    const std::shared_ptr<AsyncQueue>& worker_queue, NSTimeInterval timeout_seconds = 5.0) {
  auto monitor = MakeMonitorOnQueue(worker_queue);

  NSDate* deadline = [NSDate dateWithTimeIntervalSinceNow:timeout_seconds];
  while (!GetStatusOnQueue(monitor, worker_queue).has_value()) {
    if ([[NSDate date] compare:deadline] != NSOrderedAscending) {
      break;  // timed out
    }
    [[NSRunLoop currentRunLoop] runMode:NSDefaultRunLoopMode
                             beforeDate:[NSDate dateWithTimeIntervalSinceNow:0.05]];
  }

  if (!GetStatusOnQueue(monitor, worker_queue).has_value()) {
    // Tear down on the worker queue before returning, so the unique_ptr
    // we are about to drop does not violate the destruction invariant.
    DestroyOnQueue(monitor, worker_queue);
    return nullptr;
  }

  return monitor;
}

}  // namespace

#if TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION
@interface FSTFakeLaunchApplication : NSObject
@property(nonatomic, assign) UIApplicationState applicationState;
@end

@implementation FSTFakeLaunchApplication
@end
#endif

@interface FSTConnectivityMonitorTests : XCTestCase
@end

@implementation FSTConnectivityMonitorTests

#pragma mark - Lifecycle

- (void)testConstructAndDestruct {
  auto worker_queue = MakeWorkerQueue("test_construct_destruct");
  auto monitor = MakeMonitorOnQueue(worker_queue);
  DestroyOnQueue(monitor, worker_queue);
  // No assertions — this passes if on-queue construction and on-queue
  // destruction do not crash and the HARD_ASSERTs do not fire.
}

- (void)testRapidConstructDestruct {
  // Stress: repeated construction/destruction should not leak resources
  // (NWPathMonitor handles, dispatch queues, observer registrations) and
  // should not crash if a pathUpdateHandler is in flight when destruction
  // begins.
  for (int i = 0; i < 20; ++i) {
    auto worker_queue = MakeWorkerQueue("test_rapid");
    auto monitor = MakeMonitorOnQueue(worker_queue);
    DestroyOnQueue(monitor, worker_queue);
  }
}

- (void)testGetCurrentStatusBeforeUpdate {
  // Immediately after construction, GetCurrentStatus may or may not
  // already have a value depending on how fast NWPathMonitor delivers
  // its first update. The contract is: it does not crash, and the
  // returned optional is always meaningful.
  auto worker_queue = MakeWorkerQueue("test_get_status_early");
  auto monitor = MakeMonitorOnQueue(worker_queue);

  auto status = GetStatusOnQueue(monitor, worker_queue);
  // No assertion on the value — either nullopt or a real status is OK.
  // We are testing that the call itself is safe immediately after construct.
  (void)status;

  DestroyOnQueue(monitor, worker_queue);
}

- (void)testGetCurrentStatusAfterUpdate {
  auto worker_queue = MakeWorkerQueue("test_get_status_after");
  auto monitor = MakeMonitorAndWaitForInitialStatus(worker_queue);
  if (!monitor) {
    XCTFail(@"NWPathMonitor did not deliver initial status within timeout. "
            @"This is typically caused by an unstable network in the test "
            @"environment. Retry the test.");
    return;
  }

  auto status = GetStatusOnQueue(monitor, worker_queue);
  XCTAssertTrue(status.has_value(), @"After waiting for initial update, status must be set");

  DestroyOnQueue(monitor, worker_queue);
}

- (void)testAddCallbackDoesNotCrash {
  auto worker_queue = MakeWorkerQueue("test_add_callback");
  auto monitor = MakeMonitorAndWaitForInitialStatus(worker_queue);
  if (!monitor) {
    XCTFail(@"NWPathMonitor did not deliver initial status within timeout. "
            @"This is typically caused by an unstable network in the test "
            @"environment. Retry the test.");
    return;
  }

  std::atomic<int> invocation_count{0};
  worker_queue->EnqueueBlocking([&monitor, &invocation_count]() {
    monitor->AddCallback(
        [&invocation_count](NetworkStatus /*status*/) { invocation_count.fetch_add(1); });
  });

  // We don't assert on invocation_count: status changes are not deterministic
  // in a unit test environment. We only assert that AddCallback itself is safe
  // and does not crash.

  DestroyOnQueue(monitor, worker_queue);
}

- (void)testRepeatedPendingInterfaceUpdateKeepsOriginalDeadline {
  auto queue = MakeWorkerQueue("test_debounce_deadline");
  auto monitor = MakeMonitorOnQueue(queue, false);
  int callbacks = 0;
  queue->EnqueueBlocking([&] {
    monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
    monitor->AddCallback([&](NetworkStatus status) {
      XCTAssertTrue(status == NetworkStatus::AvailableViaCellular);
      ++callbacks;
    });
    monitor->SimulatePathUpdateForTesting(NetworkStatus::AvailableViaCellular);
    // At equal deadlines the executor preserves FIFO order. A replacement
    // debounce would fire after this sentinel.
    queue->EnqueueAfterDelay(std::chrono::seconds(2), TimerId::RetryTransaction,
                             [&] { XCTAssertEqual(callbacks, 1); });
    monitor->SimulatePathUpdateForTesting(NetworkStatus::AvailableViaCellular);
  });
  queue->RunScheduledOperationsUntil(TimerId::All);
  XCTAssertEqual(callbacks, 1);
  DestroyOnQueue(monitor, queue);
}

- (void)testConnectivityHardeningDisabledNotifiesImmediatelyOnInterfaceSwitch {
  const bool previousEnabled = firebase::firestore::remote::ConnectivityHardeningEnabled();
  firebase::firestore::remote::SetConnectivityHardeningEnabled(false);
  auto queue = MakeWorkerQueue("test_hardening_disabled_interface");
  auto monitor = MakeMonitorOnQueue(queue, false);
  @try {
    int callbacks = 0;
    queue->EnqueueBlocking([&] {
      monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
      monitor->AddCallback([&](NetworkStatus status) {
        XCTAssertTrue(status == NetworkStatus::AvailableViaCellular);
        ++callbacks;
      });
      monitor->SimulatePathUpdateForTesting(NetworkStatus::AvailableViaCellular);
      // Without hardening, Wi-Fi -> cellular fires immediately without the 2s debounce.
      XCTAssertEqual(callbacks, 1);
    });
  } @finally {
    DestroyOnQueue(monitor, queue);
    firebase::firestore::remote::SetConnectivityHardeningEnabled(previousEnabled);
  }
}

#pragma mark - Foreground notification (iOS / tvOS / visionOS)

#if TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION

- (void)testMonitorCreatedInBackgroundDefersOfflineCallbackUntilForeground {
  auto queue = MakeWorkerQueue("test_created_in_background");
  NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
  [center postNotificationName:UIApplicationDidEnterBackgroundNotification object:nil];
  auto monitor = MakeMonitorOnQueue(queue, false);
  int callbacks = 0;
  queue->EnqueueBlocking([&] {
    monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
    monitor->AddCallback([&](NetworkStatus status) {
      XCTAssertTrue(status == NetworkStatus::Unavailable);
      ++callbacks;
    });
    monitor->SimulatePathUpdateForTesting(NetworkStatus::Unavailable);
    XCTAssertEqual(callbacks, 0);
  });

  XCTestExpectation* foreground = [self expectationWithDescription:@"Foreground diagnostic"];
  firebase::firestore::remote::SetConnectivityDiagnosticHandler(
      ^(NSDictionary<NSString*, id>* event) {
        if ([event[@"stage"] isEqual:@"foreground"]) {
          XCTAssertEqualObjects(event[@"connectivity_callbacks_invoked"], @YES);
          XCTAssertEqualObjects(event[@"action"], @"notify");
          XCTAssertEqualObjects(event[@"status"], @"unavailable");
          [foreground fulfill];
        }
      });
  [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
  queue->EnqueueBlocking([&] { XCTAssertEqual(callbacks, 1); });
  [self waitForExpectations:@[ foreground ] timeout:2];
  firebase::firestore::remote::SetConnectivityDiagnosticHandler(nil);
  DestroyOnQueue(monitor, queue);
}

- (void)testBackgroundColdLaunchMarksBackgroundAndNotifiesAfterLongBackground {
  auto queue = MakeWorkerQueue("test_background_cold_launch_long");
  NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
  FSTFakeLaunchApplication* backgroundApp = [[FSTFakeLaunchApplication alloc] init];
  backgroundApp.applicationState = UIApplicationStateBackground;

  // Test both a monitor created before DidFinishLaunching (e.g. inside
  // didFinishLaunchingWithOptions:) and one created after it. Keep the network
  // path unchanged to isolate duration-based foreground restart.
  auto earlyMonitor = MakeMonitorOnQueue(queue, false);
  std::unique_ptr<ConnectivityMonitorApple> lateMonitor;
  int earlyCallbacks = 0;
  int lateCallbacks = 0;
  @try {
    [center postNotificationName:UIApplicationDidFinishLaunchingNotification object:backgroundApp];
    lateMonitor = MakeMonitorOnQueue(queue, false);

    queue->EnqueueBlocking([&] {
      earlyMonitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
      lateMonitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
      earlyMonitor->AddCallback([&](NetworkStatus) { ++earlyCallbacks; });
      lateMonitor->AddCallback([&](NetworkStatus) { ++lateCallbacks; });

      earlyMonitor->RewindBackgroundEntryForTesting(20.0);
      lateMonitor->RewindBackgroundEntryForTesting(20.0);
    });

    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    queue->EnqueueBlocking([&] {
      XCTAssertEqual(earlyCallbacks, 1);
      XCTAssertEqual(lateCallbacks, 1);
    });
  } @finally {
    // Ensure shared FSTConnectivityLifecycle background state is cleared even on failure.
    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    if (lateMonitor) {
      DestroyOnQueue(lateMonitor, queue);
    }
    DestroyOnQueue(earlyMonitor, queue);
  }
}

- (void)testBackgroundColdLaunchImmediateForegroundSkipsWhenPathUnchanged {
  // Scene-based apps report UIApplicationStateBackground at DidFinishLaunching
  // and immediately receive WillEnterForeground; with unchanged network and
  // <15s elapsed, no extra reconnect should fire.
  auto queue = MakeWorkerQueue("test_background_cold_launch_immediate_fg");
  NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
  FSTFakeLaunchApplication* backgroundApp = [[FSTFakeLaunchApplication alloc] init];
  backgroundApp.applicationState = UIApplicationStateBackground;

  auto monitor = MakeMonitorOnQueue(queue, false);
  int callbacks = 0;
  @try {
    [center postNotificationName:UIApplicationDidFinishLaunchingNotification object:backgroundApp];
    queue->EnqueueBlocking([&] {
      monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
      monitor->AddCallback([&](NetworkStatus) { ++callbacks; });
    });

    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    queue->EnqueueBlocking([&] { XCTAssertEqual(callbacks, 0); });
  } @finally {
    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    DestroyOnQueue(monitor, queue);
  }
}

- (void)testBackgroundColdLaunchDefersPathChangeUntilForeground {
  auto queue = MakeWorkerQueue("test_background_cold_launch_path_change");
  NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
  FSTFakeLaunchApplication* backgroundApp = [[FSTFakeLaunchApplication alloc] init];
  backgroundApp.applicationState = UIApplicationStateBackground;

  auto monitor = MakeMonitorOnQueue(queue, false);
  int callbacks = 0;
  @try {
    [center postNotificationName:UIApplicationDidFinishLaunchingNotification object:backgroundApp];
    queue->EnqueueBlocking([&] {
      monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
      monitor->AddCallback([&](NetworkStatus) { ++callbacks; });
      monitor->SimulatePathUpdateForTesting(NetworkStatus::AvailableViaCellular);
      XCTAssertEqual(callbacks, 0);
    });

    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    queue->EnqueueBlocking([&] { XCTAssertEqual(callbacks, 1); });
  } @finally {
    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    DestroyOnQueue(monitor, queue);
  }
}

- (void)testInactiveColdLaunchDoesNotMarkBackground {
  auto queue = MakeWorkerQueue("test_inactive_cold_launch");
  NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
  FSTFakeLaunchApplication* inactiveApp = [[FSTFakeLaunchApplication alloc] init];
  inactiveApp.applicationState = UIApplicationStateInactive;

  [center postNotificationName:UIApplicationDidFinishLaunchingNotification object:inactiveApp];
  auto monitor = MakeMonitorOnQueue(queue, false);
  int callbacks = 0;
  queue->EnqueueBlocking([&] {
    monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
    monitor->AddCallback([&](NetworkStatus) { ++callbacks; });
    monitor->RewindBackgroundEntryForTesting(20.0);
  });

  [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
  queue->EnqueueBlocking([&] { XCTAssertEqual(callbacks, 0); });
  DestroyOnQueue(monitor, queue);
}

- (void)testConnectivityHardeningDisabledAlwaysNotifiesOnForegroundAndBackgroundPathChange {
  const bool previousEnabled = firebase::firestore::remote::ConnectivityHardeningEnabled();
  firebase::firestore::remote::SetConnectivityHardeningEnabled(false);
  auto queue = MakeWorkerQueue("test_hardening_disabled_foreground");
  auto monitor = MakeMonitorOnQueue(queue, false);
  @try {
    int callbacks = 0;
    queue->EnqueueBlocking([&] {
      monitor->SimulatePathUpdateForTesting(NetworkStatus::Available);
      monitor->AddCallback([&](NetworkStatus) { ++callbacks; });
    });

    NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
    XCTestExpectation* foreground = [self expectationWithDescription:@"Foreground diagnostic"];
    firebase::firestore::remote::SetConnectivityDiagnosticHandler(
        ^(NSDictionary<NSString*, id>* event) {
          if ([event[@"stage"] isEqual:@"foreground"]) {
            XCTAssertEqualObjects(event[@"connectivity_callbacks_invoked"], @YES);
            XCTAssertEqualObjects(event[@"action"], @"notify");
            [foreground fulfill];
          }
        });

    // Even with a short (< 15s) background interval, upstream behavior notifies on foreground
    // and does not defer path updates during background.
    [center postNotificationName:UIApplicationDidEnterBackgroundNotification object:nil];
    queue->EnqueueBlocking([&] {
      monitor->SimulatePathUpdateForTesting(NetworkStatus::AvailableViaCellular);
      XCTAssertEqual(callbacks, 1);
    });
    [center postNotificationName:UIApplicationWillEnterForegroundNotification object:nil];
    queue->EnqueueBlocking([&] { XCTAssertEqual(callbacks, 2); });
    [self waitForExpectations:@[ foreground ] timeout:2];
  } @finally {
    firebase::firestore::remote::SetConnectivityDiagnosticHandler(nil);
    DestroyOnQueue(monitor, queue);
    firebase::firestore::remote::SetConnectivityHardeningEnabled(previousEnabled);
  }
}

- (void)testForegroundNotificationWithoutBackgroundSkipsCallback {
  auto worker_queue = MakeWorkerQueue("test_foreground_without_bg_skips");
  auto monitor = MakeMonitorAndWaitForInitialStatus(worker_queue);
  if (!monitor) {
    XCTFail(@"NWPathMonitor did not deliver initial status within timeout. "
            @"This is typically caused by an unstable network in the test "
            @"environment. Retry the test.");
    return;
  }

  if (GetStatusOnQueue(monitor, worker_queue).value() == NetworkStatus::Unavailable) {
    DestroyOnQueue(monitor, worker_queue);
    XCTSkip(@"Skipping: simulator reports Unavailable; "
            @"foreground handler short-circuits in this state");
    return;
  }

  std::atomic<bool> callback_invoked{false};
  worker_queue->EnqueueBlocking([&]() {
    monitor->AddCallback([&](NetworkStatus /*status*/) { callback_invoked.store(true); });
  });

  [[NSNotificationCenter defaultCenter]
      postNotificationName:UIApplicationWillEnterForegroundNotification
                    object:nil];
  worker_queue->EnqueueBlocking([]() {});
  XCTAssertFalse(callback_invoked.load());

  DestroyOnQueue(monitor, worker_queue);
}

- (void)testForegroundNotificationInvokesCallback {
  auto worker_queue = MakeWorkerQueue("test_foreground_invokes");
  auto monitor = MakeMonitorAndWaitForInitialStatus(worker_queue);
  if (!monitor) {
    XCTFail(@"NWPathMonitor did not deliver initial status within timeout. "
            @"This is typically caused by an unstable network in the test "
            @"environment. Retry the test.");
    return;
  }

  // Skip the test if the simulator has no network — the foreground handler
  // intentionally short-circuits when status is Unavailable, so the
  // assertion below would not be meaningful.
  if (GetStatusOnQueue(monitor, worker_queue).value() == NetworkStatus::Unavailable) {
    DestroyOnQueue(monitor, worker_queue);
    XCTSkip(@"Skipping: simulator reports Unavailable; "
            @"foreground handler short-circuits in this state");
    return;
  }

  XCTestExpectation* callbackExpectation =
      [self expectationWithDescription:@"Callback invoked after foreground"];
  std::atomic<bool> callback_invoked{false};
  worker_queue->EnqueueBlocking([&]() {
    monitor->AddCallback([&](NetworkStatus /*status*/) {
      if (!callback_invoked.exchange(true)) {
        [callbackExpectation fulfill];
      }
    });
  });

  [[NSNotificationCenter defaultCenter]
      postNotificationName:UIApplicationDidEnterBackgroundNotification
                    object:nil];
  worker_queue->EnqueueBlocking([&]() { monitor->RewindBackgroundEntryForTesting(20.0); });

  [[NSNotificationCenter defaultCenter]
      postNotificationName:UIApplicationWillEnterForegroundNotification
                    object:nil];

  [self waitForExpectations:@[ callbackExpectation ] timeout:5.0];
  XCTAssertTrue(callback_invoked.load());

  DestroyOnQueue(monitor, worker_queue);
}

- (void)testForegroundNotificationAfterDestructionDoesNotCrash {
  // Verifies that the destructor properly removes the
  // NSNotificationCenter observer. If it didn't, posting a notification
  // after destruction would call a block holding a dangling `this`.
  auto worker_queue = MakeWorkerQueue("test_foreground_after_destruct");
  auto monitor = MakeMonitorAndWaitForInitialStatus(worker_queue);
  if (!monitor) {
    XCTFail(@"NWPathMonitor did not deliver initial status within timeout. "
            @"This is typically caused by an unstable network in the test "
            @"environment. Retry the test.");
    return;
  }

  DestroyOnQueue(monitor, worker_queue);

  // Post the notification several times after destruction. If the observer
  // were not removed, this would dispatch into a destroyed object and crash.
  for (int i = 0; i < 5; ++i) {
    [[NSNotificationCenter defaultCenter]
        postNotificationName:UIApplicationWillEnterForegroundNotification
                      object:nil];
  }

  // Give any (incorrectly) dispatched handler a chance to run and crash
  // before we declare success.
  XCTestExpectation* drained =
      [self expectationWithDescription:@"Settle after post-destruct notifications"];
  dispatch_after(dispatch_time(DISPATCH_TIME_NOW, (int64_t)(0.5 * NSEC_PER_SEC)),
                 dispatch_get_main_queue(), ^{
                   [drained fulfill];
                 });
  [self waitForExpectations:@[ drained ] timeout:2.0];
}

- (void)testForegroundNotificationWithoutCallbacksDoesNotCrash {
  // The foreground handler iterates registered callbacks. With zero
  // callbacks registered, it must still complete without crashing.
  auto worker_queue = MakeWorkerQueue("test_foreground_no_callbacks");
  auto monitor = MakeMonitorAndWaitForInitialStatus(worker_queue);
  if (!monitor) {
    XCTFail(@"NWPathMonitor did not deliver initial status within timeout. "
            @"This is typically caused by an unstable network in the test "
            @"environment. Retry the test.");
    return;
  }

  [[NSNotificationCenter defaultCenter]
      postNotificationName:UIApplicationWillEnterForegroundNotification
                    object:nil];

  // Let the worker queue drain any work the foreground handler enqueued.
  worker_queue->EnqueueBlocking([]() {});

  DestroyOnQueue(monitor, worker_queue);
}

#endif  // TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION

@end
