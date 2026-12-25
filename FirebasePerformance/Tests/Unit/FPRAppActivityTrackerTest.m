// Copyright 2020 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#import <XCTest/XCTest.h>

#import "FirebasePerformance/Sources/AppActivity/FPRAppActivityTracker.h"
#import "FirebasePerformance/Sources/Configurations/FPRConfigurations.h"
#import "FirebasePerformance/Sources/FPRClient+Private.h"
#import "FirebasePerformance/Sources/Public/FirebasePerformance/FIRPerformance.h"
#import "FirebasePerformance/Sources/Timer/FIRTrace+Internal.h"

#import "FirebasePerformance/Tests/Unit/FPRTestCase.h"

#import "FirebaseCore/Extension/FIRAppInternal.h"

#import <OCMock/OCMock.h>

@interface FPRAppActivityTrackerTest : FPRTestCase

@end

@interface FPRAppActivityTracker (Tests)

@property(nonatomic) FPRConfigurations *configurations;
@property(nonatomic) FIRTrace *appStartTrace;
+ (void)startAppStartLaunchTracking;
+ (void)removeAppStartLaunchObservers;
+ (void)setApplicationDidFinishLaunchTime:(nullable NSDate *)date;
- (instancetype)initAppActivityTracker;
- (void)appDidBecomeActiveNotification:(nullable NSNotification *)notification;
- (void)appWillResignActiveNotification:(nullable NSNotification *)notification;
- (BOOL)isPrewarmAvailable;
- (BOOL)isAppStartEnabled;
- (BOOL)isActivePrewarmEnabled;
- (BOOL)isDoubleDispatchEnabled;
- (BOOL)isApplicationPreWarmed;

@end

@implementation FPRAppActivityTrackerTest

- (void)setUp {
  [super setUp];
  FIRPerformance *performance = [FIRPerformance sharedInstance];
  [performance setDataCollectionEnabled:YES];
}

- (void)tearDown {
  [super tearDown];
  FIRPerformance *performance = [FIRPerformance sharedInstance];
  [performance setDataCollectionEnabled:NO];
}

/** Validates if the instance was successfully created. */
- (void)testInstanceCreation {
  XCTAssertNotNil([FPRAppActivityTracker sharedInstance]);
  XCTAssertEqualObjects([FPRAppActivityTracker sharedInstance],
                        [FPRAppActivityTracker sharedInstance]);
}

/** Validates if an active trace is available when the app is active. */
- (void)testActiveTrace {
  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];
  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  XCTAssertNotNil([FPRAppActivityTracker sharedInstance].activeTrace);
}

/** Validates no active trace is available when data collection is disabled. */
- (void)testActiveTraceWhenDataCollectionDisabled {
  BOOL dataCollectionEnabled = [FIRPerformance sharedInstance].dataCollectionEnabled;
  [[FIRPerformance sharedInstance] setDataCollectionEnabled:NO];
  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];
  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  XCTAssertNil([FPRAppActivityTracker sharedInstance].activeTrace);
  [[FIRPerformance sharedInstance] setDataCollectionEnabled:dataCollectionEnabled];
}

/** Validates if the active trace changes across launch of application from foreground to background
 * and then background to foreground.
 */
- (void)testActiveTraceChanging {
  FIRTrace *activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;

  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];
  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];

  [defaultCenter postNotificationName:UIApplicationDidBecomeActiveNotification
                               object:[UIApplication sharedApplication]];

  FIRTrace *newActiveTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertNotEqual(activeTrace, newActiveTrace);
}

/** Validates if the active trace changes across launch of application from foreground to
 *  background.
 */
- (void)testActiveTraceWhenAppChangesStates {
  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];

  FIRTrace *activeTrace = nil;
  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertEqual(activeTrace.name, kFPRAppTraceNameBackgroundSession);

  [defaultCenter postNotificationName:UIApplicationDidBecomeActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertEqual(activeTrace.name, kFPRAppTraceNameForegroundSession);
}

/** Validates if the active trace is nil when data collection is toggled.
 */
- (void)testActiveTraceIsNilWhenAppChangesStatesAndDataCollectionToggledFromEnabled {
  BOOL dataCollectionEnabled = [FIRPerformance sharedInstance].dataCollectionEnabled;

  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];

  FIRTrace *activeTrace = nil;
  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertEqual(activeTrace.name, kFPRAppTraceNameBackgroundSession);

  [[FIRPerformance sharedInstance] setDataCollectionEnabled:NO];

  [defaultCenter postNotificationName:UIApplicationDidBecomeActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertNil(activeTrace);

  [[FIRPerformance sharedInstance] setDataCollectionEnabled:YES];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertEqual(activeTrace.name, kFPRAppTraceNameBackgroundSession);

  [FIRPerformance sharedInstance].dataCollectionEnabled = dataCollectionEnabled;
}

/** Validates if the active trace is nil when data collection is toggled.
 */
- (void)testActiveTraceIsNilWhenAppChangesStatesAndDataCollectionToggledFromDisabled {
  BOOL dataCollectionEnabled = [FIRPerformance sharedInstance].dataCollectionEnabled;
  [[FIRPerformance sharedInstance] setDataCollectionEnabled:NO];

  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];

  FIRTrace *activeTrace = nil;
  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertNil(activeTrace);

  [[FIRPerformance sharedInstance] setDataCollectionEnabled:YES];

  [defaultCenter postNotificationName:UIApplicationDidBecomeActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertNotNil(activeTrace);

  [[FIRPerformance sharedInstance] setDataCollectionEnabled:NO];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  activeTrace = [FPRAppActivityTracker sharedInstance].activeTrace;
  XCTAssertNil(activeTrace);

  [FIRPerformance sharedInstance].dataCollectionEnabled = dataCollectionEnabled;
}

/** Validates if the application state is managed correctly. */
- (void)testApplicationStateManagement {
  FPRAppActivityTracker *appTracker = [FPRAppActivityTracker sharedInstance];
  NSNotificationCenter *defaultCenter = [NSNotificationCenter defaultCenter];

  [defaultCenter postNotificationName:UIWindowDidBecomeVisibleNotification
                               object:[UIApplication sharedApplication]];
  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  XCTAssertEqual(appTracker.applicationState, FPRApplicationStateBackground);

  [defaultCenter postNotificationName:UIApplicationDidBecomeActiveNotification
                               object:[UIApplication sharedApplication]];
  XCTAssertEqual(appTracker.applicationState, FPRApplicationStateForeground);

  [defaultCenter postNotificationName:UIApplicationWillResignActiveNotification
                               object:[UIApplication sharedApplication]];
  XCTAssertEqual(appTracker.applicationState, FPRApplicationStateBackground);
}

/** Validates ActivePrewarm environment variable set to true is detected by prewarm-detection
 */
- (void)test_isApplicationPrewarmed_activePrewarm_returnsYes {
  id mockAppTracker = OCMPartialMock([FPRAppActivityTracker sharedInstance]);
  OCMStub([mockAppTracker isPrewarmAvailable]).andReturn(YES);
  OCMStub([mockAppTracker isActivePrewarmEnabled]).andReturn(YES);

  setenv("ActivePrewarm", "1", 1);
  [FPRAppActivityTracker load];
  XCTAssertTrue([mockAppTracker isApplicationPreWarmed]);
}

/** Validates when ActivePrewarm environment variable is not set, prewarm-detection returns false
 */
- (void)test_isApplicationPrewarmed_activePrewarm_returnsNo {
  id mockAppTracker = OCMPartialMock([FPRAppActivityTracker sharedInstance]);
  OCMStub([mockAppTracker isPrewarmAvailable]).andReturn(YES);
  OCMStub([mockAppTracker isActivePrewarmEnabled]).andReturn(YES);

  XCTAssertFalse([mockAppTracker isApplicationPreWarmed]);
}

/** Validates when RC flag fpr_prewarm_detection is PrewarmDetectionModeNone
 */
- (void)test_isAppStartEnabled_PrewarmDetectionModeKeepNone_returnsNo {
  FPRAppActivityTracker *appTracker = [FPRAppActivityTracker sharedInstance];

  id mockConfigurations = OCMClassMock([FPRConfigurations class]);
  OCMStub([mockConfigurations prewarmDetectionMode]).andReturn(PrewarmDetectionModeKeepNone);
  appTracker.configurations = mockConfigurations;

  XCTAssertFalse([appTracker isApplicationPreWarmed]);
}

/** Validates when RC flag fpr_prewarm_detection is PrewarmDetectionModeAll
 */
- (void)test_isAppStartEnabled_PrewarmDetectionModeKeepAll_returnsYes {
  FPRAppActivityTracker *appTracker = [FPRAppActivityTracker sharedInstance];

  id mockConfigurations = OCMClassMock([FPRConfigurations class]);
  OCMStub([mockConfigurations prewarmDetectionMode]).andReturn(PrewarmDetectionModeKeepAll);
  appTracker.configurations = mockConfigurations;

  XCTAssertTrue([appTracker isAppStartEnabled]);
}

/** Validates ActivePrewarm filtering is enabled when RC flag fpr_prewarm_detection is
 * PrewarmDetectionModeActivePrewarm
 */
- (void)test_isActivePrewarmEnabled_PrewarmDetectionModeActivePrewarm_returnsYes {
  FPRAppActivityTracker *appTracker = [FPRAppActivityTracker sharedInstance];
  id mockConfigurations = OCMClassMock([FPRConfigurations class]);
  appTracker.configurations = mockConfigurations;

  OCMStub([mockConfigurations prewarmDetectionMode]).andReturn(PrewarmDetectionModeActivePrewarm);
  XCTAssertTrue([appTracker isActivePrewarmEnabled]);
}

#pragma mark - App start background launch detection tests

- (void)runAppStartTestWithApplicationState:(UIApplicationState)appState
                              sceneManifest:(nullable NSDictionary *)sceneManifest
                            expectAppStart:(BOOL)expectAppStart
                                     steps:(void (^)(FPRAppActivityTracker *tracker,
                                                     UIApplication *mockApp))steps {
  id mockApp = OCMClassMock([UIApplication class]);
  OCMStub([mockApp sharedApplication]).andReturn(mockApp);
  OCMStub([mockApp applicationState]).andReturn(appState);

  id mockBundle = OCMPartialMock([NSBundle mainBundle]);
  OCMStub([mockBundle objectForInfoDictionaryKey:@"UIApplicationSceneManifest"])
      .andReturn(sceneManifest);

  // FIRTrace's background tracker queries [FPRAppActivityTracker sharedInstance].applicationState.
  // Stub it to foreground in both positive and negative tests so negative tests only pass when
  // launch detection itself skips _as (not because a prior test left sharedInstance backgrounded).
  id mockSharedTracker = OCMPartialMock([FPRAppActivityTracker sharedInstance]);
  OCMStub([mockSharedTracker applicationState]).andReturn(FPRApplicationStateForeground);

  id mockClient = OCMPartialMock([FPRClient sharedInstance]);
  OCMStub([mockClient logTrace:[OCMArg any]]).andDo(nil);

  [FPRAppActivityTracker startAppStartLaunchTracking];

  FPRAppActivityTracker *tracker = [[FPRAppActivityTracker alloc] initAppActivityTracker];
  id mockConfigurations = OCMClassMock([FPRConfigurations class]);
  OCMStub([mockConfigurations prewarmDetectionMode]).andReturn(PrewarmDetectionModeKeepAll);
  tracker.configurations = mockConfigurations;

  steps(tracker, mockApp);

  XCTestExpectation *expectation = [self expectationWithDescription:@"Drain main queue"];
  dispatch_async(dispatch_get_main_queue(), ^{
    [expectation fulfill];
  });
  [self waitForExpectations:@[ expectation ] timeout:2.0];

  id appStartArg = [OCMArg checkWithBlock:^BOOL(FIRTrace *trace) {
    return [trace.name isEqualToString:kFPRAppStartTraceName];
  }];
  if (expectAppStart) {
    XCTAssertNotNil(tracker.appStartTrace);
    OCMVerify(times(1), [mockClient logTrace:appStartArg]);
  } else {
    XCTAssertNil(tracker.appStartTrace);
    OCMVerify(never(), [mockClient logTrace:appStartArg]);
  }

  [FPRAppActivityTracker removeAppStartLaunchObservers];
  [tracker.activeTrace cancel];
  [mockClient stopMocking];
  [mockSharedTracker stopMocking];
  [mockBundle stopMocking];
  [mockApp stopMocking];
}

- (void)testAppStartSkippedForNonSceneBackgroundLaunch {
  [self runAppStartTestWithApplicationState:UIApplicationStateBackground
                              sceneManifest:nil
                             expectAppStart:NO
                                      steps:^(FPRAppActivityTracker *tracker,
                                              UIApplication *mockApp) {
                                        NSNotificationCenter *center =
                                            [NSNotificationCenter defaultCenter];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidFinishLaunchingNotification
                                                          object:mockApp];
                                        [tracker appDidBecomeActiveNotification:nil];
                                      }];
}

- (void)testAppStartSkippedWhenBackgroundedBeforeActive {
  [self runAppStartTestWithApplicationState:UIApplicationStateInactive
                              sceneManifest:nil
                             expectAppStart:NO
                                      steps:^(FPRAppActivityTracker *tracker,
                                              UIApplication *mockApp) {
                                        NSNotificationCenter *center =
                                            [NSNotificationCenter defaultCenter];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidFinishLaunchingNotification
                                                          object:mockApp];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidEnterBackgroundNotification
                                                          object:mockApp];
                                        [tracker appDidBecomeActiveNotification:nil];
                                      }];
}

- (void)testAppStartSkippedForDelayedForegroundTransitionAfterSceneBackgroundLaunch {
  NSDictionary *manifest = @{@"UIApplicationSupportsMultipleScenes" : @NO};
  [self runAppStartTestWithApplicationState:UIApplicationStateBackground
                              sceneManifest:manifest
                             expectAppStart:NO
                                      steps:^(FPRAppActivityTracker *tracker,
                                              UIApplication *mockApp) {
                                        NSNotificationCenter *center =
                                            [NSNotificationCenter defaultCenter];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidFinishLaunchingNotification
                                                          object:mockApp];
                                        [FPRAppActivityTracker
                                            setApplicationDidFinishLaunchTime:
                                                [NSDate dateWithTimeIntervalSinceNow:-3.5]];
                                        [center
                                            postNotificationName:
                                                UIApplicationWillEnterForegroundNotification
                                                          object:mockApp];
                                        [tracker appDidBecomeActiveNotification:nil];
                                      }];
}

- (void)testAppStartSkippedForDelayedActivationWithoutForegroundNotification {
  NSDictionary *manifest = @{@"UIApplicationSupportsMultipleScenes" : @NO};
  [self runAppStartTestWithApplicationState:UIApplicationStateBackground
                              sceneManifest:manifest
                             expectAppStart:NO
                                      steps:^(FPRAppActivityTracker *tracker,
                                              UIApplication *mockApp) {
                                        NSNotificationCenter *center =
                                            [NSNotificationCenter defaultCenter];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidFinishLaunchingNotification
                                                          object:mockApp];
                                        [FPRAppActivityTracker
                                            setApplicationDidFinishLaunchTime:
                                                [NSDate dateWithTimeIntervalSinceNow:-3.5]];
                                        [tracker appDidBecomeActiveNotification:nil];
                                      }];
}

- (void)testAppStartLoggedWhenSceneEntersForegroundPromptlyEvenIfLaterActivationSlow {
  NSDictionary *manifest = @{@"UIApplicationSupportsMultipleScenes" : @NO};
  [self runAppStartTestWithApplicationState:UIApplicationStateBackground
                              sceneManifest:manifest
                             expectAppStart:YES
                                      steps:^(FPRAppActivityTracker *tracker,
                                              UIApplication *mockApp) {
                                        NSNotificationCenter *center =
                                            [NSNotificationCenter defaultCenter];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidFinishLaunchingNotification
                                                          object:mockApp];
                                        // Foreground transition inside the 3s grace period.
                                        [FPRAppActivityTracker
                                            setApplicationDidFinishLaunchTime:
                                                [NSDate dateWithTimeIntervalSinceNow:-2.5]];
                                        [center
                                            postNotificationName:
                                                UIApplicationWillEnterForegroundNotification
                                                          object:mockApp];
                                        // Slow UI setup (>3s) before didBecomeActive arrives.
                                        [FPRAppActivityTracker
                                            setApplicationDidFinishLaunchTime:
                                                [NSDate dateWithTimeIntervalSinceNow:-10.0]];
                                        [tracker appDidBecomeActiveNotification:nil];
                                      }];
}

- (void)testAppStartLoggedOnceForNormalForegroundLaunchAcrossRepeatedActivations {
  [self runAppStartTestWithApplicationState:UIApplicationStateInactive
                              sceneManifest:nil
                             expectAppStart:YES
                                      steps:^(FPRAppActivityTracker *tracker,
                                              UIApplication *mockApp) {
                                        NSNotificationCenter *center =
                                            [NSNotificationCenter defaultCenter];
                                        [center
                                            postNotificationName:
                                                UIApplicationDidFinishLaunchingNotification
                                                          object:mockApp];
                                        [tracker appDidBecomeActiveNotification:nil];
                                        FIRTrace *firstTrace = tracker.appStartTrace;
                                        XCTAssertNotNil(firstTrace);
                                        // Subsequent resign + reactivation must not create or log
                                        // another _as trace.
                                        [tracker appWillResignActiveNotification:nil];
                                        [tracker appDidBecomeActiveNotification:nil];
                                        XCTAssertEqual(tracker.appStartTrace, firstTrace);
                                      }];
}

@end
