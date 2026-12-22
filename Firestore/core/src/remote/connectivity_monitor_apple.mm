/*
 * Copyright 2018 Google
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

#include "Firestore/core/src/remote/connectivity_monitor_apple.h"

#if defined(__APPLE__)

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <mutex>
#include <string>
#include <time.h>
#include <unordered_map>
#include <utility>
#include "Firestore/core/src/remote/retro_diagnostics.h"

#if TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION
#import <UIKit/UIKit.h>
#endif

#include "Firestore/core/src/util/hard_assert.h"
#include "Firestore/core/src/util/log.h"
#include "absl/memory/memory.h"

#if TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION
// Observe from process startup: Firestore can create its first monitor well
// into a background interval. Subscribing and reading its start time must be
// atomic with respect to the next UIKit notification.
typedef void (^FSTLifecycleObserver)(BOOL background, double time);

@interface FSTConnectivityLifecycle : NSObject
+ (void)addObserver:(FSTLifecycleObserver)observer
    backgroundSince:(double*)start;
+ (void)removeObserver:(FSTLifecycleObserver)observer;
@end

@implementation FSTConnectivityLifecycle

static double backgroundStart;
static NSMutableArray<FSTLifecycleObserver>* lifecycleObservers;

+ (void)load {
  lifecycleObservers = [NSMutableArray array];
  NSNotificationCenter* center = [NSNotificationCenter defaultCenter];
  [center addObserver:self
             selector:@selector(didFinishLaunching:)
                 name:UIApplicationDidFinishLaunchingNotification
               object:nil];
  [center addObserver:self
             selector:@selector(transition:)
                 name:UIApplicationDidEnterBackgroundNotification
               object:nil];
  [center addObserver:self
             selector:@selector(transition:)
                 name:UIApplicationWillEnterForegroundNotification
               object:nil];
}

+ (void)didFinishLaunching:(NSNotification*)notification {
  // Apps cold-launched directly into the background (silent push, background
  // fetch, etc.) never receive UIApplicationDidEnterBackgroundNotification.
  // Inspect notification.object rather than +sharedApplication to stay
  // extension-API-safe.
  id app = notification.object;
  if (![app respondsToSelector:@selector(applicationState)] ||
      [(UIApplication*)app applicationState] != UIApplicationStateBackground) {
    return;
  }
  [self recordTransitionToBackground:YES];
}

+ (void)transition:(NSNotification*)notification {
  BOOL background =
      [notification.name isEqual:UIApplicationDidEnterBackgroundNotification];
  [self recordTransitionToBackground:background];
}

+ (void)recordTransitionToBackground:(BOOL)background {
  @synchronized(self) {
    double now =
        static_cast<double>(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9;
    if (background && backgroundStart) return;
    backgroundStart = background ? now : 0;
    for (FSTLifecycleObserver observer in lifecycleObservers) {
      observer(background, now);
    }
  }
}

+ (void)addObserver:(FSTLifecycleObserver)observer
    backgroundSince:(double*)start {
  @synchronized(self) {
    *start = backgroundStart;
    [lifecycleObservers addObject:observer];
  }
}

+ (void)removeObserver:(FSTLifecycleObserver)observer {
  @synchronized(self) {
    [lifecycleObservers removeObjectIdenticalTo:observer];
  }
}

@end
#endif

namespace firebase {
namespace firestore {
namespace remote {

namespace {

using NetworkStatus = ConnectivityMonitor::NetworkStatus;
using util::AsyncQueue;
using util::TimerId;

constexpr double kShortBackgroundRestartThresholdSeconds = 15.0;
constexpr auto kInterfaceSwitchDebounceDelay = std::chrono::seconds(2);

// Even generations are disabled. Handler access is confined to the main thread;
// worker callbacks only read this atomic and never retain an account's handler.
std::atomic<uint64_t> diagnostic_generation{0};
std::atomic<uint64_t> listener_diagnostic_generation{0};
std::atomic<uint64_t> next_diagnostic_monitor_id{0};
void (^diagnostic_handler)(NSDictionary<NSString*, id>*) = nil;
void (^listener_diagnostic_handler)(NSDictionary<NSString*, id>*) = nil;

std::mutex read_tracking_mutex;
std::atomic<bool> read_tracking_enabled{false};
void (^read_event_handler)(NSDictionary<NSString*, id>*) = nil;

std::mutex error_tracking_mutex;
std::atomic<uint64_t> error_tracking_generation{0};
void (^error_event_handler)(NSDictionary<NSString*, id>*) = nil;

struct ActiveListenerEntry {
  bool is_document = false;
  std::string path;
};
std::mutex active_listeners_mutex;
std::unordered_map<const void*, ActiveListenerEntry> active_listeners;

NSString* StatusName(absl::optional<NetworkStatus> status) {
  if (!status.has_value()) return @"unknown";
  switch (status.value()) {
    case NetworkStatus::Unavailable: return @"unavailable";
    case NetworkStatus::Available: return @"available";
    case NetworkStatus::AvailableViaCellular: return @"cellular";
  }
  return @"unknown";
}

NetworkStatus ToNetworkStatus(nw_path_t path) {
  nw_path_status_t status = nw_path_get_status(path);
  if (status != nw_path_status_satisfied) {
    return NetworkStatus::Unavailable;
  }

#if TARGET_OS_IPHONE || TARGET_OS_VISION
  if (nw_path_uses_interface_type(path, nw_interface_type_cellular)) {
    return NetworkStatus::AvailableViaCellular;
  }
#endif
  return NetworkStatus::Available;
}

}  // namespace

void SetConnectivityDiagnosticHandler(void (^handler)(NSDictionary<NSString*, id>*)) {
  HARD_ASSERT([NSThread isMainThread], "Connectivity diagnostics must be configured on main.");
  diagnostic_handler = [handler copy];
  const auto next = (diagnostic_generation.load() + 2) & ~uint64_t{1};
  diagnostic_generation.store(next | (handler ? 1 : 0));
}

void SetListenerDiagnosticHandler(void (^handler)(NSDictionary<NSString*, id>*)) {
  HARD_ASSERT([NSThread isMainThread], "Listener diagnostics must be configured on main.");
  listener_diagnostic_handler = [handler copy];
  const auto next = (listener_diagnostic_generation.load() + 2) & ~uint64_t{1};
  listener_diagnostic_generation.store(next | (handler ? 1 : 0));
}

void SetReadEventHandler(void (^handler)(NSDictionary<NSString*, id>*)) {
  std::lock_guard<std::mutex> lock(read_tracking_mutex);
  read_event_handler = [handler copy];
  read_tracking_enabled.store(handler != nil, std::memory_order_release);
}

void SetErrorEventHandler(void (^handler)(NSDictionary<NSString*, id>*)) {
  std::lock_guard<std::mutex> lock(error_tracking_mutex);
  error_event_handler = [handler copy];
  const auto next =
      (error_tracking_generation.load(std::memory_order_relaxed) + 2) & ~uint64_t{1};
  error_tracking_generation.store(next | (handler ? 1 : 0),
                                  std::memory_order_release);
}

NSDictionary<NSString*, NSArray<NSString*>*>* ActiveListenerPaths() {
  NSMutableArray<NSString*>* query_paths = [NSMutableArray array];
  NSMutableArray<NSString*>* document_paths = [NSMutableArray array];
  std::lock_guard<std::mutex> lock(active_listeners_mutex);
  for (const auto& entry : active_listeners) {
    NSString* path = [NSString stringWithUTF8String:entry.second.path.c_str()];
    if (!path) continue;
    if (entry.second.is_document) {
      [document_paths addObject:path];
    } else {
      [query_paths addObject:path];
    }
  }
  return @{
    @"query": query_paths,
    @"document": document_paths,
  };
}

uint64_t DiagnosticGeneration() {
  const auto generation = diagnostic_generation.load();
  return (generation & 1) ? generation : 0;
}
uint64_t ListenerDiagnosticGeneration() {
  const auto generation = listener_diagnostic_generation.load();
  return (generation & 1) ? generation : 0;
}
uint64_t NextDiagnosticID() {
  static std::atomic<uint64_t> next{0};
  return ++next;
}
double DiagnosticNow() { return [NSProcessInfo processInfo].systemUptime; }
thread_local SnapshotDeliveryDiagnostic snapshot_delivery;
SnapshotDeliveryDiagnostic CurrentSnapshotDeliveryDiagnostic() {
  const uint64_t g = snapshot_delivery.generation;
  if (!g) return {};
  const bool app_callback =
      snapshot_delivery.source ==
      SnapshotDeliveryDiagnostic::Source::SnapshotCallback;
  const auto current =
      app_callback ? DiagnosticGeneration() : ListenerDiagnosticGeneration();
  return g == current ? snapshot_delivery : SnapshotDeliveryDiagnostic{};
}
SnapshotDeliveryDiagnostic SetSnapshotDeliveryDiagnostic(SnapshotDeliveryDiagnostic value) {
  const auto previous = snapshot_delivery;
  snapshot_delivery = value;
  return previous;
}
void EmitDiagnostic(uint64_t generation, const char* component, const char* stage,
                    std::initializer_list<std::pair<const char*, double>> fields) {
  if (!generation || generation != DiagnosticGeneration()) return;
  NSMutableDictionary* properties = [@{
    @"component": @(component), @"stage": @(stage), @"schema_version": @2
  } mutableCopy];
  for (const auto& field : fields) properties[@(field.first)] = @(field.second);
  const double queued_at = DiagnosticNow();
  properties[@"event_uptime_ms"] = @(queued_at * 1000);
  dispatch_async(dispatch_get_main_queue(), ^{
    if (generation != DiagnosticGeneration() || !diagnostic_handler) return;
    properties[@"main_queue_wait_ms"] = @((DiagnosticNow() - queued_at) * 1000);
    diagnostic_handler(properties);
  });
}

bool ReadTrackingEnabled() {
  return read_tracking_enabled.load(std::memory_order_acquire);
}

void EmitReadEvent(const char* kind, const std::string& path, int32_t count,
                   bool is_document, bool has_resume_token) {
  if (!ReadTrackingEnabled()) return;
  void (^handler)(NSDictionary<NSString*, id>*) = nil;
  {
    std::lock_guard<std::mutex> lock(read_tracking_mutex);
    handler = read_event_handler;
  }
  if (!handler) return;
  @autoreleasepool {
    NSString* ns_path = [NSString stringWithUTF8String:path.c_str()] ?: @"";
    NSDictionary<NSString*, id>* event = @{
      @"kind": @(kind),
      @"path": ns_path,
      @"count": @(count),
      @"is_document": @(is_document),
      @"has_resume_token": @(has_resume_token),
    };
    handler(event);
  }
}

bool ErrorTrackingEnabled() {
  return (error_tracking_generation.load(std::memory_order_acquire) & 1) != 0;
}

void EmitFirestoreError(const char* source, const char* operation,
                        const std::string& path, int32_t code,
                        const std::string& message) {
  const uint64_t generation =
      error_tracking_generation.load(std::memory_order_acquire);
  if (!(generation & 1)) return;
  NSString* ns_source = @(source);
  NSString* ns_op = @(operation);
  NSString* ns_path = [NSString stringWithUTF8String:path.c_str()] ?: @"";
  NSString* ns_message = [NSString stringWithUTF8String:message.c_str()] ?: @"";
  dispatch_async(dispatch_get_main_queue(), ^{
    void (^handler)(NSDictionary<NSString*, id>*) = nil;
    {
      std::lock_guard<std::mutex> lock(error_tracking_mutex);
      if (generation != error_tracking_generation.load(std::memory_order_acquire)) {
        return;
      }
      handler = error_event_handler;
    }
    if (!handler) return;
    handler(@{
      @"source": ns_source,
      @"operation": ns_op,
      @"path": ns_path,
      @"code": @(code),
      @"description": ns_message,
    });
  });
}

void RegisterActiveListener(const void* token, bool is_document,
                            const std::string& path) {
  std::lock_guard<std::mutex> lock(active_listeners_mutex);
  active_listeners[token] = ActiveListenerEntry{is_document, path};
}

void UnregisterActiveListener(const void* token) {
  std::lock_guard<std::mutex> lock(active_listeners_mutex);
  active_listeners.erase(token);
}

void EmitListenerDiagnostic(uint64_t generation, uint64_t listener_id,
                            const char* stage, const char* source,
                            const std::string& path, bool from_cache,
                            bool has_pending_writes, int32_t doc_count,
                            double ready_at) {
  if (!generation || generation != ListenerDiagnosticGeneration()) return;
  const bool is_snapshot = (std::strcmp(stage, "snapshot") == 0);
  const bool is_added = (std::strcmp(stage, "added") == 0);
  NSString* ns_stage = @(stage);
  NSString* ns_source = @(source);
  NSString* ns_path = [NSString stringWithUTF8String:path.c_str()] ?: @"";
  dispatch_async(dispatch_get_main_queue(), ^{
    if (generation != ListenerDiagnosticGeneration() || !listener_diagnostic_handler) return;
    ScopedSnapshotDeliveryDiagnostic delivery_scope(
        (is_snapshot && ready_at > 0)
            ? SnapshotDeliveryDiagnostic{generation, ready_at, DiagnosticNow(),
                                         SnapshotDeliveryDiagnostic::Source::
                                             ListenerDiagnosticHandler}
            : SnapshotDeliveryDiagnostic{});
    NSMutableDictionary<NSString*, id>* payload = [@{
      @"listener_id": @(listener_id),
      @"stage": ns_stage,
      @"source": ns_source,
      @"path": ns_path,
      @"is_from_cache": @(from_cache),
      @"has_pending_writes": @(has_pending_writes),
      @"document_count": @(doc_count),
    } mutableCopy];
    if (is_added && ready_at > 0) {
      payload[@"started_at"] = @(ready_at);
    }
    listener_diagnostic_handler(payload);
  });
}

thread_local bool current_listen_is_one_shot = false;
bool IsCurrentListenOneShot() { return current_listen_is_one_shot; }
bool SetCurrentListenOneShot(bool value) {
  const bool previous = current_listen_is_one_shot;
  current_listen_is_one_shot = value;
  return previous;
}

std::atomic<size_t> max_reconnect_in_flight_watch_targets{500};
std::atomic<size_t> max_foreground_in_flight_watch_targets{500};
std::atomic<bool> watch_target_pacing_enabled{true};
std::atomic<bool> connectivity_hardening_enabled{true};
std::atomic<int> grpc_keepalive_timeout_ms{10 * 1000};

void SetWatchTargetPacingLimits(size_t max_reconnect_in_flight,
                                size_t max_foreground_in_flight) {
  constexpr size_t kMinLimit = 1;
  constexpr size_t kMaxLimit = 100000;
  max_reconnect_in_flight_watch_targets.store(
      std::min(kMaxLimit, std::max(kMinLimit, max_reconnect_in_flight)),
      std::memory_order_release);
  max_foreground_in_flight_watch_targets.store(
      std::min(kMaxLimit, std::max(kMinLimit, max_foreground_in_flight)),
      std::memory_order_release);
}

size_t MaxReconnectInFlightWatchTargets() {
  return max_reconnect_in_flight_watch_targets.load(std::memory_order_acquire);
}

size_t MaxForegroundInFlightWatchTargets() {
  return max_foreground_in_flight_watch_targets.load(std::memory_order_acquire);
}

void SetWatchTargetPacingEnabled(bool enabled) {
  watch_target_pacing_enabled.store(enabled, std::memory_order_release);
}

bool WatchTargetPacingEnabled() {
  return watch_target_pacing_enabled.load(std::memory_order_acquire);
}

void SetConnectivityHardeningEnabled(bool enabled) {
  connectivity_hardening_enabled.store(enabled, std::memory_order_release);
}

bool ConnectivityHardeningEnabled() {
  return connectivity_hardening_enabled.load(std::memory_order_acquire);
}

void SetGrpcKeepaliveTimeoutMs(int timeout_ms) {
  grpc_keepalive_timeout_ms.store(timeout_ms > 0 ? timeout_ms : 0,
                                  std::memory_order_release);
}

int GrpcKeepaliveTimeoutMs() {
  return grpc_keepalive_timeout_ms.load(std::memory_order_acquire);
}

void ConnectivityMonitorApple::RecordDiagnostic(
    uint64_t generation, double observed_at, double processed_at, bool foreground,
    absl::optional<NetworkStatus> previous_status, bool callbacks_invoked,
    NSString* action) {
  if (!(generation & 1) || generation != diagnostic_generation.load()) return;

  if (diagnostic_generation_ != generation) {
    diagnostic_generation_ = generation;
    diagnostic_monitor_id_ = ++next_diagnostic_monitor_id;
    diagnostic_foreground_id_ = 0;
    diagnostic_foreground_at_ = 0;
    diagnostic_last_path_at_ = 0;
    diagnostic_awaiting_path_ = false;
  }
  if (foreground) {
    ++diagnostic_foreground_id_;
    diagnostic_foreground_at_ = observed_at;
    diagnostic_awaiting_path_ = true;
  }

  NSMutableDictionary<NSString*, id>* properties = [@{
    @"stage": foreground ? @"foreground" : @"path_update",
    @"monitor_id": @(diagnostic_monitor_id_),
    @"foreground_id": @(diagnostic_foreground_id_),
    @"event_uptime_ms": @(observed_at * 1000),
    @"worker_queue_wait_ms": @((processed_at - observed_at) * 1000),
    @"stored_status": StatusName(previous_status),
    @"status": StatusName(current_status()),
    @"connectivity_callbacks_invoked": @(callbacks_invoked),
    @"action": action,
  } mutableCopy];

  if (foreground) {
    if (diagnostic_last_path_at_ > 0) {
      properties[@"last_path_update_age_ms"] = @((processed_at - diagnostic_last_path_at_) * 1000);
    }
  } else {
    // A path callback received before foregrounding can be processed after it.
    if (diagnostic_foreground_at_ > 0 && observed_at >= diagnostic_foreground_at_) {
      properties[@"since_foreground_ms"] = @((observed_at - diagnostic_foreground_at_) * 1000);
      properties[@"first_path_after_foreground"] = @(diagnostic_awaiting_path_);
      diagnostic_awaiting_path_ = false;
    }
    diagnostic_last_path_at_ = observed_at;
  }

  const double queued_at = [NSProcessInfo processInfo].systemUptime;
  properties[@"worker_processing_ms"] = @((queued_at - processed_at) * 1000);
  dispatch_async(dispatch_get_main_queue(), ^{
    if (generation != diagnostic_generation.load() || !diagnostic_handler) return;
    properties[@"main_queue_wait_ms"] = @(([NSProcessInfo processInfo].systemUptime - queued_at) * 1000);
    diagnostic_handler(properties);
  });
}

void ConnectivityMonitorApple::HandlePathUpdate(
    NetworkStatus status, uint64_t generation, double observed_at) {
  const bool record = (generation & 1) && generation == diagnostic_generation.load();
  const double processed_at = record ? [NSProcessInfo processInfo].systemUptime : 0;
  const auto previous_status = current_status();
  bool notified = false;
  NSString* action = @"unchanged";

  if (!previous_status.has_value()) {
    SetInitialStatus(status);
    action = @"initialize";
  } else if (!connectivity_hardening_enabled_) {
    notified = (status != previous_status.value());
    MaybeInvokeCallbacks(status);
    action = notified ? @"notify" : @"unchanged";
  } else if (in_background_) {
    path_debounce_timer_.Cancel();
    if (status != previous_status.value()) {
      path_changed_in_background_ = true;
      pending_path_status_ = status;
      action = @"deferred_background";
    } else if (pending_path_status_.has_value()) {
      pending_path_status_ = status;
      action = @"deferred_background";
    }
  } else if (status == previous_status.value()) {
    // Returned to the already-active status before a debounce timer fired.
    path_debounce_timer_.Cancel();
    pending_path_status_.reset();
    action = @"unchanged";
  } else if (pending_path_status_ == status) {
    // The original interface-switch deadline still applies.
    action = @"debounced";
  } else if (previous_status.value() != NetworkStatus::Unavailable &&
             status != NetworkStatus::Unavailable) {
    // Debounce transient Wi-Fi <-> cellular switches (e.g. Wi-Fi Assist) so
    // brief flaps do not tear down an active listen stream.
    pending_path_status_ = status;
    path_debounce_timer_.Cancel();
    std::weak_ptr<State> weak_state = state_;
    path_debounce_timer_ = queue()->EnqueueAfterDelay(
        kInterfaceSwitchDebounceDelay, TimerId::ConnectivityDebounce,
        [raw_this = this, weak_state] {
          if (weak_state.expired()) return;
          raw_this->path_debounce_timer_ = {};
          if (raw_this->in_background_ || !raw_this->pending_path_status_.has_value()) {
            return;
          }
          const auto pending = raw_this->pending_path_status_.value();
          raw_this->pending_path_status_.reset();
          const auto prev = raw_this->current_status();
          const auto gen = diagnostic_generation.load();
          const bool rec = (gen & 1) != 0;
          const double now = rec ? [NSProcessInfo processInfo].systemUptime : 0;
          const bool changed = !prev.has_value() || prev.value() != pending;
          raw_this->MaybeInvokeCallbacks(pending);
          if (rec) {
            raw_this->RecordDiagnostic(gen, now, now, false, prev, changed,
                                       changed ? @"notify" : @"unchanged");
          }
        });
    action = @"debounced";
  } else {
    // Offline <-> online transitions take effect immediately.
    path_debounce_timer_.Cancel();
    pending_path_status_.reset();
    MaybeInvokeCallbacks(status);
    notified = true;
    action = @"notify";
  }

  if (record) {
    RecordDiagnostic(generation, observed_at, processed_at, false, previous_status,
                     notified, action);
  }
}

void ConnectivityMonitorApple::HandleDidEnterBackground(double backgrounded_at) {
  if (!connectivity_hardening_enabled_) return;
  in_background_ = true;
  background_entered_at_ = backgrounded_at;
  path_debounce_timer_.Cancel();
  path_changed_in_background_ = pending_path_status_.has_value();
}

void ConnectivityMonitorApple::HandleWillEnterForeground(
    uint64_t generation, double observed_at, double foregrounded_at) {
  const bool record = (generation & 1) && generation == diagnostic_generation.load();
  const double processed_at = record ? [NSProcessInfo processInfo].systemUptime : 0;
  const auto previous_status = current_status();

  if (!connectivity_hardening_enabled_) {
    bool notify = false;
    NSString* action = @"skip_unknown";
    if (!previous_status.has_value()) {
      action = @"skip_unknown";
    } else if (previous_status.value() == NetworkStatus::Unavailable) {
      action = @"skip_unavailable";
    } else {
      InvokeCallbacks(previous_status.value());
      notify = true;
      action = @"notify";
    }
    if (record) {
      RecordDiagnostic(generation, observed_at, processed_at, true, previous_status,
                       notify, action);
    }
    return;
  }

  const bool was_in_background = in_background_;

  if (!was_in_background) {
    // Preserve any active foreground interface-switch debounce timer when there
    // is no recorded background interval to reconcile.
    if (record) {
      NSString* action = !previous_status.has_value()
                             ? @"skip_unknown"
                             : (previous_status.value() == NetworkStatus::Unavailable
                                    ? @"skip_unavailable"
                                    : @"skip_not_backgrounded");
      RecordDiagnostic(generation, observed_at, processed_at, true, previous_status,
                       false, action);
    }
    return;
  }

  const double bg_duration = std::max(0.0, foregrounded_at - background_entered_at_);
  const bool path_changed = path_changed_in_background_;
  const auto deferred_status = pending_path_status_;

  in_background_ = false;
  background_entered_at_ = 0;
  path_changed_in_background_ = false;
  pending_path_status_.reset();
  path_debounce_timer_.Cancel();

  const auto effective_status = deferred_status.has_value() ? deferred_status : previous_status;

  bool notify = false;
  NSString* action = @"skip_unknown";
  if (!effective_status.has_value()) {
    action = @"skip_unknown";
  } else if (effective_status.value() == NetworkStatus::Unavailable) {
    notify = deferred_status.has_value() && previous_status != effective_status;
    if (notify) InvokeCallbacks(NetworkStatus::Unavailable);
    action = notify ? @"notify" : @"skip_unavailable";
  } else if (bg_duration >= kShortBackgroundRestartThresholdSeconds || path_changed) {
    InvokeCallbacks(effective_status.value());
    notify = true;
    action = @"notify";
  } else {
    action = @"skip_short_background";
  }

  if (record) {
    RecordDiagnostic(generation, observed_at, processed_at, true, previous_status,
                     notify, action);
  }
}

ConnectivityMonitorApple::ConnectivityMonitorApple(
    const std::shared_ptr<AsyncQueue>& worker_queue,
    bool start_path_monitor)
    : ConnectivityMonitor{worker_queue},
      connectivity_hardening_enabled_{ConnectivityHardeningEnabled()},
      state_{std::make_shared<State>()} {
  HARD_ASSERT(this->queue()->IsCurrentQueue(),
              "ConnectivityMonitorApple must be constructed on its AsyncQueue. "
              "See class comment for why.");

  std::weak_ptr<State> weak_state = state_;
  std::weak_ptr<AsyncQueue> weak_queue = queue();

#if TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION
  lifecycle_observer_ = ^(BOOL background, double time) {
    if (weak_state.expired()) return;
    auto q = weak_queue.lock();
    if (!q) return;
    const auto generation = DiagnosticGeneration();
    const double observed_at = !background && generation ? DiagnosticNow() : 0;
    q->EnqueueRelaxed([raw_this = this, weak_state, background, time,
                       generation, observed_at] {
      if (weak_state.expired()) return;
      if (background) {
        raw_this->HandleDidEnterBackground(time);
      } else {
        raw_this->HandleWillEnterForeground(generation, observed_at, time);
      }
    });
  };
  [FSTConnectivityLifecycle addObserver:lifecycle_observer_
                        backgroundSince:&background_entered_at_];
  if (connectivity_hardening_enabled_) {
    in_background_ = background_entered_at_ != 0;
  } else {
    background_entered_at_ = 0;
  }
#endif

  if (start_path_monitor) {
    monitor_ = nw_path_monitor_create();
    if (!monitor_) {
      LOG_DEBUG("Failed to create network monitor.");
      return;
    }

    dispatch_queue_attr_t attrs = dispatch_queue_attr_make_with_qos_class(
        DISPATCH_QUEUE_SERIAL, QOS_CLASS_UTILITY,
        DISPATCH_QUEUE_PRIORITY_DEFAULT);
    monitor_queue_ = dispatch_queue_create(
        "com.google.firebase.firestore.network.monitor", attrs);

    nw_path_monitor_set_queue(monitor_, monitor_queue_);

    nw_path_monitor_set_update_handler(monitor_, ^(nw_path_t path) {
      // Do not hold a strong ref to State across Enqueue. If this block held a
      // strong ref, ~ConnectivityMonitorApple() could run to completion on the
      // worker queue while the ref was still alive, and the enqueued inner lambda
      // would then see weak_state as not expired and dereference a freed
      // raw_this.
      if (weak_state.expired()) return;
      auto q = weak_queue.lock();
      if (!q) return;
      auto status = ToNetworkStatus(path);
      const auto generation = diagnostic_generation.load();
      const double observed_at = (generation & 1) ? [NSProcessInfo processInfo].systemUptime : 0;
      q->Enqueue([raw_this = this, weak_state, status, generation, observed_at]() {
        // Reliable because this lambda and the destructor run on the same serial
        // AsyncQueue.
        if (weak_state.expired()) return;

        raw_this->HandlePathUpdate(status, generation, observed_at);
      });
    });

    nw_path_monitor_start(monitor_);
  }
}

ConnectivityMonitorApple::~ConnectivityMonitorApple() {
  HARD_ASSERT(this->queue()->IsCurrentQueue(),
              "ConnectivityMonitorApple must be destroyed on its AsyncQueue. "
              "See class comment for why.");

  path_debounce_timer_.Cancel();

#if TARGET_OS_IOS || TARGET_OS_TV || TARGET_OS_VISION
  [FSTConnectivityLifecycle removeObserver:lifecycle_observer_];
#endif

  if (monitor_) {
    // Precondition: monitor_ is non-null and was started successfully
    // by the constructor. Both implied by reaching this point.
    nw_path_monitor_cancel(monitor_);
  }

  state_.reset();
  monitor_ = nullptr;
  monitor_queue_ = nullptr;
}

std::unique_ptr<ConnectivityMonitor> ConnectivityMonitor::Create(
    const std::shared_ptr<AsyncQueue>& worker_queue) {
  return absl::make_unique<ConnectivityMonitorApple>(worker_queue);
}

}  // namespace remote
}  // namespace firestore
}  // namespace firebase

#endif  // defined(__APPLE__)
