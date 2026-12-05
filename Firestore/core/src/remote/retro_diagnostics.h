// Retro-only, opt-in diagnostics and local read/listener tracking hooks.
// Paths are only delivered to in-process app callbacks, never sent off-device.
#ifndef FIRESTORE_CORE_SRC_REMOTE_RETRO_DIAGNOSTICS_H_
#define FIRESTORE_CORE_SRC_REMOTE_RETRO_DIAGNOSTICS_H_
#include <cstdint>
#include <initializer_list>
#include <string>
#include <utility>

namespace firebase { namespace firestore { namespace remote {
struct SnapshotDeliveryDiagnostic {
  uint64_t generation = 0;
  double ready_at = 0;
  double delivered_at = 0;
};
#if defined(__APPLE__)
uint64_t DiagnosticGeneration();
uint64_t ListenerDiagnosticGeneration();
uint64_t NextDiagnosticID();
double DiagnosticNow();
void EmitDiagnostic(uint64_t generation, const char* component, const char* stage,
                    std::initializer_list<std::pair<const char*, double>> fields);
SnapshotDeliveryDiagnostic CurrentSnapshotDeliveryDiagnostic();
SnapshotDeliveryDiagnostic SetSnapshotDeliveryDiagnostic(SnapshotDeliveryDiagnostic value);

bool ReadTrackingEnabled();
void EmitReadEvent(const char* kind, const std::string& path, int32_t count,
                   bool is_document, bool has_resume_token);
bool ErrorTrackingEnabled();
void EmitFirestoreError(const char* source, const char* operation,
                        const std::string& path, int32_t code,
                        const std::string& message);
void RegisterActiveListener(const void* token, bool is_document,
                            const std::string& path);
void UnregisterActiveListener(const void* token);
void EmitListenerDiagnostic(uint64_t generation, uint64_t listener_id,
                            const char* stage, const char* source,
                            const std::string& path, bool from_cache,
                            bool has_pending_writes, int32_t doc_count,
                            double ready_at);
void MarkTargetOneShot(int32_t target_id, bool is_one_shot);
bool IsTargetOneShot(int32_t target_id);
void ClearTargetOneShot(int32_t target_id);
bool IsCurrentListenOneShot();
bool SetCurrentListenOneShot(bool value);
#else
inline uint64_t DiagnosticGeneration() { return 0; }
inline uint64_t ListenerDiagnosticGeneration() { return 0; }
inline uint64_t NextDiagnosticID() { return 0; }
inline double DiagnosticNow() { return 0; }
inline void EmitDiagnostic(uint64_t, const char*, const char*,
                           std::initializer_list<std::pair<const char*, double>>) {}
inline SnapshotDeliveryDiagnostic CurrentSnapshotDeliveryDiagnostic() { return {}; }
inline SnapshotDeliveryDiagnostic SetSnapshotDeliveryDiagnostic(SnapshotDeliveryDiagnostic) { return {}; }
inline bool ReadTrackingEnabled() { return false; }
inline void EmitReadEvent(const char*, const std::string&, int32_t, bool, bool) {}
inline bool ErrorTrackingEnabled() { return false; }
inline void EmitFirestoreError(const char*, const char*, const std::string&,
                               int32_t, const std::string&) {}
inline void RegisterActiveListener(const void*, bool, const std::string&) {}
inline void UnregisterActiveListener(const void*) {}
inline void EmitListenerDiagnostic(uint64_t, uint64_t, const char*, const char*,
                                   const std::string&, bool, bool, int32_t,
                                   double) {}
inline void MarkTargetOneShot(int32_t, bool) {}
inline bool IsTargetOneShot(int32_t) { return false; }
inline void ClearTargetOneShot(int32_t) {}
inline bool IsCurrentListenOneShot() { return false; }
inline bool SetCurrentListenOneShot(bool) { return false; }
#endif
// Restores the outer callback's context if client code invokes another listener synchronously.
class ScopedSnapshotDeliveryDiagnostic {
 public:
  explicit ScopedSnapshotDeliveryDiagnostic(SnapshotDeliveryDiagnostic value)
      : previous_(SetSnapshotDeliveryDiagnostic(value)) {}
  ~ScopedSnapshotDeliveryDiagnostic() { SetSnapshotDeliveryDiagnostic(previous_); }
 private:
  SnapshotDeliveryDiagnostic previous_;
};
class ScopedOneShotListen {
 public:
  explicit ScopedOneShotListen(bool value)
      : previous_(SetCurrentListenOneShot(value)) {}
  ~ScopedOneShotListen() { SetCurrentListenOneShot(previous_); }
 private:
  bool previous_;
};
}}}
#endif
