// Retro-only, opt-in diagnostics. No document paths, payloads, or credentials.
#ifndef FIRESTORE_CORE_SRC_REMOTE_RETRO_DIAGNOSTICS_H_
#define FIRESTORE_CORE_SRC_REMOTE_RETRO_DIAGNOSTICS_H_
#include <cstdint>
#include <initializer_list>
#include <utility>

namespace firebase { namespace firestore { namespace remote {
struct SnapshotDeliveryDiagnostic {
  uint64_t generation = 0;
  double ready_at = 0;
  double delivered_at = 0;
};
#if defined(__APPLE__)
uint64_t DiagnosticGeneration();
uint64_t NextDiagnosticID();
double DiagnosticNow();
void EmitDiagnostic(uint64_t generation, const char* component, const char* stage,
                    std::initializer_list<std::pair<const char*, double>> fields);
SnapshotDeliveryDiagnostic CurrentSnapshotDeliveryDiagnostic();
SnapshotDeliveryDiagnostic SetSnapshotDeliveryDiagnostic(SnapshotDeliveryDiagnostic value);
#else
inline uint64_t DiagnosticGeneration() { return 0; }
inline uint64_t NextDiagnosticID() { return 0; }
inline double DiagnosticNow() { return 0; }
inline void EmitDiagnostic(uint64_t, const char*, const char*,
                           std::initializer_list<std::pair<const char*, double>>) {}
inline SnapshotDeliveryDiagnostic CurrentSnapshotDeliveryDiagnostic() { return {}; }
inline SnapshotDeliveryDiagnostic SetSnapshotDeliveryDiagnostic(SnapshotDeliveryDiagnostic) { return {}; }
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
}}}
#endif
