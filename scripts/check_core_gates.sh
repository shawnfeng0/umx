#!/usr/bin/env bash
# Core size, public header hygiene, and ARM Cortex-M3 symbol/.rodata gate checker
# for the self-contained UMX C11/C++17 core.
set -euo pipefail

UMX_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="strict"
if [[ "${1:-}" == "--baseline" ]]; then
  MODE="baseline"
elif [[ $# -gt 0 ]]; then
  echo "Usage: $0 [--baseline]" >&2
  exit 2
fi

if [[ "${MODE}" == "baseline" ]]; then
  echo "=== [Phase 0 Baseline Metrics] ==="
  git -C "${UMX_ROOT}" rev-parse --short HEAD 2>/dev/null || true
  mapfile -t BASE_FILES < <(
    find "${UMX_ROOT}/include/umx" "${UMX_ROOT}/src" "${UMX_ROOT}/components" \
      -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.c' -o -name '*.cc' \) 2>/dev/null | sort
  )
  TOTAL_BASE=0
  if [[ ${#BASE_FILES[@]} -gt 0 ]]; then
    TOTAL_BASE="$(wc -l "${BASE_FILES[@]}" | tail -n 1 | awk '{print $1}')"
  fi
  echo "Baseline UMX C/C++ source+header files: ${#BASE_FILES[@]}, physical lines: ${TOTAL_BASE}"
  echo "[PASS] Phase 0 baseline snapshot recorded (--baseline)."
  exit 0
fi

CORE_FILES=(
  "${UMX_ROOT}/include/umx/umx.h"
  "${UMX_ROOT}/include/umx/topic.hpp"
  "${UMX_ROOT}/src/umx_internal.h"
  "${UMX_ROOT}/src/umx_os_posix.h"
  "${UMX_ROOT}/src/umx_stripes.c"
  "${UMX_ROOT}/src/umx_state.c"
  "${UMX_ROOT}/src/umx_queue.c"
  "${UMX_ROOT}/src/umx_api.c"
)

C_UNITS=(
  "${UMX_ROOT}/src/umx_stripes.c"
  "${UMX_ROOT}/src/umx_state.c"
  "${UMX_ROOT}/src/umx_queue.c"
  "${UMX_ROOT}/src/umx_api.c"
)

echo "=== [Gate 1.1] Core Physical Line Count (<= 3,000, target ~2,500) ==="
MISSING=0
for f in "${CORE_FILES[@]}"; do
  if [[ ! -f "${f}" ]]; then
    echo "[FAIL] Missing core file: ${f#${UMX_ROOT}/}" >&2
    MISSING=1
  fi
done
if [[ "${MISSING}" -ne 0 ]]; then
  exit 1
fi

wc -l "${CORE_FILES[@]}"
TOTAL_LOC="$(wc -l "${CORE_FILES[@]}" | tail -n 1 | awk '{print $1}')"
if [[ "${TOTAL_LOC}" -gt 3000 ]]; then
  echo "[FAIL] Core physical line count ${TOTAL_LOC} exceeds hard cap 3,000!" >&2
  exit 1
fi
echo "[PASS] Core physical lines = ${TOTAL_LOC} <= 3,000."

echo "=== [Gate 1.2] Public Header Isolation Scan ==="
PUBLIC_HEADERS=(
  "${UMX_ROOT}/include/umx/umx.h"
  "${UMX_ROOT}/include/umx/topic.hpp"
)
if [[ -f "${UMX_ROOT}/components/umx_poll/include/umx_poll/poll.h" ]]; then
  PUBLIC_HEADERS+=("${UMX_ROOT}/components/umx_poll/include/umx_poll/poll.h")
fi

for h in "${PUBLIC_HEADERS[@]}"; do
  if grep -En '^[[:space:]]*#[[:space:]]*include[[:space:]]*[<"].*(pthread\.h|time\.h|zeroring)' "${h}"; then
    echo "[FAIL] Forbidden include (<pthread.h>/<time.h>/zeroring) found in public header ${h#${UMX_ROOT}/}!" >&2
    exit 1
  fi
done
echo "[PASS] Public headers are clean of <pthread.h>, <time.h>, and zeroring."

echo "=== [Gate 1.3] Cortex-M3 -Os Flash (.text + .data <= 25 KiB / 25,600 B) & Symbol/rodata Gates ==="
for tool in arm-none-eabi-gcc arm-none-eabi-g++ arm-none-eabi-size arm-none-eabi-nm arm-none-eabi-readelf; do
  if ! command -v "${tool}" >/dev/null 2>&1; then
    echo "[FAIL] Required toolchain binary not found: ${tool}" >&2
    exit 1
  fi
done

TMPDIR="$(mktemp -d)"
trap 'rm -rf "${TMPDIR}"' EXIT

POSIX_INC_FLAGS=()
NUTTX_INC="${RTOS_ROOT:-$HOME/rtos}/nuttxspace/nuttx/include"
if [[ "${UMX_GATE_FORCE_STUB:-0}" != "1" && -f "${NUTTX_INC}/pthread.h" ]]; then
  echo "Using NuttX RTOS POSIX headers: ${NUTTX_INC}"
  POSIX_INC_FLAGS=(-D__NuttX__ -isystem "${NUTTX_INC}")
else
  echo "Using minimal 32-bit POSIX header stub in ${TMPDIR}/posix_stub"
  STUB_DIR="${TMPDIR}/posix_stub"
  mkdir -p "${STUB_DIR}"

  cat > "${STUB_DIR}/errno.h" <<'EOF'
#pragma once
#include_next <errno.h>
#ifndef EINTR
#define EINTR 4
#endif
#ifndef EPERM
#define EPERM 1
#endif
#ifndef ENOTSUP
#define ENOTSUP 95
#endif
#ifndef ETIMEDOUT
#define ETIMEDOUT 110
#endif
EOF

  cat > "${STUB_DIR}/unistd.h" <<'EOF'
#pragma once
#include_next <unistd.h>
#ifndef _POSIX_THREADS
#define _POSIX_THREADS 200809L
#endif
#ifndef _POSIX_THREAD_PRIO_INHERIT
#define _POSIX_THREAD_PRIO_INHERIT 200809L
#endif
EOF

  cat > "${STUB_DIR}/time.h" <<'EOF'
#pragma once
#include_next <time.h>
#include <stdint.h>
#ifndef CLOCK_MONOTONIC
#define CLOCK_MONOTONIC 1
#endif
#ifndef _CLOCKID_T_DECLARED
typedef int clockid_t;
#define _CLOCKID_T_DECLARED
#endif
int clock_gettime(clockid_t clk_id, struct timespec *tp);
EOF

  cat > "${STUB_DIR}/pthread.h" <<'EOF'
#pragma once
#include <stdint.h>
#include <time.h>
#ifndef PTHREAD_PRIO_NONE
#define PTHREAD_PRIO_NONE 0
#endif
#ifndef PTHREAD_PRIO_INHERIT
#define PTHREAD_PRIO_INHERIT 1
#endif
#ifndef _SYS__PTHREADTYPES_H_
typedef struct { uint32_t _raw[7]; } pthread_once_t;
#define PTHREAD_ONCE_INIT {{0u, 0u, 0u, 0u, 0u, 0u, 0u}}
typedef struct { uint32_t _raw[6]; } pthread_mutex_t;
typedef struct { uint32_t _raw[1]; } pthread_mutexattr_t;
typedef struct { uint32_t _raw[6]; } pthread_cond_t;
typedef struct { uint32_t _raw[2]; } pthread_condattr_t;
#else
#ifndef PTHREAD_ONCE_INIT
#define PTHREAD_ONCE_INIT { 1, 0 }
#endif
#endif

int pthread_once(pthread_once_t *once_control, void (*init_routine)(void));
int pthread_mutexattr_init(pthread_mutexattr_t *attr);
int pthread_mutexattr_destroy(pthread_mutexattr_t *attr);
int pthread_mutexattr_setprotocol(pthread_mutexattr_t *attr, int protocol);
int pthread_mutex_init(pthread_mutex_t *mutex, const pthread_mutexattr_t *attr);
int pthread_mutex_destroy(pthread_mutex_t *mutex);
int pthread_mutex_lock(pthread_mutex_t *mutex);
int pthread_mutex_unlock(pthread_mutex_t *mutex);
int pthread_condattr_init(pthread_condattr_t *attr);
int pthread_condattr_destroy(pthread_condattr_t *attr);
int pthread_condattr_setclock(pthread_condattr_t *attr, clockid_t clock_id);
int pthread_cond_init(pthread_cond_t *cond, const pthread_condattr_t *attr);
int pthread_cond_destroy(pthread_cond_t *cond);
int pthread_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mutex);
int pthread_cond_timedwait(pthread_cond_t *cond, pthread_mutex_t *mutex, const struct timespec *abstime);
int pthread_cond_signal(pthread_cond_t *cond);
int pthread_cond_broadcast(pthread_cond_t *cond);
EOF

  POSIX_INC_FLAGS=(-isystem "${STUB_DIR}")
fi

C_FLAGS=(
  -mcpu=cortex-m3 -mthumb -mabi=aapcs -Os
  -std=c11 -ffunction-sections -fdata-sections
  -Wall -Wextra -Werror
  "${POSIX_INC_FLAGS[@]}"
  -I"${UMX_ROOT}/include"
  -I"${UMX_ROOT}/src"
)

OBJ_LIST=()
for src in "${C_UNITS[@]}"; do
  base="$(basename "${src}" .c)"
  obj="${TMPDIR}/${base}.o"
  arm-none-eabi-gcc "${C_FLAGS[@]}" -c "${src}" -o "${obj}"
  OBJ_LIST+=("${obj}")
done

arm-none-eabi-size -B "${OBJ_LIST[@]}"
TOTAL_BYTES="$(arm-none-eabi-size -B "${OBJ_LIST[@]}" | awk 'NR>1 {sum += $1 + $2} END {print sum+0}')"
if [[ "${TOTAL_BYTES}" -gt 25600 ]]; then
  echo "[FAIL] Cortex-M3 C11 core .text + .data = ${TOTAL_BYTES} B > 25,600 B (25 KiB)!" >&2
  exit 1
fi
echo "[PASS] Cortex-M3 C11 core .text + .data = ${TOTAL_BYTES} B <= 25,600 B (25 KiB)."

# Compile C++17 template probe TU verifying zero __cxa_guard_*, atexit, .init_array, and .rodata type leaks
cat > "${TMPDIR}/cpp_probe.cc" <<'EOF'
#include <umx/topic.hpp>
#include <stdint.h>

struct ProbePodTopic {
  uint32_t a;
  uint32_t b;
};

struct ProbeNonPodTopic {
  volatile uint32_t v;
  ProbeNonPodTopic() noexcept : v(1u) {}
  explicit ProbeNonPodTopic(uint32_t x) noexcept : v(x) {}
  ProbeNonPodTopic(const ProbeNonPodTopic &o) noexcept : v(o.v) {}
  ProbeNonPodTopic &operator=(const ProbeNonPodTopic &o) noexcept { v = o.v; return *this; }
  ~ProbeNonPodTopic() noexcept { v = 0u; }
};

UMX_DEFINE_TOPIC(probe_pod_state, ProbePodTopic, 1, UMX_INIT({1u, 2u}));
UMX_DEFINE_TOPIC(probe_nonpod_q, ProbeNonPodTopic, 4, UMX_LOSSLESS);

extern "C" int umx_cpp_probe_entry(void) {
  umx::Topic<ProbeNonPodTopic, 4, umx::Mode::kLossless> local_q;
  auto lp = umx::Advertise(local_q);
  auto ls = umx::Subscribe(local_q);
  (void)lp.Emplace(7u);
  ProbeNonPodTopic out;
  (void)ls.TryRecv(&out);

  auto gp = umx::Advertise(UMX_ID(probe_pod_state));
  (void)gp.Publish(ProbePodTopic{3u, 4u});
  ProbePodTopic pod_out{};
  (void)umx::StateGet(UMX_ID(probe_pod_state), &pod_out);

  auto npp = umx::Advertise(UMX_ID(probe_nonpod_q));
  (void)npp.Emplace(9u);
  return static_cast<int>(pod_out.a + out.v);
}
EOF

PROBE_OBJ="${TMPDIR}/cpp_probe.o"
arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -mabi=aapcs -Os -std=c++17 \
  -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit \
  -ffunction-sections -fdata-sections -Wall -Wextra -Wshadow -Werror \
  -I"${UMX_ROOT}/include" -c "${TMPDIR}/cpp_probe.cc" -o "${PROBE_OBJ}"

ALL_OBJS=("${OBJ_LIST[@]}" "${PROBE_OBJ}")
if arm-none-eabi-nm -u "${ALL_OBJS[@]}" | grep -E '(__atomic_.*_8|__cxa_guard_|\b(atexit|__cxa_atexit|__aeabi_atexit)\b)'; then
  echo "[FAIL] Forbidden symbol (__atomic_*_8, __cxa_guard_*, or *atexit) detected in Cortex-M3 objects!" >&2
  exit 1
fi

for obj in "${ALL_OBJS[@]}"; do
  if arm-none-eabi-readelf -S -W "${obj}" | sed -n 's/.*\] \(\.init_array[^[:space:]]*\).*/\1/p' | grep -q '.'; then
    echo "[FAIL] Non-empty .init_array section found in ${obj}!" >&2
    exit 1
  fi
  while IFS= read -r sec; do
    [[ -z "${sec}" ]] && continue
    if arm-none-eabi-readelf -p "${sec}" "${obj}" 2>/dev/null | grep -E '(PRETTY_FUNCTION|ProbePodTopic|ProbeNonPodTopic|TypeHash)'; then
      echo "[FAIL] Type-name or PRETTY_FUNCTION leak found in ${sec} of ${obj}!" >&2
      exit 1
    fi
  done < <(arm-none-eabi-readelf -S -W "${obj}" | sed -n 's/.*\] \(\.rodata[^[:space:]]*\).*/\1/p')
done

echo "[PASS] All Cortex-M3 symbol, .init_array, and .rodata* leak gates passed."
