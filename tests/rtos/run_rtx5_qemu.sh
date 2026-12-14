#!/usr/bin/env bash
# Builds and runs the UMX PAL smoke suite on Keil RTX5 (CMSIS-RTOS2) inside
# QEMU mps2-an385 (ARM Cortex-M3). Needs CMSIS_5 at $RTOS_ROOT/CMSIS_5.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UMX_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RTOS_ROOT="${RTOS_ROOT:-$HOME/rtos}"
BUILD_ROOT="${BUILD_ROOT:-$HOME/build}"
TIMEOUT_S="${TIMEOUT_S:-60}"

C="${RTOS_ROOT}/CMSIS_5/CMSIS"
B="${SCRIPT_DIR}/rtx5"
O="${BUILD_ROOT}/umx_rtx5_m3"
ZERORING_ROOT="${UMX_ZERORING_LOCAL_PATH:-${UMX_ROOT}/../zeroring}"
MARKER="UMX_RTOS_ALL_PASS (Keil RTX5)"
PAL_MARKER="UMX_PAL_RTX5_ALL_PASS"

CPU="-mcpu=cortex-m3 -mthumb"
INC="-I${B} -I${C}/RTOS2/RTX/Include -I${C}/RTOS2/RTX/Source -I${C}/RTOS2/Include -I${C}/Core/Include"
CF="${CPU} -Os -fno-strict-aliasing -ffunction-sections -fdata-sections ${INC}"
CXXF="-std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit \
  -Wall -Wextra -Wshadow -DUMX_PAL_RTX5=1 \
  -isystem ${ZERORING_ROOT}/include -I${UMX_ROOT}/include -I${UMX_ROOT}/src \
  -I${UMX_ROOT}/components/umx_pal/include -I${UMX_ROOT}/components/umx_wq/include"

mkdir -p "${O}"; cd "${O}"; rm -f ./*.o

for f in rtx_delay rtx_evflags rtx_kernel rtx_lib rtx_memory rtx_mempool rtx_msgqueue \
         rtx_mutex rtx_semaphore rtx_system rtx_thread rtx_timer; do
  arm-none-eabi-gcc ${CF} -w -std=gnu11 -c "${C}/RTOS2/RTX/Source/${f}.c" -o "${f}.o"
done
cp "${C}/RTOS2/RTX/Config/RTX_Config.c" ./RTX_Config.c  # resolve "RTX_Config.h" to ours
arm-none-eabi-gcc ${CF} -w -std=gnu11 -c ./RTX_Config.c -o RTX_Config.o
arm-none-eabi-gcc ${CF} -w -std=gnu11 -c "${C}/RTOS2/Source/os_systick.c" -o os_systick.o
arm-none-eabi-gcc ${CF} -x assembler-with-cpp -c "${C}/RTOS2/RTX/Source/GCC/irq_armv7m.S" -o irq_armv7m.o
arm-none-eabi-gcc ${CF} -w -std=gnu11 -c "${B}/startup.c" -o startup.o
# PAL-level suite (real NVIC ISR -> WakeEvent) + full UMX core smoke, both on RTX5.
SRCS=(
  components/umx_pal/src/pal_rtx5.cc
  components/umx_wq/src/work_queue.cc
  src/core/types.cc src/core/dispatcher.cc src/core/wake.cc
  src/core/engine_snap_u32.cc src/core/engine_snap_pod.cc src/core/engine_snap_obj.cc
  src/core/engine_slot_fixed.cc src/core/engine_slot_bytes.cc src/core/engine_mpmc_ring.cc
  src/core/node.cc src/core/event_loop.cc src/api/umx_c.cc
  tests/rtos/umx_rtos_smoke.cc
  tests/rtos/rtx5/pal_rtx5_smoke.cc
)
for f in "${SRCS[@]}"; do
  arm-none-eabi-g++ ${CF} ${CXXF} -c "${UMX_ROOT}/${f}" -o "umx_$(basename "${f}" .cc).o"
done

# Hard gate: no 64-bit atomic helpers, no __cxa_guard_*, no type-name .rodata leaks on Cortex-M3.
if arm-none-eabi-nm -u umx_*.o | grep -E '(__atomic_.*_8|__cxa_guard)'; then
  echo "[FAIL] Forbidden 64-bit atomic or __cxa_guard symbol detected in RTX5 objects!"
  exit 1
fi
if arm-none-eabi-strings umx_types.o umx_dispatcher.o umx_wake.o \
    umx_engine_snap_u32.o umx_engine_snap_pod.o umx_engine_snap_obj.o \
    umx_engine_slot_fixed.o umx_engine_slot_bytes.o umx_engine_mpmc_ring.o \
    umx_node.o umx_event_loop.o umx_umx_c.o | \
    grep -E '(PRETTY_FUNCTION|TypeHash)'; then
  echo "[FAIL] Type-name .rodata leak detected in RTX5 Cortex-M3 core objects!"
  exit 1
fi
echo "[PASS] ARM Cortex-M3 0 __atomic_*_8, 0 __cxa_guard_*, 0 .rodata leak gate passed!"

arm-none-eabi-g++ ${CPU} -specs=nano.specs -specs=nosys.specs -Wl,--gc-sections \
  -T"${B}/mps2_an385.ld" ./*.o -o umx_rtx5.elf
arm-none-eabi-size umx_rtx5.elf

rm -f run.log
timeout "${TIMEOUT_S}" qemu-system-arm -M mps2-an385 -cpu cortex-m3 -nographic -monitor none -no-reboot \
  -serial "file:run.log" -kernel umx_rtx5.elf </dev/null >/dev/null 2>&1 &
qpid=$!
for _ in $(seq 1 "${TIMEOUT_S}"); do
  grep -qE "${MARKER}|UMX_PAL_RTX5_FAILED|\[FAIL\]|HARDFAULT|RTX5_ERROR" run.log 2>/dev/null && break
  kill -0 "${qpid}" 2>/dev/null || break
  sleep 1
done
kill "${qpid}" 2>/dev/null || true
wait "${qpid}" 2>/dev/null || true
cat run.log
grep -q "${PAL_MARKER}" run.log
grep -q "${MARKER}" run.log
echo ">>> RTX5 CORTEX-M3 QEMU SUITE PASSED <<<"
