#!/usr/bin/env bash
# Runs UMX RTOS POSIX smoke suites on QEMU ARM Cortex-M3 (64 KB SRAM)
# for both Zephyr OS and Apache NuttX inside the linux-dev VM.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UMX_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RTOS_ROOT="${RTOS_ROOT:-$HOME/rtos}"
BUILD_ROOT="${BUILD_ROOT:-$HOME/build}"

ZERORING_ROOT="${UMX_ZERORING_LOCAL_PATH:-${UMX_ROOT}/../zeroring}"
if [[ ! -f "${ZERORING_ROOT}/include/zeroring/zeroring.h" ]]; then
  echo "[FAIL] zeroring headers not found at ${ZERORING_ROOT}; set UMX_ZERORING_LOCAL_PATH"
  exit 1
fi

echo ">>> [1/2] Zephyr OS (qemu_cortex_m3, C++17 -fno-exceptions -fno-rtti) <<<"
(
  # shellcheck disable=SC1091
  source "${RTOS_ROOT}/zephyr-venv/bin/activate"
  export ZEPHYR_BASE="${RTOS_ROOT}/zephyrproject/zephyr"
  export ZEPHYR_TOOLCHAIN_VARIANT=gnuarmemb
  export GNUARMEMB_TOOLCHAIN_PATH=/usr

  EXTRA_ZEPHYR_CMAKE=()
  if [[ -d /usr/lib/picolibc/arm-none-eabi ]]; then
    EXTRA_ZEPHYR_CMAKE=(-DTOOLCHAIN_HAS_PICOLIBC=ON)
  fi

  west build -p auto -b qemu_cortex_m3 -d "${BUILD_ROOT}/umx_zephyr_m3" \
    "${UMX_ROOT}/tests/rtos/zephyr" -- \
    -DUMX_ZERORING_LOCAL_PATH="${ZERORING_ROOT}" "${EXTRA_ZEPHYR_CMAKE[@]}"

  rm -f "${BUILD_ROOT}/umx_zephyr_m3/qemu.out"
  timeout 15s qemu-system-arm -M lm3s6965evb -cpu cortex-m3 \
    -display none -no-reboot \
    -serial "file:${BUILD_ROOT}/umx_zephyr_m3/qemu.out" \
    -kernel "${BUILD_ROOT}/umx_zephyr_m3/zephyr/zephyr.elf" </dev/null || true
  cat "${BUILD_ROOT}/umx_zephyr_m3/qemu.out"
  grep -q "UMX_RTOS_ALL_PASS (Zephyr)" "${BUILD_ROOT}/umx_zephyr_m3/qemu.out"
)

echo ">>> [2/2] Apache NuttX (lm3s6965-ek Cortex-M3, zero-intrusion out-of-tree link) <<<"
(
  NUTTX="${RTOS_ROOT}/nuttxspace/nuttx"
  BDIR="${BUILD_ROOT}/umx_nuttx_m3"
  rm -rf "${BDIR}" && mkdir -p "${BDIR}"

  CXX_FLAGS=(
    -mcpu=cortex-m3 -mthumb -mabi=aapcs -Os -ffunction-sections -fdata-sections
    -std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit -Wall -Wextra -Wshadow
    -D__NuttX__ -DUMX_RTOS_NUTTX=1
    -isystem "${NUTTX}/include"
    -isystem "${ZERORING_ROOT}/include"
    -I"${UMX_ROOT}/include"
    -I"${UMX_ROOT}/src"
    -I"${UMX_ROOT}/components/umx_pal/include"
    -I"${UMX_ROOT}/components/umx_wq/include"
  )

  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/components/umx_pal/src/pal_posix.cc" -o "${BDIR}/pal_posix.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/components/umx_wq/src/work_queue.cc" -o "${BDIR}/umx_wq.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/types.cc" -o "${BDIR}/types.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/dispatcher.cc" -o "${BDIR}/dispatcher.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/wake.cc" -o "${BDIR}/wake.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/engine_snap_u32.cc" -o "${BDIR}/engine_snap_u32.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/engine_snap_pod.cc" -o "${BDIR}/engine_snap_pod.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/engine_snap_obj.cc" -o "${BDIR}/engine_snap_obj.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/engine_slot_fixed.cc" -o "${BDIR}/engine_slot_fixed.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/engine_slot_bytes.cc" -o "${BDIR}/engine_slot_bytes.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/engine_mpmc_ring.cc" -o "${BDIR}/engine_mpmc_ring.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/node.cc" -o "${BDIR}/node.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/core/event_loop.cc" -o "${BDIR}/event_loop.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/src/api/umx_c.cc" -o "${BDIR}/umx_c.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/tests/rtos/umx_rtos_smoke.cc" -o "${BDIR}/umx_rtos_smoke.o"

  # Hard gate: verify ZERO 64-bit atomic helpers & ZERO __cxa_guard statics on Cortex-M3!
  if arm-none-eabi-nm -u "${BDIR}"/*.o | grep -E '(__atomic_.*_8|__cxa_guard)'; then
    echo "[FAIL] Forbidden 64-bit atomic or __cxa_guard symbol detected in Cortex-M3 objects!"
    exit 1
  fi
  if arm-none-eabi-strings "${BDIR}/types.o" "${BDIR}/dispatcher.o" "${BDIR}/wake.o" \
      "${BDIR}/engine_snap_u32.o" "${BDIR}/engine_snap_pod.o" "${BDIR}/engine_snap_obj.o" \
      "${BDIR}/engine_slot_fixed.o" "${BDIR}/engine_slot_bytes.o" "${BDIR}/engine_mpmc_ring.o" \
      "${BDIR}/node.o" "${BDIR}/event_loop.o" "${BDIR}/umx_c.o" | \
      grep -E '(PRETTY_FUNCTION|TypeHash)'; then
    echo "[FAIL] Type-name .rodata leak detected in Cortex-M3 core objects!"
    exit 1
  fi
  echo "[PASS] ARM Cortex-M3 0 __atomic_*_8, 0 __cxa_guard_*, 0 .rodata leak gate passed!"
  arm-none-eabi-size "${BDIR}/pal_posix.o" "${BDIR}/types.o" \
    "${BDIR}/dispatcher.o" "${BDIR}/wake.o" \
    "${BDIR}/engine_snap_u32.o" "${BDIR}/engine_snap_pod.o" "${BDIR}/engine_snap_obj.o" \
    "${BDIR}/engine_slot_fixed.o" "${BDIR}/engine_slot_bytes.o" "${BDIR}/engine_mpmc_ring.o" \
    "${BDIR}/node.o" "${BDIR}/event_loop.o"

  BOARD_LIB="$(find "${NUTTX}" -name "libboard.a" | head -n 1)"
  HEAD_OBJ="$(find "${NUTTX}/arch/arm/src" -maxdepth 1 -name "*vector*.o" | head -n 1)"
  LIBGCC="$(arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -print-libgcc-file-name)"
  LIBSTDCXX="$(arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -print-file-name=libstdc++.a)"
  LIBSUPCXX="$(arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -print-file-name=libsupc++.a)"

  arm-none-eabi-ld --entry=__start -nostdlib --gc-sections \
    -T"${NUTTX}/boards/arm/tiva/lm3s6965-ek/scripts/ld.script" \
    --defsym=zeroring_test_main=umx_smoke_main \
    "${HEAD_OBJ}" \
    "${BDIR}/pal_posix.o" \
    "${BDIR}/umx_wq.o" \
    "${BDIR}/types.o" "${BDIR}/dispatcher.o" "${BDIR}/wake.o" \
    "${BDIR}/engine_snap_u32.o" "${BDIR}/engine_snap_pod.o" "${BDIR}/engine_snap_obj.o" \
    "${BDIR}/engine_slot_fixed.o" "${BDIR}/engine_slot_bytes.o" "${BDIR}/engine_mpmc_ring.o" \
    "${BDIR}/node.o" "${BDIR}/event_loop.o" "${BDIR}/umx_c.o" \
    "${BDIR}/umx_rtos_smoke.o" \
    --start-group \
    "${BOARD_LIB}" \
    "${NUTTX}/staging/libsched.a" \
    "${NUTTX}/staging/libdrivers.a" \
    "${NUTTX}/staging/libboards.a" \
    "${NUTTX}/staging/libc.a" \
    "${NUTTX}/staging/libmm.a" \
    "${NUTTX}/staging/libarch.a" \
    "${NUTTX}/staging/libxx.a" \
    "${NUTTX}/staging/libfs.a" \
    "${NUTTX}/staging/libbinfmt.a" \
    "${NUTTX}/staging/libnet.a" \
    "${LIBSTDCXX}" "${LIBSUPCXX}" "${LIBGCC}" \
    --end-group \
    -o "${BDIR}/umx_nuttx.elf"

  arm-none-eabi-size "${BDIR}/umx_nuttx.elf"
  timeout 15s qemu-system-arm -M lm3s6965evb -cpu cortex-m3 \
    -display none -no-reboot \
    -serial "file:${BDIR}/qemu.out" \
    -kernel "${BDIR}/umx_nuttx.elf" </dev/null || true
  cat "${BDIR}/qemu.out"
  grep -q "UMX_RTOS_ALL_PASS (Apache NuttX)" "${BDIR}/qemu.out"
)

echo ">>> BOTH ZEPHYR & NUTTX CORTEX-M3 QEMU SUITES PASSED <<<"
