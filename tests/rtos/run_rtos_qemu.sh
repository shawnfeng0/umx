#!/usr/bin/env bash
# Runs UMX RTOS POSIX smoke suites on QEMU ARM Cortex-M3 (64 KB SRAM)
# for both Zephyr OS and Apache NuttX inside the linux-dev VM.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UMX_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RTOS_ROOT="${RTOS_ROOT:-$HOME/rtos}"
BUILD_ROOT="${BUILD_ROOT:-$HOME/build}"

check_m3_gates() {
  local label="$1"
  shift
  local core_objs=()
  while [[ $# -gt 0 && "$1" != "--" ]]; do
    core_objs+=("$1")
    shift
  done
  shift # skip --
  local all_objs=("$@")

  echo "=== [${label}] Cortex-M3 Core Flash & Symbol Gates ==="
  arm-none-eabi-size "${core_objs[@]}"
  local total_bytes
  total_bytes="$(arm-none-eabi-size "${core_objs[@]}" | awk 'NR>1 {sum += $1 + $2} END {print sum+0}')"
  if [[ "${total_bytes}" -gt 25600 ]]; then
    echo "[FAIL] ${label} Cortex-M3 core .text + .data = ${total_bytes} B > 25,600 B!"
    exit 1
  fi
  echo "[PASS] ${label} core .text + .data = ${total_bytes} B <= 25,600 B."

  if arm-none-eabi-nm -u "${all_objs[@]}" | grep -E '(__atomic_.*_8|__cxa_guard|\b(__aeabi_atexit|__cxa_atexit|atexit)\b)'; then
    echo "[FAIL] ${label}: Forbidden 64-bit atomic, __cxa_guard, or *atexit symbol!"
    exit 1
  fi

  local obj
  for obj in "${all_objs[@]}"; do
    if arm-none-eabi-readelf -S "${obj}" | grep -q '\.init_array'; then
      echo "[FAIL] ${label}: Forbidden .init_array section found in ${obj}!"
      exit 1
    fi
  done

  for obj in "${core_objs[@]}"; do
    local sec
    while read -r sec; do
      [[ -z "${sec}" ]] && continue
      if arm-none-eabi-readelf -p "${sec}" "${obj}" 2>/dev/null | grep -E '(PRETTY_FUNCTION|TypeHash)'; then
        echo "[FAIL] ${label}: Type-name leak in ${sec} of ${obj}!"
        exit 1
      fi
    done < <(arm-none-eabi-readelf -S "${obj}" | awk '/\.rodata/{print $2}')
  done
  echo "[PASS] ${label}: 0 __atomic_*_8, 0 __cxa_guard_*, 0 *atexit, 0 .init_array, 0 .rodata* leak!"
}

echo ">>> [1/2] Zephyr OS (qemu_cortex_m3, C11 core + umx_poll + C++17 smoke) <<<"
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
    "${UMX_ROOT}/tests/rtos/zephyr" -- "${EXTRA_ZEPHYR_CMAKE[@]}"

  ZDIR="${BUILD_ROOT}/umx_zephyr_m3"
  Z_STRIPES="$(find "${ZDIR}" -name "umx_stripes.c.obj" | head -n 1)"
  Z_STATE="$(find "${ZDIR}" -name "umx_state.c.obj" | head -n 1)"
  Z_QUEUE="$(find "${ZDIR}" -name "umx_queue.c.obj" | head -n 1)"
  Z_API="$(find "${ZDIR}" -name "umx_api.c.obj" | head -n 1)"
  Z_POLL="$(find "${ZDIR}" -name "poll.c.obj" | head -n 1)"
  Z_SMOKE="$(find "${ZDIR}" -name "umx_rtos_smoke.cc.obj" | head -n 1)"
  check_m3_gates "Zephyr" \
    "${Z_STRIPES}" "${Z_STATE}" "${Z_QUEUE}" "${Z_API}" -- \
    "${Z_STRIPES}" "${Z_STATE}" "${Z_QUEUE}" "${Z_API}" "${Z_POLL}" "${Z_SMOKE}"

  rm -f "${ZDIR}/qemu.out"
  timeout 15s qemu-system-arm -M lm3s6965evb -cpu cortex-m3 \
    -display none -no-reboot \
    -serial "file:${ZDIR}/qemu.out" \
    -kernel "${ZDIR}/zephyr/zephyr.elf" </dev/null || true
  cat "${ZDIR}/qemu.out"
  grep -q "UMX_RTOS_ALL_PASS (Zephyr)" "${ZDIR}/qemu.out"
)

echo ">>> [2/2] Apache NuttX (lm3s6965-ek Cortex-M3, C11 core + umx_poll + C++17 smoke) <<<"
(
  NUTTX="${RTOS_ROOT}/nuttxspace/nuttx"
  BDIR="${BUILD_ROOT}/umx_nuttx_m3"
  rm -rf "${BDIR}" && mkdir -p "${BDIR}"

  COMMON_FLAGS=(
    -mcpu=cortex-m3 -mthumb -mabi=aapcs -Os -ffunction-sections -fdata-sections
    -Wall -Wextra -Wshadow -Werror -D__NuttX__
    -isystem "${NUTTX}/include"
    -I"${UMX_ROOT}/include"
    -I"${UMX_ROOT}/src"
    -I"${UMX_ROOT}/components/umx_poll/include"
  )
  C_FLAGS=(-std=c11 "${COMMON_FLAGS[@]}")
  CXX_FLAGS=(-std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit -DUMX_RTOS_NUTTX=1 "${COMMON_FLAGS[@]}")

  arm-none-eabi-gcc "${C_FLAGS[@]}" -c "${UMX_ROOT}/src/umx_stripes.c" -o "${BDIR}/umx_stripes.o"
  arm-none-eabi-gcc "${C_FLAGS[@]}" -c "${UMX_ROOT}/src/umx_state.c" -o "${BDIR}/umx_state.o"
  arm-none-eabi-gcc "${C_FLAGS[@]}" -c "${UMX_ROOT}/src/umx_queue.c" -o "${BDIR}/umx_queue.o"
  arm-none-eabi-gcc "${C_FLAGS[@]}" -c "${UMX_ROOT}/src/umx_api.c" -o "${BDIR}/umx_api.o"
  arm-none-eabi-gcc "${C_FLAGS[@]}" -c "${UMX_ROOT}/components/umx_poll/src/poll.c" -o "${BDIR}/poll.o"
  arm-none-eabi-g++ "${CXX_FLAGS[@]}" -c "${UMX_ROOT}/tests/rtos/umx_rtos_smoke.cc" -o "${BDIR}/umx_rtos_smoke.o"

  check_m3_gates "Apache NuttX" \
    "${BDIR}/umx_stripes.o" "${BDIR}/umx_state.o" "${BDIR}/umx_queue.o" "${BDIR}/umx_api.o" -- \
    "${BDIR}/umx_stripes.o" "${BDIR}/umx_state.o" "${BDIR}/umx_queue.o" "${BDIR}/umx_api.o" "${BDIR}/poll.o" "${BDIR}/umx_rtos_smoke.o"

  BOARD_LIB="$(find "${NUTTX}" -name "libboard.a" | head -n 1)"
  HEAD_OBJ="$(find "${NUTTX}/arch/arm/src" -maxdepth 1 -name "*vector*.o" | head -n 1)"
  LIBGCC="$(arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -print-libgcc-file-name)"
  LIBSTDCXX="$(arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -print-file-name=libstdc++.a)"
  LIBSUPCXX="$(arm-none-eabi-g++ -mcpu=cortex-m3 -mthumb -print-file-name=libsupc++.a)"

  arm-none-eabi-ld --entry=__start -nostdlib --gc-sections \
    -T"${NUTTX}/boards/arm/tiva/lm3s6965-ek/scripts/ld.script" \
    --defsym=zeroring_test_main=umx_smoke_main \
    "${HEAD_OBJ}" \
    "${BDIR}/umx_stripes.o" "${BDIR}/umx_state.o" "${BDIR}/umx_queue.o" "${BDIR}/umx_api.o" \
    "${BDIR}/poll.o" "${BDIR}/umx_rtos_smoke.o" \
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
