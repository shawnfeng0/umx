# AGENT.md — Engineering Rules & Verification Workflows

Critical invariants, concurrency rules, and multi-platform verification workflows for UMX.

## 1. Hard Engineering Rules (Non-Negotiable)

1. **Pure C11 Core + C++17 Zero-Vtable Wrapper**:
   - The core library (`src/umx_*.c`) compiles as pure `-std=c11 -Wall -Wextra -Wshadow -Werror` with **zero C++ runtime dependencies** (`libstdc++` / `libc++`).
   - `<umx/umx.h>` and `<umx_poll/poll.h>` must compile cleanly under strict C11 and C++17 (`-fno-exceptions -fno-rtti -Wall -Wextra -Wshadow -Werror`); `<umx/topic.hpp>` compiles under `-std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wshadow -Werror`.
2. **Core Size & Flash Gates**:
   - Physical line count across `include/umx/{umx.h,topic.hpp}` and `src/umx_*.{h,c}` must remain `<= 3,000` (target `~2,500`; verified by `scripts/check_core_gates.sh`).
   - ARM Cortex-M3 (`arm-none-eabi-gcc -Os -std=c11`) C11 core object `.text + .data` total (`umx_stripes.o + umx_state.o + umx_queue.o + umx_api.o`) must remain `<= 25 KiB (25,600 B)`.
3. **Public Header Isolation**:
   - Public headers (`include/umx/umx.h`, `include/umx/topic.hpp`, `components/umx_poll/include/umx_poll/poll.h`) must NEVER `#include <pthread.h>`, `<time.h>`, `<unistd.h>`, or `zeroring`.
   - Standard POSIX threading/timing (`<pthread.h>`, `<time.h>`, `<unistd.h>`) is strictly isolated inside private `src/umx_os_posix.h` and `components/umx_poll/src/poll.c`.
4. **Zero Heap Allocation & Zero Implicit Threads**:
   - Core (`src/umx_*.c`) and `components/umx_poll` perform **zero dynamic heap allocations** (`malloc`/`calloc`/`realloc`/`free` / `new`), verified on Linux via `-Wl,--wrap=*` (`umx_zero_heap_test`).
   - Neither core nor `umx_poll` spawns background threads; no hardcoded caps exist on concurrent publishers, subscribers, or waiters.
5. **32-Bit Atomics & Embedded Section Cleanliness**:
   - On 32-bit targets (`ARMv7-M`), all core atomics operate on 32-bit `uint32_t` / `uintptr_t` (`umx_pos_t`) words.
   - Verify on Cortex-M3 (`-fno-threadsafe-statics -fno-use-cxa-atexit`): `0 __atomic_*_8`, `0 __cxa_guard_*`, `0 *atexit`, `0 .init_array`, and `0` `.rodata*` `PRETTY_FUNCTION`/type-name string leaks.
   - On Linux/macOS targets where `sizeof(umx_state_pp_ram_t)` etc. grow only via `uintptr_t`, POSIX-side atomic state still stays single-word lock-free.
6. **Thread-Context Boundary**:
   - UMX APIs execute in thread context only (no ISR spinlocks or interrupt-disable critical sections).
7. **Always `ASSERT_*` and `timeout` in Tests**:
   - In GoogleTest files (`tests/*.cc`, `components/umx_poll/tests/*.cc`), NEVER use `EXPECT_*` — always use `ASSERT_*` to fail fast on concurrency or memory-ordering faults.
   - Always run test, example, and QEMU binaries under `timeout`.
8. **RTOS Stack Budget**:
   - Zephyr `qemu_cortex_m3` tests run with `CONFIG_MAIN_STACK_SIZE=4096` and `CONFIG_DYNAMIC_THREAD_STACK_SIZE=1536`. Keep stack allocations small in core, `umx_poll`, and RTOS tests.

## 2. Concurrency & Memory-Ordering Invariants

- **Global Striped PI Mutexes (No Lock Nesting)**:
  - `src/umx_stripes.c` maintains fixed arrays of `PTHREAD_PRIO_INHERIT` (when supported) mutexes indexed by topic pointer hash (`UMX_WAIT_STRIPES` and `UMX_SUB_STRIPES`: default `1` each on 32-bit, `4` each on 64-bit; overridable at compile time).
  - Lock acquisition is strictly per-topic-stripe and never nested; all unlock paths leave wait/sub lists consistent.
- **Zero-UAF Edge Wakeup & Dekker Ordering (`src/umx_stripes.c`)**:
  - Publish checks the low `UMX_WAIT_ARMED_BIT` (`0x1`) on `waiters_head` with `seq_cst` semantics (`atomic_load_explicit(..., seq_cst)` fast path). When clear or zero, publish does no mutex lock and no RMW.
  - Waiters attach under the topic stripe lock setting `ARMED`, issue a `seq_cst` fence/RMW via `umx_sub_has_data()` recheck (Dekker ordering), and sleep on caller-stack `umx_wait_event_t`.
  - Under `UMX_COMPETING`, queue wakes relay to one waiter at a time; consumers finishing consumption without draining empty relay wake the next waiting consumer so no wakeup is lost.
  - Detach synchronizes on the stripe mutex and clears/waits before returning from stack scope, guaranteeing zero Use-After-Free (`0 UAF`) on stack waiter nodes.
- **`State` Dual Engines (`depth == 1`, `src/umx_state.c`)**:
  - `STATE_PP` (POD): 2x Ping-Pong buffers (`8 B` metadata on Cortex-M3). Writers race only against other writers (returning `UMX_ERR_BUSY` on concurrent write collision); readers never block writers and copy optimistically using 4-byte atomic words (`umx_seqlock_copy`) validated by generation before/after.
  - `STATE_OBJ` (copyable non-POD): 3-slot non-blocking protocol (`20 B` metadata including `slot_refs[3]`). Writers claim an unreferenced inactive slot (`BUSY` only if multi-writer collision or all alternate slots held by active readers), construct/move under placement, and publish atomically.
- **Unified Ring Queue Engine (`depth > 1` or `Bytes`, `src/umx_queue.c`)**:
  - Single 4-byte header per frame supporting non-power-of-two aligned byte capacities and BipBuffer-style tail `SKIP` frames (contiguous payload pointers without wraparound split).
  - `UMX_OVERWRITE` (POD and `Bytes` only): writers advance slow lagging reader cursors (`cons_pos`) and record exact lost ring bytes (`dropped_bytes`) **before** publishing `evict_pos`; readers read optimistically without `pin` (`Loan` and `View` forbidden).
  - `UMX_LOSSLESS` (POD, copyable non-POD, `Bytes`): topic floor `g0` retains boot-time messages with 0 active subscribers; full queue rejects new writes with `UMX_ERR_FULL` without copying payload; `1 -> 0` active subscriber exit advances `g0` so historical data is not replayed. Supports `Loan(max)` + tail shrink (`Send(actual)`) / `Cancel` (`SKIP`), and up to 1 pinned `BytesView` per subscriber (`pin | 1`).
  - `UMX_COMPETING` (POD, move-only non-POD, `Bytes`): subscribers compete via CAS on shared cursor `g0`, ensuring exactly-once delivery across pool workers and immediate slot reclamation/destruction.
  - Single-phase space reclamation runs under the topic stripe lock on demand / half-ring advance without hazard-pointer background GC threads.
- **External Multiplexing (`components/umx_poll`)**:
  - `umx_waitset_*` and `umx_wait_any` sit strictly above `<umx/umx.h>` using `umx_attach_waker`, `umx_detach_waker`, `umx_rearm_waker`, and `umx_sub_has_data`, with cursor rotation and fast non-blocking `timeout_ms == 0` path.

## 3. Verification Matrix

- **Gate 1 — Core Size, Header Isolation & Cortex-M3 Static Gates**:
  - `timeout 60 bash scripts/check_core_gates.sh`
  - `UMX_GATE_FORCE_STUB=1 timeout 60 bash scripts/check_core_gates.sh`
- **Gate 2 — Multi-Compiler Host Release / Debug + Pure C11 Check + Benchmark**:
  - Configure & run `ctest --output-on-failure` (`13/13` targets: `umx_test`, `umx_c_test`, `umx_wraparound_test`, `umx_zero_heap_test`, `umx_poll_test`, `example_01..08`) for `gcc/g++` and `clang/clang++` in both `Release` and `Debug`.
  - Verify zero C++ standard library linkage on `umx_c_test` and `example_08_pure_c11_and_wait_any` (`! ldd ... | grep -Eq 'libstdc\+\+|libc\+\+'` on Linux; `otool -L` on macOS).
  - `timeout 30 ./build/umx_bench`
- **Gate 3 — Clang ASan + UBSan**:
  - `ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 UBSAN_OPTIONS=halt_on_error=1 timeout 120 ctest --test-dir build-asan --output-on-failure`
- **Gate 4 — Clang TSan & Repeat Stress**:
  - `TSAN_OPTIONS=halt_on_error=1 timeout 120 ctest --test-dir build-tsan --output-on-failure`
  - `TSAN_OPTIONS=halt_on_error=1 timeout 120 ./build-tsan/umx_wraparound_test --gtest_repeat=3`
  - `TSAN_OPTIONS=halt_on_error=1 timeout 120 ./build-tsan/umx_test --gtest_filter="*State*:*Churn*:*Object*:*Backpressure*" --gtest_repeat=3`
- **Gate 5 — MinSizeRel Install & Downstream `find_package(umx CONFIG REQUIRED)` Consumer**:
  - Verify installed headers contain only `umx/umx.h`, `umx/topic.hpp`, `umx_poll/poll.h`; compile & run pure C11 and `-fno-exceptions -fno-rtti` C++17 consumer executables against `umx::umx` and `umx::umx_poll`.
- **Gate 6 — ARM Cortex-M3 POSIX RTOS QEMU (Zephyr v3.7.0 + Apache NuttX)**:
  - `timeout 180 bash tests/rtos/run_rtos_qemu.sh` (verifies `<= 25,600 B` Cortex-M3 `.text + .data`, symbol/.rodata gates, and prints `UMX_RTOS_ALL_PASS (Zephyr)` + `UMX_RTOS_ALL_PASS (Apache NuttX)`).
  - Keep `~/rtos/nuttxspace` untouched (shared out-of-tree RTOS workspace).
