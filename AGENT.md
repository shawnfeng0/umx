# AGENT.md — Engineering Rules & Verification Workflows (v0.1.0)

Critical invariants, concurrency rules, and multi-platform verification workflows for UMX.

## 1. Hard Engineering Rules (Non-Negotiable)

1. **C++17 + Pure C11 ABI**: Core libraries compile with `-std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wshadow` with **zero warnings**. `<umx/umx_c.h>`, `<umx/types.h>`, `<umx/waker.h>`, and `<umx/waker_posix.h>` must compile cleanly under strict `-std=c11 -pedantic -Wall -Wextra -Werror`.
2. **Public Header Encapsulation**:
   - Core headers (`node.h`, `topic.h`, `topic_macros.h`, `waker.h`, `umx_c.h`) must compile with `-Iinclude` alone — NEVER leak `<zeroring/...>`, `<umx_pal/pal.h>`, POSIX OS headers, or internal `src/core/` headers (`channel_header.h`, `notify_ring.h`, `dispatcher.h`, `wake.h`).
   - Only `<umx/detail/object_ops.h>` belongs under `include/umx/detail/`.
   - Note `<umx/event_loop.h>` intentionally embeds `umx::pal::{Mutex,CondVar,WakeEvent,Thread}`.
3. **Zero STL Containers in Library Code**: Do NOT use `std::vector`, `std::string`, `std::map`, `std::function`, `<chrono>`, `<iostream>`, or `printf` inside `components/`, `include/`, or `src/`. Use fixed char buffers, intrusive lists, `uint64_t` monotonic nanoseconds, `umx::pal::New`/`Delete`, and `umx::detail::Callback`.
4. **32-Bit Atomics Only in Shared Ring & Notify State**: Cortex-M3 (`ARMv7-M`) has no lock-free 64-bit atomics. Never add `std::atomic<uint64_t>` in `include/` or `src/` (only 32-bit atomics). Verify with the `0 __atomic_*_8` cross-compile gate.
5. **RTOS Static Init Safety**: Do NOT introduce non-trivially-destructible function-local statics (`__cxa_guard_*`) or `__cxa_atexit` destructors in library TUs (`-fno-threadsafe-statics -fno-use-cxa-atexit`). Use `std::atomic<uint32_t> state` + aligned raw byte storage + placement `::new` (as in `DefaultNode()`).
6. **Zero Implicit Threads**: `umx_pal`, `WorkQueue`, `Node`, `EventLoop`, and `WakerRegistration` must NEVER spawn hidden threads unless callbacks/dispatching explicitly requires `NotifyHub::Dispatcher` (`DispatcherMode::kLazy` / `kExplicitOnly::StartDispatcher()`) or `AsyncDispatcher::Start()`.
7. **Always `ASSERT_*` and `timeout` in Tests**: In concurrency tests, NEVER use `EXPECT_*` — always fail fast with `ASSERT_*`. Always wrap test/example/QEMU commands in `timeout`.
8. **RTOS Stack Budget**: Zephyr `qemu_cortex_m3` runs with `CONFIG_MAIN_STACK_SIZE=4096` and small worker thread stacks (`1536–2048 B`). Keep stack allocations small (e.g., `WaitAny` stacks at most 16 inline items).

## 2. Concurrency & Memory-Ordering Invariants

- **NotifyHub Zero-UAF Unregister**: `UnregisterWatcher` issues a synchronous `kRemove` ACK through the control path when the dispatcher is running and checks `cur_iter_next_` to handle self-cancellation or sibling-cancellation inside callbacks without deadlock. `DirectSlot` drains inflight `kDirectActiveMask` refcounts before completing removal.
- **Lost-Wakeup Prevention**: Readers/waiters register on `NotifyHub` (`wake_on_add = true`) **before** evaluating channel predicates; dispatchers clear `kFlagDirty` **before** traversing callbacks so publishes during callback execution re-set `kFlagDirty` and re-queue.
- **ISR-Safe Publishing (`WakeEvent` + Bounded `MpmcRingCore`)**: `pal::WakeEvent::Signal()` uses lock-free coalesced `0->1` `exchange` + `sem_post` / `osSemaphoreRelease`; `MpmcRingCore` bounds `reclaim_serializer` wait to 64 steps; `MpscEventRing::TryPush` sets `rescan_all_` on full ring instead of blocking/spinning.
- **Dekker Barrier under Clang TSan**: Clang `-fsanitize=thread` warns on standalone `std::atomic_thread_fence`. Prefer `seq_cst` atomic RMWs (`notify_flags` / `WakeEvent::pending_`) where Dekker ordering is needed across notify paths.
- **EventLoop External `Remove()`**: Synchronously waits until `!entry->in_dispatch` and `wait_epoch_` exits before reclaiming `WatcherEntry`, ensuring `SubscriptionGuard` teardown is UAF-free.

## 3. Verification Matrix

- **Host Release (`build/`)**: `cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON`, zero warnings, `timeout 60 ctest --test-dir build --output-on-failure`, all examples + `umx_bench`, plus `cmake --install` `find_package(umx CONFIG REQUIRED)` consumer check.
- **Sanitizers (`/tmp/asan`, `/tmp/tsan`)**:
  - Clang ASan+UBSan (`detect_leaks=1`) `ctest`.
  - Clang TSan `ctest` + `--gtest_filter="*UnifiedTopic*:*Notify*:*HeaderHygiene*:*UmxWq*" --gtest_repeat=3` with 0 TSan warnings.
- **QEMU ARM Cortex-M3**:
  - `timeout 180 bash tests/rtos/run_rtos_qemu.sh` (Zephyr v3.7.0 + Apache NuttX + `0 __atomic_*_8`, `0 __cxa_guard_*`, `0` `.rodata` type-name leak gates).
  - `timeout 120 bash tests/rtos/run_rtx5_qemu.sh` (Keil RTX5 CMSIS-RTOS2 + real NVIC IRQ `WakeEvent` + UMX smoke + symbol gates).
  - Keep `~/rtos/nuttxspace` untouched (shared out-of-tree RTOS workspace).
