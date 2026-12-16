# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Self-contained C11/C++17 core redesign starting from commit `57913d3` ([design specification](docs/designs/self_contained_core_redesign.md)).

### Breaking Changes & Removals

- Removed `zeroring` dependency (`cmake/zeroring.cmake`) and legacy split engines in `src/core/`.
- Removed `components/umx_pal`, `components/umx_loop`, `components/umx_wq`, `NotifyHub` background dispatcher thread, and Keil RTX5 (`tests/rtos/rtx5/`, `tests/rtos/run_rtx5_qemu.sh`) in favor of direct thread-context POSIX isolation inside private `src/umx_os_posix.h`.
- Replaced fragmented legacy C/C++ headers (`node.h`, `topic.h`, `topic_macros.h`, `types.h`, `type_traits.h`, `umx_c.h`, `waker*.h`) and `src/api/umx_c.cc` with `<umx/umx.h>` and `<umx/topic.hpp>`.

### Added & Changed

- **Self-Contained Pure C11 Core (`2,644` core physical lines)**:
  - Implemented `src/umx_{internal.h,os_posix.h,stripes.c,state.c,queue.c,api.c}` and `<umx/umx.h>` (19 C11 functions, 7 error codes, C11/C++17 contract macros `UMX_DEFINE_TOPIC` / `UMX_DEFINE_BYTES`, `UMX_TOPIC_STORAGE` / `UMX_BYTES_STORAGE`).
  - Zero heap allocation (`umx_zero_heap_test` with `-Wl,--wrap=*`), zero core background threads, pure C11 consumers free of `libstdc++` / `libc++`.
  - Unified non-power-of-two 4-byte-header ring (`UMX_OVERWRITE`, `UMX_LOSSLESS` with `g0` boot retention & `1 -> 0` handoff, `UMX_COMPETING` thread-pool CAS, BipBuffer tail `SKIP` + `Loan` shrink/cancel + `BytesView`), paired with non-blocking `depth == 1` `STATE_PP` and 3-slot `STATE_OBJ`.
  - Global striped PI mutexes + `seq_cst` `ARMED` edge wakeup + synchronous zero-UAF stack waiter detach.
- **C++17 Zero-Vtable Wrapper & Standalone `umx_poll`**:
  - Added `<umx/topic.hpp>` (`umx::Topic`, `umx::BytesTopic`, `Publisher`, `Subscriber`, `Loan`, `BytesLoan`, `View`, `BytesView`, `Advertise`, `Subscribe`, `StateGet`) compiling under `-fno-exceptions -fno-rtti -Wall -Wextra -Wshadow -Werror`.
  - Added standalone C11 plugin `components/umx_poll/` (`<umx_poll/poll.h>`, `umx::umx_poll`) implementing `umx_waitset_t` and `umx_wait_any` purely over the four public waker hooks.
- **Examples, Tests & CI Gates**:
  - Replaced legacy examples/tests with 9 end-to-end scenarios (`examples/01..08`, `tests/rtos/umx_rtos_smoke.cc`), `tests/wraparound_test.cc`, `tests/zero_heap_test.cc`, and `scripts/check_core_gates.sh`.
  - Verified Cortex-M3 `-Os` core `.text + .data` = `7,760 B` (Zephyr v3.7.0) / `7,860 B` (Apache NuttX) / `7,798 B` (stub), `0 __atomic_*_8`, `0 __cxa_guard_*`, `0 *atexit`, `0 .init_array`, `0 .rodata*` leaks; Zephyr & NuttX QEMU 8/8 PASS; host GCC+Clang Release/Debug, ASan+UBSan, TSan repeat stress, and MinSizeRel consumer install PASS.

## [v0.1.0] - 2026-12-13

First clean-slate **UMX (µ Message eXchange) v0.1.0** release for **in-process C++/C11** and **embedded RTOS**, evolved conceptually from [uORB](https://github.com/ShawnFeng0/uorb) with zero uORB API compatibility. Multi-process SHM & `umx-cli` were archived at tag `archive/v0.2.1-shm` and deferred to a separate dual-backend phase.

### Highlights

- **Unified `Topic<T>` / `BytesTopic` & Cross-Language Macros (`<umx/topic_macros.h>`)**:
  - Identical lock-free `Advertise` / `Subscribe` / `Get` / `Publish` / `Loan` / `TryRecv` / `TryRecvLatest` / `Recv` API across wire-safe POD structs (`UMX_ASSERT_WIRE_POD`, normalized `TypeHash<T>()`) and non-trivial C++ objects (`std::shared_ptr`, `std::string`, `std::vector`, move-only `std::unique_ptr`).
  - Minimal orthogonal configs `TopicConfig{depth, flags}` and `BytesTopicConfig{arena_bytes, flags, align}` supporting `UMX_BACKPRESSURE` and `UMX_LOSSLESS`.
  - Shared C11 / C++17 `UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC` / `UMX_DEFINE_BYTES_TOPIC` / `UMX_ID` / lazy per-`Node` `UMX_INIT(...)` (including C++17 initializer lambdas).
- **Five Split Channel Engines Powered by `zeroring`**:
  - Non-virtual compact `ChannelBacking` (36 B on Cortex-M3, 48 B on 64-bit) routing each topic to `SnapU32Channel` (40 B total on M3), `SnapPodChannel`, `SnapObjChannel`, `SlotRingChannel` (`zeroring::detail::SlotPubSubRingCore`), or `MpmcRingChannel` (`zeroring::detail::MpmcRingCore`, unified for POD, `Bytes`, and queued/move-only C++ objects via `ObjectTypeOps`).
  - Zero-copy `BytesLoan` + Shrink-on-Commit + `BytesView`, strict 32-bit lock-free atomics throughout, and `0 __cxa_guard_*` / `0 __atomic_*_8` on Cortex-M3.
- **ISR-Safe Coalescing `WakeEvent`, `NotifyHub`, `Waker`, `WaitAny`, and `EventLoop`**:
  - `umx::pal::WakeEvent::Signal()` safe from threads, POSIX signal handlers, and ARM Cortex-M NVIC ISRs.
  - Per-domain `NotifyHub` with lock-free single-slot `DirectSlot` (vetted `eventfd`, POSIX `sem_t`, Keil RTX5 semaphore/event-flags, Zephyr semaphore/poll-signal) + bounded `MpscEventRing` overflow into `DispatcherMode::{kLazy, kExplicitOnly, kExternal}` + synchronous UAF-free `WakerRegistration` and `umx::WaitAny(WaitItem)`.
  - Zero-thread 3-in-1 `EventLoop` (`OnData`, `OnDataWithDeadline`, phase-aligned `AddPeriodic`) and explicit `AsyncDispatcher`.
- **Platform Layer (`umx_pal`) & Companion Work Queue (`umx_wq`)**:
  - `pal_posix.cc` (Linux / macOS / Zephyr / Apache NuttX) and native Keil RTX5 `pal_rtx5.cc` (`-DUMX_PAL_RTX5=1`), pluggable clock/allocator hooks.
  - Zero-heap priority `umx::wq::WorkQueue` with `TypedSubWorkItem` / `BytesSubWorkItem` (`auto_attach` via `WakerRegistration`).
  - Retained pluggable `Codec<T>` (`PublishEncoded` / `TryRecvDecoded`), `RawSubscriber`, `ListTopics`, `Encoding`, and `TopicInfo` metadata hooks for zero-break v2 extensions (`codec_stl`, `codec_flatbuffers`, `umx_link`, `SpscByteRing`, and `OnGroupData` deferred past v0.1.0).
- **Header Encapsulation, C11 ABI & CMake Packaging**:
  - Public `<umx/...>` headers completely free of `zeroring` and `umx_pal` leaks (save `EventLoop` PAL member wrapper); strict `-std=c11 -pedantic -Wall -Wextra -Werror` C11 ABI (`<umx/umx_c.h>`).
  - Exported `umxConfig.cmake` / `umxTargets.cmake` (`find_package(umx CONFIG REQUIRED)` -> `umx::umx`, `umx::umx_wq`, `umx::umx_pal`; legacy `umx_ev`, `region`, `easy`, `umx_link`, and SHM/CLI deferred to incremental v2 or archived in git history).
- **Cross-Platform Verification**:
  - Host Release + CTest + examples (`examples/multiplex_and_callbacks_demo.cc`, `unified_topics_demo.cc`, `zero_copy_bytes.cc`, `c_api_demo.c`, etc.) + benchmark, ASan+UBSan, TSan stress loops, and ARM Cortex-M3 QEMU smoke suites (14/14 across Zephyr v3.7.0, Apache NuttX, and Keil RTX5 with real NVIC IRQ tests).
