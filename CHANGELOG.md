# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [umx-v0.1.0] - 2026-12-01

Clean-slate **UMX (µ Message eXchange) v0.1.0** release, an independent project evolved from the ideas of [uORB](https://github.com/ShawnFeng0/uorb) (no API compatibility is kept).

### Added

- **L0/L1 Portable Base (`umx_pal`, `umx_ev`)**: Zero-virtual-function POSIX PAL (`Mutex`, `CondVar`, `Thread`, `CurrentThreadId`, `MonotonicTimeNs` + `SetClockHook`, `SetAllocator`, `CpuRelax`) supporting Linux, macOS, Zephyr (`CONFIG_POSIX_API`), and Apache NuttX; migrated `umx_ev` onto `umx_pal`.
- **L1 Unified `MemoryRegion`**: `StaticRegion` (zero-heap MCU), `HeapRegion`, and daemonless POSIX `ShmRegion` (`flock` liveness & crash takeover, `posix_fallocate` / `F_PREALLOCATE` anti-`SIGBUS`, `UMX_DOMAIN` / `UMX_SHM_DIR` isolation, `ResolveDomainDir` / `OpenExisting`).
- **L2 Lock-Free `InlineRing`**: 32-bit-atomic SeqLock ring with 32B `SampleHeader`, 128B hot-header isolation, zero-copy `InlineLoan`, `OverwriteOldest` / `RejectNew`, `TransientLocal` / `Volatile`, deterministic `ESRCH` `writer_pid` `SIGKILL` recovery, and `epoch` reconnect.
- **L2 Zero-Hole `ZeroCopyRing`**: Contiguous circular `ByteArena` with adaptive-granule single 32-bit packed CAS, **Shrink-on-Send** tail reclamation, 1-writer N-reader `SampleView` leases, zero-trust SHM bounds checks, and `HeldTable` `SIGKILL` reclamation.
- **L1/L2 `ChannelWake`**: Vyukov `Eventcount` zero-RMW notify fast path, Linux `futex` + Linux 5.16+ native `SYS_futex_waitv`, macOS `os_sync_wait_on_address`, RTOS zero-heap striped `Mutex`/`CondVar`, and `EINTR` -> `UMX_ERR_CANCELED`.
- **L3 Communication API & Pure C11 ABI**: Compile-time normalized `TypeHash<T>()`, `Topic<T>`, `TopicGroup<T>`, `BytesTopic`, `Codec<T>`, `Node`, `Publisher<T>` / `Subscriber<T>` / `Loan<T>`, `BytesPublisher` (with zero-extra-copy `PublishEncoded<T>`) / `BytesSubscriber` / `BytesView`, type-erased `RawPublisher` / `RawSubscriber`, `RegisterStaticInline` / `RegisterStaticZeroCopy`, deadlock-free `ListTopics`, and pure C11 ABI (`<umx/umx_c.h>`).
- **L3 Event Scheduling & L3+ Facade**: Zero-thread three-in-one `EventLoop` (`OnData`, `OnDataWithDeadline`, phase-aligned `AddPeriodic`), explicit single-thread `AsyncDispatcher`, and dead-strippable lazy one-line `<umx/easy.h>` (`umx::Publish`, `umx::Read`, `umx::WaitRead`, `umx::Subscribe` returning RAII `SubscriptionGuard`).
- **Verification & Benchmarks**: 106 GTest unit/integration tests (ASan/LSan + TSan), strict `-std=c11 -Wall -Wextra -Werror` C11 ABI test (`umx_c_test`), automated ARM Cortex-M3 (64 KB SRAM) QEMU smoke suites for Zephyr v3.7.0 and Apache NuttX (11/11), C++14/C11 examples, and Release latency micro-benchmark (`benchmarks/umx_bench.cc`).
