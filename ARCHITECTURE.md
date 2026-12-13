# UMX Architecture (v0.1.0)

This document summarizes the layered architecture of **UMX (µ Message eXchange) v0.1.0**. For full design history, v1 unified API rationale, and future dual-backend SHM constraints, see [docs/umx_design.md](docs/umx_design.md).

## Four-Layer Architecture

```text
+----------------------------------------------------------------------+
| L3+  Companion Modules (opt-in)                                      |
|      - components/umx_wq/    (zero-heap priority WorkQueue +         |
|                               SubWorkItem with WakerRegistration)    |
+----------------------------------------------------------------------+
| L3   Unified Topic API & Pure C11 ABI                                |
|      - include/umx/{types,type_traits,topic,topic_macros,waker,      |
|                     waker_posix,waker_rtos,node,event_loop,          |
|                     umx_c}.h                                         |
|      - src/core/{types,node,event_loop}.cc                           |
|      - src/api/umx_c.cc                                              |
|      Node · DefaultNode · Topic<T> / TopicGroup<T> · BytesTopic      |
|      Publisher/Subscriber/Loan · Get · WaitItem/WaitAny · EventLoop  |
+----------------------------------------------------------------------+
| L2   Five Split Channel Engines & Notification Hub (internal src/core|
|      - src/core/{channel_header,notify_ring,dispatcher,wake}.h/.cc   |
|      - Powered by zeroring (SlotPubSubRingCore, MpmcRingCore)        |
|        1. SnapU32   (depth=1, POD <= 4B, single atomic word)         |
|        2. SnapPod   (depth=1, multi-word POD slot swap)              |
|        3. SnapObj   (depth=1, copyable non-trivial atomic ref slots) |
|        4. SlotRing  (broadcast POD fixed & multi-slot var frames)    |
|        5. MpmcRing  (UMX_BACKPRESSURE / UMX_LOSSLESS POD, Bytes &    |
|                      queued/move-only C++ objects via ObjectTypeOps) |
|      - NotifyHub: DirectSlot (lock-free refcounted vetted adapters) + |
|        MpscEventRing + CtrlRing ACK + Worker Dispatcher              |
+----------------------------------------------------------------------+
| L1   Platform Abstraction Layer (umx_pal)                            |
|      - components/umx_pal/include/umx_pal/{pal,pal_types_*}.h        |
|      - components/umx_pal/src/{pal_posix,pal_rtx5}.cc                |
|      Mutex · CondVar · Thread · Clock Hook · Allocator Hook ·        |
|      WakeEvent (thread / POSIX signal / NVIC ISR coalescing wake)    |
+----------------------------------------------------------------------+
```

## Public Header Encapsulation Boundary

- **Pure core headers (`-Iinclude` only)**: `types.h`, `type_traits.h`, `topic.h`, `topic_macros.h`, `waker.h`, `node.h`, and `umx_c.h` do not expose `<umx_pal/pal.h>`, `<zeroring/...>`, POSIX headers, or internal `src/core/` headers (`channel_header.h`, `notify_ring.h`, `dispatcher.h`, `wake.h`).
- **Opaque storage isolation**:
  - `umx::WakerRegistration` (`include/umx/node.h`) embeds opaque byte storage `storage_` sized to `WatcherNode` and verified via `static_assert` in `src/core/node.cc`.
  - `umx_waker_t` (`include/umx/waker.h`) keeps internal dispatch fields private (`priv_*`).
- **CMake link isolation**: `umx` links `PUBLIC umx_pal` and `PRIVATE $<BUILD_INTERFACE:zeroring::zeroring>`, and installs exported targets under namespace `umx::` (`find_package(umx CONFIG REQUIRED)`).

## Module Breakdown

- **`umx_pal`**: Zero-virtual-function abstraction providing `Mutex`, `CondVar`, `Thread`, `MonotonicTimeNs` (`SetClockHook`), `AllocAligned` (`SetAllocator`), `ThreadYield` / `SpinBackoffStep`, and ISR/signal-safe coalescing `WakeEvent`. Ships both `pal_posix.cc` (Linux / macOS / Zephyr / NuttX) and native Keil RTX5 `pal_rtx5.cc` (`-DUMX_PAL_RTX5=1`).
- **`NotifyHub` & `Waker`**: Per-domain hub encoded into `ChannelHotHeader::notify_topic_id` (`12-bit hub_id | 20-bit topic_id`). Zero-RMW publish fast path when `kFlagHasWatchers == 0`. `DirectSlot` allows a vetted adapter (`WakeEvent`, `eventfd`, `sem_t`, RTX5 `osSemaphoreId_t`/`osEventFlagsId_t`, Zephyr `k_sem`/`k_poll_signal`) to signal directly in publisher/ISR context with zero dispatcher thread; overflow and generic `MakeCallbackWaker` route through bounded lock-free `MpscEventRing` + edge-triggered `NotifyHub` dispatch (`DispatcherMode::{kLazy, kExplicitOnly, kExternal}`).
- **Data Plane Engines (`node.cc` + `zeroring`)**: Single contiguous backing allocation (`ChannelBacking` base = 36 B on Cortex-M3 / 48 B on 64-bit) selected by `(payload_kind, depth, flags, IsWireSafePod<T>)`. Strict 32-bit lock-free atomics across hot paths.
- **`EventLoop` & `AsyncDispatcher`**: Zero-thread scheduler uniting `OnData`, `OnDataWithDeadline`, and phase-aligned `AddPeriodic` over `WaitAnyChannel` + direct `WakeEvent`. Synchronous `Remove()` waits for active callbacks and waits before releasing watcher memory.
- **`umx_wq`**: Priority-tiered zero-heap `WorkQueue` whose `TypedSubWorkItem` / `BytesSubWorkItem` can auto-attach `WakerRegistration` (`auto_attach = true`).
