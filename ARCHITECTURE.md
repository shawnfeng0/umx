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
| L2   Six Split Channel Engines & Lazy NotifyHub (internal src/core/)   |
|      - src/core/{channel_backing,channel_header,notify_ring,           |
|                  dispatcher,wake,engine_slot_common}.h               |
|      - Six independent EngineOps TUs (`umx_engine_*_ops` in `g_engines`):|
|        1. SnapU32   (src/core/engine_snap_u32.cc, 40B M3 total)      |
|        2. SnapPod   (src/core/engine_snap_pod.cc, lock-free slot swap)|
|        3. SnapObj   (src/core/engine_snap_obj.cc, atomic ref slots)  |
|        4. SlotFixed (src/core/engine_slot_fixed.cc, fixed POD ring)  |
|        5. SlotBytes (src/core/engine_slot_bytes.cc, var-len Bytes)   |
|        6. MpmcRing  (src/core/engine_mpmc_ring.cc, POD/Bytes/Object   |
|                      + Scheme X embedded intrusive `GroupSlot`)      |
|      - Lazy `g_notify_ops` + `NotifyHub`: DirectSlot +               |
|        `MpscEventRing` (`UMX_NOTIFY_EVENT_RING_CAP`) +               |
|        intrusive `pending_add_` / stack `RemoveCmd` + Worker Dispatcher|
+----------------------------------------------------------------------+
| L1   Platform Abstraction Layer (umx_pal)                            |
|      - components/umx_pal/include/umx_pal/{pal,pal_types_*}.h        |
|      - components/umx_pal/src/{pal_posix,pal_rtx5}.cc                |
|      - Mutex · CondVar · Thread · Clock Hook · Allocator Hook ·        |
|        WakeEvent (thread / POSIX signal / NVIC ISR coalescing wake)  |
+----------------------------------------------------------------------+
```

## Public Header Encapsulation Boundary

- **Pure core headers (`-Iinclude` only)**: `types.h`, `type_traits.h`, `topic.h`, `topic_macros.h`, `waker.h`, `node.h`, and `umx_c.h` do not expose `<umx_pal/pal.h>`, `<zeroring/...>`, POSIX headers, or internal `src/core/` headers (`channel_backing.h`, `channel_header.h`, `notify_ring.h`, `dispatcher.h`, `wake.h`). `types.h` forward-declares `umx_engine_*_ops` so C11/C++17 macros reference only exact needed engine vtables cleanly.
- **Opaque storage isolation**:
  - `umx::WakerRegistration` (`include/umx/node.h`) embeds opaque byte storage `storage_` sized to `WatcherNode` and verified via `static_assert` in `src/core/dispatcher.cc`.
  - `umx::detail::SubscriberBase` (`include/umx/node.h`) overlays `SlotPubSubSubscriberCore` with Scheme X `GroupSlot` (`kMpmcGroupSlotBytes` verified via `static_assert` in `src/core/engine_mpmc_ring.cc`) inside an opaque union (`sizeof(Subscriber) == 40 B` on Cortex-M3 / `64 B` on 64-bit).
  - `umx_waker_t` (`include/umx/waker.h`) keeps internal dispatch fields private (`priv_*`).
- **CMake link isolation**: `umx` links `PUBLIC umx_pal` and `PRIVATE $<BUILD_INTERFACE:zeroring::zeroring>`, and installs exported targets under namespace `umx::` (`find_package(umx CONFIG REQUIRED)`). Polling-only targets linking against `libumx.a` with `--gc-sections` strip unused `EngineOps` TUs, `NotifyHub`, `g_default_hub`, `WaitChannelBell`, `EventLoop`, and C ABI helpers.

## Module Breakdown

- **`umx_pal`**: Zero-virtual-function abstraction providing `Mutex`, `CondVar`, `Thread`, `MonotonicTimeNs` (`SetClockHook`), `AllocAligned` (`SetAllocator`), `ThreadYield` / `SpinBackoffStep`, and ISR/signal-safe coalescing `WakeEvent`. Ships both `pal_posix.cc` (Linux / macOS / Zephyr / NuttX) and native Keil RTX5 `pal_rtx5.cc` (`-DUMX_PAL_RTX5=1`).
- **`NotifyHub` & Lazy `g_notify_ops`**: `node.cc` never includes `dispatcher.h`/`wake.h`; registering `Waker` or entering wait lazily installs `g_notify_ops`. `NotifyHub` uses configurable B1 parameters (`UMX_NOTIFY_INLINE_SLOTS = 4` MCU / `16` desktop, safe at `0`; `UMX_NOTIFY_EVENT_RING_CAP = 16` MCU / `256` desktop), packed `TopicNotifySlot` (`28 B` M3 / `40 B` x64), intrusive `pending_add_` / stack `RemoveCmd` control queues (eliminating `CtrlRing`), A2 singleton `"default"` hub `ResetForReuse()` guarded against desktop `atexit` ordering, `DirectSlot` zero-thread ISR forwarding, and ownership-split `WatcherNode` flags (`owner_flags`/`ctrl_flags`/`disp_flags`).
- **Data Plane Engines (`src/core/engine_*.cc` + `zeroring`)**: Single contiguous backing allocation (`ChannelBacking` base = 36 B on Cortex-M3 / 48 B on 64-bit) routed via `g_engines[6]` without pulling `<zeroring/...>` into `node.cc`. Scheme X embeds MPMC `GroupSlot` inside `SubscriberBase` (moved via `MpmcRingCore::relocate_subscriber`), shrinking `inline_groups` to `[1]` (`g0` only) and removing static/dynamic `GroupSlot` pool limits (static MPMC retains `HazardPinTable::kInlinePinSlots = 4` concurrent pin cap).
- **`EventLoop` & `AsyncDispatcher`**: Zero-thread scheduler uniting `OnData`, `OnDataWithDeadline`, and phase-aligned `AddPeriodic` over `WaitAnyChannel` + direct `WakeEvent`. Synchronous `Remove()` waits for active callbacks and waits before releasing watcher memory.
- **`umx_wq`**: Priority-tiered zero-heap `WorkQueue` whose `TypedSubWorkItem` / `BytesSubWorkItem` can auto-attach `WakerRegistration` (`auto_attach = true`).
