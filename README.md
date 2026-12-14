# UMX (µ Message eXchange)

![Tests](https://github.com/ShawnFeng0/umx/actions/workflows/tests.yml/badge.svg)

English | [中文](README_CN.md)

**UMX** is a lightweight, zero-codegen, lock-free messaging framework for **embedded RTOS** and **robotics** systems. Built on [`zeroring`](https://github.com/ShawnFeng0/zeroring), UMX unifies **typed POD & non-trivial C++ objects (`umx::Topic<T>`)**, **variable-length zero-copy blobs (`BytesTopic`)**, **ISR-safe coalescing notification (`WakeEvent` / `NotifyHub` / `Waker`)**, **pure C11 ABI (`<umx/umx_c.h>`)**, and **zero-heap shared work queues (`umx_wq`)** using **32-bit lock-free atomics only**.

> **v0.1.0** is a clean-slate in-process / RTOS release evolved from the ideas of [uORB](https://github.com/ShawnFeng0/uorb), keeping zero API compatibility with uORB. Multi-process SHM & `umx-cli` (archived at `archive/v0.2.1-shm`), `umx_link`, dynamic group watching, and aggregate STL reflection codecs are deferred to incremental v2 extensions after v0.1.0.

## Key Highlights

- **Zero code generation & cross-language macro contracts**:
  - Publish wire-safe C/C++ `struct`s directly (with compile-time GCC/Clang-normalized `TypeHash<T>()` and `UMX_ASSERT_WIRE_POD`) or non-trivial C++ objects (`std::shared_ptr`, `std::string`, move-only `std::unique_ptr`) through the **same** lock-free `Topic<T>` API.
  - Shared C11/C++17 contracts via `UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC(name, T, depth [, UMX_BACKPRESSURE|UMX_LOSSLESS] [, UMX_INIT(...)])` and `UMX_DEFINE_BYTES_TOPIC(name, bytes [, flags])`, with lazy per-`Node` `UMX_INIT(...)` and `umx::Get()` / `umx_topic_get()`.
- **Six split zero-boilerplate internal engines (dead-code stripped via `--gc-sections`)**:
  - `node.cc` dispatches strictly through compact `const umx_engine_ops_s*` vtables (`umx_engine_{snap_u32,snap_pod,snap_obj,slot_fixed,slot_bytes,mpmc_ring}_ops`) + lazy `g_notify_ops`: polling-only binaries omit unused engines, `NotifyHub`, `Wake`, `EventLoop`, and C ABI entirely.
  - `SnapU32` (`depth=1`, POD `<= 4 B`, single-instruction wait-free 32-bit atomic; **40 B** on Cortex-M3),
  - `SnapPod` (`depth=1`, multi-word POD, lock-free slot swapping),
  - `SnapObj` (`depth=1`, copyable non-trivial C++ objects with atomic refcounts),
  - `SlotFixed` & `SlotBytes` (`flags == 0`, fixed POD and zero-copy multi-slot variable-length broadcast rings via `zeroring::detail::SlotPubSubRingCore`),
  - `MpmcRing` (`UMX_BACKPRESSURE` / `UMX_LOSSLESS` POD & Bytes rings and queued/move-only C++ objects via `zeroring::detail::MpmcRingCore` + `ObjectTypeOps` with Scheme X embedded intrusive `GroupSlot` — zero per-channel reader pool).
- **ISR-safe notification, `Waker`, `WaitAny`, and zero-thread `EventLoop`**:
  - Zero-RMW publish fast path when no watchers are registered (`notify_flags == 0`).
  - `umx::pal::WakeEvent::Signal()` is lock-free and safe from threads, POSIX signals, and ARM Cortex-M NVIC ISRs.
  - `WakerRegistration` supports both vetted direct zero-thread adapters (`<umx/waker_posix.h>` Linux `eventfd` / POSIX `sem_t`; `<umx/waker_rtos.h>` Keil RTX5 / Zephyr) and `MakeCallbackWaker` dispatched via `NotifyHub` (`DispatcherMode::{kLazy, kExplicitOnly, kExternal}`), plus multi-channel `umx::WaitAny(items, ...)`.
  - Three-in-one zero-thread `EventLoop` (`OnData`, `OnDataWithDeadline`, phase-aligned `AddPeriodic`) and explicit `AsyncDispatcher`.
- **Clean public header boundary & embedded discipline**:
  - Core headers (`node.h`, `topic.h`, `topic_macros.h`, `waker.h`, `umx_c.h`) compile with `-Iinclude` alone — zero `<umx_pal/pal.h>`, zero `<zeroring/...>`, zero OS/POSIX header leakage.
  - `-fno-exceptions -fno-rtti`, zero STL containers in library code, `0 __atomic_*_8`, and `0 __cxa_guard_*` on ARM Cortex-M3.
- **Extensible serialization hook & companion RTOS work queue**:
  - Pluggable `umx::Codec<T>` hook (`PublishEncoded` / `TryRecvDecoded`) plus `RawSubscriber` / `ListTopics` / `Encoding` / `TopicInfo` metadata retained cleanly for zero-break v2 extensions.
  - `umx::wq::WorkQueue` (`components/umx_wq/`): zero-heap priority work queue with `TypedSubWorkItem` / `BytesSubWorkItem` (`auto_attach` via `WakerRegistration`).

## Quick Start

### 1. Unified Topic, `UMX_INIT`, `Get`, Zero-Copy `Loan()`, and `EventLoop` (C++17)

```cpp
#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic_macros.h>
#include <umx_pal/pal.h>

struct ImuSample {
  static constexpr uint32_t kSchemaVersion = 1u;
  uint32_t seq;
  float gyro[3];
};
UMX_ASSERT_WIRE_POD(ImuSample, 16);

UMX_DEFINE_TOPIC(imu_data, ImuSample, 8u);
UMX_DEFINE_TOPIC(sys_mode, uint32_t, 1u, UMX_INIT(100u));

int main() {
  uint32_t mode = 0u;
  (void)umx::Get(UMX_ID(sys_mode), &mode);  // 100u (lazy init per Node)

  auto pub = umx::Advertise(UMX_ID(imu_data));
  auto sub = umx::Subscribe(UMX_ID(imu_data));

  umx::EventLoop loop;
  loop.OnDataWithDeadline(
      sub, 100ULL * umx::pal::kNsPerMs,
      [](const ImuSample &s) { (void)s; /* handle data */ },
      []() { /* watchdog timeout */ });
  loop.AddPeriodic(10ULL * umx::pal::kNsPerMs, [&]() {
    if (auto loan = pub.Loan()) {
      loan->seq++;
      (void)loan.Send();
    }
  });
  (void)loop.RunOnce(200ULL * umx::pal::kNsPerMs);
  return 0;
}
```

### 2. Pure C11 ABI (`<umx/umx_c.h>`)

See [examples/c_api_demo.c](examples/c_api_demo.c), [examples/unified_topics_demo.cc](examples/unified_topics_demo.cc), [examples/zero_copy_bytes.cc](examples/zero_copy_bytes.cc), and [examples/multiplex_and_callbacks_demo.cc](examples/multiplex_and_callbacks_demo.cc).

## Build, Test & Install

### Host Build & Tests (Linux / macOS)

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON
cmake --build build -j
timeout 60 ctest --test-dir build --output-on-failure

# Run examples & latency benchmark
timeout 30 ./build/example_unified_topics_demo
timeout 30 ./build/example_multiplex_and_callbacks_demo
timeout 30 ./build/example_c_api_demo
timeout 30 ./build/umx_bench
```

### Downstream CMake Consumption (`find_package(umx)`)

```bash
cmake --install build --prefix /opt/umx
```

```cmake
find_package(umx CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE umx::umx)  # optionally umx::umx_wq
```

### ARM Cortex-M3 RTOS QEMU Verification (Zephyr, Apache NuttX, Keil RTX5)

```bash
timeout 180 bash tests/rtos/run_rtos_qemu.sh   # Zephyr v3.7.0 + Apache NuttX
timeout 120 bash tests/rtos/run_rtx5_qemu.sh   # Native Keil RTX5 PAL + NVIC ISR + UMX smoke
```

## Verified Performance & Cortex-M3 Footprints (v0.1.0)

| Metric | Measured Result | Environment |
|---|---:|---|
| `SlotRing` (`depth=16`, 32B `Publish + TryRecv`, P50 / P99) | **0.106 µs / 0.111 µs** | Linux x86_64, Release |
| `MpmcRing` (`UMX_BACKPRESSURE`, 32B `Publish + TryRecv`, P50 / P99) | **0.250 µs / 0.353 µs** | Linux x86_64, Release |
| Cortex-M3 handle & channel footprints | `meta=24B pub=8B sub=40B snap_u32=40B snap_pod=116B slot4=285B` | `arm-none-eabi-g++` |
| Zephyr v3.7.0 Cortex-M3 full 14/14 smoke ELF | **79,820 B (78.0 KiB) Flash / 38,936 B RAM** | QEMU `qemu_cortex_m3` |
| Apache NuttX Cortex-M3 full 14/14 smoke ELF | **137,953 B text / 27,736 B RAM** (`0 __atomic_*_8`, `0 __cxa_guard_*`) | QEMU `lm3s6965evb` |
| Apache NuttX Cortex-M3 minimal polling-only (`SnapU32` + `SlotFixed`, `--gc-sections`) | **81,173 B text / 16,260 B RAM** (`0 NotifyHub / Mpmc / EventLoop`) | `arm-none-eabi-ld` |
| Keil RTX5 Cortex-M3 PAL (6/6 incl. NVIC ISR) + UMX (14/14, `-Os`) | **82,920 B text / 104,384 B RAM** (`0 __atomic_*_8`, `0 __cxa_guard_*`) | QEMU `mps2-an385` |

## Documentation

- Requirements & Backlog (CN): [docs/requirements.md](docs/requirements.md)
- Architecture & Design Baseline (CN): [docs/umx_design.md](docs/umx_design.md)
- Component Architecture Overview: [ARCHITECTURE.md](ARCHITECTURE.md)
- Engineering Invariants & RTOS Rules: [AGENT.md](AGENT.md)
- Changelog: [CHANGELOG.md](CHANGELOG.md)
