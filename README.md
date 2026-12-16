# UMX (µ Message eXchange)

![Tests](https://github.com/ShawnFeng0/umx/actions/workflows/tests.yml/badge.svg)

English | [中文](README_CN.md)

**UMX** is a self-contained, zero-codegen, zero-heap C11 core and C++17 zero-vtable messaging library for **Linux**, **macOS**, **Zephyr**, and **Apache NuttX**. It supports POD states, overwrite streams, lossless queues (with zero-subscriber boot retention), competing worker pools, non-trivial/move-only C++ objects, and variable-length zero-copy byte frames in **`2,681` core lines** and **`7,760–7,860 B` ARM Cortex-M3 Flash (`.text + .data`)**.

## Key Highlights

- **Self-Contained Zero-Heap C11 Core (`<= 3,000` LOC / `<= 25 KiB` Flash)**:
  - Zero external ring or platform libraries; standard POSIX primitives (`<pthread.h>`, `<time.h>`, `<unistd.h>`) live strictly in private `src/umx_os_posix.h`.
  - Pure C11 targets compile and run with **zero `libstdc++`/`libc++` dependencies** (`-std=c11 -Wall -Wextra -Wshadow -Werror`).
  - Zero heap allocations, zero core background threads, and no fixed limits on concurrent publishers, subscribers, or waiters.
- **Unified Macros & Type-Safe C++17 Handles (`-fno-exceptions -fno-rtti`)**:
  - Cross-language topic definitions in [`<umx/umx.h>`](include/umx/umx.h): `UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC(name, T, depth [, mode] [, UMX_INIT(...)])`, `UMX_DECLARE_BYTES` / `UMX_DEFINE_BYTES(name, bytes [, mode])`, and stack/struct-local `UMX_TOPIC_STORAGE` / `UMX_BYTES_STORAGE`.
  - Stack-friendly C++17 RAII wrappers in [`<umx/topic.hpp>`](include/umx/topic.hpp): `umx::Topic<T, Depth, Mode>`, `umx::BytesTopic<Cap, Mode>`, `Publisher`, `Subscriber`, `Loan`, `BytesLoan`, `View`, `BytesView`, `Advertise`, `Subscribe`, and `StateGet`.
- **Five Clear Execution Modes Across POD, Non-POD & Bytes**:
  - **`depth == 1` (`STATE_PP` / `STATE_OBJ`)**: Wait-free/optimistic reads (`umx_state_get` / `StateGet`); `STATE_PP` (`8 B` M3 metadata) returns `UMX_ERR_BUSY` only on multi-writer collision (readers never block writers) and supports compile-time `UMX_INIT(...)`; `STATE_OBJ` supports copyable C++ types in 3 static slots.
  - **`UMX_OVERWRITE` (`depth > 1` or `Bytes`)**: Slow readers never block writers; evictor advances lagging cursors cleanly without `pin` and reports exact `DroppedBytes()`.
  - **`UMX_LOSSLESS`**: Retains early messages when `0` subscribers exist (`g0`), rejects new writes with `UMX_ERR_FULL` without copying payload when full, advances `g0` on `1 -> 0` subscriber detach, and supports zero-copy `Loan(max)` with tail shrink (`Send(actual)`), `Cancel`, and `BytesView`.
  - **`UMX_COMPETING`**: Lock-free CAS consumption across multiple worker threads (supports move-only types such as `std::unique_ptr`) with single-waiter wakeup relay for thread pools.
- **Standalone Multi-Topic Waiting (`umx_poll`)**:
  - [`components/umx_poll/`](components/umx_poll/include/umx_poll/poll.h) implements reusable `umx_waitset_t` and `umx_wait_any` solely on UMX's four public waker hooks (`umx_attach_waker`, `umx_detach_waker`, `umx_rearm_waker`, `umx_sub_has_data`).

## Quick Start

### 1. C++17 State, Queue, Zero-Copy Bytes & Thread Pool ([`topic.hpp`](include/umx/topic.hpp))

```cpp
#include <umx/topic.hpp>

struct SensorCfg {
  uint32_t rate_hz;
  float    scale;
};

UMX_DEFINE_TOPIC(sensor_cfg, SensorCfg, 1, UMX_INIT({200u, 0.01f}));
UMX_DEFINE_TOPIC(imu_stream, uint32_t, 4, UMX_OVERWRITE);

int main() {
  SensorCfg cfg{};
  (void)umx::StateGet(UMX_ID(sensor_cfg), &cfg);  // 200 Hz from UMX_INIT

  auto pub = umx::Advertise(UMX_ID(imu_stream));
  auto sub = umx::Subscribe(UMX_ID(imu_stream), umx::Start::kOldest);

  for (uint32_t i = 1u; i <= 8u; ++i) {
    (void)pub.Publish(i);
  }

  uint32_t seq = 0u;
  while (sub.TryRecv(&seq) == umx::Err::kOk) {
    /* sub.DroppedBytes() tracks overwritten ring bytes */
  }
  return 0;
}
```

### 2. Pure C11 with Local Storage & `umx_wait_any` ([`umx.h`](include/umx/umx.h), [`poll.h`](components/umx_poll/include/umx_poll/poll.h))

```c
#include <umx/umx.h>
#include <umx_poll/poll.h>

typedef struct { uint32_t id; int32_t val; } c_sample_t;

int main(void) {
  UMX_TOPIC_STORAGE(c_sample_t, 1) st_storage;
  UMX_TOPIC_STORAGE(c_sample_t, 4) q_storage;
  const umx_topic_t *t_st = UMX_TOPIC_INIT(&st_storage, UMX_OVERWRITE);
  const umx_topic_t *t_q  = UMX_TOPIC_INIT(&q_storage, UMX_LOSSLESS);

  umx_pub_t pub = UMX_PUB_INIT;
  umx_sub_t sub = UMX_SUB_INIT;
  umx_waitset_t ws = UMX_WAITSET_INIT;

  umx_open_pub(t_q, &pub);
  umx_open_sub(t_q, UMX_START_OLDEST, &sub);
  umx_waitset_init(&ws);

  c_sample_t s = { 1u, 42 };
  umx_publish(&pub, &s, sizeof(s));

  umx_poll_item_t items[1] = { UMX_POLL_ITEM(&sub) };
  size_t ready = 0u;
  if (umx_wait_any(&ws, items, 1u, UMX_MS(50), &ready) == UMX_OK && items[0].ready) {
    (void)umx_try_recv(&sub, &s, sizeof(s), NULL);
  }

  (void)t_st;
  umx_waitset_destroy(&ws);
  umx_close_sub(&sub);
  umx_close_pub(&pub);
  return 0;
}
```

## End-to-End Examples

| # | Scenario | Source |
|---|---|---|
| 1 | POD `STATE_PP` + `UMX_INIT` & `UMX_OVERWRITE` `DroppedBytes` | [examples/01_sensor_overwrite.cc](examples/01_sensor_overwrite.cc) |
| 2 | `UMX_LOSSLESS` 0-subscriber boot retention & drop-new `kFull` | [examples/02_boot_log_storage.cc](examples/02_boot_log_storage.cc) |
| 3 | `UMX_LOSSLESS` ordered command delivery & `1 -> 0` `g0` handoff | [examples/03_lossless_command_queue.cc](examples/03_lossless_command_queue.cc) |
| 4 | Member-embedded `umx::Topic<Task, 32, umx::Mode::kCompeting>` thread pool | [examples/04_thread_pool.cc](examples/04_thread_pool.cc) |
| 5 | `BytesView` frame parser dispatching to downstream state + worker pool | [examples/05_parse_dispatch_pool.cc](examples/05_parse_dispatch_pool.cc) |
| 6 | External callback worker thread with `umx_attach_waker` + `umx_rearm_waker` | [examples/06_external_callback_thread.cc](examples/06_external_callback_thread.cc) |
| 7 | Zero-copy `BytesLoan` shrink-on-send, `Cancel`, and `BytesView` | [examples/07_zero_copy_bytes_stream.cc](examples/07_zero_copy_bytes_stream.cc) |
| 8 | Pure `-std=c11` local `UMX_TOPIC_STORAGE`, idempotent cleanup & `umx_wait_any` | [examples/08_pure_c11_and_wait_any.c](examples/08_pure_c11_and_wait_any.c) |
| 9 | Non-POD `STATE_OBJ` (`shared_ptr`), `UMX_LOSSLESS` (`string`), & `UMX_COMPETING` (`unique_ptr`) | [examples/09_nonpod_objects.cc](examples/09_nonpod_objects.cc) |
| 10 | Cross-TU C11 producer + C++17 consumer (`UMX_DECLARE_TOPIC` / `UMX_DECLARE_BYTES`) | [examples/10_cross_tu_c_cpp/](examples/10_cross_tu_c_cpp/shared_topics.h) |
| 11 | Multi-subscriber fanout (`Start::kOldest` vs `Start::kTail`) & fixed `Loan<T>` / `View<T>` | [examples/11_fanout_start_policy.cc](examples/11_fanout_start_policy.cc) |
| 12 | Pure `-std=c11` zero-copy `UMX_DEFINE_BYTES` / `UMX_BYTES_STORAGE` `Loan` / `View` | [examples/12_c11_zero_copy_bytes.c](examples/12_c11_zero_copy_bytes.c) |
| 13 | Cortex-M3 POSIX RTOS 8/8 smoke suite (Zephyr v3.7.0 + Apache NuttX) | [tests/rtos/umx_rtos_smoke.cc](tests/rtos/umx_rtos_smoke.cc) |

## Build, Test & Install

### Host Build, Tests & Core Gates (Linux / macOS)

```bash
# 1. Core LOC (<= 3,000), header hygiene & Cortex-M3 Flash/symbol gates
timeout 60 bash scripts/check_core_gates.sh

# 2. Build library, all 17 tests/examples, and benchmark
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON
cmake --build build --parallel
timeout 60 ctest --test-dir build --output-on-failure

# 3. Verify pure C11 linkage and run microbenchmark
! ldd build/umx_c_test | grep -Eq 'libstdc\+\+|libc\+\+'
timeout 30 ./build/umx_bench
```

### Compile-Time Configuration & CMake Options

All mutex stripe counts and poll storage sizes use safe platform defaults; override via `-D<VAR>=...` only when tuning dual-core 32-bit contention or large RTOS POSIX handles:

| Variable | Default | Scope / Notes |
|---|---|---|
| `UMX_WAIT_STRIPES` | `1` (32-bit) / `4` (64-bit) | Private wait-list PI mutex stripes (`1 + 1 = 2` total core mutexes by default on 32-bit MCUs) |
| `UMX_SUB_STRIPES` | `1` (32-bit) / `4` (64-bit) | Private subscriber-list / reclaim PI mutex stripes |
| `UMX_POLL_EVENT_STORAGE_BYTES` | `64` (32-bit) / `128` (64-bit) | **PUBLIC ABI** capacity inside `umx_waitset_t` (NuttX uses `52 B`) |
| `UMX_BUILD_POLL` | `ON` | Build `umx::umx_poll` (`OFF` builds core `umx::umx` only) |
| `UMX_INSTALL` | Top-level `ON` / subproject `OFF` | Install libraries, headers, CMake package, and `.pc` files |
| `UMX_WERROR` | Top-level `ON` / subproject `OFF` | Treat compiler warnings as errors |

### Downstream Integration (`add_subdirectory`, `find_package`, `pkg-config`)

- **CMake `add_subdirectory` (pure-C `LANGUAGES C` supported without a C++ compiler)**:
  ```cmake
  add_subdirectory(third_party/umx)
  target_link_libraries(my_app PRIVATE umx::umx umx::umx_poll)
  ```
- **Installed CMake package (`cmake --install build --prefix /opt/umx`)**:
  ```cmake
  find_package(umx CONFIG REQUIRED)
  target_link_libraries(my_app PRIVATE umx::umx umx::umx_poll)
  ```
- **Relocatable `pkg-config` (`umx.pc` / `umx_poll.pc`)**:
  ```bash
  PKG_CONFIG_PATH=/opt/umx/lib/pkgconfig \
    cc -std=c11 main.c $(PKG_CONFIG_PATH=/opt/umx/lib/pkgconfig pkg-config --cflags --libs --static umx_poll) -o my_app
  ```

### ARM Cortex-M3 RTOS QEMU Verification (Zephyr & Apache NuttX)

```bash
timeout 180 bash tests/rtos/run_rtos_qemu.sh
```

## Measured Performance & Cortex-M3 Footprints

| Metric | Measured Result | Environment |
|---|---:|---|
| Core source line count (`umx.h`, `topic.hpp`, `src/umx_*`) | **2,681 lines** (`<= 3,000`) | `scripts/check_core_gates.sh` |
| `STATE_PP` (`32 B` `Publish` / `StateGet`) | **29.2 ns / 9.2 ns per op** | Linux x86_64, GCC Release |
| `STATE_OBJ` (`Emplace` / `StateGet`) | **58.9 ns / 31.4 ns per op** | Linux x86_64, GCC Release |
| Queue roundtrip (`OVERWRITE` / `LOSSLESS` / `COMPETING`) | **175.2 / 156.7 / 149.7 ns/op** | Linux x86_64, GCC Release |
| Zero-copy `BytesLoan(64) -> Send(32) -> BytesView` roundtrip | **180.6 ns/op** | Linux x86_64, GCC Release |
| Armed `Recv` wakeup roundtrip (`1,000` msgs) | **3.63 µs/msg** | Linux x86_64, GCC Release |
| x86_64 `MinSizeRel` archive `.text` (`libumx.a` / `libumx_poll.a`) | **13,801 B / 1,945 B** | `size` |
| Cortex-M3 struct sizes (`topic/pp/obj/q/ovw/pub/sub`) | **32 / 8 / 20 / 24 / 28 / 4 / 24 B** | `arm-none-eabi-gcc -Os` |
| Zephyr v3.7.0 C11 core `.text + .data` (full ELF) | **7,760 B** (**34,488 B** Flash / **27,544 B** RAM) | QEMU `qemu_cortex_m3` |
| Apache NuttX C11 core `.text + .data` (full ELF) | **7,860 B** (**95,433 B** text / **812 B** data / **15,624 B** bss) | QEMU `lm3s6965evb` |

## Documentation

- User Guide, Mode Matrix & Pitfalls (CN): [docs/user_guide.md](docs/user_guide.md)
- Porting, Integration & Compile Options (CN): [docs/porting.md](docs/porting.md)
- Self-Contained Redesign Specification (CN): [docs/designs/self_contained_core_redesign.md](docs/designs/self_contained_core_redesign.md)
- Layered Architecture Overview: [ARCHITECTURE.md](ARCHITECTURE.md)
- Engineering Invariants & RTOS Verification Rules: [AGENT.md](AGENT.md)
- Requirements & Backlog (CN): [docs/requirements.md](docs/requirements.md)
- Design Evolution Notes (CN): [docs/umx_design.md](docs/umx_design.md)
- Changelog: [CHANGELOG.md](CHANGELOG.md)
