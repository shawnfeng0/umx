# UMX Architecture

This document describes the self-contained C11/C++17 architecture of **UMX (µ Message eXchange)**. For full concurrency protocols, state diagrams, memory layouts, and redesign rationale, see [docs/designs/self_contained_core_redesign.md](docs/designs/self_contained_core_redesign.md).

## Four-Layer Architecture

```text
+----------------------------------------------------------------------+
| L3   Applications & End-to-End Examples                              |
|      - examples/01..07 (C++17), examples/08_pure_c11_and_wait_any.c |
|      - tests/rtos/umx_rtos_smoke.cc (Zephyr & Apache NuttX Cortex-M3)|
+----------------------------------------------------------------------+
| L2   C++17 Zero-Vtable Wrapper & External WaitAny Plugin             |
|      - include/umx/topic.hpp          (Topic, BytesTopic, Publisher, |
|                                        Subscriber, Loan, View)       |
|      - components/umx_poll/           (umx::umx_poll: umx_waitset_t, |
|                                        umx_wait_any over 4 C hooks)  |
+----------------------------------------------------------------------+
| L1   Self-Contained Pure C11 Core                                    |
|      - include/umx/umx.h              (19 public C11 APIs, 7 errors, |
|                                        C11/C++17 contract macros)    |
|      - src/umx_internal.h             (private layout & invariants)  |
|      - src/umx_api.c                  (param checks & C++ bridge ops)|
|      - src/umx_state.c                (depth==1 STATE_PP & STATE_OBJ)|
|      - src/umx_queue.c                (depth>1 / Bytes ring engine)  |
|      - src/umx_stripes.c              (striped PI mutexes & wakers)  |
+----------------------------------------------------------------------+
| L0   Private Standard POSIX OS Glue (Never Exposed in Public Headers)|
|      - src/umx_os_posix.h             (<pthread.h>, <time.h>,        |
|                                        <unistd.h>, monotonic condvar,|
|                                        Linux/macOS/Zephyr/NuttX)     |
+----------------------------------------------------------------------+
```

## Public Header Isolation & CMake Targets

- **Pure Public Surface**: `<umx/umx.h>`, `<umx/topic.hpp>`, and `<umx_poll/poll.h>` never `#include <pthread.h>`, `<time.h>`, `<unistd.h>`, or external ring headers.
- **No Hidden Runtime Dependencies**: Core C11 translation units (`src/umx_*.c`) build with `-std=c11 -Wall -Wextra -Wshadow -Werror`, allocate **zero heap memory**, spawn **zero background threads**, and execute pure C11 applications without linking `libstdc++` or `libc++`.
- **CMake Targets & Packaging**:
  - `umx` (alias `umx::umx`): Pure C11 static core (`src/umx_{stripes,state,queue,api}.c`) exposing `include/` and linking `Threads::Threads`.
  - `umx_poll` (alias `umx::umx_poll`): External multi-topic `WaitAny` static library (`components/umx_poll/src/poll.c`) built purely over `umx`'s public waker hooks.
  - Exported package installs strictly `include/umx/umx.h`, `include/umx/topic.hpp`, and `include/umx_poll/poll.h` via `find_package(umx CONFIG REQUIRED)`.

## Storage Engines & Cortex-M3 Footprints

All channels share a read-only `umx_topic_t` descriptor (`32 B` on Cortex-M3) paired with compact mutable RAM control blocks and static payload buffers (total core C11 `.text + .data` = `7,760 B` on Zephyr / `7,860 B` on Apache NuttX):

| Mode / Depth | Internal Engine (`src/`) | Cortex-M3 Control RAM | Supported Types & Operations |
|---|---|---:|---|
| `depth == 1`, POD | `STATE_PP` (`umx_state.c`) | `8 B` + `2x` slots | `UMX_INIT`, non-blocking `Publish` (`BUSY` on write-write collision only), 4 B atomic optimistic copy read / `StateGet` |
| `depth == 1`, non-POD | `STATE_OBJ` (`umx_state.c`) | `20 B` + `3x` slots | Copyable C++ objects (`slot_refs[3]`), non-blocking `Emplace` / `Publish` / `StateGet`, zero heap |
| `depth > 1` or `Bytes`, `UMX_OVERWRITE` | `Queue` (`umx_queue.c`) | `28 B` + non-Po2 ring | POD & `Bytes`; writers evict old frames without `pin`, advancing slow readers & tracking `dropped_bytes`; `Loan`/`View` disabled |
| `depth > 1` or `Bytes`, `UMX_LOSSLESS` | `Queue` (`umx_queue.c`) | `24 B` + non-Po2 ring | POD, copyable non-POD, `Bytes`; `g0` retains boot messages at 0 subs; full rejects new (`UMX_ERR_FULL`); `1->0` advances `g0`; `Loan` shrink/cancel & `View` (`pin \| 1`) |
| `depth > 1` or `Bytes`, `UMX_COMPETING` | `Queue` (`umx_queue.c`) | `24 B` + non-Po2 ring | POD, move-only non-POD (`std::unique_ptr`), `Bytes`; CAS on shared `g0` distributes each frame to 1 worker; competing waiter wakeup relay |

On Cortex-M3: `umx_topic_t = 32 B`, `umx_pub_t = 4 B`, `umx_sub_t = 24 B`.

## Module Responsibilities & Synchronization Design

- **`src/umx_os_posix.h`**: Encapsulates feature macros (`_POSIX_C_SOURCE`), `pthread_once` lazy init, `PTHREAD_PRIO_INHERIT` attributes (Linux when enabled), monotonic `condattr` / `pthread_cond_timedwait_relative_np` (macOS), `EINTR` handling, and `umx_wait_event_t`.
- **`src/umx_stripes.c`**: Global bucket of striped PI mutexes keyed by topic address (single-stripe lock order prevents deadlocks). Manages intrusive subscriber list (`subs_head`) and caller-stack waiter list (`waiters_head`) with `UMX_WAITERS_ARMED_BIT` (`0x1`) `seq_cst` edge detection, zero-RMW fast publish path when unarmed, zero-UAF synchronous stack waiter detach, and competing relay wakeups.
- **`src/umx_state.c`**: Lock-free read/write paths for `depth == 1` topics using `umx_seqlock_copy()` word-atomic payload loops under `STATE_PP` (eliminating TSan tore-read false positives) and atomic refcounted slot acquisition under `STATE_OBJ`.
- **`src/umx_queue.c`**: Unified 4-byte-header non-power-of-two ring buffer using BipBuffer-style tail `SKIP` frames for contiguous loans/views. Single-phase reclaim on `write_pos`/`release_pos` advances `g0` and `evict_pos` deterministically without per-thread hazard tables.
- **`src/umx_api.c`**: Validates inputs (`NULL` checks, `elem_size` bounds, `Loan`/`View` restrictions, idempotent `UMX_*_INIT` cleanup), implements the 19 public C11 functions, and exposes placement-ctor/copy/dtor internal bridges for `<umx/topic.hpp>`.
- **`components/umx_poll/`**: Implements `umx_waitset_t` and `umx_wait_any` entirely on top of `umx_attach_waker`, `umx_detach_waker`, `umx_rearm_waker`, and `umx_sub_has_data`, checking readiness before sleep, rotating cursors across ready channels, and avoiding waits on `timeout_ms == 0`.

## Migration Summary from Baseline `57913d3`

To shrink core complexity (`8,328` UMX + `7,009` `zeroring` lines -> `2,644` self-contained LOC) and reduce Cortex-M3 Flash (`39,623 B` -> `7,760–7,860 B`):
- Removed external `zeroring` dependency and split vtable engines.
- Removed `components/umx_pal`, `components/umx_loop`, `components/umx_wq`, `NotifyHub` background dispatcher thread, global `ProcessRegistry`, and Keil RTX5 support in favor of direct POSIX isolation (`src/umx_os_posix.h`) covering Linux, macOS, Zephyr, and Apache NuttX.
- Unified C11 declarations into `<umx/umx.h>` and C++17 RAII handles into `<umx/topic.hpp>`, replacing the legacy `include/umx/*` and `src/api/umx_c.cc` layers.
