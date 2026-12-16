# UMX（µ Message eXchange）

![Tests](https://github.com/ShawnFeng0/umx/actions/workflows/tests.yml/badge.svg)

[English](README.md) | 中文

**UMX** 是自包含、零代码生成、零堆分配的纯 C11 内核与 C++17 零虚表封装通信库，覆盖 **Linux**、**macOS**、**Zephyr** 与 **Apache NuttX** 四大平台。以仅 **`2,681` 行核心代码**与 **`7,760–7,860 B` ARM Cortex-M3 Flash（`.text + .data`）** 统一支撑 POD 状态、覆盖流、无损队列（含 0 订阅者开机保留）、竞争消费线程池、非平凡 / 仅移动 C++ 对象以及变长零拷贝字节帧。

## 核心特性

- **自包含零堆 C11 内核（`<= 3,000` 行 / `<= 25 KiB` Flash）**：
  - 无任何第三方环形队列或外部抽象层依赖；标准 POSIX 原语（`<pthread.h>`、`<time.h>`、`<unistd.h>`）严格隔离于私有 [src/umx_os_posix.h](src/umx_os_posix.h)。
  - 纯 C11 目标可直接链接运行，**零 `libstdc++`/`libc++` 依赖**（`-std=c11 -Wall -Wextra -Wshadow -Werror`）。
  - 核心与 `umx_poll` 全程零堆分配、零核心后台线程，且不对并发发布者、订阅者或等待者数量设硬上限。
- **跨语言契约宏与强类型 C++17 RAII 句柄（`-fno-exceptions -fno-rtti`）**：
  - [`<umx/umx.h>`](include/umx/umx.h) 提供 C11 / C++17 共用契约宏：`UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC(name, T, depth [, mode] [, UMX_INIT(...)])`、`UMX_DECLARE_BYTES` / `UMX_DEFINE_BYTES(name, bytes [, mode])`，以及栈 / 结构体成员存储宏 `UMX_TOPIC_STORAGE` / `UMX_BYTES_STORAGE`。
  - [`<umx/topic.hpp>`](include/umx/topic.hpp) 提供零虚表 RAII 句柄：`umx::Topic<T, Depth, Mode>`、`umx::BytesTopic<Cap, Mode>`、`Publisher`、`Subscriber`、`Loan`、`BytesLoan`、`View`、`BytesView`、`Advertise`、`Subscribe` 与 `StateGet`。
- **正交存储语义（覆盖、无损保留与竞争消费）**：
  - **`depth == 1`（`STATE_PP` / `STATE_OBJ`）**：读路径不阻塞写者（`umx_state_get` / `StateGet`）；POD `STATE_PP`（Cortex-M3 元数据 `8 B`）仅在多写并发碰撞返回 `UMX_ERR_BUSY` 且支持 `UMX_INIT(...)` 初值；非 POD `STATE_OBJ` 采用 3 槽无阻塞协议。
  - **`UMX_OVERWRITE`（`depth > 1` 或 `Bytes`）**：慢读者不置 `pin` 不阻塞写者；写者驱逐旧帧前先推进滞后游标并累计 `DroppedBytes()`。
  - **`UMX_LOSSLESS`**：0 订阅者阶段由底标 `g0` 保留开机消息；队满返回 `UMX_ERR_FULL` 并跳过拷贝；最后一个订阅者退出（`1 -> 0`）推送 `g0` 避免重复回放；支持零拷贝 `Loan(max)` 尾部收缩（`Send(actual)`）、`Cancel` 与 `BytesView`。
  - **`UMX_COMPETING`**：多 worker 通过原子 CAS 竞争 `g0` 消费（支持 `std::unique_ptr` 等仅移动类型），配合竞争唤醒接力驱动线程池。
- **独立多路等待插件（`umx_poll`）**：
  - [`components/umx_poll/`](components/umx_poll/include/umx_poll/poll.h) 仅依赖核心 4 个唤醒钩子（`umx_attach_waker`、`umx_detach_waker`、`umx_rearm_waker`、`umx_sub_has_data`）在外层实现可复用 `umx_waitset_t` 与 `umx_wait_any`。

## 快速开始

### 1. C++17 状态广播与覆盖数据流（[`topic.hpp`](include/umx/topic.hpp)）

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
  (void)umx::StateGet(UMX_ID(sensor_cfg), &cfg);  // 源自 UMX_INIT 的 200 Hz

  auto pub = umx::Advertise(UMX_ID(imu_stream));
  auto sub = umx::Subscribe(UMX_ID(imu_stream), umx::Start::kOldest);

  for (uint32_t i = 1u; i <= 8u; ++i) {
    (void)pub.Publish(i);
  }

  uint32_t seq = 0u;
  while (sub.TryRecv(&seq) == umx::Err::kOk) {
    /* sub.DroppedBytes() 精确统计被覆盖丢弃的环字节数 */
  }
  return 0;
}
```

### 2. 纯 C11 局部存储与 `umx_wait_any` 多路等待（[`umx.h`](include/umx/umx.h)、[`poll.h`](components/umx_poll/include/umx_poll/poll.h)）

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

## 端到端示例矩阵

| # | 场景说明 | 源码路径 |
|---|---|---|
| 1 | POD `STATE_PP` + `UMX_INIT` 与 `UMX_OVERWRITE` `DroppedBytes` | [examples/01_sensor_overwrite.cc](examples/01_sensor_overwrite.cc) |
| 2 | `UMX_LOSSLESS` 0 订阅开机保留与满队丢新 `kFull` | [examples/02_boot_log_storage.cc](examples/02_boot_log_storage.cc) |
| 3 | `UMX_LOSSLESS` 有序命令投递与 `1 -> 0` `g0` 推进 | [examples/03_lossless_command_queue.cc](examples/03_lossless_command_queue.cc) |
| 4 | 类成员内置 `umx::Topic<Task, 32, umx::Mode::kCompeting>` 线程池 | [examples/04_thread_pool.cc](examples/04_thread_pool.cc) |
| 5 | `BytesView` 解包并分发至下游状态与工作线程池 | [examples/05_parse_dispatch_pool.cc](examples/05_parse_dispatch_pool.cc) |
| 6 | 外部回调线程使用 `umx_attach_waker` + `umx_rearm_waker` | [examples/06_external_callback_thread.cc](examples/06_external_callback_thread.cc) |
| 7 | 零拷贝 `BytesLoan` 尾部收缩 / `Cancel` 与 `BytesView` | [examples/07_zero_copy_bytes_stream.cc](examples/07_zero_copy_bytes_stream.cc) |
| 8 | 纯 `-std=c11` 局部 `UMX_TOPIC_STORAGE`、幂等清理与 `umx_wait_any` | [examples/08_pure_c11_and_wait_any.c](examples/08_pure_c11_and_wait_any.c) |
| 9 | 非 POD 对象（`STATE_OBJ` `shared_ptr`、`LOSSLESS` `string`、`COMPETING` `unique_ptr`） | [examples/09_nonpod_objects.cc](examples/09_nonpod_objects.cc) |
| 10 | 跨编译单元 C11 生产 + C++17 消费（`UMX_DECLARE_TOPIC` / `UMX_DECLARE_BYTES`） | [examples/10_cross_tu_c_cpp/](examples/10_cross_tu_c_cpp/shared_topics.h) |
| 11 | 1 写多读扇出（`Start::kOldest` vs `Start::kTail`）与定长 `Loan<T>` / `View<T>` | [examples/11_fanout_start_policy.cc](examples/11_fanout_start_policy.cc) |
| 12 | 纯 `-std=c11` 变长零拷贝（`UMX_DEFINE_BYTES` / `UMX_BYTES_STORAGE`、`Loan` / `View`） | [examples/12_c11_zero_copy_bytes.c](examples/12_c11_zero_copy_bytes.c) |
| 13 | Cortex-M3 POSIX RTOS 8/8 冒烟验证（Zephyr v3.7.0 + Apache NuttX） | [tests/rtos/umx_rtos_smoke.cc](tests/rtos/umx_rtos_smoke.cc) |

## 编译、测试与安装

### 主机编译、回归测试与核心门禁（Linux / macOS）

```bash
# 1. 核心物理行数 (<= 3,000)、头文件隔离与 Cortex-M3 Flash/符号门禁
timeout 60 bash scripts/check_core_gates.sh

# 2. 构建库、全部 17 项测试/示例以及微基准
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON
cmake --build build --parallel
timeout 60 ctest --test-dir build --output-on-failure

# 3. 验证纯 C11 链接与运行微基准测试
! ldd build/umx_c_test | grep -Eq 'libstdc\+\+|libc\+\+'
timeout 30 ./build/umx_bench
```

### 编译期配置宏与 CMake 选项

全部条带互斥锁数量与事件存储区大小均按平台位宽自动选择默认值，仅在双核 32 位 MCU 降锁竞争或 RTOS POSIX 句柄偏大时按需通过 `-D<VAR>=...` 覆盖：

| 变量 / 编译宏 | 默认值 | 生效范围 / 说明 |
|---|---|---|
| `UMX_WAIT_STRIPES` | 32 位 `1` / 64 位 `4` | 私有等待链条带 PI 互斥锁数量（32 位 MCU 默认合计 `1 + 1 = 2` 把锁） |
| `UMX_SUB_STRIPES` | 32 位 `1` / 64 位 `4` | 私有订阅链/回收条带 PI 互斥锁数量 |
| `UMX_POLL_EVENT_STORAGE_BYTES` | 32 位 `64` / 64 位 `128` | **公开 ABI**：`umx_waitset_t` 内嵌事件存储字节数（NuttX 实测 `52 B`） |
| `UMX_BUILD_POLL` | `ON` | 是否构建外置插件 `umx::umx_poll`（关闭仅编核心 `umx::umx`） |
| `UMX_INSTALL` | 顶层 `ON` / 子目录 `OFF` | 是否启用安装、CMake 包与 `.pc` 文件生成 |
| `UMX_WERROR` | 顶层 `ON` / 子目录 `OFF` | 是否开启 `-Werror` |

### 下游工程集成（`add_subdirectory`、`find_package`、`pkg-config`）

- **CMake `add_subdirectory`（纯 C 宿主工程 `LANGUAGES C` 免装 C++ 编译器）**：
  ```cmake
  add_subdirectory(third_party/umx)
  target_link_libraries(my_app PRIVATE umx::umx umx::umx_poll)
  ```
- **已安装 CMake 包（`cmake --install build --prefix /opt/umx`）**：
  ```cmake
  find_package(umx CONFIG REQUIRED)
  target_link_libraries(my_app PRIVATE umx::umx umx::umx_poll)
  ```
- **可重定位 `pkg-config`（`umx.pc` / `umx_poll.pc`）**：
  ```bash
  PKG_CONFIG_PATH=/opt/umx/lib/pkgconfig \
    cc -std=c11 main.c $(PKG_CONFIG_PATH=/opt/umx/lib/pkgconfig pkg-config --cflags --libs --static umx_poll) -o my_app
  ```

### ARM Cortex-M3 RTOS QEMU 验证（Zephyr & Apache NuttX）

```bash
timeout 180 bash tests/rtos/run_rtos_qemu.sh
```

## 实测性能与 Cortex-M3 资源占用

| 指标 | 实测结果 | 测试环境 |
|---|---:|---|
| 核心源码物理行数（`umx.h`、`topic.hpp`、`src/umx_*`） | **2,681 行**（`<= 3,000`） | `scripts/check_core_gates.sh` |
| `STATE_PP`（`32 B` `Publish` / `StateGet`） | **29.2 ns / 9.2 ns / 次** | Linux x86_64, GCC Release |
| `STATE_OBJ`（`Emplace` / `StateGet`） | **58.9 ns / 31.4 ns / 次** | Linux x86_64, GCC Release |
| 队列往返（`OVERWRITE` / `LOSSLESS` / `COMPETING`） | **175.2 / 156.7 / 149.7 ns/op** | Linux x86_64, GCC Release |
| 零拷贝 `BytesLoan(64) -> Send(32) -> BytesView` 往返 | **180.6 ns/op** | Linux x86_64, GCC Release |
| 带唤醒睡眠的 `Recv` 往返（`1,000` 条消息） | **3.63 µs/msg** | Linux x86_64, GCC Release |
| x86_64 `MinSizeRel` 归档 `.text`（`libumx.a` / `libumx_poll.a`） | **13,801 B / 1,945 B** | `size` |
| Cortex-M3 结构体体积（`topic/pp/obj/q/ovw/pub/sub`） | **32 / 8 / 20 / 24 / 28 / 4 / 24 B** | `arm-none-eabi-gcc -Os` |
| Zephyr v3.7.0 C11 核心 `.text + .data`（完整固件 ELF） | **7,760 B**（**34,488 B** Flash / **27,544 B** RAM） | QEMU `qemu_cortex_m3` |
| Apache NuttX C11 核心 `.text + .data`（完整固件 ELF） | **7,860 B**（**95,433 B** text / **812 B** data / **15,624 B** bss） | QEMU `lm3s6965evb` |

## 相关文档

- 用户指南、模式选型与避坑速查：[docs/user_guide.md](docs/user_guide.md)
- 平台适配、集成与编译配置指南：[docs/porting.md](docs/porting.md)
- 自包含内核重构设计文档：[docs/designs/self_contained_core_redesign.md](docs/designs/self_contained_core_redesign.md)
- 分层架构概览：[ARCHITECTURE.md](ARCHITECTURE.md)
- 工程约束与多平台验证规则：[AGENT.md](AGENT.md)
- 需求规格与追踪总表：[docs/requirements.md](docs/requirements.md)
- 架构演进笔记：[docs/umx_design.md](docs/umx_design.md)
- 变更日志：[CHANGELOG.md](CHANGELOG.md)
