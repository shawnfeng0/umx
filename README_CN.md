# UMX（µ Message eXchange）

![Tests](https://github.com/ShawnFeng0/umx/actions/workflows/tests.yml/badge.svg)

[English](README.md) | 中文

**UMX** 是面向 **嵌入式 RTOS** 与 **机器人系统** 的轻量级、零代码生成、无锁通信框架。底层基于 [`zeroring`](https://github.com/ShawnFeng0/zeroring)，用统一 API 覆盖 **强类型 POD 与非平凡 C++ 对象（`umx::Topic<T>`）**、**变长零拷贝（`BytesTopic`）**、**ISR 安全合并唤醒（`WakeEvent` / `NotifyHub` / `Waker`）**、**纯 C11 稳定 ABI（`<umx/umx_c.h>`）**，以及 **零堆共享工作队列（`umx_wq`）**，全链路仅使用 **32-bit 原子指令**。

> **v0.1.0** 是从零构建的进程内 / RTOS 版全新架构，灵感演化自 [uORB](https://github.com/ShawnFeng0/uorb)，但不保留 uORB API 兼容性。跨进程 SHM 与 `umx-cli`（已归档至 `archive/v0.2.1-shm`）以及 `umx_link`、动态整组监听、聚合反射编解码器均留待 v0.1.0 之后按增量 v2 特性按需引入。

## 核心特性

- **零代码生成与跨语言契约宏**：
  - 支持直接发布 Wire-Safe POD 结构体（编译期 GCC/Clang 归一化 `TypeHash<T>()` + `UMX_ASSERT_WIRE_POD` 防空洞），并通过**完全一致的无锁 `Topic<T>` 接口**承载 `std::shared_ptr`、`std::string` 与仅移动 `std::unique_ptr` 等非平凡 C++ 对象。
  - 提供 C11/C++17 通用声明定义宏 `UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC(name, T, depth [, UMX_BACKPRESSURE|UMX_LOSSLESS] [, UMX_INIT(...)])` 与 `UMX_DEFINE_BYTES_TOPIC(name, bytes [, flags])`，支持按 `Node` 懒初始化 `UMX_INIT(...)` 与 `umx::Get()` / `umx_topic_get()` 读取。
- **六大独立分体存储引擎（按需链接 + `--gc-sections` 极致裁切）**：
  - `node.cc` 与公共宏仅依赖精简 `const umx_engine_ops_s*` 函数表（`umx_engine_{snap_u32,snap_pod,snap_obj,slot_fixed,slot_bytes,mpmc_ring}_ops`）及惰性 `g_notify_ops` 钩子；纯轮询工程自动剥离未用引擎、`NotifyHub` / `Wake` / `EventLoop` 与 C ABI：
  - `SnapU32`（`depth=1`，`<= 4 B` POD 单指令无等待读，Cortex-M3 整通道仅 **40 B**）；
  - `SnapPod`（`depth=1`，多字 POD 无等待槽置换）；
  - `SnapObj`（`depth=1`，可拷贝非平凡对象原子引用计数槽置换）；
  - `SlotFixed` & `SlotBytes`（默认覆盖广播定长 POD 与多槽零拷贝变长 `zeroring::detail::SlotPubSubRingCore`）；
  - `MpmcRing`（`UMX_BACKPRESSURE` / `UMX_LOSSLESS` 及排队/仅移动非平凡对象，基于 `zeroring::detail::MpmcRingCore` + `ObjectTypeOps`，Scheme X 侵入式 `GroupSlot` 彻底消除通道级读者池）。
- **ISR 安全唤醒、`Waker`、`WaitAny` 与零线程 `EventLoop`**：
  - 无监听者时发布侧走零 RMW 快路径（`notify_flags == 0`）。
  - `umx::pal::WakeEvent::Signal()` 可在普通线程、POSIX 信号处理函数及 ARM Cortex-M NVIC 中断服务例程中无锁、不自旋调用。
  - `WakerRegistration` 支持直连零线程适配器（`<umx/waker_posix.h>`：`eventfd` / POSIX `sem_t`；`<umx/waker_rtos.h>`：Keil RTX5 / Zephyr）与派发回调 `MakeCallbackWaker`（支持 `DispatcherMode::{kLazy, kExplicitOnly, kExternal}`），并提供跨通道多路等待 `umx::WaitAny`。
  - 三合一零线程 `EventLoop`（`OnData` + `OnDataWithDeadline` 看门狗 + 相位对齐 `AddPeriodic`）与显式 `AsyncDispatcher`。
- **严格的公共头文件隔离与嵌入式约束**：
  - 核心公共头（`node.h`、`topic.h`、`topic_macros.h`、`waker.h`、`umx_c.h`）仅需 `-Iinclude` 即可编译，零 `<umx_pal/pal.h>`、零 `<zeroring/...>`、零 OS/POSIX 头文件泄漏。
  - 全程 `-fno-exceptions -fno-rtti`、库代码零 STL 动态容器，Cortex-M3 强制通过 `0 __atomic_*_8` 与 `0 __cxa_guard_*` 门禁。
- **可扩展编解码挂钩与配套 RTOS 工作队列**：
  - 保留可插拔 `umx::Codec<T>` 接口（`PublishEncoded` / `TryRecvDecoded`）以及 `RawSubscriber` / `ListTopics` / `Encoding` / `TopicInfo` 自省元信息，为 v2 增量扩展保持零破坏兼容。
  - `umx::wq::WorkQueue`（`components/umx_wq/`）：零堆优先级共享工作队列，`TypedSubWorkItem` / `BytesSubWorkItem` 支持通过 `auto_attach = true` 自动挂载 `WakerRegistration` 驱动调度。

## 快速开始

### 1. 统一 Topic、`UMX_INIT`、`Get`、零拷贝 `Loan()` 与零线程 `EventLoop`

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
  (void)umx::Get(UMX_ID(sys_mode), &mode);  // 100u（按 Node 懒初始化）

  auto pub = umx::Advertise(UMX_ID(imu_data));
  auto sub = umx::Subscribe(UMX_ID(imu_data));

  umx::EventLoop loop;
  loop.OnDataWithDeadline(
      sub, 100ULL * umx::pal::kNsPerMs,
      [](const ImuSample &s) { (void)s; /* 收到数据 */ },
      []() { /* 断流看门狗超时 */ });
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

### 2. 纯 C11 ABI（`<umx/umx_c.h>`）与完整示例

完整示例见 [examples/c_api_demo.c](examples/c_api_demo.c)、[examples/unified_topics_demo.cc](examples/unified_topics_demo.cc)、[examples/zero_copy_bytes.cc](examples/zero_copy_bytes.cc) 与 [examples/multiplex_and_callbacks_demo.cc](examples/multiplex_and_callbacks_demo.cc)。

## 编译、安装与测试

### 主机编译与回归测试（Linux / macOS）

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON
cmake --build build -j
timeout 60 ctest --test-dir build --output-on-failure

# 运行示例与微基准测试
timeout 30 ./build/example_unified_topics_demo
timeout 30 ./build/example_multiplex_and_callbacks_demo
timeout 30 ./build/example_c_api_demo
timeout 30 ./build/umx_bench
```

### 下游 CMake 包集成（`find_package(umx)`）

```bash
cmake --install build --prefix /opt/umx
```

```cmake
find_package(umx CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE umx::umx)  # 按需追加 umx::umx_wq
```

### ARM Cortex-M3 QEMU 验证（Zephyr / Apache NuttX / Keil RTX5）

```bash
timeout 180 bash tests/rtos/run_rtos_qemu.sh   # Zephyr v3.7.0 + Apache NuttX
timeout 120 bash tests/rtos/run_rtx5_qemu.sh   # 原生 Keil RTX5 PAL + NVIC 中断 + UMX 冒烟
```

## 实测性能与 Cortex-M3 占用（v0.1.0）

| 指标 | 实测结果 | 测试环境 |
|---|---:|---|
| `SlotRing`（`depth=16`，32B `Publish + TryRecv`，P50 / P99） | **0.106 µs / 0.111 µs** | Linux x86_64, Release |
| `MpmcRing`（`UMX_BACKPRESSURE`，32B `Publish + TryRecv`，P50 / P99） | **0.250 µs / 0.353 µs** | Linux x86_64, Release |
| Cortex-M3 句柄与通道结构体占用 | `meta=24B pub=8B sub=40B snap_u32=40B snap_pod=116B slot4=285B` | `arm-none-eabi-g++` |
| Zephyr v3.7.0 Cortex-M3 完整 14/14 冒烟固件 | **79,820 B (78.0 KiB) Flash / 38,936 B RAM** | QEMU `qemu_cortex_m3` |
| Apache NuttX Cortex-M3 完整 14/14 冒烟固件 | **137,953 B text / 27,736 B RAM**（`0 __atomic_*_8`、`0 __cxa_guard_*`） | QEMU `lm3s6965evb` |
| Apache NuttX Cortex-M3 极简纯轮询固件（`SnapU32` + `SlotFixed`，`--gc-sections`） | **81,173 B text / 16,260 B RAM**（零 `NotifyHub` / `Mpmc` / `EventLoop`） | `arm-none-eabi-ld` |
| Keil RTX5 Cortex-M3 PAL (6/6 含真实 NVIC 中断) + UMX (14/14, `-Os`) | **82,920 B text / 104,384 B RAM**（`0 __atomic_*_8`、`0 __cxa_guard_*`） | QEMU `mps2-an385` |

## 相关文档

- 需求规格与状态追踪总表：[docs/requirements.md](docs/requirements.md)
- 架构设计基准：[docs/umx_design.md](docs/umx_design.md)
- 分层组件架构说明：[ARCHITECTURE.md](ARCHITECTURE.md)
- 工程约束与并发/RTOS 红线：[AGENT.md](AGENT.md)
- 变更日志：[CHANGELOG.md](CHANGELOG.md)
