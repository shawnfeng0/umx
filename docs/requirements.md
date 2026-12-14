# UMX 需求规格与追踪总表（Requirements Backlog）

> 本文档集中记录 **UMX（µ Message eXchange）** 的产品需求、用户 API 使用需求、底层核心需求、验证标准与分期排期，作为持续补充与变更需求的统一入口。
> 架构细节与内存布局设计请配合参阅 [docs/umx_design.md](umx_design.md) 与 [ARCHITECTURE.md](../ARCHITECTURE.md)。

## 状态与编号约定

- 状态标记：`[x]` 已实现并验证 ｜ `[~]` 暂缓 / 调整排期 ｜ `[ ]` 待实现
- 编号规则：`REQ-NFR-*`（非功能/红线）、`REQ-API-*`（用户 API 体验）、`REQ-CORE-*`（通道/内存/唤醒）、`REQ-SCENARIO-*`（必测端到端业务场景与示例）、`REQ-LINK-*`（跨物理链路与桥接）、`REQ-CLI-*`（诊断工具）、`REQ-FUTURE-*`（v0.3+ 远期）

---

## 一、非功能性与工程底线需求（`REQ-NFR`）

| 编号 | 状态 | 目标版本 | 需求描述与验收标准 |
| :--- | :---: | :---: | :--- |
| **REQ-NFR-01** | `[x]` | v0.1 | **编译与零依赖**：核心库 `libumx.a` 兼容 C++14/C++17 + 纯 C11 稳定 ABI（零宏反射等 C++17 特性按 `#if __cplusplus >= 201703L` 自动启用，项目默认 C++17），`-fno-exceptions -fno-rtti -Wall -Wextra` 零警告；核心库零 STL 动态容器、零 `<chrono>`/`<iostream>`/`printf`、零第三方运行时依赖（POSIX 仅链接 `pthread`）。 |
| **REQ-NFR-02** | `[x]` | v0.1 | **零隐式后台线程**：`umx_pal`、`Node`、`EventLoop`、`WorkQueue` 不创建隐式线程；线程仅在 `NotifyHub::Dispatcher`（`kLazy` 注册回调 / `kExplicitOnly::StartDispatcher()`）或用户显式启动 `AsyncDispatcher::Start()` / `WorkQueue::Start()` 时按需创建。 |
| **REQ-NFR-03** | `[x]` | v0.1 | **跨平台 PAL 隔离**：L2/L3 零 OS 头文件；`umx_pal` 覆盖 `pal_posix.cc`（Linux / macOS / Zephyr `CONFIG_POSIX_API` / Apache NuttX）与原生 Keil RTX5 `pal_rtx5.cc`；保留纯原生 FreeRTOS 后端替换边界。 |
| **REQ-NFR-04** | `[x]` | v0.1 | **32-bit 原生无锁原子**：共享环与唤醒状态严禁 `std::atomic<uint64_t>`，全部限定在 32-bit 原子指令，确保无 64 位原子指令的 ARMv7-M（Cortex-M3）/ RISC-V MCU 原生无锁运行。 |
| **REQ-NFR-05** | `[x]` | v0.1 | **体积与性能红线**：Cortex-M3 极简通道（`meta=24B / pub=8B / sub=20B / snap_u32=40B`）、热路径 0 堆分配；进程内小消息 `Publish+TryRecv` `< 1 µs`（实测 SlotRing P50 `0.106 µs`、MpmcRing `0.252 µs`）。 |
| **REQ-NFR-06** | `[~]` | 双后端扩展（归档） | **零信任 SHM 安全**：读端对 SHM 头与描述符做 O(1) 边界校验并返回 `UMX_ERR_CORRUPTED`。跨进程 SHM 后端已归档至 `archive/v0.2.1-shm`，将在 v0.1.0 之后双后端恢复期重新接入。 |
| **REQ-NFR-07** | `[x]` | v0.1 | **四平台持续回归**：Linux（ASan+UBSan + TSan + Release/MinSizeRel）与 QEMU ARM Cortex-M3（Zephyr + Apache NuttX + Keil RTX5）全量验证，CI 覆盖 macOS 编译/单测矩阵。 |

---

## 二、用户 API 使用需求（`REQ-API`）

本节从**开发者视角**定义各类使用场景的 API 形态、生命周期约束与错误处理体验。

### 2.1 话题定义与零代码生成

- **`REQ-API-01` `[x]`（v0.1）原生结构体直传 & 零代码生成器**
  - 用户可直接发送任意满足 `is_trivially_copyable && is_standard_layout` 的 C/C++ `struct`（配合 `UMX_ASSERT_WIRE_POD(T, bytes)` 静态防隐式填充空洞），无需 `.msg` 文件或 Python 代码生成脚本。
  - **集中契约模式**：正式项目可在公共头文件中用 `constexpr umx::Topic<T>` 与 `constexpr umx::TopicGroup<T>` 集中声明路径、类型、QoS 与 `Scope`，编译期防拼错且一目了然。
  - **即写即用模式**：模块内部私有话题可直接传路径字符串（如 `node.Advertise<MyMsg>("/local/dbg")`），无需全局注册宏。
  - **强类型契约校验**：编译期自动生成 GCC/Clang 归一化的 `TypeHash<T>()`（支持可选 `T::kSchemaVersion` 与 `T::kTypeName`，与纯 C11 `umx_type_hash()` 位级一致）；类型或版本不匹配时在 `Advertise`/`Subscribe` 立即返回 `UMX_ERR_TYPE_MISMATCH`。

### 2.2 显式节点与多域隔离

- **`REQ-API-02` `[x]`（v0.1）显式 `Node` / `Domain` 与乱序启停**
  - 放弃全局单例，使用显式 `umx::Node` 对象管理通信域；通过 `NodeOptions` 或环境变量 `UMX_DOMAIN` / `UMX_SHM_DIR` 实现多实例与单测隔离，可配置 SHM 文件权限（默认 `0600`）。
  - **乱序启停**：订阅者可先于发布者启动并等待数据；发布者崩溃重启后递增 `epoch`，已有订阅者无需重建句柄自动无缝续接。

### 2.3 定长高速 Pub/Sub 与零拷贝借出

- **`REQ-API-03` `[x]`（v0.1 + 去 DDS 重构）定长 `Publisher<T>` / `Subscriber<T>` / `Loan<T>`**
  - **发布侧**：支持拷贝发布 `pub.Publish(msg, stamp_ns, flags)` 以及零拷贝原地构造 `auto loan = pub.Loan(); loan->x = ...; loan.Send();`（`loan` 析构未提交自动 `Discard()`，不污染订阅端）；提供 `pub.SubscriberCount()` 便于无订阅者时暂停采集/编码省电。
  - **订阅侧**：支持非阻塞 `TryRecv(&out, &meta)`、非阻塞仅取最新 `TryRecvLatest(&out, &meta)`（同订阅者每次调用可自由混用）、带超时/取消标记的阻塞 `Recv(&out, timeout_ns, &meta, &cancel)`、`HasData()`、`WaitForData(timeout_ns)` 与精确丢帧统计 `dropped_count()`。
  - **内置信封**：开启 `enable_meta` 时每条消息自动随路携带紧凑 `SampleMeta`（`published_ns`、`stamp_ns`、`source_id`、`payload_len`、`flags`）；默认 `enable_meta == false` 走 0B 裸载荷直传。

### 2.4 多发布者场景与话题发现

- **`REQ-API-04` `[x]`（v0.1）`TopicGroup<T>` + 无锁 MPMC + `ListTopics`**
  - **多物理实体同类数据**（多 IMU、多电机、多温度传感器）：用 `constexpr TopicGroup<T>` 支持整型下标（`kImu[0]`）与字符串键（`kTemp["cpu"]`）零堆构造子话题，每实例物理独立通道、独立快照、独立丢帧与看门狗，无硬编码实例上限。
  - **多来源汇总事件流**（告警/日志）：单话题天然支持无锁 MPMC 发布，通过 `NodeOptions::source_id` / `SampleMeta::source_id` 区分来源。
  - **动态发现**：`node.ListTopics(prefix, cb, ctx)` 按严格路径段边界过滤（`/sensor/imu` 不误匹配 `/sensor/imu_raw`），无锁递归死锁风险（回调内可直接 `SubscribeRaw`）。

### 2.5 变长/大载荷真零拷贝与可插拔编解码

- **`REQ-API-05` `[x]`（v0.1 + 去 DDS 重构）`BytesPublisher` / `BytesSubscriber` / `BytesView` / `Codec<T>`**
  - **无空洞原地借出 + 自动缩容**：支持 `auto loan = bpub.Loan(max_cap); ... loan.Send(actual_len);`，自动退还尾部未使用字节，适配变长图像/H.264/H.265/音频与序列化帧。
  - **1 写 N 读真零拷贝**：`bsub.TryRecv(&view)` / `TryRecvLatest(&view)` / `Recv(&view, timeout_ns)` 返回移动语义 RAII `BytesView`，多订阅者直接共享同一物理内存地址，且 `BytesView` 生命周期可安全长于 `Subscriber` 与 `Node`。
  - **可插拔序列化**：用户特化 `umx::Codec<MyType>` 后可直接调用 `EncodedPublisher<T>::Publish(msg)`（原地直编入环 + Shrink-on-Send，零中间缓冲拷贝）与 `EncodedSubscriber<T>::TryRecv(&msg)` / `TryRecvLatest(&msg)` / `Recv(&msg, timeout_ns)`，无需绑定特定 IDL（兼容 Nanopb / Protobuf / FlatBuffers / MessagePack）。

### 2.6 统一极简通道标志、混合溢出控制、初始值与消息保鲜期

- **`REQ-API-06` `[x]`（v0.1.0 统一契约）`TopicConfig` / `BytesTopicConfig`、`UMX_BACKPRESSURE` / `UMX_LOSSLESS`、`UMX_INIT` 与 `Lifespan`**
  - **统一极简两标志与 5 引擎分流**：
    - `flags = 0`（默认尽力覆盖）：`depth == 1` 映射至零堆原子快照（`SnapU32` / `SnapPod` / `SnapObj`），`depth > 1` POD 映射至无锁覆盖广播环（`SlotPubSubRingCore`），非平凡对象队列映射至 `MpmcRingChannel`；
    - `UMX_BACKPRESSURE`：走 `MpmcRingChannel`（统一承载 POD / `Bytes` / `Object`），允许同话题上同时挂载 `SubscribeOptions{backpressure=false}`（超速覆盖）与 `{backpressure=true}`（慢读反压，返回 `UMX_ERR_FULL`），并支持 Kafka 风格竞争消费者组（`group_id != 0`）与零拷贝 `BytesView`；
    - `UMX_LOSSLESS`：严格无损有界队列（0 订阅者时保留未读样本，满队列返回 `UMX_ERR_FULL`，订阅端自动开启反压保护）。
  - **初始值与契约兼容性**：`UMX_INIT(...)` 回调支持为快照/队列注入惰性初始值；同一路径重复打开校验 `PayloadKind`、`payload_size`/`align`、`type_hash`、`depth` 与 `flags`；初始历史支持 `History::{kDefault, kNone, kLatest, kAll}`（`kDefault` 在 `UMX_LOSSLESS` 下解析为 `kAll`，其余解析为 `kLatest`）。
  - **保鲜期过滤（`Lifespan`）**：支持 `sub.SetMaxAgeNs(ns)` 与 `sub.expired_count()`（覆盖 `Subscriber<T>` / `BytesSubscriber` / `RawSubscriber` 与纯 C11 ABI），自动跳过过期样本且不误触发看门狗刷新。

### 2.7 事件驱动调度（零线程 & 可选单线程）

- **`REQ-API-07` `[x]`（v0.1）三合一 `EventLoop` + `AsyncDispatcher`**
  - **零线程 `EventLoop`**：统一调度三种原语（整组热发现 `OnGroupData` 延后至 v2），支持 `Run()`（阻塞至 `Stop()`/`EINTR`）和 `RunOnce(timeout_ns)`（`timeout_ns == 0` 非阻塞轮询，可直接嵌入裸机/RTOS 主循环）：
    1. `OnData(sub, cb)`：支持 `Subscriber<T>`、`BytesSubscriber`、`RawSubscriber`，自动兼容单参 `(const T&)` 与双参 `(const T&, const SampleMeta&)` lambda；
    2. `OnDataWithDeadline(sub, deadline_ns, on_data, on_timeout)`：数据到达刷新倒计时，超时断流触发看门狗回调；
    3. `AddPeriodic(period_ns, cb)`：绝对时间相位对齐周期定时器，避免累计漂移。
  - **生命周期安全 `Remove(handle)`**：回调内重入 `Remove` 自动延迟回收不死锁；外部线程调用 `Remove` 同步等待在途回调与内核等待退出，确保捕获的局部变量零 UAF。
  - **显式 `AsyncDispatcher`**：仅在用户显式 `Start(opts)`（可配 RTOS 栈大小）时启动单工作线程，析构/调用 `Stop()` 幂等回收。

### 2.8 全局默认域快捷自由函数（替代原 `easy.h`）

- **`REQ-API-08` `[~]`（已随精简移除，由 `<umx/node.h>` `DefaultNode()` 替代）`<umx/easy.h>` 懒加载入口**
  - 原 `easy.h` / `easy_runtime.cc` 已从 `v0.1.0` 移除（历史实现保留在 git 历史中）；统一收口为 `<umx/node.h>` 中的进程级 `DefaultNode()` 自由函数：`umx::Advertise(...)`、`umx::Subscribe(...)`、`umx::Get(...)`，共用统一 `Topic<T>` / `BytesTopic` 与 `WakerRegistration` / `EventLoop` 体系。

### 2.9 嵌入式 / MCU / 仿真专用 API

- **`REQ-API-09` `[x]`（v0.1 + 去 DDS 重构）静态零堆、可插拔分配器与虚拟时钟**
  - 统一 `node.RegisterStatic(...)`（兼容 `Topic<T>`、`TopicGroup<T>`、`BytesTopic` 与路径字符串）：绑定调用方静态数组，通道零堆分配。
  - `umx::pal::SetAllocator(alloc, free)`：全局接管库内与 C ABI 句柄分配（对齐分配自动基于基础回调实现）。
  - `umx::pal::SetClockHook(fn)`：注入确定性虚拟时钟，支撑锁步仿真、离线回放与毫秒级确定性超时单测。

### 2.10 类型擦除旁路、纯 C11 ABI 与错误处理

- **`REQ-API-10` `[x]`（v0.1 + 去 DDS 重构）类型擦除 `RawSubscriber`**
  - 无需业务消息头文件即可按路径打开并自动识别 `PayloadKind::kFixed` 或 `PayloadKind::kBytes`，提供 `Info()` 自省、`TryRecv`/`TryRecvLatest`/`Recv`（缓冲区不足返回 `UMX_ERR_NO_MEM` 并填写真实 `payload_len`）与 `TryRecvView`/`TryRecvLatestView`（零拷贝），为 v2 跨链路 Bridge 与 CLI 工具保留旁路读取边界。
- **`REQ-API-11` `[x]`（v0.1 + v0.2 + 去 DDS 重构）纯 C11 稳定 ABI 与无异常错误约定**
  - `<umx/umx_c.h>` 严格通过 `-std=c11 -Wall -Wextra -Werror`，提供完整 Node / 固定 PubSub (`umx_pub_loan` / `umx_sub_try_recv` / `umx_sub_try_recv_latest` / `umx_sub_recv`) / 变长零拷贝 (`umx_bytes_pub_loan` / `umx_bytes_sub_try_recv` / `umx_bytes_sub_try_recv_latest` / `umx_bytes_sub_recv`) / Raw Sub / ListTopics / Lifespan 接口，便于 C 固件、Rust/Python FFI 绑定。
  - C++ 无异常句柄统一暴露 `valid()` / `explicit operator bool()` / `error()`；错误码严格区分可恢复运行态（`EMPTY`/`FULL`/`TIMEOUT`/`BUSY`/`CANCELED`）与硬契约错误（`TYPE_MISMATCH`/`MODE_MISMATCH`/`VERSION_MISMATCH`/`CORRUPTED`）；库内零私自 `printf`，仅通过 `umx_set_log_hook` 可选输出诊断日志。

### 2.11 跨链路桥接、Kafka 风格同话题混合订阅与非平凡对象（v0.1 / v2 分界）

- **`REQ-API-12` `[~]`（延后至 v2）跨物理链路桥接 API（`umx::link`）**
  - 原 `components/umx_link/`（COBS + CRC-32C + ARQ）已按 v0.1.0 精简计划从现行代码库移除，历史保留于 git 提交记录；待 v2 基于核心保留的 `RawSubscriber` / `ListTopics` / `Encoding` 重新接入。
- **`REQ-API-13` `[~]`（暂缓，后置至 v0.2 后期或 v0.3）轻量 RPC API（`Client<Req, Rep>` / `Server<Req, Rep>`）**
  - 遵循 4 条铁律：满队列 Fail-Fast（`UMX_ERR_BUSY`）绝不覆写排队请求；携带 `req_id` + `deadline_ns` 服务端过期直丢；严格按 `req_id` 匹配防迟到响应串台；At-Most-Once 不隐式自动重试。
- **`REQ-API-14` `[x]`（v0.2 Step 2 + 去 DDS 重构）Kafka 风格同话题混合溢出控制与消费者组**
  - **同话题混挂不同溢出策略订阅者（`TopicMode::kStream`）**：同一个 Topic 可同时挂载：
    - **`OverflowMode::kOverwrite`（允许丢弃 / 绝不背压）**：如 debug 监听、可视化、可丢帧处理线程，不参与背压控制，落后时静默跳帧并累计 `dropped_count()`，**绝不阻塞发布者或其它订阅者**；
    - **`OverflowMode::kBackpressure`（严格消费 / 参与背压）**：从订阅位置（`History::kNone` / `kLatest` / `kAll`）开始必须逐条收到，队列满时发布端返回 `UMX_ERR_FULL`，绝不覆写尚未消费的槽位。
  - **Kafka 风格消费者组（`ConsumerGroup`）**：支持在订阅时指定 `group_id`（`0` = 独立广播，非 `0` = 竞争消费者组）；同组多个订阅者通过 32-bit 无锁 CAS 竞争分摊消息（每条消息仅被组内一个 worker 消费），不同组之间各自独立收到完整消息流，且每个消费者组可独立配置 `kOverwrite` 或 `kBackpressure`（在 `TopicMode::kQueue` 下强制 `has_backpressure() == true`）。
- **`REQ-API-15` `[x]`（v0.1 精简基线）Wire-Safe POD 与非平凡 C++ 对象 + `Codec<T>` 可扩展挂钩**
  - **Tier 1 — 平凡 Wire-Safe POD**：经 `IsWireSafePod<T>` 静态约束校验标准布局且可平凡拷贝，直接走 `SnapU32` / `SnapPod` / `SlotRing` / `MpmcRing` 零拷贝直传。
  - **Tier 2 / 3（延后至 v2）— 可扩展序列化挂钩 `Codec<T>`**：v0.1.0 在核心中保留 `umx::Codec<T>` 与 `PublishEncoded` / `TryRecvDecoded` / `Encoding` / `TypeHash<T>()` 挂钩（原独立 `<umx/codec_stl.h>` 聚合反射与 `<umx/codec_flatbuffers.h>` 已按 v0.1.0 瘦身规划移出现行代码库、历史留存 git，待 v2 按需恢复）。
  - **进程内非平凡/仅移动对象（`Topic<T>` 同构支持）**：`std::shared_ptr`、回调、容器及仅移动 `std::unique_ptr` 等非平凡对象通过 `SnapObj` / `MpmcRingChannel` 原地构造、移动语义与确定性析构（`~T()`）安全运行于进程/RTOS 内，支持多订阅者及严格策略。

### 2.12 RTOS 省内存共享调度与可选 C++20 无栈协程（v0.2 / v0.3）

- **`REQ-API-16` `[x]`（v0.2 Step 6）RTOS 分级共享调度（`AsyncDispatcher` 增强 + 轻量 `umx_wq` 工作队列组件）**
  - **核心目标**：解决 RTOS 场景下“每个订阅/业务模块独占线程浪费栈内存”与“不希望在发布者上下文执行回调（防阻塞、防栈深污染、防死锁）”的矛盾；支持按实时性/优先级（如 High / Normal / Low）用 2~4 个固定共享线程承载全系统异步订阅与定时回调。
  - **现有调度增强**：扩展 `pal::ThreadOptions` 与 `AsyncDispatcherOptions`，支持配置线程优先级（`priority`）、线程名（`name`）与可选外部静态栈缓冲（`stack_buf`），便于分级创建多个 `AsyncDispatcher`。
  - **独立轻量工作队列组件（`components/umx_wq/`）**：仅依赖 `umx_pal`，提供 `WorkQueue`（优先级线程 + 侵入式就绪链表）、零堆分配的侵入式 `WorkItem`（支持 `ScheduleNow` / `ScheduleDelayed` 与同项合并去重 coalescing）以及极薄的 `SubWorkItem` 订阅适配层；发布者仅执行 O(1) 标记入队与唤醒，绝不执行业务回调，且允许 UMX 话题订阅、ISR 下半部、外设驱动与普通延时任务统一复用同一批优先级线程。
- **`REQ-API-17` `[ ]`（v0.3 / 可选扩展）可选 C++20 无栈协程适配层（`<umx/coro.h>`）**
  - **零侵入分层**：以完全可选的 Header-Only 适配层（`#if __cplusplus >= 202002L`）架设在 `EventLoop` / `WorkQueue` 之上，不改变核心库 C++14 + `-fno-exceptions -fno-rtti` + 纯 C11 ABI 基线，旧工具链 MCU 零影响。
  - **核心原语与典型场景**：提供 `Task<T>`、`co_await WaitNext(sub, timeout)`、`Delay(ns)`、`WhenAny` / `WhenAll`，面向多步骤顺序业务流/复杂状态机（自检、校准、OTA、配网）、带超时的异步话题 RPC 及低频等待型逻辑；将原本需独占数 KB 线程栈的顺序代码压缩为约 64B~256B 无栈协程帧，借用底层共享线程栈执行。
  - **RTOS 确定性约束**：支持通过 `promise_type::operator new / delete` 接入静态定长内存池实现 0 动态堆分配；完整兼容 `-fno-exceptions`（错误统一通过返回值/`umx_err` 传递）；提供 RAII 协程句柄确保取消/析构时同步摘除挂起 watcher 并确定性销毁协程帧。

---

## 三、核心数据面、SHM 与唤醒需求（`REQ-CORE`）

| 编号 | 状态 | 目标版本 | 需求描述 |
| :--- | :---: | :---: | :--- |
| **REQ-CORE-01** | `[~]` | v0.1（精简移除） / SHM 归档 | 原独立 `MemoryRegion`（`StaticRegion` / `HeapRegion`）随 v0.1.0 精简从现行代码库移除（历史保留在 git 提交历史中），进程内静态缓冲统一通过 `Node::RegisterStatic` 绑定；无 Daemon `ShmRegion`（`flock` / `fallocate`）已归档至 `archive/v0.2.1-shm`，将在双后端期统一恢复。 |
| **REQ-CORE-02** | `[~]` | v0.1（进程内） / SHM 归档 | 进程内已统一收敛为六大独立分体 `EngineOps` 引擎（`SnapU32` / `SnapPod` / `SnapObj` / `SlotFixed` / `SlotBytes` / `MpmcRing`，Scheme X 侵入式 `GroupSlot` 零读者池），配合惰性 `g_notify_ops` 实现 `--gc-sections` 零开销裁切；原跨进程 `InlineRing`（`writer_pid` `ESRCH` `SIGKILL` 恢复）已归档至 `archive/v0.2.1-shm`。 |
| **REQ-CORE-03** | `[~]` | v0.1（进程内） / SHM 归档 | 进程内变长/零拷贝已收敛至 `BytesTopic`（`SlotRingChannel` / `MpmcRingChannel`）与 `BytesView`；原跨进程 SHM `ZeroCopyRing` + `HeldTable` 已归档至 `archive/v0.2.1-shm`。 |
| **REQ-CORE-04** | `[x]` | v0.1 | `NotifyHub` + ISR 安全 `WakeEvent` + `Waker` + `WaitAny`（0 RMW 无等待者快路径、`DirectSlot`、`MpscEventRing`、Linux `eventfd`/`sem_t`、Keil RTX5/Zephyr 适配器、RTOS 零堆唤醒、`EINTR` -> `UMX_ERR_CANCELED`；SHM `futex_waitv`/`os_sync` 归档在 `archive/v0.2.1-shm`）。 |
| **REQ-CORE-05** | `[~]` | 远期（暂缓） | **大载荷租约零拷贝无阻塞广播通道（`kZeroCopy` 策略，暂不支持）**：面向 720p/1080p/4K 原始图像、大音频块等大尺寸载荷，后续统一基于 `zeroring::ZeroCopyBroadcast` + `ChunkPool`（引用计数池化租约 + 自动跳过慢读者钉住块）实现 1 写 N 读真零拷贝；当前进程内/RTOS 极致瘦身阶段暂不支持该策略（中小变长数据统一由 `SlotPubSubRing` 跨多槽变长与 `MpmcRing` 变长帧承载，详见 `REQ-FUTURE-08`）。 |
| **REQ-CORE-06** | `[x]` | v0.1 | **进程内非平凡对象通道（`SnapObj` / 复用 `MpmcRingChannel`）**：同构融入 `umx::Topic<T>`，支撑 `std::shared_ptr`、回调、容器及仅移动 `std::unique_ptr`，支持 `UMX_INIT`、placement-new 构造与析构生命周期管理。 |
| **REQ-CORE-07** | `[x]` | v0.1 | **底层工程加固（吸收 `zeroring` 最新实践）**：单核 MCU `PauseOrYield()` / `SpinBackoffStep()` 防优先级反转；`CondVar::WaitUntilNs` 24 小时切片防 32-bit `time_t` 溢出；`MpmcRingCore` ISR 64 步有界回收；ARM 交叉构建通过 `0 __atomic_*_8`、`0 __cxa_guard_*` 与 `.rodata` 零泄漏门禁。 |
| **REQ-CORE-08** | `[x]` | v0.1 | **RTOS 多调度器定向唤醒（消除全局 `AnyWakeHub` 惊群）**：基于每通道 `NotifyHotHeader` + `DirectSlot` + 域级 `NotifyHub` 实现精准定向唤醒，避免无关通道误唤醒低优先级线程。 |

---

## 四、必测端到端业务场景与示例需求（`REQ-SCENARIO`，每次修改必须全量通过）

> **强制回归要求**：以下 5 类典型业务场景必须**同时**具备：
> 1. **自动化回归测试用例**（纳入 `tests/scenarios_test.cc`，随 `umx_test` 在每次改动的 ASan/LSan + TSan 回归中强制执行，覆盖边界、并发、阻塞隔离与异常退化）；
> 2. **可运行的完整示例代码**（置于 `examples/scenarios/`，随 `UMX_BUILD_EXAMPLES=ON` 持续编译并验证）。

| 编号 | 状态 | 场景名称 | 详细业务特征与强制验收点 |
| :--- | :---: | :--- | :--- |
| **REQ-SCENARIO-01** | `[x]` | **进程内日志收集** | 多线程并发产生日志（MPMC）写入进程内日志话题；同时挂载 **≥ 2 个订阅者**（如控制台输出 + 文件落盘）；完整验证**允许丢弃旧数据（`kOverwriteOldest`）**与**允许丢弃新数据（`kRejectNew` 写端不阻塞计数丢弃）**两种策略，互不阻塞、丢帧计数精确、0 泄漏 0 竞争。 |
| **REQ-SCENARIO-02** | `[x]` | **混合可靠性 Pub/Sub（关键指令严格消费 + 传感器可丢弃 + 同话题混挂/分组）** | 同一系统中覆盖：① 必须被严格消费的关键控制指令（0 丢帧、支持至少被一个订阅者消费过才回收）；② 高频传感器数据（允许丢旧帧、写端永不阻塞）；③ **同一话题**同时挂载 `kStrict` 订阅者、`kBestEffort` 订阅者与 Kafka 风格竞争消费者组，验证严格端 0 丢失、宽松端卡顿不影响发布者与严格端、同组负载均衡不重复消费。 |
| **REQ-SCENARIO-03** | `[x]` | **多路并发 MIC 音频流扇出** | 单路 MIC 持续发布 PCM 音频帧，同时挂载 **5 路独立消费线程**：① 降噪算法线程；② 录音线程；③ 翻译线程（高耗时慢处理）；④ 通话线程（低延迟敏感）；⑤ Debug 音频抓取线程（模拟随机卡顿/启停）。验收：**5 路互相隔离、互不影响、互不阻塞**，慢翻译或卡死 Debug 绝不阻塞 MIC 发布及降噪/通话低延迟通路，真零拷贝共享帧内存且各路独立统计丢帧。 |
| **REQ-SCENARIO-04** | `[x]` | **可变长视频流发布** | 发布 H.264/H.265 风格可变长帧（大尺寸 IDR 关键帧携带 `UMX_FLAG_KEYFRAME` + 小尺寸 P 帧 + `stamp_ns` PTS + `UMX_FLAG_EOS`）；走连续无空洞 `ZeroCopyRing`（`LoanBytes` + `Send(actual_len)` Shrink-on-Send）；验证无固定分块内存空洞、多订阅者零拷贝共享、晚加入订阅者按关键帧同步。 |
| **REQ-SCENARIO-05** | `[~]` | **固定长度大内存图像原始帧发布** | 发布固定大尺寸 RAW 图像帧（如 720p/1080p RGB/NV12，数 MB 级、64B 对齐）；等待 `REQ-CORE-05`（`ChunkPool` 引用计数大帧租约广播）在远期版本启用。 |

---

## 五、跨物理链路 `umx_link` 需求（`REQ-LINK`，延后至 v2）

| 编号 | 状态 | 目标版本 | 需求描述与验收标准 |
| :--- | :---: | :---: | :--- |
| **REQ-LINK-01** | `[~]` | v2（延后） | **抗 UART 丢包与噪声的帧协议**：COBS + CRC-32C + 显式小端帧头；已在 v0.1.0 瘦身期从现行代码库移除，历史保留于 git 提交记录，待 v2 基于保留的 `RawSubscriber` / `ListTopics` / `Encoding` 重新接入。 |
| **REQ-LINK-02** | `[~]` | v2（延后） | **双模式交付（Best-Effort + 可选 ARQ）**：同上延后至 v2，底层 `zeroring::detail::SpscCore` 仍在上游保留。 |
| **REQ-LINK-03** | `[~]` | v2（延后） | **安全路由、防回环与限频**：同上延后至 v2。 |
| **REQ-LINK-04** | `[~]` | v2（延后） | **可插拔传输与随机 UART 丢包故障注入测试**：同上延后至 v2。 |

---

## 六、免侵入 SHM 诊断 CLI 需求（`REQ-CLI`，已随 SHM 归档）

| 编号 | 状态 | 目标版本 | 需求描述与验收标准 |
| :--- | :---: | :---: | :--- |
| **REQ-CLI-01** | `[~]` | 双后端扩展（归档） | 独立 `umx-cli` 可执行工具（支持 `list` / `info` / `hz` / `echo [--hex\|--ascii]` / `clean`）。已随跨进程 SHM 后端一并归档至 `archive/v0.2.1-shm`，将在后续双后端恢复阶段按新架构接入。 |

---

## 七、远期需求池（`REQ-FUTURE`，v0.2+ / 1.0）

- **`REQ-FUTURE-01` `[~]`**：双通道轻量 RPC（`Client` / `Server`，当前按要求暂缓）
- **`REQ-FUTURE-02` `[ ]`**：内置零依赖动态容器 `umx::Pod` / `Variant`（8B TLV + 紧凑类型签名，支撑参数服务与免头文件反射）
- **`REQ-FUTURE-03` `[ ]`**：超大载荷分片链表（Scatter-Gather Slice Chain）
- **`REQ-FUTURE-04` `[ ]`**：多输入 DAG 确定性激活调度
- **`REQ-FUTURE-05` `[ ]`**：轻量共享参数表（Blackboard）+ SHM 滚动黑匣子（Flight Recorder）+ 延迟直方图
- **`REQ-FUTURE-06` `[ ]`**：非 POSIX 原生 RTOS PAL 后端（如纯原生 `pal_freertos.cc`、`UMX_SINGLE_THREADED` 无锁退化开关）
- **`REQ-FUTURE-07` `[ ]`**：Relacy 弱内存序穷举并发模型校验（覆盖底层队列与 `ChannelWake`）
- **`REQ-FUTURE-08` `[~]`**：**`kZeroCopy` 大载荷租约零拷贝广播策略**（当前阶段暂不支持：后续统一对接 `zeroring::detail::ZeroCopyBroadcastCore` + `ChunkPoolCore`，面向大尺寸图像帧、音视频块、大块 FlatBuffers 提供引用计数池化租约 `SampleView`/`BytesView`，慢读者长时持有单块不阻塞发布者与快读者）

---

## 八、需求变更与补充记录（Changelog）

| 日期 | 变更内容 |
| :--- | :--- |
| 2026-12-02 | 初版建档：汇总 v0.1 已落地基线、补齐完整用户 API 使用需求（`REQ-API-01..13`）；记录 v0.2 顺序（Step 1 `Lifespan`+`OnGroupData` 已完成 -> `umx_link`+`umx_bridge` -> `umx-cli`；RPC 暂缓）。 |
| 2026-12-02 | 补充核心需求与必测场景：① 新增 `REQ-API-14`（Kafka 风格同话题混合 `kStrict`/`kBestEffort` 订阅者、`AtLeastOneConsumed` 策略与竞争消费者组）；② 新增 `REQ-API-15` & `REQ-CORE-06`（三层类型与序列化分级：平凡 POD / 可序列化 `vector`/`string` 等非平凡类型 / 含函数指针等不可序列化类型编译期限制为进程/RTOS 内消费）；③ 新增 `REQ-CORE-05` & `REQ-CORE-07`（吸收 `zeroring` 的 `LatestBuffer`/`ChunkPool` 大帧无阻塞零拷贝、`SpscByteRing` BipBuffer、单核 MCU `PauseOrYield`、`CondVar` 24h 分片与 `0 __atomic_*_8` 符号门禁）；④ 新增第四节 `REQ-SCENARIO-01..05`（进程内日志收集、指令+传感器混合可靠性、5 路并发 MIC 音频扇出、可变长视频流、定长大内存图像原始帧——要求全部落盘为常驻回归测试与示例）。 |
| 2026-12-02 | 补充 RTOS 省内存共享调度与 C++20 无栈协程需求：① 新增 `REQ-API-16`（分级 `AsyncDispatcher` 线程属性增强 + 独立零堆 `umx_wq` 工作队列组件与 `SubWorkItem` 适配层）；② 新增 `REQ-API-17`（可选 Header-Only C++20 无栈协程适配层 `<umx/coro.h>`，兼容 `-fno-exceptions` 与静态内存池）；③ 新增 `REQ-CORE-08`（RTOS 多 `EventLoop` 定向唤醒，消除全局 `AnyWakeHub` 惊群）。 |
| 2026-12-02 | 敲定序列化与 IDL 架构决策（`REQ-API-15` & `REQ-NFR-01`）：确认项目支持 C++17（`-fno-exceptions -fno-rtti`）；采用方案 1（四层架构 + 严格零宏）——不要求用户手写任何字段声明宏，利用 C++17 `std::is_aggregate` + 结构化绑定自动反射聚合结构体与深层递归拦截指针/函数指针；不自研私有 IDL，v0.2 优先内置 FlatBuffers 零拷贝适配器（`<umx/codec_flatbuffers.h>` + `TypedBytesView`），核心库 `libumx.a` 继续保持 C++14/C++17 双兼容与纯 C11 ABI。 |
| 2026-12-03 | **UMX v0.2 全量需求交付与 4 平台验证完成**（Step 1~7 全部落地并验收通过）：`Lifespan`+`OnGroupData`、底层加固+Kafka 风格同话题混合可靠度/消费组、Mode C `FramePool`+四层零宏序列化/`ObjectRing<T>`、5 大常驻业务场景回归测试与示例、`components/umx_link/`（COBS+CRC32C+ARQ+随机 UART 故障注入）、`components/umx_wq/`+定向多 `EventLoop` 唤醒、以及 `umx-cli` 诊断工具。 |
| 2026-12-09 | **进程内/RTOS 底层队列架构定稿**：① 将 `kZeroCopy` 大载荷租约零拷贝广播策略标记为暂缓支持（记录为 `REQ-FUTURE-08` 及 `REQ-CORE-05` `[~]`）；② 底层统一收敛至 `zeroring` 双核心（`kBestEffort` → `SlotPubSubRingCore` 定长+跨多槽变长；`kReliable` → `MpmcRingCore` 严格/混合订阅/多消费组/非平凡对象），移除 `umx` 内重复造轮子的队列实现；③ 确立 **Topic 级固定 QoS**（后续挂载不一致返回 `UMX_ERR_QOS_MISMATCH`）与 **默认 0B 裸载荷直传 + 按需紧凑元数据头**（仅在显式开启元数据、`Scope::kExportable` 或 `Lifespan` 时附加）。 |
| 2026-12-10 | **去 DDS 化公共 API 重构（Rust + iceoryx2 语义）**：① 将 DDS 风格命名重构为三档 `TopicMode::{kBroadcast, kStream, kQueue}`（含 2-slot 状态观察预设 `TopicConfig::Watch()`）、2 值 `OverflowMode::{kOverwrite, kBackpressure}` 与 `History::{kDefault, kNone, kLatest, kAll}`；② 发布/订阅动词统一为 `Loan()` / `Send()` 与 `TryRecv` / `TryRecvLatest` / `Recv`（同一订阅者每次读取可自由混用顺序与最新采样）；③ 按 `iceoryx2` 最小能力匹配原则放宽订阅端校验（`existing.topic_mode >= req.mode`，不因队列深度/History 差异拒绝），错误码收敛为 `UMX_ERR_MODE_MISMATCH`；④ 清理 SHM 遗留字段，并将内部头文件下沉至 `src/core/region.h` 与 `include/umx/detail/{channel_header,wake}.h`。 |
| 2026-12-12 | **PAL 新增 `WakeEvent`（ISR / 信号处理函数安全的合并式唤醒原语）与 Keil RTX5 后端**：`umx::pal::WakeEvent::Signal()` 可在线程 / RTOS 中断 / POSIX 信号处理函数中调用，无锁、不阻塞、不自旋，ISR 判断收敛在实现内部（POSIX `sem_post`、RTX5 `osSemaphoreRelease`）；新增 `pal_rtx5.cc`（`-DUMX_PAL_RTX5=1`，控制块内嵌零堆、对象懒创建）、独立测试 `pal_wake_test.cc`、`tests/rtos/run_rtx5_qemu.sh`（含真实 NVIC 中断唤醒用例）、Zephyr/NuttX 冒烟 16/16。 |
| 2026-12-12 | **订阅通知 / Waker / 派发者 v1 机制全面落地**：① 新增 `MpscEventRing`（仅 32-bit 原子、默认内联零堆、满环置 `rescan_all` 不阻塞）与 `NotifyHub`（每域一个、单槽无自旋 `DirectSlot` + 溢出转 Dispatcher、控制环 `ADD/REMOVE+ack` 零 UAF、边沿触发）；② 重写 `wake.cc`（零互斥锁/零自旋/SimClock 1ms 分片）与 `EventLoop`（移除 16 路等待上限）；③ 提供 C11/C++17 `<umx/waker.h>`、`<umx/waker_posix.h>`（Linux `eventfd` / POSIX `sem_t`）、`<umx/waker_rtos.h>`（RTX5 / Zephyr），以及 `DefaultNode()` / `umx_node_default()`、`WakerRegistration` 和 `DispatcherMode::{kLazy, kExplicitOnly, kExternal}`（确定性默认优先级不继承创建者、支持静态栈 zero-heap 与 Plan A 启动失败重试）；④ 补齐 Linux `SIGALRM`/`SIGUSR1` 与 Zephyr/NuttX/RTX5 Cortex-M3 真实中断 `Publish` 回归验证（17/17）。 |
| 2026-12-13 | **§8.4 统一用户 API 与六引擎拆分重构落地**：① 精简统一配置模型与跨语言宏定义：`TopicConfig{depth, flags}`、`BytesTopicConfig{bytes, flags, align}`，C11/C++17 `UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC`（3/4/5 参）/ `UMX_INIT` / `UMX_DECLARE_BYTES_TOPIC` / `UMX_DEFINE_BYTES_TOPIC`（2/3 参，默认 8 B 对齐）/ `UMX_ID`（支持常量/聚合体与回调 `UMX_INIT`，按 `Node` 懒初始化且零多余唤醒），新增 `Node::Get` / `umx::Get` / `umx_topic_get`；② 底层自动按主题特性路由至六类精简引擎（`SnapU32`、`SnapPod`、`SnapObj`、`SlotRing`、`MpmcRing`、`ObjRing`），`zeroring` 新增 `try_peek_latest_frame_raw`，统一 `umx_type_hash` 混合顺序并修复 `BuildEngineLayoutPlan` 静态 `MpmcRing` 竞技场 `alignof(std::max_align_t)` 对齐及 `WakerRegistration` 回调内自注销竞争与默认 `wake_on_add = false`；③ 全量验证通过：`zeroring_tests`（219/219）、主机 Release `ctest`（`umx_test` 152/152 + `umx_c_test`）及 7 个示例、ASan+UBSan `ctest`（2/2）、TSan `ctest` + 5 轮重复压测（0 告警）、Zephyr（18/18）/ Apache NuttX（18/18）/ Keil RTX5（`UMX_PAL_RTX5_ALL_PASS` + 18/18）Cortex-M3 QEMU 全通过（0 `__atomic_*_8`，实测 Cortex-M3 句柄 `meta=24B, pub=8B, sub=20B, snap_u32=40B, snap_pod=116B, slot4=285B`）。 |
| 2026-12-13 | **v0.1.0 发布准备、依赖锁定与轻量代码瘦身**：① 迁出 `channel_header.h` / `notify_ring.h` / `dispatcher.h` / `wake.h` 至 `src/core/`，私有化内部细节（`node.h` / `waker.h` / `umx_c.h` 零 `pal.h` / `zeroring` / OS 头泄漏），新增公共 `WaitItem` / `WaitAny`；② 发布并推送 `zeroring v0.1.3`，更新 `cmake/zeroring.cmake` 锁定至 `v0.1.3`，CMake 对齐 `VERSION 0.1.0`、`umx::` ALIAS 与 `find_package(umx CONFIG REQUIRED)` 打包消费验证；③ 移除不在 v0.1.0 计划中的 `components/umx_ev/`、`src/core/region.{h,cc}`、`include/umx/easy.h`、`src/core/easy_runtime.cc`、`components/umx_link/`、`spsc_byte_ring`、`codec_stl.h`、`codec_flatbuffers.h`、`OnGroupData` / `OnGroupRawData` 与 `dispatcher_stats()`，合并 `MpmcRingChannel` + `ObjRingChannel` 收敛为五引擎，统一 `Advertise`/`Subscribe`/`RegisterStatic` 重载，并通过 `detail::SubOps` 去重读路径与 `if constexpr` 精简 `EventLoop`，保留 `Codec<T>`、`RawSubscriber`、`ListTopics`、`Encoding`、`TopicInfo` 与 `umx::umx_wq` 以兼容 v2 零破坏演进；④ 新增全模式多路复用与回调示例 [examples/multiplex_and_callbacks_demo.cc](examples/multiplex_and_callbacks_demo.cc)，全主机编译与 Cortex-M3 Zephyr/NuttX/RTX5 QEMU 14/14 冒烟通过。 |
| 2026-12-13 | **Flash 与 RAM 深度瘦身 package（`zeroring` + `umx`）**：① **`zeroring` 与 Scheme X 侵入式 `GroupSlot`**：`ConsumerGroupTable::relocate_intrusive` / `MpmcRingCore::relocate_subscriber` 与去模板化 `ResolveAttachFn` + `final` 收口；`umx` 在 `SubscriberBase` 内联 `GroupSlot`（`sizeof(Subscriber) = 40 B` M3 / `64 B` x64），废除通道级 `static_reader_pool`、`MpmcReaderState` 与全局 pool 限制（`inline_groups[1]` 仅留 `g0` 地板；动态 MPMC 无读者上限，静态 `RegisterStatic` 受 `HazardPinTable::kInlinePinSlots = 4` 限制）；② **六引擎分体 `EngineOps` 与 Scheme 1 惰性通知解耦**：拆分 [src/core/engine_{snap_u32,snap_pod,snap_obj,slot_fixed,slot_bytes,mpmc_ring}.cc](file:///home/antigravity/shawnfeng0/umx/src/core/channel_backing.h) 通过 `umx_engine_*_ops` 登记入 `g_engines[6]`，惰性 `g_notify_ops` 与迁移 `Wait`/`Dispatcher` 实现使 `node.cc` 零 `<zeroring/...>`/`dispatcher.h`/`wake.h` 依赖，NuttX 极简轮询固件（`SnapU32` + `SlotFixed` + `--gc-sections`）实测 **81,173 B text / 16,260 B RAM**（100% 剔除 `NotifyHub`/`MpmcRingCore`/`EventLoop`）；③ **B1/A2 通知瘦身与所有权分离无竞争**：`UMX_NOTIFY_INLINE_SLOTS`（4/16，允许 `0`）与 `UMX_NOTIFY_EVENT_RING_CAP`（16/256）可配，打包 `TopicNotifySlot`（28 B M3 / 40 B x64），侵入式 `pending_add_` + 栈 `RemoveCmd` 废除 `CtrlRing`，`"default"` 域单例 `g_default_hub`（M3 520~792 B）支持 `ResetForReuse()` 与桌面 `atexit` 安全防护，所有权拆分 `WatcherNode` 三状态字节彻底消除 TSan 竞争，RTX5 切换 `-Os`；④ **全量复测**：`zeroring_tests` Release/ASan/TSan 220/220；UMX 主机 Release `ctest` + 9/9 示例 + `umx_bench`（`SlotRing` 0.106/0.111 µs、`MpmcRing` 0.250/0.353 µs）、ASan+UBSan+LSan、GCC TSan `--gtest_repeat=3`（0 告警）、`MinSizeRel` `libumx.a`（86,985 B text / 7,192 B bss）；Cortex-M3 QEMU Zephyr（**79,820 B Flash / 38,936 B RAM**）、NuttX（**137,953 B text / 27,736 B RAM**）、Keil RTX5（`-Os` **82,920 B text / 104,384 B RAM**，Flash 降 **-15,948 B / -16.1%**，6/6 PAL+ISR + 14/14 UMX 全过）。 |
