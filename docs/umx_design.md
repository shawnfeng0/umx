# UMX 架构设计文档（Design Baseline & Evolution Notes · v0.1+）

> [!NOTE]
> 本文档第 1–8.5 节完整保留了 UMX 从早期架构推演、跨进程演进到 v0.1.0（基线 `57913d3`）的设计推导与历史记录。
> **当前已落地的自包含 C11/C++17 内核重构权威设计与现状**，请以 [docs/designs/self_contained_core_redesign.md](designs/self_contained_core_redesign.md)、[ARCHITECTURE.md](../ARCHITECTURE.md) 与本文档新增的第 **8.6** 节为准。

> **UMX（µ Message eXchange）** 是面向嵌入式、RTOS 与机器人系统的轻量级通信框架，统一覆盖 **线程内（InProc / RTOS）** 与 **跨进程（SHM 归档预留）** 的 Pub/Sub、事件驱动调度。
>
> 首个全新发布版本为 **v0.1.0**（在 1.0 稳定版之前保持小步快跑、零历史包袱）。配套的产品与用户 API 需求追踪总表见 [docs/requirements.md](requirements.md)。

---

## 1. 核心目标与断舍离（从 uORB 的灵感出发，不再背负其历史包袱）

在 v0.1 从头构建时，在借鉴 PX4 uORB 设计思想的基础上，彻底卸下其历史包袱，只采用第一性原理下正确、极简的设计：

| 抛弃的旧设计 | 原因 | UMX v0.1 的新设计 |
| :--- | :--- | :--- |
| 全局单例 `DeviceMaster` + `UMX_DECLARE`/`DEFINE` 宏 + `instances[4]` 指针数组 | 将静态类型描述与进程内 `void*` 指针耦合，硬编码最多 4 实例，无法跨进程，测试间互相污染 | 显式 **`Node` / `Domain`** 对象；Topic 用**纯路径名**（如 `"/imu/0"`），支持多发布者与天然测试隔离 |
| Python2 时代 `.msg` + EmPy 代码生成器 | 强绑定构建系统、维护老旧、改动繁琐 | **内核零代码生成**：直接发送任意 `is_trivially_copyable && is_standard_layout` 的原生 C/C++ `struct`，编译期自动计算 `type_hash` |
| 进程内一套实现 + 跨进程外挂一套（两张皮） | 两套环、两套锁、两套状态机，语义易漂移 | **统一内存通道**：同一套无锁 `RingChannel` 算法，底层仅切换 `MemoryRegion`（`StaticRegion` / `HeapRegion` / `ShmRegion`） |
| 只能静默 `OverwriteOldest`，无 QoS | 无法区分高频流与关键事件，无法支撑可靠 RPC | 按通道显式配置 **QoS**：`OverflowPolicy`、`Durability`、`queue_depth` |
| `publish_once` / `copy_once` 未跟踪快捷 API | 引入 `has_untracked_*` 脏状态 | 统一使用明确的 **RAII 句柄**（`Publisher` / `Subscriber` / `Client` / `Server`） |
| 进程内起线程的 `tcp_topic_listener` | 侵入业务进程并引入后台线程 | SHM 模式下外部 CLI 直接只读 `mmap` 共享内存目录实现零侵入 `list` / `hz` / `echo` |

---

## 2. 不可违背的工程底线（RTOS + POSIX 双兼容）

1. **语言与编译约束**：
   - C++14、`-fno-exceptions -fno-rtti -Wall -Wextra` 零警告通过；
   - 核心库 **禁止使用 STL 动态容器与 `<chrono>` / `<iostream>`**（话题名用定长内联 `char[64]`，链表用侵入式链表，时间统一用 `uint64_t` 纳秒）。
2. **零隐式后台线程**：
   - `umx_ev`、`RingChannel`、`Node`、`EventLoop` 自身**不创建任何隐式线程**；
   - 支持单线程 `SpinOnce()` 嵌入裸机/RTOS 主循环；需要异步工作线程时由用户显式构造并 `Start()` `AsyncDispatcher`。
3. **两层严格隔离的平台适配策略（架构第 1 天立边界，原生 RTOS 后端按需后补）**：
   - **L2/L3 核心代码零 OS 头文件**（禁止 `#include <pthread.h>`、`<sys/mman.h>`、`<unistd.h>`、`<sys/file.h>`）。
   - **必选层 `components/umx_pal/` 或 `src/pal/`（5 个极简原语，零虚函数）**：`Mutex`、`CondVar`、`MonotonicTimeNs()`、`Allocator`、`ThreadYield()`。
     - `pal_posix.cc` **仅依赖 `<pthread.h>`、`<time.h>`、`<sched.h>`、`<stdlib.h>`**，一套源码直接通吃 **Linux、macOS、NuttX、Zephyr (`CONFIG_POSIX_API`)、RT-Thread POSIX**。
     - 未来需要纯原生 FreeRTOS 时，仅需新增一个 ~150 行 `pal_freertos.cc`，`umx_ev` 与 `umx` 同时点亮。
   - **可选层 `src/shm/`（受 CMake 选项 `UMX_ENABLE_SHM=ON/OFF` 控制）**：
     - 仅在具备 MMU 的 POSIX 系统（Linux / macOS）开启，封装 `mmap` / `flock` / `fallocate` / `futex` / `os_sync_wait_on_address`；
     - MCU / RTOS 关闭 `UMX_ENABLE_SHM=OFF` 即可零依赖编译。
4. **`pal_posix` 通吃 5 平台必须守住的 4 条规则**：
   - 显式 `pthread_mutex_init` / `pthread_cond_init` 与 `destroy`（不依赖 `PTHREAD_MUTEX_INITIALIZER`，兼容 Zephyr 句柄式 pthread 实现）；
   - 条件变量超时时钟源隔离：Linux / NuttX / Zephyr 用 `pthread_condattr_setclock(CLOCK_MONOTONIC)`，macOS 用 `pthread_cond_timedwait_relative_np()`；
   - 仅用标准 `CLOCK_MONOTONIC`（不用 `CLOCK_MONOTONIC_RAW`）；
   - 显式 `#include <sched.h>` 调用 `sched_yield()`。

---

## 3. 四层整体架构蓝图

```text
+-------------------------------------------------------------------+
| L3+: 极简便捷层（可选懒初始化 Facade，按需启用）                    |
|      umx::Publish(topic, msg) · umx::Read(topic, msg)             |
|      auto guard = umx::Subscribe<T>(topic, cb) (懒启动后台监听)    |
+-------------------------------------------------------------------+
| L3: 通信模式层（强类型 C++14 + 纯 C 稳定 ABI）                      |
|     Node · Publisher<T> / Subscriber<T> (定长结构)                 |
|     BytesPublisher / BytesSubscriber (大/变长图像、音视频零拷贝)   |
|     Raw 字节透明读写接口 (支撑免类型的跨链路 Bridge / CLI)          |
|     Client / Server (RPC) · EventLoop (0 线程) · AsyncDispatcher  |
+-------------------------------------------------------------------+
| L2: 统一无锁通道层（进程内 & 跨进程 100% 同代码）                    |
|     Immutable Header (magic/ver/caps/mode/type_hash/qos/layout)   |
|     Dynamic Hot Header (独立缓存行: write_gen/epoch/bell/waiters)  |
|     Mode A — InlineRing:   SeqLock + SampleHeader + 定长 T         |
|     Mode B — ZeroCopyRing: 64B 描述符环 + 连续无空洞环形 ByteArena  |
|                            (Shrink-on-Send + refcount + HeldTable) |
+-------------------------------------------------------------------+
| L1: 平台内存、唤醒与存活原语（极薄可替换层）                         |
|     PAL (必选):    Mutex / CondVar / Clock / Allocator / Yield    |
|     Region:       StaticRegion | HeapRegion | ShmRegion (可选)    |
|     Wake (IPC):   SHM Bell + 睡眠标志合并唤醒 (futex / os_sync)   |
|     Alive (IPC):  无 Daemon flock 存活探测与孤儿自愈                |
+-------------------------------------------------------------------+
| L0: 通用事件底座 umx_ev（独立零依赖，基于 PAL）                     |
+-------------------------------------------------------------------+
```

---

## 4. 从知名开源与自研中间件吸收的核心优秀设计

综合源码与规范调研（`iceoryx2`、`keel`、`rmw_axon`、`eCAL`、`zenoh`、`zenoh-pico`、`rmw_zenoh`、`cloudwego/shmipc-spec`、`PipeWire`、`D-Bus / GVariant` 以及本地 `zeroring`、`ulog`），以下设计确立为 UMX 演进基线：

### 4.1 SHM 数据面与无 Daemon 生命周期（v0.1 落地）
- **具名文件 + `mmap(MAP_SHARED)` 替代 `shm_open`**（兼容 macOS 与 Linux）：
  - Linux 放 `/dev/shm/umx/<domain>/<topic>.shm`（`tmpfs` 零磁盘 IO）；macOS 放 `/tmp/umx/<domain>/<topic>.shm`。避开 macOS `shm_open` 31 字节名长限制、不支持子目录与不支持 `flock` 的硬伤。
- **SHM 内一律采用相对基址偏移（Zero Raw Pointers）**（借鉴 `cloudwego/shmipc-spec`）：杜绝进程间虚拟地址不一致问题。
- **控制面与数据面彻底隔离**（借鉴 `PipeWire` & `eCAL`）：初始化/校验/自愈走慢路径 `flock(LOCK_EX)`，数据热路径 100% 无控制锁、零堆分配。
- **物理页预分配防 `SIGBUS`**（借鉴 `rmw_axon`）：Linux 用 `posix_fallocate`，macOS 用 `fcntl(F_PREALLOCATE)` + `ftruncate`，空间耗尽返回干净的 `UMX_ERR_NO_MEM`。
- **无 Daemon 崩溃探测与自愈**（借鉴 `iceoryx2`）：存活端点持有共享锁 `flock(LOCK_SH)`，崩溃（含 `SIGKILL`）后内核瞬时释放；新打开者通过 `flock(LOCK_EX | LOCK_NB)` 探测全员离线并安全重建陈旧 SHM；配合 `epoch` 跳过旧代残留数据。

### 4.2 静态契约与动态热状态分离（v0.1 落地，借鉴 `iceoryx2` / `shmipc-spec` / `rmw_zenoh` / `zeroring`）
- **Immutable Contract Header**：`magic`、`protocol_version`、`capability_flags`、`encoding`（`RawPod` / `RawBytes` / `FlatBuffers` / `Protobuf` / `UmxPod`）、`scope`、`type_hash`（基于字段/大小/对齐）、`payload_size`、`queue_depth`、`overflow_policy`、`durability`。首创者定死，后续 `open_or_create` 严格校验一致，不匹配立刻返回 `UMX_ERR_TYPE_MISMATCH` / `UMX_ERR_QOS_MISMATCH`。
- **Dynamic Hot Header（128B 缓存行隔离）**：兼顾 Apple Silicon (`128B` Cache Line) 与 x86/ARM (`64B` Cache Line) 零伪共享，存放 `write_gen`、`epoch`、`bell`、`waiters`、`last_publish_ns`、`active_pubs`、`active_subs`（发布端可通过 `SubscriberCount()` 实现无订阅者暂停编码/采集的按需省电）。
- **乱序启停与崩溃无缝重连（Order-Independent Startup & Seamless Reconnect）**：订阅者可先于发布者启动并 `open_or_create` 等待；发布者崩溃重启时递增 `epoch`，已有订阅者无需重建句柄即可自动切入新 `epoch` 继续接收。

### 4.3 双模式载荷数据面与内置信封 `SampleHeader`（v0.1 落地，借鉴 `zeroring` / `keel` / `iceoryx2` / `rmw_axon`）
- **内置随路信封 `SampleHeader`（32B）**：业务数据不再强制手写 `timestamp`，每条消息自动携带 `seq`、`published_ns`、`stamp_ns`、`source_id`、`payload_len`、`flags`。
- **Mode A：`InlineRing`（定长小消息，如 IMU / 位姿 / 控制指令）**：
  - 槽内直存 `[SeqLock][SampleHeader][T]`，读端 100% 无锁拷贝，零引用计数开销，最适合高频控制与 MCU/RTOS。
- **Mode B：`ZeroCopyRing` + 连续无空洞环形 `ByteArena`（大数据 & 变长流，如 RAW 图像、H.264/H.265 IDR/P 帧、PCM/AAC 音频、Protobuf/FlatBuffers）**：
  - **连续按需切分零空洞 + 原地编码自动缩容（Shrink-on-Send）**（演进自 `zeroring::MpmcVarSlotRing`）：不划死固定块档位，所有变长/大帧在 `2^K` 连续环形字节池内按实际粒度紧挨分配；当写端先 `LoanBytes(max_cap)` 原地编码再 `Send(actual_len)` 时，若无后续并发写者抢占，单次 CAS 直接回退 `arena_head` 退还尾部余量，彻底消除固定分块造成的内存空洞；池尾不足时自动绕回 `offset = 0` 保证单段连续指针；
  - **1 写 N 读真零拷贝**（借鉴 `keel` & `iceoryx2`）：描述符环仅传递 64B 描述符 `(payload_offset, capacity, actual_len, claimed_granules)`，多个消费者直接通过只读 RAII `SampleView` 共享同一段 SHM 物理内存，析构递减 `lease_state` 引用计数并按 FIFO 批量推进 `arena_tail`；
  - **崩溃不泄漏**：每个描述符带 32-bit `(gen16 << 16) | (ring_bit | active_readers)`，每端点在 `HeldTable` 独立缓存行登记当前持有的租约与 `owner_id`；若某消费进程被 `SIGKILL`，存活端自动探测死亡并回收残留租约与背压游标，防止单帧永久卡死 `arena_tail`；
  - **覆写安全**：`OverwriteOldest` 淘汰旧帧时仅摘除无活跃读者的描述符，正在被 `SampleView` 读取的物理字节区间绝不会被写端覆写撕裂（消费者遵循流式“用完即释放 `SampleView`”原则）。

### 4.4 消息可靠性、丢弃与背压策略（v0.1 落地，借鉴 `iceoryx2` / `keel` / `zenoh`）
- **Pub/Sub 高频流（默认）**：`OverflowPolicy::kOverwriteOldest` — 永不阻塞发布者，订阅端零开销精确累计 `dropped_count`。
- **Pub/Sub 关键事件**：`OverflowPolicy::kRejectNew` — 队列满时返回 `UMX_ERR_FULL`，绝不静默覆盖未消费关键指令；配合 `Durability::kTransientLocal` 支持晚加入订阅者拿到最新状态。
- **RPC 4 条铁律**（基于 `/@rpc/<name>/req` + `/@rpc/<name>/rep` 双内部通道）：
  1. 宁可 Fail-Fast 拒绝新请求（`UMX_ERR_BUSY`），绝不静默覆写排队中的旧请求；
  2. 每条请求携带 `req_id` + `deadline_ns`，服务端发现已过期直接丢弃不执行（防过载雪崩与过期控制指令误执行）；
  3. 响应严格按 `req_id` 匹配，客户端超时或取消后迟到响应静默丢弃；
  4. 底层保持 At-Most-Once 清晰语义，不对非幂等 RPC 做隐式自动重试。

### 4.5 跨进程唤醒、底层并发优化与三合一事件循环（v0.1 落地，借鉴 `keel` / `zeroring` / `ulog` / `iceoryx2`）
- **Vyukov `Eventcount` 零 RMW 通知快路径**（借鉴 `zeroring`）：写端发布后经内存屏障先做 `waiters.load(relaxed) == 0` 快路径判断，无人休眠时**零原子 RMW、不污染缓存行、0 syscall**；仅当存在休眠等待者时才递增 Bell 并调用 Linux `futex` / macOS `os_sync_wait_on_address` 唤醒，统一桥接到 `umx_ev`。
- **微架构级队列与退避优化**（借鉴 `zeroring` & `ulog`）：
  - `umx_pal` 提供跨架构 `CpuRelax()`（ARM `yield` / x86 `pause`）与可注入虚拟时钟钩子 **`SetClockHook()`**（支撑离线回放、10x 加速锁步仿真与毫秒级确定性超时单测）；
  - 自旋退避采用 `(spins & 31) == 0` 周期检查 deadline，消除自旋热路径上的 `clock_gettime()` 开销，并避免超核数过度 `yield()`；
  - `RejectNew` 满队列检查缓存本地对端水位（`cached_tail`）+ Early Capacity Precheck；`Loan` 放弃提交采用最高位 `DISCARDED` 标记无痛跳过。
- **三合一 `EventLoop` / `WaitSet` 语义**（升级自现有 `umx_ev`）：
  - `OnData(sub, cb)`（Notification：数据到达触发）
  - `OnDataWithDeadline(sub, deadline_ns, cb, on_timeout)`（Deadline：数据到达或超时断流看门狗触发）
  - `AddPeriodic(period_ns, cb)`（Interval：绝对时间相位对齐周期定时器，防累计漂移）

### 4.6 命名空间、契约声明、多发布者与跨物理链路预留

- **结构体与话题契约解耦（零代码生成器）**：
  - 业务数据结构使用原生 C/C++ `trivially_copyable && standard_layout` `struct`，与话题名、QoS 完全解耦；
  - 正式项目可在公共头文件中用 **`constexpr umx::Topic<T>`** 集中汇总话题契约（路径 + 类型 + 默认 QoS + 作用域），兼得 PX4 式的全局总览、编译期防拼错与零构建脚本；模块私有话题也可直接传路径字符串 + 原生 `struct` 即写即用；
  - `type_hash` 默认在编译期结合 `sizeof(T)` + `alignof(T)` + 规范化类型名自动生成，同时支持 SFINAE 自动识别可选 `kSchemaVersion` / `kFields` 实现强契约校验。
- **两类多发布者场景的正交覆盖**：
  - **多物理实体同类数据（多电机、多温度传感器、多冗余 IMU）**：使用 **`constexpr umx::TopicGroup<T>`**（如 `kImu[0..N]`、`kTemp["cpu"]`、`kTemp["battery"]`），底层为每个实体分配物理独立子路径通道（零硬编码上限、不抢编号、独立快照、独立丢帧计数、独立 `Deadline` 看门狗、SPMC 零写竞争）；配合 `ListTopics(prefix)` 与整组汇聚订阅；
  - **多来源汇总事件流（系统告警、全机日志、RPC 请求入口）**：单 Topic 支持无锁 MPMC（Disruptor 式 `fetch_add` 预订，零跨进程写锁防 `SIGKILL` 死锁），通过 `SampleHeader::source_id` 精确区分来源。
- **跨设备职责边界（`Scope` + `Bridge Mount/Remap`）**：
  - **发布方只定“权限上限（`Scope`）”**：`kProcess`（仅进程内）、`kMachine`（默认，仅本机 SHM，严禁外泄）、`kExportable`（允许被外部 Bridge 导出）；
  - **`Bridge` 负责“路由、限频与挂载改名（`mount / remap`）”**：如 TWS 左右耳跑 100% 相同业务代码，各自发 `/battery/status (kExportable)`，对端入口 Bridge 统一按前缀自动挂载到 `/peer/battery/status`（支持对称全局话题如 `/audio/anc_mode` 例外直落），彻底消除多端视角耦合与回环风暴。
- **保留命名空间与多环境隔离**（借鉴 `zenoh`）：
  - 业务话题 `/sensor/imu`；框架保留前缀 `/@sys/...`（监控/自省）与 `/@rpc/<service>/req|rep`（RPC 通道）；
  - 支持 `UMX_DOMAIN` 与 `UMX_SHM_DIR` 环境变量隔离，以及可配置文件权限（默认 `0600`，可配 `0660`/`0666`）。
- **跨进程 ABI、64B 对齐与零信任边界检查（Zero-Trust SHM Bounds Check）**：
  - SHM 共享结构一律使用定宽整型（`uint32_t`/`uint64_t`，禁止 `size_t`/`long`/`bool`）+ `static_assert(sizeof/offsetof)`；
  - `ZeroCopyRing` 的 `ByteArena` 默认支持 **64 字节对齐**载荷起始地址（适配 Cache Line、NEON/AVX SIMD 与 FFmpeg/DMA，MCU 可配 8B 对齐）；
  - SHM 热路径 100% 禁止可死锁跨进程锁，且**核心无锁原子变量一律限制在 32-bit（`std::atomic<uint32_t>` / 指针原子，禁止 `std::atomic<uint64_t>`）**，确保在无 64 位原子指令的 32-bit ARMv7-M（Cortex-M3）与 RISC-V MCU 上原生单指令无锁运行（`ZeroCopyRing` 采用自适应粒度将 `(head_granule_19b << 13) | prod_seq_13b` 打包进单个 32-bit 原子 CAS）；
  - **读端绝不盲信 SHM 中的偏移与长度**：每次读取 `actual_len`、`payload_offset`、`capacity`、`slot_idx` 均做 O(1) 边界校验，非法值直接返回 `UMX_ERR_CORRUPTED`，防止单进程写坏内存引发全机连锁 `SIGSEGV`。
- **跨系统消息序列化分层策略（核心零重型依赖 + 可插拔 `Codec`）**：
  - **层级 1 — 同字节序 Wire-Safe POD 直传（覆盖 95% ARM MCU ↔ ARM64 Linux ↔ x86_64 实时控制流）**：遵守“定宽基础类型 + 无隐式空洞（`sizeof(T) == 字段总和`）+ 小端序”，本地与跨物理链路均 **0 编解码开销**直传；`SampleHeader::flags` 预留字节序标记位应对极端异构端序；
  - **层级 2 — 可插拔 `Codec<T>` 特征层（面向跨版本演进、变长字符串/数组、App/云端异构语言）**：核心库不绑死 Protobuf/FlatBuffers，仅在 Immutable Header 预留 1B `encoding` 标识，并在 `BytesPublisher`（`Loan` 原地直编进 SHM，少一次中间拷贝）/ `SampleView`（FlatBuffers 可直接零拷贝读取）之上提供极薄 `Codec` 模板对接 **Nanopb / FlatBuffers / Protobuf / MessagePack**；
  - **层级 3 — 内置零依赖轻量 `umx::Pod`（v0.3+）**：面向不想引入第三方 IDL 的嵌入式动态参数与免头文件反射。
- **优雅退出、媒体关键帧与跨物理链路口子**：
  - 跨进程等待显式响应 `EINTR` 与 `umx_ev_loopbreak()`，保证 `SIGINT`/`SIGTERM` 随时可优雅退出；
  - `SampleHeader::flags` 预留 `UMX_FLAG_KEYFRAME`、`UMX_FLAG_EOS`、`UMX_FLAG_REMOTE`，`stamp_ns` 原生承载 PTS；
  - L2/L3 提供类型擦除的 **Raw 字节读写接口**，使外部 `Bridge`（串口 UART / SPI / TCP / UDP）无需业务头文件即可转发任意 Topic，配合 `UMX_FLAG_REMOTE` 与 `source_id` 防回环。
- **纯 C 稳定 ABI + 薄 C++14 封装 + 按需极简层**：
  - 核心全量提供纯 C ABI；C++14 无异常句柄自带 `explicit operator bool()` + `error()`；
  - 严格区分可恢复状态（`EMPTY`/`FULL`/`TIMEOUT`/`BUSY`）与硬契约错误（`TYPE_MISMATCH`/`QOS_MISMATCH`/`VERSION_MISMATCH`/`CORRUPTED`）；库内零私自 `printf`，仅提供可选 Log Hook 回调（默认静默）；
  - 可选懒初始化便捷层（`umx::Publish` / `umx::Read` / `umx::Subscribe` 返回 RAII `SubscriptionGuard`），不调用时零全局状态、零后台线程。

---

## 5. 分期优先级规划（v0.1 必做 vs v0.2 扩展 vs v0.3+ 远期）

> **切分原则**：所有影响底层内存布局与 ABI 的字段（`SampleHeader`、`Scope`、`protocol_version`、`capability_flags`、64B 对齐、Raw 接口、PAL 边界）在 **v0.1 一次性定死**，保证后续扩展零返工、零破坏。

### 第一期：v0.1（MVP 必做，跑通核心闭环）
1. **Step 1 — 清理旧包袱 + `umx_pal`（`pal_posix` 通吃 5 平台）+ `umx_ev` 收口到 PAL**（+ macOS / Linux + QEMU Zephyr / NuttX 早期底座验证）
2. **Step 2 — 内存段抽象 `MemoryRegion`**（`StaticRegion` / `HeapRegion` / `ShmRegion`：`flock` 防竞态 + `fallocate`/`F_PREALLOCATE` 防 `SIGBUS` + `UMX_DOMAIN`/`UMX_SHM_DIR` + `fork()` 跨进程测试）
3. **Step 3a — 定长无锁通道 `InlineRing`**（Immutable/Dynamic Header 分离 + 32B `SampleHeader` + `type_hash` + `Scope` + `OverwriteOldest`/`RejectNew` + `TransientLocal`/`Volatile` + `dropped_count` + 无锁 MPMC `fetch_add`）
4. **Step 3b — 大/变长零拷贝通道 `ZeroCopyRing` + 连续无空洞环形 `ByteArena`**（64B 对齐 + 单 32-bit 原子 CAS + 原地编码 Shrink-on-Send + `refcount`/`HeldTable` + 1 写 N 读真零拷贝跨进程测试）
5. **Step 4 — 跨进程唤醒与崩溃自愈**（SHM Bell + `waiter_count` + Linux `futex` / macOS `os_sync` + `EINTR` 优雅退出 + `flock` 无 Daemon 探测 + `SIGKILL` 自动归还 `HeldTable` 持有块）
6. **Step 5 — L3/L3+ 顶层 API**（`Node` / `Topic<T>` / `TopicGroup<T>` + `ListTopics` / `Publisher<T>` / `Subscriber<T>` / `BytesPublisher` / `BytesSubscriber` / Raw 字节接口 / 三合一 `EventLoop` / `AsyncDispatcher` + 纯 C 稳定 ABI + 懒初始化单行 `Publish`/`Read`/`Subscribe`）

### 第二期：v0.2（基于 v0.1 零破坏增量扩展）
- **双通道轻量 RPC（`Client` / `Server`）**：基于 `/@rpc/<service>/req|rep`，`req_id` + `deadline_ns` 过期丢弃 + 满队列 Fail-Fast + 进程内/跨进程透明；
- **动态整组热汇聚订阅（`EventLoop::OnGroupData`）**：留待 v0.1.0 之后增量引入；
- **跨物理链路桥接库 `umx_link` / `umx_bridge`**：串口 UART / SPI / TCP / UDP（留待 v0.1.0 之后增量引入，复用保留的 `RawSubscriber` / `ListTopics` / `Encoding` 接口）；
- **免侵入 SHM 诊断 CLI**：`umx list` / `umx hz` / `umx echo`（只读 mmap SHM 目录）。

### 第三期：v0.3+ / 1.0（进阶演进）
- **轻量无堆分配动态容器 `umx::Pod` / `Variant`**（融合 `PipeWire spa_pod` 8B TLV 头 + `D-Bus / GVariant` 紧凑类型签名），支撑参数服务、动态 RPC 与免头文件 CLI 反射；
- **超大载荷分片链表（Scatter-Gather Slice Chain）**（借鉴 `shmipc-spec`）；
- **多输入 DAG 确定性激活调度**（借鉴 `PipeWire` 共享 `Activation pending` 计数器）；
- **轻量共享参数表（Blackboard）** 与 **SHM 滚动黑匣子（Flight Recorder）+ 272 桶延迟直方图**（借鉴 `iceoryx2` & `keel`）；
- **非 POSIX 原生 RTOS PAL 后端**（如纯原生 `pal_freertos.cc`、`UMX_SINGLE_THREADED` 无锁退化开关）。

---

## 6. 跨平台自动化验证矩阵

所有核心提交均在以下 4 平台验证矩阵下持续回归（Linux / Zephyr / NuttX 均托管在 `linux-dev` Lima VM 中，零硬件依赖、不污染 macOS 宿主机）：

| 平台 | 运行环境 | `UMX_ENABLE_SHM` | 验证重点 |
| :--- | :--- | :---: | :--- |
| **macOS (`arm64`)** | 宿主机原生（Clang ASan + TSan） | `ON` | 全量单测、SHM `F_PREALLOCATE`、`os_sync_wait_on_address`、跨进程 `fork` / `SIGKILL` |
| **Linux (`aarch64`)** | `linux-dev` Lima VM（Clang/GCC ASan + TSan） | `ON` | 全量单测、`/dev/shm` `posix_fallocate` 防 `SIGBUS`、`futex` 唤醒、跨进程 `fork` / `SIGKILL` |
| **Zephyr RTOS** | `linux-dev` + `qemu_cortex_m3`（ARM 交叉编译 + `CONFIG_POSIX_API=y`） | `OFF` | 验证 `umx_pal` / `umx_ev` / `InlineRing` / `ZeroCopyRing`（进程内）在真实 MCU + Zephyr POSIX 下的零异常/零 RTTI/低内存运行 |
| **NuttX RTOS** | `linux-dev` + `qemu-armv7a` / `rv-virt`（交叉编译 + 原生 POSIX） | `OFF` | 验证 `umx_pal` / `umx_ev` / `umx` 在 NuttX 原生 POSIX 调度器与时钟下的完整行为 |

### 硬性非功能验收红线（Budget & Redlines）
- **零外部运行时依赖**：核心库 0 第三方库依赖（POSIX 下仅链接系统 `pthread`）；
- **MCU 裁剪体积预算**：纯进程内静态核心代码段 `.text` **< 20 KB**，数据面热路径 **0 字节堆分配**；
- **端到端延迟预算**：进程内小消息读写 **< 1 µs**；远期跨进程 SHM 唤醒 **< 10 µs**（忙时/自旋 **< 1 µs**）。

---

## 7. 嵌入式极致体积下保留 C++ 模板的 5 条铁律（Thin Typed Shell + Type-Erased Core）

为在 ARM Cortex-M 等资源受限 MCU 上同时实现 **极小 Flash/RAM 占用** 与 **C++ 编译期强类型安全**，所有模板组件必须严格遵守以下 5 条铁律：

1. **基类承载一切实现，模板只做强类型薄壳（Hoisting）**：
   - 所有锁、环形索引、侵入式链表、阻塞等待、生命周期与状态机必须沉入**非模板 `.cc` 核心**（仅操作 `void*` + `size_t`）。
   - `Publisher<T>`、`Subscriber<T>`、`Topic<T>` 等模板类只保留 `static_assert` 校验与 1–2 行 `inline` 类型强转转发，使每新增 1 种消息类型 `T` 的 Flash 增量趋近于 **0 B**。
2. **非类型模板参数只用于静态存储声明，绝不污染核心算法**：
   - 如 `Depth`、`Capacity` 等编译期整数参数仅用于声明静态数组大小（例如 `alignas(T) uint8_t buf[sizeof(T) * Depth]`）并写入 Flash 常量描述符；核心队列算法永远从描述符读取尺寸，禁止按 `(T, Depth)` 组合复制多份机器码。
3. **热路径与回调零虚函数、零 SBO `Callback`、零捕获 Lambda 模板膨胀**：
   - MCU 回调与调度适配器统一采用 **函数指针 + `void* ctx`**（8 字节），需要 C++ 书写体验时优先使用可隐式退化为函数指针的**无捕获 Lambda**。
   - 禁止为每种消息类型 `T` 单独实例化大块跳板函数（如 `RunTrampoline<T>`）；排空循环统一下沉至非模板基类。
4. **编译期常量零 `.rodata` 残留 + 符号门禁**：
   - `TypeHash<T>()`、`IsWireSafePod<T>` 等必须完全 `constexpr` 折叠为立即数，严禁将 `__PRETTY_FUNCTION__` 或类型名字符串残留进 `.rodata`。
   - 交叉编译 CI 门禁强制检查：**0 `__atomic_*_8`**、**0 `__cxa_guard_*`**、**0 类型名 `.rodata` 泄漏**。
5. **编译器与链接器选项锁死**：
   - 嵌入式目标统一使用 `-Os -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit -ffunction-sections -fdata-sections -Wl,--gc-sections`（使用 `lld` 时可叠加 `-Wl,--icf=safe` 折叠相同薄壳）。

---

## 8. 阶段演进策略：暂时移除多进程 SHM，聚焦进程内极致优化（含未来 SHM 扩展约束）

### 8.1 阶段决策与历史归档
- **Git 归档标签**：`archive/v0.2.1-shm`（完整保留移除前的跨进程 `ShmRegion`、基于 `zeroring v0.1.2` SHM 引擎的传输适配、POSIX `futex`/`os_sync` 跨进程唤醒、`umx-cli` 及 `fork`/`SIGKILL` 回归测试）。
- **当前阶段目标**：暂时删除与多进程强耦合的 SHM 实现代码，卸下跨进程二进制布局税（128 B 缓存行头、2× 乒乓槽、40 B 每槽 `writer_pid`/`epoch` 信封、固定上限 `ConsumerTable`），集中精力把 **Linux 单进程 & RTOS（NuttX / Zephyr / Keil RTX5）** 的进程内实现做到空间、内存、延迟与无订阅者上限的极致。
- **双后端长期演进方向**：未来恢复跨进程能力时，**不拆库、不强行共用同一块底层内存布局**，而是保持「一套上层 API + 进程内紧凑后端（`Scope::kProcess`）+ 跨进程 SHM 后端（`Scope::kMachine`）」的双传输后端架构。

### 8.2 面向未来多进程 SHM 扩展的接口保留约束
在优化进程内实现期间，所有对外 API 与核心概念必须守住以下边界，确保后续重新接入 SHM 后端时**业务代码零破坏、零返工**：

1. **保留 `Scope` 作用域边界**：当前暴露 `Scope::{ kProcess, kExportable }`（未来恢复跨进程后端时无损扩展 `Scope::kShared` / `kMachine`），不把进程内指针假设泄漏到契约接口中。
2. **坚持 Wire-Safe POD 与编译期 `TypeHash<T>` 约束**：`Topic<T>` / `Publisher<T>` / `Subscriber<T>` 继续要求 `IsWireSafePod<T>`（无指针、无虚表、标准布局），不可序列化的非平凡 C++ 对象严格隔离在 `LocalTopic<T>` / `ObjectRing<T>`（锁死 `Scope::kProcess`）。
3. **句柄语义与所有权隔离（零裸指针越界）**：读端接口继续以值拷贝（`TryRecv(T*)` / `TryRecvLatest(T*)`）或 RAII 租约视图（`BytesView`）暴露数据，不向用户泄露内部环形缓冲区裸指针或直接暴露全局链表指针，确保未来无缝切换为 SHM 偏移量寻址。
4. **保持 `RegionView` / 静态外部内存抽象与 32-bit 原子基线**：通道初始化继续接受连续内存视图（`RegionView` / `StaticRegion` / `HeapRegion`）抽象，热路径原子变量继续坚持 32-bit lock-free，方便未来接入 `ShmRegion` 与异构多核共享 SRAM。
5. **保持 L2/L3 零 OS 头文件与 Raw 字节接口**：所有线程/同步/时钟继续严格经由 `umx_pal`，保留 `RawSubscriber` / `ListTopics` / `Encoding` / `TopicInfo` 支撑未来 `umx_link` 跨链路桥接与跨进程观测。

### 8.3 进程内/RTOS 底层队列收敛与去 DDS 化极简 API 定稿（融合 Rust `tokio`/`crossbeam` + `iceoryx2`）

在 `zeroring` 完成非模板擦除内核化、无内置通知（统一 `NotifyHooks`）及极限 RAM 裁剪后，`umx` 彻底抛弃臃肿重叠的 DDS 术语（`QoS`、`Reliability`、`Durability`、`RetentionPolicy`、`ConsumePolicy`、`Take`），统一收敛至以下正交模型：

1. **话题配置 `TopicConfig` / `BytesTopicConfig` 与 3 档 `TopicMode`**：
   - **`TopicMode::kBroadcast`（默认，无锁覆盖广播环）** → 映射至 **`zeroring::detail::SlotPubSubRingCore`**：
     - 对标 `tokio::sync::broadcast` 与 `iceoryx2` 默认 `safe_overflow = true`；
     - 覆盖定长 `Topic<T>` 与跨多槽变长 `BytesTopic`（`ver[N] + data[N*G]` 分离），100% 无锁、零自旋、无限发布者并发与零注册无限订阅者（Cortex-M 控制块仅 **20 B**）；
     - 提供 `TopicConfig::Watch()` 2 槽最新状态预设（独立键值共享黑板 `Blackboard` 作为一等公民模式单独设计实现）。
   - **`TopicMode::kStream`（多游标数据流）** → 映射至 **`zeroring::detail::MpmcRingCore`（`kDropOldest`）**：
     - 支持同一话题下**覆盖游标（`kOverwrite`）与反压游标（`kBackpressure`）混合共存**、Kafka 多 `group_id` 竞争消费组，以及 `BytesView` 零拷贝 Pin 驻留。
   - **`TopicMode::kQueue`（有界无损队列）** → 映射至 **`zeroring::detail::MpmcRingCore`（`kWaitAllReaders` + `g0` 零读者地板）**：
     - 对标 `crossbeam::channel::bounded`：哪怕 **0 个订阅者在线时先发消息也完整留存不丢首包**，环满时立即向发布端返回 `UMX_ERR_FULL` 反压，所有订阅者/消费组天然无损消费并释放队列空间。
   - **远期大载荷引用计数零拷贝广播**：暂不支持（见 `docs/requirements.md` `REQ-FUTURE-08`，后续对接 `zeroring::ZeroCopyBroadcastCore` + `ChunkPoolCore`）。
2. **订阅端 2 值慢读者策略 `OverflowMode`（`iceoryx2` 物理机制风格，零 `kAuto`）**：
   - **`OverflowMode::kOverwrite`（默认）**：不向通道施加额外反压；在 `kBroadcast`/`kStream` 上慢了可覆盖旧数据（累计 `dropped_count()`），在 `kQueue` 上跟随队列天然无损消费。
   - **`OverflowMode::kBackpressure`**：保护未读游标不被覆盖，环满时反压发布者返回 `UMX_ERR_FULL`（在 `kStream`/`kQueue` 上生效；若绑到不支持反压的 `kBroadcast` 话题则返回 `UMX_ERR_MODE_MISMATCH`）。
3. **订阅初始历史 `History`（`iceoryx2` `history_size` 风格，零歧义）**：
   - **`History::kDefault`**：继承话题默认（`kBroadcast` / `kStream` 默认 `kLatest`，`kQueue` 默认 `kAll`）；
   - **`History::kNone`**：0 条历史（仅接收订阅后新发布的数据）；
   - **`History::kLatest`**：最新 1 条历史（订阅立即可读当前最新值）；
   - **`History::kAll`**：环内当前留存的全部历史。
4. **Rust / `iceoryx2` 风格借用与接收动词（读最新下沉至读取函数）**：
   - 发布端：`Publish(...)` + 零拷贝借用 **`Loan()` / `Loan(size)`** → `loan.Send(...)` / `loan.Discard()`；
   - 订阅端：**`TryRecv`**（按游标顺序非阻塞接收）、**`TryRecvLatest`**（跳过旧积压直接非阻塞接收最新一条，同一订阅者可随时混用）、**`Recv(timeout_ns)`**（阻塞等待接收）。
5. **最小能力下限匹配规则与公共头文件收口**：
   - 借鉴 `iceoryx2::open_or_create`：创建者按 `TopicConfig` 定死底层通道；后续 `Subscribe` 挂载已存在话题时，仅校验**类型安全（`PayloadKind` / `type_hash` / `payload_size` / `payload_align`）与能力下限（`existing.mode >= req.mode` 且满足 `kBackpressure` / `group_id`）**，不再因 `queue_depth`、`arena_bytes`、`enable_meta`、`scope` 等物理参数差异误拒订阅者；
   - 内部实现头文件全部收口隐藏（`region.h` 下沉至 `src/core/`，`channel_header.h` 与 `wake.h` 下沉至 `include/umx/detail/`），并彻底清除残余 SHM 配置字段。
6. **默认 0 B 裸载荷直传 + 按需 24 B 紧凑元数据头**：
   - 普通话题默认 `enable_meta = false`，每槽仅存纯业务载荷（`0 B` 信封税）；仅当 `enable_meta = true` 或 `Scope::kExportable` 时按需前置 24 B `CompactMetaHeader`。


### 8.4 【定稿 · v1】用户侧 API 重构：统一 `Topic` 模型与极致分体引擎

> 状态：**定稿并实施**：直接破坏性替换旧版 `TopicMode` / `Scope` / `OverflowMode` / `LocalTopic` / `group_id` / `UMX_META` / `single_writer` / `MaxAge` 等冗余概念，收敛为单一正交模型。

#### 8.4.1 单一统一模型（彻底合并 `Topic` 与原 `State` / `LocalTopic`）

- **平凡 POD 与非平凡 C++ 对象 100% 同构**：`umx::Topic<T>` 同时承接 Wire-Safe POD 与任意可析构 C++ 对象（如 `std::shared_ptr<const Config>`、`std::string`、`std::vector`，以及 `depth > 1` 时的仅移动 `std::unique_ptr`），共享同一套 `Advertise` / `Subscribe` / `Get` / `Publish` / `Loan` / `TryRecv` / `Recv` / `EventLoop::OnData` API，**全链路无锁、零自旋、仅 32-bit 原子指令**（内部由 `IsWireSafePod<T>` 与 `ObjectTypeOps` 编译期自动分派；`depth == 1` 或调用 `Get()` 时编译期校验 `is_copy_constructible<T>`）。
- **核心配置面极致精简**：
  - `TopicConfig`（2 字段）：必填 `uint32_t depth` + 可选 `uint32_t flags`（`0` = 默认覆盖广播，支持 `UMX_BACKPRESSURE` 或 `UMX_LOSSLESS` 二选一）；
  - `BytesTopicConfig`（3 字段）：必填 `size_t arena_bytes` + 可选 `uint32_t flags`（同上）+ 可选 `uint32_t align`（默认 `8u`）；
  - `SubscribeOptions`（2 字段）：`bool backpressure{false}` + `History history{History::kDefault}`（`UMX_LOSSLESS` 隐含 `kAll`，其余默认 `kLatest`）；
  - `SampleMeta` 精简为 `{ uint32_t payload_len; }`，`Publish(msg)` / `Loan::Send()` 不再携带 `stamp_ns` / `flags`（由业务结构自行承载；`umx_link` 跨链路桥接及帧头延后至 v2）。

#### 8.4.2 声明/定义宏（C11 与 C++17 共用，初值延迟回调）

- **四个统一入口**（位于 `<umx/topic_macros.h>`，零 GNU 扩展，严苛通过 `-std=c11 -Wall -Wextra -Werror -pedantic-errors` 与 C++17 `-fno-exceptions -fno-rtti`）：
  - 头文件：`UMX_DECLARE_TOPIC(name, Type)` / `UMX_DECLARE_BYTES_TOPIC(name)`
  - 源文件：`UMX_DEFINE_TOPIC(name, Type, depth [, UMX_BACKPRESSURE|UMX_LOSSLESS] [, UMX_INIT(...)])` / `UMX_DEFINE_BYTES_TOPIC(name, arena_bytes [, UMX_BACKPRESSURE|UMX_LOSSLESS])`
  - 引用：`UMX_ID(name)`（C++17 为强类型 `const Topic<Type>&` / `const BytesTopic&`；纯 C11 为 `const umx_topic_meta_t*`）
- **`UMX_INIT(...)` 延迟求值与去 `UMX_NO_FLAGS`**：
  - `depth`（或 `arena_bytes`）位置必填且与是否配置初值完全正交；无行为开关时可直接省略开关参数，直接写 `UMX_DEFINE_TOPIC(pid_param, PidParam, 1, UMX_INIT({1.0f, 0.1f, 0.0f}))`。
  - 所有初值统一由宏展开为 `static void umx_init_thunk_<name>(void *dst)` 回调指针存入只读 ROM 元数据 `umx_topic_meta_t`（`NULL` = 无初值），首次在 `Node` 建通道时才就地构造首条样本：零静态初始化顺序问题（SIOF）、零 `__cxa_atexit`、多 `Node` 隔离独立。C++17 原生支持字面量、聚合初始化、`nullptr`、函数指针/调用、无参数或 `T*` 就地 lambda。

#### 8.4.3 六引擎分体链接与极致 RAM/Flash 瘦身（EngineOps 剥离 + Scheme X + Lazy NotifyHub）

废除旧版 `568 B`（Cortex-M3）/ `1088 B`（x86-64）全员共担 `union` 的胖控制块与每通道 `NotifyHooks` / `pal::Mutex` / `char[170]` 冗余，所有通道仅继承 **36 B（M3）/ 48 B（x86-64）无虚表 `ChannelBacking` 基类**（含 `refcount`、ROM `meta*`、`DomainContext*`、`const umx_engine_ops_s*`、`next*`、16 B `ChannelHotHeader`），控制块与数据区单次连续分配（静态路径直接 `placement-new` 入调用方缓冲，MCU 按实际 `payload_align` 对齐）。六个存储引擎彻底拆分为六个独立 `.cc` 编译单元（[src/core/engine_{snap_u32,snap_pod,snap_obj,slot_fixed,slot_bytes,mpmc_ring}.cc](file:///home/antigravity/shawnfeng0/umx/src/core/channel_backing.h)），对外仅导出 `umx_engine_*_ops` 静态结构并在 `node.cc` 以 `g_engines[6]` 按需注册；配合 `UMX_DEFINE_TOPIC` / 模板直连指针与 `--gc-sections`，纯轮询窄固件可 100% 剔除未用引擎、`NotifyHub` / `g_default_hub` / `WaitChannelBell` / `EventLoop` 与 C ABI：

1. **`SnapU32Channel`（`depth == 1`、`!bp && !lossless`、POD `size <= 4 && align <= 4`，`engine_snap_u32.cc`）**：基类 + 1 个 `std::atomic<uint32_t>`（M3 总计仅 **40 B**），读写均单指令完成、零拷贝区、零重试、ISR 安全；
2. **`SnapPodChannel`（`depth == 1`、`!bp && !lossless`、POD `size > 4 || align > 4`，`engine_snap_pod.cc`）**：每话题独立 `K` 槽（`UMX_SINGLE_CORE_MCU ? 3 : 4`），每槽 32-bit `ver`（`kVerWriting | kVerActive | seq`）+ 原子 `active_idx`，写者写闲置备用槽（支持 0-copy `Loan`）再原子切索引，`active` 槽永不被覆写、读者仅凭 32-bit relaxed 原子字拷贝 + acquire fence 乐观校验无等待读取（仅当所有 `K-1` 备用槽同时被并发写者 `Loan` 占用时返回 `UMX_ERR_BUSY`）；
3. **`SnapObjChannel`（`depth == 1`、`!bp && !lossless`、非平凡可拷贝 `T`，`engine_snap_obj.cc`）**：每话题独立 `K` 个内联槽 + 桌面端固定溢出槽指针表（`UMX_SINGLE_CORE_MCU` 零堆满返回 `UMX_ERR_BUSY`，桌面端防慢读者 `UMX_ERR_BUSY` 且析构统一清理），每槽 32-bit `kObjRetired | kObjWriting | refcount` 原子引用计数管理精确 `~T()`；
4. **`SlotFixedChannel` & `SlotBytesChannel`（`!bp && !lossless`，`engine_slot_fixed.cc` / `engine_slot_bytes.cc`）**：各自独立包装 `SlotPubSubRingCore`（M3 仅 20 B）+ 尾置环存储，`SlotFixed` 与 `SlotBytes` 分离链接，互不拖累二进制体积；`umx::Get` 借助栈上无注册 `SlotPubSubSubscriberCore` 零修改读取最新样本；
5. **`MpmcRingChannel`（`UMX_BACKPRESSURE` / `UMX_LOSSLESS` POD/Bytes 及 `depth > 1` / 可靠非平凡 `T`，`engine_mpmc_ring.cc`）**：采用 **Scheme X 侵入式零读者池设计**——订阅侧 `SubscriberBase` 内的 `union` 直接按尺寸内联容纳 `GroupSlot`（`28 B` M3 / `40 B` x64，使 `sizeof(Subscriber)` 为 `40 B` M3 / `64 B` x64），通过 `zeroring::detail::MpmcRingCore::relocate_subscriber` 支撑安全 `std::move`，通道内固定读者阵列缩减为仅存 `g0` 地板的 `inline_groups[1]` 并彻底废除每通道 `static_reader_pool`；动态 MPMC 取消 `GroupSlot` 池上限，静态 `RegisterStatic` MPMC 仅受 `HazardPinTable::kInlinePinSlots`（4 路并发钉住上限，顺序开关无限轮转）约束；`g0` 地板互斥序列化借用全局注册锁，`!UMX_LOSSLESS` 下 `umx::Get` 走 `try_peek_latest_frame_raw` 临时 hazard-pin 只读，`UMX_LOSSLESS` 返回 `UMX_ERR_UNSUPPORTED`。

#### 8.4.4 运行时 API 与统一 C11 ABI

- **C++17**：默认绑定 `umx::DefaultNode()` 的便捷自由函数 `umx::Advertise(id)` / `umx::Subscribe(id, opts)` / `umx::Get(id, &out)` 与显式域实例 `node.Advertise` / `node.Subscribe` / `node.Get`（同时兼容 `Topic<T>`、`TopicGroup<T>`、`BytesTopic`、`BytesTopicGroup`，并统一收口变长字节重载）。
- **纯 C11 ABI（[include/umx/umx_c.h](file:///home/antigravity/shawnfeng0/umx/include/umx/umx_c.h)）**：废除 `umx_pub_*` / `umx_sub_*`，统一收敛为 `umx_topic_*`（`umx_topic_get`、`umx_topic_pub_create[_dynamic]`、`umx_topic_sub_create[_dynamic]` 等，`node == NULL` 默认走 `umx_node_default()`，支持直接传入 `UMX_ID(name)`）；保留并精简 `umx_bytes_*`、`umx_raw_sub_*`、`umx_node_*` 与 `umx_waker_*`。
- **v2 增量扩展保留点**：保留 `RawSubscriber` / `ListTopics` / `Encoding` / `TopicInfo` 以及可插拔 `umx::Codec<T>`，便于在 v0.1.0 之后零破坏引入 `umx_link`、动态整组监听（`OnGroupData`）与反射/IDL 适配器（原 v0.1.0 瘦身移除代码留存于 git 历史）。

### 8.5 【已实现 · v1】订阅通知 / 唤醒机制（Waker + NotifyHub / Dispatcher + DirectSlot）

> 状态：**v1 已完整实现并经全平台验证**（彻底替换原有「全局 `AnyWakeRegistry` mutex + 每话题 `bell/waiters`」实现；`src/core/wake.cc` 已实现 0 锁/0 `CondVar`/0 自旋；Scheme 1 惰性接线支持零通知固件零体积剥离）。

#### 8.5.1 核心约束与实现架构
1. **零 UAF 与安全退订（无控制环版本）**：废除定长 `CtrlRing` 与 `ControlCmd` 缓冲，改由 `NotifyHub` 维护侵入式链表 `pending_add_` 加上退订者栈上按需构建的 `RemoveCmd + pal::WakeEvent` 同步队列（无容量上限、消除积压自旋），派发者通过 `cur_iter_next_` 与所有权分离的三字节 `WatcherNode` 状态位（`owner_flags` / `ctrl_flags` / `disp_flags`，零数据竞争）安全摘链与 `ack`；回调内支持自我取消及同作用域兄弟节点取消；`DirectSlot` 使用 `kDirectClosing | refcount` 无自旋原子排空（`direct_drain_ev_.Wait()`）。
2. **不丢唤醒 + 边沿重触发**：先登记（`wake_on_add = true`）再检查谓词才进入等待；派发者在遍历回调链表**之前**先原子清除 `kFlagDirty`，回调期间若有新写入到达会重新置位并入队，从而保证下轮重新触发。
3. **B1 紧凑槽位 + 零硬上限**：`ChannelHotHeader`（16 B，全 32-bit 原子字段）复用两个 4 B 通知字段：`notify_flags`（`kFlagHasWatchers` / `kFlagDirty` / `kFlagHasDirect`）与 `notify_topic_id`（高 12-bit `hub_id` + 低 20-bit 1-based `topic_id`）。无监听者时发布者通过惰性 `g_notify_ops` 快路径检查仅执行一次 `seq_cst` 读取（zero-RMW）。`TopicNotifySlot` 打包压缩为 `28 B`（M3）/ `40 B`（x64），并开放编译期宏调节：`UMX_NOTIFY_INLINE_SLOTS`（默认 `4` MCU / `16` 桌面，允许显式设 `0` 全动态）与 `UMX_NOTIFY_EVENT_RING_CAP`（默认 `16` MCU / `256` 桌面，2 的幂）。
4. **发布 / ISR 绝不阻塞**：发布侧 `NotifyHotHeader()` 仅执行 32-bit 原子操作 + 无锁有界 `MpscEventRing::TryPush()` + `WakeEvent::Signal()`（满环或 CAS 重试耗尽自动置 `rescan_all_` 并递增 `event_overflow_count`，绝不自旋）；`EventLoop` 移除原有 `16` 路等待上限，内嵌 `WatcherNode` 直连 `pal::WakeEvent`。

#### 8.5.2 总体结构与双路径分发
```
Publisher / ISR ──(DirectSlot? 原子 refcount 直呼 vetted adapter)──▶ WakeEvent / eventfd / posix sem / RTX5 / Zephyr
        │
        └──(kFlagHasWatchers: 先清 kFlagDirty 检查 ──▶ MpscEventRing::TryPush ──▶ WakeEvent::Signal)
                                                                                       │
Subscriber ──(侵入式 pending_add_ / 栈 RemoveCmd + ack)────────────────────────▶ NotifyHub / Dispatcher
                                                                                       │ 仅在派发上下文执行
                                                                                       ▼
                                                              用户回调 MakeCallbackWaker / EventLoop / 溢出直连 waker
```
- **受审直连适配器与 `DirectSlot`**：`<umx/waker_posix.h>`（`umx_waker_eventfd`、`umx_waker_posix_sem`）与 `<umx/waker_rtos.h>`（`umx_waker_rtx5_sem`、`umx_waker_rtx5_evflags`、`umx_waker_zephyr_sem`、`umx_waker_zephyr_poll_signal`）以及内部 `pal::WakeEvent` 允许抢占话题单槽 `DirectSlot` 在发布者/ISR 上下文直接发送信号（单一 Linux `eventfd` 或 POSIX `sem_t` 监听时可全程 **0 后台线程**）。同话题挂接第 2 个及以上直连适配器时自动溢出至 Dispatcher 路径。
- **用户通用回调（`MakeCallbackWaker` / `umx_waker_callback`）**：一律只在派发上下文（后台 Dispatcher 线程或 `kExternal` 模式下的 `DrainDispatcher()` 调用线程）中执行，必须非阻塞并尽量读空队列。
- **`Node` 与 A2 单例 `"default"` Hub 复用**：每个自定义域对应独立的 `DomainContext` 与 `NotifyHub`（`ChannelHotHeader::notify_topic_id` 高 12 位编码 `hub_id`）；全局默认节点或显式 `"default"` 域统一复用单例 `g_default_hub`（MCU 上 `520 B`~`792 B`；当上一代 `"default"` 节点完全归零重入时调用 `ResetForReuse()` 清理状态、`mode_` 与统计并在桌面端严格校验 `init_state == 2` 防 `atexit` LIFO 重入）。

#### 8.5.3 `DispatcherMode`、Plan A 容错与显式优先级表
- **三种调度模式**（`DispatcherMode`）：
  - `kLazy`（默认）：由惰性接线机制按需初始化 `NotifyHub` 资源（`MpscEventRing`、`WakeEvent`、状态字 `kNone/kStarting/kRunning/kStopped`），并将 OS 线程+栈创建推迟至首次阻塞等待、注册回调 waker 或第 2 个直接适配器溢出时由 CAS `kNone -> kStarting` 胜者创建。
  - `kExplicitOnly`：未显式调用 `Node::StartDispatcher(opts)` 前，需要走派发者的等待/回调注册统一返回 `UMX_ERR_STATE`；支持传入静态栈 `DispatcherOptions::stack_buf` 实现零堆运行。
  - `kExternal`：不创建后台线程（`StartDispatcher()` 返回 `UMX_ERR_UNSUPPORTED`），由外部循环调用 `Node::DrainDispatcher()` / `umx_node_drain_dispatcher()` 在当前线程排空。
- **Plan A 启动失败恢复**：若派发线程创建失败，胜者将状态 reset 回 `kNone`、通过 `DrainControlQueue()` 排空积压节点与 `RemoveCmd` 的 ack，并通过 `wake_on_add` 唤醒并发等待线程；等待者在 `WaitChannelBell` / `WaitAnyChannel` / `EventLoop::RunOnce` 中检测到 `NeedLazyRetry()` 后自动重试 `StartDispatcher`，若持久失败则返回 `UMX_ERR_NO_MEM`。
- **确定性默认优先级与栈大小（`explicit_sched = true`，绝不继承创建者策略/优先级）**：

| PAL 平台 | `UMX_DISPATCHER_PRIORITY_DEFAULT` | `UMX_DISPATCHER_STACK_BYTES_DEFAULT` | 调度说明 |
| :--- | :--- | :--- | :--- |
| POSIX（Linux / macOS） | `0` | `0u`（系统默认） | 显式 `SCHED_OTHER` + `PTHREAD_EXPLICIT_SCHED`；显式配置 `priority > 0` 尝试 clamped `SCHED_RR`，`EPERM` 自动降级回显式 `SCHED_OTHER` |
| Zephyr POSIX（Cortex-M3） | `5` | `1536u` | clamped `[0, 14]`，不依赖 `sched_get_priority_min/max` |
| Apache NuttX POSIX（Cortex-M3） | `100` | `1536u` | RTOS 标准固定中间优先级 |
| Keil RTX5 CMSIS-RTOS2 | `24`（`osPriorityNormal`） | `2048u` | 显式 `static_assert(osPriorityNormal == 24)`；非 explicit 模式映射正相对偏移至实时档 |
| FreeRTOS（预留 PAL 默认值） | `configMAX_PRIORITIES / 2` | `1536u` | 编译期宏可覆盖 |

#### 8.5.4 延后至 v2 项
- 单话题阻塞等待跳过 Dispatcher 的直达快路径；
- Dispatcher 空闲超时自动销毁回收线程；
- 多线程竞争抢占同一事件环的完整协作式调度器（v1 已先通过 `DispatcherMode::kExternal` + `DrainDispatcher()` 提供外部驱动接口）。

---

### 8.6 【已落地】自包含 C11/C++17 内核重构（基线 `57913d3` 迁移）

> 状态：**已完成全量重构并经 Gate 1–6 全平台验收**；详细并发不变式、状态机、字节布局与门禁规约见 [docs/designs/self_contained_core_redesign.md](designs/self_contained_core_redesign.md)。

#### 8.6.1 重构动因与定位收敛

在基线 `57913d3` 上，UMX 上层包装（`8,328` 行）与传递包含的 `zeroring` 头文件（`7,009` 行）合计超过 `15,300` 行，Cortex-M3 `-Os` `.text` 达 `39,623 B`，且内部耦合了 `NotifyHub` 后台分发线程、`components/umx_pal`、`components/umx_loop`、`components/umx_wq` 及堆句柄分配。为将核心可维护体量压降至 `<= 3,000` 行（目标 `~2,500`）且 Cortex-M3 核心体积压降至 `<= 25 KiB`，自包含内核执行以下聚焦收敛：

1. **纯 C11 自包含核心 + C++17 零虚表封装**：移除 `zeroring` 依赖，核心收敛为 8 个文件（`include/umx/{umx.h,topic.hpp}` + `src/umx_{internal.h,os_posix.h,stripes.c,state.c,queue.c,api.c}`），物理总行 **2,644** 行；C11 核心（`src/umx_*.c`）直接支持纯 `-std=c11` 链接与零 `libstdc++`/`libc++` 依赖部署。
2. **直连标准 POSIX 与零核心后台线程**：标准 POSIX 原语（`<pthread.h>`、`<time.h>`、`<unistd.h>`）隔离至私有 `src/umx_os_posix.h` 与外部 `components/umx_poll/src/poll.c`，公共头文件保持 zero-OS-leakage，同一套实现覆盖 Linux、macOS、Zephyr 与 Apache NuttX；核心限定于线程上下文，移除 `NotifyHub` 后台线程、`umx_pal`、`umx_loop`、`umx_wq` 与 Keil RTX5。
3. **数据面两引擎 + 四模式统一**：`depth == 1` 由 `umx_state.c`（`STATE_PP` 2 槽与 `STATE_OBJ` 3 槽）实现，读写不互锁写；`depth > 1` 与变长 `Bytes` 由 `umx_queue.c` 统一 4 B 帧头非 2 的幂字节环（BipBuffer 不跨尾 `SKIP`、`UMX_OVERWRITE` 慢读不 `pin` + 精确 `dropped_bytes`、`UMX_LOSSLESS` 0 订阅 `g0` 开机保留与 `1 -> 0` 推送、`UMX_COMPETING` 工作线程池 CAS、非覆盖 `Loan` 尾部收缩与 `BytesView`）承载。
4. **外置多路等待插件 `components/umx_poll`**：基于核心 4 个公开唤醒钩子（`umx_attach_waker` / `umx_detach_waker` / `umx_rearm_waker` / `umx_sub_has_data`）与全局条带 PI 互斥锁 `ARMED` 边沿唤醒，无核心修改地实现 `umx_waitset_t` 与 `umx_wait_any`。

#### 8.6.2 基线 `57913d3` 与重构后实测指标对比

| 维度 | 基线 `57913d3` | 自包含重构后（实测） |
|---|---:|---:|
| 核心代码体量 | `8,328`（UMX）+ `7,009`（`zeroring`）= `15,337` 行 | **2,644 行**（`-82.8%`，硬上限 `3,000`） |
| Cortex-M3 `-Os` 核心 Flash（`.text + .data`） | `39,623 B`（`.text`） | **7,760 B**（Zephyr）/ **7,860 B**（NuttX） |
| Cortex-M3 完整 Zephyr ELF 占用 | `73,504 B` Flash / `38,752 B` RAM | **34,488 B** Flash / **27,544 B** RAM |
| 核心堆分配与隐式线程 | 存在 C 句柄/动态溢出堆与 `NotifyHub` 线程 | **0 堆分配**（`-Wl,--wrap=*`）& **0 核心线程** |
| 话题元数据结构体积（Cortex-M3） | `ChannelBacking` `32 B` + `MpmcRingCore` `168 B` | `umx_topic_t` `32 B` + `STATE_PP 8 B` / `Queue 24–28 B` |

#### 8.6.3 API 与模块迁移映射

| 基线 `57913d3` 组件/接口 | 自包含重构后去向与替代 |
|---|---|
| `zeroring` + `src/core/engine_*.cc` | 移除；由 `src/umx_state.c` 与 `src/umx_queue.c` 独立自包含实现 |
| `components/umx_pal` / Keil RTX5 | 移除；POSIX 原语收敛于私有 `src/umx_os_posix.h`（覆盖 Linux/macOS/Zephyr/NuttX） |
| `NotifyHub` / `components/umx_loop` / `components/umx_wq` | 移除；同步等待由 `umx_wait` + `components/umx_poll`（`umx_wait_any`）承担，回调调度见 `examples/06` |
| `<umx/node.h>` / `<umx/topic.h>` / `<umx/topic_macros.h>` / `<umx/umx_c.h>` | 统一收口为纯 C11 [`<umx/umx.h>`](../include/umx/umx.h) 与 C++17 [`<umx/topic.hpp>`](../include/umx/topic.hpp) |
| `umx::Node` + `umx::Topic` / `BytesTopic` / `UMX_DEFINE_BYTES_TOPIC` | 去掉全局 `Node`/`ProcessRegistry`；直接使用 `umx::Topic<T, Depth, Mode>` / `umx::BytesTopic<Cap, Mode>` 与 `UMX_DEFINE_TOPIC` / `UMX_DEFINE_BYTES` / `UMX_TOPIC_STORAGE` |

