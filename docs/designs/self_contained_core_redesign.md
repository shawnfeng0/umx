# UMX 自包含内核重构设计文档

* **Author:** shawnfeng0
* **Status:** Accepted
* **Date:** 2026-12-15
* **Baseline:** commit `57913d3`

---

## Overview

UMX（µ Message eXchange）当前基线（commit `57913d3`）是一个面向进程内通信的 C11/C++17 Pub/Sub 与队列库，基线支持 Linux、macOS 及 Zephyr / Apache NuttX / Keil RTX5 Cortex-M3 五个平台。基线代码中核心与 API 层合计 `8,328` 物理行，加上传递包含的 12 个 `zeroring` 头文件 `7,009` 行，总计超过 `15,300` 行；Cortex-M3 `-Os` 构建下核心库 `.text` 为 `39,623 B`（约 `38.7 KiB`，Zephyr 完整样例 FLASH `73,504 B` / RAM `38,752 B`），单话题 `ChannelBacking` 控制头 `32 B`、`MpmcRingCore` 控制头 `168 B`（x86-64 下为 `576 B`）。

本次重构在修改生产代码前通过本设计文档冻结能力矩阵、资源预算、并发不变式与接口契约。新内核移除 `zeroring` 依赖改为自包含 C11 核心（物理行硬上限 `<= 3,000` 行，目标 `~2,500` 行；Cortex-M3 核心库 `.text + .data <= 25 KiB`），直接依托标准 POSIX 线程原语覆盖 Linux、macOS、Zephyr 与 Apache NuttX 四大平台，保持零堆、零核心后台线程、不对并发发布者 / 订阅者 / 等待者设固定上限，并将运行边界限定为线程上下文（常规读写、全部 `umx_publish` 及无待唤醒等待者的发布路径保持非阻塞或无锁热路径）。

## The Problem

1. **跨库体量庞大，排错链路深**：核心与并发原语分散在 UMX 上层包装（`8,328` 行）与 `zeroring` 头文件（`7,009` 行）两套体系中，合计超过 `15,300` 行。排查锁序或内存序问题时必须穿透多层模板包装、`object_ops` 虚函数表和 `zeroring` 多重状态机，维护与定位难度大。
2. **MCU Flash、话题元数据与环形空间利用率超标**：Cortex-M3 核心 `.text` 已达 `39,623 B`（超出 `25 KiB` 上限约 51%），单队列话题控制元数据达 `32 B + 168 B = 200 B`；同时 `zeroring` 强制将环容量向上取 2 的幂，当业务需求为 `40 KiB` 时须分配 `64 KiB`，最坏造成近 50% 的静态 RAM 浪费。
3. **后台线程、全局注册表与历史堆耦合**：基线内核耦合了 `NotifyHub` 后台分发线程（含控制互斥锁与跨线程延迟注销及同步确认队列）、基于堆分配与句柄包装的 `src/api/umx_c.cc`、非 POD 桌面动态溢出槽以及全局字符串 `ProcessRegistry`。对于静态零堆 MCU 与低延迟确定性系统，这些机制增加了代码体积、静态数据与锁耦合。
4. **旧 C11 接口割裂与声明隐患**：旧 C11 ABI 将定长 `umx_topic_*` 与变长 `umx_bytes_*` 拆为两套函数名，定长接口缺少 `loan` 原语，旧 `UMX_DEFINE_TOPIC` 在 C11 下将类型签名哈希恒填 `0` 从而跳过跨 TU 检查，且缺少编译期参数约束导致深度/模式配置容易误用。

## Goals

* **自包含代码规模与静态链接洁净**：移除 `zeroring` 依赖，以物理行（`wc -l`）统计 `include/umx/{umx.h,topic.hpp}` 与 `src/umx_*.{h,c}`（含内部 POSIX 辅助头 `src/umx_os_posix.h`，不含外部插件 `components/umx_poll`），硬上限 `<= 3,000` 行，目标 `~2,500` 行（当前拆解预估 `~2,000–2,300` 行）。
* **Cortex-M3 目标产物门禁**：以 `arm-none-eabi-gcc -Os -std=c11` 构建的 C11 核心库 `.text + .data <= 25 KiB（25,600 B）`（纳入 CI 自动化门禁），并联合 `arm-none-eabi-g++ -Os -std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit` 模板探测目标验证 `0` 条 `__atomic_*_8` 调用、`0` 个 `__cxa_guard_*` 局部静态锁、`0` 条 `atexit`/`.init_array` 与 `0` `.rodata` 类型名字符串泄露。
* **紧凑可预测的静态 RAM 开销**：
  * `State`（`depth == 1`）：所有 POD 统一采用 `2×` Ping-Pong（`8 B` 元数据 + `2 × align_up(sizeof(T), max(4, alignof(T)))` 负载槽）；可拷贝非 POD 采用固定 3 槽（`20 B` 元数据，含独立 `slot_refs[3]` + `3 × align_up(sizeof(T), alignof(T))` 负载槽）。
  * `Queue`（`depth > 1`）：元数据 `24 B`（无损广播 / 竞争消费）或 `28 B`（覆盖丢旧）；订阅者节点 `20 B`。
  * 字节环支持非 2 的幂对齐容量，采用统一 `4 B` 帧头与 BipBuffer 式不跨环尾 `SKIP`，核心全程零堆分配。
* **明确的能力矩阵与非阻塞发布保障**：
  * `State` 支持定长 POD（含固定上限结构体）与可拷贝非 POD，全系列 `umx_publish()` 绝不阻塞（POD 仅多写者并发碰撞返回 `UMX_ERR_BUSY`、读者永不阻塞或触发 `BUSY`；非 POD 仅在多写碰撞或至少 2 个慢读者同时占满两个备用旧槽的极端窗口下返回 `UMX_ERR_BUSY`），全系列 `State` 禁用 `Loan`。
  * `Queue` 支持覆盖丢旧（仅 POD 与 `Bytes`：读端无 `pin` 乐观拷贝、禁 `Loan` 与 `View`、写者不受任何慢读者阻塞）、无损满丢新（含 `0` 订阅者开机保留、允许定长 POD / 可拷贝非 POD / `Bytes` 与非覆盖 `Loan` 尾部收缩及每句柄最多 `1` 个 `View`）、以及线程池竞争消费（支持只移动非 POD）。
* **无上限并发参与者与清晰无锁边界**：不对并发发布者、订阅者、等待者设固定数量上限；`State` 常规读 / 写、未满队列写、无待唤醒等待者发布、未触发半环批量回收的常规读取均为无锁热路径；等待链与订阅链采用全局条带 PI（Priority Inheritance，优先级继承）互斥锁，实现无 UAF（Use-After-Free，释放后使用）、无宽限期饥饿的互斥串行摘链、重定位与单阶段回收。
* **统一精简的 C11 / C++17 API 与外部多路复用**：
  * C11 提供 19 个核心函数、7 个错误码、2 组声明宏（`UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC` 与 `UMX_DECLARE_BYTES` / `UMX_DEFINE_BYTES`）、局部/成员存储宏（`UMX_TOPIC_STORAGE` / `UMX_BYTES_STORAGE`）、显式 `open_sub` 起点与幂等零值句柄清理。
  * C++17 宏与模板类（`umx::Topic` / `umx::BytesTopic`）均完整支持 POD 与非 POD，提供 `Advertise` / `Subscribe` / `StateGet`、统一返回 `umx::Err` 与拆分定长/变长 `Loan`/`View`。
  * 核心直接依赖标准 POSIX（`<pthread.h>` + `<time.h>`），仅内置单话题 `umx_wait` 与 4 个公开唤醒钩子；仅保留 `components/umx_poll`（`umx_wait_any`）作为外部插件，移除无 CUJ 需求的 `components/umx_wq`、`components/umx_loop`、冗余的 `components/umx_pal` 及非 POSIX RTOS 端口。
* **端到端示例与四平台回归**：交付 9 项端到端示例（见下方 CUJ），并通过 Linux（Release / ASan+UBSan / TSan）、macOS 与 Cortex-M3 POSIX RTOS（Zephyr / Apache NuttX QEMU）全量回归。

## Non-Goals

* 核心内置后台 Dispatcher 线程或异步回调分发状态机；核心外通用工作队列（`umx_wq`）与事件循环（`umx_loop`）亦一并移除（异步回调示例由用户线程直接对接核心公开唤醒钩子实现）。
* 中断服务程序（ISR）上下文直接发布或回收队列（核心聚焦线程上下文，无自旋锁或关中断临界区）。
* 核心内置多路复用（`WaitAny` / `epoll` 等基于核心 4 个公开唤醒钩子在核心外插件实现）。
* 独立 Hazard / Pin 回收表（`pin` 内嵌于订阅者节点）；覆盖队列（`UMX_OVERWRITE`）上的非 POD 类型、`Loan` 或 `View`（确保慢读者永不阻止覆盖）。
* `depth == 1` 状态广播的动态变长字节区、`Loan` 接口，以及对 `depth > 1` 队列或非 POD 状态使用编译期 `UMX_INIT`（仅 `depth == 1` POD `State` 支持初值）。
* 核心内任何堆分配（含非 POD 溢出槽、C 句柄堆分配、动态节点块）或对并发参与者数量的硬编码上限。
* 话题级 `close` API、全局字符串 `ProcessRegistry` 与运行时按名查找。
* 跨进程共享内存（SHM）、多域隔离（Domain）、`Codec` 编解码框架（基线外设类型序列化抽象）、`BoundTopic` / `TopicGroup`（基线组合订阅器）与 `ListTopics`（运行期枚举）。
* 非 POSIX 裸机 RTOS（如 Keil RTX5）适配与自定义平台抽象层；与基线历史 API 的向后兼容垫片。

## Open Questions

当前无未关闭开放问题；跨编译单元类型一致、TSan 乐观拷贝与非 POD 全局析构方案均已收敛并写入下方架构对应章节。

## Critical User Journeys (CUJs)

### CUJ 1：高频传感器状态广播与覆盖数据流（对应示例 1）

* **Given**：使用 `UMX_DEFINE_TOPIC(pid_cfg, PidParam, 1, UMX_INIT({1.0f, 0.1f, 0.0f}))` 声明带 `.data` 初值的 POD 状态通道，以及 `UMX_DEFINE_TOPIC(sensor_q, SensorMsg, 16)`（默认 `UMX_OVERWRITE`）声明传感器覆盖流，快写线程与慢读订阅者并发运行于多线程或 RTOS 多任务中。
* **When**：写线程高频发布更新 `pid_cfg` 与 `sensor_q`；慢读者通过 `umx::StateGet` 读取最新状态，并以 `TryRecv` 低频消费 `sensor_q`。
* **Then**：`pid_cfg` 读者不阻塞写者，写者仅在多写并发碰撞时返回 `UMX_ERR_BUSY`；`sensor_q` 在滞后乐观拷贝时不置 `pin`、写者直接覆盖最旧帧并把慢读者游标拖至安全帧边界（不会因任何慢读者返回 `UMX_ERR_FULL`），慢读者通过 `umx_sub_dropped_bytes` 观测准确的丢弃环空间字节数（含帧头、对齐填充与 `SKIP`）且始终读到完整消息。

### CUJ 2：日志存储开机保留与无损命令投递（对应示例 2、3）

* **Given**：日志通道与命令通道均使用 `UMX_LOSSLESS` 声明，系统上电早期在日志消费线程启动前尚无任何活跃订阅者。
* **When**：多个业务线程在 `0` 订阅者阶段向日志通道写入开机日志直至队满，随后日志线程打开订阅者传入 `UMX_START_OLDEST` 开始消费；同时命令发送方写入命令序列，下游接收线程读完退出并重新挂载。
* **Then**：`0` 订阅者期间的开机日志由话题默认进度游标 `g0` 卡住回收而完整保留；写满后后续新日志直接返回 `UMX_ERR_FULL` 并跳过负载拷贝；滞后启动的日志订阅者成功读回全量开机日志，且所有订阅者离开（`1 → 0`）后已消费位置推进 `g0` 避免重复回放。

### CUJ 3：消息解析分发与类成员线程池并发处理（对应示例 4、5）

* **Given**：上游通过 `UMX_DEFINE_BYTES(rx_stream, ... , UMX_LOSSLESS)` 接收外部字节流，解析分发节点持有一个类成员线程池（内置 `umx::Topic<Task, 32, umx::Mode::kCompeting>` 或 `UMX_DEFINE_TOPIC(..., std::unique_ptr<Job>, ..., UMX_COMPETING)` 竞争队列）与 `N` 个 worker 线程。
* **When**：解析线程调用 `TryRecvView` 零拷贝读取上游帧头解包，将状态帧更新到下游状态通道、将异步任务通过 `Publish` / `Emplace` 投入 `jobs` 竞争队列，worker 线程调用 `Recv` 并发抢占执行并在停机时消费哨兵退出任务。
* **Then**：每个 `Task` 仅被恰好 1 个 worker 消费且只移动类型在归还/回收时正确析构；每条入队任务最多唤醒 1 个空闲 worker（无惊群与丢唤醒），全流程无需话题级 `close` API 即完成线程池优雅退出。

### CUJ 4：变长零拷贝流、外部 `WaitAny` 插件与异步 Callback 驱动（对应示例 6、7）

* **Given**：生产者通过 `UMX_DEFINE_BYTES(..., UMX_LOSSLESS)` 声明大帧变长队列；消费侧分别通过外部插件 `components/umx_poll`（`umx_wait_any`）同时监听多路订阅者，以及在核心外用户工作线程绑定 `umx_attach_waker` + `umx_rearm_waker` 触发业务回调。
* **When**：生产者 `Loan(max_bytes)` 原地写入实际负载后调用 `Send(actual_len)` 收缩尾部，或因出错调用 `Loan::Cancel`（析构自动 `umx_loan_cancel`）；消费侧多路等待就绪后调用 `TryRecvView` 读取零拷贝视图，或在工作线程中被纯信号唤醒后取数据、调 `umx_rearm_waker` 重装边沿通知并派发用户回调。
* **Then**：收缩成功后多余尾部释放给环空间，收缩失败时写入尾随 `SKIP` 帧引导读端越过废弃尾部；取消的 `Loan` 写入 `SKIP` 不卡死队头；多路等待有就绪数据时不挂链阻塞，当无待唤醒等待者（`waiters_head` 的 `ARMED` 位为 `0`）或已触发未重装窗口内，发布端保持无锁快路径。

### CUJ 5：纯 C11 零堆部署与 Cortex-M3 四平台回归（对应示例 8、9）

* **Given**：纯 C11 应用通过 `UMX_DECLARE_TOPIC` / `UMX_DEFINE_TOPIC` 声明全局静态话题，用 `UMX_TOPIC_STORAGE` 在局部结构中初始化多实例队列，并运行 Zephyr 与 Apache NuttX Cortex-M3 QEMU 固件及核心产物门禁。
* **When**：C11 代码完成发收、零拷贝与错误处理后按 `goto cleanup;` 路径对未打开或已关闭句柄执行清理；CI 执行 Release / ASan+UBSan / TSan 与 `arm-none-eabi-gcc -Os` 构建检查。
* **Then**：全部清理调用对 `UMX_*_INIT` 与重复释放幂等安全；C11 消费端无需链接 `libstdc++`；核心行数 `<= 3,000` 行，Cortex-M3 核心 `.text + .data <= 25 KiB`，且保持 `0` 条 `__atomic_*_8`、`0` 个 `__cxa_guard_*` 与 `0` `.rodata` 类型名泄露。

---

## Technical Plan (Architecture)

### 分层架构与模块边界

新内核保持严格的四层单向依赖，下层不得反向包含或依赖上层，并移除旧的 `components/umx_pal`、`components/umx_loop` 与 `components/umx_wq`：

```text
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 业务应用 / 9 项端到端示例（C11 零堆应用 / C++17 业务与线程池）      │
  └──────────────────────────┬─────────────────────────┬────────────────┘
                             │                         │
                             ▼                         ▼
  ┌───────────────────────────────┐ ┌───────────────────────────────────┐
  │ C++17 薄壳 include/umx/       │ │ 外部插件（独立于核心）            │
  │ topic.hpp（零虚表 RAII /      │ │ · components/umx_poll（WaitAny）  │
  │ NonPodDtorGuard / Emplace）   │ │                                   │
  └──────────────────────────┬────┘ └──────────────────┬────────────────┘
                             │                         │ 仅调 4 个公开钩子
                             ▼                         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ C11 自包含核心 include/umx/umx.h + src/umx_*.{h,c}                  │
  │ · 19 核心函数 / 7 错误码 / Flash 描述符 / State 引擎 / Ring 引擎    │
  │ · 双链分离（waiters_head + subs_head）与全局条带 PI 互斥锁          │
  │ · 公开头严禁包含 <pthread.h>、<time.h> 或 zeroring                  │
  └──────────────────────────┬──────────────────────────────────────────┘
                             │ 仅核心 .c 内部使用 src/umx_os_posix.h
                             ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 标准 POSIX 运行时 <pthread.h> + <time.h>                            │
  │ · pthread_once / pthread_mutex_t(PI) / pthread_cond_t(MONOTONIC)    │
  │ · 原生覆盖：Linux / macOS / Zephyr(POSIX) / Apache NuttX(POSIX)     │
  └─────────────────────────────────────────────────────────────────────┘
```

### Flash 描述符与精确 RAM 内存布局（Cortex-M3 逐字段核算）

静态话题通过链接期符号直接定位：不变的描述符放 Flash `.rodata`，可变状态放 `.bss`（或带 `UMX_INIT` 的 `.data`）。以下按 32 位 Cortex-M3（指针与 `umx_pos_t` 均 `4 B`）逐字段核算，条带锁放在全局池中（每话题 `0 B` 锁开销）：

#### 描述符 `umx_topic_t`（Flash `.rodata` 或局部/成员存储内）

```text
umx_topic_t（Cortex-M3 确定 32 B）：
  void          *ram;             // [0..3]   指向 State 控制块或 Queue 控制块
  uint8_t       *buf;             // [4..7]   指向 State 多槽区或 Queue 环形字节区
  umx_pos_t      cap_bytes;       // [8..11]  Queue 环字节容量（4 B 倍数）；State 单槽对齐步长
  umx_pos_t      pos_mod;         // [12..15] Queue 回绕上界 = (UINTPTR_MAX / cap_bytes) * cap_bytes
  uint32_t       elem_size;       // [16..19] 定长 T 字节数；Bytes 话题为 0
  uint16_t       elem_align;      // [20..21] alignof(T)；Bytes 为 4
  uint16_t       payload_offset;  // [22..23] 预计算缓存 max(4, elem_align)，避免热路径比较（Bytes 为 4）
  uint16_t       flags;           // [24..25] STATE_PP | STATE_OBJ | QUEUE_OVERWRITE
                                  //          | QUEUE_LOSSLESS | QUEUE_COMPETING | BYTES | NON_POD
  uint16_t       reserved;        // [26..27] 显式 2 B 对齐填充（恒 0）
  void         (*dtor)(void *);   // [28..31] 非 POD 原地析构回调；POD 为 NULL
```

#### 单话题 RAM 控制块布局（Cortex-M3）

| 话题类型 | 结构字段（每字段均为 `4 B` 原子字或指针） | 元数据 RAM | 负载区 RAM |
| :--- | :--- | :---: | :--- |
| **`State` POD**<br>`umx_state_pp_ram_t` | `ctrl(active:1 \| writing:1 \| gen:30)`、`waiters_head` | **`8 B`** | `2 × align_up(sizeof(T), max(4, alignof(T)))` |
| **`State` 非 POD**<br>`umx_state_obj_ram_t` | `ctrl(active:2 \| writing:1 \| constructed_mask:3 \| gen:26)`、`slot_refs[3]`、`waiters_head` | **`20 B`** | `3 × align_up(sizeof(T), alignof(T))` |
| **无损 / 竞争队列**<br>`umx_queue_ram_t` | `write_pos`、`release_pos`、`evict_probe_pos`、`g0`、`subs_head`、`waiters_head` | **`24 B`** | `cap_bytes` |
| **覆盖队列**<br>`umx_queue_ovw_ram_t` | 上述 6 字段 + `evict_pos` | **`28 B`** | `cap_bytes` |

关键布局校准说明：

1. **所有 POD `State` 统一采用 `2×` Ping-Pong（`STATE_PP`）**：对标量及结构体统一双槽交替写入（每标量 `<= 4 B` 话题占 `8 B` 元数据 + `2× 4 B` 数据 = `16 B`），免去 ISO C11/C++17 下将 `float` 或结构体静态初始化为整型原子变量的语言限制，使 `UMX_INIT` 统一在 `.data` 中直接初始化 `slots[0]` 并置 `gen = 1`；同时使 32/64 位平台在多写冲突时均一致返回 `UMX_ERR_BUSY`。
2. **非 POD `State` 采用 `3×32 位` 独立引用计数（`20 B` 元数据）与纯无锁写/读**：独立 `slot_refs[3]` 取消并发读者数量上限，读者加减引用均为单次原子 `fetch_add`/`fetch_sub` 操作（ARMv7-M 编译为 `LDREX`/`STREX` 循环，避免位域打包 CAS 重试）；`ctrl` 保留 26 位无符号 `gen`（跳过 `0`），不再混排写者等待位，确保全系列 `umx_publish()` 绝不阻塞。
3. **无 `g0` 状态字且零运行期类型哈希**：竞争队列进度游标 `g0`（竞争消费者共用取数游标；无损广播 `0` 订阅者时用于卡住回收保留开机数据）从初始化起始终有效，省去 `4 B` 状态字。跨编译单元类型一致直接由共享头文件展开的 `typedef Type umx_type_##name;`、链接符号 `umx_topic_##name` 与描述符字段 `elem_size` / `elem_align` / `flags` 联合保证，Flash 描述符精确保持 `32 B` 且 `0` `.rodata` 类型名泄露。

#### 栈上值句柄尺寸（Cortex-M3）

* **`umx_pub_t`**（`4 B`）：`const umx_topic_t *topic`。
* **`umx_sub_t`**（`24 B`）：`const umx_topic_t *topic`（`4 B`）+ 内嵌双向链表节点 `{ cons_pos, pin, dropped_bytes, prev, next }`（`20 B`；订阅 `State` 时复用 `cons_pos` 存 `last_gen`，不挂入 `subs_head`）。
* **`umx_loan_t`**（`16 B`）：`const umx_topic_t *topic`、`pos`、`reserved`、`payload`（直接指向环内帧，零栈暂存）。
* **`umx_view_t`**（`16 B`）：`umx_sub_t *sub`（供 `umx_view_release` 直接访问对应 `sub->pin` 与 `sub->topic`）、`pos`、`len`、`payload`。
* **`umx_waker_reg_t`**（`24 B`）：`const umx_topic_t *topic`、`on_signal`、`ctx`、`prev`、`next`、`{ signaled, attached, reserved[2] }`（纯读者节点）。

### `State`（`depth == 1`）并发协议

1. **POD（`STATE_PP`，`2×` Ping-Pong 双槽）**：
   * 写者：CAS 置 `ctrl.writing: 0 → 1`（失败说明多写碰撞，立即返回 `UMX_ERR_BUSY`）→ 拷贝新值写入 `slots[1 - active]`（常规构建走 `memcpy`；TSan 构建走下述 4 B 原子辅助 `umx_seqlock_copy()`）→ 递增 30 位无符号代号并在溢出归零时跳过 `0` 置为 `1` → 以 `seq_cst` 原子写翻转 `active`、清除 `writing` 并写入新代号 → 若 `(waiters_head.load(seq_cst) & UMX_WAIT_ARMED) != 0` 则执行唤醒。
   * 读者（`umx_state_get` 及 `umx_sub_t` 订阅）：循环读 `c1 = ctrl.load(acquire)`（`c1.gen == 0` 返回 `UMX_ERR_EMPTY`；订阅读且 `c1.gen == sub.last_gen` 时直接返回 `UMX_ERR_EMPTY`）→ 读取 `slots[c1.active]` → 读后屏障 `umx_seqlock_read_barrier()`（常规构建 `atomic_thread_fence(memory_order_acquire)` + `ctrl.load(relaxed)`；TSan 构建 `umx_seqlock_copy()` + `ctrl.load(seq_cst)`）复查 `c2`；若 `c1.gen != c2.gen`（写者刚完成切换）则丢弃重试，否则若为订阅读置 `sub.last_gen = c1.gen` 后返回 `UMX_OK`。写者永不等待读者，读者也不触发写者 `BUSY`。
   * **TSan 4 B 原子拷贝说明**：`STATE_PP`（及下文 POD 覆盖队列）中每个槽位均保证按 `max(4, alignof(T))` 对齐；仅在 `#if defined(__SANITIZE_THREAD__)` 或 `__has_feature(thread_sanitizer)` 下，内联辅助 `umx_seqlock_copy(dst, src, len)` 在 `len >= 4` 区间按固定 4 B `_Atomic(uint32_t)` 拷贝（不足 4 B 的尾部字节按 `_Atomic(uint8_t)` 拷贝），消除 64 位 TSan 下 4 B 偏移强转 8 B `uintptr_t` 的未对齐 UB，并在正式构建保持零额外指令。
2. **非 POD 3 槽（`STATE_OBJ`，全路径非阻塞）**：
   * 读者（`umx_state_get` 及订阅读）：读 `c = ctrl.load(acquire)`（`c.gen == 0` 返回 `UMX_ERR_EMPTY`；订阅读且 `c.gen == sub.last_gen` 直接返回 `UMX_ERR_EMPTY`）→ `idx = c.active` → `slot_refs[idx].fetch_add(1, acq_rel)` → 复查 `ctrl.load(acquire).active == idx`；若已被写者切走则执行 `slot_refs[idx].fetch_sub(1, acq_rel)` 并重试 → 通过内部 C++ 拷贝赋值桥接（`*dst = ...`）拷出样本（成功后若为订阅读置 `sub.last_gen = c.gen`）→ 执行 `slot_refs[idx].fetch_sub(1, acq_rel)` 释放引用。读者全程 `0` 锁、`0` 唤醒、`0` 回滚漏唤醒风险。
   * 写者：
     1. CAS 置 `ctrl.writing: 0 → 1`（多写冲突返回 `UMX_ERR_BUSY`）；
     2. 在 `{0, 1, 2} \ {active}` 中寻找首个 `slot_refs[i].load(acquire) == 0` 的空闲备用槽；若两备用槽全被慢读者同时占用，直接清除 `ctrl.writing = 0` 并立即返回 `UMX_ERR_BUSY`（绝不阻塞或耦合等待锁；单个慢读者不会造成两备用槽同时饱和）；
     3. 取得空闲槽 `dst` 后，若 `constructed_mask` 对应位为 `1` 则先调 `dtor(&slots[dst])`，通过内部 C++ 原地构造/移动构造桥接写入新对象并置位 `constructed_mask`；
     4. 递增 26 位代号（跳过 `0` 归位至 `1`）并以 `seq_cst` 原子写提交 `active=dst`、`writing=0` 与新代号，若 `(waiters_head.load(seq_cst) & UMX_WAIT_ARMED) != 0` 则入 `wait_stripe_mutex` 唤醒等待读者。
3. **`Loan` 与初值约束**：`umx_loan` 检测到 `STATE_*` 标志直接返回 `UMX_ERR_INVALID`（C++ 模板调用期 `static_assert` 拦截）；仅 POD `State` 支持 `UMX_INIT(...)` 编译期入 `.data`，非 POD `State` 恒以空态 `.bss`（`gen == 0`）起步。

### 热路径无锁的统一环形队列引擎与 `[0, k·cap)` 模算术

#### 帧格式、对齐与精确容量

* **帧头（`4 B` 原子字）**：`bits 30..31` 为状态位（`00 = FREE`、`01 = DATA`、`10 = SKIP`）。
  * `01 = DATA`：低 30 位存**净负载字节数 `len`**（支持单帧至 `1 GiB - 1`），帧占用总步长为 `frame_stride(len) = align_up(payload_offset + len, payload_offset)`；
  * `10 = SKIP`：低 30 位存**含 `4 B` 帧头在内的总跳过字节数 `skip_bytes`**（强制为 `4 B` 倍数，最低 `4 B`），读端与回收扫描直接前进 `skip_bytes`。
* **对齐**：`payload_offset = max(4, alignof(T))`（`Bytes` 为 `4`），确保全部载荷起始地址至少 4 B 对齐。
* **精确容量与上界**：定长队列 `cap_bytes = depth * frame_stride(sizeof(T))`（步长恒等、无 `SKIP` 碎片、精确容纳 `depth` 帧）；`Bytes` 队列 `cap_bytes = align_up(bytes, 4)`，支持非 2 的幂任意容量（消去向上取 2 的幂最坏接近 50% 的内存浪费）。队列硬性约束 `cap_bytes <= UINTPTR_MAX / 4`（声明期/初始化期拦截，确保下述半圈窗口判断在满队列下恒成立）。

#### `[0, k·cap)` 位置模与无溢出语义

全队列游标类型 `typedef uintptr_t umx_pos_t;` 取 `UINTPTR_MAX` 内 `cap_bytes` 的最大整数倍作为位置模 `pos_mod = (UINTPTR_MAX / cap_bytes) * cap_bytes`（32 位 MCU 上接近 `4.00 GiB`，即十进制约 `4.29 GB`；64 位主机接近 `2^64`）。因 `cap_bytes` 恒为 4 的倍数，`pos_mod` 也为 4 的倍数，所有合法帧偏移与游标末两位恒为 `00`，`pos | 1` 的 `pin` 编码在跨 `pos_mod → 0` 回绕前后持续有效。引擎统一提供 4 个无溢出位模算术原语：`pos_off(p)`（映射到物理缓冲字节偏移）、`pos_add(p, n)`（沿 `[0, pos_mod)` 无符号绕回步进）、`pos_dist(head, tail)`（求两游标间环比字节距离）与 `pos_behind(a, b)`（在 `[0, cap_bytes]` 有效窗口内基于半环宽度 `pos_mod / 2` 判定先后顺序）。

#### 写入、读取、延迟批量回收与覆盖驱逐协议

```text
[写者 Publish / Loan]                          [读者 TryRecv / View]
  │                                              │
  ├─ CAS write_pos 预留帧（不跨环尾）            ├─ (覆盖 POD/Bytes) 无 pin 乐观拷贝 → 复查探针与游标
  │   · 环尾剩余 < fb：写 SKIP 跳环首(BipBuffer) │   (无损/竞争) 置 pin=pos|1 → seq_cst → 查 probe
  │   · 空闲不足：                               ├─ 拷贝/移出或返 View → 推进 node.cons_pos(单CAS/CAS g0)
  │       - 覆盖：持 sub 锁驱逐（不返 FULL）     ├─ 普通读清 pin（View 留至 umx_view_release 清）
  │       - 无损/竞争：锁内按需回收后再判 FULL   ├─ 若为竞争队列且尚有积压 → 唤醒下一待触发读者
  ├─ 写负载或交付 Loan 指针                      └─ 若 pos_dist(wp, rp) >= cap/2 或非 POD 读空 → 批量回收
  ├─ Loan 提交：失败先写尾 SKIP 再置 DATA；取消写 SKIP
  ├─ store_header(DATA | len, seq_cst)
  └─ (waiters_head.load(seq_cst) & ARMED) != 0 → 入 wait_stripe 纯唤醒
```

1. **写入、BipBuffer 回绕与 `Loan` 收缩闭环**：
   * `claim_frame()` 对 `write_pos` 执行 CAS，设帧步长 `fb = frame_stride(len)`；所有写入（拷贝、`Loan`、非 POD）均要求单帧字节物理连续，若当前到环尾剩余 `to_end < fb` 且可用空闲足够跳过尾部与新帧，写者原子推进并写入 `SKIP | to_end` 占位帧跳回环首 `offset = 0`。
   * 若 `claim_frame()` 判定物理空闲不足：
     * **无损 / 竞争队列**：不直接放弃，而是进入 `sub_stripe_mutex` 执行一次冷路径**按需回收**（仅回收已被所有读者消费的区域，不驱逐未读帧；`UMX_COMPETING` 写者可先无锁快判 `g0 == release_pos` 提前返回），再重判空间，仍不足才返回 `UMX_ERR_FULL`。
     * **覆盖队列（仅 POD / `Bytes`）**：进入 `sub_stripe_mutex` 执行驱逐，不因慢读者阻塞。
   * **`Loan` 提交与取消（仅限无损 / 竞争队列）**：`umx_loan` 遇 `QUEUE_OVERWRITE` 返回 `UMX_ERR_INVALID`（C++ 模板调用期 `static_assert` 拦截）。`umx_loan_send(loan, actual_len)` 对 `actual_len > loan->reserved` 返回 `UMX_ERR_SIZE`；计算 `actual_stride = frame_stride(actual_len)` 与 `reserved_stride = frame_stride(loan->reserved)`。当 `write_pos == claim_end` 时通过 CAS 回退 `write_pos` 释放废弃尾部；若 CAS 失败且 `reserved_stride > actual_stride`（差值必然 `>= payload_offset >= 4`），**先**在 `claim_pos + actual_stride` 写入 `SKIP | (reserved_stride - actual_stride)`（`release`），**再**在 `claim_pos` 写入 `DATA | actual_len`（`seq_cst`），保证任何观测到 `DATA` 帧头的读者与回收器随后必然读到合法 `SKIP` 而越过废弃尾部。`umx_loan_cancel` 写入 `SKIP | reserved_stride`（`seq_cst`）防队头阻塞。
2. **读取、`View` 与跨边界推进规则**：
   * 持有未释放 `View`（`node.pin != 0`）期间再调用 `try_recv` / `try_recv_view` 返回 `UMX_ERR_BUSY`。
   * **遇到 `00 = FREE` 帧头**：表示在途写者已预留 `write_pos` 但尚未提交帧头，所有读者与 `umx_sub_has_data()` 统一停止读取并返回 `UMX_ERR_EMPTY`（不跨过在途帧也不自旋）。
   * **覆盖队列（仅 POD 与 `Bytes`，无 `pin`、禁 `View`）**：读前不置 `pin`；循环读取当前 `pos = sub->cons_pos.load(acquire)`（不越过 `cons_pos` 私自跳至 `evict_pos`）：若已达 `write_pos` 或遇 `00 = FREE` 返回 `UMX_ERR_EMPTY`；读取帧头与负载执行乐观拷贝（常规走 `memcpy`，TSan 构建下走 4 B 原子 `umx_seqlock_copy()`），随后经 `umx_seqlock_read_barrier()` 复查 `evict_probe_pos` 与自身 `sub->cons_pos`；若 `pos_behind(pos, probe)` 成立或 `cons_pos != pos`（说明该区正被或刚被驱逐器拖动并记账），丢弃脏读并重读最新 `sub->cons_pos` 重试；否则以**单次 CAS** 将 `sub->cons_pos` 从 `pos` 推进到 `next_pos`（CAS 失败即刚被驱逐器超前拖动并记账，直接返回本次完整拷贝样本，无漏计也无双计）。
   * **无损广播 / 竞争队列（`pin` 保护，支持 `View`）**：读者先以 `seq_cst` 原子写置 `node.pin = pos | 1` → 以 `seq_cst` 原子读复查 `evict_probe_pos`（若被重定位则撤 `pin` 重试）→ 对定长/字节 POD 拷贝、通过内部 C++ 赋值回调执行拷贝赋值或移动赋值（`*dst = ...`，竞争队列先在 `pin` 保护下按帧步长 CAS 推进话题共享游标 `g0`，非 POD 源槽移出后留待回收统一析构）或交付只读 `umx_view_t`（`View` 保持 `pin` 至 `umx_view_release` 清零，释放后同样执行下述半环或非 POD 读空回收复查）。若非 POD 队列消费后发现 `next_pos == write_pos`（队列已空），或触发 `pos_dist(write_pos, release_pos) >= cap_bytes / 2`，则进入 `sub_stripe_mutex` 触发批量回收并析构已消费槽。
3. **订阅者初始化与 `UMX_START_TAIL` 安全起点**：
   * 订阅 `State`（`STATE_PP` / `STATE_OBJ`）时，`UMX_START_OLDEST` 置 `sub->last_gen = 0`，`UMX_START_TAIL` 置 `sub->last_gen = current_gen(ctrl)`；订阅队列时，`open_sub` 在 `sub_stripe_mutex` 内计算安全初始 `cons_pos`：`UMX_START_OLDEST` 在覆盖模式取 `evict_pos`，在无损广播取 `max(release_pos, g0)`，在竞争模式仅消费 `g0`（传入 `UMX_START_TAIL` 返回 `UMX_ERR_INVALID`）。
   * 调用 `open_sub(..., UMX_START_TAIL)` 时，为避免在途可收缩 `Loan` 提交回退 `write_pos` 导致 `cons_pos` 落入后续帧载荷内部，线程在 `sub_stripe_mutex` 内从上述安全起点沿已提交帧头（`DATA` / `SKIP`）前扫至首个 `00 = FREE` 帧或 `write_pos` 作为初始 `cons_pos`。
4. **单阶段批量回收与覆盖驱逐（`sub_stripe_mutex` 内执行，无锁外状态机）**：
   * **Pass 1 扫描与截断**：
     * *无损广播*：当 `subs_head != NULL` 时，求全部活跃订阅者的 `cons_pos` 与有效 `pin`（去掉最低位 `1`）的**最小值**作为 `candidate`（**忽略 `g0`**，避免被初始 `g0 = 0` 卡死）；仅当 `subs_head == NULL` 时令 `candidate = g0`。
     * *竞争消费*：求 `g0` 与全部活跃节点有效 `pin` 的最小值作为 `candidate`。
     * *覆盖驱逐*：按写者所需空闲缺口从 `release_pos` 起逐帧解析 `DATA`/`SKIP` 推进 `candidate`（因覆盖队列仅含 POD/`Bytes` 且读者无 `pin`，不夹紧在慢读者）。
     * **遇 `00 = FREE` 立即截断**：若在 `candidate` 推进前遇到 `00 = FREE` 未提交在途帧头，立即停止扫描，绝不锁内自旋等待未持锁的写者（覆盖队列若所有已提交空间都不足以容纳本次多写者并发中的新帧，则恢复探测线并返回 `UMX_ERR_BUSY`）。
   * **Pass 2 零重试 Dekker 不变式**：
     1. 公布候选边界：`evict_probe_pos.store(candidate, seq_cst)`（与读者 `seq_cst` 写入的 `pin` 形成全局可见序）。
     2. 单遍复查 `subs_head`（无须重试循环）：遍历链上所有活跃节点并以 `seq_cst` 读其 `pin`，将 `candidate` 夹紧到 `min(candidate, active_pin)`；若发生夹紧，写回 `evict_probe_pos.store(candidate, seq_cst)`。因遍历期间 `subs_head` 由 `sub_stripe_mutex` 保护不会新增节点，且任何后续读取旧 `p < candidate` 的读者必能观测到 `evict_probe_pos >= candidate > p` 并退让，因此单遍复查即闭合，不存在无限重试。
     3. 若回收空间为 0 或覆盖释放空间不足而提前退出，离开 `sub_stripe_mutex` 前必须将 `evict_probe_pos.store(release_pos, seq_cst)` 回退恢复。
   * **覆盖游标拖动与提交底线**：定义 `eff_gp = pos_behind(gp, release_pos) ? release_pos : gp`。覆盖模式下**先**遍历 `subs_head`，对所有 `pos_behind(eff_gp, candidate)` 的活跃订阅者用有界 CAS 循环将 `cons_pos` 从当前 `gp` 拖至 `candidate`（若期间读者自主推进仍落后于 `candidate` 则重算 `eff_gp` 重试 CAS；若读者已推进至 `>= candidate` 则该帧已被读者自己消费，直接退出不计丢弃）；仅在 CAS 成功将 `gp` 拖过 `candidate` 时由驱逐器独占累加 `dropped_bytes += (uint32_t)pos_dist(candidate, eff_gp)`（回绕 `uint32_t`，统计丢弃的环空间字节数）；全部订阅者拖动完成后**再**写 `evict_pos.store(candidate, release)`（后续新读必定观察到已更新的 `cons_pos >= candidate`，且读者绝不按临时 `evict_probe_pos` 静默跳帧）。
   * **析构与按载荷类型的最小清零**：在 `[release_pos, candidate)` 区间，对无损/竞争非 POD 对象逐帧调用 `dtor`；清零按 `elem_size` 区分：
     * **定长队列（`elem_size > 0`）**：帧头永远落在 `k * frame_stride` 固定对齐偏移、载荷不会被解析为帧头，因此**仅清零各已回收槽位的 `4 B` 帧头**（非 POD 与 `dtor` 融合在单次遍历内完成；TSan 下覆盖帧头以 4 B 原子存储归零），免除大结构体的无意义清零写流量与 D-Cache 污染；
     * **变长 `Bytes` 队列（`elem_size == 0`）**：对整段 `[release_pos, candidate)` 执行清零（跨环尾分两段；TSan 下覆盖清零走 4 B `_Atomic(uint32_t)` 写），防止残留用户字节在下轮被误判为 `DATA` 帧头。
   * **发布新底线**：`release_pos.store(candidate, release)`，随后推进 `advance_cursor_at_least(g0, release_pos)`。
5. **开机保留与 `1 → 0` 注销**：无损广播最后一个订阅者注销（`1 → 0`）时，在 `sub_stripe_mutex` 内先把 `g0` 推进到 `max(g0, exiter.cons_pos)` 再摘链（并对非 POD 队列强制回收已消费区间），防止后续新订阅者重复回放已读历史。

#### 回绕边界可测性与 8 类必测矩阵

在 64 位主机上 `pos_mod` 接近 `2^64`（32 位 MCU 上近 `4.00 GiB`），靠常规发送无法自然触达整圈回绕。生产核心头文件与静态库不编译任何测试注入钩子；测试工程 `tests/wraparound_test.cc` 直接利用 `include/umx/umx.h` 公开的 RAM 控制块在空队列/空状态时白盒预置游标与代号起点，完整验证以下 8 类必测回绕场景：

1. **非 2 的幂物理环尾回绕**：质数深度（`depth = 3/7/13`）与非 2 的幂字节容量（如 `100 B / 300 B`），验证贴尾免 `SKIP`、触发 `SKIP` 跳环首与连续多圈发收无越界；
2. **`pos_mod / 2` 与 `pos_mod → 0` 双回绕重合**：分别从 `base % cap == 0` 与 `!= 0` 出发，验证 `pos_off`/`pos_add`/`pos_dist`/`pos_behind` 及 `pos | 1` 跨界前后恒一致；
3. **`Loan` 跨环尾与跨 `pos_mod`**：收缩成功回退、收缩失败先写尾随 `SKIP` 再置 `DATA`、取消写 `SKIP` 及与 `UMX_START_TAIL` 并发不越界；
4. **跨 `pos_mod` 持 `View` / `pin` 回收与分段清零**：持 `pin` 夹紧在边界之前、释放后跨界推进且定长仅清 4 B 帧头 / `Bytes` 两段 `memset(0)` 不越界；
5. **覆盖队列跨 `pos_mod` 驱逐**：慢读者滞留 `pos_mod` 前被拖动到精确帧头、`dropped_bytes` 累加无误差、乐观拷贝重试丢脏读及多写者全 `FREE` 返回 `UMX_ERR_BUSY`；
6. **无损广播 `g0` 开机保留与 `1 → 0` 注销跨 `pos_mod`**：无订阅者写满保留、`UMX_START_OLDEST` 读回与注销推 `g0` 不重复回放；
7. **竞争队列多 worker 跨 `pos_mod`**：CAS 抢 `g0`、乱序释放 `View` 与 `std::unique_ptr` 移出及析构；
8. **双 `State` 引擎 `gen` 溢出回绕**：`STATE_PP`（30 位 `gen`）与 `STATE_OBJ`（26 位 `gen`）从溢出上限前 2 步跨越至 `1` 不误报 `UMX_ERR_EMPTY`、`umx_sub_t` 变更检测与唤醒正常触发。

### 双链通知机制与外部 `WaitAny` 插件

* **两条独立链与两套条带 PI 互斥锁**：
  * `waiters_head` 使用 `wait_stripe_mutex[UMX_WAIT_STRIPES]`，`subs_head` 使用 `sub_stripe_mutex[UMX_SUB_STRIPES]`（POSIX 主机默认各 4 桶，单核 MCU 默认各 1 桶；按 `(uintptr_t)topic->ram` 哈希取桶，通过 `pthread_once` 惰性初始化，每话题 `0 B` 锁开销）。两套核心条带锁**严禁互相嵌套**；持 `wait_stripe_mutex` 时仅允许调用不回调任何 UMX 核心锁的末端唤醒原语（设置等待事件条件并 `pthread_cond_signal` 或用户短唤醒回调）。
* **`ARMED` 边沿触发协议与 4 个公开唤醒钩子（0 B 额外话题 RAM）**：
  * 借用 `waiters_head` 指针最低 1 bit 作为 `UMX_WAIT_ARMED`（`bit 0 = 1` 表示链上存在未触发的等待节点）。
  * **热路径**：发布端在 `seq_cst` 提交数据后仅执行 `(waiters_head.load(seq_cst) & UMX_WAIT_ARMED) != 0` 判断；当无等待者或已唤醒尚未重装窗口内 `ARMED == 0` 时，直接走 **0 锁、0 RMW（Read-Modify-Write，读-改-写）快路径**。
  * **4 个公开唤醒钩子**：
    1. `umx_sub_has_data(const umx_sub_t *sub)`：无锁判可读。
    2. `umx_attach_waker(const umx_sub_t *sub, umx_wake_fn_t on_signal, void *ctx, umx_waker_reg_t *reg)`：持 `wait_stripe_mutex` 设 `reg->signaled = 0`、链入 `waiters_head` 并以 `seq_cst` 置 `UMX_WAIT_ARMED = 1`。
    3. `umx_detach_waker(umx_waker_reg_t *reg)`（单参数）：持 `wait_stripe_mutex` 摘除 `reg`，并基于剩余节点重新计算 `ARMED` 位；对于竞争队列，若检测到 `reg->signaled && umx_sub_has_data(sub)` 则在摘链同时自动保底转唤醒下一个未触发等待者（调用方无需手动维护布尔参数，不会因传参失误丢唤醒；内部 `umx_recv()` 共用「内部消费后不触发冗余唤醒的摘链路径」，保持常规线程池 `Recv` 无多余唤醒且无丢唤醒）。函数返回后确保不再有任何并发 `on_signal` 访问 `reg->ctx`。
    4. `umx_rearm_waker(umx_waker_reg_t *reg)`：供常驻回调工作线程在消费排空数据后重新激活边沿通知，持 `wait_stripe_mutex` 重置 `reg->signaled = 0` 并置 `ARMED = 1`（调用方随后必须执行一次 Dekker `umx_sub_has_data()` 复查；遇零值未初始化或未挂载句柄安全返回 `UMX_ERR_INVALID`）。
  * **竞争唤醒接力**：竞争队列发布方在 `wait_stripe_mutex` 内仅唤醒第 1 个 `signaled == 0` 的等待节点（置 `signaled = 1`；若已无剩余未触发节点则清除 `ARMED`）；任何 worker 消费一条消息后若发现 `pos_dist(write_pos, g0) > 0 && (waiters_head.load(seq_cst) & UMX_WAIT_ARMED) != 0`，再触发下一个等待者；广播发布一次唤醒全部未触发节点并清除 `ARMED`。

| 路径 | 同步原语 | 说明 |
| :--- | :--- | :--- |
| `State` 读 / 写（`ARMED == 0`） | 无锁（原子操作 + `seq_cst` 查 `waiters_head`） | 常态高并发热路径，0 互斥锁、0 唤醒系统调用（非 POD `State` 仅 `STATE_OBJ` 3 槽全占时返 `UMX_ERR_BUSY`） |
| `Queue` 未满写（`ARMED == 0`）与常规读（未达触发条件） | 无锁（原子 CAS + 乐观拷贝或 `pin`） | 不触碰 `sub_stripe_mutex` 与 `wait_stripe_mutex` |
| `ARMED == 1` 唤醒通知或常驻重装 | 短持 `wait_stripe_mutex` | 置 `signaled = 1`、更新 `ARMED` 位并调末端纯信号回调 |
| 满态覆盖驱逐 / 按需或半环回收 / 订阅增删重定位 | 持 `sub_stripe_mutex`（PI） | PI 消除低优先级持锁倒挂 |

* **外部多路等待插件 `components/umx_poll`（独立于核心）**：
  * `umx_poll_item_t` 持 `{ const umx_sub_t *sub, bool ready, umx_waker_reg_t _reg }`；`umx_waitset_t` 含防饥饿轮转游标 `cursor`、`initialized` 标志与不透明等待事件存储（`poll.h` 不暴露 `<pthread.h>`，由 `poll.c` 执行 `_Static_assert` 校验），配套幂等 `umx_waitset_init` / `umx_waitset_destroy` 释放 Zephyr/macOS 内核事件句柄；`ws == NULL` 时由 `umx_wait_any` 在栈上初始化临时等待事件并于返回前销毁。
  * `umx_wait_any(ws, items, count, timeout_ms, out_ready)` 完整时序：入口清零 `ready` 与可选 `*out_ready` → 从 `ws->cursor` 轮转初扫无锁 `umx_sub_has_data()` → 有就绪直接置位 `ready`、`*out_ready` 并推进 `cursor` 返回 → 全空时批量 `umx_attach_waker` → **执行第 2 轮全量 `umx_sub_has_data()` Dekker 复查**（任一就绪则立即逐一摘链返回，不进入睡眠）→ 按 `CLOCK_MONOTONIC`（macOS 走 `pthread_cond_timedwait_relative_np`）重算剩余超时在内部条件变量等待（布尔 `signaled` 合并多次触发，无信号量溢出与排空开销，自动重试 `EINTR`）→ 醒后扫描填充 `ready`/`*out_ready` 并逐一调用单参数 `umx_detach_waker(&items[i]._reg)` 完成摘链（注：当多个线程同时以 `umx_wait_any` 共享监听同一竞争队列且仅 1 路就绪时，自动保底接力最多令 1 个空闲 worker 醒来得 `EMPTY` 后安全重睡，换取公开 API 零参数错用风险）。

### POSIX 平台依赖与线程上下文边界

* **直接依赖标准 POSIX**：核心与 `components/umx_poll` 直接采用 `<pthread.h>` 与 `<time.h>`（私有实现收敛于 `src/umx_os_posix.h`，严禁出现在公开头 `include/umx/` 与 `components/umx_poll/include/` 中），原生覆盖 **Linux、macOS、Zephyr（`CONFIG_POSIX_API=y`）与 Apache NuttX（POSIX）** 四个目标平台。
* **惰性初始化与错误降级**：
  * `pthread_once(&g_stripes_once, init_stripes)` 在 0 C++ 静态构造、0 `__cxa_guard_*` 与免手调全局初始化的前提下保证条带互斥锁数组只初始化一次；
  * 互斥锁先包含 `<unistd.h>` 与 `<pthread.h>`，在 `#if (defined(_POSIX_THREAD_PRIO_INHERIT) || defined(PTHREAD_PRIO_INHERIT)) && !defined(__ZEPHYR__)` 条件内优先配置 `PTHREAD_PRIO_INHERIT`（遇 `ENOTSUP` / `EPERM` 降级普通 `pthread_mutex_t`）；Zephyr 下 `k_mutex` 已原生内置 PI 且 POSIX 子系统未实现 `pthread_mutexattr_setprotocol`，直接传 `NULL` 属性初始化；
  * 阻塞等待统一基于栈上条件等待事件 `umx_wait_event_t`（`pthread_mutex_t + pthread_cond_t + bool signaled`），在 Linux / Zephyr / NuttX 上设置 `CLOCK_MONOTONIC`（macOS 使用 `pthread_cond_timedwait_relative_np`），按剩余绝对截止时间自动重试 `EINTR`，不受系统墙钟跳变影响且绝不耗尽匿名信号量计数。
* **可观测性收敛**：核心仅保留有真实业务需求的诊断函数 `umx_sub_dropped_bytes`（存在于订阅者句柄 `umx_sub_t` 中，0 话题 RAM 增量与 0 热路径原子计费），其余分级统计与跟踪钩子移出核心至 `Future Improvements`。

### C11 / C++17 声明宏与完整 API 契约

#### 宏族与跨编译单元（TU）校验

* **2 组全局跨 TU 声明定义宏**（同样支持 C POD、C++ POD 与 C++ 非 POD，保持宏签名不暴露容量与模式以避免调参引发全工程重编）：
  * 头文件声明与引用：`UMX_DECLARE_TOPIC(name, Type)`（2 参数，生成 `typedef Type umx_type_##name;` 与 `extern "C"` 块内 `const umx_topic_t umx_topic_##name;`）、`UMX_DECLARE_BYTES(name)`（1 参数）及话题引用宏 `UMX_ID(name)`（在 C11 展开为 `(&umx_topic_##name)`；在 C++17 展开为 `umx::TopicTag<umx_type_##name>{&umx_topic_##name}` 或 `umx::BytesTag{&umx_topic_##name}`，可隐式转换为 `const umx_topic_t *` 并供 `umx::Advertise`/`Subscribe`/`StateGet` 做编译期类型推导与校验）。
  * 单 `.c`/`.cpp` 定义：`UMX_DEFINE_TOPIC(name, Type, depth [, mode] [, UMX_INIT(...)])` 与 `UMX_DEFINE_BYTES(name, bytes [, mode])`。
    * `depth == 1`（须为字面量 `1` 且未传队列模式）展开为 `State`：C POD 与 C++ POD 展开为 `STATE_PP`，可选 `UMX_INIT(...)` 编译期填入 `slots[0]` 并置 `gen = 1` 入 `.data`；C++ 非 POD 借助原始 `alignas(...) unsigned char` 字节槽直接零初始化入 `.bss`（`0` 运行期静态构造、`0 __cxa_guard_*`、`0` 主函数前堆分配），编译期 `static_assert` 拒绝非 POD 传入 `UMX_INIT(...)`。
    * `depth > 1` 默认 `UMX_OVERWRITE`（仅 POD；队列一律禁止传入 `UMX_INIT(...)`，由 `_Static_assert` / `static_assert` 编译期拒绝）；C++ 非 POD 须显式传 `UMX_LOSSLESS` 或 `UMX_COMPETING`（只移动类型仅允许 `UMX_COMPETING`）；`cap_bytes <= UINTPTR_MAX / 4` 由 `_Static_assert` / `static_assert` 检查。
    * **C++ 非 POD 宏退出清扫**：`UMX_DEFINE_TOPIC` 在 C++ 下附带定义于 `include/umx/umx.h`（`#ifdef __cplusplus` 块）的轻量化双参数模板守卫 `[[maybe_unused]] static const umx::detail::NonPodDtorGuard<&umx_topic_##name, !std::is_trivially_copyable<Type>::value>`（`constexpr` 零构造：POD 特化为空结构无析构开销；非 POD 在宿主退出时调用内部析构清扫全部已构造 `State` 槽及已消费前未回收队列帧，保障 `ASan (detect_leaks=1)` 0 泄漏；MCU 构建直接依托编译器标准参数 `-fno-use-cxa-atexit`，实测生成 0 个 `atexit`/`__cxa_atexit` 调用与 0 节 `.init_array` 表项，无需额外构建开关）。
* **局部 / 成员多实例声明**：
  * **C11**：`UMX_TOPIC_STORAGE(Type, depth)` 与 `UMX_BYTES_STORAGE(bytes)`（`depth == 1` 按 `umx_state_pp_ram_t` + `2 × align_up(sizeof(Type), max(4, alignof(Type)))` 精确计算缓冲，避免双槽越界），配合 `UMX_TOPIC_INIT(&st, mode)` 与 `UMX_BYTES_INIT(&st, mode)`（宏底层调用内部 `umx_topic_init_internal(...)`；存储声明宏在编译期校验 `depth >= 1`、`bytes >= 8` 与 `buf_bytes <= UINTPTR_MAX / 4`，初始化宏在运行期校验 `NULL`、`mode <= UMX_COMPETING` 及 `depth == 1` 仅允许 `UMX_OVERWRITE` 否则返回 `NULL`，要求 `st` 实参无副作用；初始化后的存储含自指针，生命周期内**禁止按位拷贝或 `memmove`**）。
  * **C++17**：`umx::Topic<T, Depth, Mode>` / `umx::BytesTopic<Bytes, Mode>` 封装定长/字节缓冲并在 `~Topic()` 中无条件确定性析构全部残留非 POD 元素（适用于全部宿主与 MCU 局部/类成员生命周期，禁用拷贝/移动构造与赋值）。

```c
/* === 宏与局部存储声明示意 === */
UMX_DECLARE_TOPIC(pid_cfg, PidParam);
UMX_DECLARE_TOPIC(log_q,   LogEntry);
UMX_DECLARE_BYTES(rx_stream);

UMX_DEFINE_TOPIC(pid_cfg,   PidParam, 1, UMX_INIT({1.0f, 0.1f, 0.0f}));
UMX_DEFINE_TOPIC(log_q,     LogEntry, 32, UMX_LOSSLESS);
UMX_DEFINE_BYTES(rx_stream, 65536, UMX_LOSSLESS);

typedef struct { UMX_TOPIC_STORAGE(TaskMsg, 32) jobs; } c_pool_t;
const umx_topic_t *q = UMX_TOPIC_INIT(&pool.jobs, UMX_COMPETING);
```

#### 完整 C11 19 核心函数原型、7 错误码与 C++17 薄壳契约

* **7 个核心错误码（`umx_err_t`）**：`UMX_OK = 0`、`UMX_ERR_EMPTY`、`UMX_ERR_FULL`、`UMX_ERR_BUSY`、`UMX_ERR_TIMEOUT`、`UMX_ERR_INVALID`、`UMX_ERR_SIZE`（内部统一重试 POSIX `EINTR`，不对外泄漏信号中断错误码）。
* **常量与零值句柄初始化宏**：`UMX_NO_WAIT = 0`、`UMX_WAIT_FOREVER = -1`、`UMX_MS(n)`（`int32_t`）；起点枚举 `umx_start_t` 含 `UMX_START_OLDEST` 与 `UMX_START_TAIL`；队列模式常量 `UMX_OVERWRITE`、`UMX_LOSSLESS`、`UMX_COMPETING`；栈值句柄零值宏 `UMX_PUB_INIT`、`UMX_SUB_INIT`、`UMX_LOAN_INIT`、`UMX_VIEW_INIT`、`UMX_WAKER_REG_INIT`。
* **清理与重装幂等性**：`umx_close_pub`、`umx_close_sub`、`umx_loan_cancel`、`umx_view_release`、`umx_detach_waker` 对 `UMX_*_INIT` 零值句柄或重复调用均安全空操作并返回 `UMX_OK`；`umx_rearm_waker` 遇未挂载或零值 `reg` 安全返回 `UMX_ERR_INVALID`。

```c
/* === C11 19 个公开核心函数（含 4 个唤醒钩子）与回调类型 === */
typedef void (*umx_wake_fn_t)(void *ctx);

umx_err_t umx_open_pub(const umx_topic_t *topic, umx_pub_t *out_pub);
umx_err_t umx_close_pub(umx_pub_t *pub);
umx_err_t umx_open_sub(const umx_topic_t *topic, umx_start_t start, umx_sub_t *out_sub);
umx_err_t umx_close_sub(umx_sub_t *sub);

umx_err_t umx_publish(umx_pub_t *pub, const void *data, uint32_t len);
umx_err_t umx_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len);
umx_err_t umx_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len, int32_t timeout_ms);
umx_err_t umx_state_get(const umx_topic_t *topic, void *dst, uint32_t dst_cap);

umx_err_t umx_loan(umx_pub_t *pub, uint32_t max_len, umx_loan_t *out_loan);
umx_err_t umx_loan_send(umx_loan_t *loan, uint32_t actual_len);
umx_err_t umx_loan_cancel(umx_loan_t *loan);
umx_err_t umx_try_recv_view(umx_sub_t *sub, umx_view_t *out_view);
umx_err_t umx_view_release(umx_view_t *view);

umx_err_t umx_wait(const umx_sub_t *sub, int32_t timeout_ms);
bool      umx_sub_has_data(const umx_sub_t *sub);
umx_err_t umx_attach_waker(const umx_sub_t *sub, umx_wake_fn_t on_signal, void *ctx, umx_waker_reg_t *reg);
umx_err_t umx_detach_waker(umx_waker_reg_t *reg);
umx_err_t umx_rearm_waker(umx_waker_reg_t *reg);

uint32_t  umx_sub_dropped_bytes(const umx_sub_t *sub);
```

* **C++17 薄壳与核心内部桥接边界（`include/umx/topic.hpp`）**：
  * 核心自身以纯 C11 编译（无 C++ 依赖），非 POD 的原地构造/拷贝/移动/析构及 `umx::Subscriber` 移动重定位通过内部回调接口接入 C11 核心（不列入用户态 19 函数清单，具体符号见 `Detailed Implementation Plan`）。
  * C++17 公开接口与 C11 1:1 对齐，统一返回 `umx::Err`（输出传指针）：

```cpp
// === C++17 核心薄壳公开签名摘要 ===
template <typename T, size_t Depth, Mode M = Mode::kOverwrite> class Topic; // 提供 tag() / raw() / operator const umx_topic_t *()，禁拷贝/移动
template <size_t Bytes, Mode M = Mode::kOverwrite> class BytesTopic;

template <typename T> Publisher<T>   Advertise(TopicTag<T>) noexcept;
template <typename T, size_t Depth, Mode M> Publisher<T> Advertise(const Topic<T, Depth, M> &) noexcept;
inline BytesPublisher                Advertise(BytesTag) noexcept;
template <size_t Bytes, Mode M> BytesPublisher Advertise(const BytesTopic<Bytes, M> &) noexcept;

template <typename T> Subscriber<T>  Subscribe(TopicTag<T>, Start = Start::kOldest) noexcept;
template <typename T, size_t Depth, Mode M> Subscriber<T> Subscribe(const Topic<T, Depth, M> &, Start = Start::kOldest) noexcept;
inline BytesSubscriber               Subscribe(BytesTag, Start = Start::kOldest) noexcept;
template <size_t Bytes, Mode M> BytesSubscriber Subscribe(const BytesTopic<Bytes, M> &, Start = Start::kOldest) noexcept;

template <typename T> Err StateGet(TopicTag<T>, T *dst) noexcept;
template <typename T, size_t Depth, Mode M> Err StateGet(const Topic<T, Depth, M> &, T *dst) noexcept;

// Publisher<T>（POD 限 Loan；Emplace 通过内部构造回调直写目标槽/帧）
Err Publish(const T &msg) noexcept;  Err Publish(T &&msg) noexcept;
template <typename... Args> Err Emplace(Args &&...args) noexcept;
Err Loan(Loan<T> *out) noexcept;     // static_assert(is_trivially_copyable_v<T>)
// BytesPublisher（无 Emplace）：Publish(const void *data, uint32_t len), Loan(uint32_t max_len, BytesLoan *out)
bool valid() const noexcept;         Err Close() noexcept;  umx_pub_t *native_handle() noexcept;

// Subscriber<T>（O(1) 锁内移动构造与赋值；View<T>::data() 为 const T *）
Err TryRecv(T *dst) noexcept;        Err Recv(T *dst, int32_t timeout_ms) noexcept;
Err TryRecvView(View<T> *out) noexcept;
// BytesSubscriber: TryRecv(void *, uint32_t, uint32_t * = nullptr), Recv(void *, uint32_t, uint32_t *, int32_t), TryRecvView(BytesView *)
Err Wait(int32_t timeout_ms) const noexcept;
bool HasData() const noexcept;       uint32_t DroppedBytes() const noexcept;
bool valid() const noexcept;         Err Close() noexcept;  const umx_sub_t *native_handle() const noexcept;
```

* **跨 TU 误用保护**：定义宏与 C++ 模板直调在编译期以 `_Static_assert` / `static_assert` 拦截非法模式组合；经 2 参数 `UMX_DECLARE_TOPIC` / 1 参数 `UMX_DECLARE_BYTES` 跨文件误调（例如对 `State` 调 `Loan`、对 `Queue` 调 `StateGet`、对 `UMX_OVERWRITE` 调 `Loan`/`TryRecvView`、对 `UMX_COMPETING` 传 `UMX_START_TAIL`）统一由内核返回 `UMX_ERR_INVALID`。

## Alternatives Considered

以下记录构思与架构权衡阶段评估后未采用的方案与技术原因。

### Alternative A：继续依赖 `zeroring` 作为底层引擎

* **Pros**：直接复用既有的变长帧环、pin 回收、尾部收缩与跨平台回归验证。
* **Cons**：传递包含的 12 个 `zeroring` 头文件占 `7,009` 行，叠加 UMX 上层合计超过 `15,300` 行；`MpmcRingCore` 单控制头在 Cortex-M3 占 `168 B`（x86-64 `576 B`）；容量强制向上取 2 的幂最坏造成近 50% 静态 RAM 浪费；同时携带 `TicketSerializer`（并发扫尾票据串行器）、动态 `PinChunk`/`GroupChunk`（堆扩容节点块）、多竞争组表与批量接口等核心不使用的机制。
* **Reason for Rejection**：无法满足自包含核心 `<= 3,000` 行（目标 `~2,500` 行）、Cortex-M3 `.text + .data <= 25 KiB` 与单话题 `24–28 B` 元数据目标，跨库排查链路也较长；改为吸收其已验证的数据平面算法重写自包含核心。

### Alternative B：核心保留 `NotifyHub`、`umx_c.cc` 堆包装、`ProcessRegistry`、话题级 `close`、`umx_pal`、`umx_loop` 与 `umx_wq`

* **Pros**：内置后台线程与工作队列可提供现成线程池/定时器抽象，支持按字符串名运行期查找话题及非 POSIX RTOS 独立适配。
* **Cons**：`NotifyHub` 单模块 `1,592` 行，含后台线程、控制锁与同步确认注销队列；`src/api/umx_c.cc`（`512` 行、`2.3 KiB` Flash）与非 POD 桌面溢出槽依赖堆分配；全局字符串 `ProcessRegistry` 增加 `.rodata` 膨胀与查表路径；`components/umx_pal` 与核心形成双重平台层；`components/umx_loop` 与 `components/umx_wq` 在全部 5 条 CUJ 与 9 项示例中均无业务需求（其中将 `umx_wq` 强改为无锁 MPSC 混合链还会引入侵入式 `~WorkItem::CancelAndWait()` 无后台消费线程时的死锁隐患）。
* **Reason for Rejection**：违反零堆、零核心后台线程与最小模块面约束；一并删除 `components/umx_pal`、`components/umx_loop` 与 `components/umx_wq`，异步回调示例由业务工作线程直接绑定公开唤醒钩子实现，话题通过编译期符号指针直达。

### Alternative C1：全无锁等待/订阅链（两相宽限期、`atomic<shared_ptr>` COW、Hazard/EBR）与 `TicketSerializer`

* **Pros**：在摘链、通知遍历和清扫路径避免使用互斥锁。
* **Cons**：两相宽限期无锁链表曾检出 4 类并发隐患（先等后摘 UAF、单计数器饥饿、析构期条件变量 UAF、C++ 移动重定位与驱逐拖动竞态），验证与排查复杂度高；`std::atomic<std::shared_ptr<T>>` 在主流 C++ 标准库底层退化为锁桶且依赖堆分配，ARMv7-M 也缺乏 64 位双字分离计数原子；`TicketSerializer` 在低优先级清扫线程被抢占时会使覆盖写者自旋失败触发假满。
* **Reason for Rejection**：不采用无锁管理链与宽限期回收；采用 `ARMED` 无锁快路径 + 双链分离 + 全局条带 PI 互斥锁 + 单阶段互斥回收，热路径无锁，冷路径互斥串行避免 UAF 与宽限期饥饿。

### Alternative C2：每话题固定槽位/位图、每话题 wait_event、全局扫描表或合并双链

* **Pros**：固定槽位数组可纯无锁且零堆；每话题独立条件变量结构简单；全局扫描表每话题 RAM 近似 0。
* **Cons**：固定槽位或 `.bss` 位图对并发参与者施加硬上限且闲置时浪费静态 RAM；每话题配事件句柄在话题数较多时消耗过多 RAM 与 RTOS 内核句柄；全局扫描表产生 `O(全局等待数)` 扫描并引起单锁竞争；合并 `subs_head` 与 `waiters_head` 会因存在订阅者而使链表常驻非空，破坏发布端无等待无锁快路径。
* **Reason for Rejection**：采用双链分离 + 栈上侵入式 `umx_waker_reg_t` + 订阅句柄内嵌节点 + `ARMED` 位边沿触发，满足并发无上限与每话题 `4 B` 等待指针开销。

### Alternative D1：双平面环、定粒度多槽（`ByteSlotPubSubRing`）、强制 2 的幂容量或跨环尾拷贝

* **Pros**：双平面索引规整；2 的幂容量可直接位掩码取模；跨环尾拷贝可避免 `SKIP` 填充。
* **Cons**：以 `64 KiB` 字节区传输 `20–200 B`（均值 `100 B`）消息为例：按每条 `16 B` 描述符配最小消息（`20 B`）上限需 `52 KiB` 描述符 RAM，按均值（`100 B`）配描述符则在 `20 B` 消息突发时字节区仅利用约 `20%`；定粒度槽 `ByteSlotPubSubRing`（`G = 32 B`、含槽头需 `5 × 32 = 160 B` 存 `100 B` 消息）空间利用率仅 `62%` 且单帧受限于半环；强制 2 的幂在需要 `40 KiB` 时须配 `64 KiB`；跨环尾拷贝会破坏帧物理连续性并无法支持 `View` 指针。
* **Reason for Rejection**：采用内联 `4 B` 帧头字节环 + BipBuffer 不跨环尾 `SKIP` + 非 2 的幂对齐精确容量（100 B 消息空间利用率达 `96%`）。

### Alternative D2：独立 Hazard/Pin 表开放覆盖 `View`/`Loan`/非 POD、自创每帧标志位、`Loan` 栈暂存或 `[0, 2·cap)` 位置模

* **Pros**：Pin 表看似可支持覆盖 `View`；`Loan` 栈暂存可用于无备用槽引擎；`[0, 2·cap)` 模形式较简单。
* **Cons**：独立 Pin 表受限于定长上限或堆扩容；覆盖队列若开放 `View`、`Loan` 或需 `pin` 的非 POD 类型，在慢读者停顿期间会阻塞覆盖驱逐并迫使写者返回 `UMX_ERR_FULL`，违背「覆盖逻辑不允许失败」与 TSan 无数据竞争要求；`Loan` 栈暂存违背借用队列帧指针语义；自创每帧 `DONE` 位缺乏既有并发验证；`[0, 2·cap)` 在小环高并发抢占下（读者停顿恰好跨越 `2·cap` 绕回原数值）存在真实 CAS ABA 覆写漏洞。
* **Reason for Rejection**：取消 Pin 表将 `pin` 内嵌于订阅者节点；`UMX_OVERWRITE` 限定为 POD/`Bytes` 且关闭 `Loan` 与 `View`；`Loan` 仅直接指向环帧；位置模采用 `[0, k·cap)` 覆盖至 `UINTPTR_MAX` 最大整倍数。

### Alternative E：`State`（`depth == 1`）采用 1× Seqlock、1× 单字原子槽、10 位压缩计数、写者条件变量阻塞或开放 `Loan`

* **Pros**：`1×` Seqlock 只占单份负载；`1×` 单字原子槽对 `<= 4 B` 标量省 `4 B`；10 位压缩计数可将非 POD 元数据压到 `12 B`；`STATE_OBJ` 满槽让写者阻塞可避免极端情况返回 `UMX_ERR_BUSY`；开放 `Loan` 可少一次拷贝。
* **Cons**：1× Seqlock 在严格固定优先级单核 RTOS 上高优先级读者抢占写者自旋会死锁；`1×` 单字原子槽无法在严格 ISO C11/C++17 下将 `float`/结构体 `UMX_INIT` 零构造进整型原子 `.data`，且 32/64 位平台多写 `BUSY` 行为分裂；10 位压缩计数隐含单槽 `1,023` 并发读者上限；非 POD `State` 若让写者挂入等待链阻塞不仅迫使 `waiters_head` 与 `release_slot_ref` 增加写者角色过滤与 `seq_cst` 唤醒，还会使无超时参数的 `umx_publish()` 持 `writing = 1` 在无 PI 条件变量上无限期挂起；`State` 开放 `Loan` 会造成跨平台行为分裂且漏交会锁死 `writing` 位。
* **Reason for Rejection**：所有 POD `State` 统一收敛为 `2×` Ping-Pong（`STATE_PP`），非 POD 采用 3 槽 + `slot_refs[3]`，饱和时立即返 `UMX_ERR_BUSY` 保持全库发布永不阻塞且读释放纯无锁；禁用 `State` `Loan` 与动态字节区。

### Alternative F：核心内置多路复用（`WaitAny` / `epoll` / `SYS_futex_waitv`）与 2 参数摘链布尔标志

* **Pros**：内置多路等待或 Linux `futex_waitv` 可减少外部头文件封装；`umx_detach_waker` 暴露显式接力布尔参数可省去 `umx_wait_any` 监听竞争队列时的 1 次多余尝试唤醒。
* **Cons**：核心内置 `WaitAny` 会增加核心行数与 Flash；`SYS_futex_waitv` 仅限 Linux 5.16+；把批处理接力优化以裸布尔参数塞进公开 C11 核心 API 会让普通订阅者与回调用户承担传错丢唤醒的风险。
* **Reason for Rejection**：核心仅提供单话题 `umx_wait` 与 4 个公开唤醒钩子（含单参数安全接力的 `umx_detach_waker` 与 `ARMED` 边沿唤醒），`WaitAny` 及未来扩展均保留为外部插件。

### Alternative G：按 `STATE`/`QUEUE`/`BYTES` 拆 3 组宏、多参数 `DECLARE` 宏、C++ 禁宏或返回 `std::optional`

* **Pros**：多参数 `DECLARE` 可前置更多跨文件编译检查；`std::optional<T>` 语法简短。
* **Cons**：3 组宏在 `depth` 于 `1` 和 `> 1` 间切换时必须改宏名；多参数 `DECLARE` 导致调参修改全工程重编；C++ 非 POD 若禁止 `UMX_DEFINE_TOPIC` 宏会破坏单宏跨类型声明体验；`std::optional` 掩盖 `kEmpty`/`kBusy`/`kInvalid`/`kSize` 且不适配零拷贝写入。
* **Reason for Rejection**：统一为 2 组宏（2 参数 `UMX_DECLARE_TOPIC` + 1 参数 `UMX_DECLARE_BYTES`，配合通用 `UMX_DEFINE_*` 且 C++ 非 POD 借助 `NonPodDtorGuard` 共享同一宏入口）与三层校验；C++17 统一返回 `umx::Err`。

---

## Non-Functional Requirements

### 内存、代码体积与热路径边界

* **核心代码行数门禁**：物理行（`wc -l`）统计 `include/umx/{umx.h,topic.hpp}` 与 `src/umx_*.{h,c}`（含内部 POSIX 辅助 `src/umx_os_posix.h`，不含 `components/umx_poll`），硬上限 `<= 3,000` 行、目标 `~2,500` 行（当前拆解预估 `~2,000–2,300` 行），纳入 CI 自动门禁。
* **Cortex-M3 Flash 门禁**：以 `arm-none-eabi-gcc -mcpu=cortex-m3 -mthumb -mabi=aapcs -Os -std=c11 -ffunction-sections -fdata-sections` 编译 C11 核心产物（`umx_stripes.o` + `umx_state.o` + `umx_queue.o` + `umx_api.o`），合计 `.text + .data <= 25 KiB（25,600 B）`（对比基线 `.text = 39,623 B`，基线未单独剥离 `.data`），并联合 `arm-none-eabi-g++ -Os -std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit` 模板探测目标纳入 CI 自动化校验。
* **RAM 与零堆门禁**：单话题控制块精确对齐前述布局账本（全局条带锁每话题 `0 B`），测试校验核心全链路 `0` 次 `malloc`/`calloc`/`realloc`/`free`/`operator new` 调用。
* **热路径无锁边界**：`State` 读/写、未满队列写、`(waiters_head & UMX_WAIT_ARMED) == 0` 下的发布与未达半环/非 POD 排空触发条件的常规读取均为无锁；仅在触发唤醒、按需/半环回收、满态覆盖驱逐与订阅管理时短持条带 PI 互斥锁。全库 `umx_publish()` 非阻塞返回。

### 可移植性、ABI 洁净度与编译器约束

* **语言标准与链接零耦合**：C11 核心须以 `-std=c11 -Wall -Wextra -Werror` 零告警编译，纯 C11 消费端链接 `libumx.a` 不再需要 `LINKER_LANGUAGE CXX` 或 `libstdc++`；C++17 头文件薄壳须以 `-std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wshadow -Werror` 零告警编译。
* **ARMv7-M 符号门禁**：`arm-none-eabi-nm` 校验核心产物与 C++17 探测目标含 `0` 条 `__atomic_*_8` 与 `0` 个 `__cxa_guard_*`；`arm-none-eabi-strings` 校验 `.rodata` 含 `0` 条 `PRETTY_FUNCTION` 或话题 C++ 类型名泄露；MCU 构建依托标准 `-fno-use-cxa-atexit` + `--gc-sections` 保持 0 条 `atexit` 与 0 节 `.init_array` 表项。
* **公开头文件隔离**：`include/umx/umx.h`、`include/umx/topic.hpp` 与 `components/umx_poll/include/umx_poll/poll.h` 严禁包含 `<pthread.h>`、`<time.h>` 或 `zeroring` 头文件。
* **无硬件除法 MCU 性能说明**：`pos_off(p)` 在 Cortex-M3 及以上执行硬件 `UDIV`（约 2–12 周期）；在无硬件除法的 Cortex-M0/M0+ 等架构上当前版本直接依赖编译器软件除法（2 的幂位掩码编译分支保留至 `Future Improvements`）。

### 并发安全与调用方契约

* **Sanitizer 与死锁防护**：全部单元测试、8 项主机端到端示例、RTOS 冒烟套件及 8 类回绕边界测试须在 `Release`、`ASan + UBSan`（`detect_leaks=1:halt_on_error=1`）与 Clang `TSan`（启用 4 B 原子 `umx_seqlock_copy()` 与显式 `seq_cst` 原子操作，无 `-Wtsan` 告警）下零错误通过；GTest 断言严格使用 `ASSERT_*`，全部进程与 QEMU 任务在 `timeout` 下执行。
* **调用方契约边界（须写入 API 注释）**：
  1. 已打开的 `umx_sub_t` 句柄与已初始化的局部/成员存储（`UMX_TOPIC_STORAGE` / `umx::Topic`）均包含或接入双向链及自指针，生命周期内**禁止按位拷贝或 `memmove`**（仅 C++ `umx::Subscriber` 提供内部锁保护的 `O(1)` 移动构造/赋值）；且持有未释放 `View`（`pin != 0`）期间严禁移动或销毁所属 `Subscriber`（否则 `umx_sub_relocate_internal` / `umx_close_sub` 立即返回 `UMX_ERR_BUSY`）。
  2. 放入无损/竞争队列的非 POD 对象析构函数 `~T()` 内严禁同步调用任何 UMX 核心 API（避免不可重入互斥锁自死锁）。
  3. 经 `umx_attach_waker` 注册的 `on_signal` 回调在核心持通知锁期间运行，只允许非阻塞、O(1) 的纯唤醒操作（如条件变量信号或无锁标志置位），禁止阻塞、堆分配或再入任何 UMX 核心 API。
  4. 所有核心与插件 API 均为线程上下文语义，严禁从硬件 ISR 直接调用。

### 发布、CI 修复与回滚策略

* **CI 同步迁移与门禁接入**：本重构允许不保留旧版历史 API 兼容垫片；重构期间同步将 [tests.yml](../../.github/workflows/tests.yml)（`minsize-and-install`）与 [release.yml](../../.github/workflows/release.yml) 中已废弃的 `umx/node.h` 中的 `umx::Node` 类、`umx_node_create/destroy` 符号及旧 `umx::umx_wq` 消费端验收迁移为新 C11（纯 C 链接）与 C++17（`umx::umx` + `umx::umx_poll`）验收，并接入 `core-gates` 体量/符号门禁（POSIX RTOS QEMU 回归依托本地 Zephyr/NuttX SDK 环境执行）。
* **分阶段推进与回滚**：基线状态锁定在 commit `57913d3`，每个主机演进阶段均须独立保持主机 CMake 构建、主机测试/示例与安装目标可编译通过，RTOS 回归紧接于 Phase 3 完成迁移并验证（见下方 `Detailed Implementation Plan`）；任一阶段门禁失败即可按阶段 `git revert` 或整体回退至 `57913d3`，保持主干分支与发布产物始终可编译可验证。

## Risks & Limits / Mitigations

1. **单阶段锁内 `~T()` 析构与 `Bytes` 清零耗时**：
   * *风险/限制*：保持简单的单阶段 `sub_stripe_mutex` 锁内回收，持锁执行遍历、`~T()`（仅无损/竞争）与清零；单核 MCU 默认 1 桶配置下大尺寸 `Bytes` 环清零会短暂阻塞其他话题冷路径，若 `~T()` 同步回调 UMX API 还会引发自死锁。
   * *缓解*：覆盖队列限定仅 POD/`Bytes`（无 `~T()` 与 `pin`）；定长队列（`elem_size > 0`）仅清零每槽 `4 B` 帧头而非全载荷区间，大幅缩减锁内写耗时；契约明文禁止 `~T()` 重入 UMX API；对多话题冷路径延迟敏感的系统可通过编译选项 `UMX_SUB_STRIPES` 增配桶数（如 `2` 或 `4`）。
2. **非 POD `State` 极窄 3 槽饱和边界**：
   * *风险/限制*：当且仅当至少 `2` 个慢读者在未释放前分别卡在 `2` 个历史旧槽的拷贝构造内部、同时有新一轮写入尝试抢占第 3 槽时，`umx_publish()` 立即返回 `UMX_ERR_BUSY`。
   * *缓解*：单个慢读者绝不会占满 3 槽；避免无超时阻塞与优先级反转；对最坏写入成功率要求极高且包含大型非 POD 状态的场景，建议传递 `std::shared_ptr<const T>`（O(1) 拷贝）或改用 POD 结构体 + `STATE_PP`。
3. **多写者极小覆盖队列全 `FREE` 极值**：
   * *风险/限制*：单发布者覆盖队列绝不会因空间不足返回失败；仅当极小环内大量并发发布者同时抢占 `write_pos` 并在提交 `DATA` 前全部挂起，使整环物理区间全被未提交的 `00 = FREE` 帧占满（物理上没有可驱逐的旧帧）时，驱逐器绝不自旋死等而是立即返回 `UMX_ERR_BUSY`。
   * *缓解*：在队列设计容量时保证 `depth >= 并发发布线程数 + 1` 即可完全避免。
4. **未提交/泄漏 `Loan` 与 `View` 引发队头阻塞（HOL）**：
   * *风险/限制*：无损/竞争队列中未调用 `Send`/`Cancel` 的挂起 `Loan`（`FREE` 帧头）或长期不释放的 `View`（`pin`）会阻塞后续消息读取与环回收推进；订阅者数不设上限意味着回收与遍历锁内耗时呈 `O(N_sub)` 线性增长。
   * *缓解*：C++ `umx::Loan` 与 `umx::View` 在 RAII 析构时分别自动调用 `umx_loan_cancel` 与 `umx_view_release`；C11 侧对所有清理函数提供 `UMX_*_INIT` 幂等保障，配合 `goto cleanup` 防漏释放。
5. **覆盖读端 `dropped_bytes` 口径与 `uint32_t` 回绕边界**：
   * *风险/限制*：`umx_sub_dropped_bytes()` 返回的 32 位无符号计数值累计的是丢弃的环空间字节数（含 `4 B` 帧头、对齐填充与 `SKIP`），在 4 GiB 累计丢弃后自然回绕；非单调读取需差值比较。
   * *缓解*：仅由 `sub_stripe_mutex` 内的驱逐器通过 O(1) 间隔累加原子更新（读者单次 CAS 失败无需自算丢弃量），消除双计与漏计；接口注释明确环空间字节口径与 `uint32_t` 差值对比规则。
6. **`cap_bytes` 硬上界与 32 位 `gen` 回绕窗口**：
   * *风险/限制*：`cap_bytes > UINTPTR_MAX / 4` 会破坏 `pos_behind` 半圈判定窗口；32 位平台上 `pos_mod` 约 `4.00 GiB`、`STATE_OBJ` `gen` 为 26 位（约 `6,710` 万次更新后回绕到 `1`）。
   * *缓解*：声明宏与队列初始化强制断言 `cap_bytes <= UINTPTR_MAX / 4`；`STATE_PP` / `STATE_OBJ` 与队列均设计为显式跳过 `0` 回绕的模运算与独立 8 类白盒回绕测试覆盖，保障跨界正确性。

## Additional Resources

* [tests.yml](../../.github/workflows/tests.yml)（主构建、Sanitizer、MinSizeRel 安装与消费端验证 CI）
* [release.yml](../../.github/workflows/release.yml)（发布包下游构建流水线）
* [requirements.md](../requirements.md)（既有需求基线文档）
* [umx_design.md](../umx_design.md)（既有架构基线文档）
* `zeroring` 数据平面算法参考（`MpmcRing` 的 Bipartite/BipBuffer 不跨尾 `claim_frame`、`try_shrink_frame_tail` 收缩与两遍 `evict_probe_pos` 扫描不变式概念，仅吸收算法至自包含 C11 实现，无任何外部头文件依赖）

## Future Improvements

* **Linux `epoll` + `eventfd` 与 RTOS 事件组插件**：基于核心 4 个公开唤醒钩子扩展多路 I/O 适配，使 UMX 订阅者可与 socket/timer 文件描述符共同等待。
* **核心外 ISR SPSC 采集桥接器**：对有硬件中断直接采集需求的场景，在核心外提供单生产者无锁 SPSC 环 + 线程搬运层，保持核心 `0` 自旋锁与 `0` 关中断。
* **Cortex-M0/M0+ 无 `UDIV` 编译期位掩码快路径**：针对无硬件整数除法的低端 MCU 增加可选 2 的幂容量位掩码分支，避免 `% cap_bytes` 调用软件除法。
* **非 POSIX 裸机 RTOS 可选移植层与分级统计（`UMX_STATS_LEVEL` / `UMX_TRACE_*`）**：若未来接入无 POSIX 支持的裸机内核或需要全量观测面板，可在外围补充轻量化 OS 端口（锁、条件变量、单调时钟）及带查询 API 的编译期统计等级开关。

---

## Detailed Implementation Plan

本重构基于基线 commit `57913d3`，按以下 **5 个增量阶段** 推进：

1. **Phase 0（门禁脚本就位）**：创建 `scripts/check_core_gates.sh` 并支持 `--baseline` 预检参数，确立核心代码行数统计口径（`include/umx/{umx.h,topic.hpp}` + `src/umx_*.{h,c}`）、公开头文件隔离扫描与 Cortex-M3 `.text + .data <= 25 KiB（25,600 B）` / 符号 / `.rodata` / `.init_array` 校验命令（Phase 0 传 `--baseline` 打印基线统计并以退出码 `0` 返回，不修改或中断现有构建）。
2. **Phase 1（并行引入自包含核心与 `umx_poll`，原构建保持通过）**：在不修改现有 `umx` 主目标的前提下新增 `include/umx/umx.h`、`include/umx/topic.hpp`、`src/umx_*.{h,c}` 与 `components/umx_poll/`，并在 `CMakeLists.txt` 中通过 `UMX_POLL_TARGET_NAME=umx_poll_new`、`UMX_POLL_CORE_TARGET=umx_core_new` 挂接独立并行目标 `umx_core_new`（纯 C11 编译）与 `umx_poll_new`。同步编写并跑通独立测试可执行文件 `umx_new_state_test`（`tests/state_engine_test.cc`）、`umx_wraparound_test`（`tests/wraparound_test.cc`）、`umx_zero_heap_test`（`tests/zero_heap_test.cc`）、`umx_poll_test`（`components/umx_poll/tests/poll_test.cc`），以及无参数严格门禁 `bash scripts/check_core_gates.sh`。
3. **Phase 2（切换主机构建、迁移主机测试/示例并删除非 RTOS 旧文件）**：
   * 一次性切换 `CMakeLists.txt` 主目标为纯 C11 `umx`（`find_package(Threads REQUIRED)` + `target_compile_features(umx PUBLIC c_std_11 cxx_std_17)`）与常驻插件 `umx_poll`，随包安装导出 `umx::umx` 与 `umx::umx_poll`；
   * 新增 `examples/01..08` 8 项主机端到端示例（注册至 CTest），重写 `tests/` 下主机测试、`tests/c_cross_tu_topic.c`（C11 端编译并随重写后的 `tests/header_hygiene_test.cc` 合入 `umx_test`，`tests/state_engine_test.cc` 亦并入 `umx_test`）与 `benchmarks/umx_bench.cc`；
   * 按 Target Files Section F 删除除 Keil RTX5 外的 `59` 个旧文件；
   * Phase 2 内通过主机 Release / Debug（GCC + Clang）、ASan + UBSan、TSan 全量 `ctest` 与 `MinSizeRel cmake --install` 下游消费端验收（`tests/rtos/` 未纳入根 `CMakeLists.txt`，紧接于 Phase 3 完成迁移）。
4. **Phase 3（POSIX ARM Cortex-M3 RTOS QEMU 回归与示例 9）**：按 Target Files Section F 删除 Keil RTX5 套件全部 `7` 个文件；更新 `tests/rtos/{umx_rtos_smoke.cc,run_rtos_qemu.sh,zephyr/CMakeLists.txt,zephyr/prj.conf}` 直接编译新 C11 核心与 `umx_poll`，验证 Zephyr 与 Apache NuttX QEMU 全量通过，并对双平台产物执行 Cortex-M3 `.text + .data <= 25 KiB（25,600 B）` 与符号 / `.init_array` 门禁。
5. **Phase 4（CI 工作流修复与仓库文档同步）**：更新 `.github/workflows/{tests.yml,release.yml}` 下游消费端验收并接入 `core-gates` 自动化校验（Ubuntu runner 安装 `gcc-arm-none-eabi` 与 `libstdc++-arm-none-eabi-dev`，`minsize-and-install` 检查 `libumx.a` 与 `build-min/components/umx_poll/libumx_poll.a` 体积）；同步更新 `AGENT.md`、`ARCHITECTURE.md`、`README.md`、`README_CN.md`、`CHANGELOG.md`、`docs/requirements.md` 与 `docs/umx_design.md`。

### 关键实现注意点

#### A. `include/umx/umx.h` 跨语言原子布局、位掩码与局部存储契约

* **跨语言原子、对齐与初始化抽象（已实测 `gcc`/`clang`/`g++`/`clang++`/`arm-none-eabi-gcc`/`arm-none-eabi-g++` 一致生成 `.data`/`.bss` 与 `0 .init_array`）**：

```c
#ifdef __cplusplus
#include <atomic>
#include <cstddef>
#define UMX_ATOMIC_U32     std::atomic<uint32_t>
#define UMX_ATOMIC_POS     std::atomic<umx_pos_t>
#define UMX_ATOMIC_UPTR    std::atomic<uintptr_t>
#define UMX_ATOMIC_INIT(v) { (v) }
#define UMX_ALIGNAS(a)     alignas(a)
#define UMX_ALIGNOF(T)     alignof(T)
typedef std::max_align_t   umx_max_align_t;
#else
#include <stdatomic.h>
#include <stdalign.h>
#include <stddef.h>
#define UMX_ATOMIC_U32     _Atomic(uint32_t)
#define UMX_ATOMIC_POS     _Atomic(umx_pos_t)
#define UMX_ATOMIC_UPTR    _Atomic(uintptr_t)
#define UMX_ATOMIC_INIT(v) (v)
#define UMX_ALIGNAS(a)     _Alignas(a)
#define UMX_ALIGNOF(T)     _Alignof(T)
typedef max_align_t        umx_max_align_t;
#endif
```

* **公开错误码、模式、标志位、控制块与栈句柄精确 ABI**：

```c
typedef enum umx_err {
  UMX_OK          = 0,
  UMX_ERR_EMPTY   = -1,
  UMX_ERR_FULL    = -2,
  UMX_ERR_BUSY    = -3,
  UMX_ERR_TIMEOUT = -4,
  UMX_ERR_INVALID = -5,
  UMX_ERR_SIZE    = -6
} umx_err_t;

typedef enum umx_start { UMX_START_OLDEST = 0, UMX_START_TAIL = 1 } umx_start_t;
typedef enum umx_mode  { UMX_OVERWRITE = 0, UMX_LOSSLESS = 1, UMX_COMPETING = 2 } umx_mode_t;
typedef enum umx_topic_flags {
  UMX_FLAG_STATE_PP        = 1u << 0,
  UMX_FLAG_STATE_OBJ       = 1u << 1,
  UMX_FLAG_QUEUE_OVERWRITE = 1u << 2,
  UMX_FLAG_QUEUE_LOSSLESS  = 1u << 3,
  UMX_FLAG_QUEUE_COMPETING = 1u << 4,
  UMX_FLAG_BYTES           = 1u << 5,
  UMX_FLAG_NON_POD         = 1u << 6
} umx_topic_flags_t;

#define UMX_PP_ACTIVE_MASK         0x00000001u
#define UMX_PP_WRITING_BIT         0x00000002u
#define UMX_PP_GEN_SHIFT           2u
#define UMX_PP_GEN_MASK            0x3FFFFFFFu

#define UMX_OBJ_ACTIVE_MASK        0x00000003u
#define UMX_OBJ_WRITING_BIT        0x00000004u
#define UMX_OBJ_CONSTRUCTED_SHIFT  3u
#define UMX_OBJ_CONSTRUCTED_MASK   0x00000007u
#define UMX_OBJ_GEN_SHIFT          6u
#define UMX_OBJ_GEN_MASK           0x03FFFFFFu

typedef struct umx_state_pp_ram   { UMX_ATOMIC_U32 ctrl; UMX_ATOMIC_UPTR waiters_head; } umx_state_pp_ram_t;
typedef struct umx_state_obj_ram  { UMX_ATOMIC_U32 ctrl; UMX_ATOMIC_U32 slot_refs[3]; UMX_ATOMIC_UPTR waiters_head; } umx_state_obj_ram_t;
typedef struct umx_queue_ram      { UMX_ATOMIC_POS write_pos, release_pos, evict_probe_pos, g0; struct umx_sub *subs_head; UMX_ATOMIC_UPTR waiters_head; } umx_queue_ram_t;
typedef struct umx_queue_ovw_ram  { umx_queue_ram_t base; UMX_ATOMIC_POS evict_pos; } umx_queue_ovw_ram_t;

typedef struct umx_pub       { const umx_topic_t *topic; } umx_pub_t;
typedef struct umx_sub       { const umx_topic_t *topic; UMX_ATOMIC_POS cons_pos; UMX_ATOMIC_UPTR pin; UMX_ATOMIC_U32 dropped_bytes; struct umx_sub *prev, *next; } umx_sub_t;
typedef struct umx_loan      { const umx_topic_t *topic; umx_pos_t pos; uint32_t reserved; void *payload; } umx_loan_t;
typedef struct umx_view      { umx_sub_t *sub; umx_pos_t pos; uint32_t len; const void *payload; } umx_view_t;
typedef struct umx_waker_reg { const umx_topic_t *topic; umx_wake_fn_t on_signal; void *ctx; struct umx_waker_reg *prev, *next; uint8_t signaled, attached, reserved[2]; } umx_waker_reg_t;

#define UMX_PUB_INIT       { NULL }
#define UMX_SUB_INIT       { NULL, UMX_ATOMIC_INIT(0), UMX_ATOMIC_INIT(0), UMX_ATOMIC_INIT(0), NULL, NULL }
#define UMX_LOAN_INIT      { NULL, 0u, 0u, NULL }
#define UMX_VIEW_INIT      { NULL, 0u, 0u, NULL }
#define UMX_WAKER_REG_INIT { NULL, NULL, NULL, NULL, NULL, 0u, 0u, { 0u, 0u } }
```

* **局部存储宏、`umx_topic_init_internal` 与 C++ 内建 `umx.h` 块**：
  * `umx.h` 在 `extern "C"` 块内声明 `const umx_topic_t *umx_topic_init_internal(umx_topic_t *desc, void *ram, uint8_t *buf, size_t buf_bytes, uint32_t elem_size, uint16_t elem_align, size_t depth, uint16_t mode);`（公开 C11 核心 API 保持 19 个函数）。
  * `UMX_TOPIC_STORAGE(Type, depth)` 与 `UMX_BYTES_STORAGE(bytes)` 展开为包含 `umx_topic_t _desc;`、`union { umx_state_pp_ram_t pp; umx_queue_ovw_ram_t q; } _ram;` 及 `union { uint32_t _align4; Type _elem; uint8_t _align_tag[UMX_ALIGNOF(Type)]; uint8_t _depth_tag[...]; uint8_t _cap_chk[...]; uint8_t _buf[...]; } _u;` 的匿名结构体；声明期通过数组维度校验 `depth >= 1`、`bytes >= 8` 与 `buf_bytes <= UINTPTR_MAX / 4`。
  * `UMX_TOPIC_INIT(st_ptr, mode)` 传入真实 `elem_size = sizeof(Type)`、`elem_align = alignof(Type)` 与 `depth`；`UMX_BYTES_INIT(st_ptr, mode)` 固定传入 `elem_size = 0, elem_align = 4, depth = 0`（使 `elem_size == 0` 直接进入 `Bytes` 队列初始化而不受 `depth == 1` `State` 分支误判）。两者均展开为 `(st_ptr) == NULL ? NULL : umx_topic_init_internal(...)`（要求 `st_ptr` 无副作用；运行期校验 `mode <= UMX_COMPETING` 且定长 `depth == 1` 仅允许 `mode == UMX_OVERWRITE`，失败返 `NULL`）。
  * `include/umx/umx.h` 在 `#ifdef __cplusplus` 块内定义双模板参数析构守卫 `template <const umx_topic_t *TopicPtr, bool IsNonPod> struct NonPodDtorGuard {};`（仅 `IsNonPod == true` 偏特化带 `~NonPodDtorGuard() noexcept { umx_topic_destroy_nonpod_internal(TopicPtr); }`，`UMX_DEFINE_TOPIC` 以 `[[maybe_unused]] static const NonPodDtorGuard<&umx_topic_##name, !std::is_trivially_copyable<Type>::value> ...;` 实例化）及强类型标签 `umx::TopicTag<T>` / `umx::BytesTag`（均含 `const umx_topic_t *ptr;` 与 `constexpr operator const umx_topic_t *() const noexcept`），使仅包含 `<umx/umx.h>` 的 C++ 编译单元即可直接使用 `UMX_DEFINE_TOPIC` 与 `UMX_ID(name)`。

#### B. C/C++ 非 POD 内部桥接原型与 `include/umx/topic.hpp` 完整签名

* 在 `include/umx/umx.h` 的 `extern "C"` 块内声明 **2 个回调 `typedef` 与 6 个内部桥接函数原型**：

```c
typedef void (*umx_ctor_fn_t)(void *dst, void *arg);
typedef void (*umx_copy_fn_t)(void *dst, void *src); /* src 非 const，供 UMX_COMPETING 执行 std::move */

umx_err_t umx_sub_relocate_internal(umx_sub_t *dst, umx_sub_t *src);
umx_err_t umx_publish_ctor_internal(umx_pub_t *pub, umx_ctor_fn_t ctor, void *arg);
umx_err_t umx_try_recv_copy_internal(umx_sub_t *sub, void *dst, umx_copy_fn_t copy_fn);
umx_err_t umx_recv_copy_internal(umx_sub_t *sub, void *dst, umx_copy_fn_t copy_fn, int32_t timeout_ms);
umx_err_t umx_state_get_copy_internal(const umx_topic_t *topic, void *dst, umx_copy_fn_t copy_fn);
void      umx_topic_destroy_nonpod_internal(const umx_topic_t *topic);
```

* 桥接语义与防误用：`ctor_fn` 在对齐槽位执行 placement-new；`copy_fn` 对已构造调用方 `dst` 执行拷贝赋值（`*dst = *src`，`STATE_OBJ`/`UMX_LOSSLESS` 静态要求 `std::is_copy_assignable_v<T>`）或移动赋值（`*dst = std::move(*src)`，`UMX_COMPETING` 静态要求 `std::is_move_assignable_v<T>`）；`umx_recv()` 与 `umx_recv_copy_internal()` 共用「内部消费后不触发冗余唤醒的摘链路径」；`Publisher<T>::Loan` 静态禁止非 POD（`static_assert(std::is_trivially_copyable_v<T>)`）；`umx_sub_relocate_internal` 与 `umx_close_sub` 遇 `pin != 0` 立即返 `UMX_ERR_BUSY` 不修改句柄；`Subscriber::operator=(Subscriber &&other)` 检查自赋值、关闭旧 `this->sub_` 后调用 `umx_sub_relocate_internal`。
* `include/umx/topic.hpp` 冻结全部公开枚举与逐类方法签名：
  * `enum class Err : int { kOk = UMX_OK, kEmpty = UMX_ERR_EMPTY, kFull = UMX_ERR_FULL, kBusy = UMX_ERR_BUSY, kTimeout = UMX_ERR_TIMEOUT, kInvalid = UMX_ERR_INVALID, kSize = UMX_ERR_SIZE };`
  * `enum class Mode : uint16_t { kOverwrite = UMX_OVERWRITE, kLossless = UMX_LOSSLESS, kCompeting = UMX_COMPETING };`
  * `enum class Start : int { kOldest = UMX_START_OLDEST, kTail = UMX_START_TAIL };`
  * `Topic<T, Depth, M>` / `BytesTopic<Bytes, M>`：禁用拷贝与移动，提供 `tag()`、`raw()` 与隐式 `operator const umx_topic_t *() const noexcept`；`Advertise`、`Subscribe`、`StateGet` 同时重载 `TopicTag<T>` / `BytesTag` 与 `const Topic &` / `const BytesTopic &`；
  * `Publisher<T>`：`Err Publish(const T &) noexcept`、`Err Publish(T &&) noexcept`、`template <typename... Args> Err Emplace(Args &&...) noexcept`、`Err Loan(Loan<T> *out) noexcept`、`bool valid() const noexcept`、`Err Close() noexcept`、`umx_pub_t *native_handle() noexcept`；
  * `BytesPublisher`（无 `Emplace`）：`Err Publish(const void *data, uint32_t len) noexcept`、`Err Loan(uint32_t max_len, BytesLoan *out) noexcept`、`bool valid() const noexcept`、`Err Close() noexcept`、`umx_pub_t *native_handle() noexcept`；
  * `Subscriber<T>` / `BytesSubscriber`：移动构造/赋值、`TryRecv(T *)` / `TryRecv(void *dst, uint32_t dst_cap, uint32_t *out_len = nullptr)`、`Recv(T *, int32_t timeout_ms)` / `Recv(void *dst, uint32_t dst_cap, uint32_t *out_len, int32_t timeout_ms)`、`TryRecvView(View<T> *)` / `TryRecvView(BytesView *)`、`Wait(int32_t timeout_ms) const`、`bool HasData() const`、`uint32_t DroppedBytes() const`、`bool valid() const`、`Err Close()`、`const umx_sub_t *native_handle() const`；
  * `Loan<T>`：`T *data() noexcept`、`T &operator*() noexcept`、`T *operator->() noexcept`、`Err Send() noexcept`、`void Cancel() noexcept`、`bool valid() const noexcept`；
  * `BytesLoan`：`uint8_t *data() noexcept`、`uint32_t capacity() const noexcept`、`Err Send(uint32_t actual_len) noexcept`、`void Cancel() noexcept`、`bool valid() const noexcept`；
  * `View<T>`：`const T *data() const noexcept`、`const T &operator*() const noexcept`、`const T *operator->() const noexcept`、`void Release() noexcept`、`bool valid() const noexcept`；
  * `BytesView`：`const uint8_t *data() const noexcept`、`uint32_t size() const noexcept`、`void Release() noexcept`、`bool valid() const noexcept`。

#### C. `components/umx_poll/include/umx_poll/poll.h` 完整原型与生命周期

```c
#ifdef __cplusplus
extern "C" {
#endif
#ifndef UMX_POLL_EVENT_STORAGE_BYTES
#if UINTPTR_MAX <= 0xFFFFFFFFu
#define UMX_POLL_EVENT_STORAGE_BYTES 64u
#else
#define UMX_POLL_EVENT_STORAGE_BYTES 128u
#endif
#endif

typedef struct umx_poll_item { const umx_sub_t *sub; bool ready; umx_waker_reg_t _reg; } umx_poll_item_t;
#define UMX_POLL_ITEM(sub_ptr) { (sub_ptr), false, UMX_WAKER_REG_INIT }

typedef struct umx_waitset {
  size_t  cursor;
  uint8_t initialized;
  UMX_ALIGNAS(umx_max_align_t) uint8_t _ev[UMX_POLL_EVENT_STORAGE_BYTES];
} umx_waitset_t;
#define UMX_WAITSET_INIT { 0u, 0u, { 0u } }

umx_err_t umx_waitset_init(umx_waitset_t *ws);
umx_err_t umx_waitset_destroy(umx_waitset_t *ws);
umx_err_t umx_wait_any(umx_waitset_t *ws, umx_poll_item_t *items,
                       size_t count, int32_t timeout_ms, size_t *out_ready);
#ifdef __cplusplus
}
#endif
```

`poll.c` 内执行 `_Static_assert(sizeof(umx_wait_event_t) <= UMX_POLL_EVENT_STORAGE_BYTES, ...)`（32 位设为 `64u` 以容纳实测占 `52 B` 的 NuttX `umx_wait_event_t`）。`umx_waitset_destroy` 对 `NULL`、`UMX_WAITSET_INIT` 零值及重复销毁幂等返回 `UMX_OK`。`umx_wait_any` 精确契约：
* `items == NULL || count == 0 || timeout_ms < -1` 或 `ws != NULL && !ws->initialized` 返回 `UMX_ERR_INVALID`；
* 入口清零全量 `items[i].ready = false` 与 `*out_ready = 0`（若非 `NULL`）；
* 从 `start = ws ? ws->cursor % count : 0` 起完整扫描全部 `count` 项，置位**所有**就绪项 `items[i].ready = true` 并写入就绪条目总数 `*out_ready`（若有就绪且 `ws != NULL`，将 `ws->cursor` 推进至 `(first_ready_idx + 1) % count`）；
* `timeout_ms == 0`（`UMX_NO_WAIT`）在初扫全空时跳过 `attach`/`detach` 直接返回 `UMX_ERR_TIMEOUT`；
* `ws == NULL` 时在栈上初始化临时 `umx_wait_event_t` 并于返回前销毁；批量 `umx_attach_waker` 中途若任一返回错误，立即通过 `umx_detach_waker` 回滚已挂接前序条目并返回该错误码。

#### D. C11 入口边界与错误码契约矩阵

| 入口 / 场景 | 约束与行为 | 返回值 |
| :--- | :--- | :--- |
| `umx_open_sub` 传 `STATE_*` | `UMX_START_OLDEST` 置 `last_gen = 0`；`UMX_START_TAIL` 置 `last_gen = current_gen(ctrl)`；非法起点拒接 | `UMX_OK` / `UMX_ERR_INVALID` |
| `umx_publish` / `umx_try_recv` / `umx_recv` / `umx_state_get` 跨 TU | 若 `topic` 含 `UMX_FLAG_NON_POD` 直接拒接（非 POD 禁止裸 C11 `memcpy`）；`umx_state_get` 传队列话题直接拒接 | `UMX_ERR_INVALID` |
| `umx_publish` 尺寸与空指针 | 定长 `len != elem_size` 拒接；`Bytes` 允许 `len == 0`（允许 `data == NULL` 写 `DATA \| 0`），`frame_stride(len) > cap_bytes` 拒接；其余 `data == NULL` 拒接 | `UMX_ERR_SIZE` / `UMX_ERR_INVALID` |
| `umx_loan` / `umx_loan_send` | `STATE_*`、`QUEUE_OVERWRITE`、`UMX_FLAG_NON_POD` 禁借；定长队列须 `max_len == elem_size` 且 `actual_len == elem_size`（禁收缩保 `k * frame_stride`）；`Bytes` 允许 `0 <= actual_len <= reserved` | `UMX_ERR_INVALID` / `UMX_ERR_SIZE` |
| `umx_try_recv` / `umx_recv` / `umx_state_get` | 允许 `out_len == NULL`；`dst_cap < msg_len` 时写 `*out_len = msg_len` 且**不推进游标**；持 `View`（`pin != 0`）直接退让不等待；`timeout_ms < -1` 拒接 | `UMX_ERR_SIZE` / `UMX_ERR_BUSY` / `UMX_ERR_INVALID` |
| `umx_try_recv_view` / `umx_view_release` | 开放于 `UMX_LOSSLESS` 与 `UMX_COMPETING`（含 POD、`Bytes` 及非 POD 只读 `const T *`）；持未释放 `View`（`pin != 0`）再调直接退让；`release` 清 `pin` 后复查半环/非 POD 排空回收 | `UMX_OK` / `UMX_ERR_EMPTY` / `UMX_ERR_BUSY` / `UMX_ERR_INVALID` |
| `umx_sub_has_data` / `umx_sub_dropped_bytes` / 清理函数 | 查询函数传 `NULL` 或零值返 `false` / `0`；`close_pub` / `close_sub`（`pin == 0`） / `loan_cancel` / `view_release` / `detach_waker` 对 `NULL` 或零值幂等返 `UMX_OK`（`close_sub` 遇 `pin != 0` 返 `UMX_ERR_BUSY`） | `false` / `0` / `UMX_OK` / `UMX_ERR_BUSY` |

#### E. 位置模原语、TSan 与 POSIX/RTOS 平台细节

* **`src/umx_internal.h` 位置模内联辅助函数**：
  * `pos_off(p) = p % cap_bytes`
  * `pos_add(p, n) = (n < pos_mod - p) ? (p + n) : (n - (pos_mod - p))`
  * `pos_dist(head, tail) = (head >= tail) ? (head - tail) : (pos_mod - tail + head)`
  * `pos_behind(a, b) = (a != b) && (pos_dist(b, a) < (pos_mod >> 1u))`
* **Clang TSan 与 Dekker 原子序**：Clang `-fsanitize=thread` 对独立 `atomic_thread_fence`（含 `acquire` 与 `seq_cst`）均会触发 `-Wtsan` 告警。核心在发布路径读取 `waiters_head`、读者 `pin` 写与 `evict_probe_pos` 读写处直接使用 `memory_order_seq_cst` 原子加载/存储（无等待时 `waiters_head` `seq_cst` 读仍为零 RMW、零锁），对 `STATE_PP` 与覆盖队列乐观读使用 `src/umx_internal.h` 定义的 `umx_seqlock_read_barrier()`（常规构建执行 `atomic_thread_fence(memory_order_acquire)` + 重读序值；TSan 下执行 4 B 原子 `umx_seqlock_copy()` + 显式 `seq_cst` 原子加载复查），覆盖 `Bytes` 清零亦走 4 B 原子写、定长队列**仅对已回收槽位的 `4 B` 帧头**执行 `atomic_store_explicit(..., memory_order_release)` 归零。
* **POSIX 特征宏与 Zephyr/NuttX 平台适配**：
  * `src/umx_os_posix.h` 与 `components/umx_poll/src/poll.c` 最顶部（系统头之前）固定定义 `#if !defined(_POSIX_C_SOURCE) && !defined(__APPLE__) && !defined(__ZEPHYR__) && !defined(__NuttX__) -> #define _POSIX_C_SOURCE 200809L` 与 `#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE) -> #define _DARWIN_C_SOURCE`。
  * `src/umx_os_posix.h` 先包含 `<unistd.h>` 与 `<pthread.h>`，以 `#if (defined(_POSIX_THREAD_PRIO_INHERIT) || defined(PTHREAD_PRIO_INHERIT)) && !defined(__ZEPHYR__)` 配置 PI（Linux glibc 中 `PTHREAD_PRIO_INHERIT` 为枚举而非宏，检测 `_POSIX_THREAD_PRIO_INHERIT` 后可正常在 Linux/macOS/NuttX 启用并在 `ENOTSUP`/`EPERM` 时降级，Zephyr 直接传 `NULL` 依赖 `k_mutex` 原生 PI）。
  * `tests/rtos/zephyr/prj.conf` 在保持 `CONFIG_POSIX_API=y`、`CONFIG_MAX_PTHREAD_MUTEX_COUNT=16` 与 `CONFIG_MAX_PTHREAD_COND_COUNT=16` 的基础上**新增 `CONFIG_STD_C11=y`**（防止 Zephyr `zephyr_interface` 在应用选项后追加 `-std=c99` 覆盖 `-std=c11` 导致缺失 `max_align_t`；无需 `CONFIG_POSIX_PRIORITY_SCHEDULING`）；`zephyr/CMakeLists.txt` 显式传 `-std=c11`（C）与 `-std=c++17 -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit`（CXX）。
  * `$HOME/rtos/nuttxspace/nuttx` 预构建镜像保留 `arm-none-eabi-ld --gc-sections --defsym=zeroring_test_main=umx_smoke_main`；NuttX 与 Zephyr 对 C++ 编译统一启用 `-fno-use-cxa-atexit` 生成 `0` 条 `atexit` / `.init_array`。
* **`tests/zero_heap_test.cc` 跨平台/Sanitizer 拦截方案**：Linux 非 Sanitizer 构建（CMake 同时检查 `CMAKE_C_FLAGS` 与 `CMAKE_CXX_FLAGS` 均不含 `sanitize`）链接 `-Wl,--wrap=malloc -Wl,--wrap=calloc -Wl,--wrap=realloc -Wl,--wrap=free`（定义 `UMX_ZERO_HEAP_USE_WRAP=1`）断言 `0` 次分配；macOS 非 Sanitizer 构建通过 `<malloc/malloc.h>` `malloc_zone_statistics(NULL, &st)` 断言增量 `0`；ASan / TSan 构建不启用 `--wrap` 或全局 `malloc` 覆写，直接执行全核心与 `umx_poll` 路径压测避免拦截符号冲突。

---

### Target Files to Create / Modify / Delete

仓库现有受追踪文件共 `94` 个（路径均相对于仓库根目录）。本次重构 **Create `25` 个、Modify `21` 个、Delete `66` 个**，其余 **`7`** 个基础配置与构建辅文件（`.clang-format`、`.gitignore`、`LICENSE`、`cmake/git_version.cmake`、`cmake/googletest.cmake`、`cmake/policy.cmake`、`cmake/umxConfig.cmake.in`）保持不变（`7 + 21 + 66 = 94`）。

#### A. 核心头文件与核心源码（Create：8 个文件，核心总计约 `2,180` 物理行）

1. `include/umx/umx.h`（**Create** | C11 公开核心头文件，~340 行）
   * **改动说明**：冻结错误码/模式/标志位与句柄零值宏、Cortex-M3 下 `32 B` `umx_topic_t`、2 组跨 TU 宏 + `UMX_ID(name)`、19 个核心函数、Section A–B 所列局部存储与内部非 POD 桥接原型（含 `#ifdef __cplusplus` 双参数 `NonPodDtorGuard`、`TopicTag`、`BytesTag`），严禁包含 `<pthread.h>`、`<time.h>` 或 `zeroring`。
2. `include/umx/topic.hpp`（**Create** | C++17 零虚表 RAII 薄壳，~310 行）
   * **改动说明**：仅包含 `<umx/umx.h>` 与最小标准类型头，实现 Section B 所列全部枚举、模板容器、读写/移动重定位方法及编译期 `static_assert` 约束。
3. `src/umx_internal.h`（**Create** | 核心私有内部头，~130 行）
   * **改动说明**：定义 Section E 所列位置模内联辅助函数、`4 B` 帧头编解码、`UMX_WAIT_ARMED`、TSan 感知 `umx_seqlock_read_barrier()` / `umx_seqlock_copy()` 与内部模块声明。
4. `src/umx_os_posix.h`（**Create** | 核心私有 POSIX 线程原语封装，~85 行）
   * **改动说明**：实现 Section E 所列 POSIX 特征宏守卫、`pthread_once` 条带锁数组惰性初始化（Linux `_POSIX_THREAD_PRIO_INHERIT` 与 Zephyr 隔离）及 `umx_wait_event_t` 单调/相对超时等待与 `EINTR` 重试。
5. `src/umx_stripes.c`（**Create** | 条带锁与双链等待/唤醒引擎，~210 行）
   * **改动说明**：实现全局条带 PI 互斥锁池、`waiters_head` `ARMED` 边沿唤醒钩子、内部消费后不触发冗余唤醒的摘链路径、竞争单唤接力、`umx_wait`、`umx_sub_has_data` 与 `umx_sub_relocate_internal`。
6. `src/umx_state.c`（**Create** | `State` 双引擎实现，~160 行）
   * **改动说明**：实现 `depth == 1` 全路径非阻塞双引擎（POD `STATE_PP` `2×` Ping-Pong 与非 POD `STATE_OBJ` 3 槽 + 独立 `slot_refs[3]`），详见 `Technical Plan` 对应章节。
7. `src/umx_queue.c`（**Create** | 热路径无锁环形队列引擎，~760 行）
   * **改动说明**：实现统一 `4 B` 帧头非 2 的幂字节环（含 BipBuffer 不跨尾、无损开机保留、`1 → 0` 推 `g0`、竞争消费、单阶段锁内按需/半环回收、无 `pin` 覆盖驱逐及先拖游标记账再提交 `evict_pos`），具体协议详见 `Technical Plan` 对应章节。
8. `src/umx_api.c`（**Create** | C11 公开入口与参数校验，~200 行）
   * **改动说明**：实现 19 个 C11 核心入口、`umx_topic_init_internal` 与 C++ 非 POD 桥接入口，执行 Section D 参数/边界校验及清理幂等返回。

#### B. 外部 `WaitAny` 插件（Create：4 个文件）

9. `components/umx_poll/CMakeLists.txt`（**Create** | 纯 C11 静态库 `umx_poll` / 别名 `umx::umx_poll` 构建，Phase 1 支持 `UMX_POLL_TARGET_NAME` 与 `UMX_POLL_CORE_TARGET` 覆盖，以 `if (UMX_BUILD_TESTS)` 保护 `poll_test`）
10. `components/umx_poll/include/umx_poll/poll.h`（**Create** | Section C 全部 `umx_poll_item_t`、`umx_waitset_t` 与 `umx_waitset_*` / `umx_wait_any` 声明，严禁暴露 POSIX 头）
11. `components/umx_poll/src/poll.c`（**Create** | 基于核心 4 个唤醒钩子实现 Section C 所列 `umx_waitset_*` 与 `umx_wait_any` 时序，含 `_Static_assert` 容量检查及 Linux/Zephyr/NuttX/macOS 超时与 `EINTR` 处理）
12. `components/umx_poll/tests/poll_test.cc`（**Create** | 验证 `ws == NULL` 一次性等待、`timeout_ms == 0` 免挂载直返、多路同时就绪与游标轮转、`attach` 失败回滚、第 2 轮复查免睡眠与竞争唤醒接力）

#### C. 8 项主机端到端示例与基准测试（Create：8 个；Modify：1 个）

13. `examples/01_sensor_overwrite.cc`（**Create** | 示例 1：POD `STATE_PP` + `UMX_INIT` 与 `UMX_OVERWRITE` 慢读 `umx_sub_dropped_bytes`）
14. `examples/02_boot_log_storage.cc`（**Create** | 示例 2：`UMX_LOSSLESS` 0 订阅开机保留、满丢新跳过拷贝与 `UMX_START_OLDEST` 读回）
15. `examples/03_lossless_command_queue.cc`（**Create** | 示例 3：`UMX_LOSSLESS` 完整历史命令投递与 `1 → 0` 推 `g0` 不重复回放）
16. `examples/04_thread_pool.cc`（**Create** | 示例 4：类成员 `umx::Topic<Task, 32, umx::Mode::kCompeting>` 多线程并发消费与哨兵停机）
17. `examples/05_parse_dispatch_pool.cc`（**Create** | 示例 5：上游 `Bytes` `TryRecvView` 解包分发至下游 `State` 与线程池）
18. `examples/06_external_callback_thread.cc`（**Create** | 示例 6：外部工作线程直调 `umx_attach_waker` + `umx_rearm_waker` 触发回调）
19. `examples/07_zero_copy_bytes_stream.cc`（**Create** | 示例 7：`UMX_DEFINE_BYTES` `Loan(max)` 尾部收缩 / 取消与 `BytesView`）
20. `examples/08_pure_c11_and_wait_any.c`（**Create** | 示例 8：纯 `-std=c11` 无 C++ 链接、局部 `UMX_TOPIC_STORAGE` / `UMX_TOPIC_INIT`、`goto cleanup` 与 `umx_wait_any`）
21. `benchmarks/umx_bench.cc`（**Modify** | 移除 `<umx_pal/pal.h>`，改用 `<chrono>` `std::chrono::steady_clock` 压测 `STATE_PP`/`STATE_OBJ`、无/有等待发布、三类队列与 `Loan`/`View`）

#### D. 主机测试、POSIX RTOS 回归（示例 9）与门禁脚本（Create：5 个；Modify：10 个）

22. `scripts/check_core_gates.sh`（**Create** | 支持 `--baseline` 基线模式与 Gate 1 全套校验：优先复用 NuttX SDK（Software Development Kit，软件开发工具包）头文件，CI 无 SDK 时以 `mktemp -d` 最小 32 位 POSIX 桩头兜底并探测 C++17 模板洁净度）
23. `tests/state_engine_test.cc`（**Create** | 验证 `STATE_PP` 2 槽与 `STATE_OBJ` 无阻塞 3 槽协议、饱和 `UMX_ERR_BUSY`、`State` 禁 `Loan` 与 `sub.last_gen`；Phase 1 编入 `umx_new_state_test`，Phase 2 并入 `umx_test`）
24. `tests/wraparound_test.cc`（**Create** | 通过测试内白盒修改公开控制块预置位置/代号，验证全部 8 类回绕场景）
25. `tests/zero_heap_test.cc`（**Create** | 分 Linux `-Wl,--wrap=*`、macOS `malloc_zone_statistics` 与 ASan/TSan 模式校验核心及 `umx_poll` 0 堆分配）
26. `tests/c_cross_tu_topic.c`（**Create** | Phase 2 随 `tests/header_hygiene_test.cc` 合入 `umx_test`，以 `-std=c11` 定义 POD `UMX_DEFINE_TOPIC` 并由 C++17 成对 `UMX_DECLARE_TOPIC` 跨 TU 读写验收）
27. `tests/c_abi_test.c`（**Modify** | 整体重写：移除全部 v0.1.0 废弃 `umx_c.h` 调用，以 `-std=c11` 纯 C 链接验收 19 个新核心函数、7 个错误码、跨/局部声明宏、参数边界拒绝与幂等清理）
28. `tests/header_hygiene_test.cc`（**Modify** | 校验公开头 0 处包含 `<pthread.h>`/`<time.h>`/`zeroring`，并与 `c_cross_tu_topic.c` 联合验收跨 TU 互操作）
29. `tests/backpressure_hardening_test.cc`（**Modify** | 验证覆盖无阻塞驱逐、读端 CAS 与 `dropped_bytes`、无损开机保留、空队按需回收、`Loan` 尾随 `SKIP` 与 `UMX_START_TAIL` 并发）
30. `tests/object_topic_test.cc`（**Modify** | 验证宏与 `umx::Topic` 非 POD 构造/移动/读空即析构/`1 → 0` 析构及 `NonPodDtorGuard` 退出清扫，`ASan (detect_leaks=1)` 0 泄漏）
31. `tests/dynamic_participant_churn_test.cc`（**Modify** | 验证无上限增删、C++ `Subscriber` 移动重定位、`ARMED` 边沿唤醒 + `umx_rearm_waker` 与竞争接力）
32. `tests/scenarios_test.cc`（**Modify** | 固化示例 1–7 及 `umx_wait_any` 多路等待端到端场景 GoogleTest 断言）
33. `tests/rtos/umx_rtos_smoke.cc`（**Modify** | 示例 9 & Cortex-M3 Zephyr/NuttX 冒烟测试：保留 `QemuExit`、`UMX_RTOS_CHECK` 与双入口，删去 RTX5 垫片、旧组件与 ISR 测试，重写为 8 项线程上下文用例（worker 栈 `1,536 B`、静态测试 RAM `<= 4 KiB（4,096 B）`）：(1) `STATE_PP`+`UMX_INIT`/碰撞 `BUSY`；(2) 非 POD `STATE_OBJ` 3 槽回收；(3) `UMX_OVERWRITE` 慢读 `dropped_bytes`；(4) `UMX_LOSSLESS` 0 订阅保留/`1 → 0` 推 `g0`；(5) `UMX_COMPETING` 双线程 `Recv` 哨兵停机；(6) `UMX_DEFINE_BYTES` `Loan`/`BytesView`；(7) `umx_wait` + 唤醒钩子；(8) `umx_wait_any` + 局部 `UMX_TOPIC_STORAGE`/`UMX_TOPIC_INIT`，打印 `UMX_RTOS_ALL_PASS`）
34. `tests/rtos/zephyr/CMakeLists.txt`（**Modify** | 移除 `zeroring` 与旧源码/组件，编译新 C11 核心、`umx_poll` 与 `umx_rtos_smoke.cc` 并传 Section E 所列 C/C++ 编译选项）
35. `tests/rtos/zephyr/prj.conf`（**Modify** | 按 Section E 新增 `CONFIG_STD_C11=y`，保持 `CONFIG_POSIX_API=y`、`CONFIG_MAX_PTHREAD_MUTEX_COUNT=16`、`CONFIG_MAX_PTHREAD_COND_COUNT=16`、`CONFIG_POSIX_THREAD_THREADS_MAX=8`、`CONFIG_DYNAMIC_THREAD_STACK_SIZE=1536`、`CONFIG_MAIN_STACK_SIZE=4096`）
36. `tests/rtos/run_rtos_qemu.sh`（**Modify** | 删除 `ZERORING_ROOT` 校验，拆分 NuttX C11 `arm-none-eabi-gcc` 与 C++17 `arm-none-eabi-g++` 编译命令，对 Zephyr 与 NuttX 双平台均校验 `.text + .data <= 25 KiB（25,600 B）` 及符号 / `.init_array` 门禁后跑通 QEMU）

#### E. 构建系统、CI 工作流与仓库文档（Modify：10 个文件）

37. `CMakeLists.txt`（**Modify** | Phase 1 挂载并行核与测试；Phase 2 `find_package(Threads REQUIRED)`、切换纯 C11 `umx`（`target_compile_features(umx PUBLIC c_std_11 cxx_std_17)`）+ 常驻 `umx_poll` 随包安装导出、为 8 项主机示例加 `add_test`、按双语言 `CMAKE_C_FLAGS`/`CMAKE_CXX_FLAGS` 非 Sanitizer 检测为 Linux `umx_zero_heap_test` 加 `-Wl,--wrap=*`、移除 `zeroring`/`umx_pal`/`umx_loop`/`umx_wq` 与 `LINKER_LANGUAGE CXX`）
38. `.github/workflows/tests.yml`（**Modify** | 新增 `core-gates` job 安装 `gcc-arm-none-eabi` 与 `libstdc++-arm-none-eabi-dev` 执行门禁脚本；`minsize-and-install` 对 `build-min/libumx.a` 与 `build-min/components/umx_poll/libumx_poll.a` 查 `size`；下游消费端移除 `LINKER_LANGUAGE CXX`，改用 `<umx/umx.h>` + `<umx_poll/poll.h>` 与 `<umx/topic.hpp>` 验收 `umx::umx` / `umx::umx_poll`）
39. `.github/workflows/release.yml`（**Modify** | 同步迁移下游包验证：移除 `LINKER_LANGUAGE CXX` 与旧 `umx/node.h` 接口，验证 `umx::umx` 与 `umx::umx_poll` C11/C++17 消费端）
40. `AGENT.md`、`ARCHITECTURE.md`、`README.md`、`README_CN.md`、`CHANGELOG.md`、`docs/requirements.md`、`docs/umx_design.md`（**Modify**，7 份文档 | 同步自包含架构、直连 POSIX 边界、体积/Flash 门禁、新 API 示例及对 `57913d3` 基线的迁移说明）

#### F. 删除的旧文件清单（Delete：66 个精确文件）

* **外部引擎依赖（1）**：`cmake/zeroring.cmake`
* **旧平台抽象 `components/umx_pal/`（8）**：
  * `components/umx_pal/CMakeLists.txt`、`components/umx_pal/include/umx_pal/pal.h`、`components/umx_pal/include/umx_pal/pal_types_posix.h`、`components/umx_pal/include/umx_pal/pal_types_rtx5.h`、`components/umx_pal/src/pal_posix.cc`、`components/umx_pal/src/pal_rtx5.cc`、`components/umx_pal/tests/pal_test.cc`、`components/umx_pal/tests/pal_wake_test.cc`
* **旧事件循环 `components/umx_loop/`（3）**：
  * `components/umx_loop/CMakeLists.txt`、`components/umx_loop/include/umx_loop/event_loop.h`、`components/umx_loop/src/event_loop.cc`
* **旧工作队列 `components/umx_wq/`（5）**：
  * `components/umx_wq/CMakeLists.txt`、`components/umx_wq/include/umx_wq/sub_work_item.h`、`components/umx_wq/include/umx_wq/work_queue.h`、`components/umx_wq/src/work_queue.cc`、`components/umx_wq/tests/umx_wq_test.cc`
* **旧公开头文件 `include/umx/`（10）**：
  * `include/umx/detail/object_ops.h`、`include/umx/node.h`、`include/umx/topic.h`、`include/umx/topic_macros.h`、`include/umx/types.h`、`include/umx/type_traits.h`、`include/umx/umx_c.h`、`include/umx/waker.h`、`include/umx/waker_posix.h`、`include/umx/waker_rtos.h`
* **旧核心实现 `src/`（16）**：
  * `src/api/umx_c.cc`、`src/core/channel_backing.h`、`src/core/channel_header.h`、`src/core/dispatcher.cc`、`src/core/dispatcher.h`、`src/core/engine_mpmc_ring.cc`、`src/core/engine_slot_bytes.cc`、`src/core/engine_slot_common.h`、`src/core/engine_slot_fixed.cc`、`src/core/engine_snap.cc`、`src/core/engine_snap_u32.cc`、`src/core/node.cc`、`src/core/notify_ring.h`、`src/core/types.cc`、`src/core/wake.cc`、`src/core/wake.h`
* **旧示例与废弃主机测试（16）**：
  * `examples/basic_pubsub.cc`、`examples/c_api_demo.c`、`examples/multiplex_and_callbacks_demo.cc`、`examples/unified_topics_demo.cc`、`examples/zero_copy_bytes.cc`、`examples/scenarios/scenario_01_log_collector.cc`、`examples/scenarios/scenario_02_mixed_pubsub.cc`、`examples/scenarios/scenario_03_mic_audio_fanout.cc`、`examples/scenarios/scenario_04_video_stream.cc`、`tests/event_loop_test.cc`、`tests/node_test.cc`、`tests/notify_dispatcher_test.cc`、`tests/notify_isr_test.cc`、`tests/types_test.cc`、`tests/unified_topic_test.cc`、`tests/wake_test.cc`
* **非 POSIX Keil RTX5 套件（7）**：
  * `tests/rtos/run_rtx5_qemu.sh`、`tests/rtos/rtx5/RTE_Components.h`、`tests/rtos/rtx5/RTX_Config.h`、`tests/rtos/rtx5/mps2_an385.ld`、`tests/rtos/rtx5/mps2_cm3.h`、`tests/rtos/rtx5/pal_rtx5_smoke.cc`、`tests/rtos/rtx5/startup.c`

---

### Verification Plan

全部 GoogleTest 测试断言严格使用 `ASSERT_*`（禁止 `EXPECT_*`），非 GoogleTest 测试（纯 C11 `tests/c_abi_test.c` 与 `tests/zero_heap_test.cc` 自定义断言）与 RTOS 冒烟套件（`UMX_RTOS_CHECK`）遇首个失败即立即中止返回非零，所有测试、示例与 QEMU 进程均在 `timeout` 下执行。须全部通过以下 6 项验收门禁：

1. **核心体量与头文件洁净度门禁**：
   * 命令：`timeout 60 bash scripts/check_core_gates.sh`
   * 预期输出：
     * 核心代码（`include/umx/{umx.h,topic.hpp}` 与 `src/umx_*.{h,c}`）物理总行数 `<= 3,000` 行（目标 `~2,500`）；
     * `include/umx/` 与 `components/umx_poll/include/` 内 `0` 处包含 `<pthread.h>`、`<time.h>` 或 `zeroring`；
     * Cortex-M3 C11 产物（`umx_stripes.o + umx_state.o + umx_queue.o + umx_api.o`）合计 `.text + .data <= 25 KiB（25,600 B）`；联合临时 C++17 模板探测 `.o`（实例化 POD/非 POD `UMX_DEFINE_TOPIC`、`umx::Topic` 与 `Advertise`/`Subscribe`/`Emplace`/`TryRecv`/`StateGet`）检查：`arm-none-eabi-nm -u` 含 `0` 条 `__atomic_*_8`、`0` 个 `__cxa_guard_*`、`0` 条 `atexit`/`__cxa_atexit`/`__aeabi_atexit`，`arm-none-eabi-readelf -S` 含 `0` 节 `.init_array`，`arm-none-eabi-readelf -p .rodata` 扫描 `.rodata*` 节含 `0` 条 `PRETTY_FUNCTION` 或话题 C++ 类型名泄露（避免扫描 `.strtab` C++ 修饰符号名引发误报）。
2. **多编译器主机 Release / Debug 构建与全量测试（GCC + Clang，Linux + macOS）**：
   * 命令：
     ```bash
     for bt in Release Debug; do
       for cc_pair in "gcc:g++" "clang:clang++"; do
         cc="${cc_pair%%:*}"; cxx="${cc_pair##*:}"; bdir="build-${cc}-${bt}"
         cmake -S . -B "${bdir}" -DCMAKE_BUILD_TYPE="${bt}" -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON \
           -DCMAKE_C_COMPILER="${cc}" -DCMAKE_CXX_COMPILER="${cxx}"
         cmake --build "${bdir}" --parallel
         timeout 60 ctest --test-dir "${bdir}" --output-on-failure
       done
     done
     ! ldd build-gcc-Release/umx_c_test | grep -Eq 'libstdc\+\+|libc\+\+' # macOS 用 ! otool -L build-clang-Release/umx_c_test | grep -Eq 'libstdc\+\+|libc\+\+'
     timeout 30 ./build-gcc-Release/umx_bench
     ```
   * 预期输出：零编译告警；`umx_test`（含 `state_engine_test.cc` 与 `c_cross_tu_topic.c`）、`umx_c_test`（无 `libstdc++`/`libc++` 动态依赖）、`umx_wraparound_test`（8 类回绕边界全覆盖）、`umx_zero_heap_test`（核心 `0` 堆分配）、`umx_poll_test`、全部 8 项已注册至 CTest 的主机示例（`example_01_sensor_overwrite` .. `example_08_pure_c11_and_wait_any`）及 `umx_bench` 均返回 `0`。
3. **ASan + UBSan 内存与未定义行为验证**：
   * 命令：
     ```bash
     cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON \
       -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ \
       -DCMAKE_C_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer" \
       -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-sanitize=vptr -fno-omit-frame-pointer" \
       -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined"
     cmake --build build-asan --parallel
     ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 UBSAN_OPTIONS=halt_on_error=1 \
       timeout 120 ctest --test-dir build-asan --output-on-failure
     ```
   * 预期输出：0 内存越界、0 UAF、0 内存泄漏、0 未定义行为（包含非 POD 宏全局通道 `NonPodDtorGuard` 与局部 `umx::Topic::~Topic()` 退出清理）。
4. **Clang TSan 并发数据竞争验证（含 4 B 原子 `umx_seqlock_copy()` 与 8 类回绕压力）**：
   * 命令：
     ```bash
     cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON \
       -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ \
       -DCMAKE_C_FLAGS="-fsanitize=thread -fno-omit-frame-pointer" \
       -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer" \
       -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread"
     cmake --build build-tsan --parallel
     TSAN_OPTIONS=halt_on_error=1 timeout 120 ctest --test-dir build-tsan --output-on-failure
     TSAN_OPTIONS=halt_on_error=1 timeout 120 ./build-tsan/umx_wraparound_test --gtest_repeat=3
     TSAN_OPTIONS=halt_on_error=1 timeout 120 ./build-tsan/umx_test --gtest_filter="*State*:*Churn*:*Object*:*Backpressure*" --gtest_repeat=3
     ```
   * 预期输出：0 TSan 数据竞争与 0 `-Wtsan` 编译告警。
5. **安装导出与下游 `find_package(umx CONFIG REQUIRED)` 验收**：
   * 命令：
     ```bash
     cmake -S . -B build-min -DCMAKE_BUILD_TYPE=MinSizeRel -DUMX_BUILD_TESTS=ON -DUMX_BUILD_EXAMPLES=ON
     cmake --build build-min --parallel
     cmake --install build-min --prefix build-pkg
     cdir="$(mktemp -d)" && trap 'rm -rf "${cdir}"' EXIT
     cat > "${cdir}/CMakeLists.txt" <<'EOF'
     cmake_minimum_required(VERSION 3.14)
     project(umx_consumer LANGUAGES C CXX)
     find_package(umx CONFIG REQUIRED)
     add_executable(c_app main.c)
     set_target_properties(c_app PROPERTIES C_STANDARD 11 C_STANDARD_REQUIRED ON C_EXTENSIONS OFF)
     target_compile_options(c_app PRIVATE -Wall -Wextra -Werror)
     target_link_libraries(c_app PRIVATE umx::umx umx::umx_poll)
     add_executable(cpp_app main.cpp)
     target_compile_options(cpp_app PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Wshadow -Werror)
     target_link_libraries(cpp_app PRIVATE umx::umx umx::umx_poll)
     EOF
     printf '#include <umx/umx.h>\n#include <umx_poll/poll.h>\nUMX_DEFINE_TOPIC(t_c, uint32_t, 1, UMX_INIT(7u));\nint main(void){uint32_t v=0;return umx_state_get(UMX_ID(t_c),&v)==UMX_OK&&v==7u?0:1;}\n' > "${cdir}/main.c"
     printf '#include <umx/topic.hpp>\n#include <umx_poll/poll.h>\nint main(){umx::Topic<int,4> t;auto p=umx::Advertise(t);auto s=umx::Subscribe(t);return p.Publish(9)==umx::Err::kOk&&s.HasData()?0:1;}\n' > "${cdir}/main.cpp"
     cmake -S "${cdir}" -B "${cdir}/build" -DCMAKE_PREFIX_PATH="${PWD}/build-pkg"
     cmake --build "${cdir}/build" --parallel
     timeout 30 "${cdir}/build/c_app" && timeout 30 "${cdir}/build/cpp_app"
     find build-pkg/include -type f && nm -g --defined-only build-pkg/lib/libumx.a build-pkg/lib/libumx_poll.a
     ```
   * 预期输出：配置、编译、链接与运行全部返回 `0`，`build-pkg/include` 仅包含新 `umx/umx.h`、`umx/topic.hpp` 与 `umx_poll/poll.h`，`libumx.a` 与 `libumx_poll.a` 不暴露任何内部测试或废弃 `v0.1.0` 符号。
6. **POSIX ARM Cortex-M3 RTOS QEMU 回归（Zephyr 与 Apache NuttX，前置需配置本地 Zephyr/NuttX SDK 与 `arm-none-eabi-gcc`、`qemu-system-arm`）**：
   * 命令：
     ```bash
     timeout 180 bash tests/rtos/run_rtos_qemu.sh
     ```
   * 预期输出：依次打印 `UMX_RTOS_ALL_PASS (Zephyr)` 与 `UMX_RTOS_ALL_PASS (Apache NuttX)`，且脚本内置的双平台 Cortex-M3 核心 `.text + .data <= 25 KiB（25,600 B）` 与符号 / `.init_array` 门禁全部通过。

---

*Drafted with EGM (Elephant-Goldfish Model)*

