# 用户指南、模式选型与避坑速查

本文档帮助使用者快速选择适合业务的话题模式、估算静态内存开销，并避开高频并发与零拷贝误用。更多底层实现与验证门禁参见 [ARCHITECTURE.md](../ARCHITECTURE.md) 与 [docs/porting.md](porting.md)。

---

## 1. 模式选型决策表

| 业务场景 | 推荐声明方式 | 底层模式 | `UMX_INIT` 初值 | 零拷贝 `Loan` / `View` | 非 POD 对象 | `UMX_START_TAIL` | 满队列 / 慢读者行为 |
|---|---|---|---|---|---|---|---|
| 最新参数 / 传感器状态 | `UMX_DEFINE_TOPIC(n, T, 1)` 或 `Topic<T, 1>` | `STATE_PP` | **支持**（仅 POD `depth==1`） | 禁 | 不适用（见下一行） | 支持 | 读者不阻塞写者；仅写写碰撞返回 `UMX_ERR_BUSY` |
| 非 POD 最新状态（如共享指针） | `UMX_DEFINE_TOPIC(n, SharedCfg, 1)` 或 `Topic<SharedCfg, 1>` | `STATE_OBJ` | 禁 | 禁 | **支持**（需可拷贝） | 支持 | 3 槽无阻塞；写写冲突或两备槽全被读占时返回 `UMX_ERR_BUSY` |
| 高频传感覆盖流（丢旧保新） | `UMX_DEFINE_TOPIC(n, T, N)`（默认 `UMX_OVERWRITE`） | `Queue(OVERWRITE)` | 禁 | **禁** | **禁** | 支持 | 写者直接覆盖最旧帧并把慢读者推进至安全边界，累计 `DroppedBytes()` |
| 开机日志 / 关键命令队列 | `UMX_DEFINE_TOPIC(n, T, N, UMX_LOSSLESS)` | `Queue(LOSSLESS)` | 禁 | **支持**（每读限 1 活动 `View`） | **支持**（需可拷贝） | 支持 | 0 订阅由 `g0` 保留开机消息；队满拒新返 `UMX_ERR_FULL`（跳过拷贝）；`1 -> 0` 退订推进 `g0` |
| 线程池工作队列 / 仅移动任务 | `UMX_DEFINE_TOPIC(n, T, N, UMX_COMPETING)` 或 `Topic<Task, N, Mode::kCompeting>` | `Queue(COMPETING)` | 禁 | **支持** | **支持**（含仅移动 `unique_ptr`） | **禁**（强制 `OLDEST`） | 多订阅者 CAS 竞争 `g0`，每条消息仅被 1 个 worker 消费；单唤接力避免惊群 |
| 变长字节流 / 视频图像帧 | `UMX_DEFINE_BYTES(n, bytes, UMX_LOSSLESS)` 或 `BytesTopic<bytes, Mode::kLossless>` | `Queue(Bytes)` | 禁 | **支持**（`Loan(max)` 缩容至 `actual_len` + `Cancel` `SKIP`） | 不适用 | 按模式同上 | 非 2 的幂对齐环 + BipBuffer 不跨尾 `SKIP`，单段连续指针 |

---

## 2. 三种话题声明方式与跨文件混编模板

### 方式一：全局静态契约宏（支持跨 C11 / C++17 编译单元）

**`topics.h`**（公共契约头文件）：
```c
#pragma once
#include <umx/umx.h>

typedef struct { uint32_t seq; float accel_z; } imu_msg_t;

UMX_DECLARE_TOPIC(imu_ring, imu_msg_t);
UMX_DECLARE_BYTES(rx_stream);
```

**`topics.c`**（只需在任意一个 `.c` 或 `.cc` 中定义一次）：
```c
#include "topics.h"

UMX_DEFINE_TOPIC(imu_ring, imu_msg_t, 8, UMX_OVERWRITE);
UMX_DEFINE_BYTES(rx_stream, 512, UMX_LOSSLESS);
```

**任意 `.c` 或 `.cc` 业务模块使用 `UMX_ID(name)`**：
- C11：`umx_open_pub(UMX_ID(imu_ring), &pub)`
- C++17：`auto pub = umx::Advertise(UMX_ID(imu_ring));`（注：`UMX_DECLARE_TOPIC` + `UMX_ID` 自带编译期 `TopicTag<T>` 强类型检查）

> **跨语言定义注意**：包含非平凡 C++ 对象或仅移动类型的宏话题必须在 `.cc`（C++17）中定义以挂载 `NonPodDtorGuard` 退出析构守卫；纯 POD 话题与 `Bytes` 话题可任意放在 `.c` 或 `.cc` 中定义，供 C11 与 C++17 跨 TU 互访问。

### 方式二：C11 局部 / 结构体成员存储（多实例、无全局变量）

```c
UMX_TOPIC_STORAGE(imu_msg_t, 8) local_q;
const umx_topic_t *t = UMX_TOPIC_INIT(&local_q, UMX_LOSSLESS);

UMX_BYTES_STORAGE(256) local_bytes;
const umx_topic_t *tb = UMX_BYTES_INIT(&local_bytes, UMX_OVERWRITE);
```

### 方式三：C++17 类成员 / 栈实例（适合线程池、解包模块内置）

```cpp
class WorkerPool {
  umx::Topic<Task, 32, umx::Mode::kCompeting> jobs_;  // 零堆，随类析构安全销毁未消费非 POD 对象
};
```

---

## 3. 单话题与句柄静态 RAM 精确公式（32-bit Cortex-M3 实测）

| 对象 / 通道类型 | 控制元数据 RAM | 载荷区 RAM 计算（`align = max(4, alignof(T))`） |
|---|---:|---|
| 话题描述符 `umx_topic_t` | `32 B`（宏定义为 `const` 放 `.rodata` Flash） | `—` |
| `STATE_PP`（POD `depth == 1`） | **`8 B`** | `2 × align_up(sizeof(T), align)` |
| `STATE_OBJ`（非 POD `depth == 1`） | **`20 B`** | `3 × align_up(sizeof(T), align)` |
| 队列（`UMX_LOSSLESS` / `UMX_COMPETING`） | **`24 B`** | `depth × align_up(align + sizeof(T), align)`（`Bytes` 为 `align_up(cap, 4)`，仅含 `4 B` 帧头） |
| 队列（`UMX_OVERWRITE`） | **`28 B`** | 同上 |
| 句柄：`umx_pub_t` / `umx_sub_t` | `4 B` / `24 B` | `umx_loan_t = 16 B`、`umx_view_t = 16 B`、`umx_waker_reg_t = 24 B` |

---

## 4. 7 个错误码触发条件与排查表

| 错误码 | C++ 枚举 | 全部触发条件 | 建议处理 |
|---|---|---|---|
| `UMX_OK` (`0`) | `Err::kOk` | 操作成功（含 `UMX_*_INIT` 零值句柄幂等关闭） | 正常继续 |
| `UMX_ERR_EMPTY` (`-1`) | `Err::kEmpty` | 当前无未读新数据（或 `State` 未曾写过 / 未较上次读取变化） | 等待或下个周期重试 |
| `UMX_ERR_FULL` (`-2`) | `Err::kFull` | `UMX_LOSSLESS` 或 `UMX_COMPETING` 环满（且被未消费游标、0 订阅 `g0` 或未释放 `View` 钉住） | **写入未发生拷贝**；退避重试、增大容量或排查卡死的慢读/`View` |
| `UMX_ERR_BUSY` (`-3`) | `Err::kBusy` | ① `State` 多写者同时竞争（`WRITING_BIT`）；<br>② `STATE_OBJ` 两备槽同时被慢读者占满；<br>③ `UMX_OVERWRITE` 单帧占满且无法再驱逐推进；<br>④ 在 `View` 未释放前再次读、关闭或移动 `Subscriber` | 检查 `State` 并发写者竞争，或确认调用前已调用 `View::Release()` / `umx_view_release()` |
| `UMX_ERR_TIMEOUT` (`-4`) | `Err::kTimeout` | `umx_recv` / `umx_wait` / `umx_wait_any` 在 `timeout_ms` 内未等到可读数据 | 正常超时分支或重设超时重试 |
| `UMX_ERR_INVALID` (`-5`) | `Err::kInvalid` | `NULL` 指针、非法枚举、`timeout_ms < -1`、`UMX_COMPETING` 配 `UMX_START_TAIL`、`UMX_OVERWRITE` 或 `State` 调用 `Loan`/`View`、对非 POD 话题直接调纯 C POD 接口、对 `STATE_PP` / `Queue` 误用 `umx_state_get` | 核对参数与模式能力矩阵 |
| `UMX_ERR_SIZE` (`-6`) | `Err::kSize` | 写入 `len != elem_size`（定长）、`len > cap`、接收缓冲 `dst_cap < msg_len`（同时会将所需长度回写至 `*out_len`） | 扩容接收缓冲（参考 `*out_len`）或裁剪写入长度 |

---

## 5. 八条核心契约与高频避坑清单

1. **全链路限线程上下文调用**：不要在中断服务程序（ISR）或信号处理函数里直接调用任何 `umx_*` / `umx_wait_any` API。
2. **`UMX_OVERWRITE` 禁用 `Loan` / `View` / 非 POD**：为了保证慢读者永远不会阻断覆盖写入，覆盖队列不支持 `pin`，也不提供 `Loan` 和 `View`。
3. **每个 `Subscriber` 同一时刻最多持有 1 个 `View`**：在调用下一次 `TryRecv` / `TryRecvView` / `Close` / `Subscriber` 移动之前，必须显式或析构释放上一个 `View`，否则返回 `UMX_ERR_BUSY`。
4. **注意 `UMX_LOSSLESS` 在 `0` 订阅阶段的保留行为**：`UMX_LOSSLESS` 专程用于开机保留；若确认开机日志线程上线了但一直不读，队列写满会返回 `UMX_ERR_FULL`。传感器类可丢旧数据流务必使用默认的 `UMX_OVERWRITE`。
5. **`UMX_COMPETING` 必须传 `UMX_START_OLDEST` 且建议用哨兵停机**：所有工人线程共享 `g0` 游标，不允许传 `UMX_START_TAIL`。线程池退出时，向队列写入等于 worker 数量的哨兵任务（或设 `stop` 标志配合 `Recv` 短超时）即可优雅退出。
6. **`umx_waker_reg_t` 必须在退栈/销毁前先 `umx_detach_waker`**：外部自建等待线程（如 `examples/06`）在销毁同步原语或退出函数栈帧前必须先调用 `umx_detach_waker`，防止悬挂指针；且在 `on_signal(ctx)` 回调内**严禁回调任何 UMX API**（只能做设置事件/`pthread_cond_signal` 等轻量通知）。
7. **触发一次的唤醒需调用 `umx_rearm_waker`**：`umx_attach_waker` 采用边沿触发；回调触发后若外部线程打算继续等待下一批数据，消费空队列后需调 `umx_rearm_waker`，并通过 `umx_sub_has_data()` 复查后再睡眠（避免丢唤醒）。
8. **纯 C 清理安全**：所有句柄都应先用 `UMX_PUB_INIT` / `UMX_SUB_INIT` / `UMX_LOAN_INIT` / `UMX_VIEW_INIT` / `UMX_WAKER_REG_INIT` / `UMX_WAITSET_INIT` 初始化，`goto cleanup` 分支内对未打开或已关闭句柄重复调用关闭/释放函数均幂等安全返回 `UMX_OK`。
