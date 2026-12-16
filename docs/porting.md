# 平台适配、集成与编译配置指南

本文档面向将 **UMX** 集成到宿主工程或移植至嵌入式 RTOS 的开发者，集中说明编译期调优宏、CMake / `pkg-config` / 无构建系统直嵌步骤，以及 Zephyr、Apache NuttX、Linux、macOS 与非 POSIX RTOS 的适配方法。

---

## 1. 编译期配置宏与 CMake 选项速查表

> 所有编译宏均提供安全的平台自动默认值，仅在多核 32-bit MCU 降锁竞争或异常大尺寸 POSIX 结构时按需覆写。

| 配置宏 / CMake 变量 | 自动默认值 | 生效范围 / ABI 属性 | 作用与典型调整场景 |
|---|---|---|---|
| `UMX_WAIT_STRIPES` | 32 位 `1u` / 64 位 `4u` | **仅私有**（`src/umx_*.c`） | 等待者链条带 PI 互斥锁桶数。32 位单核 MCU 默认 `1` 以节省互斥锁句柄；双核 32 位 MCU（如 RP2350 / STM32H7）可设为 `2` 或 `4`；低并发 64 位嵌入式 Linux 可设为 `1`。 |
| `UMX_SUB_STRIPES` | 32 位 `1u` / 64 位 `4u` | **仅私有**（`src/umx_*.c`） | 订阅者链 / 回收驱逐条带 PI 互斥锁桶数。含义与调整原则同 `UMX_WAIT_STRIPES`。 |
| `UMX_POLL_EVENT_STORAGE_BYTES` | 32 位 `64u` / 64 位 `128u` | **公开 ABI**（`poll.c` 与全部调用方必须一致） | `umx_waitset_t` 内置条件等待事件缓冲字节数（需大于等于 `sizeof(umx_poll_event_t)`，如 NuttX 实测占 `52 B`）。若目标平台 `pthread_mutex_t + pthread_cond_t` 触发 `poll.c` 内 `_Static_assert`，调大本值即可（CMake 会以 `PUBLIC` 传播并在 `umx_poll.pc` 写入 `-D`）。 |
| `UMX_BUILD_POLL` | `ON` | CMake 选项 | 是否构建外置 `WaitAny` 多路等待插件 `umx_poll`（关闭后仅构建核心 `umx::umx`）。 |
| `UMX_INSTALL` | 顶层 `ON` / 子目录 `OFF` | CMake 选项 | 是否生成 `cmake --install`、`umxConfig.cmake` 与 `.pc` 安装规则。 |
| `UMX_WERROR` | 顶层 `ON` / 子目录 `OFF` | CMake 选项 | 是否启用 `-Werror`。通过 `add_subdirectory` / `FetchContent` 引入时自动关闭，避免新编译器告警阻断宿主构建。 |
| `UMX_BUILD_TESTS` / `UMX_BUILD_EXAMPLES` | `OFF` | CMake 选项 | 是否启用 C++17 测试、示例与基准套件（开启时需保持 `UMX_BUILD_POLL=ON`）。 |

---

## 2. 四种工程集成方式

### A. CMake `add_subdirectory` / `FetchContent`（推荐源码嵌入）

支持**纯 C 宿主工程**（`LANGUAGES C`，无需安装 C++ 编译器）以及 C/C++17 混合工程：

```cmake
cmake_minimum_required(VERSION 3.14)
project(my_firmware LANGUAGES C)  # 纯 C 工程无需开启 CXX

set(UMX_WAIT_STRIPES 1 CACHE STRING "" FORCE)  # 按需覆写，可选
set(UMX_SUB_STRIPES  1 CACHE STRING "" FORCE)
# set(UMX_BUILD_POLL OFF CACHE BOOL "" FORCE)  # 若无需 umx_wait_any 可关闭

add_subdirectory(third_party/umx)

add_executable(app main.c)
set_target_properties(app PROPERTIES C_STANDARD 11 C_STANDARD_REQUIRED ON C_EXTENSIONS OFF)
target_link_libraries(app PRIVATE umx::umx umx::umx_poll)
```

> C++ 工程在 `project(... LANGUAGES C CXX)` 或 `LANGUAGES CXX` 下链接 `umx::umx` 时会自动继承 `cxx_std_17`。

### B. `cmake --install` + `find_package(umx CONFIG REQUIRED)`

```bash
cmake -S . -B build-umx -DCMAKE_BUILD_TYPE=MinSizeRel \
  -DUMX_WAIT_STRIPES=1 -DUMX_SUB_STRIPES=1
cmake --build build-umx --parallel
cmake --install build-umx --prefix /opt/umx
```

下游 `CMakeLists.txt`：

```cmake
find_package(umx CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE umx::umx umx::umx_poll)  # 仅用核心时只写 umx::umx
```

> 安装产物头目录仅包含 3 个文件：`umx/umx.h`、`umx/topic.hpp` 与 `umx_poll/poll.h`。

### C. `pkg-config`（Makefile / 独立编译链）

安装时生成的 `umx.pc` 与 `umx_poll.pc` 使用 `${pcfiledir}` 相对前缀，**可整体打包迁移路径**（亦准确匹配 `cmake --install --prefix`）：

```bash
# 纯 C11 链接（零 libstdc++ 依赖）
PKG_CONFIG_PATH=/opt/umx/lib/pkgconfig \
  cc -std=c11 main.c $(PKG_CONFIG_PATH=/opt/umx/lib/pkgconfig pkg-config --cflags --libs --static umx_poll) -o app
```

### D. 无 CMake 直接源码嵌入（Keil / IAR / Makefile / RT-Thread / Zephyr 模块）

只需将以下 **4 个核心 `.c` 文件**（以及按需追加的 `1` 个 `poll.c`）加入目标编译列表：

- **核心必选（纯 C11）**：
  - `src/umx_stripes.c`
  - `src/umx_state.c`
  - `src/umx_queue.c`
  - `src/umx_api.c`
- **外置插件（可选，仅在调用 `umx_waitset_*` / `umx_wait_any` 时加入）**：
  - `components/umx_poll/src/poll.c`

头文件搜索路径（`-I`）：
- **编译核心 `.c` 文件时**：`-Iinclude -Isrc`（以及若开启插件，对 `poll.c` 加 `-Icomponents/umx_poll/include`）。
- **编译业务 `.c` / `.cc` 文件时**：仅 `-Iinclude`（以及可选 `-Icomponents/umx_poll/include`），**严禁把 `src/` 暴露给业务源码**。

推荐 MCU 编译 / 链接选项：
- C11：`-std=c11 -Os -Wall -Wextra -Wshadow -ffunction-sections -fdata-sections`
- C++17：`-std=c++17 -Os -fno-exceptions -fno-rtti -fno-threadsafe-statics -fno-use-cxa-atexit -Wall -Wextra -Wshadow -ffunction-sections -fdata-sections`
- 链接阶段附加 `-Wl,--gc-sections`（纯轮询固件可自动裁掉未使用的阻塞等待与部分路径）。

---

## 3. 最低 POSIX 依赖清单与 RTOS 资源预算

### 3.1 核心与 `umx_poll` 依赖的 POSIX 接口

除标准 C11 `<stdint.h>` / `<stdbool.h>` / `<stddef.h>` / `<stdatomic.h>` / `<stdalign.h>` / `<string.h>` 外，私有层 [umx_os_posix.h](../src/umx_os_posix.h) 与 [poll.c](../components/umx_poll/src/poll.c) 仅依赖以下 6 组接口：

1. `pthread_once`（惰性初始化全球条带锁）
2. `pthread_mutex_init` / `pthread_mutex_destroy` / `pthread_mutex_lock` / `pthread_mutex_unlock`
3. （可选 PI）`pthread_mutexattr_init` / `setprotocol(PTHREAD_PRIO_INHERIT)` / `destroy`（不支持自动降级普通互斥锁）
4. `pthread_cond_init` / `pthread_cond_destroy` / `pthread_cond_signal` / `pthread_cond_wait` / `pthread_cond_timedwait`（macOS 走 `pthread_cond_timedwait_relative_np`）
5. （可选单调时钟）`pthread_condattr_init` / `setclock(CLOCK_MONOTONIC)` / `destroy`
6. `clock_gettime(CLOCK_MONOTONIC, ...)`（与 `CLOCK_REALTIME` 兜底，含 `EINTR` 自动重试）

### 3.2 RTOS `pthread_mutex` / `pthread_cond` 数量预算公式

- **核心静态固定互斥锁**：`UMX_WAIT_STRIPES + UMX_SUB_STRIPES`（32 位 MCU 默认 **`1 + 1 = 2` 把**，与话题数量、订阅者数量无关）。
- **动态等待期间的临时锁与条件变量**：
  - 每个正在阻塞中的 `umx_wait` / `umx_recv(timeout != 0)` / 一次性 `umx_wait_any(NULL, ...)`：**`+1` mutex，`+1` condvar**；
  - 每个存活的可复用 `umx_waitset_t`（调用过 `umx_waitset_init` 至 `destroy`）：**`+1` mutex，`+1` condvar**。

**MCU 估算示例**：32 位 MCU 上 4 个线程并发阻塞等待 + 1 个持久 `umx_waitset_t` 时：
- 所需 `MAX_PTHREAD_MUTEX_COUNT >= (1 + 1) + 4 + 1 = 7`（预留余量配 `16` 充裕）；
- 所需 `MAX_PTHREAD_COND_COUNT  >= 4 + 1 = 5`（配 `16` 充裕）。

---

## 4. 平台专项适配配置

### 4.1 Zephyr OS（v3.7+）

`prj.conf` 最小必需配置（参见 [tests/rtos/zephyr/prj.conf](../tests/rtos/zephyr/prj.conf)）：

```ini
# 必须显式开启 C11：Zephyr zephyr_interface 默认会在应用选项后追加 -std=c99 覆盖 -std=c11，
# 导致缺失 max_align_t 与 _Alignas 报错
CONFIG_STD_C11=y

# POSIX 互斥锁 / 条件变量 / 线程配额
CONFIG_POSIX_API=y
CONFIG_MAX_PTHREAD_MUTEX_COUNT=16
CONFIG_MAX_PTHREAD_COND_COUNT=16
CONFIG_POSIX_THREAD_THREADS_MAX=8
CONFIG_MAIN_STACK_SIZE=4096
CONFIG_DYNAMIC_THREAD_ALLOC=y
CONFIG_DYNAMIC_THREAD_STACK_SIZE=1536

# 仅使用 C++17 wrapper (<umx/topic.hpp>) 时需要
CONFIG_CPP=y
CONFIG_STD_CPP17=y
CONFIG_GLIBCXX_LIBCPP=y
```

> **C++ 开启 `-Wshadow -Werror` 时的提示**：Zephyr 自身的 `<zephyr/posix/pthread.h>` / `<unistd.h>` 会声明 `stat(...)` / `fs_statvfs(...)` / `pthread_once(...)` 与同名 `struct` 触发 C++ `-Wshadow`。在业务 C++ 源文件包含系统 POSIX 头前用 `#pragma GCC diagnostic push / ignored "-Wshadow" / pop` 包裹即可（无需弱化对 `<umx/topic.hpp>` 的 `-Wshadow -Werror` 检查，写法见 [umx_rtos_smoke.cc](../tests/rtos/umx_rtos_smoke.cc#L4-L9)）。

### 4.2 Apache NuttX

- 启用 NuttX POSIX 线程与 `CLOCK_MONOTONIC`（需编译宏 `-D__NuttX__`）。
- 32 位 NuttX 的 `umx_wait_event_t`（含 `pthread_mutex_t + pthread_cond_t`）实测为 `52 B`，默认 `UMX_POLL_EVENT_STORAGE_BYTES=64u` 可直接装下；若业务自裁剪 NuttX 配置扩大了 `pthread_mutex_t` 体积，按提示调大该宏即可。
- C11 核心编译与 C++17 应用编译请严格拆开标志（参考 [tests/rtos/run_rtos_qemu.sh](../tests/rtos/run_rtos_qemu.sh)）。

### 4.3 Linux 与 macOS

- **Linux**：glibc 下自动通过 `_POSIX_THREAD_PRIO_INHERIT` 启用 `PTHREAD_PRIO_INHERIT`（遇 `ENOTSUP`/`EPERM` 自动降级普通锁），条件变量优先绑定 `CLOCK_MONOTONIC`。
- **macOS**：自动切换 `_DARWIN_C_SOURCE` 并使用 `pthread_cond_timedwait_relative_np` 计算单调相对剩余超时，避开 `CLOCK_REALTIME` 校时跳变。

---

## 5. 移植到无 POSIX 的原生 RTOS（FreeRTOS / RT-Thread / ThreadX）

如果目标平台未开启 POSIX 适配层，只需替换两个私有适配点，**核心状态引擎 `umx_state.c`、队列引擎 `umx_queue.c`、API 层 `umx_api.c` 与公共头零修改**：

1. **核心适配边界（[src/umx_os_posix.h](../src/umx_os_posix.h)，约 120 行）**：
   - 将 `g_stripes_once` / `umx_wait_lock` / `umx_sub_lock` 映射到原生优先级继承互斥锁（如 FreeRTOS `xSemaphoreCreateMutex()` + `xSemaphoreTake/Give`，或 ThreadX `tx_mutex_create(... TX_INHERIT)`）及静态启动一次性初始化；
   - 实现 `umx_wait_event_t` 4 个内联函数：`init`、`destroy`、`signal`、`wait(timeout_ms)`（可用二值信号量或事件标志组替代互斥锁+条件变量，避免阻塞等待与超时漂移）。
2. **`umx_poll` 适配边界（[components/umx_poll/src/poll.c](../components/umx_poll/src/poll.c) 第 16–106 行）**：
   - 同理替换 `umx_poll_event_t` 与 `poll_event_{init,destroy,wake_cb,wait}`，必要时同步调大 `UMX_POLL_EVENT_STORAGE_BYTES`。

> **不建议把 `g_wait_mtx` / `g_sub_mtx` 直接改写成裸 `CPSID i` 全局关中断**：① `g_wait_mtx` 持锁期间直接调用唤醒回调 `on_signal(ctx)`（内部会触发 OS 阻塞原语或用户函数）；② `g_sub_mtx` 持锁期间可能执行大字节环清零与非 POD `t->dtor()`；③ 非特权级任务执行 `CPSID i` 会被硬件静默忽略且无法保护双核 MCU。使用优先级继承互斥锁时，高优先级硬件中断全程零延迟抢占。
