/**
 * @file umx_rtos_smoke.cc
 * Hardware-emulated RTOS POSIX verification suite for Zephyr & Apache NuttX
 * running on ARM Cortex-M3 (64 KB SRAM) under QEMU.
 *
 * C++17 with -fno-exceptions -fno-rtti.
 */

#include "core/wake.h"
#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic.h>
#include <umx/types.h>
#include <umx/umx_c.h>
#include <umx/waker.h>
#include <umx/waker_posix.h>
#include <umx/waker_rtos.h>
#include <umx_pal/pal.h>
#include <umx_wq/sub_work_item.h>
#include <umx_wq/work_queue.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#if defined(UMX_RTOS_NUTTX)
#include <nuttx/wdog.h>
#endif
#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
#include "cmsis_os2.h"
// RTX5 has no POSIX layer: a minimal pthread_create/join shim over pal::Thread
// keeps the shared smoke body identical across Zephyr / NuttX / RTX5.
namespace rtx5_shim {
struct Slot {
  umx::pal::Thread th;
  void *(*fn)(void *);
  void *arg;
};
}  // namespace rtx5_shim
bool UmxPalRtx5SmokeRun();  // tests/rtos/rtx5/pal_rtx5_smoke.cc
void UmxRtx5SetIrq0Callback(void (*cb)());
void UmxRtx5TriggerIrq0();
struct pthread_attr_t {
  size_t stack;
};
using pthread_t = rtx5_shim::Slot *;
inline int pthread_attr_init(pthread_attr_t *a) { a->stack = 0; return 0; }
inline int pthread_attr_destroy(pthread_attr_t *) { return 0; }
inline int pthread_attr_setstacksize(pthread_attr_t *a, size_t n) { a->stack = n; return 0; }
inline int pthread_create(pthread_t *t, const pthread_attr_t *a, void *(*fn)(void *), void *arg) {
  auto *slot = umx::pal::New<rtx5_shim::Slot>();
  if (!slot) return -1;
  slot->fn = fn;
  slot->arg = arg;
  umx::pal::ThreadOptions o;
  o.stack_bytes = a ? a->stack : 0u;
  if (!slot->th.Start([](void *p) {
        auto *sl = static_cast<rtx5_shim::Slot *>(p);
        (void)sl->fn(sl->arg);
      }, slot, o)) {
    umx::pal::Delete(slot);
    return -1;
  }
  *t = slot;
  return 0;
}
inline int pthread_join(pthread_t t, void **) {
  t->th.Join();
  umx::pal::Delete(t);
  return 0;
}
#else
#include <pthread.h>
#endif

struct McuImuPod {
  uint32_t seq_val;
  int32_t gyro_xyz[3];
};
UMX_ASSERT_WIRE_POD(McuImuPod, 16);

UMX_DEFINE_TOPIC(mcu_snap_u32, uint32_t, 1, UMX_INIT(42u));
UMX_DEFINE_TOPIC(mcu_snap_pod, McuImuPod, 1, UMX_INIT({7u, {1, 2, 3}}));

namespace {

void QemuExit(int code) {
  (void)code;
  // ARMv7-M AIRCR SYSRESETREQ cleanly terminates QEMU when invoked with -no-reboot.
  *reinterpret_cast<volatile uint32_t *>(0xE000ED0Cu) = 0x05FA0004u;
  for (;;) {
  }
}

#define UMX_RTOS_CHECK(cond)                                             \
  do {                                                                   \
    if (!(cond)) {                                                       \
      std::printf("[FAIL] line %d: %s\n", __LINE__, #cond);              \
      std::fflush(stdout);                                               \
      QemuExit(1);                                                       \
    }                                                                    \
  } while (0)

std::atomic<uint32_t> g_sim_ms{0};
uint64_t ReadSimNs() {
  return static_cast<uint64_t>(g_sim_ms.load(std::memory_order_acquire)) *
         umx::pal::kNsPerMs;
}

std::atomic<uint32_t> g_alloc_cnt{0};
std::atomic<uint32_t> g_free_cnt{0};

void *RtosCountingAlloc(size_t sz) {
  g_alloc_cnt.fetch_add(1, std::memory_order_relaxed);
  return std::malloc(sz);
}

void RtosCountingFree(void *p) {
  if (p) {
    g_free_cnt.fetch_add(1, std::memory_order_relaxed);
    std::free(p);
  }
}

// 1. Monotonic clock + sim-time hook
void TestClock() {
  using namespace umx::pal;
  const uint64_t t0 = MonotonicTimeNs();
  for (volatile int i = 0; i < 5000; ++i) {
    CpuRelax();
  }
  ThreadYield();
  const uint64_t t1 = MonotonicTimeNs();
  UMX_RTOS_CHECK(t1 >= t0);

  g_sim_ms.store(777u, std::memory_order_release);
  SetClockHook(&ReadSimNs);
  UMX_RTOS_CHECK(HasClockHook());
  UMX_RTOS_CHECK(MonotonicTimeNs() == 777ULL * kNsPerMs);
  SetClockHook(nullptr);
  UMX_RTOS_CHECK(!HasClockHook());
  std::printf("[PASS] 1/14 umx_pal clock & sim-time hook (kCacheLineSize=%u)\n",
              static_cast<unsigned>(kCacheLineSize));
}

// 2. Mutex & CondVar across real RTOS pthreads
struct CvWorkerCtx {
  umx::pal::Mutex mu;
  umx::pal::CondVar cv;
  bool started{false};
  bool ready{false};
};

void *CvSignalerEntry(void *arg) {
  auto *ctx = static_cast<CvWorkerCtx *>(arg);
  {
    umx::pal::LockGuard<umx::pal::Mutex> lk(ctx->mu);
    ctx->started = true;
    ctx->cv.NotifyAll();
  }
  // Busy/yield delay ~10 ms using monotonic clock
  const uint64_t start = umx::pal::MonotonicTimeNs();
  while (umx::pal::MonotonicTimeNs() - start < 10ULL * umx::pal::kNsPerMs) {
    umx::pal::ThreadYield();
  }
  {
    umx::pal::LockGuard<umx::pal::Mutex> lk(ctx->mu);
    ctx->ready = true;
  }
  ctx->cv.NotifyOne();
  return nullptr;
}

void TestMutexAndCondVar() {
  using namespace umx::pal;
  CvWorkerCtx ctx;

  // Verify timeout on un-signaled CondVar
  {
    LockGuard<Mutex> lk(ctx.mu);
    const uint64_t t0 = MonotonicTimeNs();
    const bool ok = ctx.cv.WaitForNs(ctx.mu, 15ULL * kNsPerMs, [&] { return ctx.ready; });
    const uint64_t dt = MonotonicTimeNs() - t0;
    UMX_RTOS_CHECK(!ok);
    UMX_RTOS_CHECK(dt >= 5ULL * kNsPerMs);
  }

  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setstacksize(&attr, 1536);

  pthread_t tid{};
  UMX_RTOS_CHECK(pthread_create(&tid, &attr, &CvSignalerEntry, &ctx) == 0);
  pthread_attr_destroy(&attr);

  {
    LockGuard<Mutex> lk(ctx.mu);
    ctx.cv.Wait(ctx.mu, [&] { return ctx.started; });
    const bool ok = ctx.cv.WaitForNs(ctx.mu, 500ULL * kNsPerMs, [&] { return ctx.ready; });
    UMX_RTOS_CHECK(ok);
  }
  pthread_join(tid, nullptr);
  std::printf("[PASS] 2/14 umx_pal Mutex & CondVar cross-pthread wakeup + timeout\n");
}

// 3. Pluggable Allocator & 64B/128B aligned allocation
void TestAllocator() {
  using namespace umx::pal;
  g_alloc_cnt.store(0);
  g_free_cnt.store(0);
  UMX_RTOS_CHECK(SetAllocator(&RtosCountingAlloc, &RtosCountingFree));

  void *p64 = AllocAligned(96, 64);
  UMX_RTOS_CHECK(p64 != nullptr);
  UMX_RTOS_CHECK((reinterpret_cast<uintptr_t>(p64) & 63u) == 0u);
  std::memset(p64, 0x5A, 96);
  FreeAligned(p64);

  struct alignas(64) Aligned64 {
    uint32_t tag;
    explicit Aligned64(uint32_t t) : tag(t) {}
  };
  auto *obj = New<Aligned64>(0xCAFEBABEu);
  UMX_RTOS_CHECK(obj != nullptr);
  UMX_RTOS_CHECK((reinterpret_cast<uintptr_t>(obj) & 63u) == 0u);
  UMX_RTOS_CHECK(obj->tag == 0xCAFEBABEu);
  Delete(obj);

  UMX_RTOS_CHECK(g_alloc_cnt.load() == 2u);
  UMX_RTOS_CHECK(g_free_cnt.load() == 2u);
  UMX_RTOS_CHECK(SetAllocator(nullptr, nullptr));
  std::printf("[PASS] 3/14 umx_pal custom allocator & 64B aligned New/Delete\n");
}

// 4. ValidateTopicName & ValidateDomainName on MCU
void TestNameValidationOnMcu() {
  UMX_RTOS_CHECK(umx::ValidateTopicName("/sensor/imu/0"));
  UMX_RTOS_CHECK(!umx::ValidateTopicName("sensor/imu/0"));
  UMX_RTOS_CHECK(!umx::ValidateTopicName("/sensor/../imu"));
  UMX_RTOS_CHECK(umx::ValidateDomainName("default"));
  UMX_RTOS_CHECK(!umx::ValidateDomainName("../escape"));
  std::printf("[PASS] 4/14 umx ValidateTopicName & ValidateDomainName\n");
}

// 5. Static best-effort Topic<T> (SlotPubSubRingCore) pub/sub + Loan on Cortex-M3
void TestInlineRingOnMcu() {
  alignas(64) static uint8_t s_ring_buf[512];

  umx::NodeOptions nopts{};
  nopts.domain = "mcu_slot_dom";
  umx::Node node(nopts);
  UMX_RTOS_CHECK(node.valid());

  const umx::TopicConfig cfg{4u};
  const umx::Topic<McuImuPod> kImu("/mcu/slot/imu", cfg);

  const size_t req = umx::Node::RequiredStaticBytes(kImu);
  UMX_RTOS_CHECK(req > 0u && req <= sizeof(s_ring_buf));
  UMX_RTOS_CHECK(node.RegisterStatic(kImu, s_ring_buf, sizeof(s_ring_buf)) ==
                 UMX_OK);

  auto pub = node.Advertise(kImu);
  auto sub = node.Subscribe(kImu, umx::SubscribeOptions{false, umx::History::kNone});
  UMX_RTOS_CHECK(pub.valid() && sub.valid());

  for (uint32_t i = 0; i < 6; ++i) {
    McuImuPod p{i, {static_cast<int32_t>(i * 10), -20, 30}};
    UMX_RTOS_CHECK(pub.Publish(p) == UMX_OK);
  }
  // SlotRing depth=4 -> dropped 0,1; retained 2,3,4,5.
  for (uint32_t expected = 2; expected < 6; ++expected) {
    McuImuPod out{};
    umx::SampleMeta meta{};
    UMX_RTOS_CHECK(sub.TryRecv(&out, &meta) == UMX_OK);
    UMX_RTOS_CHECK(out.seq_val == expected);
    UMX_RTOS_CHECK(meta.payload_len == sizeof(McuImuPod));
  }
  UMX_RTOS_CHECK(sub.dropped_count() == 2u);

  // Loan + Send on Cortex-M3
  {
    auto loan = pub.Loan();
    UMX_RTOS_CHECK(loan.valid());
    loan->seq_val = 99u;
    loan->gyro_xyz[0] = 777;
    UMX_RTOS_CHECK(loan.Send() == UMX_OK);
  }
  McuImuPod loan_out{};
  umx::SampleMeta loan_meta{};
  UMX_RTOS_CHECK(sub.TryRecv(&loan_out, &loan_meta) == UMX_OK);
  UMX_RTOS_CHECK(loan_out.seq_val == 99u && loan_out.gyro_xyz[0] == 777);
  UMX_RTOS_CHECK(loan_meta.payload_len == sizeof(McuImuPod));

  std::printf("[PASS] 5/14 umx Static SlotPubSub (%u B) lock-free on Cortex-M3\n",
              static_cast<unsigned>(req));
}

// 6. Static UMX_LOSSLESS BytesTopic (MpmcRingCore) Shrink-on-Send + 1-to-2 zero-copy on Cortex-M3
void TestZeroCopyRingOnMcu() {
  alignas(64) static uint8_t s_zc_buf[2560];

  umx::NodeOptions nopts{};
  nopts.domain = "mcu_zc_dom";
  umx::Node node(nopts);
  UMX_RTOS_CHECK(node.valid());

  const umx::BytesTopicConfig bcfg{512u, UMX_LOSSLESS, 8u};
  const umx::BytesTopic kBlob("/mcu/zc/blob", bcfg, 0x55667788u);

  const size_t req = umx::Node::RequiredStaticBytes(kBlob);
  UMX_RTOS_CHECK(req > 0u && req <= sizeof(s_zc_buf));
  UMX_RTOS_CHECK(node.RegisterStatic(kBlob, s_zc_buf, sizeof(s_zc_buf)) ==
                 UMX_OK);

  auto pub = node.Advertise(kBlob);
  auto sub1 = node.Subscribe(kBlob);
  auto sub2 = node.Subscribe(kBlob);
  UMX_RTOS_CHECK(pub.valid() && sub1.valid() && sub2.valid());

  // Reserve 128 B each time, commit only 20 B -> Shrink-on-Send fits 6 frames in 512 B!
  for (uint32_t i = 0; i < 6; ++i) {
    auto loan = pub.Loan(128u);
    UMX_RTOS_CHECK(loan.valid());
    for (uint32_t b = 0; b < 20u; ++b) {
      loan.bytes()[b] = static_cast<uint8_t>(i + b);
    }
    UMX_RTOS_CHECK(loan.Send(20u) == UMX_OK);
  }

  for (uint32_t i = 0; i < 6; ++i) {
    umx::BytesView v1, v2;
    UMX_RTOS_CHECK(sub1.TryRecv(&v1) == UMX_OK);
    UMX_RTOS_CHECK(sub2.TryRecv(&v2) == UMX_OK);
    UMX_RTOS_CHECK(v1.bytes() == v2.bytes());  // True 1-writer 2-reader zero-copy!
    UMX_RTOS_CHECK(v1.size() == 20u && v1.bytes()[0] == static_cast<uint8_t>(i));
  }

  std::printf("[PASS] 6/14 umx Static BytesTopic zero-copy (%u B) on Cortex-M3\n",
              static_cast<unsigned>(req));
}

// 9. ChannelWake zero-RMW fast path + cross-pthread WaitForData & WaitAnyChannel on Cortex-M3
struct McuWakeCtx {
  umx::Node *node;
  umx::detail::ChannelHotHeader *hot_a;
  umx::detail::ChannelHotHeader *hot_b;
  umx::TopicConfig cfg;
};

void *McuWakeProducerEntry(void *arg) {
  auto *ctx = static_cast<McuWakeCtx *>(arg);
  auto pub_a = ctx->node->Advertise<McuImuPod>("/mcu/wake/a", ctx->cfg);
  auto pub_b = ctx->node->Advertise<McuImuPod>("/mcu/wake/b", ctx->cfg);
  UMX_RTOS_CHECK(pub_a.valid() && pub_b.valid());

  // Wait until main thread parks on channel A, then publish.
  while (!ctx->hot_a->has_watchers()) {
    umx::pal::ThreadYield();
  }
  McuImuPod p1{111u, {1, 2, 3}};
  UMX_RTOS_CHECK(pub_a.Publish(p1) == UMX_OK);

  // Wait until main thread parks on WaitAnyChannel (A + B), then wake via B.
  while (!ctx->hot_b->has_watchers()) {
    umx::pal::ThreadYield();
  }
  McuImuPod p2{222u, {4, 5, 6}};
  UMX_RTOS_CHECK(pub_b.Publish(p2) == UMX_OK);
  return nullptr;
}

void TestChannelWakeOnMcu() {
  alignas(64) static uint8_t s_wake_a[512];
  alignas(64) static uint8_t s_wake_b[512];

  umx::NodeOptions nopts{};
  nopts.domain = "mcu_wake_dom";
  umx::Node node(nopts);
  UMX_RTOS_CHECK(node.valid());

  const umx::TopicConfig cfg{2u};
  const umx::SubscribeOptions no_hist{false, umx::History::kNone};

  const size_t req = umx::Node::RequiredStaticBytes<McuImuPod>(cfg);
  UMX_RTOS_CHECK(req > 0u && req <= sizeof(s_wake_a));
  UMX_RTOS_CHECK(node.RegisterStatic<McuImuPod>("/mcu/wake/a", s_wake_a,
                                                sizeof(s_wake_a), cfg) == UMX_OK);
  UMX_RTOS_CHECK(node.RegisterStatic<McuImuPod>("/mcu/wake/b", s_wake_b,
                                                sizeof(s_wake_b), cfg) == UMX_OK);

  auto sub_a = node.Subscribe<McuImuPod>("/mcu/wake/a", cfg, no_hist);
  auto sub_b = node.Subscribe<McuImuPod>("/mcu/wake/b", cfg, no_hist);
  UMX_RTOS_CHECK(sub_a.valid() && sub_b.valid());

  umx::detail::ChannelHotHeader *hot_a =
      umx::detail::GetHotHeader(umx::WaitItem(sub_a));
  umx::detail::ChannelHotHeader *hot_b =
      umx::detail::GetHotHeader(umx::WaitItem(sub_b));
  UMX_RTOS_CHECK(hot_a != nullptr && hot_b != nullptr);

  // Verify zero-RMW fast path: publishing with 0 watchers leaves notify_flags == 0.
  {
    auto w = node.Advertise<McuImuPod>("/mcu/wake/a", cfg);
    UMX_RTOS_CHECK(w.valid());
    McuImuPod p0{0u, {0, 0, 0}};
    UMX_RTOS_CHECK(w.Publish(p0) == UMX_OK);
    UMX_RTOS_CHECK(hot_a->notify_flags.load(std::memory_order_acquire) == 0u);
    McuImuPod drain{};
    UMX_RTOS_CHECK(sub_a.TryRecv(&drain) == UMX_OK);
  }

  // Verify timeout when idle.
  UMX_RTOS_CHECK(sub_a.WaitForData(10LL * static_cast<int64_t>(umx::pal::kNsPerMs)) ==
                 UMX_ERR_TIMEOUT);

  McuWakeCtx ctx{&node, hot_a, hot_b, cfg};
  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setstacksize(&attr, 1536);

  pthread_t tid{};
  UMX_RTOS_CHECK(pthread_create(&tid, &attr, &McuWakeProducerEntry, &ctx) == 0);
  pthread_attr_destroy(&attr);

  // 1) Single-channel WaitForData wakeup.
  UMX_RTOS_CHECK(sub_a.WaitForData(500LL * static_cast<int64_t>(umx::pal::kNsPerMs)) == UMX_OK);
  McuImuPod out{};
  UMX_RTOS_CHECK(sub_a.TryRecv(&out) == UMX_OK && out.seq_val == 111u);

  // 2) Multi-channel WaitAny wakeup on channel index 1 (/mcu/wake/b).
  const umx::WaitItem items[2] = {umx::WaitItem(sub_a), umx::WaitItem(sub_b)};
  size_t ready_idx = 99u;
  UMX_RTOS_CHECK(umx::WaitAny(
                     items, 2, 500LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                     &ready_idx) == UMX_OK);
  UMX_RTOS_CHECK(ready_idx == 1u);
  UMX_RTOS_CHECK(sub_b.TryRecv(&out) == UMX_OK && out.seq_val == 222u);

  pthread_join(tid, nullptr);
  std::printf("[PASS] 7/14 umx ChannelWake WaitForData & WaitAnyChannel on Cortex-M3\n");
}

// 8. L3 Node + Topic<T>/TopicGroup<T> + RegisterStatic + C11 ABI on Cortex-M3
void TestNodeAndCAbiOnMcu() {
  alignas(64) static uint8_t s_node_static[512];

  umx::NodeOptions opts{};
  opts.domain = "mcu_dom";
  umx::Node node(opts);
  UMX_RTOS_CHECK(node.valid());

  const umx::TopicConfig cfg{1u};
  const umx::TopicGroup<McuImuPod> kImu("/mcu/imu", cfg);

  UMX_RTOS_CHECK(umx::Node::RequiredStaticBytes<McuImuPod>(cfg) <=
                 sizeof(s_node_static));
  UMX_RTOS_CHECK(node.RegisterStatic(kImu[0], s_node_static,
                                     sizeof(s_node_static)) == UMX_OK);

  auto pub = node.Advertise(kImu[0]);
  auto sub = node.Subscribe(kImu[0]);
  UMX_RTOS_CHECK(pub.valid() && sub.valid());

  McuImuPod sample{321u, {10, -20, 30}};
  UMX_RTOS_CHECK(pub.Publish(sample) == UMX_OK);

  McuImuPod out{};
  umx::SampleMeta meta{};
  UMX_RTOS_CHECK(sub.TryRecv(&out, &meta) == UMX_OK);
  UMX_RTOS_CHECK(out.seq_val == 321u && out.gyro_xyz[2] == 30 &&
                 meta.payload_len == sizeof(McuImuPod));

  // Verify ListTopics on MCU
  int listed = 0;
  UMX_RTOS_CHECK(node.ListTopics(
                     "/mcu/imu",
                     [](const umx::TopicInfo *info, void *raw) -> bool {
                       if (std::strcmp(info->topic, "/mcu/imu/0") == 0) {
                         ++(*static_cast<int *>(raw));
                       }
                       return true;
                     },
                     &listed) == UMX_OK);
  UMX_RTOS_CHECK(listed == 1);

  // Verify C11 ABI attaches to the exact same topic on Cortex-M3!
  umx_node_options_t copts;
  umx_node_options_default(&copts);
  copts.domain = "mcu_dom";
  umx_node_t *cnode = nullptr;
  UMX_RTOS_CHECK(umx_node_create(&copts, &cnode) == UMX_OK);

  umx_raw_sub_t *crsub = nullptr;
  UMX_RTOS_CHECK(umx_raw_sub_open(cnode, "/mcu/imu/0", nullptr, &crsub) ==
                 UMX_OK);
  McuImuPod cout{};
  umx_sample_meta_t cmeta{};
  UMX_RTOS_CHECK(umx_raw_sub_try_recv(crsub, &cout, sizeof(cout), &cmeta) ==
                 UMX_OK);
  UMX_RTOS_CHECK(cout.seq_val == 321u &&
                 cmeta.payload_len == sizeof(McuImuPod));

  umx_raw_sub_destroy(crsub);
  umx_node_destroy(cnode);
  std::printf("[PASS] 8/14 umx Node, TopicGroup, RegisterStatic & C11 ABI on Cortex-M3\n");
}

// 11. Three-in-one EventLoop + AsyncDispatcher on Cortex-M3 (real RTOS pthread)
void TestEventLoopAndAsyncOnMcu() {
  alignas(64) static uint8_t s_el_buf[512];

  umx::NodeOptions opts{};
  opts.domain = "mcu_el_dom";
  umx::Node node(opts);
  UMX_RTOS_CHECK(node.valid());

  const umx::TopicConfig cfg{2u};
  UMX_RTOS_CHECK(node.RegisterStatic<McuImuPod>("/mcu/el", s_el_buf,
                                                sizeof(s_el_buf), cfg) == UMX_OK);

  auto pub = node.Advertise<McuImuPod>("/mcu/el", cfg);
  auto sub = node.Subscribe<McuImuPod>(
      "/mcu/el", cfg, umx::SubscribeOptions{false, umx::History::kNone});
  UMX_RTOS_CHECK(pub.valid() && sub.valid());

  // 1) Zero-thread EventLoop: OnDataWithDeadline + AddPeriodic
  {
    umx::EventLoop loop;
    int got = 0;
    int ticks = 0;
    auto h1 = loop.OnDataWithDeadline(
        sub, 100ULL * umx::pal::kNsPerMs,
        [&](const McuImuPod &p) { got += static_cast<int>(p.seq_val); },
        []() {});
    auto h2 = loop.AddPeriodic(10ULL * umx::pal::kNsPerMs, [&]() {
      ++ticks;
      if (ticks == 1) {
        McuImuPod m{50u, {1, 2, 3}};
        UMX_RTOS_CHECK(pub.Publish(m) == UMX_OK);
      } else if (ticks >= 2) {
        loop.Stop();
      }
    });
    UMX_RTOS_CHECK(h1.valid() && h2.valid());
    UMX_RTOS_CHECK(loop.Run() == UMX_OK);
    UMX_RTOS_CHECK(ticks >= 2 && got == 50);
  }

  // 2) Explicit AsyncDispatcher with compact 1536 B RTOS thread stack
  {
    umx::AsyncDispatcher disp;
    umx::pal::WakeEvent done_ev{};
    std::atomic<uint32_t> async_sum{0u};
    auto h = disp.OnData(sub, [&](const McuImuPod &p) {
      async_sum.fetch_add(p.seq_val, std::memory_order_release);
      done_ev.Signal();
    });
    UMX_RTOS_CHECK(h.valid());

    umx::DispatcherOptions dopts{};
    dopts.stack_bytes = 1536u;
    UMX_RTOS_CHECK(disp.Start(dopts) == UMX_OK);

    McuImuPod m{77u, {4, 5, 6}};
    UMX_RTOS_CHECK(pub.Publish(m) == UMX_OK);

    UMX_RTOS_CHECK(done_ev.WaitForNs(1000ULL * umx::pal::kNsPerMs));
    UMX_RTOS_CHECK(async_sum.load(std::memory_order_acquire) == 77u);
    UMX_RTOS_CHECK(disp.Remove(h));
    disp.Stop();
  }

  std::printf("[PASS] 9/14 umx EventLoop & AsyncDispatcher on Cortex-M3\n");
}

// 10. UMX_LOSSLESS 0-subscriber retention on Cortex-M3
void TestLosslessOnMcu() {
  // Static UMX_LOSSLESS 0-subscriber retention + strict subscribers on Cortex-M3
  alignas(64) static uint8_t s_kafka_buf[2048];
  umx::NodeOptions nopts{};
  nopts.domain = "mcu_kafka_dom";
  umx::Node node(nopts);
  UMX_RTOS_CHECK(node.valid());

  const umx::Topic<McuImuPod> kTopic("/mcu/kafka",
                                     umx::TopicConfig{2u, UMX_LOSSLESS});

  UMX_RTOS_CHECK(umx::Node::RequiredStaticBytes(kTopic) <= sizeof(s_kafka_buf));
  UMX_RTOS_CHECK(node.RegisterStatic(kTopic, s_kafka_buf, sizeof(s_kafka_buf)) ==
                 UMX_OK);

  McuImuPod tmp_get{};
  UMX_RTOS_CHECK(node.Get(kTopic, &tmp_get) == UMX_ERR_UNSUPPORTED);

  auto pub = node.Advertise(kTopic);
  UMX_RTOS_CHECK(pub.valid());
  McuImuPod p1{11u, {1, 2, 3}};
  McuImuPod p2{22u, {4, 5, 6}};
  McuImuPod p3{33u, {7, 8, 9}};
  UMX_RTOS_CHECK(pub.Publish(p1) == UMX_OK);
  UMX_RTOS_CHECK(pub.Publish(p2) == UMX_OK);
  UMX_RTOS_CHECK(pub.Publish(p3) == UMX_ERR_FULL);

  auto s1 = node.Subscribe(kTopic);
  auto s2 = node.Subscribe(kTopic);
  UMX_RTOS_CHECK(s1.valid() && s2.valid());
  UMX_RTOS_CHECK(s1.has_backpressure() && s2.has_backpressure());

  McuImuPod o1{}, o2{};
  UMX_RTOS_CHECK(s1.TryRecv(&o1) == UMX_OK && o1.seq_val == 11u);
  UMX_RTOS_CHECK(s2.TryRecv(&o2) == UMX_OK && o2.seq_val == 11u);
  UMX_RTOS_CHECK(pub.Publish(p3) == UMX_OK);
  UMX_RTOS_CHECK(s1.TryRecv(&o1) == UMX_OK && o1.seq_val == 22u);
  UMX_RTOS_CHECK(s1.TryRecv(&o1) == UMX_OK && o1.seq_val == 33u);

  std::printf("[PASS] 10/14 umx UMX_LOSSLESS on Cortex-M3\n");
}

// 11. Zero-heap umx_wq WorkQueue coalescing & TypedSubWorkItem on Cortex-M3
void TestWorkQueueOnMcu() {
  umx::wq::WorkQueue wq;
  uint32_t runs = 0u;
  umx::wq::WorkItem w(
      [](void *ctx) { ++(*static_cast<uint32_t *>(ctx)); }, &runs);

  // Coalescing: 5 schedules -> 1 execution, zero heap!
  for (int i = 0; i < 5; ++i) {
    UMX_RTOS_CHECK(wq.ScheduleNow(w));
  }
  UMX_RTOS_CHECK(wq.pending_ready() == 1u);
  UMX_RTOS_CHECK(wq.RunOnce(0));
  UMX_RTOS_CHECK(!wq.RunOnce(0));
  UMX_RTOS_CHECK(runs == 1u);

  // TypedSubWorkItem draining static Topic<T> on WorkQueue
  alignas(64) static uint8_t s_wq_ring[512];
  umx::NodeOptions no{};
  no.domain = "mcu_wq";
  umx::Node node(no);
  UMX_RTOS_CHECK(node.valid());

  umx::Topic<McuImuPod> top("/wq/imu", umx::TopicConfig{2u});
  UMX_RTOS_CHECK(node.RegisterStatic(top, s_wq_ring, sizeof(s_wq_ring)) ==
                 UMX_OK);
  auto pub = node.Advertise(top);
  auto sub = node.Subscribe(top);
  UMX_RTOS_CHECK(pub.valid() && sub.valid());

  uint32_t sub_sum = 0u;
  umx::wq::TypedSubWorkItem<McuImuPod, 4u> swi;
  UMX_RTOS_CHECK(swi.Init(
      wq, sub,
      [](const McuImuPod &m, const umx::SampleMeta & /*meta*/, void *ctx) {
        *static_cast<uint32_t *>(ctx) += m.seq_val;
      },
      &sub_sum));

  UMX_RTOS_CHECK(pub.Publish(McuImuPod{10u, {0, 0, 0}}) == UMX_OK);
  UMX_RTOS_CHECK(pub.Publish(McuImuPod{20u, {0, 0, 0}}) == UMX_OK);
  UMX_RTOS_CHECK(swi.Notify());
  UMX_RTOS_CHECK(swi.Notify());  // Coalesced!
  UMX_RTOS_CHECK(wq.RunOnce(0));
  UMX_RTOS_CHECK(sub_sum == 30u);

  std::printf("[PASS] 11/14 umx_wq zero-heap WorkQueue & SubWorkItem on Cortex-M3\n");
}

void *WakeSignalerEntry(void *arg) {
  umx::pal::ThreadYield();
  static_cast<umx::pal::WakeEvent *>(arg)->Signal();
  return nullptr;
}

void TestWakeEventOnMcu() {
  using namespace umx::pal;
  WakeEvent ev;
  UMX_RTOS_CHECK(!ev.TryWait());
  for (int i = 0; i < 1000; ++i) ev.Signal();  // coalesced, never blocks
  UMX_RTOS_CHECK(ev.TryWait());
  UMX_RTOS_CHECK(!ev.TryWait());
  UMX_RTOS_CHECK(!ev.WaitForNs(15ULL * kNsPerMs));

  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setstacksize(&attr, 1536);
  pthread_t tid{};
  UMX_RTOS_CHECK(pthread_create(&tid, &attr, &WakeSignalerEntry, &ev) == 0);
  pthread_attr_destroy(&attr);
  UMX_RTOS_CHECK(ev.WaitForNs(1000ULL * kNsPerMs));
  pthread_join(tid, nullptr);
  std::printf("[PASS] 12/14 umx_pal WakeEvent coalesce / timeout / cross-thread on Cortex-M3\n");
}

alignas(64) static uint8_t s_isr_ring[512];
alignas(8) static uint8_t s_isr_disp_stack[2048];
static umx::Publisher<McuImuPod> *g_mcu_isr_pub = nullptr;
static umx::Publisher<uint32_t> *g_mcu_u32_isr_pub = nullptr;
static umx::Publisher<McuImuPod> *g_mcu_snap_pod_isr_pub = nullptr;
static std::atomic<uint32_t> g_mcu_isr_seq{0u};
static std::atomic<uint32_t> g_mcu_isr_err{0u};

void McuIsrEmitOnce() {
  if (umx::Publisher<McuImuPod> *pub = g_mcu_isr_pub) {
    const uint32_t seq =
        g_mcu_isr_seq.fetch_add(1u, std::memory_order_acq_rel) + 1u;
    McuImuPod p{0xABCD0000u + seq, {static_cast<int16_t>(seq), 8, 9}};
    if (pub->Publish(p) != UMX_OK) {
      g_mcu_isr_err.fetch_add(1u, std::memory_order_acq_rel);
    }
  }
  if (umx::Publisher<uint32_t> *upub = g_mcu_u32_isr_pub) {
    if (upub->Publish(0xCAFE1234u) != UMX_OK) {
      g_mcu_isr_err.fetch_add(1u, std::memory_order_acq_rel);
    }
  }
  if (umx::Publisher<McuImuPod> *ppub = g_mcu_snap_pod_isr_pub) {
    McuImuPod sp{0x8899u, {4, 5, 6}};
    if (ppub->Publish(sp) != UMX_OK) {
      g_mcu_isr_err.fetch_add(1u, std::memory_order_acq_rel);
    }
  }
}

#if defined(__ZEPHYR__)
static struct k_timer s_z_isr_timer;
static struct k_sem s_z_isr_sem;
void OnZephyrIsrTimer(struct k_timer *) { McuIsrEmitOnce(); }
#elif defined(UMX_RTOS_NUTTX)
static struct wdog_s s_nuttx_isr_wdog;
static sem_t s_nuttx_isr_sem;
void OnNuttXIsrWdog(wdparm_t) { McuIsrEmitOnce(); }
#elif defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
void OnRtx5Irq0Publish() { McuIsrEmitOnce(); }
#endif

void TestIsrPublishOnMcu() {
  umx::NodeOptions nopts{};
  nopts.domain = "mcu_isr_dom";
  nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
  umx::Node node(nopts);
  UMX_RTOS_CHECK(node.valid());

  const umx::TopicConfig cfg{4u};
  const umx::SubscribeOptions no_hist{false, umx::History::kNone};
  const size_t req = umx::Node::RequiredStaticBytes<McuImuPod>(cfg);
  UMX_RTOS_CHECK(req > 0u && req <= sizeof(s_isr_ring));
  UMX_RTOS_CHECK(node.RegisterStatic<McuImuPod>("/mcu/isr/sig", s_isr_ring,
                                                sizeof(s_isr_ring),
                                                cfg) == UMX_OK);

  auto pub = node.Advertise<McuImuPod>("/mcu/isr/sig", cfg);
  auto sub = node.Subscribe<McuImuPod>("/mcu/isr/sig", cfg, no_hist);
  UMX_RTOS_CHECK(pub.valid() && sub.valid());

  g_mcu_isr_seq.store(0u, std::memory_order_relaxed);
  g_mcu_isr_err.store(0u, std::memory_order_relaxed);
  g_mcu_isr_pub = &pub;
  g_mcu_u32_isr_pub = nullptr;
  g_mcu_snap_pod_isr_pub = nullptr;

  // Before StartDispatcher(), callback waker must return UMX_ERR_STATE.
  auto noop_cb = [](void *, void *) {};
  umx::WakerRegistration cb_reg;
  UMX_RTOS_CHECK(cb_reg.Register(sub, umx::MakeCallbackWaker(noop_cb, nullptr)) ==
                 UMX_ERR_STATE);
  UMX_RTOS_CHECK(!node.dispatcher_running());

  // Phase A: Direct RTOS waker signaled straight from real ISR (0 dispatcher thread).
  {
    umx::WakerRegistration direct_reg;
#if defined(__ZEPHYR__)
    k_sem_init(&s_z_isr_sem, 0, 10);
    k_timer_init(&s_z_isr_timer, &OnZephyrIsrTimer, nullptr);
    UMX_RTOS_CHECK(
        direct_reg.Register(sub, umx_waker_zephyr_sem(&s_z_isr_sem)) == UMX_OK);
    UMX_RTOS_CHECK(!node.dispatcher_running());
    k_timer_start(&s_z_isr_timer, K_MSEC(5), K_NO_WAIT);
    UMX_RTOS_CHECK(k_sem_take(&s_z_isr_sem, K_MSEC(1000)) == 0);
    k_timer_stop(&s_z_isr_timer);
#elif defined(UMX_RTOS_NUTTX)
    std::memset(&s_nuttx_isr_wdog, 0, sizeof(s_nuttx_isr_wdog));
    UMX_RTOS_CHECK(sem_init(&s_nuttx_isr_sem, 0, 0) == 0);
    UMX_RTOS_CHECK(
        direct_reg.Register(sub, umx_waker_posix_sem(&s_nuttx_isr_sem)) ==
        UMX_OK);
    UMX_RTOS_CHECK(!node.dispatcher_running());
    UMX_RTOS_CHECK(wd_start(&s_nuttx_isr_wdog, 2, &OnNuttXIsrWdog, 0u) == 0);
    UMX_RTOS_CHECK(sem_wait(&s_nuttx_isr_sem) == 0);
    (void)wd_cancel(&s_nuttx_isr_wdog);
#elif defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
    osSemaphoreId_t rtx_sem = osSemaphoreNew(10u, 0u, nullptr);
    UMX_RTOS_CHECK(rtx_sem != nullptr);
    UMX_RTOS_CHECK(
        direct_reg.Register(sub, umx_waker_rtx5_sem(rtx_sem)) == UMX_OK);
    UMX_RTOS_CHECK(!node.dispatcher_running());
    UmxRtx5SetIrq0Callback(&OnRtx5Irq0Publish);
    UmxRtx5TriggerIrq0();
    UMX_RTOS_CHECK(osSemaphoreAcquire(rtx_sem, 1000u) == osOK);
    UmxRtx5SetIrq0Callback(nullptr);
    direct_reg.Unregister();
    (void)osSemaphoreDelete(rtx_sem);
#endif
    direct_reg.Unregister();
    UMX_RTOS_CHECK(!node.dispatcher_running());
    McuImuPod got{};
    UMX_RTOS_CHECK(sub.TryRecv(&got) == UMX_OK);
    UMX_RTOS_CHECK(got.seq_val == 0xABCD0001u);
    UMX_RTOS_CHECK(g_mcu_isr_err.load(std::memory_order_acquire) == 0u);
  }

  // Phase B: Static-stack explicit Dispatcher + callback waker notified from ISR.
  {
    umx::DispatcherOptions dopts{};
    dopts.stack_buf = s_isr_disp_stack;
    dopts.stack_bytes = sizeof(s_isr_disp_stack);
    dopts.priority = UMX_DISPATCHER_PRIORITY_DEFAULT;
    dopts.name = "isr_disp";
    UMX_RTOS_CHECK(node.StartDispatcher(dopts) == UMX_OK);
    UMX_RTOS_CHECK(node.dispatcher_running());

    struct IsrCbCtx {
      umx::Subscriber<McuImuPod> *sub{nullptr};
      umx::pal::WakeEvent ev{};
      uint32_t last_seq{0u};
      uint32_t hits{0u};
    } cb_ctx{&sub, {}, 0u, 0u};

    auto on_isr_cb = [](void *raw, void *) {
      auto *c = static_cast<IsrCbCtx *>(raw);
      McuImuPod m{};
      bool received = false;
      while (c->sub->TryRecv(&m) == UMX_OK) {
        c->last_seq = m.seq_val;
        ++c->hits;
        received = true;
      }
      if (received) {
        c->ev.Signal();
      }
    };

    UMX_RTOS_CHECK(
        cb_reg.Register(sub, umx::MakeCallbackWaker(on_isr_cb, &cb_ctx)) ==
        UMX_OK);

#if defined(__ZEPHYR__)
    k_timer_start(&s_z_isr_timer, K_MSEC(5), K_NO_WAIT);
    UMX_RTOS_CHECK(cb_ctx.ev.WaitForNs(1000ULL * umx::pal::kNsPerMs));
    k_timer_stop(&s_z_isr_timer);
#elif defined(UMX_RTOS_NUTTX)
    UMX_RTOS_CHECK(wd_start(&s_nuttx_isr_wdog, 2, &OnNuttXIsrWdog, 0u) == 0);
    UMX_RTOS_CHECK(cb_ctx.ev.WaitForNs(1000ULL * umx::pal::kNsPerMs));
    (void)wd_cancel(&s_nuttx_isr_wdog);
    sem_destroy(&s_nuttx_isr_sem);
#elif defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
    UmxRtx5SetIrq0Callback(&OnRtx5Irq0Publish);
    UmxRtx5TriggerIrq0();
    UMX_RTOS_CHECK(cb_ctx.ev.WaitForNs(1000ULL * umx::pal::kNsPerMs));
    UmxRtx5SetIrq0Callback(nullptr);
#endif

    UMX_RTOS_CHECK(cb_ctx.hits >= 1u);
    UMX_RTOS_CHECK(cb_ctx.last_seq == 0xABCD0002u);
    UMX_RTOS_CHECK(g_mcu_isr_err.load(std::memory_order_acquire) == 0u);
    cb_reg.Unregister();
    node.StopDispatcher();
    UMX_RTOS_CHECK(!node.dispatcher_running());
  }

  g_mcu_isr_pub = nullptr;
  std::printf("[PASS] 13/14 umx ISR publish -> direct waker (0 disp thread) & "
              "static-stack Dispatcher callback on Cortex-M3\n");
}

// 14. Unified UMX_DEFINE_TOPIC (SnapU32/SnapPod + UMX_INIT + Get + ISR + Footprints)
void TestUnifiedTopicAndFootprintOnMcu() {
  alignas(8) static uint8_t s_u32_buf[128];
  alignas(8) static uint8_t s_pod_buf[256];

  const size_t req_u32 = umx::Node::RequiredStaticBytes(UMX_ID(mcu_snap_u32));
  const size_t req_pod = umx::Node::RequiredStaticBytes(UMX_ID(mcu_snap_pod));
  const size_t req_slot4 =
      umx::Node::RequiredStaticBytes<McuImuPod>(umx::TopicConfig{4u});
  UMX_RTOS_CHECK(req_u32 > 0u && req_u32 <= sizeof(s_u32_buf));
  UMX_RTOS_CHECK(req_pod > 0u && req_pod <= sizeof(s_pod_buf));

  std::printf(
      "[FOOTPRINT Cortex-M3] meta=%uB pub=%uB sub=%uB snap_u32=%uB "
      "snap_pod=%uB slot4=%uB\n",
      static_cast<unsigned>(sizeof(umx_topic_meta_t)),
      static_cast<unsigned>(sizeof(umx::Publisher<uint32_t>)),
      static_cast<unsigned>(sizeof(umx::Subscriber<uint32_t>)),
      static_cast<unsigned>(req_u32), static_cast<unsigned>(req_pod),
      static_cast<unsigned>(req_slot4));

  umx::NodeOptions nopts{};
  nopts.domain = "mcu_ut_dom";
  nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
  umx::Node node(nopts);
  UMX_RTOS_CHECK(node.valid());

  UMX_RTOS_CHECK(node.RegisterStatic(UMX_ID(mcu_snap_u32), s_u32_buf,
                                     sizeof(s_u32_buf)) == UMX_OK);
  UMX_RTOS_CHECK(node.RegisterStatic(UMX_ID(mcu_snap_pod), s_pod_buf,
                                     sizeof(s_pod_buf)) == UMX_OK);

  uint32_t u32_val = 0u;
  UMX_RTOS_CHECK(node.Get(UMX_ID(mcu_snap_u32), &u32_val) == UMX_OK);
  UMX_RTOS_CHECK(u32_val == 42u);

  McuImuPod pod_val{};
  UMX_RTOS_CHECK(node.Get(UMX_ID(mcu_snap_pod), &pod_val) == UMX_OK);
  UMX_RTOS_CHECK(pod_val.seq_val == 7u && pod_val.gyro_xyz[0] == 1 &&
                 pod_val.gyro_xyz[2] == 3);

  const umx::SubscribeOptions no_hist{false, umx::History::kNone};
  auto u32_pub = node.Advertise(UMX_ID(mcu_snap_u32));
  auto u32_sub = node.Subscribe(UMX_ID(mcu_snap_u32), no_hist);
  auto pod_pub = node.Advertise(UMX_ID(mcu_snap_pod));
  auto pod_sub = node.Subscribe(UMX_ID(mcu_snap_pod), no_hist);
  UMX_RTOS_CHECK(u32_pub.valid() && u32_sub.valid() && pod_pub.valid() &&
                 pod_sub.valid());

  // Verify Publish + TryRecv + Get before real ISR emit
  UMX_RTOS_CHECK(u32_pub.Publish(100u) == UMX_OK);
  UMX_RTOS_CHECK(u32_sub.TryRecv(&u32_val) == UMX_OK && u32_val == 100u);
  UMX_RTOS_CHECK(node.Get(UMX_ID(mcu_snap_u32), &u32_val) == UMX_OK &&
                 u32_val == 100u);

  // Real ISR publish into SnapU32 and SnapPod
  g_mcu_isr_err.store(0u, std::memory_order_relaxed);
  g_mcu_isr_pub = nullptr;
  g_mcu_u32_isr_pub = &u32_pub;
  g_mcu_snap_pod_isr_pub = &pod_pub;

  umx::WakerRegistration direct_reg;
#if defined(__ZEPHYR__)
  k_sem_init(&s_z_isr_sem, 0, 10);
  k_timer_init(&s_z_isr_timer, &OnZephyrIsrTimer, nullptr);
  UMX_RTOS_CHECK(
      direct_reg.Register(u32_sub, umx_waker_zephyr_sem(&s_z_isr_sem)) == UMX_OK);
  k_timer_start(&s_z_isr_timer, K_MSEC(5), K_NO_WAIT);
  UMX_RTOS_CHECK(k_sem_take(&s_z_isr_sem, K_MSEC(1000)) == 0);
  k_timer_stop(&s_z_isr_timer);
#elif defined(UMX_RTOS_NUTTX)
  std::memset(&s_nuttx_isr_wdog, 0, sizeof(s_nuttx_isr_wdog));
  UMX_RTOS_CHECK(sem_init(&s_nuttx_isr_sem, 0, 0) == 0);
  UMX_RTOS_CHECK(
      direct_reg.Register(u32_sub, umx_waker_posix_sem(&s_nuttx_isr_sem)) ==
      UMX_OK);
  UMX_RTOS_CHECK(wd_start(&s_nuttx_isr_wdog, 2, &OnNuttXIsrWdog, 0u) == 0);
  UMX_RTOS_CHECK(sem_wait(&s_nuttx_isr_sem) == 0);
  (void)wd_cancel(&s_nuttx_isr_wdog);
  sem_destroy(&s_nuttx_isr_sem);
#elif defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
  osSemaphoreId_t rtx_sem = osSemaphoreNew(10u, 0u, nullptr);
  UMX_RTOS_CHECK(rtx_sem != nullptr);
  UMX_RTOS_CHECK(
      direct_reg.Register(u32_sub, umx_waker_rtx5_sem(rtx_sem)) == UMX_OK);
  UmxRtx5SetIrq0Callback(&OnRtx5Irq0Publish);
  UmxRtx5TriggerIrq0();
  UMX_RTOS_CHECK(osSemaphoreAcquire(rtx_sem, 1000u) == osOK);
  UmxRtx5SetIrq0Callback(nullptr);
  direct_reg.Unregister();
  (void)osSemaphoreDelete(rtx_sem);
#endif
  direct_reg.Unregister();

  g_mcu_u32_isr_pub = nullptr;
  g_mcu_snap_pod_isr_pub = nullptr;
  UMX_RTOS_CHECK(g_mcu_isr_err.load(std::memory_order_acquire) == 0u);
  UMX_RTOS_CHECK(node.Get(UMX_ID(mcu_snap_u32), &u32_val) == UMX_OK &&
                 u32_val == 0xCAFE1234u);
  UMX_RTOS_CHECK(pod_sub.TryRecv(&pod_val) == UMX_OK &&
                 pod_val.seq_val == 0x8899u);

  std::printf("[PASS] 14/14 umx unified macro topics, UMX_INIT, Get, ISR & "
              "footprints on Cortex-M3\n");
}

int RunAllSmokeTests(const char *platform_banner) {
  std::printf("=== UMX v0.1 %s Cortex-M3 POSIX Smoke Suite ===\n", platform_banner);
  TestClock();
  TestMutexAndCondVar();
  TestAllocator();
  TestNameValidationOnMcu();
  TestInlineRingOnMcu();
  TestZeroCopyRingOnMcu();
  TestChannelWakeOnMcu();
  TestNodeAndCAbiOnMcu();
  TestEventLoopAndAsyncOnMcu();
  TestLosslessOnMcu();
  TestWorkQueueOnMcu();
  TestWakeEventOnMcu();
  TestIsrPublishOnMcu();
  TestUnifiedTopicAndFootprintOnMcu();
  std::printf("UMX_RTOS_ALL_PASS (%s)\n", platform_banner);
  std::fflush(stdout);
  QemuExit(0);
  return 0;
}

}  // namespace

#if defined(UMX_RTOS_NUTTX)
extern "C" int umx_smoke_main(int argc, char *argv[]) {
  (void)argc;
  (void)argv;
  return RunAllSmokeTests("Apache NuttX");
}
#elif defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
namespace {
alignas(8) uint8_t g_smoke_stack[24576];
alignas(8) uint8_t g_smoke_cb[96];
void SmokeThreadMain(void *) {
  if (!UmxPalRtx5SmokeRun()) QemuExit(1);
  (void)RunAllSmokeTests("Keil RTX5");
}
}  // namespace
int main() {
  osKernelInitialize();
  osThreadAttr_t attr = {};
  attr.name = "umx_smoke";
  attr.cb_mem = g_smoke_cb;
  attr.cb_size = sizeof(g_smoke_cb);
  attr.stack_mem = g_smoke_stack;
  attr.stack_size = sizeof(g_smoke_stack);
  attr.priority = osPriorityNormal;
  osThreadNew(SmokeThreadMain, nullptr, &attr);
  osKernelStart();
  for (;;) {
  }
}
#else
int main() { return RunAllSmokeTests("Zephyr"); }
#endif
