/**
 * @file multiplex_and_callbacks_demo.cc
 * Comprehensive walkthrough of all 5 multiplexing & subscriber-callback
 * patterns in UMX:
 *   1. WaitAny single-thread multi-topic waiting
 *   2. WakerRegistration + MakeCallbackWaker (lazy dispatcher thread startup)
 *   3. Direct OS event-loop integration (Linux eventfd + poll, 0 dispatcher thread)
 *   4. EventLoop (OnData, OnDataWithDeadline, AddPeriodic) & AsyncDispatcher
 *   5. umx_wq::WorkQueue + TypedSubWorkItem zero-heap worker dispatch
 */

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <thread>

#if defined(__linux__)
#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#else
#include <poll.h>
#include <unistd.h>
#endif

#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic_macros.h>
#include <umx/waker.h>
#include <umx/waker_posix.h>
#include <umx_wq/sub_work_item.h>
#include <umx_wq/work_queue.h>

struct ImuSample {
  float accel_z;
  uint32_t seq;
};

struct BatteryState {
  uint32_t mv;
  uint16_t pct;
  uint16_t reserved;
};

UMX_DECLARE_TOPIC(demo_imu, ImuSample);
UMX_DEFINE_TOPIC(demo_imu, ImuSample, 4u);

UMX_DECLARE_TOPIC(demo_battery, BatteryState);
UMX_DEFINE_TOPIC(demo_battery, BatteryState, 4u);

#define DEMO_CHECK(cond)                                                  \
  do {                                                                    \
    if (!(cond)) {                                                        \
      std::fprintf(stderr, "[FAIL] %s:%d: %s\n", __FILE__, __LINE__,      \
                   #cond);                                                \
      return 1;                                                           \
    }                                                                     \
  } while (0)

namespace {

template <typename Pred>
bool WaitUntil(Pred pred, uint32_t timeout_ms = 2000u) noexcept {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (!pred()) {
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

// Part 2 callback context + trampoline
struct WakerCbContext {
  umx::Subscriber<ImuSample> *sub{nullptr};
  std::atomic<uint32_t> hits{0u};
  std::atomic<uint32_t> last_seq{0u};
};

void OnImuReady(void *user_ctx, void * /*sub_token*/) {
  auto *ctx = static_cast<WakerCbContext *>(user_ctx);
  ImuSample sample{};
  while (ctx->sub->TryRecv(&sample) == UMX_OK) {
    ctx->last_seq.store(sample.seq, std::memory_order_release);
    ctx->hits.fetch_add(1u, std::memory_order_acq_rel);
  }
}

#if !defined(__linux__)
void OnPipeWake(void *user_ctx, void * /*sub_token*/) {
  int wfd = *static_cast<int *>(user_ctx);
  uint8_t byte = 1u;
  const ssize_t ignored = ::write(wfd, &byte, 1u);
  (void)ignored;
}
#endif

// Part 5 WorkQueue callback context + trampoline
struct WqContext {
  std::atomic<uint32_t> count{0u};
  std::atomic<uint32_t> seq_sum{0u};
};

void OnWorkItemSample(const ImuSample &msg, const umx::SampleMeta & /*meta*/,
                      void *user_ctx) {
  auto *ctx = static_cast<WqContext *>(user_ctx);
  ctx->seq_sum.fetch_add(msg.seq, std::memory_order_acq_rel);
  ctx->count.fetch_add(1u, std::memory_order_acq_rel);
}

int DemoWaitAny() noexcept {
  umx::NodeOptions opts{};
  opts.domain = "demo_wait_any";
  umx::Node node(opts);
  DEMO_CHECK(node.valid());

  auto pub_imu = node.Advertise(UMX_ID(demo_imu));
  auto sub_imu = node.Subscribe(UMX_ID(demo_imu));
  auto pub_batt = node.Advertise(UMX_ID(demo_battery));
  auto sub_batt = node.Subscribe(UMX_ID(demo_battery));
  DEMO_CHECK(pub_imu.valid() && sub_imu.valid() && pub_batt.valid() &&
             sub_batt.valid());

  std::thread producer([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    (void)pub_batt.Publish(BatteryState{3950u, 85u, 0u});
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    (void)pub_imu.Publish(ImuSample{9.81f, 7u});
  });

  const umx::WaitItem items[2]{umx::WaitItem(sub_imu), umx::WaitItem(sub_batt)};
  uint32_t imu_seen = 0u;
  uint32_t batt_seen = 0u;
  while (imu_seen == 0u || batt_seen == 0u) {
    size_t ready_idx = 99u;
    DEMO_CHECK(umx::WaitAny(items, 2u, 2000000000LL, &ready_idx) == UMX_OK);
    if (ready_idx == 0u) {
      ImuSample s{};
      if (sub_imu.TryRecv(&s) == UMX_OK && s.seq == 7u) ++imu_seen;
    } else if (ready_idx == 1u) {
      BatteryState b{};
      if (sub_batt.TryRecv(&b) == UMX_OK && b.mv == 3950u) ++batt_seen;
    }
  }
  producer.join();
  std::printf("[1/5] WaitAny multiplexed 2 topics cleanly\n");
  return 0;
}

int DemoCallbackWakerLazy() noexcept {
  umx::NodeOptions opts{};
  opts.domain = "demo_waker_cb";
  umx::Node node(opts);
  DEMO_CHECK(node.valid());
  DEMO_CHECK(!node.dispatcher_running());

  auto pub = node.Advertise(UMX_ID(demo_imu));
  auto sub = node.Subscribe(UMX_ID(demo_imu));
  DEMO_CHECK(pub.valid() && sub.valid());

  WakerCbContext ctx{};
  ctx.sub = &sub;
  umx::WakerRegistration reg;
  DEMO_CHECK(reg.Register(sub, umx::MakeCallbackWaker(&OnImuReady, &ctx)) ==
             UMX_OK);
  DEMO_CHECK(WaitUntil([&]() { return node.dispatcher_running(); }));

  DEMO_CHECK(pub.Publish(ImuSample{9.79f, 11u}) == UMX_OK);
  DEMO_CHECK(WaitUntil([&]() {
    return ctx.hits.load(std::memory_order_acquire) >= 1u;
  }));
  DEMO_CHECK(ctx.last_seq.load(std::memory_order_acquire) == 11u);
  reg.Unregister();

  std::printf("[2/5] WakerRegistration + MakeCallbackWaker (lazy start) ok\n");
  return 0;
}

int DemoExternalOsPoll() noexcept {
#if defined(__linux__)
  umx::NodeOptions opts{};
  opts.domain = "demo_ext_poll";
  umx::Node node_ext(opts);
  DEMO_CHECK(node_ext.valid());
  DEMO_CHECK(!node_ext.dispatcher_running());

  auto pub = node_ext.Advertise(UMX_ID(demo_imu));
  auto sub = node_ext.Subscribe(UMX_ID(demo_imu));
  DEMO_CHECK(pub.valid() && sub.valid());

  const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  DEMO_CHECK(efd >= 0);

  umx::WakerRegistration reg;
  DEMO_CHECK(reg.Register(sub, umx_waker_eventfd(efd)) == UMX_OK);
  DEMO_CHECK(!node_ext.dispatcher_running());

  DEMO_CHECK(pub.Publish(ImuSample{9.80f, 42u}) == UMX_OK);

  struct pollfd pfd{};
  pfd.fd = efd;
  pfd.events = POLLIN;
  DEMO_CHECK(::poll(&pfd, 1, 1000) == 1);
  DEMO_CHECK((pfd.revents & POLLIN) != 0);

  uint64_t val = 0u;
  DEMO_CHECK(::read(efd, &val, sizeof(val)) ==
             static_cast<ssize_t>(sizeof(val)));
  ImuSample sample{};
  DEMO_CHECK(sub.TryRecv(&sample) == UMX_OK);
  DEMO_CHECK(sample.seq == 42u);
  DEMO_CHECK(!node_ext.dispatcher_running());

  reg.Unregister();
  ::close(efd);
  std::printf("[3/5] Direct umx_waker_eventfd + poll (0 dispatcher thread) ok\n");
#else
  umx::NodeOptions opts{};
  opts.domain = "demo_ext_poll";
  opts.dispatcher_mode = umx::DispatcherMode::kExternal;
  umx::Node node_ext(opts);
  DEMO_CHECK(node_ext.valid());
  DEMO_CHECK(!node_ext.dispatcher_running());

  auto pub = node_ext.Advertise(UMX_ID(demo_imu));
  auto sub = node_ext.Subscribe(UMX_ID(demo_imu));
  DEMO_CHECK(pub.valid() && sub.valid());

  int pfd_pair[2]{-1, -1};
  DEMO_CHECK(::pipe(pfd_pair) == 0);

  umx::WakerRegistration reg;
  DEMO_CHECK(reg.Register(sub, umx::MakeCallbackWaker(&OnPipeWake, &pfd_pair[1])) ==
             UMX_OK);
  DEMO_CHECK(!node_ext.dispatcher_running());

  DEMO_CHECK(pub.Publish(ImuSample{9.80f, 42u}) == UMX_OK);
  DEMO_CHECK(node_ext.DrainDispatcher() == UMX_OK);

  struct pollfd pfd{};
  pfd.fd = pfd_pair[0];
  pfd.events = POLLIN;
  DEMO_CHECK(::poll(&pfd, 1, 1000) == 1);
  uint8_t byte = 0u;
  DEMO_CHECK(::read(pfd_pair[0], &byte, 1u) == 1);

  ImuSample sample{};
  DEMO_CHECK(sub.TryRecv(&sample) == UMX_OK);
  DEMO_CHECK(sample.seq == 42u);
  DEMO_CHECK(!node_ext.dispatcher_running());

  reg.Unregister();
  ::close(pfd_pair[0]);
  ::close(pfd_pair[1]);
  std::printf("[3/5] External pipe + poll (0 dispatcher thread) ok\n");
#endif
  return 0;
}

int DemoEventLoopAndAsyncDispatcher() noexcept {
  umx::NodeOptions opts{};
  opts.domain = "demo_event_loop";
  umx::Node node(opts);
  DEMO_CHECK(node.valid());

  auto pub_imu = node.Advertise(UMX_ID(demo_imu));
  auto sub_imu = node.Subscribe(UMX_ID(demo_imu));
  auto pub_batt = node.Advertise(UMX_ID(demo_battery));
  auto sub_batt = node.Subscribe(UMX_ID(demo_battery));
  DEMO_CHECK(pub_imu.valid() && sub_imu.valid() && pub_batt.valid() &&
             sub_batt.valid());

  umx::EventLoop loop;
  uint32_t imu_rx = 0u;
  uint32_t batt_rx = 0u;
  uint32_t deadline_misses = 0u;
  uint32_t ticks = 0u;

  auto h_imu = loop.OnData(sub_imu, [&](const ImuSample &msg) {
    if (msg.seq == 100u) ++imu_rx;
  });
  auto h_batt = loop.OnDataWithDeadline(
      sub_batt, 20000000ULL /* 20ms */,
      [&](const BatteryState &b) {
        if (b.mv == 4100u) ++batt_rx;
      },
      [&]() { ++deadline_misses; });
  auto h_tick = loop.AddPeriodic(10000000ULL /* 10ms */, [&]() { ++ticks; });
  DEMO_CHECK(h_imu.valid() && h_batt.valid() && h_tick.valid());

  DEMO_CHECK(pub_imu.Publish(ImuSample{9.82f, 100u}) == UMX_OK);
  DEMO_CHECK(loop.RunOnce(50000000LL) == UMX_OK);
  DEMO_CHECK(imu_rx == 1u);

  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  DEMO_CHECK(loop.RunOnce(50000000LL) == UMX_OK);
  DEMO_CHECK(deadline_misses >= 1u);
  DEMO_CHECK(ticks >= 1u);

  DEMO_CHECK(pub_batt.Publish(BatteryState{4100u, 98u, 0u}) == UMX_OK);
  DEMO_CHECK(loop.RunOnce(50000000LL) == UMX_OK);
  DEMO_CHECK(batt_rx == 1u);

  DEMO_CHECK(loop.Remove(h_imu));
  DEMO_CHECK(loop.Remove(h_batt));
  DEMO_CHECK(loop.Remove(h_tick));

  umx::AsyncDispatcher disp;
  DEMO_CHECK(disp.Start() == UMX_OK);
  std::atomic<uint32_t> async_hits{0u};
  auto h_async = disp.OnData(sub_imu, [&](const ImuSample &msg) {
    if (msg.seq == 200u) {
      async_hits.fetch_add(1u, std::memory_order_acq_rel);
    }
  });
  DEMO_CHECK(h_async.valid());
  DEMO_CHECK(pub_imu.Publish(ImuSample{9.83f, 200u}) == UMX_OK);
  DEMO_CHECK(WaitUntil([&]() {
    return async_hits.load(std::memory_order_acquire) == 1u;
  }));
  DEMO_CHECK(disp.Remove(h_async));
  disp.Stop();

  std::printf("[4/5] EventLoop (data/deadline/periodic) + AsyncDispatcher ok\n");
  return 0;
}

int DemoWorkQueueSubItem() noexcept {
  umx::NodeOptions opts{};
  opts.domain = "demo_wq";
  umx::Node node(opts);
  DEMO_CHECK(node.valid());

  auto pub = node.Advertise(UMX_ID(demo_imu));
  auto sub = node.Subscribe(UMX_ID(demo_imu));
  DEMO_CHECK(pub.valid() && sub.valid());

  umx::wq::WorkQueue wq;
  umx::wq::WorkQueueOptions wq_opts{};
  wq_opts.name = "demo_wq";
  DEMO_CHECK(wq.Start(wq_opts));

  WqContext ctx{};
  umx::wq::TypedSubWorkItem<ImuSample, 4u> wi;
  DEMO_CHECK(wi.Init(wq, sub, &OnWorkItemSample, &ctx, /*auto_attach=*/true));

  DEMO_CHECK(pub.Publish(ImuSample{1.0f, 1u}) == UMX_OK);
  DEMO_CHECK(pub.Publish(ImuSample{2.0f, 2u}) == UMX_OK);
  DEMO_CHECK(pub.Publish(ImuSample{3.0f, 3u}) == UMX_OK);

  DEMO_CHECK(WaitUntil([&]() {
    return ctx.count.load(std::memory_order_acquire) == 3u;
  }));
  DEMO_CHECK(ctx.seq_sum.load(std::memory_order_acquire) == 6u);

  wi.CancelAndWait();
  wq.Stop();
  std::printf("[5/5] umx_wq::WorkQueue + TypedSubWorkItem ok\n");
  return 0;
}

}  // namespace

int main() {
  if (DemoWaitAny() != 0) return 1;
  if (DemoCallbackWakerLazy() != 0) return 1;
  if (DemoExternalOsPoll() != 0) return 1;
  if (DemoEventLoopAndAsyncDispatcher() != 0) return 1;
  if (DemoWorkQueueSubItem() != 0) return 1;
  std::printf("multiplex_and_callbacks_demo: ALL 5 PATTERNS PASSED\n");
  return 0;
}
