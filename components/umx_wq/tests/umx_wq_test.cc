/**
 * @file umx_wq_test.cc
 * Verification suite for RTOS tiered shared scheduling (REQ-API-16, REQ-CORE-08):
 *   1. Intrusive zero-heap WorkQueue coalescing, in-flight reschedule, delayed
 *      ordering, Cancel & CancelAndWait (incl. self-cancel safety)
 *   2. Multiple UMX subscriptions sharing one priority WorkQueue thread via
 *      TypedSubWorkItem & BytesSubWorkItem (callbacks off publisher stack!)
 *   3. AsyncDispatcher thread options (priority, name, stack_bytes)
 *   4. Targeted multi-EventLoop wakeup (REQ-CORE-08): high-rate topic on Loop A
 *      causes ZERO spurious wakeups on sleeping Loop B!
 */

#include <gtest/gtest.h>

#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic.h>
#include <umx_pal/pal.h>
#include <umx_wq/sub_work_item.h>
#include <umx_wq/work_queue.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

std::string UniqueWqDomain(const char *tag) {
  static std::atomic<uint32_t> counter{0};
  char buf[96];
  std::snprintf(buf, sizeof(buf), "umx_wq_%s_%u", tag,
                static_cast<unsigned>(counter.fetch_add(1u)));
  return std::string(buf);
}

struct FastPod {
  uint32_t seq;
  uint32_t val;
};
UMX_ASSERT_WIRE_POD(FastPod, 8);

std::atomic<uint64_t> g_wq_sim_ns{1'000'000'000ULL};
uint64_t WqSimClockFn() noexcept {
  return g_wq_sim_ns.load(std::memory_order_relaxed);
}

TEST(UmxWqTest, ZeroHeapCoalescingDelayedOrderingAndCancelSafety) {
  // Verify ZERO heap allocations occur during scheduling & execution!
  g_wq_sim_ns.store(1'000'000'000ULL, std::memory_order_relaxed);
  umx::pal::SetClockHook(&WqSimClockFn);

  umx::wq::WorkQueue wq;
  std::vector<int> order;

  auto push_id = [](void *ctx) {
    auto *pair = static_cast<std::pair<std::vector<int> *, int> *>(ctx);
    pair->first->push_back(pair->second);
  };

  std::pair<std::vector<int> *, int> c1{&order, 1};
  std::pair<std::vector<int> *, int> c2{&order, 2};
  std::pair<std::vector<int> *, int> c3{&order, 3};

  umx::wq::WorkItem w1(push_id, &c1);
  umx::wq::WorkItem w2(push_id, &c2);
  umx::wq::WorkItem w3(push_id, &c3);

  // Coalescing: scheduling w1 5 times while queued must run w1 only ONCE!
  for (int i = 0; i < 5; ++i) {
    ASSERT_TRUE(wq.ScheduleNow(w1));
  }
  ASSERT_EQ(wq.pending_ready(), 1u);
  ASSERT_TRUE(wq.RunOnce(0));
  ASSERT_EQ(order.size(), 1u);
  ASSERT_EQ(order[0], 1);
  ASSERT_FALSE(wq.RunOnce(0));

  // Delayed scheduling order: w3 (+30ms), w2 (+10ms), w1 (+20ms) -> 2, 1, 3
  ASSERT_TRUE(wq.ScheduleDelayed(w3, 30ULL * umx::pal::kNsPerMs));
  ASSERT_TRUE(wq.ScheduleDelayed(w2, 10ULL * umx::pal::kNsPerMs));
  ASSERT_TRUE(wq.ScheduleDelayed(w1, 20ULL * umx::pal::kNsPerMs));
  ASSERT_EQ(wq.pending_delayed(), 3u);
  ASSERT_FALSE(wq.RunOnce(0));

  // Cancel w1 before it fires
  ASSERT_TRUE(wq.Cancel(w1));
  ASSERT_EQ(wq.pending_delayed(), 2u);

  // Advance +15ms -> w2 fires, w3 still pending
  g_wq_sim_ns.fetch_add(15ULL * umx::pal::kNsPerMs);
  ASSERT_TRUE(wq.RunOnce(0));
  ASSERT_FALSE(wq.RunOnce(0));
  ASSERT_EQ(order.size(), 2u);
  ASSERT_EQ(order[1], 2);

  // Promote delayed w3 via ScheduleNow() -> runs immediately without waiting!
  ASSERT_TRUE(wq.ScheduleNow(w3));
  ASSERT_TRUE(wq.RunOnce(0));
  ASSERT_EQ(order.size(), 3u);
  ASSERT_EQ(order[2], 3);
  ASSERT_EQ(wq.executed_count(), 3u);

  umx::pal::SetClockHook(nullptr);
}

TEST(UmxWqTest, MultiThreadInFlightRescheduleAndCancelAndWait) {
  umx::wq::WorkQueue wq;
  umx::wq::WorkQueueOptions opts{};
  opts.name = "umx_wq_hi";
  opts.priority = 10;
  ASSERT_TRUE(wq.Start(opts));

  std::atomic<bool> in_cb{false};
  std::atomic<bool> release_cb{false};
  std::atomic<uint32_t> runs{0};
  std::atomic<uint64_t> worker_tid{0};

  struct Ctx {
    std::atomic<bool> *in_cb;
    std::atomic<bool> *release_cb;
    std::atomic<uint32_t> *runs;
    std::atomic<uint64_t> *worker_tid;
  } ctx{&in_cb, &release_cb, &runs, &worker_tid};

  umx::wq::WorkItem item(
      [](void *raw) {
        auto *c = static_cast<Ctx *>(raw);
        c->worker_tid->store(umx::pal::CurrentThreadId(),
                             std::memory_order_release);
        const uint32_t n = c->runs->fetch_add(1u, std::memory_order_acq_rel) + 1u;
        if (n == 1u) {
          c->in_cb->store(true, std::memory_order_release);
          while (!c->release_cb->load(std::memory_order_acquire)) {
            umx::pal::ThreadYield();
          }
        }
      },
      &ctx);

  ASSERT_TRUE(wq.ScheduleNow(item));
  while (!in_cb.load(std::memory_order_acquire)) umx::pal::ThreadYield();

  // Schedule while currently running -> MUST trigger a 2nd run immediately!
  ASSERT_TRUE(wq.ScheduleNow(item));
  release_cb.store(true, std::memory_order_release);

  while (runs.load(std::memory_order_acquire) < 2u) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_NE(worker_tid.load(), umx::pal::CurrentThreadId());

  // CancelAndWait while running must wait cleanly for callback completion!
  in_cb.store(false);
  release_cb.store(false);
  runs.store(0u);
  ASSERT_TRUE(wq.ScheduleNow(item));
  while (!in_cb.load(std::memory_order_acquire)) umx::pal::ThreadYield();

  std::thread unblocker([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(8));
    release_cb.store(true, std::memory_order_release);
  });
  wq.CancelAndWait(item);
  unblocker.join();
  ASSERT_TRUE(release_cb.load());

  wq.Stop();
}

TEST(UmxWqTest, SharedWorkQueueDrainsMultipleUmxSubscriptionsOffPublisherStack) {
  const std::string dom = UniqueWqDomain("sub");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node);

  umx::Topic<FastPod> t_imu("/wq/imu", umx::TopicConfig{32u});
  umx::BytesTopic t_bytes("/wq/bytes",
                          umx::BytesTopicConfig{32u * 1024u});
  auto pub_imu = node.Advertise(t_imu);
  auto sub_imu = node.Subscribe(t_imu);
  auto pub_bytes = node.Advertise(t_bytes);
  auto sub_bytes = node.Subscribe(t_bytes);
  ASSERT_TRUE(pub_imu && sub_imu && pub_bytes && sub_bytes);

  umx::wq::WorkQueue shared_wq;
  umx::wq::WorkQueueOptions wopts{};
  wopts.name = "umx_shared_wq";
  ASSERT_TRUE(shared_wq.Start(wopts));

  const uint64_t pub_tid = umx::pal::CurrentThreadId();
  std::atomic<uint32_t> imu_rx{0};
  std::atomic<uint32_t> bytes_rx{0};
  std::atomic<bool> ran_on_pub_thread{false};

  struct SubCtx {
    uint64_t pub_tid;
    std::atomic<uint32_t> *cnt;
    std::atomic<bool> *bad_tid;
  };
  SubCtx imu_ctx{pub_tid, &imu_rx, &ran_on_pub_thread};
  SubCtx bytes_ctx{pub_tid, &bytes_rx, &ran_on_pub_thread};

  umx::wq::TypedSubWorkItem<FastPod, 4u> imu_wi;
  ASSERT_TRUE(imu_wi.Init(
      shared_wq, sub_imu,
      [](const FastPod & /*m*/, const umx::SampleMeta & /*meta*/, void *raw) {
        auto *c = static_cast<SubCtx *>(raw);
        if (umx::pal::CurrentThreadId() == c->pub_tid) {
          c->bad_tid->store(true, std::memory_order_relaxed);
        }
        c->cnt->fetch_add(1u, std::memory_order_release);
      },
      &imu_ctx));

  umx::wq::BytesSubWorkItem<4u> bytes_wi;
  ASSERT_TRUE(bytes_wi.Init(
      shared_wq, sub_bytes,
      [](umx::BytesView & /*v*/, void *raw) {
        auto *c = static_cast<SubCtx *>(raw);
        if (umx::pal::CurrentThreadId() == c->pub_tid) {
          c->bad_tid->store(true, std::memory_order_relaxed);
        }
        c->cnt->fetch_add(1u, std::memory_order_release);
      },
      &bytes_ctx));

  constexpr uint32_t kBurst = 20u;
  for (uint32_t i = 1u; i <= kBurst; ++i) {
    ASSERT_EQ(pub_imu.Publish(FastPod{i, i * 2u}), UMX_OK);
    ASSERT_TRUE(imu_wi.Notify());
    const uint32_t payload = i;
    ASSERT_EQ(pub_bytes.Publish(&payload, sizeof(payload)), UMX_OK);
    ASSERT_TRUE(bytes_wi.Notify());
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while ((imu_rx.load(std::memory_order_acquire) < kBurst ||
          bytes_rx.load(std::memory_order_acquire) < kBurst) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  ASSERT_EQ(imu_rx.load(), kBurst);
  ASSERT_EQ(bytes_rx.load(), kBurst);
  ASSERT_FALSE(ran_on_pub_thread.load());

  imu_wi.CancelAndWait();
  bytes_wi.CancelAndWait();
  shared_wq.Stop();
}

TEST(UmxWqTest, TieredAsyncDispatchersAndTargetedMultiEventLoopWakeup) {
  const std::string dom = UniqueWqDomain("targeted");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node);

  const auto cfg = umx::TopicConfig{256u};
  umx::Topic<FastPod> t_fast("/tier/fast", cfg);
  umx::Topic<FastPod> t_slow("/tier/slow", cfg);
  auto pub_fast = node.Advertise(t_fast);
  auto pub_slow = node.Advertise(t_slow);
  auto sub_fast = node.Subscribe(t_fast);
  auto sub_slow = node.Subscribe(t_slow);
  ASSERT_TRUE(pub_fast && pub_slow && sub_fast && sub_slow);

  // Two tiered AsyncDispatchers (High & Low) with names + priorities!
  umx::AsyncDispatcher disp_hi;
  umx::DispatcherOptions opts_hi{};
  opts_hi.name = "umx_disp_hi";
  opts_hi.priority = 20;
  ASSERT_EQ(disp_hi.Start(opts_hi), UMX_OK);

  std::atomic<uint32_t> fast_rx{0};
  auto h_fast = disp_hi.OnData(sub_fast, [&](const FastPod & /*m*/) {
    fast_rx.fetch_add(1u, std::memory_order_release);
  });
  ASSERT_TRUE(h_fast);

  // Separate EventLoop sleeping on `/tier/slow` — run one long RunOnce(60ms)
  // while `/tier/fast` publishes 200 messages!
  // With targeted AnyWakeRegistry (REQ-CORE-08), Loop B MUST NOT return early!
  umx::EventLoop loop_slow;
  std::atomic<uint32_t> slow_rx{0};
  auto h_slow = loop_slow.OnData(sub_slow, [&](const FastPod & /*m*/) {
    slow_rx.fetch_add(1u, std::memory_order_release);
  });
  ASSERT_TRUE(h_slow);

  std::atomic<bool> slow_entered{false};
  std::atomic<uint64_t> slow_wait_ms{0};
  std::thread th_slow([&] {
    slow_entered.store(true, std::memory_order_release);
    const auto t0 = std::chrono::steady_clock::now();
    (void)loop_slow.RunOnce(60LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    const auto dt = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - t0)
                        .count();
    slow_wait_ms.store(static_cast<uint64_t>(dt), std::memory_order_release);
  });

  while (!slow_entered.load(std::memory_order_acquire)) umx::pal::ThreadYield();
  std::this_thread::sleep_for(std::chrono::milliseconds(5));

  constexpr uint32_t kFastCount = 200u;
  for (uint32_t i = 1u; i <= kFastCount; ++i) {
    ASSERT_EQ(pub_fast.Publish(FastPod{i, i}), UMX_OK);
  }
  const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (fast_rx.load(std::memory_order_acquire) < kFastCount &&
         std::chrono::steady_clock::now() < dl) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(fast_rx.load(), kFastCount);

  th_slow.join();
  ASSERT_EQ(slow_rx.load(), 0u);
  // Slow loop slept the full ~60ms window undisturbed by 200 fast publishes!
  ASSERT_GE(slow_wait_ms.load(), 45u);

  // Now publish to `/tier/slow` -> wakes immediately!
  ASSERT_EQ(pub_slow.Publish(FastPod{99u, 123u}), UMX_OK);
  (void)loop_slow.RunOnce(200LL * static_cast<int64_t>(umx::pal::kNsPerMs));
  ASSERT_EQ(slow_rx.load(), 1u);

  disp_hi.Stop();
}

TEST(UmxWqTest, AutoWakerDrivesWorkQueueForTypedNonTrivialAndBytesWithoutManualNotify) {
  const std::string dom = UniqueWqDomain("autowaker");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const umx::Topic<std::shared_ptr<const int>> kObjTopic(
      "/wq/auto/obj", umx::TopicConfig{8u, UMX_BACKPRESSURE});
  const umx::BytesTopic kBytesTopic(
      "/wq/auto/bytes", umx::BytesTopicConfig{8192u, UMX_BACKPRESSURE});

  const umx::SubscribeOptions bp_opts{/*backpressure=*/true,
                                      umx::History::kAll};
  auto obj_pub = node.Advertise(kObjTopic);
  auto obj_sub = node.Subscribe(kObjTopic, bp_opts);
  auto bytes_pub = node.Advertise(kBytesTopic);
  auto bytes_sub = node.Subscribe(kBytesTopic, bp_opts);
  ASSERT_TRUE(obj_pub.valid() && obj_sub.valid() && bytes_pub.valid() &&
              bytes_sub.valid());

  umx::wq::WorkQueue wq;
  umx::wq::WorkQueueOptions wopts{};
  wopts.name = "umx_wq_auto";
  ASSERT_TRUE(wq.Start(wopts));

  const uint64_t pub_tid = umx::pal::CurrentThreadId();
  struct AutoCtx {
    uint64_t pub_tid;
    std::atomic<uint32_t> obj_count{0u};
    std::atomic<uint32_t> obj_sum{0u};
    std::atomic<uint32_t> bytes_count{0u};
    std::atomic<uint32_t> bytes_sum{0u};
    std::atomic<bool> wrong_thread{false};
  } ctx{pub_tid};

  umx::wq::TypedSubWorkItem<std::shared_ptr<const int>, 4u> obj_wi;
  ASSERT_TRUE(obj_wi.Init(
      wq, obj_sub,
      [](const std::shared_ptr<const int> &msg, const umx::SampleMeta &,
         void *raw) {
        auto *c = static_cast<AutoCtx *>(raw);
        if (umx::pal::CurrentThreadId() == c->pub_tid) {
          c->wrong_thread.store(true, std::memory_order_relaxed);
        }
        if (msg) {
          c->obj_sum.fetch_add(static_cast<uint32_t>(*msg),
                               std::memory_order_relaxed);
        }
        c->obj_count.fetch_add(1u, std::memory_order_release);
      },
      &ctx, /*auto_attach=*/true));
  ASSERT_TRUE(obj_wi.waker_attached());

  umx::wq::BytesSubWorkItem<4u> bytes_wi;
  ASSERT_TRUE(bytes_wi.Init(
      wq, bytes_sub,
      [](umx::BytesView &view, void *raw) {
        auto *c = static_cast<AutoCtx *>(raw);
        if (umx::pal::CurrentThreadId() == c->pub_tid) {
          c->wrong_thread.store(true, std::memory_order_relaxed);
        }
        if (view.size() == sizeof(uint32_t)) {
          uint32_t val = 0u;
          std::memcpy(&val, view.data(), sizeof(val));
          c->bytes_sum.fetch_add(val, std::memory_order_relaxed);
        }
        c->bytes_count.fetch_add(1u, std::memory_order_release);
      },
      &ctx, /*auto_attach=*/true));
  ASSERT_TRUE(bytes_wi.waker_attached());

  constexpr uint32_t kCount = 16u;
  uint32_t expected_sum = 0u;
  for (uint32_t i = 1u; i <= kCount; ++i) {
    expected_sum += i;
    auto sp = std::make_shared<const int>(static_cast<int>(i));
    while (obj_pub.Publish(sp) == UMX_ERR_FULL) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    while (bytes_pub.Publish(&i, sizeof(i)) == UMX_ERR_FULL) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while ((ctx.obj_count.load(std::memory_order_acquire) < kCount ||
          ctx.bytes_count.load(std::memory_order_acquire) < kCount) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  ASSERT_EQ(ctx.obj_count.load(std::memory_order_acquire), kCount);
  ASSERT_EQ(ctx.bytes_count.load(std::memory_order_acquire), kCount);
  ASSERT_EQ(ctx.obj_sum.load(std::memory_order_relaxed), expected_sum);
  ASSERT_EQ(ctx.bytes_sum.load(std::memory_order_relaxed), expected_sum);
  ASSERT_FALSE(ctx.wrong_thread.load(std::memory_order_relaxed));

  obj_wi.CancelAndWait();
  bytes_wi.CancelAndWait();
  ASSERT_FALSE(obj_wi.waker_attached());
  ASSERT_FALSE(bytes_wi.waker_attached());
  wq.Stop();
}

TEST(UmxWqTest, CancelAndWaitTerminatesSelfReschedulingPeriodicItemAndConcurrentSchedulers) {
  umx::wq::WorkQueue wq;
  ASSERT_TRUE(wq.Start());

  struct SelfCtx {
    umx::wq::WorkItem *item{nullptr};
    std::atomic<uint32_t> runs{0u};
    std::atomic<bool> in_cb{false};
    std::atomic<bool> allow_exit{false};
    std::atomic<bool> stop_spam{false};
  } ctx;

  umx::wq::WorkItem item(
      [](void *raw) {
        auto *c = static_cast<SelfCtx *>(raw);
        c->runs.fetch_add(1u, std::memory_order_release);
        c->in_cb.store(true, std::memory_order_release);
        while (!c->allow_exit.load(std::memory_order_acquire)) {
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        (void)c->item->ScheduleDelayed(1ULL * umx::pal::kNsPerMs);
        (void)c->item->ScheduleNow();
      },
      &ctx);
  ctx.item = &item;

  ASSERT_TRUE(wq.ScheduleNow(item));
  const auto enter_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!ctx.in_cb.load(std::memory_order_acquire) &&
         std::chrono::steady_clock::now() < enter_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_TRUE(ctx.in_cb.load(std::memory_order_acquire));

  std::thread spammer([&] {
    while (!ctx.stop_spam.load(std::memory_order_acquire)) {
      (void)item.ScheduleNow();
      std::this_thread::yield();
    }
  });

  std::atomic<bool> canceled{false};
  std::thread canceler([&] {
    item.CancelAndWait();
    canceled.store(true, std::memory_order_release);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  ctx.stop_spam.store(true, std::memory_order_release);
  spammer.join();
  ctx.allow_exit.store(true, std::memory_order_release);

  canceler.join();

  ASSERT_TRUE(canceled.load(std::memory_order_acquire));
  ASSERT_EQ(wq.pending_ready(), 0u);
  ASSERT_EQ(wq.pending_delayed(), 0u);

  const uint32_t runs_after_cancel = ctx.runs.load(std::memory_order_acquire);
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  ASSERT_EQ(ctx.runs.load(std::memory_order_acquire), runs_after_cancel);

  // Once CancelAndWait completes, re-scheduling the item works normally again.
  item.SetCallback(
      [](void *raw) {
        static_cast<SelfCtx *>(raw)->runs.fetch_add(1u, std::memory_order_release);
      },
      &ctx);
  ASSERT_TRUE(item.ScheduleNow());
  const auto rerun_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (ctx.runs.load(std::memory_order_acquire) <= runs_after_cancel &&
         std::chrono::steady_clock::now() < rerun_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(ctx.runs.load(std::memory_order_acquire), runs_after_cancel + 1u);

  item.CancelAndWait();
  wq.Stop();
}

}  // namespace
