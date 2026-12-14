#include <gtest/gtest.h>

#include "core/dispatcher.h"
#include "core/notify_ring.h"
#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/waker.h>
#include <umx/waker_posix.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#endif

#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
#include <semaphore.h>
#endif

namespace {

struct TestPod {
  uint32_t seq;
  uint32_t tag;
};

struct FailResetGuard {
  explicit FailResetGuard(uint32_t count) noexcept {
    umx::detail::SetDispatcherStartFailCountForTest(count);
  }
  ~FailResetGuard() noexcept {
    umx::detail::SetDispatcherStartFailCountForTest(0u);
  }
};

inline bool WaitUntilDispatcherRunning(const umx::Node &node,
                                       uint64_t timeout_ms = 1000u) noexcept {
  const uint64_t deadline =
      umx::pal::MonotonicTimeNs() + timeout_ms * umx::pal::kNsPerMs;
  while (!node.dispatcher_running()) {
    if (umx::pal::MonotonicTimeNs() >= deadline) {
      return false;
    }
    umx::pal::ThreadYield();
  }
  return true;
}

TEST(NotifyRingTest, SingleProducerWrapAroundAndExactOrder) {
  umx::detail::MpscEventRing ring;
  ASSERT_TRUE(ring.Init(4u));
  ASSERT_EQ(ring.capacity(), 4u);

  for (uint32_t round = 0u; round < 100u; ++round) {
    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_TRUE(ring.TryPush(round * 10u + i + 1u));
    }
    ASSERT_FALSE(ring.TryPush(999999u));
    ASSERT_GT(ring.overflow_count(), round);
    ASSERT_TRUE(ring.ConsumeRescanAll());
    ASSERT_FALSE(ring.ConsumeRescanAll());

    for (uint32_t i = 0u; i < 4u; ++i) {
      uint32_t id = 0u;
      ASSERT_TRUE(ring.TryPop(&id));
      ASSERT_EQ(id, round * 10u + i + 1u);
    }
    uint32_t empty_id = 0u;
    ASSERT_FALSE(ring.TryPop(&empty_id));
  }
}

TEST(NotifyRingTest, MultiProducerNoLostEventsWhenCombinedWithRescanAll) {
  constexpr uint32_t kTopics = 32u;
  constexpr int kProducers = 4;
  constexpr uint32_t kItersPerProducer = 5000u;

  umx::detail::MpscEventRing ring;
  ASSERT_TRUE(ring.Init(16u));  // Deliberately small to force overflows

  std::atomic<uint32_t> dirty_mask{0u};
  std::atomic<uint32_t> handled_count[kTopics]{};
  for (auto &c : handled_count) {
    c.store(0u, std::memory_order_relaxed);
  }

  std::atomic<bool> stop{false};
  std::thread consumer([&]() {
    auto drain = [&]() {
      if (ring.ConsumeRescanAll()) {
        for (uint32_t t = 0u; t < kTopics; ++t) {
          const uint32_t bit = 1u << t;
          if ((dirty_mask.fetch_and(~bit, std::memory_order_acq_rel) & bit) != 0u) {
            handled_count[t].fetch_add(1u, std::memory_order_relaxed);
          }
        }
      }
      uint32_t tid = 0u;
      while (ring.TryPop(&tid)) {
        const uint32_t t = tid - 1u;
        const uint32_t bit = 1u << t;
        if ((dirty_mask.fetch_and(~bit, std::memory_order_acq_rel) & bit) != 0u) {
          handled_count[t].fetch_add(1u, std::memory_order_relaxed);
        }
      }
    };
    while (!stop.load(std::memory_order_acquire)) {
      drain();
      std::this_thread::yield();
    }
    drain();
    // Request a final rescan check for items pushed before stop
    ring.RequestRescanAll();
    drain();
  });

  std::vector<std::thread> producers;
  for (int p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p]() {
      for (uint32_t i = 0u; i < kItersPerProducer; ++i) {
        const uint32_t t = (static_cast<uint32_t>(p) * 7u + i) % kTopics;
        const uint32_t bit = 1u << t;
        if ((dirty_mask.fetch_or(bit, std::memory_order_acq_rel) & bit) == 0u) {
          (void)ring.TryPush(t + 1u);
        }
      }
    });
  }
  for (auto &th : producers) {
    th.join();
  }
  stop.store(true, std::memory_order_release);
  consumer.join();

  ASSERT_EQ(dirty_mask.load(std::memory_order_acquire), 0u);
  for (uint32_t t = 0u; t < kTopics; ++t) {
    ASSERT_GT(handled_count[t].load(std::memory_order_acquire), 0u);
  }
}

TEST(NotifyRingTest, ExternalHeapCapacityAllocationWorks) {
  umx::detail::MpscEventRing ring;
  ASSERT_TRUE(ring.Init(1024u));
  ASSERT_EQ(ring.capacity(), 1024u);
  for (uint32_t i = 1u; i <= 1024u; ++i) {
    ASSERT_TRUE(ring.TryPush(i));
  }
  ASSERT_FALSE(ring.TryPush(1025u));
  ASSERT_EQ(ring.overflow_count(), 1u);
  ASSERT_TRUE(ring.ConsumeRescanAll());
  for (uint32_t i = 1u; i <= 1024u; ++i) {
    uint32_t got = 0u;
    ASSERT_TRUE(ring.TryPop(&got));
    ASSERT_EQ(got, i);
  }
}

TEST(NotifyDispatcherTest, ConcurrentAddRemovePublishStormZeroUaf) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_disp_storm_uaf";
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig{8u};
  auto pub = node.Advertise<TestPod>("/notify/storm", cfg);
  auto sub = node.Subscribe<TestPod>("/notify/storm", cfg);
  ASSERT_TRUE(pub.valid() && sub.valid());

  struct CbState {
    std::atomic<bool> torn_down{false};
    std::atomic<uint32_t> calls{0u};
  };

  std::atomic<bool> stop_pub{false};
  std::thread pub_thread([&]() {
    uint32_t seq = 1u;
    while (!stop_pub.load(std::memory_order_acquire)) {
      ASSERT_EQ(pub.Publish(TestPod{seq++, 0xA1u}), UMX_OK);
    }
  });

  for (uint32_t iter = 0u; iter < 80u; ++iter) {
    auto *st = new CbState{};
    {
      umx::WakerRegistration reg;
      auto on_ready = [](void *raw_ctx, void *raw_sub) {
        auto *s = static_cast<CbState *>(raw_ctx);
        if (s->torn_down.load(std::memory_order_acquire)) {
          std::abort();
        }
        s->calls.fetch_add(1u, std::memory_order_relaxed);
        auto *sub_ptr = static_cast<umx::Subscriber<TestPod> *>(raw_sub);
        TestPod msg{};
        while (sub_ptr->TryRecv(&msg) == UMX_OK) {
        }
      };
      ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(on_ready, st, &sub)),
                UMX_OK);
      std::this_thread::yield();
      reg.Unregister();
      const uint32_t snap = st->calls.load(std::memory_order_acquire);
      st->torn_down.store(true, std::memory_order_release);
      std::this_thread::yield();
      ASSERT_EQ(st->calls.load(std::memory_order_acquire), snap);
    }
    delete st;
  }

  stop_pub.store(true, std::memory_order_release);
  pub_thread.join();
}

TEST(NotifyDispatcherTest, SelfAndSiblingUnregisterInsideCallback) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_self_sibling_unreg";
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig{8u};
  auto pub_a = node.Advertise<TestPod>("/unreg/a", cfg);
  auto pub_b = node.Advertise<TestPod>("/unreg/b", cfg);
  auto sub_a = node.Subscribe<TestPod>("/unreg/a", cfg);
  auto sub_b = node.Subscribe<TestPod>("/unreg/b", cfg);
  ASSERT_TRUE(pub_a.valid() && pub_b.valid() && sub_a.valid() && sub_b.valid());

  struct Ctx {
    umx::WakerRegistration reg_a{};
    umx::WakerRegistration reg_b{};
    umx::Subscriber<TestPod> *sub_a{nullptr};
    umx::pal::WakeEvent done_ev{};
    std::atomic<uint32_t> a_calls{0u};
    std::atomic<uint32_t> b_calls{0u};
  } ctx;
  ctx.sub_a = &sub_a;

  auto on_a = [](void *raw_ctx, void *) {
    auto *c = static_cast<Ctx *>(raw_ctx);
    c->a_calls.fetch_add(1u, std::memory_order_relaxed);
    c->reg_a.Unregister();
    c->reg_b.Unregister();
    TestPod msg{};
    while (c->sub_a->TryRecv(&msg) == UMX_OK) {
    }
    c->done_ev.Signal();
  };
  auto on_b = [](void *raw_ctx, void *) {
    auto *c = static_cast<Ctx *>(raw_ctx);
    c->b_calls.fetch_add(1u, std::memory_order_relaxed);
  };

  ASSERT_EQ(ctx.reg_a.Register(sub_a, umx::MakeCallbackWaker(on_a, &ctx)), UMX_OK);
  ASSERT_EQ(ctx.reg_b.Register(sub_b, umx::MakeCallbackWaker(on_b, &ctx)), UMX_OK);

  // Publish only to A; dispatcher executes on_a which unregisters both A and B.
  ASSERT_EQ(pub_a.Publish(TestPod{1u, 11u}), UMX_OK);
  ASSERT_TRUE(ctx.done_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));

  // Verify further publishes do not invoke unlinked watchers.
  ASSERT_EQ(pub_a.Publish(TestPod{2u, 12u}), UMX_OK);
  ASSERT_EQ(pub_b.Publish(TestPod{3u, 13u}), UMX_OK);
  ASSERT_FALSE(ctx.done_ev.WaitForNs(30ULL * umx::pal::kNsPerMs));
  ASSERT_EQ(ctx.a_calls.load(std::memory_order_acquire), 1u);
  ASSERT_EQ(ctx.b_calls.load(std::memory_order_acquire), 0u);
}

TEST(NotifyDispatcherTest, EdgeTriggeredPublishDuringCallbackRetriggers) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_retrigger_edge";
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig{8u};
  auto pub = node.Advertise<TestPod>("/edge/topic", cfg);
  auto sub = node.Subscribe<TestPod>("/edge/topic", cfg);
  ASSERT_TRUE(pub.valid() && sub.valid());

  struct Ctx {
    umx::Subscriber<TestPod> *sub{nullptr};
    umx::pal::WakeEvent entered_first_ev{};
    umx::pal::WakeEvent proceed_first_ev{};
    umx::pal::WakeEvent second_done_ev{};
    std::atomic<uint32_t> calls{0u};
    std::atomic<uint32_t> recv_count{0u};
    std::atomic<uint32_t> last_seq{0u};
  } ctx;
  ctx.sub = &sub;

  auto on_ready = [](void *raw_ctx, void *) {
    auto *c = static_cast<Ctx *>(raw_ctx);
    const uint32_t idx = c->calls.fetch_add(1u, std::memory_order_acq_rel) + 1u;
    TestPod msg{};
    while (c->sub->TryRecv(&msg) == UMX_OK) {
      c->last_seq.store(msg.seq, std::memory_order_release);
      c->recv_count.fetch_add(1u, std::memory_order_acq_rel);
    }
    if (idx == 1u) {
      c->entered_first_ev.Signal();
      // Wait briefly until publisher injects #2 before returning from callback #1.
      (void)c->proceed_first_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs);
    } else if (c->recv_count.load(std::memory_order_acquire) >= 2u) {
      c->second_done_ev.Signal();
    }
  };

  umx::WakerRegistration reg;
  ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(on_ready, &ctx)), UMX_OK);

  ASSERT_EQ(pub.Publish(TestPod{1u, 0u}), UMX_OK);
  ASSERT_TRUE(ctx.entered_first_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));

  // Publish #2 while callback #1 is paused inside user code; kFlagDirty was
  // cleared BEFORE callback #1 ran, so dispatcher must re-trigger callback #2.
  ASSERT_EQ(pub.Publish(TestPod{2u, 0u}), UMX_OK);
  ctx.proceed_first_ev.Signal();

  ASSERT_TRUE(ctx.second_done_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));
  ASSERT_GE(ctx.calls.load(std::memory_order_acquire), 2u);
  ASSERT_EQ(ctx.recv_count.load(std::memory_order_acquire), 2u);
  ASSERT_EQ(ctx.last_seq.load(std::memory_order_acquire), 2u);
  reg.Unregister();
}

TEST(NotifyDispatcherTest, EventRingOverflowTriggersRescanAll) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_ring_overflow_rescan";
  nopts.dispatcher_mode = umx::DispatcherMode::kExternal;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  constexpr size_t kTopics = 544u;
  const auto cfg = umx::TopicConfig{4u};

  std::vector<umx::Publisher<TestPod>> pubs;
  std::vector<umx::Subscriber<TestPod>> subs;
  std::vector<std::atomic<uint32_t>> hit_flags(kTopics);
  std::vector<umx::WakerRegistration> regs(kTopics);

  struct ItemCtx {
    umx::Subscriber<TestPod> *sub;
    std::atomic<uint32_t> *flag;
  };
  std::vector<ItemCtx> item_ctxs(kTopics);

  for (size_t i = 0u; i < kTopics; ++i) {
    const std::string name = "/overflow/t_" + std::to_string(i);
    pubs.push_back(node.Advertise<TestPod>(name.c_str(), cfg));
    subs.push_back(node.Subscribe<TestPod>(name.c_str(), cfg));
    ASSERT_TRUE(pubs.back().valid());
    ASSERT_TRUE(subs.back().valid());
    hit_flags[i].store(0u, std::memory_order_relaxed);
  }

  auto on_ready = [](void *raw_ctx, void *) {
    auto *ic = static_cast<ItemCtx *>(raw_ctx);
    TestPod msg{};
    while (ic->sub->TryRecv(&msg) == UMX_OK) {
      ic->flag->fetch_add(1u, std::memory_order_acq_rel);
    }
  };

  for (size_t i = 0u; i < kTopics; ++i) {
    item_ctxs[i] = ItemCtx{&subs[i], &hit_flags[i]};
    ASSERT_EQ(regs[i].Register(subs[i],
                               umx::MakeCallbackWaker(on_ready, &item_ctxs[i])),
              UMX_OK);
    if (((i + 1u) % 64u) == 0u) {
      ASSERT_EQ(node.DrainDispatcher(), UMX_OK);
    }
  }
  ASSERT_EQ(node.DrainDispatcher(), UMX_OK);
  ASSERT_FALSE(node.dispatcher_running());

  // Publish to all 544 topics before draining: event ring capacity is 512, forcing overflow + rescan_all.
  for (size_t i = 0u; i < kTopics; ++i) {
    ASSERT_EQ(pubs[i].Publish(TestPod{static_cast<uint32_t>(i + 1u), 0u}),
              UMX_OK);
  }

  ASSERT_EQ(node.DrainDispatcher(), UMX_OK);
  const umx::NotifyStats stats = node.notify_stats();
  ASSERT_GT(stats.event_overflow_count, 0u);
  ASSERT_GT(stats.rescan_all_count, 0u);
  for (size_t i = 0u; i < kTopics; ++i) {
    ASSERT_EQ(hit_flags[i].load(std::memory_order_acquire), 1u);
    regs[i].Unregister();
  }
}

TEST(NotifyDispatcherTest, LazyStartupZeroThreadUntilFirstCallbackAndConcurrentContention) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_lazy_contention";
  nopts.dispatcher_mode = umx::DispatcherMode::kLazy;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig{4u};
  constexpr int kTopics = 4;
  std::vector<umx::Publisher<TestPod>> pubs;
  std::vector<umx::Subscriber<TestPod>> subs;
  for (int i = 0; i < kTopics; ++i) {
    const std::string name = "/lazy/c_" + std::to_string(i);
    pubs.push_back(node.Advertise<TestPod>(name.c_str(), cfg));
    subs.push_back(node.Subscribe<TestPod>(name.c_str(), cfg));
    ASSERT_TRUE(pubs.back().valid() && subs.back().valid());
  }

  ASSERT_FALSE(node.dispatcher_running());
  ASSERT_EQ(subs[0].WaitForData(0), UMX_ERR_TIMEOUT);
  ASSERT_FALSE(node.dispatcher_running());

#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
  // Attaching a single direct waker keeps dispatcher thread unstarted.
  sem_t sem;
  ASSERT_EQ(sem_init(&sem, 0, 0), 0);
  {
    umx::WakerRegistration direct_reg;
    ASSERT_EQ(direct_reg.Register(subs[0], umx_waker_posix_sem(&sem)), UMX_OK);
    ASSERT_FALSE(node.dispatcher_running());
    direct_reg.Unregister();
  }
  sem_destroy(&sem);
#endif

  // 4 threads race on lazy callback registration simultaneously.
  umx::WakerRegistration regs[kTopics];
  std::atomic<uint32_t> ready_count{0u};
  std::atomic<bool> go{false};
  umx::pal::WakeEvent done_ev;
  std::atomic<uint32_t> cb_counts[kTopics]{};
  struct LazyCtx {
    umx::Subscriber<TestPod> *sub;
    std::atomic<uint32_t> *cnt;
    umx::pal::WakeEvent *ev;
    std::atomic<uint32_t> *total;
  } ctxs[kTopics]{};

  auto on_ready = [](void *raw, void *) {
    auto *c = static_cast<LazyCtx *>(raw);
    TestPod msg{};
    while (c->sub->TryRecv(&msg) == UMX_OK) {
      c->cnt->fetch_add(1u, std::memory_order_acq_rel);
      if (c->total->fetch_add(1u, std::memory_order_acq_rel) + 1u ==
          static_cast<uint32_t>(kTopics)) {
        c->ev->Signal();
      }
    }
  };

  std::atomic<uint32_t> total_hits{0u};
  std::vector<std::thread> racers;
  for (int i = 0; i < kTopics; ++i) {
    ctxs[i] = LazyCtx{&subs[i], &cb_counts[i], &done_ev, &total_hits};
    racers.emplace_back([&, i]() {
      ready_count.fetch_add(1u, std::memory_order_acq_rel);
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      ASSERT_EQ(
          regs[i].Register(subs[i], umx::MakeCallbackWaker(on_ready, &ctxs[i])),
          UMX_OK);
    });
  }
  while (ready_count.load(std::memory_order_acquire) <
         static_cast<uint32_t>(kTopics)) {
    std::this_thread::yield();
  }
  go.store(true, std::memory_order_release);
  for (auto &th : racers) {
    th.join();
  }

  ASSERT_TRUE(WaitUntilDispatcherRunning(node));
  for (int i = 0; i < kTopics; ++i) {
    ASSERT_EQ(pubs[i].Publish(TestPod{static_cast<uint32_t>(i + 10), 0u}),
              UMX_OK);
  }
  ASSERT_TRUE(done_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));
  for (int i = 0; i < kTopics; ++i) {
    ASSERT_EQ(cb_counts[i].load(std::memory_order_acquire), 1u);
    regs[i].Unregister();
  }
}

TEST(NotifyDispatcherTest, ExplicitStartDispatcherIdempotentStaticStackAndStop) {
  alignas(4096) static uint8_t s_disp_stack[262144];

  umx::NodeOptions nopts{};
  nopts.domain = "notify_explicit_static_stack";
  nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());
  ASSERT_FALSE(node.dispatcher_running());

  umx::DispatcherOptions dopts{};
  dopts.stack_buf = s_disp_stack;
  dopts.stack_bytes = sizeof(s_disp_stack);
  dopts.priority = UMX_DISPATCHER_PRIORITY_DEFAULT;
  dopts.name = "umx_test_disp";

  ASSERT_EQ(node.StartDispatcher(dopts), UMX_OK);
  ASSERT_TRUE(node.dispatcher_running());
  // Idempotent second start call must succeed.
  ASSERT_EQ(node.StartDispatcher(dopts), UMX_OK);

  const auto cfg = umx::TopicConfig{4u};
  auto pub = node.Advertise<TestPod>("/explicit/static", cfg);
  auto sub = node.Subscribe<TestPod>("/explicit/static", cfg);
  ASSERT_TRUE(pub.valid() && sub.valid());

  struct Ctx {
    umx::Subscriber<TestPod> *sub{nullptr};
    umx::pal::WakeEvent ev{};
    std::atomic<uint64_t> cb_tid{0u};
  } ctx{&sub, {}, {0u}};

  auto on_ready = [](void *raw, void *) {
    auto *c = static_cast<Ctx *>(raw);
    c->cb_tid.store(umx::pal::CurrentThreadId(), std::memory_order_release);
    TestPod msg{};
    while (c->sub->TryRecv(&msg) == UMX_OK) {
    }
    c->ev.Signal();
  };

  umx::WakerRegistration reg;
  ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(on_ready, &ctx)), UMX_OK);
  const uint64_t pub_tid = umx::pal::CurrentThreadId();
  ASSERT_EQ(pub.Publish(TestPod{42u, 0u}), UMX_OK);
  ASSERT_TRUE(ctx.ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));
  ASSERT_NE(ctx.cb_tid.load(std::memory_order_acquire), 0u);
  ASSERT_NE(ctx.cb_tid.load(std::memory_order_acquire), pub_tid);

  reg.Unregister();
  node.StopDispatcher();
  ASSERT_FALSE(node.dispatcher_running());
}

TEST(NotifyDispatcherTest, ExplicitOnlyRejectsUntilStarted) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_explicit_only_state";
  nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig{4u};
  auto pub = node.Advertise<TestPod>("/explicit/state", cfg);
  auto sub1 = node.Subscribe<TestPod>("/explicit/state", cfg);
  auto sub2 = node.Subscribe<TestPod>("/explicit/state", cfg);
  ASSERT_TRUE(pub.valid() && sub1.valid() && sub2.valid());

  auto noop_cb = [](void *, void *) {};
  umx::WakerRegistration reg;
  ASSERT_EQ(reg.Register(sub1, umx::MakeCallbackWaker(noop_cb, nullptr)),
            UMX_ERR_STATE);
  ASSERT_FALSE(reg.active());

  // Occupy DirectSlot with a direct WakeEvent waiter; blocking Recv on sub2
  // overflows to the dispatcher and returns UMX_ERR_STATE while stopped.
  umx::pal::WakeEvent dummy_ev;
  umx::WakerRegistration direct_reg;
  ASSERT_EQ(direct_reg.Register(sub1, umx::detail::MakeDirectWakeEventWaker(&dummy_ev)),
            UMX_OK);
  TestPod msg{};
  ASSERT_EQ(sub2.Recv(&msg, 10LL * static_cast<int64_t>(umx::pal::kNsPerMs)),
            UMX_ERR_STATE);
  direct_reg.Unregister();

  ASSERT_EQ(node.StartDispatcher(), UMX_OK);
  ASSERT_TRUE(WaitUntilDispatcherRunning(node));

  std::atomic<uint32_t> hits{0u};
  umx::pal::WakeEvent done_ev;
  struct Ctx {
    umx::Subscriber<TestPod> *sub;
    std::atomic<uint32_t> *hits;
    umx::pal::WakeEvent *ev;
  } ctx{&sub1, &hits, &done_ev};
  auto cb = [](void *raw, void *) {
    auto *c = static_cast<Ctx *>(raw);
    TestPod m{};
    while (c->sub->TryRecv(&m) == UMX_OK) {
      c->hits->fetch_add(1u, std::memory_order_acq_rel);
    }
    c->ev->Signal();
  };
  ASSERT_EQ(reg.Register(sub1, umx::MakeCallbackWaker(cb, &ctx)), UMX_OK);
  ASSERT_EQ(pub.Publish(TestPod{99u, 0u}), UMX_OK);
  ASSERT_TRUE(done_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));
  ASSERT_EQ(hits.load(std::memory_order_acquire), 1u);
  reg.Unregister();
}

TEST(NotifyDispatcherTest, ExternalModeDrainsOnCallerThread) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_external_mode";
  nopts.dispatcher_mode = umx::DispatcherMode::kExternal;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  ASSERT_EQ(node.StartDispatcher(), UMX_ERR_UNSUPPORTED);
  ASSERT_FALSE(node.dispatcher_running());

  const auto cfg = umx::TopicConfig{4u};
  auto pub = node.Advertise<TestPod>("/external/topic", cfg);
  auto sub = node.Subscribe<TestPod>("/external/topic", cfg);
  ASSERT_TRUE(pub.valid() && sub.valid());

  struct Ctx {
    umx::Subscriber<TestPod> *sub{nullptr};
    uint32_t sum{0u};
    uint64_t cb_tid{0u};
  } ctx{&sub, 0u, 0u};

  auto cb = [](void *raw, void *) {
    auto *c = static_cast<Ctx *>(raw);
    c->cb_tid = umx::pal::CurrentThreadId();
    TestPod msg{};
    while (c->sub->TryRecv(&msg) == UMX_OK) {
      c->sum += msg.seq;
    }
  };

  umx::WakerRegistration reg;
  ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(cb, &ctx)), UMX_OK);
  ASSERT_EQ(pub.Publish(TestPod{10u, 0u}), UMX_OK);
  ASSERT_EQ(pub.Publish(TestPod{25u, 0u}), UMX_OK);
  ASSERT_EQ(ctx.sum, 0u);  // Must not run before DrainDispatcher().

  ASSERT_EQ(node.DrainDispatcher(), UMX_OK);
  ASSERT_FALSE(node.dispatcher_running());
  ASSERT_EQ(ctx.sum, 35u);
  ASSERT_EQ(ctx.cb_tid, umx::pal::CurrentThreadId());
  reg.Unregister();
}

TEST(NotifyDispatcherTest, PlanAFailureSingleAndConcurrentRetry) {
  // 1) Single failure on StartDispatcher / Register, then retry succeeds.
  {
    FailResetGuard fail_guard(1u);
    umx::NodeOptions nopts{};
    nopts.domain = "notify_plan_a_single";
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const auto cfg = umx::TopicConfig{4u};
    auto pub = node.Advertise<TestPod>("/plana/single", cfg);
    auto sub = node.Subscribe<TestPod>("/plana/single", cfg);
    ASSERT_TRUE(pub.valid() && sub.valid());

    umx::WakerRegistration reg;
    umx::pal::WakeEvent done_ev;
    struct Ctx {
      umx::Subscriber<TestPod> *sub;
      umx::pal::WakeEvent *ev;
      uint32_t seq;
    } ctx{&sub, &done_ev, 0u};
    auto cb = [](void *raw, void *) {
      auto *c = static_cast<Ctx *>(raw);
      TestPod msg{};
      while (c->sub->TryRecv(&msg) == UMX_OK) {
        c->seq = msg.seq;
        c->ev->Signal();
      }
    };

    ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(cb, &ctx)),
              UMX_ERR_NO_MEM);
    ASSERT_FALSE(reg.active());
    ASSERT_FALSE(node.dispatcher_running());

    // Failure counter is now 0 => retry succeeds.
    ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(cb, &ctx)), UMX_OK);
    ASSERT_TRUE(WaitUntilDispatcherRunning(node));
    ASSERT_EQ(pub.Publish(TestPod{77u, 0u}), UMX_OK);
    ASSERT_TRUE(done_ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));
    ASSERT_EQ(ctx.seq, 77u);
    reg.Unregister();
  }

  // 2) Two concurrent blocking waiters behind DirectSlot, fail count = 1:
  //    winner resets state to kNone and wakes peer; peer retries & succeeds.
  {
    FailResetGuard fail_guard(1u);
    umx::NodeOptions nopts{};
    nopts.domain = "notify_plan_a_two_threads";
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const auto cfg = umx::TopicConfig{4u};
    auto pub = node.Advertise<TestPod>("/plana/concurrent", cfg);
    auto sub0 = node.Subscribe<TestPod>("/plana/concurrent", cfg);
    auto sub1 = node.Subscribe<TestPod>("/plana/concurrent", cfg);
    auto sub2 = node.Subscribe<TestPod>("/plana/concurrent", cfg);
    ASSERT_TRUE(pub.valid() && sub0.valid() && sub1.valid() && sub2.valid());

    // Occupy DirectSlot on sub0 so both sub1 and sub2 go to dispatcher path.
    umx::pal::WakeEvent direct_ev;
    umx::WakerRegistration direct_reg;
    ASSERT_EQ(direct_reg.Register(sub0, umx::detail::MakeDirectWakeEventWaker(&direct_ev)),
              UMX_OK);
    ASSERT_FALSE(node.dispatcher_running());

    std::atomic<int> start_gate{0};
    umx_err rc1 = UMX_ERR_TIMEOUT;
    umx_err rc2 = UMX_ERR_TIMEOUT;
    TestPod out1{};
    TestPod out2{};

    std::thread t1([&]() {
      start_gate.fetch_add(1, std::memory_order_acq_rel);
      while (start_gate.load(std::memory_order_acquire) < 3) {
        std::this_thread::yield();
      }
      rc1 = sub1.Recv(&out1, 2000LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    });
    std::thread t2([&]() {
      start_gate.fetch_add(1, std::memory_order_acq_rel);
      while (start_gate.load(std::memory_order_acquire) < 3) {
        std::this_thread::yield();
      }
      rc2 = sub2.Recv(&out2, 2000LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    });

    while (start_gate.load(std::memory_order_acquire) < 2) {
      std::this_thread::yield();
    }
    start_gate.store(3, std::memory_order_release);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_EQ(pub.Publish(TestPod{555u, 0u}), UMX_OK);

    t1.join();
    t2.join();
    direct_reg.Unregister();

    ASSERT_TRUE(rc1 == UMX_OK || rc2 == UMX_OK);
    if (rc1 == UMX_OK) {
      ASSERT_EQ(out1.seq, 555u);
    } else {
      ASSERT_EQ(rc1, UMX_ERR_NO_MEM);
    }
    if (rc2 == UMX_OK) {
      ASSERT_EQ(out2.seq, 555u);
    } else {
      ASSERT_EQ(rc2, UMX_ERR_NO_MEM);
    }
  }

  // 3) Persistent failure: both concurrent waiters return UMX_ERR_NO_MEM promptly.
  {
    FailResetGuard fail_guard(16u);
    umx::NodeOptions nopts{};
    nopts.domain = "notify_plan_a_persistent";
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const auto cfg = umx::TopicConfig{4u};
    auto sub0 = node.Subscribe<TestPod>("/plana/persist", cfg);
    auto sub1 = node.Subscribe<TestPod>("/plana/persist", cfg);
    auto sub2 = node.Subscribe<TestPod>("/plana/persist", cfg);
    ASSERT_TRUE(sub0.valid() && sub1.valid() && sub2.valid());

    umx::pal::WakeEvent direct_ev;
    umx::WakerRegistration direct_reg;
    ASSERT_EQ(direct_reg.Register(sub0, umx::detail::MakeDirectWakeEventWaker(&direct_ev)),
              UMX_OK);

    umx_err rc1 = UMX_OK;
    umx_err rc2 = UMX_OK;
    TestPod out1{};
    TestPod out2{};
    std::thread t1([&]() {
      rc1 = sub1.Recv(&out1, 2000LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    });
    std::thread t2([&]() {
      rc2 = sub2.Recv(&out2, 2000LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    });
    t1.join();
    t2.join();
    direct_reg.Unregister();

    ASSERT_EQ(rc1, UMX_ERR_NO_MEM);
    ASSERT_EQ(rc2, UMX_ERR_NO_MEM);
    ASSERT_FALSE(node.dispatcher_running());
  }
}

TEST(NotifyDispatcherTest, DefaultNodeSingletonAndPubSubCallback) {
  umx::Node &n1 = umx::DefaultNode();
  umx::Node &n2 = umx::DefaultNode();
  ASSERT_EQ(&n1, &n2);
  ASSERT_TRUE(n1.valid());
  ASSERT_STREQ(n1.domain(), "default");

  const auto cfg = umx::TopicConfig{4u};
  auto pub = n1.Advertise<TestPod>("/notify_test/default_node_topic", cfg);
  auto sub = n1.Subscribe<TestPod>(
      "/notify_test/default_node_topic", cfg,
      umx::SubscribeOptions{false, umx::History::kNone});
  ASSERT_TRUE(pub.valid() && sub.valid());

  static std::atomic<uint32_t> s_seq{808u};
  const uint32_t expected_seq = s_seq.fetch_add(1u, std::memory_order_relaxed);

  struct Ctx {
    umx::Subscriber<TestPod> *sub;
    umx::pal::WakeEvent ev;
    std::atomic<uint32_t> got{0u};
  } ctx{&sub, {}, 0u};
  auto cb = [](void *raw, void *) {
    auto *c = static_cast<Ctx *>(raw);
    TestPod m{};
    bool received = false;
    while (c->sub->TryRecv(&m) == UMX_OK) {
      c->got.store(m.seq, std::memory_order_release);
      received = true;
    }
    if (received) {
      c->ev.Signal();
    }
  };
  umx::WakerRegistration reg;
  ASSERT_EQ(reg.Register(sub, umx::MakeCallbackWaker(cb, &ctx)), UMX_OK);
  ASSERT_EQ(pub.Publish(TestPod{expected_seq, 0u}), UMX_OK);
  ASSERT_TRUE(ctx.ev.WaitForNs(2000ULL * umx::pal::kNsPerMs));
  reg.Unregister();
  ASSERT_EQ(ctx.got.load(std::memory_order_acquire), expected_seq);
}

TEST(NotifyDispatcherTest, EventLoopWith40WatchersAllFire) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_event_loop_40";
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  constexpr size_t kCount = 40u;
  const auto cfg = umx::TopicConfig{4u};
  std::vector<umx::Publisher<TestPod>> pubs;
  std::vector<umx::Subscriber<TestPod>> subs;
  pubs.reserve(kCount);
  subs.reserve(kCount);

  umx::EventLoop loop;
  std::atomic<uint32_t> received{0u};
  for (size_t i = 0u; i < kCount; ++i) {
    const std::string name = "/el40/topic_" + std::to_string(i);
    pubs.push_back(node.Advertise<TestPod>(name.c_str(), cfg));
    subs.push_back(node.Subscribe<TestPod>(name.c_str(), cfg));
    ASSERT_TRUE(pubs.back().valid() && subs.back().valid());

    auto h = loop.OnData(subs.back(),
                         [&received, i](const TestPod &msg) {
                           ASSERT_EQ(msg.seq, static_cast<uint32_t>(i + 1u));
                           received.fetch_add(1u, std::memory_order_acq_rel);
                         });
    ASSERT_TRUE(h.valid());
  }

  for (size_t i = 0u; i < kCount; ++i) {
    ASSERT_EQ(pubs[i].Publish(TestPod{static_cast<uint32_t>(i + 1u), 0u}),
              UMX_OK);
  }

  const uint64_t deadline =
      umx::pal::MonotonicTimeNs() + 2000ULL * umx::pal::kNsPerMs;
  while (received.load(std::memory_order_acquire) < kCount &&
         umx::pal::MonotonicTimeNs() < deadline) {
    const umx_err rc = loop.RunOnce(200LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    ASSERT_TRUE(rc == UMX_OK || rc == UMX_ERR_TIMEOUT);
  }
  ASSERT_EQ(received.load(std::memory_order_acquire), kCount);
}

#if defined(__linux__)
TEST(NotifyDirectWakerTest, EventfdPollExplicitOnlyZeroDispatcherThread) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_direct_eventfd";
  nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig{4u};
  auto pub = node.Advertise<TestPod>("/direct/eventfd", cfg);
  auto sub = node.Subscribe<TestPod>("/direct/eventfd", cfg);
  ASSERT_TRUE(pub.valid() && sub.valid());

  const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  ASSERT_GE(efd, 0);

  umx::WakerRegistration reg;
  ASSERT_EQ(reg.Register(sub, umx_waker_eventfd(efd)), UMX_OK);
  ASSERT_FALSE(node.dispatcher_running());

  ASSERT_EQ(pub.Publish(TestPod{321u, 0xEFu}), UMX_OK);
  ASSERT_FALSE(node.dispatcher_running());

  struct pollfd pfd {};
  pfd.fd = efd;
  pfd.events = POLLIN;
  ASSERT_EQ(::poll(&pfd, 1, 2000), 1);
  ASSERT_NE((pfd.revents & POLLIN), 0);

  uint64_t val = 0u;
  ASSERT_EQ(::read(efd, &val, sizeof(val)), static_cast<ssize_t>(sizeof(val)));
  ASSERT_GT(val, 0u);

  TestPod got{};
  ASSERT_EQ(sub.TryRecv(&got), UMX_OK);
  ASSERT_EQ(got.seq, 321u);

  reg.Unregister();
  ::close(efd);
}
#endif

#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
TEST(NotifyDirectWakerTest, PosixSemStormAndMultiDirectAdapterOverflowToDispatcher) {
  // 1) Publish + register/unregister storm with DirectSlot refcount draining.
  {
    umx::NodeOptions nopts{};
    nopts.domain = "notify_direct_sem_storm";
    nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const auto cfg = umx::TopicConfig{8u};
    auto pub = node.Advertise<TestPod>("/direct/sem_storm", cfg);
    auto sub = node.Subscribe<TestPod>("/direct/sem_storm", cfg);
    ASSERT_TRUE(pub.valid() && sub.valid());

    sem_t sem;
    ASSERT_EQ(sem_init(&sem, 0, 0), 0);

    std::atomic<bool> stop{false};
    std::thread pub_th([&]() {
      uint32_t seq = 1u;
      while (!stop.load(std::memory_order_acquire)) {
        ASSERT_EQ(pub.Publish(TestPod{seq++, 0u}), UMX_OK);
      }
    });

    for (int i = 0; i < 60; ++i) {
      umx::WakerRegistration reg;
      ASSERT_EQ(reg.Register(sub, umx_waker_posix_sem(&sem)), UMX_OK);
      std::this_thread::yield();
      reg.Unregister();
    }

    stop.store(true, std::memory_order_release);
    pub_th.join();
    ASSERT_FALSE(node.dispatcher_running());
    sem_destroy(&sem);
  }

  // 2) Two direct adapters on the same topic: first takes DirectSlot, second
  //    overflows cleanly to dispatcher under kLazy, and both wake on publish.
  {
    umx::NodeOptions nopts{};
    nopts.domain = "notify_direct_multi_overflow";
    nopts.dispatcher_mode = umx::DispatcherMode::kLazy;
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const auto cfg = umx::TopicConfig{4u};
    auto pub = node.Advertise<TestPod>("/direct/multi", cfg);
    auto sub1 = node.Subscribe<TestPod>("/direct/multi", cfg);
    auto sub2 = node.Subscribe<TestPod>("/direct/multi", cfg);
    ASSERT_TRUE(pub.valid() && sub1.valid() && sub2.valid());

    sem_t sem1;
    sem_t sem2;
    ASSERT_EQ(sem_init(&sem1, 0, 0), 0);
    ASSERT_EQ(sem_init(&sem2, 0, 0), 0);

    umx::WakerRegistration reg1;
    umx::WakerRegistration reg2;
    ASSERT_EQ(reg1.Register(sub1, umx_waker_posix_sem(&sem1)), UMX_OK);
    ASSERT_FALSE(node.dispatcher_running());

    ASSERT_EQ(reg2.Register(sub2, umx_waker_posix_sem(&sem2)), UMX_OK);
    ASSERT_TRUE(WaitUntilDispatcherRunning(node));

    ASSERT_EQ(pub.Publish(TestPod{909u, 0u}), UMX_OK);
    ASSERT_EQ(sem_wait(&sem1), 0);
    ASSERT_EQ(sem_wait(&sem2), 0);

    TestPod m1{};
    TestPod m2{};
    ASSERT_EQ(sub1.TryRecv(&m1), UMX_OK);
    ASSERT_EQ(sub2.TryRecv(&m2), UMX_OK);
    ASSERT_EQ(m1.seq, 909u);
    ASSERT_EQ(m2.seq, 909u);

    reg2.Unregister();
    reg1.Unregister();
    sem_destroy(&sem1);
    sem_destroy(&sem2);
  }
}
#endif

TEST(UmxNotifyDispatcherTest, HandlesWakersAndEventLoopOutlivingCustomDomainNode) {
  std::atomic<uint32_t> cb_hits{0u};
  std::atomic<uint32_t> loop_hits{0u};

  umx::WakerRegistration cb_reg;
  umx::EventLoop loop;
  umx::EventHandle loop_handle{};

  umx::Publisher<TestPod> pub;
  umx::Subscriber<TestPod> sub_cb;
  umx::Subscriber<TestPod> sub_loop;

  {
    umx::NodeOptions nopts{};
    nopts.domain = "notify_custom_dom_outlive";
    nopts.dispatcher_mode = umx::DispatcherMode::kLazy;
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const auto cfg = umx::TopicConfig{8u};
    pub = node.Advertise<TestPod>("/outlive/topic", cfg);
    sub_cb = node.Subscribe<TestPod>("/outlive/topic", cfg);
    sub_loop = node.Subscribe<TestPod>("/outlive/topic", cfg);
    ASSERT_TRUE(pub.valid() && sub_cb.valid() && sub_loop.valid());

    ASSERT_EQ(cb_reg.Register(sub_cb,
                              umx::MakeCallbackWaker(
                                  [](void *ctx, void *) {
                                    static_cast<std::atomic<uint32_t> *>(ctx)
                                        ->fetch_add(1u, std::memory_order_release);
                                  },
                                  &cb_hits)),
              UMX_OK);
    ASSERT_TRUE(WaitUntilDispatcherRunning(node));

    loop_handle = loop.OnData(sub_loop, [&](const TestPod &) {
      loop_hits.fetch_add(1u, std::memory_order_release);
    });
    ASSERT_TRUE(loop_handle.valid());
  }
  // Custom-domain Node is now destroyed while pub, subs, cb_reg, and loop stay alive!

  for (uint32_t seq = 1u; seq <= 4u; ++seq) {
    ASSERT_EQ(pub.Publish(TestPod{seq, seq * 10u}), UMX_OK);
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (cb_hits.load(std::memory_order_acquire) == 0u &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_GT(cb_hits.load(std::memory_order_acquire), 0u);

  ASSERT_EQ(loop.RunOnce(200LL * static_cast<int64_t>(umx::pal::kNsPerMs)),
            UMX_OK);
  ASSERT_EQ(loop_hits.load(std::memory_order_acquire), 4u);

  TestPod got{};
  uint32_t rx_cb = 0u;
  while (sub_cb.TryRecv(&got) == UMX_OK) {
    ++rx_cb;
    ASSERT_EQ(got.seq, rx_cb);
  }
  ASSERT_EQ(rx_cb, 4u);

  // Reverse teardown order: destroy pub & subs BEFORE cb_reg & loop!
  pub.Close();
  sub_cb.Close();
  sub_loop.Close();

  ASSERT_TRUE(cb_reg.active());
  cb_reg.Unregister();
  ASSERT_FALSE(cb_reg.active());
  ASSERT_TRUE(loop.Remove(loop_handle));
}

TEST(UmxNotifyDispatcherTest, ConcurrentPublishWhileClosingCustomDomainNode) {
  constexpr uint32_t kIters = 12u;
  for (uint32_t it = 0u; it < kIters; ++it) {
    char dom[48];
    std::snprintf(dom, sizeof(dom), "dom_close_race_%u", it);
    umx::NodeOptions nopts{};
    nopts.domain = dom;
    nopts.dispatcher_mode = umx::DispatcherMode::kLazy;

    auto node = new umx::Node(nopts);
    ASSERT_TRUE(node->valid());

    const auto cfg = umx::TopicConfig{4u};
    auto pub = node->Advertise<TestPod>("/race/topic", cfg);
    auto sub = node->Subscribe<TestPod>("/race/topic", cfg);
    ASSERT_TRUE(pub.valid() && sub.valid());

    std::atomic<uint32_t> hits{0u};
    umx::WakerRegistration reg;
    ASSERT_EQ(reg.Register(sub,
                           umx::MakeCallbackWaker(
                               [](void *ctx, void *) {
                                 static_cast<std::atomic<uint32_t> *>(ctx)
                                     ->fetch_add(1u, std::memory_order_relaxed);
                               },
                               &hits)),
              UMX_OK);

    std::atomic<bool> stop_pub{false};
    std::thread pub_thread([&] {
      uint32_t seq = 1u;
      while (!stop_pub.load(std::memory_order_acquire)) {
        ASSERT_EQ(pub.Publish(TestPod{seq++, 0u}), UMX_OK);
        if ((seq & 15u) == 0u) umx::pal::ThreadYield();
      }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    // Destroy Node while publisher and waker registration are still active.
    delete node;
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    stop_pub.store(true, std::memory_order_release);
    pub_thread.join();

    reg.Unregister();
    sub.Close();
    pub.Close();
  }
}

TEST(UmxNotifyDispatcherTest, ResetForReuseClearsModeStatsAndState) {
  umx::detail::NotifyHub hub(0u);
  uint32_t dyn_id = 0u;
  ASSERT_TRUE(umx::detail::RegisterDynamicHub(&hub, &dyn_id));
  umx::DispatcherOptions opts{};
  ASSERT_EQ(hub.Configure(opts, umx::DispatcherMode::kLazy, 0u), UMX_OK);

  umx::detail::ChannelHotHeader hot{};
  umx::detail::WatcherNode node{};
  std::atomic<uint32_t> hits{0u};
  const umx_waker_t waker = umx::MakeCallbackWaker(
      [](void *ctx, void *) {
        static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(
            1u, std::memory_order_relaxed);
      },
      &hits);
  ASSERT_EQ(hub.RegisterWatcher(&hot, &node, waker, /*wake_on_add=*/false),
            UMX_OK);
  ASSERT_TRUE(hub.running() ||
              hub.StartDispatcher(nullptr, true) == UMX_OK);
  hot.published_count.store(1u, std::memory_order_release);
  umx::detail::NotifyHotHeader(&hot);

  const auto dl1 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (hits.load(std::memory_order_acquire) == 0u &&
         std::chrono::steady_clock::now() < dl1) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_GE(hits.load(std::memory_order_acquire), 1u);
  ASSERT_GE(hub.stats().dispatched_events, 1u);

  hub.UnregisterWatcher(&node);
  hub.UnbindTopicSlot(&hot);

  hub.ResetForReuse();
  ASSERT_FALSE(hub.running());
  ASSERT_EQ(hub.stats().dispatched_events, 0u);
  ASSERT_EQ(hub.stats().rescan_all_count, 0u);
  ASSERT_EQ(hub.stats().event_overflow_count, 0u);

  // Reuse in kExplicitOnly mode: RegisterWatcher before StartDispatcher must
  // fail with UMX_ERR_STATE, then succeed after StartDispatcher().
  ASSERT_EQ(
      hub.Configure(opts, umx::DispatcherMode::kExplicitOnly, 0u), UMX_OK);
  ASSERT_EQ(hub.RegisterWatcher(&hot, &node, waker, false), UMX_ERR_STATE);
  ASSERT_EQ(hub.StartDispatcher(&opts, true), UMX_OK);
  ASSERT_TRUE(hub.running());
  ASSERT_EQ(hub.RegisterWatcher(&hot, &node, waker, false), UMX_OK);
  hits.store(0u, std::memory_order_release);
  hot.published_count.store(2u, std::memory_order_release);
  umx::detail::NotifyHotHeader(&hot);

  const auto dl2 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (hits.load(std::memory_order_acquire) == 0u &&
         std::chrono::steady_clock::now() < dl2) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_GE(hits.load(std::memory_order_acquire), 1u);
  hub.UnregisterWatcher(&node);
  hub.UnbindTopicSlot(&hot);

  // Reuse in kExternal mode.
  hub.ResetForReuse();
  ASSERT_EQ(hub.Configure(opts, umx::DispatcherMode::kExternal, 0u), UMX_OK);
  ASSERT_EQ(hub.RegisterWatcher(&hot, &node, waker, false), UMX_OK);
  hits.store(0u, std::memory_order_release);
  hot.published_count.store(3u, std::memory_order_release);
  umx::detail::NotifyHotHeader(&hot);
  ASSERT_EQ(hub.DrainExternal(), UMX_OK);
  ASSERT_GE(hits.load(std::memory_order_acquire), 1u);
  hub.UnregisterWatcher(&node);
  hub.UnbindTopicSlot(&hot);
  hub.Shutdown();
}

TEST(UmxNotifyDispatcherTest, IntrusiveControlQueueUnlimitedStorm) {
  umx::NodeOptions nopts{};
  nopts.domain = "ctrl_storm_dom";
  nopts.dispatcher_mode = umx::DispatcherMode::kExplicitOnly;
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  ASSERT_EQ(node.StartDispatcher(), UMX_OK);

  constexpr size_t kCount = 48u;
  std::vector<umx::Publisher<TestPod>> pubs;
  std::vector<umx::Subscriber<TestPod>> subs;
  umx::WakerRegistration regs[kCount];
  std::atomic<uint32_t> hits[kCount]{};
  pubs.reserve(kCount);
  subs.reserve(kCount);

  for (size_t i = 0u; i < kCount; ++i) {
    char name[48];
    std::snprintf(name, sizeof(name), "/storm/t_%zu", i);
    pubs.push_back(node.Advertise<TestPod>(name, umx::TopicConfig{2u}));
    subs.push_back(node.Subscribe<TestPod>(name, umx::TopicConfig{2u}));
    ASSERT_TRUE(pubs.back().valid() && subs.back().valid());
    ASSERT_EQ(regs[i].Register(
                  subs.back(),
                  umx::MakeCallbackWaker(
                      [](void *ctx, void *) {
                        static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(
                            1u, std::memory_order_relaxed);
                      },
                      &hits[i])),
              UMX_OK);
  }

  // Cancel half while concurrent registrations/publications storm the hub.
  for (size_t i = 0u; i < kCount; i += 2u) {
    regs[i].Unregister();
    ASSERT_FALSE(regs[i].active());
  }

  for (size_t i = 1u; i < kCount; i += 2u) {
    ASSERT_EQ(pubs[i].Publish(TestPod{static_cast<uint32_t>(i + 1u), 0u}),
              UMX_OK);
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  for (;;) {
    size_t done = 0u;
    for (size_t i = 1u; i < kCount; i += 2u) {
      if (hits[i].load(std::memory_order_acquire) >= 1u) {
        ++done;
      }
    }
    if (done == kCount / 2u || std::chrono::steady_clock::now() >= deadline) {
      ASSERT_EQ(done, kCount / 2u);
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  for (size_t i = 1u; i < kCount; i += 2u) {
    regs[i].Unregister();
  }
  subs.clear();
  pubs.clear();
}

}  // namespace

