#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#include <pthread.h>
#include <signal.h>
#endif

namespace {

#if defined(__unix__) || defined(__APPLE__)
static std::atomic<int> g_wait_sigusr1_hits{0};
static_assert(std::atomic<int>::is_always_lock_free,
              "g_wait_sigusr1_hits must be lock-free for async-signal safety");

extern "C" void WaitSigusr1Handler(int) {
  g_wait_sigusr1_hits.fetch_add(1, std::memory_order_relaxed);
}

struct ScopedSigusr1Action {
  struct sigaction old_sa{};
  bool installed{false};

  ScopedSigusr1Action() noexcept {
    struct sigaction sa{};
    sa.sa_handler = &WaitSigusr1Handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; /* Do NOT set SA_RESTART so EINTR is exercised cleanly */
    if (sigaction(SIGUSR1, &sa, &old_sa) == 0) {
      installed = true;
    }
  }
  ~ScopedSigusr1Action() noexcept {
    if (installed) {
      (void)sigaction(SIGUSR1, &old_sa, nullptr);
    }
  }
};
#endif

TEST(DynamicParticipantChurnTest, Over32ConcurrentSubscribersAndWakersNoCap) {
  constexpr size_t kSubs = 48u;
  umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> topic;
  auto pub = umx::Advertise(topic);

  std::vector<umx::Subscriber<uint32_t>> subs;
  subs.reserve(kSubs);
  std::vector<umx_waker_reg_t> regs(kSubs, umx_waker_reg_t UMX_WAKER_REG_INIT);
  std::atomic<uint32_t> hits{0u};

  auto cb = [](void *ctx) {
    static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(1u, std::memory_order_acq_rel);
  };

  for (size_t i = 0u; i < kSubs; ++i) {
    subs.emplace_back(umx::Subscribe(topic, umx::Start::kOldest));
    ASSERT_EQ(umx_attach_waker(subs[i].native_handle(), cb, &hits, &regs[i]), UMX_OK);
  }

  ASSERT_EQ(pub.Publish(123u), umx::Err::kOk);
  ASSERT_EQ(hits.load(std::memory_order_acquire), static_cast<uint32_t>(kSubs));

  /* Rearm half, detach other half, publish again */
  for (size_t i = 0u; i < kSubs; ++i) {
    uint32_t val = 0u;
    ASSERT_EQ(subs[i].TryRecv(&val), umx::Err::kOk);
    ASSERT_EQ(val, 123u);
    if ((i & 1u) == 0u) {
      ASSERT_EQ(umx_rearm_waker(&regs[i]), UMX_OK);
    } else {
      ASSERT_EQ(umx_detach_waker(&regs[i]), UMX_OK);
    }
  }

  ASSERT_EQ(pub.Publish(456u), umx::Err::kOk);
  ASSERT_EQ(hits.load(std::memory_order_acquire), static_cast<uint32_t>(kSubs + kSubs / 2u));

  for (size_t i = 0u; i < kSubs; ++i) {
    if ((i & 1u) == 0u) {
      ASSERT_EQ(umx_detach_waker(&regs[i]), UMX_OK);
    }
  }
}

TEST(DynamicParticipantChurnTest, SubscriberMoveRelocationPreservesListAndPinGuard) {
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> topic;
  auto pub = umx::Advertise(topic);
  ASSERT_EQ(pub.Publish(1u), umx::Err::kOk);
  ASSERT_EQ(pub.Publish(2u), umx::Err::kOk);

  auto s1 = umx::Subscribe(topic, umx::Start::kOldest);
  uint32_t v = 0u;
  ASSERT_EQ(s1.TryRecv(&v), umx::Err::kOk);
  ASSERT_EQ(v, 1u);

  /* Move construct unpinned subscriber -> moves cleanly across subs_head */
  umx::Subscriber<uint32_t> s2(std::move(s1));
  ASSERT_FALSE(s1.valid());
  ASSERT_TRUE(s2.valid());

  /* Move assign onto another live subscriber */
  auto s3 = umx::Subscribe(topic, umx::Start::kOldest);
  s3 = std::move(s2);
  ASSERT_FALSE(s2.valid());
  ASSERT_TRUE(s3.valid());
  ASSERT_EQ(s3.TryRecv(&v), umx::Err::kOk);
  ASSERT_EQ(v, 2u);

  /* BytesSubscriber move relocation + pin != 0 rejection check */
  umx::BytesTopic<64, umx::Mode::kLossless> bq;
  auto bpub = umx::Advertise(bq);
  ASSERT_EQ(bpub.Publish("abc", 3u), umx::Err::kOk);
  auto bs1 = umx::Subscribe(bq, umx::Start::kOldest);
  umx::BytesView bv;
  ASSERT_EQ(bs1.TryRecvView(&bv), umx::Err::kOk);

  umx_sub_t dst_raw = UMX_SUB_INIT;
  ASSERT_EQ(umx_sub_relocate_internal(&dst_raw, const_cast<umx_sub_t *>(bs1.native_handle())),
            UMX_ERR_BUSY);
  bv.Release();

  umx::BytesSubscriber bs2(std::move(bs1));
  ASSERT_FALSE(bs1.valid());
  ASSERT_TRUE(bs2.valid());
  ASSERT_EQ(bpub.Publish("xyz", 3u), umx::Err::kOk);
  char buf[8] = {};
  uint32_t rlen = 0u;
  ASSERT_EQ(bs2.TryRecv(buf, sizeof(buf), &rlen), umx::Err::kOk);
  ASSERT_EQ(rlen, 3u);
}

TEST(DynamicParticipantChurnTest, ConcurrentDynamicSubscribeChurnWithPublisherAndCompetingRelay) {
  umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> ovw;
  std::atomic<bool> stop{false};

  std::thread pub_thread([&]() {
    auto pub = umx::Advertise(ovw);
    uint32_t i = 1u;
    while (!stop.load(std::memory_order_acquire)) {
      ASSERT_EQ(pub.Publish(i++), umx::Err::kOk);
    }
  });

  std::vector<std::thread> churn_threads;
  for (int t = 0; t < 3; ++t) {
    churn_threads.emplace_back([&]() {
      for (int iter = 0; iter < 100; ++iter) {
        auto s = umx::Subscribe(ovw, umx::Start::kOldest);
        uint32_t v = 0u;
        (void)s.TryRecv(&v);
        auto moved = std::move(s);
        (void)moved.HasData();
      }
    });
  }
  for (auto &th : churn_threads) th.join();
  stop.store(true, std::memory_order_release);
  pub_thread.join();

  /* Armed edge wakeup + rearm + competing wakeup relay under Recv workers */
  umx::Topic<uint32_t, 16, umx::Mode::kCompeting> cq;
  auto cpub = umx::Advertise(cq);
  constexpr uint32_t kItems = 128u;
  std::atomic<uint32_t> done{0u};
  std::atomic<bool> cstop{false};

  auto worker = [&]() {
    auto csub = umx::Subscribe(cq, umx::Start::kOldest);
    while (!cstop.load(std::memory_order_acquire)) {
      uint32_t val = 0u;
      if (csub.Recv(&val, 10) == umx::Err::kOk) {
        ASSERT_GE(val, 1u);
        done.fetch_add(1u, std::memory_order_acq_rel);
      }
    }
  };
  std::thread w1(worker), w2(worker), w3(worker);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  for (uint32_t i = 1u; i <= kItems; ++i) {
    while (cpub.Publish(i) == umx::Err::kFull) {
      std::this_thread::yield();
    }
  }
  while (done.load(std::memory_order_acquire) < kItems) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  cstop.store(true, std::memory_order_release);
  w1.join();
  w2.join();
  w3.join();
  ASSERT_EQ(done.load(), kItems);
}

TEST(DynamicParticipantChurnTest, ConcurrentSubscriberRelocationStress) {
  /* Part 1: UMX_OVERWRITE concurrent producer eviction + continuous subscriber move relocation */
  {
    umx::Topic<uint64_t, 8, umx::Mode::kOverwrite> ovw;
    std::atomic<bool> stop{false};

    auto prod_fn = [&](uint64_t tid) {
      auto pub = umx::Advertise(ovw);
      uint64_t seq = 1u;
      while (!stop.load(std::memory_order_acquire)) {
        umx::Err e = pub.Publish((tid << 32u) | seq);
        ASSERT_TRUE(e == umx::Err::kOk || e == umx::Err::kBusy);
        if (e == umx::Err::kOk) {
          ++seq;
        }
      }
    };
    std::thread p1(prod_fn, 1u);
    std::thread p2(prod_fn, 2u);

    auto cons_fn = [&]() {
      umx::Subscriber<uint64_t> slot_a = umx::Subscribe(ovw, umx::Start::kOldest);
      umx::Subscriber<uint64_t> slot_b;
      for (int iter = 0; iter < 300; ++iter) {
        ASSERT_TRUE(slot_a.valid());
        ASSERT_FALSE(slot_b.valid());
        umx::Subscriber<uint64_t> tmp(std::move(slot_a));
        ASSERT_FALSE(slot_a.valid());
        ASSERT_TRUE(tmp.valid());

        uint64_t val = 0u;
        if (tmp.TryRecv(&val) == umx::Err::kOk) {
          uint64_t producer_id = val >> 32u;
          uint64_t msg_seq = val & 0xFFFFFFFFu;
          ASSERT_TRUE(producer_id == 1u || producer_id == 2u);
          ASSERT_GE(msg_seq, 1u);
        }

        if ((iter % 10) == 0) {
          slot_b = umx::Subscribe(ovw, umx::Start::kOldest);
          ASSERT_TRUE(slot_b.valid());
        }
        slot_b = std::move(tmp);
        ASSERT_FALSE(tmp.valid());
        ASSERT_TRUE(slot_b.valid());

        slot_a = std::move(slot_b);
        ASSERT_FALSE(slot_b.valid());
        ASSERT_TRUE(slot_a.valid());
      }
    };
    std::thread c1(cons_fn);
    std::thread c2(cons_fn);
    c1.join();
    c2.join();
    stop.store(true, std::memory_order_release);
    p1.join();
    p2.join();
  }

  /* Part 2: UMX_LOSSLESS concurrent reclaim racing with subscriber relocation */
  {
    constexpr uint32_t kTotal = 500u;
    umx::Topic<uint32_t, 16, umx::Mode::kLossless> lq;
    auto pub = umx::Advertise(lq);
    umx::Subscriber<uint32_t> s1_a = umx::Subscribe(lq, umx::Start::kOldest);
    umx::Subscriber<uint32_t> s2_a = umx::Subscribe(lq, umx::Start::kOldest);
    std::atomic<uint32_t> c1_count{0u};
    std::atomic<uint32_t> c2_count{0u};

    std::thread producer([&]() {
      for (uint32_t i = 1u; i <= kTotal; ++i) {
        while (pub.Publish(i) == umx::Err::kFull) {
          std::this_thread::yield();
        }
      }
    });

    auto drain_relocating = [&](umx::Subscriber<uint32_t> start_sub, std::atomic<uint32_t> *out_count) {
      std::array<umx::Subscriber<uint32_t>, 2> slots;
      size_t active = 0u;
      slots[active] = std::move(start_sub);
      uint32_t expected = 1u;
      while (expected <= kTotal) {
        uint32_t val = 0u;
        umx::Err rc = slots[active].TryRecv(&val);
        if (rc == umx::Err::kOk) {
          ASSERT_EQ(val, expected);
          ++expected;
        }
        size_t next = active ^ 1u;
        slots[next] = std::move(slots[active]);
        ASSERT_FALSE(slots[active].valid());
        ASSERT_TRUE(slots[next].valid());
        active = next;
      }
      out_count->store(expected - 1u, std::memory_order_release);
    };

    std::thread c1(drain_relocating, std::move(s1_a), &c1_count);
    std::thread c2(drain_relocating, std::move(s2_a), &c2_count);
    producer.join();
    c1.join();
    c2.join();
    ASSERT_EQ(c1_count.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(c2_count.load(std::memory_order_acquire), kTotal);
  }
}

#if defined(__unix__) || defined(__APPLE__)
TEST(DynamicParticipantChurnTest, WaitSurvivesPosixSignalEintr) {
  ScopedSigusr1Action sig_guard;
  ASSERT_TRUE(sig_guard.installed);

  umx::Topic<uint32_t, 4, umx::Mode::kLossless> topic;
  auto pub = umx::Advertise(topic);
  auto sub = umx::Subscribe(topic, umx::Start::kOldest);
  pthread_t waiter_tid = pthread_self();

  /* Sub-case A: SIGUSR1 hits during wait with no publish -> honors full timeout, returns TIMEOUT */
  g_wait_sigusr1_hits.store(0, std::memory_order_relaxed);
  std::thread sig_sender_a([&]() {
    for (int i = 0; i < 3; ++i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
      ASSERT_EQ(pthread_kill(waiter_tid, SIGUSR1), 0);
    }
  });

  auto t0 = std::chrono::steady_clock::now();
  umx_err_t wait_rc = umx_wait(sub.native_handle(), 80);
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - t0).count();
  sig_sender_a.join();

  ASSERT_EQ(wait_rc, UMX_ERR_TIMEOUT);
  ASSERT_GE(elapsed_ms, 60);
  ASSERT_GE(g_wait_sigusr1_hits.load(std::memory_order_relaxed), 1);

  /* Sub-case B: SIGUSR1 hits during wait, followed by publish -> wakes cleanly with UMX_OK */
  g_wait_sigusr1_hits.store(0, std::memory_order_relaxed);
  std::thread sig_sender_b([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ASSERT_EQ(pthread_kill(waiter_tid, SIGUSR1), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ASSERT_EQ(pthread_kill(waiter_tid, SIGUSR1), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ASSERT_EQ(pub.Publish(42u), umx::Err::kOk);
  });

  wait_rc = umx_wait(sub.native_handle(), 1000);
  sig_sender_b.join();

  ASSERT_EQ(wait_rc, UMX_OK);
  ASSERT_GE(g_wait_sigusr1_hits.load(std::memory_order_relaxed), 1);
  uint32_t out = 0u;
  ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
  ASSERT_EQ(out, 42u);
}
#endif

TEST(DynamicParticipantChurnTest, LosslessSlowSubCloseViewReleaseUnblockAndZeroOneOscillation) {
  /* Part 1: Closing stalled slow subscriber immediately unblocks full Lossless queue */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> topic;
    auto pub = umx::Advertise(topic);
    auto fast = umx::Subscribe(topic, umx::Start::kOldest);
    auto slow = umx::Subscribe(topic, umx::Start::kOldest);

    for (uint32_t i = 1u; i <= 4u; ++i) ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    for (uint32_t i = 1u; i <= 4u; ++i) {
      uint32_t v = 0u;
      ASSERT_EQ(fast.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, i);
    }
    ASSERT_EQ(pub.Publish(5u), umx::Err::kFull);

    ASSERT_EQ(slow.Close(), umx::Err::kOk);
    for (uint32_t i = 5u; i <= 8u; ++i) {
      ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    }
    ASSERT_EQ(pub.Publish(9u), umx::Err::kFull);
    for (uint32_t i = 5u; i <= 8u; ++i) {
      uint32_t v = 0u;
      ASSERT_EQ(fast.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, i);
    }
  }

  /* Part 2: Releasing pinned View immediately unblocks full Lossless queue without calling TryRecv */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> topic;
    auto pub = umx::Advertise(topic);
    auto s1 = umx::Subscribe(topic, umx::Start::kOldest);
    auto s2 = umx::Subscribe(topic, umx::Start::kOldest);

    for (uint32_t i = 1u; i <= 4u; ++i) ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    for (uint32_t i = 1u; i <= 4u; ++i) {
      uint32_t v = 0u;
      ASSERT_EQ(s2.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, i);
    }

    umx::View<uint32_t> pin_v;
    ASSERT_EQ(s1.TryRecvView(&pin_v), umx::Err::kOk);
    ASSERT_EQ(*pin_v, 1u);
    ASSERT_EQ(pub.Publish(5u), umx::Err::kFull);

    pin_v.Release();
    ASSERT_EQ(pub.Publish(5u), umx::Err::kOk);

    for (uint32_t i = 2u; i <= 5u; ++i) {
      uint32_t v = 0u;
      ASSERT_EQ(s1.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, i);
    }
    uint32_t v2 = 0u;
    ASSERT_EQ(s2.TryRecv(&v2), umx::Err::kOk);
    ASSERT_EQ(v2, 5u);
  }

  /* Part 3: 0 <-> 1 subscriber open/close oscillation with Lossless g0 advancing strictly FIFO */
  {
    umx::Topic<uint32_t, 8, umx::Mode::kLossless> topic;
    constexpr uint32_t kTotal = 300u;

    std::thread producer([&]() {
      auto pub = umx::Advertise(topic);
      for (uint32_t i = 1u; i <= kTotal; ++i) {
        while (pub.Publish(i) == umx::Err::kFull) {
          std::this_thread::yield();
        }
      }
    });

    uint32_t expected = 1u;
    uint32_t cycles = 0u;
    while (expected <= kTotal) {
      auto sub = umx::Subscribe(topic, umx::Start::kOldest);
      uint32_t batch = (cycles % 5u) + 1u;
      uint32_t val = 0u;
      ASSERT_EQ(sub.Recv(&val, 1000), umx::Err::kOk);
      ASSERT_EQ(val, expected);
      ++expected;
      for (uint32_t b = 1u; b < batch && expected <= kTotal; ++b) {
        umx::Err rc = sub.TryRecv(&val);
        if (rc == umx::Err::kOk) {
          ASSERT_EQ(val, expected);
          ++expected;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          break;
        }
      }
      ASSERT_EQ(sub.Close(), umx::Err::kOk);
      ++cycles;
    }

    producer.join();
    ASSERT_EQ(expected, kTotal + 1u);
    ASSERT_GE(cycles, 50u);
  }
}

}  // namespace


