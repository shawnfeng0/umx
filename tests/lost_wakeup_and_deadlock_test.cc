#include <umx/topic.hpp>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <climits>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

template <typename TopicT, typename PublishFn, typename RecvFn>
void RunLockstepPingPong(TopicT &topic, PublishFn &&publish_fn, RecvFn &&recv_fn, uint32_t rounds) {
  auto pub = umx::Advertise(topic);
  auto sub = umx::Subscribe(topic, umx::Start::kOldest);
  std::atomic<uint32_t> ack{0u};
  std::atomic<bool> failed{false};

  std::thread consumer([&]() {
    for (uint32_t i = 1u; i <= rounds; ++i) {
      if (!recv_fn(sub, i)) {
        failed.store(true, std::memory_order_release);
        return;
      }
      ack.store(i, std::memory_order_release);
    }
  });

  for (uint32_t i = 1u; i <= rounds; ++i) {
    ASSERT_TRUE(publish_fn(pub, i));
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (ack.load(std::memory_order_acquire) < i &&
           !failed.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    if (ack.load(std::memory_order_acquire) < i) {
      /* Unblock stalled waiter with a sentinel before failing ASSERT_EQ */
      (void)publish_fn(pub, 0u);
      consumer.join();
      ASSERT_EQ(ack.load(std::memory_order_acquire), i);
      return;
    }
  }
  consumer.join();
  ASSERT_FALSE(failed.load(std::memory_order_acquire));
  ASSERT_EQ(ack.load(std::memory_order_acquire), rounds);
}

TEST(LostWakeupAndDeadlockTest, StrictSingleTokenPingPongZeroLostWakeupHammer) {
  constexpr uint32_t kRounds = 200u;

  /* 1. STATE_PP */
  {
    umx::Topic<uint32_t, 1> st;
    RunLockstepPingPong(
        st,
        [](umx::Publisher<uint32_t> &p, uint32_t val) {
          return p.Publish(val) == umx::Err::kOk;
        },
        [](umx::Subscriber<uint32_t> &s, uint32_t expected) {
          uint32_t v = 0u;
          return s.Recv(&v, UMX_WAIT_FOREVER) == umx::Err::kOk && v == expected;
        },
        kRounds);
  }

  /* 2. STATE_OBJ */
  {
    umx::Topic<std::string, 1> st;
    RunLockstepPingPong(
        st,
        [](umx::Publisher<std::string> &p, uint32_t val) {
          return p.Emplace("tok_" + std::to_string(val)) == umx::Err::kOk;
        },
        [](umx::Subscriber<std::string> &s, uint32_t expected) {
          std::string v;
          return s.Recv(&v, UMX_WAIT_FOREVER) == umx::Err::kOk &&
                 v == ("tok_" + std::to_string(expected));
        },
        kRounds);
  }

  /* 3. UMX_OVERWRITE */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kOverwrite> ovw;
    RunLockstepPingPong(
        ovw,
        [](umx::Publisher<uint32_t> &p, uint32_t val) {
          return p.Publish(val) == umx::Err::kOk;
        },
        [](umx::Subscriber<uint32_t> &s, uint32_t expected) {
          uint32_t v = 0u;
          return s.Recv(&v, UMX_WAIT_FOREVER) == umx::Err::kOk && v == expected;
        },
        kRounds);
  }

  /* 4. UMX_LOSSLESS */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> lq;
    RunLockstepPingPong(
        lq,
        [](umx::Publisher<uint32_t> &p, uint32_t val) {
          return p.Publish(val) == umx::Err::kOk;
        },
        [](umx::Subscriber<uint32_t> &s, uint32_t expected) {
          uint32_t v = 0u;
          return s.Recv(&v, UMX_WAIT_FOREVER) == umx::Err::kOk && v == expected;
        },
        kRounds);
  }

  /* 5. UMX_COMPETING */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kCompeting> cq;
    RunLockstepPingPong(
        cq,
        [](umx::Publisher<uint32_t> &p, uint32_t val) {
          return p.Publish(val) == umx::Err::kOk;
        },
        [](umx::Subscriber<uint32_t> &s, uint32_t expected) {
          uint32_t v = 0u;
          return s.Recv(&v, UMX_WAIT_FOREVER) == umx::Err::kOk && v == expected;
        },
        kRounds);
  }

  /* 6. umx_wait_any across mixed STATE_PP + UMX_LOSSLESS + BytesTopic */
  {
    umx::Topic<uint32_t, 1> ch_st;
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> ch_q;
    umx::BytesTopic<64, umx::Mode::kLossless> ch_b;

    auto p_st = umx::Advertise(ch_st);
    auto p_q  = umx::Advertise(ch_q);
    auto p_b  = umx::Advertise(ch_b);

    auto s_st = umx::Subscribe(ch_st, umx::Start::kOldest);
    auto s_q  = umx::Subscribe(ch_q, umx::Start::kOldest);
    auto s_b  = umx::Subscribe(ch_b, umx::Start::kOldest);

    std::atomic<uint32_t> ack{0u};
    std::thread consumer([&]() {
      umx_waitset_t ws = UMX_WAITSET_INIT;
      ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
      umx_poll_item_t items[3] = {
        UMX_POLL_ITEM(s_st.native_handle()),
        UMX_POLL_ITEM(s_q.native_handle()),
        UMX_POLL_ITEM(s_b.native_handle())
      };
      for (uint32_t i = 1u; i <= kRounds; ++i) {
        size_t ready = 0u;
        ASSERT_EQ(umx_wait_any(&ws, items, 3u, UMX_WAIT_FOREVER, &ready), UMX_OK);
        ASSERT_GE(ready, 1u);
        uint32_t got = 0u;
        if (items[0].ready) {
          ASSERT_EQ(s_st.TryRecv(&got), umx::Err::kOk);
        } else if (items[1].ready) {
          ASSERT_EQ(s_q.TryRecv(&got), umx::Err::kOk);
        } else {
          ASSERT_TRUE(items[2].ready);
          uint32_t blen = 0u;
          ASSERT_EQ(s_b.TryRecv(&got, sizeof(got), &blen), umx::Err::kOk);
          ASSERT_EQ(blen, sizeof(got));
        }
        if (got == 0u) break;
        ASSERT_EQ(got, i);
        ack.store(i, std::memory_order_release);
      }
      ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
    });

    for (uint32_t i = 1u; i <= kRounds; ++i) {
      uint32_t ch = i % 3u;
      if (ch == 0u) {
        ASSERT_EQ(p_st.Publish(i), umx::Err::kOk);
      } else if (ch == 1u) {
        ASSERT_EQ(p_q.Publish(i), umx::Err::kOk);
      } else {
        ASSERT_EQ(p_b.Publish(&i, sizeof(i)), umx::Err::kOk);
      }
      auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (ack.load(std::memory_order_acquire) < i &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      if (ack.load(std::memory_order_acquire) < i) {
        uint32_t zero = 0u;
        (void)p_q.Publish(zero);
        consumer.join();
        ASSERT_EQ(ack.load(std::memory_order_acquire), i);
        return;
      }
    }
    consumer.join();
    ASSERT_EQ(ack.load(std::memory_order_acquire), kRounds);
  }
}

TEST(LostWakeupAndDeadlockTest, IntermittentBurstSilenceDutyCycleLosslessCompetingAndWaitAny) {
  constexpr uint32_t kBursts = 8u;
  constexpr uint32_t kPerBurst = 16u;
  constexpr uint32_t kTotal = kBursts * kPerBurst;

  /* 1. UMX_LOSSLESS 1P + 2S broadcast burst-silence */
  {
    umx::Topic<uint32_t, 16, umx::Mode::kLossless> lq;
    auto pub = umx::Advertise(lq);
    auto sub1 = umx::Subscribe(lq, umx::Start::kOldest);
    auto sub2 = umx::Subscribe(lq, umx::Start::kOldest);
    std::atomic<uint32_t> rx1{0u};
    std::atomic<uint32_t> rx2{0u};

    auto reader_fn = [&](umx::Subscriber<uint32_t> &s, std::atomic<uint32_t> *cnt) {
      for (uint32_t expected = 1u; expected <= kTotal; ++expected) {
        uint32_t val = 0u;
        ASSERT_EQ(s.Recv(&val, UMX_WAIT_FOREVER), umx::Err::kOk);
        ASSERT_EQ(val, expected);
        cnt->store(expected, std::memory_order_release);
      }
    };
    std::thread t1(reader_fn, std::ref(sub1), &rx1);
    std::thread t2(reader_fn, std::ref(sub2), &rx2);

    uint32_t seq = 0u;
    for (uint32_t b = 0u; b < kBursts; ++b) {
      for (uint32_t k = 0u; k < kPerBurst; ++k) {
        ++seq;
        while (pub.Publish(seq) == umx::Err::kFull) {
          std::this_thread::yield();
        }
      }
      auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(3);
      while ((rx1.load(std::memory_order_acquire) < seq ||
              rx2.load(std::memory_order_acquire) < seq) &&
             std::chrono::steady_clock::now() < dl) {
        std::this_thread::yield();
      }
      ASSERT_EQ(rx1.load(std::memory_order_acquire), seq);
      ASSERT_EQ(rx2.load(std::memory_order_acquire), seq);
      std::this_thread::sleep_for(std::chrono::milliseconds(4));
    }
    t1.join();
    t2.join();
  }

  /* 2. UMX_COMPETING 1P + 4 parked workers (2 UMX_WAIT_FOREVER + 2 timed 25 ms) */
  {
    umx::Topic<uint32_t, 32, umx::Mode::kCompeting> cq;
    auto pub = umx::Advertise(cq);
    std::atomic<uint32_t> rx_cnt{0u};
    std::atomic<uint64_t> rx_sum{0u};

    std::vector<std::thread> workers;
    workers.reserve(4u);
    for (int w = 0; w < 4; ++w) {
      workers.emplace_back([&, w]() {
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        const int32_t tmo = ((w & 1) == 0) ? UMX_WAIT_FOREVER : UMX_MS(25);
        for (;;) {
          uint32_t val = 0u;
          umx::Err rc = sub.Recv(&val, tmo);
          if (rc == umx::Err::kTimeout) continue;
          ASSERT_EQ(rc, umx::Err::kOk);
          if (val == 0u) break;
          rx_sum.fetch_add(val, std::memory_order_relaxed);
          rx_cnt.fetch_add(1u, std::memory_order_acq_rel);
        }
      });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    uint32_t seq = 0u;
    for (uint32_t b = 0u; b < kBursts; ++b) {
      for (uint32_t k = 0u; k < kPerBurst; ++k) {
        ++seq;
        while (pub.Publish(seq) == umx::Err::kFull) {
          std::this_thread::yield();
        }
      }
      auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(3);
      while (rx_cnt.load(std::memory_order_acquire) < seq &&
             std::chrono::steady_clock::now() < dl) {
        std::this_thread::yield();
      }
      ASSERT_EQ(rx_cnt.load(std::memory_order_acquire), seq);
      std::this_thread::sleep_for(std::chrono::milliseconds(4));
    }

    for (int w = 0; w < 4; ++w) {
      while (pub.Publish(0u) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    for (auto &th : workers) th.join();
    ASSERT_EQ(rx_cnt.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed),
              static_cast<uint64_t>(kTotal) * (kTotal + 1u) / 2u);
  }

  /* 3. umx_wait_any 3-channel burst-silence */
  {
    constexpr uint32_t kWaitBursts = 8u;
    constexpr uint32_t kWaitPerBurst = 12u;
    constexpr uint32_t kWaitTotal = kWaitBursts * kWaitPerBurst;

    umx::Topic<uint32_t, 16, umx::Mode::kLossless> c0, c1, c2;
    auto p0 = umx::Advertise(c0), p1 = umx::Advertise(c1), p2 = umx::Advertise(c2);
    auto s0 = umx::Subscribe(c0, umx::Start::kOldest);
    auto s1 = umx::Subscribe(c1, umx::Start::kOldest);
    auto s2 = umx::Subscribe(c2, umx::Start::kOldest);

    std::atomic<uint32_t> rx_cnt{0u};
    std::atomic<uint64_t> rx_sum{0u};
    std::thread consumer([&]() {
      umx_waitset_t ws = UMX_WAITSET_INIT;
      ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
      umx_poll_item_t items[3] = {
        UMX_POLL_ITEM(s0.native_handle()),
        UMX_POLL_ITEM(s1.native_handle()),
        UMX_POLL_ITEM(s2.native_handle())
      };
      umx::Subscriber<uint32_t> *subs[3] = { &s0, &s1, &s2 };
      while (rx_cnt.load(std::memory_order_acquire) < kWaitTotal) {
        size_t ready = 0u;
        ASSERT_EQ(umx_wait_any(&ws, items, 3u, UMX_MS(2000), &ready), UMX_OK);
        ASSERT_GE(ready, 1u);
        for (int idx = 0; idx < 3; ++idx) {
          uint32_t v = 0u;
          while (subs[idx]->TryRecv(&v) == umx::Err::kOk) {
            rx_sum.fetch_add(v, std::memory_order_relaxed);
            rx_cnt.fetch_add(1u, std::memory_order_acq_rel);
          }
        }
      }
      ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
    });

    uint32_t seq = 0u;
    for (uint32_t b = 0u; b < kWaitBursts; ++b) {
      for (uint32_t k = 0u; k < kWaitPerBurst; ++k) {
        ++seq;
        uint32_t ch = seq % 3u;
        if (ch == 0u) ASSERT_EQ(p0.Publish(seq), umx::Err::kOk);
        else if (ch == 1u) ASSERT_EQ(p1.Publish(seq), umx::Err::kOk);
        else ASSERT_EQ(p2.Publish(seq), umx::Err::kOk);
      }
      auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(3);
      while (rx_cnt.load(std::memory_order_acquire) < seq &&
             std::chrono::steady_clock::now() < dl) {
        std::this_thread::yield();
      }
      ASSERT_EQ(rx_cnt.load(std::memory_order_acquire), seq);
      std::this_thread::sleep_for(std::chrono::milliseconds(4));
    }
    consumer.join();
    ASSERT_EQ(rx_cnt.load(std::memory_order_acquire), kWaitTotal);
    ASSERT_EQ(rx_sum.load(std::memory_order_relaxed),
              static_cast<uint64_t>(kWaitTotal) * (kWaitTotal + 1u) / 2u);
  }
}

TEST(LostWakeupAndDeadlockTest, MultiWriterOutOfOrderLoanPauseCommitCancelAndCompetingNoLostWakeup) {
  /* Part 1A: UMX_LOSSLESS fixed Topic out-of-order Loan pause -> commit/cancel wakes blocked reader */
  for (int round = 0; round < 3; ++round) {
    for (bool w1_commits : {true, false}) {
      umx::Topic<uint32_t, 4, umx::Mode::kLossless> lq;
      auto p1 = umx::Advertise(lq);
      auto p2 = umx::Advertise(lq);
      auto sub = umx::Subscribe(lq, umx::Start::kOldest);

      umx::Loan<uint32_t> l0;
      ASSERT_EQ(p1.Loan(&l0), umx::Err::kOk);      /* Slot 0 held FREE */
      ASSERT_EQ(p2.Publish(222u), umx::Err::kOk);  /* Slot 1 committed */

      const size_t expected_cnt = w1_commits ? 2u : 1u;
      std::vector<uint32_t> got;
      std::atomic<bool> done{false};
      std::thread reader([&]() {
        while (got.size() < expected_cnt) {
          uint32_t v = 0u;
          ASSERT_EQ(sub.Recv(&v, UMX_WAIT_FOREVER), umx::Err::kOk);
          got.push_back(v);
        }
        done.store(true, std::memory_order_release);
      });

      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      ASSERT_FALSE(done.load(std::memory_order_acquire));

      if (w1_commits) {
        *l0 = 111u;
        ASSERT_EQ(l0.Send(), umx::Err::kOk);
      } else {
        l0.Cancel();
      }
      reader.join();
      ASSERT_TRUE(done.load(std::memory_order_acquire));
      if (w1_commits) {
        ASSERT_EQ(got, (std::vector<uint32_t>{111u, 222u}));
      } else {
        ASSERT_EQ(got, (std::vector<uint32_t>{222u}));
      }
    }
  }

  /* Part 1B: UMX_LOSSLESS BytesTopic out-of-order Loan pause -> Send(0) shrink or Cancel wakes reader */
  for (bool shrink_zero : {true, false}) {
    umx::BytesTopic<64, umx::Mode::kLossless> bq;
    auto p1 = umx::Advertise(bq);
    auto p2 = umx::Advertise(bq);
    auto sub = umx::Subscribe(bq, umx::Start::kOldest);

    umx::BytesLoan l0;
    ASSERT_EQ(p1.Loan(16u, &l0), umx::Err::kOk);
    ASSERT_EQ(p2.Publish("slot1", 5u), umx::Err::kOk);

    std::atomic<bool> done{false};
    std::vector<uint32_t> lens;
    std::thread reader([&]() {
      const size_t want = shrink_zero ? 2u : 1u;
      uint8_t buf[64] = {};
      while (lens.size() < want) {
        uint32_t rlen = 99u;
        ASSERT_EQ(sub.Recv(buf, sizeof(buf), &rlen, UMX_WAIT_FOREVER), umx::Err::kOk);
        lens.push_back(rlen);
        if (rlen == 5u) {
          ASSERT_EQ(std::memcmp(buf, "slot1", 5u), 0);
        }
      }
      done.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_FALSE(done.load(std::memory_order_acquire));
    if (shrink_zero) {
      ASSERT_EQ(l0.Send(0u), umx::Err::kOk);
    } else {
      l0.Cancel();
    }
    reader.join();
    ASSERT_TRUE(done.load(std::memory_order_acquire));
    if (shrink_zero) {
      ASSERT_EQ(lens, (std::vector<uint32_t>{0u, 5u}));
    } else {
      ASSERT_EQ(lens, (std::vector<uint32_t>{5u}));
    }
  }

  /* Part 2A: UMX_COMPETING 2 parked workers + out-of-order commit zero lost wakeup */
  {
    umx::Topic<uint32_t, 16, umx::Mode::kCompeting> cq;
    auto p1 = umx::Advertise(cq);
    auto p2 = umx::Advertise(cq);
    for (uint32_t round = 0u; round < 15u; ++round) {
      std::atomic<uint32_t> ready{0u};
      std::atomic<uint32_t> got_count{0u};
      std::atomic<uint64_t> got_sum{0u};

      auto worker = [&]() {
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        ready.fetch_add(1u, std::memory_order_release);
        uint32_t val = 0u;
        ASSERT_EQ(sub.Recv(&val, UMX_WAIT_FOREVER), umx::Err::kOk);
        got_sum.fetch_add(val, std::memory_order_relaxed);
        got_count.fetch_add(1u, std::memory_order_acq_rel);
      };

      std::thread w1(worker);
      std::thread w2(worker);
      while (ready.load(std::memory_order_acquire) < 2u) {
        std::this_thread::yield();
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(3));

      umx::Loan<uint32_t> l0;
      ASSERT_EQ(p1.Loan(&l0), umx::Err::kOk);
      ASSERT_EQ(p2.Publish(round * 2u + 2u), umx::Err::kOk);
      std::this_thread::sleep_for(std::chrono::milliseconds(2));

      *l0 = round * 2u + 1u;
      ASSERT_EQ(l0.Send(), umx::Err::kOk);

      w1.join();
      w2.join();
      ASSERT_EQ(got_count.load(std::memory_order_acquire), 2u);
      ASSERT_EQ(got_sum.load(std::memory_order_relaxed),
                static_cast<uint64_t>(round * 4u + 3u));
    }
  }

  /* Part 2B: UMX_COMPETING 2 parked workers + out-of-order cancel unblocks both workers */
  {
    umx::Topic<uint32_t, 16, umx::Mode::kCompeting> cq;
    auto p1 = umx::Advertise(cq);
    auto p2 = umx::Advertise(cq);
    for (uint32_t round = 0u; round < 10u; ++round) {
      std::atomic<uint32_t> ready{0u};
      std::atomic<uint32_t> got_count{0u};
      std::atomic<uint64_t> got_sum{0u};

      auto worker = [&]() {
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        ready.fetch_add(1u, std::memory_order_release);
        uint32_t val = 0u;
        ASSERT_EQ(sub.Recv(&val, UMX_WAIT_FOREVER), umx::Err::kOk);
        got_sum.fetch_add(val, std::memory_order_relaxed);
        got_count.fetch_add(1u, std::memory_order_acq_rel);
      };

      std::thread w1(worker);
      std::thread w2(worker);
      while (ready.load(std::memory_order_acquire) < 2u) {
        std::this_thread::yield();
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(3));

      umx::Loan<uint32_t> l0;
      ASSERT_EQ(p1.Loan(&l0), umx::Err::kOk);
      ASSERT_EQ(p2.Publish(100u + round), umx::Err::kOk);
      ASSERT_EQ(p2.Publish(200u + round), umx::Err::kOk);
      std::this_thread::sleep_for(std::chrono::milliseconds(2));

      l0.Cancel();

      w1.join();
      w2.join();
      ASSERT_EQ(got_count.load(std::memory_order_acquire), 2u);
      ASSERT_EQ(got_sum.load(std::memory_order_relaxed),
                static_cast<uint64_t>(300u + 2u * round));
    }
  }
}

TEST(LostWakeupAndDeadlockTest, FastPathZeroWaitersHeadMutationWhenIdleOrDisarmed) {
  /* 1. 2000 publishes with 0 waiters leave waiters_head == 0 across all 5 engine types */
  {
    umx::Topic<uint32_t, 1> st_pp;
    auto pub = umx::Advertise(st_pp);
    auto *ram = static_cast<umx_state_pp_ram_t *>(st_pp.raw()->ram);
    for (uint32_t i = 0u; i < 2000u; ++i) ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    ASSERT_EQ(ram->waiters_head.load(std::memory_order_acquire), 0u);
  }
  {
    umx::Topic<std::string, 1> st_obj;
    auto pub = umx::Advertise(st_obj);
    auto *ram = static_cast<umx_state_obj_ram_t *>(st_obj.raw()->ram);
    for (uint32_t i = 0u; i < 2000u; ++i) ASSERT_EQ(pub.Emplace("fast"), umx::Err::kOk);
    ASSERT_EQ(ram->waiters_head.load(std::memory_order_acquire), 0u);
  }
  {
    umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> ovw;
    auto pub = umx::Advertise(ovw);
    auto *ram = static_cast<umx_queue_ovw_ram_t *>(ovw.raw()->ram);
    for (uint32_t i = 0u; i < 2000u; ++i) ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    ASSERT_EQ(ram->base.waiters_head.load(std::memory_order_acquire), 0u);
  }
  {
    umx::Topic<uint32_t, 8, umx::Mode::kLossless> lq;
    auto pub = umx::Advertise(lq);
    auto sub = umx::Subscribe(lq, umx::Start::kOldest);
    auto *ram = static_cast<umx_queue_ram_t *>(lq.raw()->ram);
    for (uint32_t i = 0u; i < 2000u; ++i) {
      ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
      uint32_t out = 0u;
      ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    }
    ASSERT_EQ(ram->waiters_head.load(std::memory_order_acquire), 0u);
  }
  {
    umx::BytesTopic<128, umx::Mode::kOverwrite> bq;
    auto pub = umx::Advertise(bq);
    auto *ram = static_cast<umx_queue_ovw_ram_t *>(bq.raw()->ram);
    const uint32_t val = 0xAA55u;
    for (uint32_t i = 0u; i < 2000u; ++i) ASSERT_EQ(pub.Publish(&val, sizeof(val)), umx::Err::kOk);
    ASSERT_EQ(ram->base.waiters_head.load(std::memory_order_acquire), 0u);
  }

  /* 2. Edge-triggered waker disarms armed bit and returns to lockless fast path */
  umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> q;
  auto pub = umx::Advertise(q);
  auto sub = umx::Subscribe(q, umx::Start::kOldest);
  auto *qram = static_cast<umx_queue_ovw_ram_t *>(q.raw()->ram);

  std::atomic<uint32_t> hits{0u};
  auto cb = [](void *ctx) {
    static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(1u, std::memory_order_acq_rel);
  };
  umx_waker_reg_t reg = UMX_WAKER_REG_INIT;
  ASSERT_EQ(umx_attach_waker(sub.native_handle(), cb, &hits, &reg), UMX_OK);
  ASSERT_NE(qram->base.waiters_head.load(std::memory_order_acquire) & uintptr_t{1u}, 0u);

  ASSERT_EQ(pub.Publish(1u), umx::Err::kOk);
  ASSERT_EQ(hits.load(std::memory_order_acquire), 1u);
  ASSERT_EQ(qram->base.waiters_head.load(std::memory_order_acquire) & uintptr_t{1u}, 0u);

  for (uint32_t i = 0u; i < 500u; ++i) ASSERT_EQ(pub.Publish(i + 2u), umx::Err::kOk);
  ASSERT_EQ(hits.load(std::memory_order_acquire), 1u);
  ASSERT_EQ(qram->base.waiters_head.load(std::memory_order_acquire) & uintptr_t{1u}, 0u);

  ASSERT_EQ(umx_rearm_waker(&reg), UMX_OK);
  ASSERT_NE(qram->base.waiters_head.load(std::memory_order_acquire) & uintptr_t{1u}, 0u);
  ASSERT_EQ(pub.Publish(999u), umx::Err::kOk);
  ASSERT_EQ(hits.load(std::memory_order_acquire), 2u);
  ASSERT_EQ(umx_detach_waker(&reg), UMX_OK);
  ASSERT_EQ(qram->base.waiters_head.load(std::memory_order_acquire), 0u);
}

TEST(LostWakeupAndDeadlockTest, ExtremeTimeoutsInt32MaxNoOverflowAndNegativeInvalidFastReturn) {
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> lq;
  auto pub = umx::Advertise(lq);
  auto sub = umx::Subscribe(lq, umx::Start::kOldest);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  umx_poll_item_t items[1] = { UMX_POLL_ITEM(sub.native_handle()) };

  /* Negative invalid timeouts fail fast without blocking */
  uint32_t out = 0u;
  size_t ready = 99u;
  auto t0 = std::chrono::steady_clock::now();
  ASSERT_EQ(umx_wait(sub.native_handle(), -2), UMX_ERR_INVALID);
  ASSERT_EQ(umx_wait(sub.native_handle(), INT32_MIN), UMX_ERR_INVALID);
  ASSERT_EQ(umx_recv(const_cast<umx_sub_t *>(sub.native_handle()), &out, sizeof(out), nullptr, -2),
            UMX_ERR_INVALID);
  ASSERT_EQ(umx_recv(const_cast<umx_sub_t *>(sub.native_handle()), &out, sizeof(out), nullptr, INT32_MIN),
            UMX_ERR_INVALID);
  ASSERT_EQ(umx_wait_any(&ws, items, 1u, -2, &ready), UMX_ERR_INVALID);
  ASSERT_EQ(umx_wait_any(&ws, items, 1u, INT32_MIN, &ready), UMX_ERR_INVALID);

  /* Zero timeout returns immediately */
  ASSERT_EQ(umx_wait(sub.native_handle(), UMX_NO_WAIT), UMX_ERR_TIMEOUT);
  ASSERT_EQ(umx_recv(const_cast<umx_sub_t *>(sub.native_handle()), &out, sizeof(out), nullptr, UMX_NO_WAIT),
            UMX_ERR_EMPTY);
  ASSERT_EQ(umx_wait_any(&ws, items, 1u, UMX_NO_WAIT, &ready), UMX_ERR_TIMEOUT);
  auto fast_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - t0).count();
  ASSERT_LT(fast_ms, 50);

  /* INT32_MAX (~24.8 days) computes deadline without timespec overflow and wakes cleanly */
  {
    std::thread p([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
      ASSERT_EQ(pub.Publish(11u), umx::Err::kOk);
    });
    ASSERT_EQ(umx_wait(sub.native_handle(), INT32_MAX), UMX_OK);
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out, 11u);
    p.join();
  }
  {
    std::thread p([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
      ASSERT_EQ(pub.Publish(22u), umx::Err::kOk);
    });
    ASSERT_EQ(sub.Recv(&out, INT32_MAX), umx::Err::kOk);
    ASSERT_EQ(out, 22u);
    p.join();
  }
  {
    std::thread p([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
      ASSERT_EQ(pub.Publish(33u), umx::Err::kOk);
    });
    ready = 0u;
    ASSERT_EQ(umx_wait_any(&ws, items, 1u, INT32_MAX, &ready), UMX_OK);
    ASSERT_EQ(ready, 1u);
    ASSERT_TRUE(items[0].ready);
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out, 33u);
    p.join();
  }

  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
}

TEST(LostWakeupAndDeadlockTest, MultiLockStripeHierarchyChurnEvictReclaimAndWaitAnyNoDeadlock) {
  umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> ovw;
  umx::Topic<uint32_t, 8, umx::Mode::kLossless> lq;
  umx::Topic<uint32_t, 8, umx::Mode::kCompeting> cq;

  std::atomic<bool> stop{false};
  std::atomic<uint64_t> total_rx{0u};
  std::atomic<uint32_t> waker_hits{0u};

  auto cb = [](void *ctx) {
    static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(1u, std::memory_order_acq_rel);
  };

  std::vector<std::thread> threads;
  /* 2 continuous producers across ovw, lq, cq */
  for (uint32_t p = 0u; p < 2u; ++p) {
    threads.emplace_back([&, p]() {
      auto po = umx::Advertise(ovw);
      auto pl = umx::Advertise(lq);
      auto pc = umx::Advertise(cq);
      uint32_t seq = (p + 1u) * 100000u;
      while (!stop.load(std::memory_order_acquire)) {
        ++seq;
        umx::Err oe = po.Publish(seq);
        ASSERT_TRUE(oe == umx::Err::kOk || oe == umx::Err::kBusy);
        (void)pl.Publish(seq);
        (void)pc.Publish(seq);
      }
    });
  }

  /* 2 subscriber churners (open, relocate, Wait, read, close) on ovw & lq */
  for (int c = 0; c < 2; ++c) {
    threads.emplace_back([&]() {
      uint32_t val = 0u;
      while (!stop.load(std::memory_order_acquire)) {
        auto so = umx::Subscribe(ovw, umx::Start::kOldest);
        auto so2 = std::move(so);
        (void)so2.Wait(2);
        if (so2.TryRecv(&val) == umx::Err::kOk) {
          total_rx.fetch_add(1u, std::memory_order_relaxed);
        }

        auto sl = umx::Subscribe(lq, umx::Start::kOldest);
        auto sl2 = std::move(sl);
        (void)sl2.Wait(2);
        while (sl2.TryRecv(&val) == umx::Err::kOk) {
          total_rx.fetch_add(1u, std::memory_order_relaxed);
        }
      }
    });
  }

  /* 2 umx_wait_any multiplexers across all 3 topics */
  for (int m = 0; m < 2; ++m) {
    threads.emplace_back([&]() {
      auto so = umx::Subscribe(ovw, umx::Start::kOldest);
      auto sl = umx::Subscribe(lq, umx::Start::kOldest);
      auto sc = umx::Subscribe(cq, umx::Start::kOldest);
      umx_waitset_t ws = UMX_WAITSET_INIT;
      ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
      umx_poll_item_t items[3] = {
        UMX_POLL_ITEM(so.native_handle()),
        UMX_POLL_ITEM(sl.native_handle()),
        UMX_POLL_ITEM(sc.native_handle())
      };
      uint32_t val = 0u;
      while (!stop.load(std::memory_order_acquire)) {
        size_t ready = 0u;
        umx_err_t wrc = umx_wait_any(&ws, items, 3u, UMX_MS(5), &ready);
        ASSERT_TRUE(wrc == UMX_OK || wrc == UMX_ERR_TIMEOUT);
        while (so.TryRecv(&val) == umx::Err::kOk) total_rx.fetch_add(1u, std::memory_order_relaxed);
        while (sl.TryRecv(&val) == umx::Err::kOk) total_rx.fetch_add(1u, std::memory_order_relaxed);
        while (sc.TryRecv(&val) == umx::Err::kOk) total_rx.fetch_add(1u, std::memory_order_relaxed);
      }
      ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
    });
  }

  /* 1 waker churner rapidly attach/rearm/detach cycling all 3 topics */
  threads.emplace_back([&]() {
    auto so = umx::Subscribe(ovw, umx::Start::kTail);
    auto sl = umx::Subscribe(lq, umx::Start::kTail);
    auto sc = umx::Subscribe(cq, umx::Start::kOldest);
    const umx_sub_t *subs[3] = { so.native_handle(), sl.native_handle(), sc.native_handle() };
    umx_waker_reg_t reg = UMX_WAKER_REG_INIT;
    size_t idx = 0u;
    while (!stop.load(std::memory_order_acquire)) {
      ASSERT_EQ(umx_attach_waker(subs[idx % 3u], cb, &waker_hits, &reg), UMX_OK);
      (void)umx_rearm_waker(&reg);
      ASSERT_EQ(umx_detach_waker(&reg), UMX_OK);
      ++idx;
    }
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  stop.store(true, std::memory_order_release);
  for (auto &th : threads) th.join();
  ASSERT_GT(total_rx.load(std::memory_order_relaxed), 0u);
}

TEST(LostWakeupAndDeadlockTest, CompetingRecvFailureRelaysWakeupToPeerWaiter) {
  /* Part 1: BytesTopic<64, kCompeting> umx_recv UMX_ERR_SIZE relays wakeup to peer waiter */
  umx::BytesTopic<64, umx::Mode::kCompeting> cq;
  auto pub = umx::Advertise(cq);

  for (uint32_t round = 0u; round < 20u; ++round) {
    std::atomic<uint32_t> ready{0u};
    std::atomic<bool>     peer_got{false};
    std::atomic<bool>     small_hit_size{false};
    bool small_first = ((round & 1u) == 0u);

    auto run_small = [&]() {
      auto sub = umx::Subscribe(cq, umx::Start::kOldest);
      ready.fetch_add(1u, std::memory_order_acq_rel);
      uint8_t tiny[4] = {};
      uint32_t needed = 0u;
      umx::Err rc = sub.Recv(tiny, sizeof(tiny), &needed, UMX_MS(200));
      if (rc == umx::Err::kSize) {
        ASSERT_EQ(needed, 16u);
        small_hit_size.store(true, std::memory_order_release);
      } else {
        ASSERT_EQ(rc, umx::Err::kTimeout);
      }
    };

    auto run_peer = [&]() {
      auto sub = umx::Subscribe(cq, umx::Start::kOldest);
      ready.fetch_add(1u, std::memory_order_acq_rel);
      uint8_t big[32] = {};
      uint32_t rlen = 0u;
      ASSERT_EQ(sub.Recv(big, sizeof(big), &rlen, UMX_MS(2000)), umx::Err::kOk);
      ASSERT_EQ(rlen, 16u);
      uint32_t seq = 0u;
      std::memcpy(&seq, big, sizeof(seq));
      ASSERT_EQ(seq, round + 1u);
      peer_got.store(true, std::memory_order_release);
    };

    std::thread t1, t2;
    if (small_first) {
      t1 = std::thread(run_small);
      while (ready.load(std::memory_order_acquire) < 1u) std::this_thread::yield();
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
      t2 = std::thread(run_peer);
    } else {
      t1 = std::thread(run_peer);
      while (ready.load(std::memory_order_acquire) < 1u) std::this_thread::yield();
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
      t2 = std::thread(run_small);
    }
    while (ready.load(std::memory_order_acquire) < 2u) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(3));

    uint8_t payload[16] = {};
    uint32_t seq = round + 1u;
    std::memcpy(payload, &seq, sizeof(seq));
    ASSERT_EQ(pub.Publish(payload, sizeof(payload)), umx::Err::kOk);

    /* Ensure the peer ALWAYS receives the frame, then wake any still-waiting tiny worker with a 4B stop frame */
    auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!peer_got.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
      std::this_thread::yield();
    }
    ASSERT_TRUE(peer_got.load(std::memory_order_acquire));
    if (!small_hit_size.load(std::memory_order_acquire)) {
      /* If peer woke first, tiny worker will time out cleanly or get woken by a 16B sentinel */
      ASSERT_EQ(pub.Publish(payload, sizeof(payload)), umx::Err::kOk);
    }
    t1.join();
    t2.join();

    /* Drain any residual sentinel frame before next round */
    auto drain = umx::Subscribe(cq, umx::Start::kOldest);
    uint8_t tmp[32] = {};
    uint32_t tmp_len = 0u;
    while (drain.TryRecv(tmp, sizeof(tmp), &tmp_len) == umx::Err::kOk) {
    }
  }
}

TEST(LostWakeupAndDeadlockTest, ContinuousSpuriousWakeupHonorsTotalTimeoutBudget) {
  /* Part 1: Repeated Loan+Cancel spurious wakeups on LOSSLESS must still honor timeout_ms on Wait & umx_wait_any */
  {
    umx::BytesTopic<64, umx::Mode::kLossless> bq;
    auto sub = umx::Subscribe(bq, umx::Start::kOldest);
    std::atomic<bool> stop{false};

    std::thread cancel_storm([&]() {
      auto pub = umx::Advertise(bq);
      while (!stop.load(std::memory_order_acquire)) {
        umx::BytesLoan l;
        if (pub.Loan(12u, &l) == umx::Err::kOk) {
          l.Cancel();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    });

    auto t0 = std::chrono::steady_clock::now();
    ASSERT_EQ(sub.Wait(UMX_MS(35)), umx::Err::kTimeout);
    auto w_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    ASSERT_GE(w_ms, 25);
    ASSERT_LT(w_ms, 500);

    umx_waitset_t ws = UMX_WAITSET_INIT;
    ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
    umx_poll_item_t items[1] = { UMX_POLL_ITEM(sub.native_handle()) };
    size_t ready = 99u;
    auto t1 = std::chrono::steady_clock::now();
    ASSERT_EQ(umx_wait_any(&ws, items, 1u, UMX_MS(35), &ready), UMX_ERR_TIMEOUT);
    auto p_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t1).count();
    ASSERT_EQ(ready, 0u);
    ASSERT_FALSE(items[0].ready);
    ASSERT_GE(p_ms, 25);
    ASSERT_LT(p_ms, 500);
    ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);

    stop.store(true, std::memory_order_release);
    cancel_storm.join();
  }

  /* Part 2: COMPETING rapid steal storm honors bounded total timeout in umx_recv & umx_recv_copy_internal */
  {
    umx::Topic<uint32_t, 8, umx::Mode::kCompeting> cq;
    auto waiter_sub = umx::Subscribe(cq, umx::Start::kOldest);
    std::atomic<bool> stop{false};

    std::thread churner([&]() {
      auto pub = umx::Advertise(cq);
      auto thief = umx::Subscribe(cq, umx::Start::kOldest);
      uint32_t seq = 1u, tmp = 0u;
      while (!stop.load(std::memory_order_acquire)) {
        (void)pub.Publish(seq++);
        (void)thief.TryRecv(&tmp);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    });

    auto t0 = std::chrono::steady_clock::now();
    uint32_t out = 0u;
    umx::Err rc = waiter_sub.Recv(&out, UMX_MS(40));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kTimeout);
    ASSERT_LT(elapsed, 500);

    stop.store(true, std::memory_order_release);
    churner.join();
  }

  /* Part 3: Non-POD COMPETING umx_recv_copy_internal bounded timeout under rapid publish+steal */
  {
    umx::Topic<std::string, 8, umx::Mode::kCompeting> nq;
    auto waiter_sub = umx::Subscribe(nq, umx::Start::kOldest);
    std::atomic<bool> stop{false};

    std::thread churner([&]() {
      auto pub = umx::Advertise(nq);
      auto thief = umx::Subscribe(nq, umx::Start::kOldest);
      std::string tmp;
      uint32_t seq = 1u;
      while (!stop.load(std::memory_order_acquire)) {
        (void)pub.Emplace("s_" + std::to_string(seq++));
        (void)thief.TryRecv(&tmp);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    });

    auto t0 = std::chrono::steady_clock::now();
    std::string out;
    umx::Err rc = waiter_sub.Recv(&out, UMX_MS(40));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kTimeout);
    ASSERT_LT(elapsed, 500);

    stop.store(true, std::memory_order_release);
    churner.join();
  }
}

}  // namespace

