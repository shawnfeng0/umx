#include <umx/topic.hpp>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#include <pthread.h>
#include <signal.h>

namespace {
static std::atomic<int> g_poll_sigusr1_hits{0};
static_assert(std::atomic<int>::is_always_lock_free,
              "g_poll_sigusr1_hits must be lock-free for async-signal safety");

extern "C" void PollSigusr1Handler(int) {
  g_poll_sigusr1_hits.fetch_add(1, std::memory_order_relaxed);
}

struct ScopedPollSigusr1Action {
  struct sigaction old_sa{};
  bool installed{false};

  ScopedPollSigusr1Action() noexcept {
    struct sigaction sa{};
    sa.sa_handler = &PollSigusr1Handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; /* Do NOT set SA_RESTART */
    if (sigaction(SIGUSR1, &sa, &old_sa) == 0) {
      installed = true;
    }
  }
  ~ScopedPollSigusr1Action() noexcept {
    if (installed) {
      (void)sigaction(SIGUSR1, &old_sa, nullptr);
    }
  }
};
}  // namespace
#endif

TEST(UmxPollTest, InvalidArgsAndIdempotentDestroy) {
  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_destroy(nullptr), UMX_OK);
  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  ASSERT_EQ(umx_waitset_init(nullptr), UMX_ERR_INVALID);

  UMX_TOPIC_STORAGE(uint32_t, 4) st;
  const umx_topic_t *t = UMX_TOPIC_INIT(&st, UMX_OVERWRITE);
  ASSERT_NE(t, nullptr);
  umx_sub_t sub = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_sub(t, UMX_START_OLDEST, &sub), UMX_OK);

  umx_poll_item_t items[1] = { UMX_POLL_ITEM(&sub) };
  size_t ready = 99u;
  ASSERT_EQ(umx_wait_any(&ws, items, 1u, UMX_NO_WAIT, &ready), UMX_ERR_INVALID);
  ASSERT_EQ(ready, 0u);
  ASSERT_EQ(umx_wait_any(nullptr, nullptr, 1u, UMX_NO_WAIT, &ready), UMX_ERR_INVALID);
  ASSERT_EQ(umx_wait_any(nullptr, items, 0u, UMX_NO_WAIT, &ready), UMX_ERR_INVALID);
  ASSERT_EQ(umx_wait_any(nullptr, items, 1u, -2, &ready), UMX_ERR_INVALID);

  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  ASSERT_EQ(umx_wait_any(&ws, items, 1u, UMX_NO_WAIT, &ready), UMX_ERR_TIMEOUT);
  ASSERT_EQ(ready, 0u);
  ASSERT_FALSE(items[0].ready);

  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  ASSERT_EQ(umx_close_sub(&sub), UMX_OK);
}

TEST(UmxPollTest, OneShotNullWaitsetAndTimeoutZeroSkipsAttach) {
  UMX_TOPIC_STORAGE(uint32_t, 4) st;
  const umx_topic_t *t = UMX_TOPIC_INIT(&st, UMX_OVERWRITE);
  ASSERT_NE(t, nullptr);

  umx_pub_t pub = UMX_PUB_INIT;
  umx_sub_t sub = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(t, &pub), UMX_OK);
  ASSERT_EQ(umx_open_sub(t, UMX_START_OLDEST, &sub), UMX_OK);

  umx_poll_item_t items[1] = { UMX_POLL_ITEM(&sub) };
  size_t ready = 99u;
  ASSERT_EQ(umx_wait_any(nullptr, items, 1u, UMX_NO_WAIT, &ready), UMX_ERR_TIMEOUT);
  ASSERT_EQ(ready, 0u);
  ASSERT_EQ(items[0]._reg.attached, 0u);

  std::thread producer([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    uint32_t v = 77u;
    ASSERT_EQ(umx_publish(&pub, &v, sizeof(v)), UMX_OK);
  });

  ASSERT_EQ(umx_wait_any(nullptr, items, 1u, UMX_MS(1000), &ready), UMX_OK);
  ASSERT_EQ(ready, 1u);
  ASSERT_TRUE(items[0].ready);
  uint32_t got = 0u;
  ASSERT_EQ(umx_try_recv(&sub, &got, sizeof(got), nullptr), UMX_OK);
  ASSERT_EQ(got, 77u);
  producer.join();

  ASSERT_EQ(umx_close_sub(&sub), UMX_OK);
  ASSERT_EQ(umx_close_pub(&pub), UMX_OK);
}

TEST(UmxPollTest, MultiReadyAndRoundRobinCursor) {
  UMX_TOPIC_STORAGE(uint32_t, 4) st0, st1, st2;
  const umx_topic_t *t0 = UMX_TOPIC_INIT(&st0, UMX_LOSSLESS);
  const umx_topic_t *t1 = UMX_TOPIC_INIT(&st1, UMX_LOSSLESS);
  const umx_topic_t *t2 = UMX_TOPIC_INIT(&st2, UMX_LOSSLESS);
  ASSERT_NE(t0, nullptr);
  ASSERT_NE(t1, nullptr);
  ASSERT_NE(t2, nullptr);

  umx_pub_t p0 = UMX_PUB_INIT, p1 = UMX_PUB_INIT, p2 = UMX_PUB_INIT;
  umx_sub_t s0 = UMX_SUB_INIT, s1 = UMX_SUB_INIT, s2 = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(t0, &p0), UMX_OK);
  ASSERT_EQ(umx_open_pub(t1, &p1), UMX_OK);
  ASSERT_EQ(umx_open_pub(t2, &p2), UMX_OK);
  ASSERT_EQ(umx_open_sub(t0, UMX_START_OLDEST, &s0), UMX_OK);
  ASSERT_EQ(umx_open_sub(t1, UMX_START_OLDEST, &s1), UMX_OK);
  ASSERT_EQ(umx_open_sub(t2, UMX_START_OLDEST, &s2), UMX_OK);

  uint32_t v = 1u;
  ASSERT_EQ(umx_publish(&p0, &v, sizeof(v)), UMX_OK);
  ASSERT_EQ(umx_publish(&p1, &v, sizeof(v)), UMX_OK);
  ASSERT_EQ(umx_publish(&p2, &v, sizeof(v)), UMX_OK);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  umx_poll_item_t items[3] = { UMX_POLL_ITEM(&s0), UMX_POLL_ITEM(&s1), UMX_POLL_ITEM(&s2) };

  size_t ready = 0u;
  ASSERT_EQ(umx_wait_any(&ws, items, 3u, UMX_NO_WAIT, &ready), UMX_OK);
  ASSERT_EQ(ready, 3u);
  ASSERT_TRUE(items[0].ready && items[1].ready && items[2].ready);
  ASSERT_EQ(ws.cursor, 1u);

  /* Consume only item 0 while 1 & 2 stay ready; cursor starts at 1, first_ready = 1 -> next cursor = 2 */
  uint32_t out = 0u;
  ASSERT_EQ(umx_try_recv(&s0, &out, sizeof(out), nullptr), UMX_OK);
  ASSERT_EQ(umx_wait_any(&ws, items, 3u, UMX_NO_WAIT, &ready), UMX_OK);
  ASSERT_EQ(ready, 2u);
  ASSERT_FALSE(items[0].ready);
  ASSERT_TRUE(items[1].ready);
  ASSERT_TRUE(items[2].ready);
  ASSERT_EQ(ws.cursor, 2u);

  /* Drain remaining and test blocking wait with timeout */
  ASSERT_EQ(umx_try_recv(&s1, &out, sizeof(out), nullptr), UMX_OK);
  ASSERT_EQ(umx_try_recv(&s2, &out, sizeof(out), nullptr), UMX_OK);
  ASSERT_EQ(umx_wait_any(&ws, items, 3u, UMX_MS(20), &ready), UMX_ERR_TIMEOUT);
  ASSERT_EQ(ready, 0u);

  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  ASSERT_EQ(umx_close_sub(&s0), UMX_OK);
  ASSERT_EQ(umx_close_sub(&s1), UMX_OK);
  ASSERT_EQ(umx_close_sub(&s2), UMX_OK);
  ASSERT_EQ(umx_close_pub(&p0), UMX_OK);
  ASSERT_EQ(umx_close_pub(&p1), UMX_OK);
  ASSERT_EQ(umx_close_pub(&p2), UMX_OK);
}

TEST(UmxPollTest, PartialAttachFailureRollsBackCleanly) {
  UMX_TOPIC_STORAGE(uint32_t, 4) st;
  const umx_topic_t *t = UMX_TOPIC_INIT(&st, UMX_OVERWRITE);
  ASSERT_NE(t, nullptr);

  umx_pub_t pub = UMX_PUB_INIT;
  umx_sub_t valid_sub = UMX_SUB_INIT;
  umx_sub_t invalid_sub = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(t, &pub), UMX_OK);
  ASSERT_EQ(umx_open_sub(t, UMX_START_OLDEST, &valid_sub), UMX_OK);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  umx_poll_item_t items[2] = { UMX_POLL_ITEM(&valid_sub), UMX_POLL_ITEM(&invalid_sub) };

  size_t ready = 99u;
  ASSERT_EQ(umx_wait_any(&ws, items, 2u, UMX_MS(100), &ready), UMX_ERR_INVALID);
  ASSERT_EQ(ready, 0u);
  ASSERT_EQ(items[0]._reg.attached, 0u);
  ASSERT_EQ(items[1]._reg.attached, 0u);

  /* Ensure waiters_head on t has no dangling node from items[0] after return */
  uint32_t v = 42u;
  ASSERT_EQ(umx_publish(&pub, &v, sizeof(v)), UMX_OK);
  ASSERT_EQ(umx_try_recv(&valid_sub, &v, sizeof(v), nullptr), UMX_OK);

  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  ASSERT_EQ(umx_close_sub(&valid_sub), UMX_OK);
  ASSERT_EQ(umx_close_pub(&pub), UMX_OK);
}

TEST(UmxPollTest, CompetingWakeupRelayBetweenWaitAnyWaiters) {
  UMX_TOPIC_STORAGE(uint32_t, 8) st;
  const umx_topic_t *t = UMX_TOPIC_INIT(&st, UMX_COMPETING);
  ASSERT_NE(t, nullptr);

  umx_pub_t pub = UMX_PUB_INIT;
  umx_sub_t s1 = UMX_SUB_INIT, s2 = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(t, &pub), UMX_OK);
  ASSERT_EQ(umx_open_sub(t, UMX_START_OLDEST, &s1), UMX_OK);
  ASSERT_EQ(umx_open_sub(t, UMX_START_OLDEST, &s2), UMX_OK);

  std::atomic<uint32_t> consumed{0u};
  std::atomic<bool> stop{false};

  auto worker = [&](umx_sub_t *sub) {
    umx_waitset_t ws = UMX_WAITSET_INIT;
    ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
    while (!stop.load(std::memory_order_acquire)) {
      uint32_t val = 0u;
      if (umx_try_recv(sub, &val, sizeof(val), nullptr) == UMX_OK) {
        consumed.fetch_add(1u, std::memory_order_acq_rel);
        continue;
      }
      umx_poll_item_t items[1] = { UMX_POLL_ITEM(sub) };
      size_t ready = 0u;
      umx_err_t rc = umx_wait_any(&ws, items, 1u, UMX_MS(50), &ready);
      if (rc == UMX_OK) {
        ASSERT_GE(ready, 1u);
      }
    }
    ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  };

  std::thread w1(worker, &s1);
  std::thread w2(worker, &s2);
  std::this_thread::sleep_for(std::chrono::milliseconds(15));

  constexpr uint32_t kTotal = 64u;
  for (uint32_t i = 1u; i <= kTotal; ++i) {
    while (umx_publish(&pub, &i, sizeof(i)) == UMX_ERR_FULL) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (consumed.load(std::memory_order_acquire) < kTotal &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  stop.store(true, std::memory_order_release);
  w1.join();
  w2.join();

  ASSERT_EQ(consumed.load(std::memory_order_acquire), kTotal);
  ASSERT_EQ(umx_close_sub(&s1), UMX_OK);
  ASSERT_EQ(umx_close_sub(&s2), UMX_OK);
  ASSERT_EQ(umx_close_pub(&pub), UMX_OK);
}

#if defined(__unix__) || defined(__APPLE__)
TEST(UmxPollTest, WaitAnySurvivesPosixSignalEintr) {
  ScopedPollSigusr1Action sig_guard;
  ASSERT_TRUE(sig_guard.installed);

  UMX_TOPIC_STORAGE(uint32_t, 4) st;
  const umx_topic_t *t = UMX_TOPIC_INIT(&st, UMX_LOSSLESS);
  ASSERT_NE(t, nullptr);

  umx_pub_t pub = UMX_PUB_INIT;
  umx_sub_t sub = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(t, &pub), UMX_OK);
  ASSERT_EQ(umx_open_sub(t, UMX_START_OLDEST, &sub), UMX_OK);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  umx_poll_item_t items[1] = { UMX_POLL_ITEM(&sub) };
  pthread_t waiter_tid = pthread_self();

  /* Sub-case A: SIGUSR1 hits during wait_any with no publish -> honors timeout and returns TIMEOUT */
  g_poll_sigusr1_hits.store(0, std::memory_order_relaxed);
  std::thread sig_sender_a([&]() {
    for (int i = 0; i < 3; ++i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
      ASSERT_EQ(pthread_kill(waiter_tid, SIGUSR1), 0);
    }
  });

  size_t ready = 99u;
  auto t0 = std::chrono::steady_clock::now();
  umx_err_t rc = umx_wait_any(&ws, items, 1u, UMX_MS(80), &ready);
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - t0).count();
  sig_sender_a.join();

  ASSERT_EQ(rc, UMX_ERR_TIMEOUT);
  ASSERT_EQ(ready, 0u);
  ASSERT_FALSE(items[0].ready);
  ASSERT_GE(elapsed_ms, 60);
  ASSERT_GE(g_poll_sigusr1_hits.load(std::memory_order_relaxed), 1);

  /* Sub-case B: SIGUSR1 hits during wait_any, followed by publish -> wakes cleanly with UMX_OK */
  g_poll_sigusr1_hits.store(0, std::memory_order_relaxed);
  std::thread sig_sender_b([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ASSERT_EQ(pthread_kill(waiter_tid, SIGUSR1), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    ASSERT_EQ(pthread_kill(waiter_tid, SIGUSR1), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    uint32_t v = 777u;
    ASSERT_EQ(umx_publish(&pub, &v, sizeof(v)), UMX_OK);
  });

  rc = umx_wait_any(&ws, items, 1u, UMX_MS(1000), &ready);
  sig_sender_b.join();

  ASSERT_EQ(rc, UMX_OK);
  ASSERT_EQ(ready, 1u);
  ASSERT_TRUE(items[0].ready);
  ASSERT_GE(g_poll_sigusr1_hits.load(std::memory_order_relaxed), 1);
  uint32_t got = 0u;
  ASSERT_EQ(umx_try_recv(&sub, &got, sizeof(got), nullptr), UMX_OK);
  ASSERT_EQ(got, 777u);

  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  ASSERT_EQ(umx_close_sub(&sub), UMX_OK);
  ASSERT_EQ(umx_close_pub(&pub), UMX_OK);
}
#endif

TEST(UmxPollTest, MixedEnginesMultiWaitSetOverlap40FanInDuplicateSubsAndNullOutReady) {
  /* Part 1: Mixed all 6 engines in one umx_wait_any + out_ready == nullptr */
  {
    umx::Topic<uint32_t, 1>                        st_pp;
    umx::Topic<std::string, 1>                     st_obj;
    umx::Topic<uint32_t, 4, umx::Mode::kOverwrite> q_ovw;
    umx::Topic<uint32_t, 4, umx::Mode::kLossless>  q_loss;
    umx::Topic<uint32_t, 4, umx::Mode::kCompeting> q_comp;
    umx::BytesTopic<64, umx::Mode::kLossless>      q_bytes;

    auto p_pp    = umx::Advertise(st_pp);
    auto p_obj   = umx::Advertise(st_obj);
    auto p_ovw   = umx::Advertise(q_ovw);
    auto p_loss  = umx::Advertise(q_loss);
    auto p_comp  = umx::Advertise(q_comp);
    auto p_bytes = umx::Advertise(q_bytes);

    auto s_pp    = umx::Subscribe(st_pp, umx::Start::kOldest);
    auto s_obj   = umx::Subscribe(st_obj, umx::Start::kOldest);
    auto s_ovw   = umx::Subscribe(q_ovw, umx::Start::kOldest);
    auto s_loss  = umx::Subscribe(q_loss, umx::Start::kOldest);
    auto s_comp  = umx::Subscribe(q_comp, umx::Start::kOldest);
    auto s_bytes = umx::Subscribe(q_bytes, umx::Start::kOldest);

    umx_waitset_t ws = UMX_WAITSET_INIT;
    ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
    umx_poll_item_t items[6] = {
      UMX_POLL_ITEM(s_pp.native_handle()),
      UMX_POLL_ITEM(s_obj.native_handle()),
      UMX_POLL_ITEM(s_ovw.native_handle()),
      UMX_POLL_ITEM(s_loss.native_handle()),
      UMX_POLL_ITEM(s_comp.native_handle()),
      UMX_POLL_ITEM(s_bytes.native_handle())
    };

    std::atomic<int> req_step{-1};
    std::thread producer([&]() {
      for (int k = 0; k < 6; ++k) {
        while (req_step.load(std::memory_order_acquire) != k) {
          std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        switch (k) {
          case 0: ASSERT_EQ(p_pp.Publish(101u), umx::Err::kOk); break;
          case 1: ASSERT_EQ(p_obj.Emplace("obj_ok"), umx::Err::kOk); break;
          case 2: ASSERT_EQ(p_ovw.Publish(202u), umx::Err::kOk); break;
          case 3: ASSERT_EQ(p_loss.Publish(303u), umx::Err::kOk); break;
          case 4: ASSERT_EQ(p_comp.Publish(404u), umx::Err::kOk); break;
          case 5: {
            const char msg[] = "bytes_ok";
            ASSERT_EQ(p_bytes.Publish(msg, sizeof(msg)), umx::Err::kOk);
            break;
          }
          default: break;
        }
      }
    });

    for (int k = 0; k < 6; ++k) {
      req_step.store(k, std::memory_order_release);
      ASSERT_EQ(umx_wait_any(&ws, items, 6u, UMX_MS(2000), nullptr), UMX_OK);
      for (int j = 0; j < 6; ++j) {
        ASSERT_EQ(items[j].ready, j == k);
      }
      switch (k) {
        case 0: {
          uint32_t v = 0u;
          ASSERT_EQ(s_pp.TryRecv(&v), umx::Err::kOk);
          ASSERT_EQ(v, 101u);
          break;
        }
        case 1: {
          std::string s;
          ASSERT_EQ(s_obj.TryRecv(&s), umx::Err::kOk);
          ASSERT_EQ(s, "obj_ok");
          break;
        }
        case 2: {
          uint32_t v = 0u;
          ASSERT_EQ(s_ovw.TryRecv(&v), umx::Err::kOk);
          ASSERT_EQ(v, 202u);
          break;
        }
        case 3: {
          uint32_t v = 0u;
          ASSERT_EQ(s_loss.TryRecv(&v), umx::Err::kOk);
          ASSERT_EQ(v, 303u);
          break;
        }
        case 4: {
          uint32_t v = 0u;
          ASSERT_EQ(s_comp.TryRecv(&v), umx::Err::kOk);
          ASSERT_EQ(v, 404u);
          break;
        }
        case 5: {
          char buf[16] = {};
          uint32_t len = 0u;
          ASSERT_EQ(s_bytes.TryRecv(buf, sizeof(buf), &len), umx::Err::kOk);
          ASSERT_EQ(len, 9u);
          ASSERT_EQ(std::strcmp(buf, "bytes_ok"), 0);
          break;
        }
        default: break;
      }
    }
    producer.join();
    ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  }

  /* Part 2: 40-channel fan-in with single reused umx_waitset_t */
  {
    constexpr size_t kChannels = 40u;
    constexpr uint32_t kRounds = 100u;
    umx::Topic<uint32_t, 2, umx::Mode::kLossless> topics[kChannels];
    std::vector<umx::Publisher<uint32_t>> pubs;
    std::vector<umx::Subscriber<uint32_t>> subs;
    pubs.reserve(kChannels);
    subs.reserve(kChannels);
    for (size_t i = 0u; i < kChannels; ++i) {
      pubs.emplace_back(umx::Advertise(topics[i]));
      subs.emplace_back(umx::Subscribe(topics[i], umx::Start::kOldest));
    }

    umx_poll_item_t items[kChannels];
    for (size_t i = 0u; i < kChannels; ++i) {
      items[i] = UMX_POLL_ITEM(subs[i].native_handle());
    }

    umx_waitset_t ws = UMX_WAITSET_INIT;
    ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);

    std::atomic<int> round_req{-1};
    std::thread producer([&]() {
      for (uint32_t r = 0u; r < kRounds; ++r) {
        while (round_req.load(std::memory_order_acquire) != static_cast<int>(r)) {
          std::this_thread::yield();
        }
        size_t idx = (static_cast<size_t>(r) * 7u) % kChannels;
        ASSERT_EQ(pubs[idx].Publish(r + 1u), umx::Err::kOk);
      }
    });

    for (uint32_t r = 0u; r < kRounds; ++r) {
      round_req.store(static_cast<int>(r), std::memory_order_release);
      size_t ready = 0u;
      ASSERT_EQ(umx_wait_any(&ws, items, kChannels, UMX_MS(2000), &ready), UMX_OK);
      ASSERT_EQ(ready, 1u);
      size_t idx = (static_cast<size_t>(r) * 7u) % kChannels;
      ASSERT_TRUE(items[idx].ready);
      uint32_t val = 0u;
      ASSERT_EQ(subs[idx].TryRecv(&val), umx::Err::kOk);
      ASSERT_EQ(val, r + 1u);
    }

    producer.join();
    ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  }

  /* Part 3: Duplicate subscribers on the same topic in one umx_wait_any */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> dup_t;
    auto pub = umx::Advertise(dup_t);
    auto sa  = umx::Subscribe(dup_t, umx::Start::kOldest);
    auto sb  = umx::Subscribe(dup_t, umx::Start::kOldest);

    umx_waitset_t ws = UMX_WAITSET_INIT;
    ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
    umx_poll_item_t items[2] = { UMX_POLL_ITEM(sa.native_handle()), UMX_POLL_ITEM(sb.native_handle()) };

    std::thread producer([&]() {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      ASSERT_EQ(pub.Publish(999u), umx::Err::kOk);
    });

    size_t ready = 0u;
    ASSERT_EQ(umx_wait_any(&ws, items, 2u, UMX_MS(1000), &ready), UMX_OK);
    ASSERT_EQ(ready, 2u);
    ASSERT_TRUE(items[0].ready && items[1].ready);
    producer.join();

    uint32_t va = 0u, vb = 0u;
    ASSERT_EQ(sa.TryRecv(&va), umx::Err::kOk);
    ASSERT_EQ(sb.TryRecv(&vb), umx::Err::kOk);
    ASSERT_EQ(va, 999u);
    ASSERT_EQ(vb, 999u);
    ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  }

  /* Part 4: Multi-WaitSet overlap stress (3 topics x 4 concurrent umx_wait_any threads) */
  {
    constexpr uint32_t kTopics = 3u;
    constexpr uint32_t kPerTopic = 60u;
    constexpr int kWaiters = 4;
    umx::Topic<uint32_t, 16, umx::Mode::kLossless> t[kTopics];
    std::atomic<int> waiters_ready{0};

    std::vector<std::thread> waiters;
    for (int w = 0; w < kWaiters; ++w) {
      waiters.emplace_back([&]() {
        auto s0 = umx::Subscribe(t[0], umx::Start::kOldest);
        auto s1 = umx::Subscribe(t[1], umx::Start::kOldest);
        auto s2 = umx::Subscribe(t[2], umx::Start::kOldest);
        umx::Subscriber<uint32_t> *subs[kTopics] = { &s0, &s1, &s2 };

        umx_waitset_t ws = UMX_WAITSET_INIT;
        ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
        umx_poll_item_t items[kTopics] = {
          UMX_POLL_ITEM(s0.native_handle()),
          UMX_POLL_ITEM(s1.native_handle()),
          UMX_POLL_ITEM(s2.native_handle())
        };

        uint32_t next[kTopics] = {1u, 1u, 1u};
        waiters_ready.fetch_add(1, std::memory_order_acq_rel);

        while (next[0] <= kPerTopic || next[1] <= kPerTopic || next[2] <= kPerTopic) {
          bool progressed = false;
          for (uint32_t c = 0u; c < kTopics; ++c) {
            uint32_t val = 0u;
            while (next[c] <= kPerTopic) {
              umx::Err rc = subs[c]->TryRecv(&val);
              if (rc == umx::Err::kOk) {
                ASSERT_EQ(val, next[c]);
                ++next[c];
                progressed = true;
              } else {
                ASSERT_EQ(rc, umx::Err::kEmpty);
                break;
              }
            }
          }
          if (!progressed) {
            size_t ready = 0u;
            umx_err_t wrc = umx_wait_any(&ws, items, kTopics, UMX_MS(100), &ready);
            ASSERT_TRUE(wrc == UMX_OK || wrc == UMX_ERR_TIMEOUT);
          }
        }
        ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
      });
    }

    while (waiters_ready.load(std::memory_order_acquire) < kWaiters) {
      std::this_thread::yield();
    }

    auto p0 = umx::Advertise(t[0]);
    auto p1 = umx::Advertise(t[1]);
    auto p2 = umx::Advertise(t[2]);
    umx::Publisher<uint32_t> *pubs[kTopics] = { &p0, &p1, &p2 };
    for (uint32_t i = 1u; i <= kPerTopic; ++i) {
      for (uint32_t c = 0u; c < kTopics; ++c) {
        while (pubs[c]->Publish(i) == umx::Err::kFull) {
          std::this_thread::yield();
        }
      }
    }

    for (auto &wt : waiters) wt.join();
  }
}


