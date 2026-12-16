#include <umx/umx.h>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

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

