// Independent tests for umx::pal::WakeEvent (ISR / signal-handler safe wakeup).
// Per AGENTS.md: ASSERT_* only; run the binary under `timeout`.
#include <umx_pal/pal.h>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <thread>

#if defined(__unix__) || defined(__APPLE__)
#include <pthread.h>
#include <signal.h>
#define UMX_TEST_HAS_SIGNALS 1
#endif

namespace {

using umx::pal::WakeEvent;

uint64_t NowMs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

TEST(WakeEvent, TryWaitEmptyReturnsFalse) {
  WakeEvent ev;
  ASSERT_FALSE(ev.TryWait());
}

TEST(WakeEvent, SignalThenTryWaitConsumesOnce) {
  WakeEvent ev;
  ev.Signal();
  ASSERT_TRUE(ev.TryWait());
  ASSERT_FALSE(ev.TryWait());
}

TEST(WakeEvent, ManySignalsCoalesceIntoOneWakeup) {
  WakeEvent ev;
  for (int i = 0; i < 100000; ++i) ev.Signal();  // must not overflow/block
  ASSERT_TRUE(ev.TryWait());
  ASSERT_FALSE(ev.TryWait());
  ev.Signal();  // re-armed after consume
  ASSERT_TRUE(ev.TryWait());
}

TEST(WakeEvent, WaitForNsTimesOut) {
  WakeEvent ev;
  const uint64_t t0 = NowMs();
  ASSERT_FALSE(ev.WaitForNs(30ULL * 1000000ULL));
  ASSERT_GE(NowMs() - t0, 25u);
}

TEST(WakeEvent, WaitForNsReturnsImmediatelyWhenSignaled) {
  WakeEvent ev;
  ev.Signal();
  const uint64_t t0 = NowMs();
  ASSERT_TRUE(ev.WaitForNs(5000ULL * 1000000ULL));
  ASSERT_LT(NowMs() - t0, 1000u);
}

TEST(WakeEvent, CrossThreadWake) {
  WakeEvent ev;
  std::atomic<bool> woke{false};
  std::thread waiter([&] {
    ev.Wait();
    woke.store(true);
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  ASSERT_FALSE(woke.load());
  ev.Signal();
  waiter.join();
  ASSERT_TRUE(woke.load());
}

// Producer publishes a counter then Signal()s; consumer must observe the final
// value (no lost wakeup) despite coalescing, re-scanning after every wake.
TEST(WakeEvent, NoLostWakeupUnderStress) {
  constexpr uint32_t kTotal = 200000;
  WakeEvent ev;
  std::atomic<uint32_t> produced{0};
  std::thread consumer([&] {
    uint32_t seen = 0;
    while (seen < kTotal) {
      ev.Wait();
      seen = produced.load(std::memory_order_seq_cst);
    }
  });
  for (uint32_t i = 1; i <= kTotal; ++i) {
    produced.store(i, std::memory_order_seq_cst);
    ev.Signal();
  }
  consumer.join();
  ASSERT_EQ(produced.load(), kTotal);
}

#if defined(UMX_TEST_HAS_SIGNALS)
WakeEvent *g_sig_ev = nullptr;
std::atomic<int> g_sig_hits{0};

extern "C" void OnSigUsr1(int) {
  g_sig_hits.fetch_add(1, std::memory_order_relaxed);
  g_sig_ev->Signal();  // async-signal-safe: the ISR-context analogue on POSIX
}

TEST(WakeEvent, SignalFromSignalHandlerWakesThread) {
  WakeEvent ev;
  g_sig_ev = &ev;
  g_sig_hits.store(0);
  struct sigaction sa {};
  sa.sa_handler = &OnSigUsr1;
  sigemptyset(&sa.sa_mask);
  struct sigaction old {};
  ASSERT_EQ(sigaction(SIGUSR1, &sa, &old), 0);

  std::atomic<bool> woke{false};
  std::thread waiter([&] {
    // Block SIGUSR1 here so the handler runs on the main thread, while this
    // thread sleeps in Wait().
    sigset_t m;
    sigemptyset(&m);
    sigaddset(&m, SIGUSR1);
    pthread_sigmask(SIG_BLOCK, &m, nullptr);
    ev.Wait();
    woke.store(true);
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_FALSE(woke.load());
  ASSERT_EQ(raise(SIGUSR1), 0);  // handler runs synchronously in this thread
  waiter.join();
  ASSERT_TRUE(woke.load());
  ASSERT_EQ(g_sig_hits.load(), 1);
  sigaction(SIGUSR1, &old, nullptr);
  g_sig_ev = nullptr;
}

TEST(WakeEvent, SignalStormFromHandlerDoesNotBlockOrLoseWake) {
  WakeEvent ev;
  g_sig_ev = &ev;
  g_sig_hits.store(0);
  struct sigaction sa {};
  sa.sa_handler = &OnSigUsr1;
  sigemptyset(&sa.sa_mask);
  struct sigaction old {};
  ASSERT_EQ(sigaction(SIGUSR1, &sa, &old), 0);

  for (int i = 0; i < 20000; ++i) ASSERT_EQ(raise(SIGUSR1), 0);
  ASSERT_EQ(g_sig_hits.load(), 20000);
  ASSERT_TRUE(ev.TryWait());
  ASSERT_FALSE(ev.TryWait());
  sigaction(SIGUSR1, &old, nullptr);
  g_sig_ev = nullptr;
}
#endif

}  // namespace
