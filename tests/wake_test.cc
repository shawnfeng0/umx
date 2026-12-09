#include <umx/inline_ring.h>
#include <umx/region.h>
#include <umx/wake.h>
#include <umx/zero_copy_ring.h>

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>


namespace {

struct WakePod {
  uint32_t seq_no;
  uint32_t magic;
};
UMX_ASSERT_WIRE_POD(WakePod, 8);

std::atomic<uint64_t> g_sim_clock_ns{0u};
uint64_t ReadWakeSimClock() {
  return g_sim_clock_ns.load(std::memory_order_acquire);
}


}  // namespace

TEST(UmxWakeTest, FastPathZeroBellMutationWhenNoWaiters) {
  // 1) InlineRing fast path: 5000 publishes with 0 sleepers must leave bell == 0.
  umx::InlineRingConfig icfg{};
  icfg.payload_size = sizeof(WakePod);
  icfg.payload_align = alignof(WakePod);
  icfg.queue_depth = 8;
  icfg.scope = umx::Scope::kProcess;

  umx::HeapRegion imem;
  ASSERT_EQ(imem.Allocate(umx::InlineRing::RequiredBytes(icfg), 64), UMX_OK);
  umx::InlineRing iring;
  ASSERT_EQ(iring.Init(imem.view(), icfg), UMX_OK);

  umx::InlineWriter iwriter;
  ASSERT_EQ(iwriter.Bind(iring), UMX_OK);
  for (uint32_t i = 0; i < 5000u; ++i) {
    const WakePod p{i, 0xCAFEu};
    ASSERT_EQ(iwriter.Publish(&p), UMX_OK);
  }
  EXPECT_EQ(iring.hot()->waiters.load(std::memory_order_acquire), 0u);
  EXPECT_EQ(iring.hot()->bell.load(std::memory_order_acquire), 0u);

  // 2) ZeroCopyRing fast path: 500 publishes with 0 sleepers must leave bell == 0.
  umx::ZeroCopyRingConfig zcfg{};
  zcfg.payload_align = 64;
  zcfg.queue_depth = 8;
  zcfg.arena_bytes = 4096;
  zcfg.scope = umx::Scope::kProcess;

  umx::HeapRegion zmem;
  ASSERT_EQ(zmem.Allocate(umx::ZeroCopyRing::RequiredBytes(zcfg), 64), UMX_OK);
  umx::ZeroCopyRing zring;
  ASSERT_EQ(zring.Init(zmem.view(), zcfg), UMX_OK);

  umx::ZeroCopyWriter zwriter;
  ASSERT_EQ(zwriter.Bind(zring), UMX_OK);
  const uint8_t payload[64]{1, 2, 3, 4};
  for (uint32_t i = 0; i < 500u; ++i) {
    ASSERT_EQ(zwriter.Publish(payload, sizeof(payload)), UMX_OK);
  }
  EXPECT_EQ(zring.hot()->waiters.load(std::memory_order_acquire), 0u);
  EXPECT_EQ(zring.hot()->bell.load(std::memory_order_acquire), 0u);
}

TEST(UmxWakeTest, TimeoutZeroRealTimeoutAndSimClockHook) {
  umx::InlineRingConfig cfg{};
  cfg.payload_size = sizeof(WakePod);
  cfg.payload_align = alignof(WakePod);
  cfg.queue_depth = 4;
  cfg.scope = umx::Scope::kProcess;
  cfg.durability = umx::Durability::kVolatile;

  umx::HeapRegion mem;
  ASSERT_EQ(mem.Allocate(umx::InlineRing::RequiredBytes(cfg), 64), UMX_OK);
  umx::InlineRing ring;
  ASSERT_EQ(ring.Init(mem.view(), cfg), UMX_OK);

  umx::InlineReader reader;
  ASSERT_EQ(reader.Bind(ring), UMX_OK);

  // timeout_ns == 0 returns immediately.
  EXPECT_EQ(reader.WaitForData(0), UMX_ERR_TIMEOUT);

  // Real wall timeout (~25 ms).
  const uint64_t t0 = umx::pal::MonotonicTimeNs();
  EXPECT_EQ(reader.WaitForData(25LL * static_cast<int64_t>(umx::pal::kNsPerMs)),
            UMX_ERR_TIMEOUT);
  const uint64_t dt_ns = umx::pal::MonotonicTimeNs() - t0;
  EXPECT_GE(dt_ns, 15ULL * umx::pal::kNsPerMs);

  // Simulated clock hook: 5000 ms simulated timeout completes in < 100 ms real time!
  g_sim_clock_ns.store(1000000ULL, std::memory_order_release);
  umx::pal::SetClockHook(&ReadWakeSimClock);

  const uint64_t wall0 = [&] {
    umx::pal::SetClockHook(nullptr);
    const uint64_t v = umx::pal::MonotonicTimeNs();
    umx::pal::SetClockHook(&ReadWakeSimClock);
    return v;
  }();

  std::thread clock_driver([&] {
    ::usleep(8000);
    g_sim_clock_ns.fetch_add(6000ULL * umx::pal::kNsPerMs,
                             std::memory_order_release);
  });

  const umx_err err =
      reader.WaitForData(5000LL * static_cast<int64_t>(umx::pal::kNsPerMs));
  clock_driver.join();
  umx::pal::SetClockHook(nullptr);

  const uint64_t wall_dt = umx::pal::MonotonicTimeNs() - wall0;
  EXPECT_EQ(err, UMX_ERR_TIMEOUT);
  EXPECT_LT(wall_dt, 500ULL * umx::pal::kNsPerMs);
}

TEST(UmxWakeTest, CancelFlagWakesBlockedReaderImmediately) {
  umx::InlineRingConfig cfg{};
  cfg.payload_size = sizeof(WakePod);
  cfg.payload_align = alignof(WakePod);
  cfg.queue_depth = 4;
  cfg.scope = umx::Scope::kProcess;

  umx::HeapRegion mem;
  ASSERT_EQ(mem.Allocate(umx::InlineRing::RequiredBytes(cfg), 64), UMX_OK);
  umx::InlineRing ring;
  ASSERT_EQ(ring.Init(mem.view(), cfg), UMX_OK);

  umx::InlineReader reader;
  ASSERT_EQ(reader.Bind(ring), UMX_OK);

  std::atomic<bool> cancel{false};
  std::thread canceler([&] {
    while (ring.hot()->waiters.load(std::memory_order_acquire) == 0u) {
      umx::pal::ThreadYield();
    }
    cancel.store(true, std::memory_order_seq_cst);
    umx::NotifyChannel(ring.hot(), /*shared=*/false);
  });

  EXPECT_EQ(reader.WaitForData(-1, &cancel), UMX_ERR_CANCELED);
  canceler.join();
  EXPECT_EQ(ring.hot()->waiters.load(std::memory_order_acquire), 0u);
}

TEST(UmxWakeTest, IntraProcessInlineAndZeroCopyWaitForDataPingPong) {
  // Exercise both Scope::kProcess (private) and Scope::kMachine (shared) flags
  // on HeapRegion to verify Linux futex & macOS os_sync flag compatibility.
  for (int mode = 0; mode < 2; ++mode) {
    const umx::Scope scope =
        (mode == 0) ? umx::Scope::kProcess : umx::Scope::kMachine;

    umx::InlineRingConfig icfg{};
    icfg.payload_size = sizeof(WakePod);
    icfg.payload_align = alignof(WakePod);
    icfg.queue_depth = 4;
    icfg.scope = scope;
    icfg.overflow = umx::OverflowPolicy::kRejectNew;
    icfg.durability = umx::Durability::kVolatile;

    umx::HeapRegion imem;
    ASSERT_EQ(imem.Allocate(umx::InlineRing::RequiredBytes(icfg), 64), UMX_OK);
    umx::InlineRing iring;
    ASSERT_EQ(iring.Init(imem.view(), icfg), UMX_OK);

    umx::ZeroCopyRingConfig zcfg{};
    zcfg.payload_align = 64;
    zcfg.queue_depth = 4;
    zcfg.arena_bytes = 4096;
    zcfg.scope = scope;
    zcfg.overflow = umx::OverflowPolicy::kRejectNew;
    zcfg.durability = umx::Durability::kVolatile;

    umx::HeapRegion zmem;
    ASSERT_EQ(zmem.Allocate(umx::ZeroCopyRing::RequiredBytes(zcfg), 64), UMX_OK);
    umx::ZeroCopyRing zring;
    ASSERT_EQ(zring.Init(zmem.view(), zcfg), UMX_OK);

    umx::InlineWriter ipub;
    umx::InlineReader isub;
    umx::ZeroCopyWriter zpub;
    umx::ZeroCopyReader zsub;
    ASSERT_EQ(ipub.Bind(iring), UMX_OK);
    ASSERT_EQ(isub.Bind(iring), UMX_OK);
    ASSERT_EQ(zpub.Bind(zring), UMX_OK);
    ASSERT_EQ(zsub.Bind(zring), UMX_OK);

    constexpr uint32_t kRounds = 150;
    const int64_t kTimeoutNs = 2LL * static_cast<int64_t>(umx::pal::kNsPerSec);

    std::thread responder([&] {
      for (uint32_t r = 0; r < kRounds; ++r) {
        ASSERT_EQ(isub.WaitForData(kTimeoutNs), UMX_OK);
        WakePod req{};
        ASSERT_EQ(isub.TryTake(&req), UMX_OK);
        ASSERT_EQ(req.seq_no, r);

        umx::ZeroCopyLoan loan;
        ASSERT_EQ(zpub.LoanBytes(64u, &loan), UMX_OK);
        std::memcpy(loan.bytes(), &req, sizeof(req));
        ASSERT_EQ(loan.Send(sizeof(req)), UMX_OK);
      }
    });

    for (uint32_t r = 0; r < kRounds; ++r) {
      const WakePod req{r, 0x1234u + r};
      ASSERT_EQ(ipub.Publish(&req), UMX_OK);
      ASSERT_EQ(zsub.WaitForData(kTimeoutNs), UMX_OK);
      umx::SampleView rep;
      ASSERT_EQ(zsub.TryTakeView(&rep), UMX_OK);
      ASSERT_EQ(rep.size(), sizeof(WakePod));
      WakePod got{};
      std::memcpy(&got, rep.bytes(), sizeof(got));
      EXPECT_EQ(got.seq_no, r);
      EXPECT_EQ(got.magic, 0x1234u + r);
    }

    responder.join();
  }
}

TEST(UmxWakeTest, WaitAnyMixedInlineAndZeroCopyChannels) {

  umx::InlineRingConfig icfg{};
  icfg.payload_size = sizeof(WakePod);
  icfg.payload_align = alignof(WakePod);
  icfg.queue_depth = 4;
  icfg.scope = umx::Scope::kProcess;
  icfg.durability = umx::Durability::kVolatile;

  umx::ZeroCopyRingConfig zcfg{};
  zcfg.payload_align = 64;
  zcfg.queue_depth = 4;
  zcfg.arena_bytes = 4096;
  zcfg.scope = umx::Scope::kProcess;
  zcfg.durability = umx::Durability::kVolatile;

  umx::HeapRegion imem, zmem;
  ASSERT_EQ(imem.Allocate(umx::InlineRing::RequiredBytes(icfg), 64), UMX_OK);
  ASSERT_EQ(zmem.Allocate(umx::ZeroCopyRing::RequiredBytes(zcfg), 64), UMX_OK);

  umx::InlineRing iring;
  umx::ZeroCopyRing zring;
  ASSERT_EQ(iring.Init(imem.view(), icfg), UMX_OK);
  ASSERT_EQ(zring.Init(zmem.view(), zcfg), UMX_OK);

  umx::InlineWriter ipub;
  umx::InlineReader isub;
  umx::ZeroCopyWriter zpub;
  umx::ZeroCopyReader zsub;
  ASSERT_EQ(ipub.Bind(iring), UMX_OK);
  ASSERT_EQ(isub.Bind(iring), UMX_OK);
  ASSERT_EQ(zpub.Bind(zring), UMX_OK);
  ASSERT_EQ(zsub.Bind(zring), UMX_OK);

  const umx::WaitChannelItem items[2] = {isub.MakeWaitItem(),
                                         zsub.MakeWaitItem()};
  size_t ready_idx = 99u;

  // Quiet timeout check.
  EXPECT_EQ(umx::WaitAnyChannel(items, 2,
                                15LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                                &ready_idx),
            UMX_ERR_TIMEOUT);

  std::thread sender([&] {
    ::usleep(12000);
    const uint32_t v = 777u;
    ASSERT_EQ(zpub.Publish(&v, sizeof(v)), UMX_OK);
    ::usleep(12000);
    const WakePod p{888u, 0xABCDu};
    ASSERT_EQ(ipub.Publish(&p), UMX_OK);
  });

  // First wakeup comes from channel 1 (ZeroCopyRing).
  ASSERT_EQ(umx::WaitAnyChannel(items, 2,
                                2LL * static_cast<int64_t>(umx::pal::kNsPerSec),
                                &ready_idx),
            UMX_OK);
  EXPECT_EQ(ready_idx, 1u);
  {
    umx::SampleView v;
    ASSERT_EQ(zsub.TryTakeView(&v), UMX_OK);
    uint32_t val = 0;
    std::memcpy(&val, v.bytes(), sizeof(val));
    EXPECT_EQ(val, 777u);
  }

  // Second wakeup comes from channel 0 (InlineRing).
  ASSERT_EQ(umx::WaitAnyChannel(items, 2,
                                2LL * static_cast<int64_t>(umx::pal::kNsPerSec),
                                &ready_idx),
            UMX_OK);
  EXPECT_EQ(ready_idx, 0u);
  {
    WakePod p{};
    ASSERT_EQ(isub.TryTake(&p), UMX_OK);
    EXPECT_EQ(p.seq_no, 888u);
  }

  sender.join();
}

