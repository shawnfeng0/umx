#include <umx/detail/wake.h>
#include <umx/node.h>
#include <umx/topic.h>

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

std::string MakeWakeDomain(const char *tag) {
  static std::atomic<uint32_t> counter{1u};
  char buf[64];
  std::snprintf(buf, sizeof(buf), "wake_%s_%u", tag,
                counter.fetch_add(1u, std::memory_order_relaxed));
  return std::string(buf);
}

}  // namespace

TEST(UmxWakeTest, FastPathZeroBellMutationWhenNoWaiters) {
  const std::string dom = MakeWakeDomain("fast");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  // 1) Fixed-size Topic<T> fast path: 5000 publishes with 0 sleepers must leave bell == 0.
  const umx::Topic<WakePod> kInline("/wake/fast/inline",
                                    umx::TopicConfig::Broadcast(8u));

  auto ipub = node.Advertise(kInline);
  auto isub = node.Subscribe(kInline);
  ASSERT_TRUE(ipub.valid() && isub.valid());
  umx::detail::ChannelHotHeader *ihot = isub.MakeWaitItem().hot;
  ASSERT_NE(ihot, nullptr);

  for (uint32_t i = 0; i < 5000u; ++i) {
    const WakePod p{i, 0xCAFEu};
    ASSERT_EQ(ipub.Publish(p), UMX_OK);
  }
  ASSERT_EQ(ihot->notify_flags.load(std::memory_order_acquire), 0u);

  // 2) Variable-length BytesTopic fast path: 500 publishes with 0 sleepers must leave notify_flags == 0.
  const umx::BytesTopic kBytes("/wake/fast/bytes",
                               umx::BytesTopicConfig::Broadcast(4096u, 64u));

  auto bpub = node.AdvertiseBytes(kBytes);
  auto bsub = node.SubscribeBytes(kBytes);
  ASSERT_TRUE(bpub.valid() && bsub.valid());
  umx::detail::ChannelHotHeader *bhot = bsub.MakeWaitItem().hot;
  ASSERT_NE(bhot, nullptr);

  const uint8_t payload[64]{1, 2, 3, 4};
  for (uint32_t i = 0; i < 500u; ++i) {
    ASSERT_EQ(bpub.Publish(payload, sizeof(payload)), UMX_OK);
  }
  ASSERT_EQ(bhot->notify_flags.load(std::memory_order_acquire), 0u);
}

TEST(UmxWakeTest, TimeoutZeroRealTimeoutAndSimClockHook) {
  const std::string dom = MakeWakeDomain("timeout");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig::Broadcast(4u, umx::History::kNone);
  auto sub = node.Subscribe<WakePod>("/wake/timeout", cfg);
  ASSERT_TRUE(sub.valid());

  // timeout_ns == 0 returns immediately.
  ASSERT_EQ(sub.WaitForData(0), UMX_ERR_TIMEOUT);

  // Real wall timeout (~25 ms).
  const uint64_t t0 = umx::pal::MonotonicTimeNs();
  ASSERT_EQ(sub.WaitForData(25LL * static_cast<int64_t>(umx::pal::kNsPerMs)),
            UMX_ERR_TIMEOUT);
  const uint64_t dt_ns = umx::pal::MonotonicTimeNs() - t0;
  ASSERT_GE(dt_ns, 15ULL * umx::pal::kNsPerMs);

  // Simulated clock hook: 5000 ms simulated timeout completes in < 500 ms real time!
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
      sub.WaitForData(5000LL * static_cast<int64_t>(umx::pal::kNsPerMs));
  clock_driver.join();
  umx::pal::SetClockHook(nullptr);

  const uint64_t wall_dt = umx::pal::MonotonicTimeNs() - wall0;
  ASSERT_EQ(err, UMX_ERR_TIMEOUT);
  ASSERT_LT(wall_dt, 500ULL * umx::pal::kNsPerMs);
}

TEST(UmxWakeTest, CancelFlagWakesBlockedReaderImmediately) {
  const std::string dom = MakeWakeDomain("cancel");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig::Broadcast(4u, umx::History::kNone);
  auto sub = node.Subscribe<WakePod>("/wake/cancel", cfg);
  ASSERT_TRUE(sub.valid());
  umx::detail::ChannelHotHeader *hot = sub.MakeWaitItem().hot;
  ASSERT_NE(hot, nullptr);

  std::atomic<bool> cancel{false};
  std::thread canceler([&] {
    while (!hot->has_watchers()) {
      umx::pal::ThreadYield();
    }
    cancel.store(true, std::memory_order_seq_cst);
    umx::detail::NotifyChannel(hot, /*shared=*/false);
  });

  ASSERT_EQ(sub.WaitForData(-1, &cancel), UMX_ERR_CANCELED);
  canceler.join();
  ASSERT_FALSE(hot->has_watchers());
}

TEST(UmxWakeTest, IntraProcessFixedAndBytesWaitForDataPingPong) {
  for (int mode = 0; mode < 2; ++mode) {
    const umx::Scope scope =
        (mode == 0) ? umx::Scope::kProcess : umx::Scope::kExportable;

    const std::string dom = MakeWakeDomain("pp");
    umx::NodeOptions opts{};
    opts.domain = dom.c_str();
    umx::Node node(opts);
    ASSERT_TRUE(node.valid());

    umx::TopicConfig icfg = umx::TopicConfig::Queue(4u);
    icfg.scope = scope;

    umx::BytesTopicConfig zcfg = umx::BytesTopicConfig::Queue(4096u, 64u);
    zcfg.scope = scope;

    auto ipub = node.Advertise<WakePod>("/wake/pp/req", icfg);
    auto isub = node.Subscribe<WakePod>("/wake/pp/req", icfg);
    auto zpub = node.AdvertiseBytes("/wake/pp/rep", zcfg);
    auto zsub = node.SubscribeBytes("/wake/pp/rep", zcfg);
    ASSERT_TRUE(ipub.valid() && isub.valid() && zpub.valid() && zsub.valid());

    constexpr uint32_t kRounds = 150u;
    const int64_t kTimeoutNs = 2LL * static_cast<int64_t>(umx::pal::kNsPerSec);

    std::thread responder([&] {
      for (uint32_t r = 0; r < kRounds; ++r) {
        ASSERT_EQ(isub.WaitForData(kTimeoutNs), UMX_OK);
        WakePod req{};
        ASSERT_EQ(isub.TryRecv(&req), UMX_OK);
        ASSERT_EQ(req.seq_no, r);

        auto loan = zpub.Loan(64u);
        ASSERT_TRUE(loan.valid());
        std::memcpy(loan.bytes(), &req, sizeof(req));
        ASSERT_EQ(loan.Send(sizeof(req)), UMX_OK);
      }
    });

    for (uint32_t r = 0; r < kRounds; ++r) {
      const WakePod req{r, 0x1234u + r};
      ASSERT_EQ(ipub.Publish(req), UMX_OK);
      ASSERT_EQ(zsub.WaitForData(kTimeoutNs), UMX_OK);
      umx::BytesView rep;
      ASSERT_EQ(zsub.TryRecv(&rep), UMX_OK);
      ASSERT_EQ(rep.size(), sizeof(WakePod));
      WakePod got{};
      std::memcpy(&got, rep.bytes(), sizeof(got));
      ASSERT_EQ(got.seq_no, r);
      ASSERT_EQ(got.magic, 0x1234u + r);
    }

    responder.join();
  }
}

TEST(UmxWakeTest, WaitAnyMixedFixedAndBytesChannels) {
  const std::string dom = MakeWakeDomain("any");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  const auto icfg = umx::TopicConfig::Broadcast(4u, umx::History::kNone);
  const auto zcfg =
      umx::BytesTopicConfig::Broadcast(4096u, 64u, umx::History::kNone);

  auto ipub = node.Advertise<WakePod>("/wake/any/inline", icfg);
  auto isub = node.Subscribe<WakePod>("/wake/any/inline", icfg);
  auto zpub = node.AdvertiseBytes("/wake/any/bytes", zcfg);
  auto zsub = node.SubscribeBytes("/wake/any/bytes", zcfg);
  ASSERT_TRUE(ipub.valid() && isub.valid() && zpub.valid() && zsub.valid());

  const umx::detail::WaitChannelItem items[2] = {isub.MakeWaitItem(),
                                                 zsub.MakeWaitItem()};
  size_t ready_idx = 99u;

  // Quiet timeout check.
  ASSERT_EQ(umx::detail::WaitAnyChannel(
                items, 2, 15LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                &ready_idx),
            UMX_ERR_TIMEOUT);

  std::thread sender([&] {
    ::usleep(12000);
    const uint32_t v = 777u;
    ASSERT_EQ(zpub.Publish(&v, sizeof(v)), UMX_OK);
    ::usleep(12000);
    const WakePod p{888u, 0xABCDu};
    ASSERT_EQ(ipub.Publish(p), UMX_OK);
  });

  // First wakeup comes from channel 1 (BytesTopic).
  ASSERT_EQ(umx::detail::WaitAnyChannel(
                items, 2, 2LL * static_cast<int64_t>(umx::pal::kNsPerSec),
                &ready_idx),
            UMX_OK);
  ASSERT_EQ(ready_idx, 1u);
  {
    umx::BytesView v;
    ASSERT_EQ(zsub.TryRecv(&v), UMX_OK);
    uint32_t val = 0;
    std::memcpy(&val, v.bytes(), sizeof(val));
    ASSERT_EQ(val, 777u);
  }

  // Second wakeup comes from channel 0 (Topic<WakePod>).
  ASSERT_EQ(umx::detail::WaitAnyChannel(
                items, 2, 2LL * static_cast<int64_t>(umx::pal::kNsPerSec),
                &ready_idx),
            UMX_OK);
  ASSERT_EQ(ready_idx, 0u);
  {
    WakePod p{};
    ASSERT_EQ(isub.TryRecv(&p), UMX_OK);
    ASSERT_EQ(p.seq_no, 888u);
  }

  sender.join();
}
