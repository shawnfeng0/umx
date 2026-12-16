#include <umx/topic.hpp>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace {

TEST(ScenariosTest, SensorOverwriteBootLogAndLosslessCommandHandoff) {
  /* Sensor State_PP init + UMX_OVERWRITE drop counting */
  struct Sample { uint32_t seq; float v; };
  umx::Topic<Sample, 1> cfg;
  auto cfg_p = umx::Advertise(cfg);
  ASSERT_EQ(cfg_p.Publish(Sample{1u, 1.5f}), umx::Err::kOk);
  Sample cfg_out{};
  ASSERT_EQ(umx::StateGet(cfg, &cfg_out), umx::Err::kOk);
  ASSERT_EQ(cfg_out.seq, 1u);

  umx::Topic<Sample, 4, umx::Mode::kOverwrite> sens;
  auto sens_p = umx::Advertise(sens);
  auto sens_s = umx::Subscribe(sens);
  for (uint32_t i = 1u; i <= 12u; ++i) {
    ASSERT_EQ(sens_p.Publish(Sample{i, static_cast<float>(i)}), umx::Err::kOk);
  }
  ASSERT_GT(sens_s.DroppedBytes(), 0u);
  Sample last{};
  uint32_t got = 0u;
  while (sens_s.TryRecv(&last) == umx::Err::kOk) ++got;
  ASSERT_GE(got, 1u);
  ASSERT_EQ(last.seq, 12u);

  /* Lossless 0-sub boot retention, drop-new, and 1->0 close g0 advance */
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> log_q;
  auto log_p = umx::Advertise(log_q);
  for (uint32_t i = 1u; i <= 4u; ++i) ASSERT_EQ(log_p.Publish(i), umx::Err::kOk);
  ASSERT_EQ(log_p.Publish(5u), umx::Err::kFull);

  {
    auto log_s = umx::Subscribe(log_q, umx::Start::kOldest);
    uint32_t val = 0u;
    ASSERT_EQ(log_s.TryRecv(&val), umx::Err::kOk);
    ASSERT_EQ(val, 1u);
    ASSERT_EQ(log_s.TryRecv(&val), umx::Err::kOk);
    ASSERT_EQ(val, 2u);
  }
  auto log_s2 = umx::Subscribe(log_q, umx::Start::kOldest);
  uint32_t v3 = 0u, v4 = 0u;
  ASSERT_EQ(log_s2.TryRecv(&v3), umx::Err::kOk);
  ASSERT_EQ(v3, 3u);
  ASSERT_EQ(log_s2.TryRecv(&v4), umx::Err::kOk);
  ASSERT_EQ(v4, 4u);
}

TEST(ScenariosTest, ParseDispatchCompetingPoolZeroCopyBytesAndCallbackWorker) {
  struct Packet { uint32_t id; uint32_t weight; bool stop; };
  umx::BytesTopic<256, umx::Mode::kLossless> raw_rx;
  umx::Topic<uint32_t, 1> status_st;
  umx::Topic<Packet, 16, umx::Mode::kCompeting> pool_q;

  std::atomic<uint64_t> weight_sum{0u};
  std::atomic<uint32_t> processed{0u};
  constexpr uint32_t kJobs = 40u;

  std::vector<std::thread> workers;
  for (int i = 0; i < 3; ++i) {
    workers.emplace_back([&]() {
      auto ws = umx::Subscribe(pool_q);
      for (;;) {
        Packet pkt{};
        ASSERT_EQ(ws.Recv(&pkt, UMX_WAIT_FOREVER), umx::Err::kOk);
        if (pkt.stop) return;
        weight_sum.fetch_add(pkt.weight, std::memory_order_relaxed);
        processed.fetch_add(1u, std::memory_order_acq_rel);
      }
    });
  }

  std::thread parser([&]() {
    auto rx_s = umx::Subscribe(raw_rx);
    auto st_p = umx::Advertise(status_st);
    auto wk_p = umx::Advertise(pool_q);
    for (uint32_t seen = 0u; seen < kJobs;) {
      umx::BytesView bv;
      if (rx_s.TryRecvView(&bv) != umx::Err::kOk) {
        ASSERT_EQ(rx_s.Wait(200), umx::Err::kOk);
        continue;
      }
      ASSERT_EQ(bv.size(), sizeof(uint32_t));
      uint32_t w = 0u;
      std::memcpy(&w, bv.data(), sizeof(w));
      bv.Release();
      ++seen;
      (void)st_p.Publish(seen);
      while (wk_p.Publish(Packet{seen, w, false}) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    for (int i = 0; i < 3; ++i) {
      while (wk_p.Publish(Packet{0u, 0u, true}) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
  });

  auto rx_p = umx::Advertise(raw_rx);
  for (uint32_t i = 1u; i <= kJobs; ++i) {
    umx::BytesLoan l;
    while (rx_p.Loan(16u, &l) == umx::Err::kFull) {
      std::this_thread::yield();
    }
    std::memcpy(l.data(), &i, sizeof(i));
    ASSERT_EQ(l.Send(sizeof(i)), umx::Err::kOk);
  }

  parser.join();
  for (auto &w : workers) w.join();
  uint32_t fin_st = 0u;
  ASSERT_EQ(umx::StateGet(status_st, &fin_st), umx::Err::kOk);
  ASSERT_EQ(fin_st, kJobs);
  ASSERT_EQ(processed.load(), kJobs);
  ASSERT_EQ(weight_sum.load(), static_cast<uint64_t>(kJobs) * (kJobs + 1u) / 2u);

  /* External callback + umx_wait_any multiplexer */
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> ch_a, ch_b;
  auto pa = umx::Advertise(ch_a), pb = umx::Advertise(ch_b);
  auto sa = umx::Subscribe(ch_a), sb = umx::Subscribe(ch_b);
  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  umx_poll_item_t items[2] = { UMX_POLL_ITEM(sa.native_handle()), UMX_POLL_ITEM(sb.native_handle()) };
  size_t ready = 0u;
  ASSERT_EQ(umx_wait_any(&ws, items, 2u, UMX_NO_WAIT, &ready), UMX_ERR_TIMEOUT);
  ASSERT_EQ(pb.Publish(88u), umx::Err::kOk);
  ASSERT_EQ(umx_wait_any(&ws, items, 2u, UMX_MS(50), &ready), UMX_OK);
  ASSERT_EQ(ready, 1u);
  ASSERT_FALSE(items[0].ready);
  ASSERT_TRUE(items[1].ready);
  uint32_t got_b = 0u;
  ASSERT_EQ(sb.TryRecv(&got_b), umx::Err::kOk);
  ASSERT_EQ(got_b, 88u);
  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  (void)pa;
}

}  // namespace
