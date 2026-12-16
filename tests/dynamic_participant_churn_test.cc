#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

namespace {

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

}  // namespace
