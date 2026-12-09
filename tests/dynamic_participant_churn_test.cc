#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <umx/frame_pool.h>
#include <umx/inline_ring.h>
#include <umx/node.h>
#include <umx/region.h>
#include <umx/zero_copy_ring.h>
#include <umx_pal/pal.h>

namespace {

struct UmxChurnPod {
  uint32_t writer_id;
  uint32_t seq;
  uint32_t magic;
  uint32_t checksum;

  static UmxChurnPod Make(uint32_t wid, uint32_t s) noexcept {
    UmxChurnPod m{};
    m.writer_id = wid;
    m.seq = s;
    m.magic = 0x5A3C96E1u;
    m.checksum = (wid * 2654435761u) ^ (s * 2246822519u) ^ m.magic;
    return m;
  }

  bool intact() const noexcept {
    return magic == 0x5A3C96E1u &&
           checksum == ((writer_id * 2654435761u) ^ (seq * 2246822519u) ^ magic);
  }
};
UMX_ASSERT_WIRE_POD(UmxChurnPod, 16);

std::string UniqueChurnDomain(const char *tag) {
  static std::atomic<uint32_t> ctr{1u};
  return std::string("umx_churn_") + tag + "_" +
         std::to_string(ctr.fetch_add(1u, std::memory_order_relaxed));
}

// 1. Node + InlineRing: Dynamic Advertise/Subscribe + Scaling Competing Group + Tight ConsumerTable Churn
TEST(UmxDynamicParticipantChurnTest, NodeInlineRingDynamicPubSubAndScalingGroupExactDelivery) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueChurnDomain("inline");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  umx::TopicQos qos{};
  qos.queue_depth = 16u;
  qos.overflow = umx::OverflowPolicy::kRejectNew;
  qos.durability = umx::Durability::kVolatile;
  qos.scope = umx::Scope::kProcess;

  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kWaves = 6u;
  constexpr uint32_t kMsgsPerWave = 25u;
  constexpr uint32_t kTotalMsgs = kWriters * kWaves * kMsgsPerWave;

  // Anchor topic with one publisher handle so the channel stays created across waves,
  // while dynamic writer threads continuously Advertise()/destroy Publishers.
  auto anchor_pub = node.Advertise<UmxChurnPod>("/churn/inline", qos);
  ASSERT_TRUE(anchor_pub.valid());

  // Resident baseline kStrict subscriber.
  umx::SubscribeOptions base_opt{};
  base_opt.delivery = umx::DeliveryMode::kStrict;
  base_opt.start_pos = umx::StartPosition::kFromEarliest;
  auto base_sub = node.Subscribe<UmxChurnPod>("/churn/inline", qos, base_opt);
  ASSERT_TRUE(base_sub.valid());

  // Competing Group 42 (kStrict): 1 resident worker + 2 dynamically joining/leaving workers.
  umx::SubscribeOptions g42_opt{};
  g42_opt.delivery = umx::DeliveryMode::kStrict;
  g42_opt.start_pos = umx::StartPosition::kFromEarliest;
  g42_opt.group_id = 42u;
  auto g42_res = node.Subscribe<UmxChurnPod>("/churn/inline", qos, g42_opt);
  ASSERT_TRUE(g42_res.valid());

  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> bad{0u};

  // Baseline exactness thread.
  std::vector<uint32_t> base_last(kWriters + 1u, 0u);
  uint32_t base_count = 0u;
  std::thread base_t([&]() {
    UmxChurnPod m{};
    while (base_count < kTotalMsgs) {
      if (base_sub.TryTake(&m) == UMX_OK) {
        if (!m.intact() || m.writer_id == 0u || m.writer_id > kWriters ||
            m.seq != base_last[m.writer_id] + 1u) {
          bad.fetch_add(1u, std::memory_order_relaxed);
        } else {
          base_last[m.writer_id] = m.seq;
        }
        ++base_count;
      } else {
        umx::pal::ThreadYield();
      }
    }
  });

  // Group 42 exactly-once accounting.
  std::mutex g42_mu;
  std::vector<uint8_t> g42_seen(kTotalMsgs, 0u);
  std::atomic<uint32_t> g42_total{0u};
  std::atomic<uint32_t> g42_dupes{0u};
  auto record_g42 = [&](const UmxChurnPod &m) {
    if (!m.intact() || m.writer_id == 0u || m.writer_id > kWriters ||
        m.seq == 0u || m.seq > kWaves * kMsgsPerWave) {
      bad.fetch_add(1u, std::memory_order_relaxed);
      return;
    }
    const uint32_t idx = (m.writer_id - 1u) * (kWaves * kMsgsPerWave) + (m.seq - 1u);
    {
      std::lock_guard<std::mutex> lk(g42_mu);
      if (g42_seen[idx] != 0u) g42_dupes.fetch_add(1u, std::memory_order_relaxed);
      g42_seen[idx] = 1u;
    }
    g42_total.fetch_add(1u, std::memory_order_release);
  };

  std::thread g42_res_t([&]() {
    UmxChurnPod m{};
    while (g42_total.load(std::memory_order_acquire) < kTotalMsgs) {
      if (g42_res.TryTake(&m) == UMX_OK) {
        record_g42(m);
      } else {
        umx::pal::ThreadYield();
      }
    }
  });

  // 2 dynamic join/leave Group 42 siblings.
  std::vector<std::thread> g42_dyn;
  for (int k = 0; k < 2; ++k) {
    g42_dyn.emplace_back([&]() {
      UmxChurnPod m{};
      while (!writers_done.load(std::memory_order_acquire) &&
             g42_total.load(std::memory_order_acquire) < kTotalMsgs) {
        auto sub = node.Subscribe<UmxChurnPod>("/churn/inline", qos, g42_opt);
        if (sub.valid()) {
          for (int b = 0; b < 3; ++b) {
            if (sub.TryTake(&m) != UMX_OK) break;
            record_g42(m);
          }
        }
        umx::pal::ThreadYield();
      }
    });
  }

  // 4 dynamic subscriber churn threads hitting max_tracked_consumers=4 boundary!
  std::vector<std::thread> sub_churners;
  for (uint32_t c = 0u; c < 4u; ++c) {
    sub_churners.emplace_back([&, c]() {
      const umx::StartPosition starts[3] = {
          umx::StartPosition::kFromCurrent,
          umx::StartPosition::kFromEarliest,
          umx::StartPosition::kFromLatest,
      };
      UmxChurnPod m{};
      uint32_t iter = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        umx::SubscribeOptions sopt{};
        sopt.start_pos = starts[(c + iter) % 3u];
        sopt.delivery = ((iter % 3u) == 0u) ? umx::DeliveryMode::kStrict
                                            : umx::DeliveryMode::kBestEffort;
        sopt.consume = (sopt.delivery == umx::DeliveryMode::kBestEffort && (iter & 1u) != 0u)
                           ? umx::ConsumePolicy::kLatest
                           : umx::ConsumePolicy::kSequential;
        auto sub = node.Subscribe<UmxChurnPod>("/churn/inline", qos, sopt);
        if (sub.valid()) {
          if (sub.TryTake(&m) == UMX_OK && !m.intact()) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        ++iter;
        if ((iter & 3u) == 0u) umx::pal::ThreadYield();
      }
    });
  }

  // 3 dynamic publisher threads calling node.Advertise() / destroying Publisher each wave!
  std::vector<std::thread> pub_threads;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    pub_threads.emplace_back([&, wid]() {
      uint32_t next_seq = 1u;
      for (uint32_t wave = 0u; wave < kWaves; ++wave) {
        auto pub = node.Advertise<UmxChurnPod>("/churn/inline", qos);
        ASSERT_TRUE(pub.valid());
        for (uint32_t i = 0u; i < kMsgsPerWave; ++i) {
          const UmxChurnPod payload = UmxChurnPod::Make(wid, next_seq++);
          for (;;) {
            const umx_err rc = pub.Publish(payload);
            if (rc == UMX_OK) break;
            ASSERT_TRUE(rc == UMX_ERR_FULL || rc == UMX_ERR_BUSY);
            umx::pal::ThreadYield();
          }
        }
      }
    });
  }

  for (auto &t : pub_threads) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto &t : sub_churners) t.join();
  for (auto &t : g42_dyn) t.join();
  base_t.join();
  g42_res_t.join();

  ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(base_count, kTotalMsgs);
  ASSERT_EQ(g42_total.load(std::memory_order_acquire), kTotalMsgs);
  ASSERT_EQ(g42_dupes.load(std::memory_order_acquire), 0u);
  for (uint32_t i = 0u; i < kTotalMsgs; ++i) {
    ASSERT_EQ(g42_seen[i], 1u);
  }

  // Close resident subscribers and verify zero consumer-table slot leaks!
  base_sub.Close();
  g42_res.Close();
  std::vector<umx::Subscriber<UmxChurnPod>> verify;
  verify.reserve(umx::kDefaultTrackedConsumers);
  for (size_t i = 0u; i < umx::kDefaultTrackedConsumers; ++i) {
    auto s = node.Subscribe<UmxChurnPod>("/churn/inline", qos, base_opt);
    ASSERT_TRUE(s.valid());
    verify.push_back(std::move(s));
  }
  auto overflow_sub = node.Subscribe<UmxChurnPod>("/churn/inline", qos, base_opt);
  ASSERT_FALSE(overflow_sub.valid());
}

// 2. ZeroCopyRing: Dynamic Multi-Writer & Multi-Reader Churn with Outliving SampleView
TEST(UmxDynamicParticipantChurnTest, ZeroCopyRingDynamicWritersAndOutlivingSampleViewChurn) {
  umx::ZeroCopyRingConfig cfg{};
  cfg.payload_align = 32u;
  cfg.queue_depth = 16u;
  cfg.arena_bytes = 8192u;
  cfg.max_subscribers = 6u;
  cfg.max_tracked_consumers = 6u;
  cfg.overflow = umx::OverflowPolicy::kRejectNew;
  cfg.durability = umx::Durability::kVolatile;

  umx::HeapRegion mem;
  ASSERT_EQ(mem.Allocate(umx::ZeroCopyRing::RequiredBytes(cfg), 64u), UMX_OK);
  umx::ZeroCopyRing ring;
  ASSERT_EQ(ring.Init(mem.view(), cfg), UMX_OK);

  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kWaves = 6u;
  constexpr uint32_t kMsgsPerWave = 20u;
  constexpr uint32_t kTotalMsgs = kWriters * kWaves * kMsgsPerWave;

  umx::ZeroCopyReader base_r;
  ASSERT_EQ(base_r.Bind(ring), UMX_OK);

  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> bad{0u};
  std::atomic<uint32_t> churn_reads{0u};

  auto check_view = [&](const umx::SampleView &v, uint32_t &wid, uint32_t &seq) -> bool {
    if (v.size() < sizeof(UmxChurnPod)) return false;
    UmxChurnPod hdr{};
    std::memcpy(&hdr, v.bytes(), sizeof(hdr));
    if (!hdr.intact()) return false;
    wid = hdr.writer_id;
    seq = hdr.seq;
    return true;
  };

  std::vector<uint32_t> base_last(kWriters + 1u, 0u);
  uint32_t base_count = 0u;
  std::thread base_t([&]() {
    while (base_count < kTotalMsgs) {
      umx::SampleView v;
      if (base_r.TryTakeView(&v) == UMX_OK) {
        uint32_t wid = 0u, seq = 0u;
        if (!check_view(v, wid, seq) || wid == 0u || wid > kWriters ||
            seq != base_last[wid] + 1u) {
          bad.fetch_add(1u, std::memory_order_relaxed);
        } else {
          base_last[wid] = seq;
        }
        v.Release();
        ++base_count;
      } else {
        umx::pal::ThreadYield();
      }
    }
  });

  // 5 dynamic reader churn threads (> max_subscribers=6 including base_r!) with outliving SampleView!
  std::vector<std::thread> churners;
  for (uint32_t c = 0u; c < 5u; ++c) {
    churners.emplace_back([&, c]() {
      uint32_t iter = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        umx::SampleView outliving;
        {
          umx::ZeroCopyReader r;
          umx::SubscribeOptions sopt{};
          sopt.delivery = ((iter & 3u) == 0u) ? umx::DeliveryMode::kStrict
                                              : umx::DeliveryMode::kBestEffort;
          sopt.start_pos = ((iter & 1u) == 0u) ? umx::StartPosition::kFromCurrent
                                               : umx::StartPosition::kFromLatest;
          if (r.Bind(ring, sopt) == UMX_OK) {
            (void)r.TryTakeView(&outliving);
          }
        }  // Reader closes while `outliving` still pins the zero-copy view!
        if (outliving.valid()) {
          uint32_t wid = 0u, seq = 0u;
          if (!check_view(outliving, wid, seq)) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
          churn_reads.fetch_add(1u, std::memory_order_relaxed);
          outliving.Release();
        }
        ++iter;
        if ((iter & 3u) == 0u) umx::pal::ThreadYield();
      }
    });
  }

  // 3 dynamic writer threads creating/binding/closing ZeroCopyWriter each wave!
  std::vector<std::thread> writers;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    writers.emplace_back([&, wid]() {
      uint32_t next_seq = 1u;
      uint8_t scratch[128]{};
      for (uint32_t wave = 0u; wave < kWaves; ++wave) {
        umx::ZeroCopyWriter w;
        ASSERT_EQ(w.Bind(ring, wid * 100u + wave), UMX_OK);
        for (uint32_t i = 0u; i < kMsgsPerWave; ++i) {
          const uint32_t len = static_cast<uint32_t>(sizeof(UmxChurnPod)) + ((i * 13u + wid * 7u) % 80u);
          const UmxChurnPod hdr = UmxChurnPod::Make(wid, next_seq++);
          std::memcpy(scratch, &hdr, sizeof(hdr));
          for (;;) {
            const umx_err rc = w.Publish(scratch, len);
            if (rc == UMX_OK) break;
            ASSERT_TRUE(rc == UMX_ERR_FULL || rc == UMX_ERR_BUSY);
            umx::pal::ThreadYield();
          }
        }
      }
    });
  }

  for (auto &t : writers) t.join();
  writers_done.store(true, std::memory_order_release);
  for (auto &t : churners) t.join();
  base_t.join();
  base_r.Close();

  ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(base_count, kTotalMsgs);

  // All max_subscribers slots must be cleanly reusable after churn!
  std::vector<umx::ZeroCopyReader> verify(cfg.max_subscribers);
  for (uint32_t i = 0u; i < cfg.max_subscribers; ++i) {
    ASSERT_EQ(verify[i].Bind(ring), UMX_OK);
  }
}

// 3. FramePool: Dynamic Multi-Writer & Tight max_subscribers Outliving FramePoolView Churn
TEST(UmxDynamicParticipantChurnTest, FramePoolDynamicWritersAndOutlivingViewChurn) {
  umx::FramePoolConfig cfg{};
  cfg.type_hash = 0xBEEF0001u;
  cfg.frame_bytes = 128u;
  cfg.slot_count = 8u;
  cfg.payload_align = 64u;
  cfg.max_subscribers = 4u;
  cfg.durability = umx::Durability::kTransientLocal;
  cfg.scope = umx::Scope::kProcess;

  umx::HeapRegion mem;
  ASSERT_EQ(mem.Allocate(umx::FramePool::RequiredBytes(cfg), 64u), UMX_OK);
  umx::FramePool pool;
  ASSERT_EQ(pool.Init(mem.view(), cfg), UMX_OK);

  std::atomic<bool> done{false};
  std::atomic<uint32_t> readers_ready{0u};
  std::atomic<uint32_t> bad{0u};
  std::atomic<uint32_t> reads{0u};

  constexpr uint32_t kReaderThreads = 6u;
  std::vector<std::thread> readers;
  for (uint32_t c = 0u; c < kReaderThreads; ++c) {
    readers.emplace_back([&, c]() {
      readers_ready.fetch_add(1u, std::memory_order_release);
      uint32_t iter = 0u;
      while (!done.load(std::memory_order_acquire)) {
        umx::FramePoolView v;
        {
          umx::FramePoolReader r;
          const auto pol = ((iter & 1u) != 0u) ? umx::ConsumePolicy::kLatest
                                               : umx::ConsumePolicy::kSequential;
          if (r.Bind(pool, pol, 100u + c) == UMX_OK) {
            (void)r.TryTakeView(&v);
          }
        }  // Reader closes while FramePoolView still pinned!
        if (v.valid()) {
          if (v.size() != sizeof(UmxChurnPod)) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          } else {
            UmxChurnPod m{};
            std::memcpy(&m, v.bytes(), sizeof(m));
            if (!m.intact()) bad.fetch_add(1u, std::memory_order_relaxed);
          }
          reads.fetch_add(1u, std::memory_order_relaxed);
          v.Release();
        }
        ++iter;
        if ((iter & 3u) == 0u) umx::pal::ThreadYield();
      }
    });
  }

  while (readers_ready.load(std::memory_order_acquire) < kReaderThreads) {
    umx::pal::ThreadYield();
  }

  std::vector<std::thread> writers;
  for (uint32_t wid = 1u; wid <= 3u; ++wid) {
    writers.emplace_back([&, wid]() {
      uint32_t seq = 1u;
      for (uint32_t wave = 0u; wave < 6u; ++wave) {
        umx::FramePoolWriter w;
        ASSERT_EQ(w.Bind(pool, 500u + wid * 20u + wave), UMX_OK);
        for (uint32_t i = 0u; i < 35u; ++i) {
          for (;;) {
            umx::FramePoolLoan loan;
            if (w.LoanFrame(&loan) == UMX_OK) {
              const UmxChurnPod m = UmxChurnPod::Make(wid, seq++);
              std::memcpy(loan.bytes(), &m, sizeof(m));
              ASSERT_EQ(loan.Send(sizeof(m)), UMX_OK);
              break;
            }
            umx::pal::ThreadYield();
          }
        }
      }
    });
  }

  for (auto &t : writers) t.join();
  done.store(true, std::memory_order_release);
  for (auto &t : readers) t.join();

  ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
  ASSERT_GT(reads.load(std::memory_order_acquire), 0u);

  // All 4 subscriber slots must be cleanly reusable, and the 5th must fail with UMX_ERR_BUSY!
  std::vector<umx::FramePoolReader> verify(cfg.max_subscribers);
  for (uint32_t i = 0u; i < cfg.max_subscribers; ++i) {
    ASSERT_EQ(verify[i].Bind(pool, umx::ConsumePolicy::kSequential, 900u + i), UMX_OK);
  }
  umx::FramePoolReader extra;
  ASSERT_EQ(extra.Bind(pool, umx::ConsumePolicy::kSequential, 999u), UMX_ERR_BUSY);
}

}  // namespace
