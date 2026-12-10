#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <umx/node.h>
#include <umx/topic.h>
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
           checksum ==
               ((writer_id * 2654435761u) ^ (seq * 2246822519u) ^ magic);
  }
};
UMX_ASSERT_WIRE_POD(UmxChurnPod, 16);

std::string UniqueChurnDomain(const char *tag) {
  static std::atomic<uint32_t> ctr{1u};
  return std::string("umx_churn_") + tag + "_" +
         std::to_string(ctr.fetch_add(1u, std::memory_order_relaxed));
}

// 1. Node + kReliable Typed Topic: Dynamic Advertise/Subscribe + Scaling Competing Group + Unlimited Subscribers
TEST(UmxDynamicParticipantChurnTest,
     NodeReliableTypedDynamicPubSubAndScalingGroupExactDelivery) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueChurnDomain("inline");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  umx::TopicQos qos{};
  qos.queue_depth = 16u;
  qos.overflow = umx::OverflowPolicy::kRejectNew;
  qos.durability = umx::Durability::kVolatile;
  qos.scope = umx::Scope::kProcess;

  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kWaves = 6u;
  constexpr uint32_t kMsgsPerWave = 25u;
  constexpr uint32_t kTotalMsgs = kWriters * kWaves * kMsgsPerWave;

  // Anchor topic so the channel stays alive across waves while dynamic writers churn.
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
    const uint32_t idx =
        (m.writer_id - 1u) * (kWaves * kMsgsPerWave) + (m.seq - 1u);
    {
      std::lock_guard<std::mutex> lk(g42_mu);
      if (g42_seen[idx] != 0u) {
        g42_dupes.fetch_add(1u, std::memory_order_relaxed);
      }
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

  // 4 dynamic subscriber churn threads continuously attaching & detaching!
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
        sopt.consume =
            (sopt.delivery == umx::DeliveryMode::kBestEffort &&
             (iter & 1u) != 0u)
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

  // Close resident subscribers and verify UNLIMITED (>16, e.g. 32!) strict subscribers attach cleanly!
  base_sub.Close();
  g42_res.Close();
  constexpr size_t kUnlimitedVerify = 32u;
  std::vector<umx::Subscriber<UmxChurnPod>> verify;
  verify.reserve(kUnlimitedVerify);
  for (size_t i = 0u; i < kUnlimitedVerify; ++i) {
    auto s = node.Subscribe<UmxChurnPod>("/churn/inline", qos, base_opt);
    ASSERT_TRUE(s.valid());
    verify.push_back(std::move(s));
  }
}

// 2. Node + kReliable BytesTopic: Dynamic Multi-Writer & Multi-Reader Churn with Outliving BytesView
TEST(UmxDynamicParticipantChurnTest,
     NodeReliableBytesDynamicWritersAndOutlivingBytesViewChurn) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueChurnDomain("bytes_rel");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  umx::BytesTopicQos qos{};
  qos.payload_align = 32u;
  qos.queue_depth = 16u;
  qos.arena_bytes = 8192u;
  qos.overflow = umx::OverflowPolicy::kRejectNew;
  qos.durability = umx::Durability::kVolatile;
  qos.scope = umx::Scope::kProcess;

  constexpr uint32_t kWriters = 3u;
  constexpr uint32_t kWaves = 6u;
  constexpr uint32_t kMsgsPerWave = 20u;
  constexpr uint32_t kTotalMsgs = kWriters * kWaves * kMsgsPerWave;

  auto anchor_pub = node.AdvertiseBytes("/churn/bytes_rel", qos);
  ASSERT_TRUE(anchor_pub.valid());

  umx::SubscribeOptions base_opt{};
  base_opt.delivery = umx::DeliveryMode::kStrict;
  base_opt.start_pos = umx::StartPosition::kFromEarliest;
  auto base_r = node.SubscribeBytes("/churn/bytes_rel", qos, 0u, base_opt);
  ASSERT_TRUE(base_r.valid());

  std::atomic<bool> writers_done{false};
  std::atomic<uint32_t> bad{0u};
  std::atomic<uint32_t> churn_reads{0u};

  auto check_view = [&](const umx::BytesView &v, uint32_t &wid,
                        uint32_t &seq) -> bool {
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
      umx::BytesView v;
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

  // 6 dynamic reader churn threads with BytesView outliving destroyed BytesSubscriber!
  std::vector<std::thread> churners;
  for (uint32_t c = 0u; c < 6u; ++c) {
    churners.emplace_back([&]() {
      uint32_t iter = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        umx::BytesView outliving;
        {
          umx::SubscribeOptions sopt{};
          sopt.delivery = ((iter & 3u) == 0u) ? umx::DeliveryMode::kStrict
                                              : umx::DeliveryMode::kBestEffort;
          sopt.start_pos = ((iter & 1u) == 0u)
                               ? umx::StartPosition::kFromCurrent
                               : umx::StartPosition::kFromLatest;
          auto r = node.SubscribeBytes("/churn/bytes_rel", qos, 0u, sopt);
          if (r.valid()) {
            (void)r.TryTakeView(&outliving);
          }
        }  // BytesSubscriber closes while `outliving` still pins the zero-copy slot!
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

  // 3 dynamic writer threads creating/closing BytesPublisher each wave!
  std::vector<std::thread> writers;
  for (uint32_t wid = 1u; wid <= kWriters; ++wid) {
    writers.emplace_back([&, wid]() {
      uint32_t next_seq = 1u;
      uint8_t scratch[128]{};
      for (uint32_t wave = 0u; wave < kWaves; ++wave) {
        auto w = node.AdvertiseBytes("/churn/bytes_rel", qos);
        ASSERT_TRUE(w.valid());
        for (uint32_t i = 0u; i < kMsgsPerWave; ++i) {
          const uint32_t len = static_cast<uint32_t>(sizeof(UmxChurnPod)) +
                               ((i * 13u + wid * 7u) % 80u);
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

  // Verify 24 concurrent BytesSubscribers attach cleanly after churn!
  std::vector<umx::BytesSubscriber> verify;
  verify.reserve(24u);
  for (uint32_t i = 0u; i < 24u; ++i) {
    auto r = node.SubscribeBytes("/churn/bytes_rel", qos);
    ASSERT_TRUE(r.valid());
    verify.push_back(std::move(r));
  }
}

// 3. Node + kBestEffort (SlotPubSubRingCore): Multi-Publisher & Unlimited Subscriber Churn (Fixed + Multi-Slot VarLen)
TEST(UmxDynamicParticipantChurnTest,
     NodeBestEffortSlotPubSubDynamicMultiPublisherAndVarLenChurn) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueChurnDomain("slot_be");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  umx::TopicQos fqos{};
  fqos.queue_depth = 16u;
  fqos.overflow = umx::OverflowPolicy::kOverwriteOldest;
  fqos.durability = umx::Durability::kTransientLocal;
  fqos.scope = umx::Scope::kProcess;

  umx::BytesTopicQos vqos{};
  vqos.queue_depth = 16u;
  vqos.arena_bytes = 2048u;  // 64 slots * 32B granule -> tests multi-slot wrap under contention!
  vqos.payload_align = 8u;
  vqos.overflow = umx::OverflowPolicy::kOverwriteOldest;
  vqos.durability = umx::Durability::kTransientLocal;
  vqos.scope = umx::Scope::kProcess;

  auto anchor_f = node.Advertise<UmxChurnPod>("/churn/be_fixed", fqos);
  auto anchor_v = node.AdvertiseBytes("/churn/be_var", vqos);
  ASSERT_TRUE(anchor_f.valid() && anchor_v.valid());

  std::atomic<bool> done{false};
  std::atomic<uint32_t> readers_ready{0u};
  std::atomic<uint32_t> bad{0u};
  std::atomic<uint32_t> reads{0u};

  constexpr uint32_t kReaderThreads = 8u;
  std::vector<std::thread> readers;
  for (uint32_t c = 0u; c < kReaderThreads; ++c) {
    readers.emplace_back([&]() {
      readers_ready.fetch_add(1u, std::memory_order_release);
      uint32_t iter = 0u;
      while (!done.load(std::memory_order_acquire)) {
        const auto pol = ((iter & 1u) != 0u) ? umx::ConsumePolicy::kLatest
                                             : umx::ConsumePolicy::kSequential;
        {
          auto sub_f = node.Subscribe<UmxChurnPod>("/churn/be_fixed", fqos, pol);
          ASSERT_TRUE(sub_f.valid());
          UmxChurnPod m{};
          if (sub_f.TryTake(&m) == UMX_OK) {
            if (!m.intact()) bad.fetch_add(1u, std::memory_order_relaxed);
            reads.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        umx::BytesView outliving_v;
        {
          auto sub_v = node.SubscribeBytes("/churn/be_var", vqos, 0u, pol);
          ASSERT_TRUE(sub_v.valid());
          (void)sub_v.TryTakeView(&outliving_v);
        }
        if (outliving_v.valid()) {
          if (outliving_v.size() < sizeof(UmxChurnPod)) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          } else {
            UmxChurnPod m{};
            std::memcpy(&m, outliving_v.bytes(), sizeof(m));
            if (!m.intact()) bad.fetch_add(1u, std::memory_order_relaxed);
          }
          reads.fetch_add(1u, std::memory_order_relaxed);
          outliving_v.Release();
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
  for (uint32_t wid = 1u; wid <= 4u; ++wid) {
    writers.emplace_back([&, wid]() {
      uint32_t seq = 1u;
      uint8_t var_buf[256]{};
      for (uint32_t wave = 0u; wave < 6u; ++wave) {
        auto pub_f = node.Advertise<UmxChurnPod>("/churn/be_fixed", fqos);
        auto pub_v = node.AdvertiseBytes("/churn/be_var", vqos);
        ASSERT_TRUE(pub_f.valid() && pub_v.valid());
        for (uint32_t i = 0u; i < 40u; ++i) {
          const UmxChurnPod m = UmxChurnPod::Make(wid, seq++);
          ASSERT_EQ(pub_f.Publish(m), UMX_OK);
          // Alternate small single-granule (20 B) and multi-granule (160 B) frames!
          const uint32_t vlen = ((i & 3u) == 0u) ? 160u : 20u;
          std::memcpy(var_buf, &m, sizeof(m));
          ASSERT_EQ(pub_v.Publish(var_buf, vlen), UMX_OK);
        }
      }
    });
  }

  for (auto &t : writers) t.join();
  done.store(true, std::memory_order_release);
  for (auto &t : readers) t.join();

  ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
  ASSERT_GT(reads.load(std::memory_order_acquire), 0u);

  // Verify 64 zero-registration kBestEffort subscribers attach simultaneously with 0 limits!
  std::vector<umx::Subscriber<UmxChurnPod>> many_subs;
  many_subs.reserve(64u);
  for (uint32_t i = 0u; i < 64u; ++i) {
    auto s = node.Subscribe<UmxChurnPod>("/churn/be_fixed", fqos);
    ASSERT_TRUE(s.valid());
    many_subs.push_back(std::move(s));
  }
}

}  // namespace
