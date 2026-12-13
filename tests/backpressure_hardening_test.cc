#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <umx/node.h>
#include <umx/topic.h>
#include <umx_pal/pal.h>

namespace {

struct KafkaMsg {
  uint32_t seq_val;
  uint32_t payload;
};
UMX_ASSERT_WIRE_POD(KafkaMsg, 8);

std::string UniqueDomain(const char *tag) {
  static std::atomic<uint32_t> counter{1};
  return std::string("umx_bp_hard_") + tag + "_" +
         std::to_string(counter.fetch_add(1u));
}

// ============================================================================
// 1. PAL Hardening
// ============================================================================

TEST(UmxV02Step2Test, PalCondVarHugeDeadlineDoesNotOverflow) {
  umx::pal::Mutex mu;
  umx::pal::CondVar cv;
  bool ready = false;
  bool waiting = false;

  std::thread t([&] {
    {
      umx::pal::LockGuard<umx::pal::Mutex> lk(mu);
      cv.Wait(mu, [&] { return waiting; });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    {
      umx::pal::LockGuard<umx::pal::Mutex> lk(mu);
      ready = true;
    }
    cv.NotifyOne();
  });

  {
    umx::pal::LockGuard<umx::pal::Mutex> lk(mu);
    waiting = true;
    cv.NotifyOne();
    // UINT64_MAX deadline must be clamped into safe slices without time_t overflow.
    ASSERT_TRUE(cv.WaitUntilNs(mu, UINT64_MAX, [&] { return ready; }));
  }
  t.join();
}

// ============================================================================
// 2. Same-Topic Mixed Backpressure + Overwrite (UMX_BACKPRESSURE)
// ============================================================================

TEST(UmxV02Step2Test, StreamSameTopicMixedBackpressureAndOverwrite) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("mixed_inline");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const umx::TopicConfig cfg{4u, UMX_BACKPRESSURE};
  auto pub = node.Advertise<KafkaMsg>("/mixed/events", cfg);
  ASSERT_TRUE(pub.valid());

  // Sub 1: best-effort overwrite (stalls forever — must NEVER stall publisher!)
  umx::SubscribeOptions be_opts{};
  be_opts.backpressure = false;
  be_opts.history = umx::History::kNone;
  auto sub_be = node.Subscribe<KafkaMsg>("/mixed/events", cfg, be_opts);
  ASSERT_TRUE(sub_be.valid());
  ASSERT_FALSE(sub_be.has_backpressure());

  // Sub 2: backpressured (must receive EVERY message from subscribe point onward!)
  umx::SubscribeOptions bp_opts{};
  bp_opts.backpressure = true;
  bp_opts.history = umx::History::kNone;
  auto sub_bp = node.Subscribe<KafkaMsg>("/mixed/events", cfg, bp_opts);
  ASSERT_TRUE(sub_bp.valid());
  ASSERT_TRUE(sub_bp.has_backpressure());

  // Invalid History enum value is rejected with UMX_ERR_INVALID.
  umx::SubscribeOptions bad_opts{};
  bad_opts.history = static_cast<umx::History>(99);
  auto bad_sub = node.Subscribe<KafkaMsg>("/mixed/events", cfg, bad_opts);
  ASSERT_FALSE(bad_sub.valid());
  ASSERT_EQ(bad_sub.error(), UMX_ERR_INVALID);

  // Fill queue_depth=4: 0..3 succeed, 4 hits UMX_ERR_FULL because sub_bp hasn't read!
  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(pub.Publish(KafkaMsg{i, i * 10u}), UMX_OK);
  }
  ASSERT_EQ(pub.Publish(KafkaMsg{4u, 40u}), UMX_ERR_FULL);

  // Drain sub_bp while sub_be stays completely stalled -> publisher flows freely!
  for (uint32_t i = 0; i < 20u; ++i) {
    KafkaMsg m{};
    ASSERT_EQ(sub_bp.TryRecv(&m), UMX_OK);
    ASSERT_EQ(m.seq_val, i);
    ASSERT_EQ(m.payload, i * 10u);
    if (i + 4u < 20u) {
      ASSERT_EQ(pub.Publish(KafkaMsg{i + 4u, (i + 4u) * 10u}), UMX_OK);
    }
  }
  ASSERT_EQ(sub_bp.dropped_count(), 0u);

  // Now stalled sub_be wakes up: skips old overwritten messages, counts drops accurately.
  KafkaMsg be_msg{};
  ASSERT_EQ(sub_be.TryRecv(&be_msg), UMX_OK);
  ASSERT_EQ(be_msg.seq_val, 16u);
  ASSERT_EQ(sub_be.dropped_count(), 16u);

  // Close sub_bp -> topic reverts immediately to wait-free overwrite!
  sub_bp.Close();
  for (uint32_t i = 20u; i < 50u; ++i) {
    ASSERT_EQ(pub.Publish(KafkaMsg{i, i * 10u}), UMX_OK);
  }
}

TEST(UmxV02Step2Test, StreamBackpressureHandlerWithLossyDebugMonitor) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("stream_dbg");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  const umx::TopicConfig cfg{4u, UMX_BACKPRESSURE};
  auto pub = node.Advertise<KafkaMsg>("/cmd/arm", cfg);
  ASSERT_TRUE(pub.valid());

  // Handler attaches with backpressure; debug monitor attaches without backpressure.
  umx::SubscribeOptions bp_opts{};
  bp_opts.backpressure = true;
  bp_opts.history = umx::History::kAll;
  auto handler = node.Subscribe<KafkaMsg>("/cmd/arm", cfg, bp_opts);
  ASSERT_TRUE(handler.valid());
  ASSERT_TRUE(handler.has_backpressure());

  umx::SubscribeOptions dbg_opts{};
  dbg_opts.backpressure = false;
  dbg_opts.history = umx::History::kAll;
  auto dbg = node.Subscribe<KafkaMsg>("/cmd/arm", cfg, dbg_opts);
  ASSERT_TRUE(dbg.valid());
  ASSERT_FALSE(dbg.has_backpressure());

  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(pub.Publish(KafkaMsg{i, i}), UMX_OK);
  }
  ASSERT_EQ(pub.Publish(KafkaMsg{4u, 4u}), UMX_ERR_FULL);

  // Debug monitor drains all 4 commands — must NOT release handler's backpressure!
  for (uint32_t i = 0; i < 4u; ++i) {
    KafkaMsg m{};
    ASSERT_EQ(dbg.TryRecv(&m), UMX_OK);
    ASSERT_EQ(m.seq_val, i);
  }
  ASSERT_EQ(pub.Publish(KafkaMsg{4u, 4u}), UMX_ERR_FULL);

  // Handler drains all 4 commands -> frees ring slots!
  for (uint32_t i = 0; i < 4u; ++i) {
    KafkaMsg m{};
    ASSERT_EQ(handler.TryRecv(&m), UMX_OK);
    ASSERT_EQ(m.seq_val, i);
  }

  // Now debug monitor stalls while handler keeps processing 10 more commands -> 0 stalls!
  for (uint32_t i = 4u; i < 14u; ++i) {
    ASSERT_EQ(pub.Publish(KafkaMsg{i, i}), UMX_OK);
    KafkaMsg m{};
    ASSERT_EQ(handler.TryRecv(&m), UMX_OK);
    ASSERT_EQ(m.seq_val, i);
  }
  ASSERT_EQ(handler.dropped_count(), 0u);
}

TEST(UmxV02Step2Test, BytesStreamSameTopicMixedBackpressureAndOverwrite) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("mixed_zc");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  // 512B arena with 64B alignment -> 4 x 128B frames (64B header + 64B aligned payload)
  const umx::BytesTopicConfig cfg{512u, UMX_BACKPRESSURE, 64u};
  auto pub = node.Advertise("/mixed/zc", cfg);
  ASSERT_TRUE(pub.valid());

  umx::SubscribeOptions be_opts{};
  be_opts.backpressure = false;
  be_opts.history = umx::History::kNone;
  auto sub_be = node.Subscribe("/mixed/zc", cfg, be_opts);

  umx::SubscribeOptions bp_opts{};
  bp_opts.backpressure = true;
  bp_opts.history = umx::History::kNone;
  auto sub_bp = node.Subscribe("/mixed/zc", cfg, bp_opts);
  ASSERT_TRUE(sub_be.valid() && sub_bp.valid());

  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(pub.Publish(&i, sizeof(i)), UMX_OK);
  }
  uint32_t overflow_val = 4u;
  ASSERT_EQ(pub.Publish(&overflow_val, sizeof(overflow_val)), UMX_ERR_FULL);

  // Backpressured reader consumes 0..15 while overwrite reader stalls completely.
  for (uint32_t i = 0; i < 16u; ++i) {
    umx::BytesView view;
    ASSERT_EQ(sub_bp.TryRecv(&view), UMX_OK);
    ASSERT_EQ(view.size(), sizeof(uint32_t));
    uint32_t v = 0u;
    std::memcpy(&v, view.data(), sizeof(v));
    ASSERT_EQ(v, i);
    view.Release();
    if (i + 4u < 16u) {
      uint32_t next_v = i + 4u;
      ASSERT_EQ(pub.Publish(&next_v, sizeof(next_v)), UMX_OK);
    }
  }
  ASSERT_EQ(sub_bp.dropped_count(), 0u);

  // Overwrite reader wakes up and skips evicted frames without ever blocking pub.
  umx::BytesView be_view;
  ASSERT_EQ(sub_be.TryRecv(&be_view), UMX_OK);
  ASSERT_GT(sub_be.dropped_count(), 0u);
  be_view.Release();

  // Closing backpressured reader unblocks unlimited overwrite publishing.
  sub_bp.Close();
  for (uint32_t i = 16u; i < 40u; ++i) {
    ASSERT_EQ(pub.Publish(&i, sizeof(i)), UMX_OK);
  }
}

// ============================================================================
// 3. UMX_LOSSLESS Zero-Subscriber Retention & History::{kAll, kLatest, kNone}
// ============================================================================

TEST(UmxV02Step2Test, QueueZeroSubscriberRetentionFixedAndBytes) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("queue_retain");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  // --- Fixed-Size Topic<T> (UMX_LOSSLESS) ---
  const umx::TopicConfig qcfg{4u, UMX_LOSSLESS};
  auto pub = node.Advertise<KafkaMsg>("/retain/inline", qcfg);
  ASSERT_TRUE(pub.valid());

  // 0 subscribers yet: 4 messages buffered, 5th returns UMX_ERR_FULL.
  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(pub.Publish(KafkaMsg{i, i}), UMX_OK);
  }
  ASSERT_EQ(pub.Publish(KafkaMsg{4u, 4u}), UMX_ERR_FULL);

  // Late subscriber attaches (default History::kAll on UMX_LOSSLESS) -> starts at 0!
  auto sub = node.Subscribe<KafkaMsg>("/retain/inline", qcfg);
  ASSERT_TRUE(sub.valid());
  ASSERT_TRUE(sub.has_backpressure());
  KafkaMsg m{};
  ASSERT_EQ(sub.TryRecv(&m), UMX_OK);
  ASSERT_EQ(m.seq_val, 0u);
  // Consuming seq 0 freed 1 slot immediately!
  ASSERT_EQ(pub.Publish(KafkaMsg{4u, 4u}), UMX_OK);
  ASSERT_EQ(pub.Publish(KafkaMsg{5u, 5u}), UMX_ERR_FULL);

  // Consuming 1, 2, 3 frees 3 more slots -> 5, 6, 7 all succeed!
  ASSERT_EQ(sub.TryRecv(&m), UMX_OK);
  ASSERT_EQ(m.seq_val, 1u);
  ASSERT_EQ(sub.TryRecv(&m), UMX_OK);
  ASSERT_EQ(m.seq_val, 2u);
  ASSERT_EQ(sub.TryRecv(&m), UMX_OK);
  ASSERT_EQ(m.seq_val, 3u);
  ASSERT_EQ(pub.Publish(KafkaMsg{5u, 5u}), UMX_OK);
  ASSERT_EQ(pub.Publish(KafkaMsg{6u, 6u}), UMX_OK);
  ASSERT_EQ(pub.Publish(KafkaMsg{7u, 7u}), UMX_OK);

  // --- Variable-Length BytesTopic (UMX_LOSSLESS) ---
  const umx::BytesTopicConfig bqcfg{512u, UMX_LOSSLESS, 64u};
  auto bpub = node.Advertise("/retain/zc", bqcfg);
  ASSERT_TRUE(bpub.valid());
  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(bpub.Publish(&i, sizeof(i)), UMX_OK);
  }
  uint32_t v4 = 4u;
  ASSERT_EQ(bpub.Publish(&v4, sizeof(v4)), UMX_ERR_FULL);

  auto bsub = node.Subscribe("/retain/zc", bqcfg);
  ASSERT_TRUE(bsub.valid());
  ASSERT_TRUE(bsub.has_backpressure());
  for (uint32_t i = 0; i < 4u; ++i) {
    umx::BytesView view;
    ASSERT_EQ(bsub.TryRecv(&view), UMX_OK);
    uint32_t v = 999u;
    std::memcpy(&v, view.data(), sizeof(v));
    ASSERT_EQ(v, i);
  }
  // All 4 views released & consumed -> publishing 4..7 succeeds!
  for (uint32_t i = 4u; i < 8u; ++i) {
    ASSERT_EQ(bpub.Publish(&i, sizeof(i)), UMX_OK);
  }
}

TEST(UmxV02Step2Test, InitialHistoryAllLatestAndNone) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("history_pos");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  for (int m = 0; m < 2; ++m) {
    const uint32_t flags = (m == 0) ? 0u : UMX_BACKPRESSURE;
    const std::string path = (m == 0) ? "/hist/bc" : "/hist/stream";
    const umx::TopicConfig cfg{4u, flags};

    auto pub = node.Advertise<KafkaMsg>(path.c_str(), cfg);
    for (uint32_t i = 0; i < 6u; ++i) {
      ASSERT_EQ(pub.Publish(KafkaMsg{i, i}), UMX_OK);
    }

    // Attach all three history modes against the same populated ring snapshot.
    umx::SubscribeOptions o_all{};
    o_all.history = umx::History::kAll;
    auto s_all = node.Subscribe<KafkaMsg>(path.c_str(), cfg, o_all);

    umx::SubscribeOptions o_lat{};
    o_lat.history = umx::History::kLatest;
    auto s_lat = node.Subscribe<KafkaMsg>(path.c_str(), cfg, o_lat);

    umx::SubscribeOptions o_none{};
    o_none.history = umx::History::kNone;
    auto s_none = node.Subscribe<KafkaMsg>(path.c_str(), cfg, o_none);

    // History::kAll (queue_depth=4 -> seq 2,3,4,5)
    for (uint32_t expected = 2u; expected < 6u; ++expected) {
      KafkaMsg m_out{};
      ASSERT_EQ(s_all.TryRecv(&m_out), UMX_OK);
      ASSERT_EQ(m_out.seq_val, expected);
    }
    KafkaMsg extra{};
    ASSERT_EQ(s_all.TryRecv(&extra), UMX_ERR_EMPTY);

    // History::kLatest (seq 5 only)
    KafkaMsg ml{};
    ASSERT_EQ(s_lat.TryRecv(&ml), UMX_OK);
    ASSERT_EQ(ml.seq_val, 5u);
    ASSERT_EQ(s_lat.TryRecv(&ml), UMX_ERR_EMPTY);

    // History::kNone (empty until seq 6 is published)
    ASSERT_EQ(s_none.TryRecv(&ml), UMX_ERR_EMPTY);
    ASSERT_EQ(pub.Publish(KafkaMsg{6u, 6u}), UMX_OK);
    ASSERT_EQ(s_none.TryRecv(&ml), UMX_OK);
    ASSERT_EQ(ml.seq_val, 6u);
  }
}

// ============================================================================
// 4. High-Throughput Multi-Subscriber Strict + Best-Effort Fan-Out (Fixed & Bytes)
// ============================================================================

TEST(UmxV02Step2Test, StreamConsumerGroupsCompetingAndIndependentBroadcast) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("kafka_inline");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  const umx::TopicConfig cfg{32u, UMX_BACKPRESSURE};
  auto pub = node.Advertise<KafkaMsg>("/kafka/orders", cfg);
  ASSERT_TRUE(pub.valid());

  // Independent backpressured subscribers: each receives full stream losslessly.
  umx::SubscribeOptions bp_opts{};
  bp_opts.backpressure = true;
  bp_opts.history = umx::History::kNone;

  auto w1 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, bp_opts);
  auto w2 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, bp_opts);
  auto w3 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, bp_opts);
  ASSERT_TRUE(w1.valid() && w2.valid() && w3.valid());
  ASSERT_TRUE(w1.has_backpressure() && w2.has_backpressure() &&
              w3.has_backpressure());

  // Backpressured subscribe on !UMX_BACKPRESSURE SlotRing must fail with UMX_ERR_MODE_MISMATCH.
  const umx::TopicConfig slot_cfg{8u};
  auto s_pub = node.Advertise<KafkaMsg>("/kafka/slot_only", slot_cfg);
  ASSERT_TRUE(s_pub.valid());
  auto bad_sub = node.Subscribe<KafkaMsg>("/kafka/slot_only", slot_cfg, bp_opts);
  ASSERT_FALSE(bad_sub.valid());
  ASSERT_EQ(bad_sub.error(), UMX_ERR_MODE_MISMATCH);

  // Standalone best-effort overwrite observer (stalled) — never blocks strict readers!
  umx::SubscribeOptions obs_opts{};
  obs_opts.backpressure = false;
  obs_opts.history = umx::History::kNone;
  auto obs = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, obs_opts);
  ASSERT_TRUE(obs.valid());
  ASSERT_FALSE(obs.has_backpressure());

  constexpr uint32_t kTotal = 2000u;
  std::atomic<bool> done{false};
  std::vector<uint32_t> seen[3];

  auto run_worker = [&](umx::Subscriber<KafkaMsg> *sub,
                        std::vector<uint32_t> *out) {
    KafkaMsg m{};
    uint32_t spin = 0u;
    for (;;) {
      const umx_err rc = sub->TryRecv(&m);
      if (rc == UMX_OK) {
        out->push_back(m.seq_val);
        spin = 0u;
      } else if (done.load(std::memory_order_acquire) && !sub->HasData()) {
        break;
      } else {
        umx::pal::SpinBackoffStep(spin++);
      }
    }
  };

  std::thread t1(run_worker, &w1, &seen[0]);
  std::thread t2(run_worker, &w2, &seen[1]);
  std::thread t3(run_worker, &w3, &seen[2]);

  for (uint32_t i = 0; i < kTotal; ++i) {
    uint32_t spin = 0u;
    while (pub.Publish(KafkaMsg{i, i ^ 0x55AAu}) == UMX_ERR_FULL) {
      umx::pal::SpinBackoffStep(spin++);
    }
  }
  done.store(true, std::memory_order_release);

  t1.join();
  t2.join();
  t3.join();

  // Every backpressured subscriber received EVERY message [0..kTotal-1] in exact order!
  for (int k = 0; k < 3; ++k) {
    ASSERT_EQ(seen[k].size(), kTotal);
    for (uint32_t i = 0; i < kTotal; ++i) {
      ASSERT_EQ(seen[k][i], i) << "Sub " << k << " mismatch at seq " << i;
    }
  }

  // Observer dropped frames because it stalled, without ever stalling strict readers!
  KafkaMsg om{};
  ASSERT_EQ(obs.TryRecv(&om), UMX_OK);
  ASSERT_GT(obs.dropped_count(), 0u);
}

TEST(UmxV02Step2Test, BytesStreamConsumerGroupCompetingWorkers) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("kafka_zc");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  const umx::BytesTopicConfig cfg{16384u, UMX_BACKPRESSURE, 64u};
  auto pub = node.Advertise("/kafka/blobs", cfg);
  ASSERT_TRUE(pub.valid());

  umx::SubscribeOptions bp_opts{};
  bp_opts.backpressure = true;
  bp_opts.history = umx::History::kNone;

  auto w1 = node.Subscribe("/kafka/blobs", cfg, bp_opts);
  auto w2 = node.Subscribe("/kafka/blobs", cfg, bp_opts);
  auto w3 = node.Subscribe("/kafka/blobs", cfg, bp_opts);
  ASSERT_TRUE(w1.valid() && w2.valid() && w3.valid());

  constexpr uint32_t kTotal = 800u;
  std::atomic<bool> done{false};
  std::vector<uint32_t> seen[3];

  auto run_worker = [&](umx::BytesSubscriber *sub, std::vector<uint32_t> *out) {
    uint32_t spin = 0u;
    for (;;) {
      umx::BytesView view;
      const umx_err rc = sub->TryRecv(&view);
      if (rc == UMX_OK) {
        ASSERT_GE(view.size(), sizeof(uint32_t));
        uint32_t val = 0u;
        std::memcpy(&val, view.data(), sizeof(val));
        out->push_back(val);
        spin = 0u;
      } else if (done.load(std::memory_order_acquire) && !sub->HasData()) {
        break;
      } else {
        umx::pal::SpinBackoffStep(spin++);
      }
    }
  };

  std::thread t1(run_worker, &w1, &seen[0]);
  std::thread t2(run_worker, &w2, &seen[1]);
  std::thread t3(run_worker, &w3, &seen[2]);

  for (uint32_t i = 0; i < kTotal; ++i) {
    uint8_t buf[64]{};
    std::memcpy(buf, &i, sizeof(i));
    const uint32_t sz = 8u + (i % 48u);
    uint32_t spin = 0u;
    while (pub.Publish(buf, sz) == UMX_ERR_FULL) {
      umx::pal::SpinBackoffStep(spin++);
    }
  }
  done.store(true, std::memory_order_release);

  t1.join();
  t2.join();
  t3.join();

  for (int k = 0; k < 3; ++k) {
    ASSERT_EQ(seen[k].size(), kTotal);
    for (uint32_t i = 0; i < kTotal; ++i) {
      ASSERT_EQ(seen[k][i], i) << "ZeroCopy sub " << k << " mismatch at seq " << i;
    }
  }
}

}  // namespace
