#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <umx/node.h>
#include <umx/spsc_byte_ring.h>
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
  return std::string("umx_v02_s2_") + tag + "_" +
         std::to_string(counter.fetch_add(1u));
}

// ============================================================================
// 1. SpscByteRing (Zero-Sync BipBuffer) & PAL Hardening
// ============================================================================

TEST(UmxV02Step2Test, SpscByteRingEmptyWrapFullCapacityNoDeadlock) {
  umx::StaticSpscByteRing<64> ring;
  ASSERT_TRUE(ring.valid());
  EXPECT_TRUE(ring.Empty());
  EXPECT_EQ(ring.capacity(), 64u);

  // Write 40 bytes (offset 0..40) and consume all 40 (read_ = write_ = 40).
  uint8_t src[64];
  for (uint32_t i = 0; i < 64u; ++i) src[i] = static_cast<uint8_t>(i + 1u);
  ASSERT_TRUE(ring.WriteAll(src, 40u));
  EXPECT_EQ(ring.ReadableBytes(), 40u);

  uint8_t dst[64]{};
  ASSERT_EQ(ring.Read(dst, 40u), 40u);
  EXPECT_EQ(std::memcmp(src, dst, 40u), 0);
  EXPECT_TRUE(ring.Empty());

  // Now tail space is only 24 bytes (< 50), head space is 40 bytes (< 50).
  // Classic BipBuffers deadlock here; SpscByteRing wraps on empty up to full 64B!
  auto span = ring.Reserve(64u);
  ASSERT_TRUE(span.valid());
  EXPECT_EQ(span.capacity, 64u);
  std::memcpy(span.data, src, 64u);
  ring.Commit(span, 64u);
  EXPECT_EQ(ring.ReadableBytes(), 64u);

  // Full -> cannot reserve 1 byte.
  EXPECT_FALSE(ring.Reserve(1u).valid());

  std::memset(dst, 0, sizeof(dst));
  auto rspan = ring.Peek();
  ASSERT_TRUE(rspan.valid());
  EXPECT_EQ(rspan.size, 64u);
  std::memcpy(dst, rspan.data, rspan.size);
  ring.Consume(rspan, rspan.size);
  EXPECT_EQ(std::memcmp(src, dst, 64u), 0);
  EXPECT_TRUE(ring.Empty());
}

TEST(UmxV02Step2Test, SpscByteRingShrinkOnCommitAndConcurrentStress) {
  umx::StaticSpscByteRing<256> ring;

  // Verify Shrink-on-Commit returns unused bytes.
  {
    auto w = ring.Reserve(120u);
    ASSERT_TRUE(w.valid());
    w.data[0] = 0xAAu;
    w.data[1] = 0xBBu;
    ring.Commit(w, 2u);
    ASSERT_EQ(ring.ReadableBytes(), 2u);
    uint8_t out[2]{};
    ASSERT_EQ(ring.Read(out, 2u), 2u);
    ASSERT_EQ(out[0], 0xAAu);
    ASSERT_EQ(out[1], 0xBBu);
  }

  constexpr uint32_t kTotalBytes = 100000u;
  std::thread prod([&] {
    uint32_t sent = 0u;
    uint32_t state = 0x12345678u;
    uint8_t tmp[64];
    while (sent < kTotalBytes) {
      state = state * 1664525u + 1013904223u;
      uint32_t chunk = (state % 61u) + 1u;
      if (chunk > kTotalBytes - sent) chunk = kTotalBytes - sent;
      for (uint32_t i = 0; i < chunk; ++i) {
        tmp[i] = static_cast<uint8_t>((sent + i) & 0xFFu);
      }
      uint32_t off = 0u;
      uint32_t spin = 0u;
      while (off < chunk) {
        const uint32_t n = ring.WriteStream(tmp + off, chunk - off);
        if (n > 0u) {
          off += n;
          spin = 0u;
        } else {
          umx::pal::SpinBackoffStep(spin++);
        }
      }
      sent += chunk;
    }
  });

  uint32_t recvd = 0u;
  uint32_t spin = 0u;
  uint8_t rbuf[53];
  while (recvd < kTotalBytes) {
    const uint32_t n = ring.Read(rbuf, sizeof(rbuf));
    if (n == 0u) {
      umx::pal::SpinBackoffStep(spin++);
      continue;
    }
    spin = 0u;
    for (uint32_t i = 0; i < n; ++i) {
      ASSERT_EQ(rbuf[i], static_cast<uint8_t>((recvd + i) & 0xFFu))
          << "Mismatch at byte " << (recvd + i);
    }
    recvd += n;
  }
  prod.join();
  ASSERT_TRUE(ring.Empty());
}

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
// 2. Same-Topic Mixed kBackpressure + kOverwrite (TopicMode::kStream)
// ============================================================================

TEST(UmxV02Step2Test, StreamSameTopicMixedBackpressureAndOverwrite) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("mixed_inline");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig::Stream(4u, umx::History::kNone);
  auto pub = node.Advertise<KafkaMsg>("/mixed/events", cfg);
  ASSERT_TRUE(pub.valid());

  // Sub 1: kOverwrite (stalls forever — must NEVER stall publisher!)
  umx::SubscribeOptions be_opts{};
  be_opts.overflow = umx::OverflowMode::kOverwrite;
  be_opts.history = umx::History::kNone;
  auto sub_be = node.Subscribe<KafkaMsg>("/mixed/events", cfg, be_opts);
  ASSERT_TRUE(sub_be.valid());
  ASSERT_FALSE(sub_be.has_backpressure());

  // Sub 2: kBackpressure (must receive EVERY message from subscribe point onward!)
  umx::SubscribeOptions bp_opts{};
  bp_opts.overflow = umx::OverflowMode::kBackpressure;
  bp_opts.history = umx::History::kNone;
  auto sub_bp = node.Subscribe<KafkaMsg>("/mixed/events", cfg, bp_opts);
  ASSERT_TRUE(sub_bp.valid());
  ASSERT_TRUE(sub_bp.has_backpressure());

  // Invalid overflow enum value is rejected with UMX_ERR_INVALID.
  umx::SubscribeOptions bad_opts{};
  bad_opts.overflow = static_cast<umx::OverflowMode>(99);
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

  const auto cfg = umx::TopicConfig::Stream(4u, umx::History::kAll);
  auto pub = node.Advertise<KafkaMsg>("/cmd/arm", cfg);
  ASSERT_TRUE(pub.valid());

  // Handler attaches with kBackpressure; debug monitor attaches with kOverwrite.
  umx::SubscribeOptions bp_opts{};
  bp_opts.overflow = umx::OverflowMode::kBackpressure;
  auto handler = node.Subscribe<KafkaMsg>("/cmd/arm", cfg, bp_opts);
  ASSERT_TRUE(handler.valid());
  ASSERT_TRUE(handler.has_backpressure());

  umx::SubscribeOptions dbg_opts{};
  dbg_opts.overflow = umx::OverflowMode::kOverwrite;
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
  const auto cfg = umx::BytesTopicConfig::Stream(512u, 64u, umx::History::kNone);
  auto pub = node.AdvertiseBytes("/mixed/zc", cfg);
  ASSERT_TRUE(pub.valid());

  umx::SubscribeOptions be_opts{};
  be_opts.overflow = umx::OverflowMode::kOverwrite;
  be_opts.history = umx::History::kNone;
  auto sub_be = node.SubscribeBytes("/mixed/zc", cfg, 0u, be_opts);

  umx::SubscribeOptions bp_opts{};
  bp_opts.overflow = umx::OverflowMode::kBackpressure;
  bp_opts.history = umx::History::kNone;
  auto sub_bp = node.SubscribeBytes("/mixed/zc", cfg, 0u, bp_opts);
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
// 3. TopicMode::kQueue Zero-Subscriber Retention & History::{kAll, kLatest, kNone}
// ============================================================================

TEST(UmxV02Step2Test, QueueZeroSubscriberRetentionFixedAndBytes) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("queue_retain");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  // --- Fixed-Size Topic<T> (TopicMode::kQueue) ---
  const auto qcfg = umx::TopicConfig::Queue(4u);
  auto pub = node.Advertise<KafkaMsg>("/retain/inline", qcfg);
  ASSERT_TRUE(pub.valid());

  // 0 subscribers yet: 4 messages buffered, 5th returns UMX_ERR_FULL.
  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(pub.Publish(KafkaMsg{i, i}), UMX_OK);
  }
  ASSERT_EQ(pub.Publish(KafkaMsg{4u, 4u}), UMX_ERR_FULL);

  // Late subscriber attaches (default History::kAll on kQueue) -> starts at 0!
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

  // --- Variable-Length BytesTopic (TopicMode::kQueue) ---
  const auto bqcfg = umx::BytesTopicConfig::Queue(512u, 64u);
  auto bpub = node.AdvertiseBytes("/retain/zc", bqcfg);
  ASSERT_TRUE(bpub.valid());
  for (uint32_t i = 0; i < 4u; ++i) {
    ASSERT_EQ(bpub.Publish(&i, sizeof(i)), UMX_OK);
  }
  uint32_t v4 = 4u;
  ASSERT_EQ(bpub.Publish(&v4, sizeof(v4)), UMX_ERR_FULL);

  auto bsub = node.SubscribeBytes("/retain/zc", bqcfg);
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
    const umx::TopicMode mode =
        (m == 0) ? umx::TopicMode::kBroadcast : umx::TopicMode::kStream;
    const std::string path = (m == 0) ? "/hist/bc" : "/hist/stream";
    umx::TopicConfig cfg{4u, mode, umx::History::kNone, umx::Scope::kProcess,
                         false};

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
// 4. Kafka-Style Competing Consumer Groups (Typed & Bytes on TopicMode::kStream)
// ============================================================================

TEST(UmxV02Step2Test, StreamConsumerGroupsCompetingAndIndependentBroadcast) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("kafka_inline");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  const auto cfg = umx::TopicConfig::Stream(32u, umx::History::kNone);
  auto pub = node.Advertise<KafkaMsg>("/kafka/orders", cfg);
  ASSERT_TRUE(pub.valid());

  // Group 100 (kBackpressure): 3 competing workers share work losslessly.
  umx::SubscribeOptions g1_opts{};
  g1_opts.overflow = umx::OverflowMode::kBackpressure;
  g1_opts.history = umx::History::kNone;
  g1_opts.group_id = 100u;

  auto w1 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, g1_opts);
  auto w2 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, g1_opts);
  auto w3 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, g1_opts);
  ASSERT_TRUE(w1.valid() && w2.valid() && w3.valid());
  ASSERT_EQ(w1.group_id(), 100u);

  // Joining existing backpressured group 100 with kOverwrite must fail with MODE_MISMATCH.
  umx::SubscribeOptions bad_g1 = g1_opts;
  bad_g1.overflow = umx::OverflowMode::kOverwrite;
  auto w_bad = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, bad_g1);
  ASSERT_FALSE(w_bad.valid());
  ASSERT_EQ(w_bad.error(), UMX_ERR_MODE_MISMATCH);

  // Group 200 (kBackpressure): independent group of 2 workers receives full stream too!
  umx::SubscribeOptions g2_opts = g1_opts;
  g2_opts.group_id = 200u;
  auto g2_w1 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, g2_opts);
  auto g2_w2 = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, g2_opts);
  ASSERT_TRUE(g2_w1.valid() && g2_w2.valid());

  // Standalone kOverwrite observer (stalled) — never blocks Group 100 or 200!
  umx::SubscribeOptions obs_opts{};
  obs_opts.overflow = umx::OverflowMode::kOverwrite;
  obs_opts.history = umx::History::kNone;
  auto obs = node.Subscribe<KafkaMsg>("/kafka/orders", cfg, obs_opts);
  ASSERT_TRUE(obs.valid());

  constexpr uint32_t kTotal = 2000u;
  std::atomic<bool> done{false};
  std::vector<uint32_t> g1_seen[3];
  std::vector<uint32_t> g2_seen[2];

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

  std::thread t1(run_worker, &w1, &g1_seen[0]);
  std::thread t2(run_worker, &w2, &g1_seen[1]);
  std::thread t3(run_worker, &w3, &g1_seen[2]);
  std::thread t4(run_worker, &g2_w1, &g2_seen[0]);
  std::thread t5(run_worker, &g2_w2, &g2_seen[1]);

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
  t4.join();
  t5.join();

  // Verify Group 100 received EVERY message [0..kTotal-1] EXACTLY ONCE!
  std::vector<uint32_t> g1_counts(kTotal, 0u);
  size_t g1_sum = 0u;
  for (int k = 0; k < 3; ++k) {
    g1_sum += g1_seen[k].size();
    for (uint32_t v : g1_seen[k]) {
      ASSERT_LT(v, kTotal);
      ++g1_counts[v];
    }
  }
  ASSERT_EQ(g1_sum, kTotal);
  for (uint32_t i = 0; i < kTotal; ++i) {
    ASSERT_EQ(g1_counts[i], 1u) << "Group 100 count mismatch at seq " << i;
  }

  // Verify Group 200 ALSO independently received EVERY message [0..kTotal-1] EXACTLY ONCE!
  std::vector<uint32_t> g2_counts(kTotal, 0u);
  size_t g2_sum = 0u;
  for (int k = 0; k < 2; ++k) {
    g2_sum += g2_seen[k].size();
    for (uint32_t v : g2_seen[k]) {
      ASSERT_LT(v, kTotal);
      ++g2_counts[v];
    }
  }
  ASSERT_EQ(g2_sum, kTotal);
  for (uint32_t i = 0; i < kTotal; ++i) {
    ASSERT_EQ(g2_counts[i], 1u) << "Group 200 count mismatch at seq " << i;
  }

  // Observer dropped frames because it stalled, without ever stalling groups!
  KafkaMsg om{};
  ASSERT_EQ(obs.TryRecv(&om), UMX_OK);
  ASSERT_GT(obs.dropped_count(), 0u);
}

TEST(UmxV02Step2Test, BytesStreamConsumerGroupCompetingWorkers) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueDomain("kafka_zc");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);

  const auto cfg = umx::BytesTopicConfig::Stream(16384u, 64u, umx::History::kNone);
  auto pub = node.AdvertiseBytes("/kafka/blobs", cfg);
  ASSERT_TRUE(pub.valid());

  umx::SubscribeOptions g_opts{};
  g_opts.overflow = umx::OverflowMode::kBackpressure;
  g_opts.history = umx::History::kNone;
  g_opts.group_id = 77u;

  auto w1 = node.SubscribeBytes("/kafka/blobs", cfg, 0u, g_opts);
  auto w2 = node.SubscribeBytes("/kafka/blobs", cfg, 0u, g_opts);
  auto w3 = node.SubscribeBytes("/kafka/blobs", cfg, 0u, g_opts);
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

  std::vector<uint32_t> counts(kTotal, 0u);
  for (int k = 0; k < 3; ++k) {
    for (uint32_t v : seen[k]) {
      ASSERT_LT(v, kTotal);
      ++counts[v];
    }
  }
  for (uint32_t i = 0; i < kTotal; ++i) {
    ASSERT_EQ(counts[i], 1u) << "ZeroCopy group count mismatch at seq " << i;
  }
}

}  // namespace
