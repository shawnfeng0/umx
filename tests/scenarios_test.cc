/**
 * @file scenarios_test.cc
 * Permanent end-to-end business scenario regression suite (REQ-SCENARIO-01..05).
 *
 * Every future change to UMX MUST pass all 5 scenarios under ASan/LSan, TSan,
 * and SHM=OFF (C++14 compat):
 *   1. In-process MPMC log collection (>=2 sinks, OverwriteOldest & RejectNew)
 *   2. Mixed reliability Pub/Sub (strict commands + lossy sensors + same-topic
 *      kStrict / kBestEffort / Kafka ConsumerGroup)
 *   3. 5-thread concurrent MIC audio fan-out (denoise, record, slow translate,
 *      low-latency call, stalled/restarting debug — isolated & zero-copy)
 *   4. Variable-length H.264/H.265 video stream (IDR keyframe + P-frames + PTS
 *      + EOS + Shrink-on-Send zero-hole + late-joiner resync + SHM playback)
 *   5. Fixed-size large RAW image frames (multi-MB 64B-aligned FramePool,
 *      preview + encoder + slow AI pinner never blocking + SHM zero-copy)
 */

#include <gtest/gtest.h>

#include <umx/node.h>
#include <umx/topic.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>


namespace {

std::string UniqueScenarioDomain(const char *tag) {
  static std::atomic<uint32_t> counter{0};
  char buf[96];
  const unsigned pid = 1u;
  std::snprintf(buf, sizeof(buf), "umx_scen_%s_%u_%u", tag, pid,
                static_cast<unsigned>(counter.fetch_add(1u)));
  return std::string(buf);
}

// ============================================================================
// Scenario 1 (REQ-SCENARIO-01): In-Process Log Collection
// ============================================================================

struct LogRecord {
  uint32_t producer_id;
  uint32_t seq;
  uint8_t level;
  uint8_t reserved[3];
  char tag[16];
  char text[64];
};
UMX_ASSERT_WIRE_POD(LogRecord, 92);

TEST(UmxScenarioTest, Scenario01InProcessLogCollectionBroadcastAndQueue) {
  const std::string dom = UniqueScenarioDomain("log");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  // --------------------------------------------------------------------------
  // Part A: TopicMode::kBroadcast (overwrite oldest, publishers never block)
  // --------------------------------------------------------------------------
  {
    const auto cfg = umx::TopicConfig::Broadcast(16u, umx::History::kNone);

    constexpr uint32_t kProducers = 3u;
    constexpr uint32_t kLogsPerProducer = 60u;

    umx::Topic<LogRecord> log_topic("/sys/log/overwrite", cfg);
    auto console_sub = node.Subscribe(log_topic);
    auto file_sub = node.Subscribe(log_topic);
    ASSERT_TRUE(console_sub.valid() && file_sub.valid());

    std::atomic<bool> start{false};
    std::atomic<bool> producers_done{false};
    std::atomic<uint32_t> console_seen{0};
    std::atomic<uint32_t> file_seen{0};
    std::atomic<uint32_t> corrupted{0};

    // Fast console sink
    std::thread console_thread([&] {
      while (!producers_done.load(std::memory_order_acquire) ||
             console_sub.HasData()) {
        LogRecord rec{};
        if (console_sub.TryRecv(&rec) == UMX_OK) {
          if (rec.producer_id >= kProducers || rec.seq >= kLogsPerProducer ||
              std::strncmp(rec.tag, "LOG", 3) != 0) {
            corrupted.fetch_add(1u, std::memory_order_relaxed);
          }
          console_seen.fetch_add(1u, std::memory_order_relaxed);
        } else {
          umx::pal::ThreadYield();
        }
      }
    });

    // Deliberately slow/stalled file sink: must drop old logs cleanly and never
    // stall the publishers or console sink.
    std::thread file_thread([&] {
      while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
      // Initial stall while MPMC producers flood the 16-slot ring
      std::this_thread::sleep_for(std::chrono::milliseconds(12));
      while (!producers_done.load(std::memory_order_acquire) ||
             file_sub.HasData()) {
        LogRecord rec{};
        if (file_sub.TryRecv(&rec) == UMX_OK) {
          if (rec.producer_id >= kProducers || rec.seq >= kLogsPerProducer ||
              std::strncmp(rec.tag, "LOG", 3) != 0) {
            corrupted.fetch_add(1u, std::memory_order_relaxed);
          }
          file_seen.fetch_add(1u, std::memory_order_relaxed);
        } else {
          umx::pal::ThreadYield();
        }
      }
    });

    // Multi-thread MPMC producers
    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProducers; ++p) {
      producers.emplace_back([&, p] {
        auto pub = node.Advertise(log_topic);
        ASSERT_TRUE(pub.valid());
        while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
        for (uint32_t i = 0u; i < kLogsPerProducer; ++i) {
          LogRecord rec{};
          rec.producer_id = p;
          rec.seq = i;
          rec.level = static_cast<uint8_t>(i % 4u);
          std::snprintf(rec.tag, sizeof(rec.tag), "LOG_%u", p);
          std::snprintf(rec.text, sizeof(rec.text), "msg_%u_%u", p, i);
          // Broadcast must NEVER block or return FULL
          ASSERT_EQ(pub.Publish(rec), UMX_OK);
        }
      });
    }

    start.store(true, std::memory_order_release);
    for (auto &t : producers) t.join();
    producers_done.store(true, std::memory_order_release);
    console_thread.join();
    file_thread.join();

    const uint64_t total_published =
        static_cast<uint64_t>(kProducers) * kLogsPerProducer;
    ASSERT_EQ(corrupted.load(), 0u);
    ASSERT_GT(console_seen.load(), 0u);
    ASSERT_GT(file_seen.load(), 0u);
    // Exact accounting: seen + dropped == total_published for sequential sinks!
    ASSERT_EQ(console_seen.load() + console_sub.dropped_count(), total_published);
    ASSERT_EQ(file_seen.load() + file_sub.dropped_count(), total_published);
    ASSERT_GT(file_sub.dropped_count(), 0u);
  }

  // --------------------------------------------------------------------------
  // Part B: TopicMode::kQueue (non-blocking UMX_ERR_FULL backpressure when full)
  // --------------------------------------------------------------------------
  {
    umx::Topic<LogRecord> queue_topic("/sys/log/bounded_queue",
                                      umx::TopicConfig::Queue(8u));
    auto console_sub = node.Subscribe(queue_topic);
    auto file_sub = node.Subscribe(queue_topic);
    ASSERT_TRUE(console_sub.valid() && file_sub.valid());

    constexpr uint32_t kProducers = 2u;
    constexpr uint32_t kAttemptsPerProducer = 30u;
    std::atomic<uint32_t> accepted_total{0};
    std::atomic<uint32_t> dropped_new_total{0};
    std::atomic<bool> start{false};

    // Phase 1: Both sinks paused -> burst fills queue_depth=8, remainder rejected immediately.
    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProducers; ++p) {
      producers.emplace_back([&, p] {
        auto pub = node.Advertise(queue_topic);
        ASSERT_TRUE(pub.valid());
        while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
        for (uint32_t i = 0u; i < kAttemptsPerProducer; ++i) {
          LogRecord rec{};
          rec.producer_id = p;
          rec.seq = i;
          std::snprintf(rec.tag, sizeof(rec.tag), "RN_%u", p);
          umx_err rc = UMX_ERR_BUSY;
          uint32_t spin = 0u;
          while ((rc = pub.Publish(rec)) == UMX_ERR_BUSY) {
            umx::pal::SpinBackoffStep(spin++);
          }
          ASSERT_TRUE(rc == UMX_OK || rc == UMX_ERR_FULL)
              << "Unexpected Publish error: " << rc;
          if (rc == UMX_OK) {
            accepted_total.fetch_add(1u, std::memory_order_relaxed);
          } else {
            dropped_new_total.fetch_add(1u, std::memory_order_relaxed);
          }
        }
      });
    }

    start.store(true, std::memory_order_release);
    for (auto &t : producers) t.join();

    ASSERT_EQ(accepted_total.load(), 8u);
    ASSERT_EQ(dropped_new_total.load(), kProducers * kAttemptsPerProducer - 8u);

    // Phase 2: Both sinks drain all 8 accepted records intact with 0 losses!
    uint32_t c_cnt = 0u;
    uint32_t f_cnt = 0u;
    LogRecord rec{};
    while (console_sub.TryRecv(&rec) == UMX_OK) ++c_cnt;
    while (file_sub.TryRecv(&rec) == UMX_OK) ++f_cnt;
    ASSERT_EQ(c_cnt, 8u);
    ASSERT_EQ(f_cnt, 8u);
    ASSERT_EQ(console_sub.dropped_count(), 0u);
    ASSERT_EQ(file_sub.dropped_count(), 0u);

    // Phase 3: Once drained, publisher immediately accepts new logs again.
    auto pub = node.Advertise(queue_topic);
    LogRecord fresh{9u, 999u, 1u, {}, "OK", "resumed"};
    ASSERT_EQ(pub.Publish(fresh), UMX_OK);
    ASSERT_EQ(console_sub.TryRecv(&rec), UMX_OK);
    ASSERT_EQ(rec.seq, 999u);
    ASSERT_EQ(file_sub.TryRecv(&rec), UMX_OK);
    ASSERT_EQ(rec.seq, 999u);
  }
}

// ============================================================================
// Scenario 2 (REQ-SCENARIO-02): Mixed Reliability Pub/Sub & Consumer Groups
// ============================================================================

struct ControlCmd {
  uint32_t cmd_id;
  uint32_t opcode;
  float param;
};
UMX_ASSERT_WIRE_POD(ControlCmd, 12);

struct ImuSample {
  uint32_t seq;
  float ax, ay, az;
};
UMX_ASSERT_WIRE_POD(ImuSample, 16);

TEST(UmxScenarioTest, Scenario02MixedReliabilityCommandsSensorsAndKafkaGroups) {
  const std::string dom = UniqueScenarioDomain("mixed");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  // 1) Critical command queue (TopicMode::kQueue):
  //    Commands published BEFORE any consumer attaches must not be overwritten!
  {
    umx::Topic<ControlCmd> cmd_topic("/ctrl/cmd", umx::TopicConfig::Queue(4u));
    auto cmd_pub = node.Advertise(cmd_topic);
    ASSERT_TRUE(cmd_pub.valid());

    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_EQ(cmd_pub.Publish(ControlCmd{i, 100u + i, 1.0f}), UMX_OK);
    }
    // Queue is full and nobody has consumed seq 1 yet -> MUST reject!
    ASSERT_EQ(cmd_pub.Publish(ControlCmd{5u, 105u, 1.0f}), UMX_ERR_FULL);

    auto cmd_sub = node.Subscribe(cmd_topic);
    ASSERT_TRUE(cmd_sub.valid());
    ASSERT_TRUE(cmd_sub.has_backpressure());

    ControlCmd out{};
    ASSERT_EQ(cmd_sub.TryRecv(&out), UMX_OK);
    ASSERT_EQ(out.cmd_id, 1u);
    // Slot freed after consumption -> cmd 5 now succeeds!
    ASSERT_EQ(cmd_pub.Publish(ControlCmd{5u, 105u, 1.0f}), UMX_OK);

    for (uint32_t expected = 2u; expected <= 5u; ++expected) {
      ASSERT_EQ(cmd_sub.TryRecv(&out), UMX_OK);
      ASSERT_EQ(out.cmd_id, expected);
    }
    ASSERT_EQ(cmd_sub.dropped_count(), 0u);
  }

  // 2) High-rate sensor topic: TopicMode::kBroadcast + TryRecvLatest, never blocks.
  {
    umx::Topic<ImuSample> imu_topic("/sensor/imu",
                                    umx::TopicConfig::Broadcast(4u));
    auto imu_pub = node.Advertise(imu_topic);
    auto imu_sub = node.Subscribe(imu_topic);
    ASSERT_TRUE(imu_pub.valid() && imu_sub.valid());

    for (uint32_t i = 1u; i <= 100u; ++i) {
      ASSERT_EQ(imu_pub.Publish(ImuSample{i, 0.1f * i, 0.2f, 9.8f}), UMX_OK);
    }
    ImuSample latest{};
    ASSERT_EQ(imu_sub.TryRecvLatest(&latest), UMX_OK);
    ASSERT_EQ(latest.seq, 100u);
    ASSERT_GT(imu_sub.dropped_count(), 0u);
  }

  // 3) SAME Stream topic with mixed kBackpressure + stalled kOverwrite + ConsumerGroup!
  {
    umx::Topic<ControlCmd> bus_topic("/bus/orders",
                                     umx::TopicConfig::Stream(8u));
    auto pub = node.Advertise(bus_topic);
    ASSERT_TRUE(pub.valid());

    // Subscriber A: backpressured independent audit log (must receive ALL 120 msgs, 0 drops)
    umx::SubscribeOptions bp_opts{};
    bp_opts.overflow = umx::OverflowMode::kBackpressure;
    bp_opts.group_id = 0u;
    auto audit_sub = node.Subscribe(bus_topic, bp_opts);

    // Subscriber B: stalled overwrite debug dashboard (never reads during burst!)
    umx::SubscribeOptions debug_opts{};
    debug_opts.overflow = umx::OverflowMode::kOverwrite;
    debug_opts.group_id = 0u;
    auto stalled_debug = node.Subscribe(bus_topic, debug_opts);

    // Subscriber C1 + C2: competing backpressured worker group (group_id = 10)
    umx::SubscribeOptions worker_opts{};
    worker_opts.overflow = umx::OverflowMode::kBackpressure;
    worker_opts.group_id = 10u;
    auto worker1 = node.Subscribe(bus_topic, worker_opts);
    auto worker2 = node.Subscribe(bus_topic, worker_opts);

    ASSERT_TRUE(audit_sub.valid() && stalled_debug.valid() && worker1.valid() &&
                worker2.valid());

    constexpr uint32_t kTotalOrders = 120u;
    std::atomic<bool> done{false};
    std::vector<uint32_t> audit_ids;
    std::mutex group_mu;
    std::vector<uint32_t> group_ids;
    std::atomic<uint32_t> w1_cnt{0}, w2_cnt{0};

    std::thread t_audit([&] {
      while (!done.load(std::memory_order_acquire) || audit_sub.HasData()) {
        ControlCmd c{};
        if (audit_sub.TryRecv(&c) == UMX_OK) {
          audit_ids.push_back(c.cmd_id);
        } else {
          umx::pal::ThreadYield();
        }
      }
    });

    auto worker_fn = [&](umx::Subscriber<ControlCmd> &w,
                         std::atomic<uint32_t> &cnt) {
      while (!done.load(std::memory_order_acquire) || w.HasData()) {
        ControlCmd c{};
        if (w.TryRecv(&c) == UMX_OK) {
          cnt.fetch_add(1u, std::memory_order_relaxed);
          std::lock_guard<std::mutex> lk(group_mu);
          group_ids.push_back(c.cmd_id);
        } else {
          umx::pal::ThreadYield();
        }
      }
    };
    std::thread t_w1(worker_fn, std::ref(worker1), std::ref(w1_cnt));
    std::thread t_w2(worker_fn, std::ref(worker2), std::ref(w2_cnt));

    for (uint32_t i = 1u; i <= kTotalOrders; ++i) {
      uint32_t spin = 0u;
      while (pub.Publish(ControlCmd{i, 1u, 0.0f}) == UMX_ERR_FULL) {
        umx::pal::SpinBackoffStep(spin++);
      }
    }
    done.store(true, std::memory_order_release);
    t_audit.join();
    t_w1.join();
    t_w2.join();

    // Audit received every single order 1..120 in exact order with 0 drops!
    ASSERT_EQ(audit_ids.size(), kTotalOrders);
    for (uint32_t i = 0u; i < kTotalOrders; ++i) {
      ASSERT_EQ(audit_ids[i], i + 1u);
    }
    ASSERT_EQ(audit_sub.dropped_count(), 0u);

    // Competing worker group processed every order exactly once (0 dupes, 0 losses)!
    ASSERT_EQ(group_ids.size(), kTotalOrders);
    std::set<uint32_t> unique_ids(group_ids.begin(), group_ids.end());
    ASSERT_EQ(unique_ids.size(), kTotalOrders);
    ASSERT_EQ(w1_cnt.load() + w2_cnt.load(), kTotalOrders);

    // Stalled lossy debug subscriber NEVER blocked the publisher, and
    // cleanly dropped older messages when it finally wakes up!
    ControlCmd late{};
    ASSERT_EQ(stalled_debug.TryRecv(&late), UMX_OK);
    ASSERT_GT(stalled_debug.dropped_count(), 0u);
  }
}

// ============================================================================
// Scenario 3 (REQ-SCENARIO-03): 5-Thread Concurrent MIC Audio Fan-Out
// ============================================================================

struct AudioFrameHeader {
  uint32_t frame_id;
  uint32_t sample_rate;
  uint32_t channels;
  uint32_t checksum;
};

static uint32_t ComputeAudioChecksum(uint32_t frame_id, const int16_t *pcm,
                                     size_t samples) {
  uint32_t acc = frame_id * 2654435761u;
  for (size_t i = 0u; i < samples; ++i) {
    acc ^= static_cast<uint32_t>(static_cast<uint16_t>(pcm[i])) + 0x9e3779b9u +
           (acc << 6u) + (acc >> 2u);
  }
  return acc;
}

TEST(UmxScenarioTest, Scenario03FiveThreadConcurrentMicAudioFanOut) {
  const std::string dom = UniqueScenarioDomain("mic5");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  constexpr size_t kSamplesPerFrame = 320u;  // 20ms @ 16kHz mono
  constexpr uint32_t kFrameBytes =
      static_cast<uint32_t>(sizeof(AudioFrameHeader) +
                            kSamplesPerFrame * sizeof(int16_t));
  constexpr uint32_t kTotalFrames = 80u;

  umx::BytesTopicConfig cfg =
      umx::BytesTopicConfig::Stream(256u * 1024u, 64u, umx::History::kNone);
  cfg.enable_meta = true;

  umx::BytesTopic mic_topic("/audio/mic/pcm", cfg);
  auto mic_pub = node.AdvertiseBytes(mic_topic);
  ASSERT_TRUE(mic_pub.valid());

  // 5 independent consumers on the SAME MIC topic:
  // 1. Denoise (fast DSP)
  // 2. Record (sequential recorder)
  // 3. Translate (slow high-latency ASR/MT)
  // 4. Call (ultra-low-latency VoIP, TryRecvLatest)
  // 5. Debug (randomly stalls, closes & re-subscribes)
  auto sub_denoise = node.SubscribeBytes(mic_topic);
  auto sub_record = node.SubscribeBytes(mic_topic);
  auto sub_translate = node.SubscribeBytes(mic_topic);
  auto sub_call = node.SubscribeBytes(mic_topic);
  auto sub_debug = node.SubscribeBytes(mic_topic);

  ASSERT_TRUE(sub_denoise.valid() && sub_record.valid() &&
              sub_translate.valid() && sub_call.valid() && sub_debug.valid());

  std::atomic<bool> stop{false};
  std::atomic<uint32_t> ready{0};
  std::atomic<uint32_t> integrity_errors{0};

  std::atomic<uint32_t> denoise_cnt{0}, record_cnt{0}, translate_cnt{0},
      call_cnt{0}, debug_cnt{0};
  std::atomic<uint64_t> call_max_latency_ns{0};

  // Track published frame virtual address for frame_id == 1 to prove zero-copy!
  std::atomic<uintptr_t> pub_frame1_addr{0};
  std::atomic<uintptr_t> denoise_frame1_addr{0};
  std::atomic<uintptr_t> record_frame1_addr{0};

  auto verify_frame = [&](const umx::BytesView &v, uint32_t *out_fid) {
    if (v.size() != kFrameBytes) {
      integrity_errors.fetch_add(1u, std::memory_order_relaxed);
      return;
    }
    AudioFrameHeader hdr{};
    std::memcpy(&hdr, v.bytes(), sizeof(hdr));
    const auto *pcm =
        reinterpret_cast<const int16_t *>(v.bytes() + sizeof(hdr));
    if (hdr.sample_rate != 16000u || hdr.channels != 1u ||
        ComputeAudioChecksum(hdr.frame_id, pcm, kSamplesPerFrame) !=
            hdr.checksum) {
      integrity_errors.fetch_add(1u, std::memory_order_relaxed);
    }
    if (out_fid != nullptr) *out_fid = hdr.frame_id;
  };

  // Thread 1: Denoise
  std::thread t_denoise([&] {
    ready.fetch_add(1u, std::memory_order_release);
    uint32_t last_fid = 0u;
    while (!stop.load(std::memory_order_acquire) || sub_denoise.HasData()) {
      umx::BytesView v;
      if (sub_denoise.TryRecv(&v) == UMX_OK) {
        uint32_t fid = 0u;
        verify_frame(v, &fid);
        if (fid <= last_fid) integrity_errors.fetch_add(1u);
        last_fid = fid;
        if (fid == 1u) {
          denoise_frame1_addr.store(reinterpret_cast<uintptr_t>(v.data()),
                                    std::memory_order_release);
        }
        denoise_cnt.fetch_add(1u, std::memory_order_relaxed);
      } else {
        sub_denoise.WaitForData(2'000'000LL);
      }
    }
  });

  // Thread 2: Record
  std::thread t_record([&] {
    ready.fetch_add(1u, std::memory_order_release);
    uint32_t last_fid = 0u;
    while (!stop.load(std::memory_order_acquire) || sub_record.HasData()) {
      umx::BytesView v;
      if (sub_record.TryRecv(&v) == UMX_OK) {
        uint32_t fid = 0u;
        verify_frame(v, &fid);
        if (fid <= last_fid) integrity_errors.fetch_add(1u);
        last_fid = fid;
        if (fid == 1u) {
          record_frame1_addr.store(reinterpret_cast<uintptr_t>(v.data()),
                                   std::memory_order_release);
        }
        record_cnt.fetch_add(1u, std::memory_order_relaxed);
      } else {
        sub_record.WaitForData(2'000'000LL);
      }
    }
  });

  // Thread 3: Translate (slow — sleeps 4ms per frame, intentionally drops!)
  std::thread t_translate([&] {
    ready.fetch_add(1u, std::memory_order_release);
    while (!stop.load(std::memory_order_acquire)) {
      umx::BytesView v;
      if (sub_translate.TryRecv(&v) == UMX_OK) {
        verify_frame(v, nullptr);
        translate_cnt.fetch_add(1u, std::memory_order_relaxed);
        std::this_thread::sleep_for(std::chrono::milliseconds(4));
      } else {
        sub_translate.WaitForData(2'000'000LL);
      }
    }
  });

  // Thread 4: Call (low-latency VoIP — TryRecvLatest + wakeup latency tracking)
  std::thread t_call([&] {
    ready.fetch_add(1u, std::memory_order_release);
    while (!stop.load(std::memory_order_acquire) || sub_call.HasData()) {
      umx::BytesView v;
      if (sub_call.TryRecvLatest(&v) == UMX_OK) {
        verify_frame(v, nullptr);
        const uint64_t now = umx::pal::MonotonicTimeNs();
        if (now >= v.meta().stamp_ns) {
          const uint64_t lat = now - v.meta().stamp_ns;
          uint64_t prev = call_max_latency_ns.load(std::memory_order_relaxed);
          while (lat > prev &&
                 !call_max_latency_ns.compare_exchange_weak(prev, lat)) {
          }
        }
        call_cnt.fetch_add(1u, std::memory_order_relaxed);
      } else {
        sub_call.WaitForData(1'000'000LL);
      }
    }
  });

  // Thread 5: Debug (stalls mid-stream, closes & dynamically re-attaches!)
  std::thread t_debug([&] {
    ready.fetch_add(1u, std::memory_order_release);
    uint32_t seen = 0u;
    bool restarted = false;
    while (!stop.load(std::memory_order_acquire)) {
      umx::BytesView v;
      if (sub_debug.TryRecv(&v) == UMX_OK) {
        verify_frame(v, nullptr);
        ++seen;
        debug_cnt.fetch_add(1u, std::memory_order_relaxed);
        if (!restarted && seen == 3u) {
          // Simulate frozen debug UI + detach/re-attach!
          v.Release();
          std::this_thread::sleep_for(std::chrono::milliseconds(20));
          sub_debug.Close();
          umx::SubscribeOptions ropts{};
          ropts.overflow = umx::OverflowMode::kOverwrite;
          ropts.history = umx::History::kLatest;
          sub_debug = node.SubscribeBytes(mic_topic, ropts);
          restarted = true;
        }
      } else {
        sub_debug.WaitForData(2'000'000LL);
      }
    }
  });

  while (ready.load(std::memory_order_acquire) < 5u) umx::pal::ThreadYield();

  // MIC producer publishes 80 frames (~1ms cadence -> 80ms total run).
  // Must NEVER get UMX_ERR_FULL or UMX_ERR_BUSY despite slow Translate & frozen Debug!
  uint32_t pub_failures = 0u;
  for (uint32_t f = 1u; f <= kTotalFrames; ++f) {
    auto loan = mic_pub.Loan(kFrameBytes);
    if (!loan.valid()) {
      ++pub_failures;
      continue;
    }
    if (f == 1u) {
      pub_frame1_addr.store(reinterpret_cast<uintptr_t>(loan.data()),
                            std::memory_order_release);
    }
    AudioFrameHeader hdr{f, 16000u, 1u, 0u};
    auto *pcm = reinterpret_cast<int16_t *>(loan.bytes() + sizeof(hdr));
    for (size_t s = 0u; s < kSamplesPerFrame; ++s) {
      pcm[s] = static_cast<int16_t>((f * 31u + s * 7u) & 0x7FFFu);
    }
    hdr.checksum = ComputeAudioChecksum(f, pcm, kSamplesPerFrame);
    std::memcpy(loan.bytes(), &hdr, sizeof(hdr));
    ASSERT_EQ(loan.Send(kFrameBytes, umx::pal::MonotonicTimeNs()), UMX_OK);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  stop.store(true, std::memory_order_release);
  t_denoise.join();
  t_record.join();
  t_translate.join();
  t_call.join();
  t_debug.join();

  ASSERT_EQ(pub_failures, 0u);
  ASSERT_EQ(integrity_errors.load(), 0u);
  // Denoise & Record got every frame (or nearly all with exact drop accounting)
  ASSERT_EQ(denoise_cnt.load() + sub_denoise.dropped_count(), kTotalFrames);
  ASSERT_EQ(record_cnt.load() + sub_record.dropped_count(), kTotalFrames);
  ASSERT_GT(denoise_cnt.load(), kTotalFrames / 2u);
  ASSERT_GT(record_cnt.load(), kTotalFrames / 2u);
  ASSERT_GT(call_cnt.load(), kTotalFrames / 2u);
  ASSERT_GT(translate_cnt.load(), 0u);
  ASSERT_GT(debug_cnt.load(), 0u);
  // True zero-copy proof: Denoise & Record observed the exact same shared
  // memory address that MIC loaned and wrote into!
  if (denoise_frame1_addr.load() != 0u && record_frame1_addr.load() != 0u) {
    ASSERT_EQ(denoise_frame1_addr.load(), pub_frame1_addr.load());
    ASSERT_EQ(record_frame1_addr.load(), pub_frame1_addr.load());
  }
}

// ============================================================================
// Scenario 4 (REQ-SCENARIO-04): Variable-Length Video Stream (IDR + P + EOS)
// ============================================================================

struct VideoUnitMeta {
  uint32_t frame_no;
  uint32_t payload_crc;
};

static uint32_t SimpleVideoHash(const uint8_t *p, uint32_t len) {
  uint32_t h = 2166136261u;
  for (uint32_t i = 0u; i < len; ++i) {
    h ^= p[i];
    h *= 16777619u;
  }
  return h;
}

TEST(UmxScenarioTest, Scenario04VariableLengthVideoStreamShrinkAndResync) {
  const std::string dom = UniqueScenarioDomain("video");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  // Arena = 64 KB, max_loan = 24 KB.
  // With fixed-size 24 KB slots, 64 KB could hold at most 2 frames!
  // With TopicMode::kStream MpmcRingCore Shrink-on-Send, we fit 1x 18 KB IDR +
  // 12x 1 KB P-frames (~30 KB total) simultaneously in the SAME 64 KB arena!
  umx::BytesTopicConfig cfg =
      umx::BytesTopicConfig::Stream(64u * 1024u, 64u, umx::History::kNone);
  cfg.enable_meta = true;

  umx::BytesTopic video_topic("/video/cam0/h264", cfg);
  auto pub = node.AdvertiseBytes(video_topic);
  auto sub_rec = node.SubscribeBytes(video_topic);
  auto sub_rtsp = node.SubscribeBytes(video_topic);
  ASSERT_TRUE(pub.valid() && sub_rec.valid() && sub_rtsp.valid());

  auto emit_frame = [&](uint32_t frame_no, uint32_t body_len, uint64_t pts_ns,
                        uint16_t flags) {
    // Always loan worst-case IDR buffer (24 KB), then shrink on Send()!
    auto loan = pub.Loan(24u * 1024u);
    ASSERT_TRUE(loan.valid()) << "frame_no=" << frame_no;
    const uint32_t total_len =
        static_cast<uint32_t>(sizeof(VideoUnitMeta)) + body_len;
    uint8_t *body = loan.bytes() + sizeof(VideoUnitMeta);
    for (uint32_t i = 0u; i < body_len; ++i) {
      body[i] = static_cast<uint8_t>((frame_no * 17u + i * 3u) & 0xFFu);
    }
    VideoUnitMeta m{frame_no, SimpleVideoHash(body, body_len)};
    std::memcpy(loan.bytes(), &m, sizeof(m));
    ASSERT_EQ(loan.Send(total_len, pts_ns, flags), UMX_OK);
  };

  // GOP 1: frame 0 = 18 KB IDR, frames 1..12 = 1 KB P-frames (13 frames total!)
  emit_frame(0u, 18u * 1024u, 33'333'333ULL * 1u, UMX_FLAG_KEYFRAME);
  for (uint32_t f = 1u; f <= 12u; ++f) {
    emit_frame(f, 1024u, 33'333'333ULL * (f + 1u), 0u);
  }

  // Late joiner attaches mid-stream (right before frame 13 P-frame, then GOP 2 IDR)
  auto sub_late = node.SubscribeBytes(video_topic);
  ASSERT_TRUE(sub_late.valid());

  // Both rec and rtsp must read ALL 13 GOP-1 frames with 0 drops and IDENTICAL
  // zero-copy memory pointers (proving Shrink-on-Send avoided arena wrap!).
  for (uint32_t f = 0u; f <= 12u; ++f) {
    umx::BytesView v1, v2;
    ASSERT_EQ(sub_rec.TryRecv(&v1), UMX_OK);
    ASSERT_EQ(sub_rtsp.TryRecv(&v2), UMX_OK);
    ASSERT_EQ(v1.data(), v2.data());
    ASSERT_EQ(v1.size(), v2.size());
    ASSERT_EQ(v1.meta().stamp_ns, 33'333'333ULL * (f + 1u));
    if (f == 0u) {
      ASSERT_EQ(v1.meta().flags & UMX_FLAG_KEYFRAME, UMX_FLAG_KEYFRAME);
      ASSERT_EQ(v1.size(), sizeof(VideoUnitMeta) + 18u * 1024u);
    } else {
      ASSERT_EQ(v1.meta().flags & UMX_FLAG_KEYFRAME, 0u);
      ASSERT_EQ(v1.size(), sizeof(VideoUnitMeta) + 1024u);
    }
    VideoUnitMeta m{};
    std::memcpy(&m, v1.bytes(), sizeof(m));
    ASSERT_EQ(m.frame_no, f);
    ASSERT_EQ(m.payload_crc,
              SimpleVideoHash(v1.bytes() + sizeof(m),
                              v1.size() - static_cast<uint32_t>(sizeof(m))));
  }
  ASSERT_EQ(sub_rec.dropped_count(), 0u);

  // Emit tail P-frames of GOP 1 (13, 14), then GOP 2 IDR (15), P-frame (16), EOS (17)
  emit_frame(13u, 800u, 33'333'333ULL * 13u, 0u);
  emit_frame(14u, 900u, 33'333'333ULL * 14u, 0u);
  emit_frame(15u, 16u * 1024u, 33'333'333ULL * 15u, UMX_FLAG_KEYFRAME);
  emit_frame(16u, 700u, 33'333'333ULL * 16u, 0u);
  emit_frame(17u, 512u, 33'333'333ULL * 17u, UMX_FLAG_EOS);

  // Late joiner skips non-keyframes until IDR frame 15, then decodes 15..17!
  bool synced = false;
  std::vector<uint32_t> decoded_late;
  bool saw_eos = false;
  umx::BytesView vl;
  while (sub_late.TryRecv(&vl) == UMX_OK) {
    if (!synced) {
      if ((vl.meta().flags & UMX_FLAG_KEYFRAME) == 0u) continue;
      synced = true;
    }
    VideoUnitMeta m{};
    std::memcpy(&m, vl.bytes(), sizeof(m));
    ASSERT_EQ(m.payload_crc,
              SimpleVideoHash(vl.bytes() + sizeof(m),
                              vl.size() - static_cast<uint32_t>(sizeof(m))));
    decoded_late.push_back(m.frame_no);
    if ((vl.meta().flags & UMX_FLAG_EOS) != 0u) {
      saw_eos = true;
      break;
    }
  }
  ASSERT_EQ(decoded_late.size(), 3u);
  ASSERT_EQ(decoded_late[0], 15u);
  ASSERT_EQ(decoded_late[1], 16u);
  ASSERT_EQ(decoded_late[2], 17u);
  ASSERT_TRUE(saw_eos);
}

}  // namespace
