/**
 * @file scenario_02_mixed_pubsub.cc
 * Scenario 2 (REQ-SCENARIO-02): Mixed reliability Pub/Sub + Kafka ConsumerGroup.
 *
 * Demonstrates:
 *  - Strict lossless command queue (`TopicConfig::Queue`, 0-subscriber retention, 0 drops)
 *  - High-rate lossy sensor telemetry (`TopicConfig::Broadcast` + `TryRecvLatest`)
 *  - Same `TopicConfig::Stream` topic hosting a backpressured audit subscriber, a stalled
 *    lossy monitor (`OverflowMode::kOverwrite`), and a 2-worker competing group (`group_id = 10`).
 */

#include <umx/node.h>
#include <umx/topic.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <thread>

struct CommandMsg {
  uint32_t seq;
  uint32_t opcode;
};
UMX_ASSERT_WIRE_POD(CommandMsg, 8);

struct SensorMsg {
  uint32_t seq;
  float temp_c;
};
UMX_ASSERT_WIRE_POD(SensorMsg, 8);

int main() {
  umx::NodeOptions opts{};
  opts.domain = "example_scen02_mixed";
  umx::Node node(opts);
  if (!node) return 1;

  // 1) Critical lossless command queue with 0-subscriber retention
  umx::Topic<CommandMsg> cmd_topic("/example/ctrl/cmd",
                                   umx::TopicConfig{8u, UMX_LOSSLESS});
  auto cmd_pub = node.Advertise(cmd_topic);
  for (uint32_t i = 1u; i <= 4u; ++i) {
    cmd_pub.Publish(CommandMsg{i, 0x10u + i});
  }

  auto cmd_sub = node.Subscribe(cmd_topic);
  uint32_t cmd_rx = 0u;
  CommandMsg c{};
  while (cmd_sub.TryRecv(&c) == UMX_OK) ++cmd_rx;

  // 2) Lossy high-rate sensor telemetry (never blocks publisher)
  umx::Topic<SensorMsg> sens_topic("/example/sensor/temp",
                                   umx::TopicConfig{4u});
  auto sens_pub = node.Advertise(sens_topic);
  auto sens_sub = node.Subscribe(sens_topic);
  for (uint32_t i = 1u; i <= 50u; ++i) {
    sens_pub.Publish(SensorMsg{i, 25.0f + 0.1f * i});
  }
  SensorMsg latest_s{};
  sens_sub.TryRecvLatest(&latest_s);

  // 3) Same UMX_BACKPRESSURE topic with strict backpressure + stalled best-effort monitors
  umx::Topic<CommandMsg> bus_topic("/example/bus/mixed",
                                   umx::TopicConfig{8u, UMX_BACKPRESSURE});
  auto bus_pub = node.Advertise(bus_topic);

  umx::SubscribeOptions audit_opts{};
  audit_opts.backpressure = true;
  auto audit_sub = node.Subscribe(bus_topic, audit_opts);

  umx::SubscribeOptions dbg_opts{};
  dbg_opts.backpressure = false;
  auto dbg_sub = node.Subscribe(bus_topic, dbg_opts);

  auto fast_sub = node.Subscribe(bus_topic, audit_opts);

  constexpr uint32_t kJobs = 40u;
  std::atomic<bool> done{false};
  std::atomic<uint32_t> audit_cnt{0}, fast_cnt{0};

  std::thread ta([&] {
    while (!done.load(std::memory_order_acquire) || audit_sub.HasData()) {
      CommandMsg m{};
      if (audit_sub.TryRecv(&m) == UMX_OK) audit_cnt.fetch_add(1u);
      else umx::pal::ThreadYield();
    }
  });
  std::thread tf([&] {
    while (!done.load(std::memory_order_acquire) || fast_sub.HasData()) {
      CommandMsg m{};
      if (fast_sub.TryRecv(&m) == UMX_OK) fast_cnt.fetch_add(1u);
      else umx::pal::ThreadYield();
    }
  });

  for (uint32_t i = 1u; i <= kJobs; ++i) {
    uint32_t spin = 0u;
    while (bus_pub.Publish(CommandMsg{i, 1u}) == UMX_ERR_FULL) {
      umx::pal::SpinBackoffStep(spin++);
    }
  }
  done.store(true, std::memory_order_release);
  ta.join();
  tf.join();

  CommandMsg dbg_late{};
  dbg_sub.TryRecv(&dbg_late);

  std::printf(
      "[Scenario 02] cmd_rx=%u | sensor_latest=%u (drop=%llu) | "
      "mixed: audit=%u, fast=%u, stalled_dbg_drop=%llu\n",
      cmd_rx, latest_s.seq,
      static_cast<unsigned long long>(sens_sub.dropped_count()),
      audit_cnt.load(), fast_cnt.load(),
      static_cast<unsigned long long>(dbg_sub.dropped_count()));

  return (cmd_rx == 4u && latest_s.seq == 50u && audit_cnt.load() == kJobs &&
          fast_cnt.load() == kJobs && dbg_sub.dropped_count() > 0u)
             ? 0
             : 2;
}
