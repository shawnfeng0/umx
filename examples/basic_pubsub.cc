/**
 * @file basic_pubsub.cc
 * Demonstrates UMX core ergonomics:
 *   1. Compile-time Topic<T> & TopicGroup<T> contracts (zero codegen)
 *   2. Zero-copy Loan<T> publishing
 *   3. Three-in-one zero-thread EventLoop (OnData + OnDataWithDeadline + AddPeriodic)
 *   4. DefaultNode free-function umx::Advertise / umx::Subscribe ergonomics
 */

#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic.h>
#include <umx_pal/pal.h>

#include <cstdio>
#include <cstring>

struct ImuSample {
  static constexpr uint32_t kSchemaVersion = 1u;
  uint32_t seq;
  float gyro_rad_s[3];
  float accel_m_s2[3];
};
UMX_ASSERT_WIRE_POD(ImuSample, 28);

static constexpr umx::TopicConfig kImuCfg = {8u, 0u};

static constexpr umx::TopicGroup<ImuSample> kImuGroup("/sensor/imu", kImuCfg);
static constexpr umx::Topic<ImuSample> kQuickTopic("/demo/quick_imu", kImuCfg);

int main() {
  // ---- Part 1: Explicit Node + TopicGroup + EventLoop (Zero Background Threads) ----
  umx::NodeOptions opts{};
  opts.domain = "example_basic";
  umx::Node node(opts);
  if (!node) {
    std::printf("Node init failed: %s\n", umx_strerror(node.error()));
    return 1;
  }

  auto pub0 = node.Advertise(kImuGroup[0]);
  auto sub0 = node.Subscribe(kImuGroup[0]);
  if (!pub0 || !sub0) {
    return 1;
  }

  umx::EventLoop loop;
  int received = 0;
  int ticks = 0;

  loop.OnDataWithDeadline(
      sub0, 100ULL * umx::pal::kNsPerMs,
      [&](const ImuSample &s, const umx::SampleMeta &meta) {
        ++received;
        std::printf("[OnData] seq=%u az=%.2f len=%u\n", s.seq,
                    static_cast<double>(s.accel_m_s2[2]), meta.payload_len);
      },
      []() { std::printf("[Watchdog] IMU stream timed out!\n"); });

  loop.AddPeriodic(10ULL * umx::pal::kNsPerMs, [&]() {
    ++ticks;
    auto loan = pub0.Loan();
    if (loan) {
      loan->seq = static_cast<uint32_t>(ticks);
      loan->gyro_rad_s[0] = 0.01f * static_cast<float>(ticks);
      loan->accel_m_s2[2] = 9.81f;
      (void)loan.Send();
    }
    if (ticks >= 3) {
      loop.Stop();
    }
  });

  (void)loop.Run();
  std::printf("EventLoop finished cleanly: ticks=%d received=%d\n", ticks,
              received);

  // ---- Part 2: Process-wide DefaultNode() Free-Function Publish / TryRecvLatest ----
  auto quick_pub = umx::Advertise(kQuickTopic);
  auto quick_sub = umx::Subscribe(kQuickTopic);
  if (quick_pub && quick_sub) {
    (void)quick_pub.Publish(ImuSample{42u, {0, 0, 0}, {0, 0, 9.81f}});
    ImuSample snap{};
    if (quick_sub.TryRecvLatest(&snap) == UMX_OK) {
      std::printf("[DefaultNodeRecv] seq=%u az=%.2f\n", snap.seq,
                  static_cast<double>(snap.accel_m_s2[2]));
    }
  }
  return 0;
}
