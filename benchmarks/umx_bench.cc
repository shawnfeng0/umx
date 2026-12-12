/**
 * @file umx_bench.cc
 * UMX Latency Micro-Benchmark verifying design redlines (docs/umx_design.md):
 *   1. Intra-process Broadcast (SlotPubSubRingCore) 32B Publish + TryRecv (< 1 us)
 *   2. Intra-process Stream (MpmcRingCore) 32B Publish + TryRecv (< 1 us)
 */

#include <umx/detail/wake.h>
#include <umx/node.h>
#include <umx/topic.h>
#include <umx_pal/pal.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

namespace {

struct SmallPod {
  uint64_t t_send_ns;
  uint32_t seq;
  uint32_t pad;
  float data[4];
};
UMX_ASSERT_WIRE_POD(SmallPod, 32);

struct Percentiles {
  double p50_us;
  double p99_us;
  double p999_us;
  double mean_us;
};

Percentiles ComputeStats(std::vector<uint64_t> &samples_ns) {
  std::sort(samples_ns.begin(), samples_ns.end());
  const size_t n = samples_ns.size();
  double sum = 0.0;
  for (uint64_t v : samples_ns) sum += static_cast<double>(v);
  auto pct = [&](double p) -> double {
    size_t idx = static_cast<size_t>(p * static_cast<double>(n - 1));
    return static_cast<double>(samples_ns[idx]) / 1000.0;
  };
  return Percentiles{pct(0.50), pct(0.99), pct(0.999),
                     (sum / static_cast<double>(n)) / 1000.0};
}

void PrintRow(const char *label, const Percentiles &s, const char *budget) {
  std::printf("%-46s | P50: %6.3f us | P99: %6.3f us | P99.9: %6.3f us | mean: %6.3f us | target: %s\n",
              label, s.p50_us, s.p99_us, s.p999_us, s.mean_us, budget);
}

void BenchIntraProcess(const char *label, const char *path,
                       const umx::TopicConfig &cfg) {
  umx::NodeOptions opts{};
  opts.domain = "bench_inproc";
  umx::Node node(opts);

  const umx::Topic<SmallPod> kTopic(path, cfg);

  auto pub = node.Advertise(kTopic);
  auto sub = node.Subscribe(kTopic);

  constexpr int kWarmup = 5000;
  constexpr int kIters = 100000;

  SmallPod in{};
  SmallPod out{};
  for (int i = 0; i < kWarmup; ++i) {
    in.seq = static_cast<uint32_t>(i);
    (void)pub.Publish(in);
    (void)sub.TryRecv(&out);
  }

  std::vector<uint64_t> lat_ns;
  lat_ns.reserve(kIters);
  for (int i = 0; i < kIters; ++i) {
    in.seq = static_cast<uint32_t>(i);
    const uint64_t t0 = umx::pal::MonotonicTimeNs();
    (void)pub.Publish(in);
    (void)sub.TryRecv(&out);
    const uint64_t t1 = umx::pal::MonotonicTimeNs();
    lat_ns.push_back(t1 - t0);
  }

  PrintRow(label, ComputeStats(lat_ns), "< 1.0 us");
}

}  // namespace

int main() {
  std::printf("=== UMX Latency Benchmark (WakeSupportsNativeWaitv=%s) ===\n",
              umx::detail::WakeSupportsNativeWaitv() ? "true" : "false");
  BenchIntraProcess("1. Broadcast (SlotPubSub 32B Pub+TryRecv)",
                    "/bench/broadcast",
                    umx::TopicConfig::Broadcast(16u, umx::History::kNone));
  BenchIntraProcess("2. Stream    (MpmcRing   32B Pub+TryRecv)",
                    "/bench/stream",
                    umx::TopicConfig::Stream(16u, umx::History::kNone));
  return 0;
}
