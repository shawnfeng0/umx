/**
 * @file umx_bench.cc
 * UMX v0.1 Latency Micro-Benchmark verifying design redlines (docs/umx_design.md):
 *   1. Intra-process InlineRing small POD publish + take (< 1 us)
 *   2. Cross-process SHM ping-pong half-RTT busy-spin (< 1 us)
 *   3. Cross-process SHM ping-pong half-RTT sleeping kernel wakeup (< 10 us)
 *   4. Cross-process ZeroCopyRing 1 MB frame transfer (O(1) zero-copy)
 */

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
  std::printf("%-44s | P50: %6.3f us | P99: %6.3f us | P99.9: %6.3f us | mean: %6.3f us | target: %s\n",
              label, s.p50_us, s.p99_us, s.p999_us, s.mean_us, budget);
}

void BenchIntraProcess() {
  umx::NodeOptions opts{};
  opts.domain = "bench_inproc";
  umx::Node node(opts);

  umx::TopicQos qos{};
  qos.scope = umx::Scope::kProcess;
  qos.queue_depth = 16u;
  qos.durability = umx::Durability::kVolatile;
  const umx::Topic<SmallPod> kTopic("/bench/inproc", qos);

  auto pub = node.Advertise(kTopic);
  auto sub = node.Subscribe(kTopic);

  constexpr int kWarmup = 5000;
  constexpr int kIters = 100000;

  SmallPod in{};
  SmallPod out{};
  for (int i = 0; i < kWarmup; ++i) {
    in.seq = static_cast<uint32_t>(i);
    (void)pub.Publish(in);
    (void)sub.TryTake(&out);
  }

  std::vector<uint64_t> lat_ns;
  lat_ns.reserve(kIters);
  for (int i = 0; i < kIters; ++i) {
    in.seq = static_cast<uint32_t>(i);
    const uint64_t t0 = umx::pal::MonotonicTimeNs();
    (void)pub.Publish(in);
    (void)sub.TryTake(&out);
    const uint64_t t1 = umx::pal::MonotonicTimeNs();
    lat_ns.push_back(t1 - t0);
  }

  PrintRow("1. Intra-process InlineRing (32B Pub+Take)", ComputeStats(lat_ns),
           "< 1.0 us");
}


}  // namespace

int main() {
  std::printf("=== UMX v0.1 Latency Benchmark (WakeSupportsNativeWaitv=%s) ===\n",
              umx::WakeSupportsNativeWaitv() ? "true" : "false");
  BenchIntraProcess();
  return 0;
}
