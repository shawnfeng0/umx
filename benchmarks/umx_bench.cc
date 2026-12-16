#include <umx/topic.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>

namespace {

struct BenchPod {
  uint64_t a;
  uint64_t b;
  uint64_t c;
  uint64_t d;
};

struct BenchObj {
  uint64_t    id = 0u;
  std::string text;
  BenchObj() = default;
  BenchObj(uint64_t i, const char *s) : id(i), text(s) {}
};

template <typename Fn>
double MeasureNsPerOp(uint32_t iters, Fn &&fn) {
  auto t0 = std::chrono::steady_clock::now();
  for (uint32_t i = 0u; i < iters; ++i) {
    fn(i);
  }
  auto t1 = std::chrono::steady_clock::now();
  double total_ns = static_cast<double>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
  return total_ns / static_cast<double>(iters);
}

}  // namespace

int main() {
  constexpr uint32_t kIters = 100000u;

  {
    umx::Topic<BenchPod, 1> st;
    auto pub = umx::Advertise(st);
    auto sub = umx::Subscribe(st);
    BenchPod in{1u, 2u, 3u, 4u}, out{};
    double pub_ns = MeasureNsPerOp(kIters, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
    });
    double get_ns = MeasureNsPerOp(kIters, [&](uint32_t) {
      (void)umx::StateGet(st, &out);
    });
    (void)sub;
    std::printf("STATE_PP   pub=%.1f ns/op  state_get=%.1f ns/op\n", pub_ns, get_ns);
  }

  {
    umx::Topic<BenchObj, 1> st;
    auto pub = umx::Advertise(st);
    BenchObj out;
    double pub_ns = MeasureNsPerOp(kIters / 10u, [&](uint32_t i) {
      (void)pub.Emplace(i, "bench_obj_payload");
    });
    double get_ns = MeasureNsPerOp(kIters / 10u, [&](uint32_t) {
      (void)umx::StateGet(st, &out);
    });
    std::printf("STATE_OBJ  pub=%.1f ns/op  state_get=%.1f ns/op\n", pub_ns, get_ns);
  }

  {
    umx::Topic<BenchPod, 64, umx::Mode::kOverwrite> ovw;
    auto pub = umx::Advertise(ovw);
    auto sub = umx::Subscribe(ovw);
    BenchPod in{1u, 2u, 3u, 4u}, out{};
    double pub_ns = MeasureNsPerOp(kIters, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
      (void)sub.TryRecv(&out);
    });
    std::printf("Q_OVERWRITE roundtrip=%.1f ns/op\n", pub_ns);
  }

  {
    umx::Topic<BenchPod, 64, umx::Mode::kLossless> lq;
    auto pub = umx::Advertise(lq);
    auto sub = umx::Subscribe(lq);
    BenchPod in{1u, 2u, 3u, 4u}, out{};
    double ns = MeasureNsPerOp(kIters, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
      (void)sub.TryRecv(&out);
    });
    std::printf("Q_LOSSLESS  roundtrip=%.1f ns/op\n", ns);
  }

  {
    umx::Topic<BenchPod, 64, umx::Mode::kCompeting> cq;
    auto pub = umx::Advertise(cq);
    auto sub = umx::Subscribe(cq);
    BenchPod in{1u, 2u, 3u, 4u}, out{};
    double ns = MeasureNsPerOp(kIters, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
      (void)sub.TryRecv(&out);
    });
    std::printf("Q_COMPETING roundtrip=%.1f ns/op\n", ns);
  }

  {
    umx::BytesTopic<2048, umx::Mode::kLossless> bq;
    auto pub = umx::Advertise(bq);
    auto sub = umx::Subscribe(bq);
    double ns = MeasureNsPerOp(kIters, [&](uint32_t i) {
      umx::BytesLoan l;
      if (pub.Loan(64u, &l) == umx::Err::kOk) {
        std::memcpy(l.data(), &i, sizeof(i));
        (void)l.Send(32u);
      }
      umx::BytesView v;
      if (sub.TryRecvView(&v) == umx::Err::kOk) {
        v.Release();
      }
    });
    std::printf("BYTES_LOAN_VIEW roundtrip=%.1f ns/op\n", ns);
  }

  /* Armed wakeup vs un-armed publish sanity timing */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> wt;
    auto pub = umx::Advertise(wt);
    auto sub = umx::Subscribe(wt);
    std::atomic<uint32_t> cnt{0u};
    constexpr uint32_t kWakeIters = 1000u;
    std::thread rx([&]() {
      uint32_t v = 0u;
      for (uint32_t i = 0u; i < kWakeIters; ++i) {
        (void)sub.Recv(&v, UMX_WAIT_FOREVER);
        cnt.fetch_add(1u, std::memory_order_release);
      }
    });
    auto t0 = std::chrono::steady_clock::now();
    for (uint32_t i = 1u; i <= kWakeIters; ++i) {
      while (pub.Publish(i) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    rx.join();
    auto t1 = std::chrono::steady_clock::now();
    double us = static_cast<double>(
        std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count());
    std::printf("ARMED_WAKEUP_RT  %.2f us/msg (%u msgs)\n",
                us / static_cast<double>(kWakeIters), cnt.load());
  }

  return 0;
}
