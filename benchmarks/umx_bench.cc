#include <umx/topic.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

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

struct LatencyPct {
  int64_t p50_ns;
  int64_t p99_ns;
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

template <typename Fn>
LatencyPct MeasurePercentiles(uint32_t samples, Fn &&fn) {
  std::vector<int64_t> lat(samples, 0);
  for (uint32_t i = 0u; i < samples; ++i) {
    auto t0 = std::chrono::steady_clock::now();
    fn(i);
    auto t1 = std::chrono::steady_clock::now();
    lat[i] = std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
  }
  std::sort(lat.begin(), lat.end());
  size_t n = lat.size();
  return LatencyPct{lat[(n * 50u) / 100u], lat[(n * 99u) / 100u]};
}

}  // namespace

int main(int argc, char **argv) {
  bool check_mode = false;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--check") == 0) check_mode = true;
  }

  constexpr uint32_t kIters      = 100000u;
  constexpr uint32_t kPctSamples = 10000u;
  int check_rc = 0;
  auto check_metric = [&](const char *name, bool ok, double val, const char *limit) {
    if (check_mode && !ok) {
      std::fprintf(stderr, "[BENCH_CHECK_FAIL] %s = %.2f (expected %s)\n", name, val, limit);
      check_rc = 1;
    }
  };

  {
    umx::Topic<BenchPod, 1> st;
    auto pub = umx::Advertise(st);
    auto sub = umx::Subscribe(st);
    BenchPod in{1u, 2u, 3u, 4u}, out{};
    double pub_ns = MeasureNsPerOp(kIters, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
    });
    LatencyPct pub_pct = MeasurePercentiles(kPctSamples, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
    });
    double get_ns = MeasureNsPerOp(kIters, [&](uint32_t) {
      (void)umx::StateGet(st, &out);
    });
    (void)sub;
    std::printf("STATE_PP   pub=%.1f ns/op (p50=%lld p99=%lld ns)  state_get=%.1f ns/op\n",
                pub_ns, static_cast<long long>(pub_pct.p50_ns),
                static_cast<long long>(pub_pct.p99_ns), get_ns);
    check_metric("STATE_PP.pub_ns", pub_ns < 10000.0, pub_ns, "< 10000 ns/op");
    check_metric("STATE_PP.state_get_ns", get_ns < 10000.0, get_ns, "< 10000 ns/op");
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
    check_metric("STATE_OBJ.pub_ns", pub_ns < 50000.0, pub_ns, "< 50000 ns/op");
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
    LatencyPct pct = MeasurePercentiles(kPctSamples, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
      (void)sub.TryRecv(&out);
    });
    std::printf("Q_OVERWRITE roundtrip=%.1f ns/op (p50=%lld p99=%lld ns)\n",
                pub_ns, static_cast<long long>(pct.p50_ns),
                static_cast<long long>(pct.p99_ns));
    check_metric("Q_OVERWRITE.roundtrip_ns", pub_ns < 20000.0, pub_ns, "< 20000 ns/op");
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
    LatencyPct pct = MeasurePercentiles(kPctSamples, [&](uint32_t i) {
      in.a = i;
      (void)pub.Publish(in);
      (void)sub.TryRecv(&out);
    });
    std::printf("Q_LOSSLESS  roundtrip=%.1f ns/op (p50=%lld p99=%lld ns)\n",
                ns, static_cast<long long>(pct.p50_ns),
                static_cast<long long>(pct.p99_ns));
    check_metric("Q_LOSSLESS.roundtrip_ns", ns < 20000.0, ns, "< 20000 ns/op");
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
    check_metric("Q_COMPETING.roundtrip_ns", ns < 20000.0, ns, "< 20000 ns/op");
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
    check_metric("BYTES_LOAN_VIEW.roundtrip_ns", ns < 30000.0, ns, "< 30000 ns/op");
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
    check_metric("ARMED_WAKEUP_RT.cnt", cnt.load() == kWakeIters,
                 static_cast<double>(cnt.load()), "== 1000");
  }

  /* Multi-threaded 4P1C Overwrite throughput */
  {
    constexpr uint32_t kProducers = 4u;
    constexpr uint32_t kPerProd   = 50000u;
    constexpr uint32_t kTotalPub  = kProducers * kPerProd;
    umx::Topic<BenchPod, 128, umx::Mode::kOverwrite> ovw;
    auto sub = umx::Subscribe(ovw, umx::Start::kOldest);
    std::atomic<bool> go{false};
    std::atomic<uint32_t> producers_done{0u};
    std::atomic<uint32_t> recv_cnt{0u};

    std::vector<std::thread> writers;
    writers.reserve(kProducers);
    for (uint32_t p = 0u; p < kProducers; ++p) {
      writers.emplace_back([&, p]() {
        auto pub = umx::Advertise(ovw);
        while (!go.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        BenchPod item{p, 0u, 1u, 2u};
        for (uint32_t i = 0u; i < kPerProd; ++i) {
          item.b = i;
          while (pub.Publish(item) == umx::Err::kBusy) {
            std::this_thread::yield();
          }
        }
        producers_done.fetch_add(1u, std::memory_order_release);
      });
    }

    std::thread reader([&]() {
      BenchPod out{};
      uint32_t n = 0u;
      while (producers_done.load(std::memory_order_acquire) < kProducers || sub.HasData()) {
        if (sub.TryRecv(&out) == umx::Err::kOk) {
          ++n;
        } else {
          std::this_thread::yield();
        }
      }
      recv_cnt.store(n, std::memory_order_release);
    });

    auto t0 = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);
    for (auto &w : writers) w.join();
    reader.join();
    auto t1 = std::chrono::steady_clock::now();
    double sec = std::chrono::duration<double>(t1 - t0).count();
    double mops = (static_cast<double>(kTotalPub) / 1e6) / (sec > 0.0 ? sec : 1e-9);
    std::printf("MT_4P1C_OVERWRITE  %.2f Mops/s (pub=%u recv=%u dropped_bytes=%u)\n",
                mops, kTotalPub, recv_cnt.load(std::memory_order_acquire),
                sub.DroppedBytes());
    check_metric("MT_4P1C_OVERWRITE.mops", mops > 0.05, mops, "> 0.05 Mops/s");
  }

  /* Multi-threaded 2P2C Competing queue throughput */
  {
    constexpr uint32_t kProducers = 2u;
    constexpr uint32_t kConsumers = 2u;
    constexpr uint32_t kPerProd   = 50000u;
    constexpr uint32_t kTotalMsgs = kProducers * kPerProd;
    umx::Topic<BenchPod, 128, umx::Mode::kCompeting> cq;
    std::atomic<bool> go{false};
    std::atomic<uint32_t> consumed{0u};

    std::vector<std::thread> writers;
    std::vector<std::thread> readers;
    writers.reserve(kProducers);
    readers.reserve(kConsumers);
    for (uint32_t p = 0u; p < kProducers; ++p) {
      writers.emplace_back([&, p]() {
        auto pub = umx::Advertise(cq);
        while (!go.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
        BenchPod item{p, 0u, 3u, 4u};
        for (uint32_t i = 0u; i < kPerProd; ++i) {
          item.b = i;
          while (pub.Publish(item) == umx::Err::kFull) {
            std::this_thread::yield();
          }
        }
      });
    }
    for (uint32_t c = 0u; c < kConsumers; ++c) {
      readers.emplace_back([&]() {
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        BenchPod out{};
        while (consumed.load(std::memory_order_acquire) < kTotalMsgs) {
          if (sub.TryRecv(&out) == umx::Err::kOk) {
            consumed.fetch_add(1u, std::memory_order_acq_rel);
          } else {
            std::this_thread::yield();
          }
        }
      });
    }

    auto t0 = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);
    for (auto &w : writers) w.join();
    for (auto &r : readers) r.join();
    auto t1 = std::chrono::steady_clock::now();
    double sec = std::chrono::duration<double>(t1 - t0).count();
    double mops = (static_cast<double>(kTotalMsgs) / 1e6) / (sec > 0.0 ? sec : 1e-9);
    std::printf("MT_2P2C_COMPETING  %.2f Mops/s (msgs=%u)\n",
                mops, consumed.load(std::memory_order_acquire));
    check_metric("MT_2P2C_COMPETING.msgs",
                 consumed.load(std::memory_order_acquire) == kTotalMsgs,
                 static_cast<double>(consumed.load(std::memory_order_acquire)), "== 100000");
    check_metric("MT_2P2C_COMPETING.mops", mops > 0.05, mops, "> 0.05 Mops/s");
  }

  if (check_mode && check_rc == 0) {
    std::printf("[BENCH_CHECK_PASS] All latency, throughput, and correctness gates passed.\n");
  }
  return check_rc;
}

