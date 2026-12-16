#include <umx/topic.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

struct Telemetry {
  uint32_t frame_id;
  int32_t  temp_c;
};

struct DispatchJob {
  uint32_t kind;
  uint32_t val;
  bool     stop;
};

struct RawFrameHdr {
  uint32_t magic;
  uint32_t kind;
  uint32_t payload_val;
};

UMX_DEFINE_BYTES(ex_uart_rx, 256, UMX_LOSSLESS);
UMX_DEFINE_TOPIC(ex_telem_state, Telemetry, 1);
UMX_DEFINE_TOPIC(ex_work_pool, DispatchJob, 16, UMX_COMPETING);

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[05_parse_dispatch_pool] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  constexpr uint32_t kWorkers = 2u;
  constexpr uint32_t kPackets = 40u;

  std::atomic<uint32_t> handled{0u};
  std::atomic<uint64_t> job_sum{0u};
  std::atomic<bool>     bad{false};

  std::vector<std::thread> workers;
  for (uint32_t w = 0u; w < kWorkers; ++w) {
    workers.emplace_back([&]() {
      auto ws = umx::Subscribe(UMX_ID(ex_work_pool));
      for (;;) {
        DispatchJob j{};
        if (ws.Recv(&j, UMX_WAIT_FOREVER) != umx::Err::kOk) {
          bad.store(true, std::memory_order_release);
          return;
        }
        if (j.stop) return;
        job_sum.fetch_add(j.val, std::memory_order_relaxed);
        handled.fetch_add(1u, std::memory_order_acq_rel);
      }
    });
  }

  /* Wait briefly so workers attach, or work with queued startup items safely */
  std::thread parser([&]() {
    auto rx_sub = umx::Subscribe(UMX_ID(ex_uart_rx), umx::Start::kOldest);
    auto st_pub = umx::Advertise(UMX_ID(ex_telem_state));
    auto wk_pub = umx::Advertise(UMX_ID(ex_work_pool));
    uint32_t parsed_jobs = 0u;
    while (parsed_jobs < kPackets) {
      umx::BytesView view;
      if (rx_sub.TryRecvView(&view) != umx::Err::kOk) {
        if (rx_sub.Wait(100) != umx::Err::kOk) {
          bad.store(true, std::memory_order_release);
          return;
        }
        continue;
      }
      if (view.size() < sizeof(RawFrameHdr)) {
        bad.store(true, std::memory_order_release);
        return;
      }
      RawFrameHdr hdr{};
      std::memcpy(&hdr, view.data(), sizeof(hdr));
      if (hdr.magic == 0x55AAu && hdr.kind == 1u) {
        (void)st_pub.Publish(Telemetry{parsed_jobs + 1u, static_cast<int32_t>(hdr.payload_val)});
      } else if (hdr.magic == 0x55AAu && hdr.kind == 2u) {
        while (wk_pub.Publish(DispatchJob{hdr.kind, hdr.payload_val, false}) == umx::Err::kFull) {
          std::this_thread::yield();
        }
        ++parsed_jobs;
      }
      view.Release();
    }
    for (uint32_t w = 0u; w < kWorkers; ++w) {
      while (wk_pub.Publish(DispatchJob{0u, 0u, true}) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
  });

  auto rx_pub = umx::Advertise(UMX_ID(ex_uart_rx));
  /* Emit alternating telemetry frames (kind=1) and worker dispatch frames (kind=2) */
  for (uint32_t i = 1u; i <= kPackets; ++i) {
    RawFrameHdr t_pkt{0x55AAu, 1u, 20u + i};
    while (rx_pub.Publish(&t_pkt, sizeof(t_pkt)) == umx::Err::kFull) {
      std::this_thread::yield();
    }
    RawFrameHdr w_pkt{0x55AAu, 2u, i};
    while (rx_pub.Publish(&w_pkt, sizeof(w_pkt)) == umx::Err::kFull) {
      std::this_thread::yield();
    }
  }

  parser.join();
  for (auto &t : workers) t.join();

  Telemetry latest{};
  EX_CHECK(!bad.load(std::memory_order_acquire));
  EX_CHECK(umx::StateGet(UMX_ID(ex_telem_state), &latest) == umx::Err::kOk);
  EX_CHECK(latest.temp_c == static_cast<int32_t>(20u + kPackets));
  EX_CHECK(handled.load(std::memory_order_acquire) == kPackets);
  uint64_t expected_sum = static_cast<uint64_t>(kPackets) * (kPackets + 1u) / 2u;
  EX_CHECK(job_sum.load(std::memory_order_acquire) == expected_sum);

  std::printf("05_parse_dispatch_pool PASS (telem=%d C, jobs=%u, sum=%llu)\n",
              latest.temp_c, handled.load(), static_cast<unsigned long long>(expected_sum));
  return 0;
}
