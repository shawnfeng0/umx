#include <umx/topic.hpp>

#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstdint>
#include <mutex>
#include <thread>

struct AlertMsg {
  uint32_t code;
};

UMX_DEFINE_TOPIC(ex_alerts, AlertMsg, 8, UMX_LOSSLESS);

struct WakeSync {
  std::mutex              mtx;
  std::condition_variable cv;
  bool                    dirty = false;
  std::atomic<bool>       stop{false};
};

static void alert_wake_hook(void *ctx) {
  auto *ws = static_cast<WakeSync *>(ctx);
  std::lock_guard<std::mutex> lk(ws->mtx);
  ws->dirty = true;
  ws->cv.notify_one();
}

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[06_external_callback_thread] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  WakeSync ws;
  std::atomic<uint32_t> cb_count{0u};
  std::atomic<uint64_t> cb_sum{0u};

  auto sub = umx::Subscribe(UMX_ID(ex_alerts), umx::Start::kOldest);

  std::thread cb_thread([&]() {
    umx_waker_reg_t reg = UMX_WAKER_REG_INIT;
    if (umx_attach_waker(sub.native_handle(), alert_wake_hook, &ws, &reg) != UMX_OK) return;

    for (;;) {
      AlertMsg msg{};
      while (sub.TryRecv(&msg) == umx::Err::kOk) {
        cb_sum.fetch_add(msg.code, std::memory_order_relaxed);
        cb_count.fetch_add(1u, std::memory_order_acq_rel);
      }
      if (ws.stop.load(std::memory_order_acquire) && !sub.HasData()) break;

      {
        std::lock_guard<std::mutex> lk(ws.mtx);
        ws.dirty = false;
      }
      if (umx_rearm_waker(&reg) != UMX_OK) break;
      if (sub.HasData() || ws.stop.load(std::memory_order_acquire)) continue;

      std::unique_lock<std::mutex> lk(ws.mtx);
      ws.cv.wait(lk, [&]() { return ws.dirty || ws.stop.load(std::memory_order_acquire); });
    }
    (void)umx_detach_waker(&reg);
  });

  auto pub = umx::Advertise(UMX_ID(ex_alerts));
  constexpr uint32_t kMsgs = 32u;
  for (uint32_t i = 1u; i <= kMsgs; ++i) {
    while (pub.Publish(AlertMsg{i}) == umx::Err::kFull) {
      std::this_thread::yield();
    }
  }

  while (cb_count.load(std::memory_order_acquire) < kMsgs) {
    std::this_thread::yield();
  }
  {
    std::lock_guard<std::mutex> lk(ws.mtx);
    ws.stop.store(true, std::memory_order_release);
    ws.dirty = true;
    ws.cv.notify_one();
  }
  cb_thread.join();

  uint64_t expected = static_cast<uint64_t>(kMsgs) * (kMsgs + 1u) / 2u;
  EX_CHECK(cb_count.load() == kMsgs);
  EX_CHECK(cb_sum.load() == expected);

  std::printf("06_external_callback_thread PASS (callbacks=%u, sum=%llu)\n",
              cb_count.load(), static_cast<unsigned long long>(cb_sum.load()));
  return 0;
}
