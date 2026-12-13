/**
 * @file unified_topics_demo.cc
 * Showcases UMX v0.1 unified Topic & six-engine routing:
 *   1. SnapU32 (`depth=1`, POD <= 4 B) with constant `UMX_INIT` + `umx::Get`
 *   2. SnapPod (`depth=1`, POD > 4 B) with lambda `UMX_INIT` + `umx::Get`
 *   3. SnapObj (`depth=1`, `std::shared_ptr<const AppConfig>`) lock-free swap + `Get`
 *   4. ObjRing (`depth=4, UMX_LOSSLESS`, move-only `std::unique_ptr<Job>`)
 *   5. BytesTopic + `umx::WaitAny(WaitItem)` + `umx::WakerRegistration`
 */

#include <umx/node.h>
#include <umx/topic_macros.h>
#include <umx/waker.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <utility>

struct AttitudeState {
  static constexpr uint32_t kSchemaVersion = 1u;
  float roll;
  float pitch;
  float yaw;
};
UMX_ASSERT_WIRE_POD(AttitudeState, 12);

struct AppConfig {
  std::string profile_name;
  uint32_t rate_hz;
};

struct Job {
  uint32_t id;
  std::string tag;
};

// 1) SnapU32 with constant UMX_INIT
UMX_DEFINE_TOPIC(sys_mode, uint32_t, 1u, UMX_INIT(100u));

// 2) SnapPod with lambda UMX_INIT
UMX_DEFINE_TOPIC(attitude_ref, AttitudeState, 1u,
                 UMX_INIT([](AttitudeState *s) {
                   s->roll = 0.0f;
                   s->pitch = 0.1f;
                   s->yaw = 1.5f;
                 }));

// 3) SnapObj (std::shared_ptr<const AppConfig>) with lazy UMX_INIT
UMX_DEFINE_TOPIC(
    app_config, std::shared_ptr<const AppConfig>, 1u,
    UMX_INIT(std::make_shared<const AppConfig>(AppConfig{"default", 200u})));

// 4) ObjRing move-only std::unique_ptr<Job> lossless queue
UMX_DEFINE_TOPIC(job_queue, std::unique_ptr<Job>, 4u, UMX_LOSSLESS);

// 5) Variable-length zero-copy BytesTopic (default 8 B alignment)
UMX_DEFINE_BYTES_TOPIC(telemetry_blob, 2048u);

int main() {
  // Verify lazy UMX_INIT + umx::Get() across SnapU32, SnapPod, and SnapObj
  uint32_t mode = 0u;
  AttitudeState att{};
  std::shared_ptr<const AppConfig> cfg;
  if (umx::Get(UMX_ID(sys_mode), &mode) != UMX_OK || mode != 100u) return 1;
  if (umx::Get(UMX_ID(attitude_ref), &att) != UMX_OK || att.yaw != 1.5f) {
    return 1;
  }
  if (umx::Get(UMX_ID(app_config), &cfg) != UMX_OK || !cfg ||
      cfg->profile_name != "default" || cfg->rate_hz != 200u) {
    return 1;
  }

  // Hot-swap immutable shared_ptr state lock-free
  auto cfg_pub = umx::Advertise(UMX_ID(app_config));
  if (!cfg_pub) return 1;
  if (cfg_pub.Publish(
          std::make_shared<const AppConfig>(AppConfig{"sport", 500u})) !=
      UMX_OK) {
    return 1;
  }
  if (umx::Get(UMX_ID(app_config), &cfg) != UMX_OK ||
      cfg->profile_name != "sport" || cfg->rate_hz != 500u) {
    return 1;
  }

  // Move-only unique_ptr over lossless ObjRing (0 subscribers -> buffered!)
  auto job_pub = umx::Advertise(UMX_ID(job_queue));
  if (!job_pub) return 1;
  auto job = std::unique_ptr<Job>(new Job{7u, "calibrate"});
  if (job_pub.Publish(std::move(job)) != UMX_OK || job != nullptr) return 1;

  auto job_sub = umx::Subscribe(UMX_ID(job_queue));
  if (!job_sub) return 1;

  // Multi-channel WaitAny + WakerRegistration callback on BytesTopic
  auto bytes_pub = umx::Advertise(UMX_ID(telemetry_blob));
  auto bytes_sub = umx::Subscribe(
      UMX_ID(telemetry_blob),
      umx::SubscribeOptions{false, umx::History::kNone});
  if (!bytes_pub || !bytes_sub) return 1;

  std::atomic<uint32_t> waker_hits{0u};
  umx::WakerRegistration reg;
  auto on_waker = [](void *ctx, void *) noexcept {
    static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(
        1u, std::memory_order_release);
  };
  if (reg.Register(bytes_sub, umx::MakeCallbackWaker(on_waker, &waker_hits)) !=
      UMX_OK) {
    return 1;
  }

  const umx::WaitItem items[2] = {umx::WaitItem(job_sub),
                                 umx::WaitItem(bytes_sub)};
  size_t ready_idx = 99u;
  if (umx::WaitAny(items, 2u, 200LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                   &ready_idx) != UMX_OK ||
      ready_idx != 0u) {
    return 1;
  }
  std::unique_ptr<Job> rx_job;
  if (job_sub.TryRecv(&rx_job) != UMX_OK || !rx_job || rx_job->id != 7u ||
      rx_job->tag != "calibrate") {
    return 1;
  }

  std::thread sender([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(8));
    const char msg[] = "unified-ok";
    (void)bytes_pub.Publish(msg, sizeof(msg));
  });
  if (umx::WaitAny(items, 2u, 2LL * static_cast<int64_t>(umx::pal::kNsPerSec),
                   &ready_idx) != UMX_OK ||
      ready_idx != 1u) {
    sender.join();
    return 1;
  }
  sender.join();

  umx::BytesView view;
  if (bytes_sub.TryRecv(&view) != UMX_OK ||
      std::strcmp(reinterpret_cast<const char *>(view.data()), "unified-ok") !=
          0) {
    return 1;
  }
  for (int i = 0; i < 50 && waker_hits.load(std::memory_order_acquire) == 0u;
       ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  reg.Unregister();

  std::printf(
      "[Unified] mode=%u cfg=%s(%uHz) job=%u:%s bytes='%s' waker_hits=%u\n",
      mode, cfg->profile_name.c_str(), cfg->rate_hz, rx_job->id,
      rx_job->tag.c_str(), reinterpret_cast<const char *>(view.data()),
      waker_hits.load(std::memory_order_acquire));
  return 0;
}
