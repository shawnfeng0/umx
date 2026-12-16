#include <umx/topic.hpp>

#include <cstdio>
#include <cstdint>

struct SensorCfg {
  uint32_t rate_hz;
  float    scale;
};

struct ImuSample {
  uint32_t seq;
  float    accel_z;
  uint32_t crc;
};

UMX_DEFINE_TOPIC(ex_sensor_cfg, SensorCfg, 1, UMX_INIT({200u, 0.01f}));
UMX_DEFINE_TOPIC(ex_imu_ring, ImuSample, 4, UMX_OVERWRITE);

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[01_sensor_overwrite] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  /* 1. Initial State via UMX_INIT and StateGet */
  SensorCfg cfg{};
  EX_CHECK(umx::StateGet(UMX_ID(ex_sensor_cfg), &cfg) == umx::Err::kOk);
  EX_CHECK(cfg.rate_hz == 200u);

  auto cfg_pub = umx::Advertise(UMX_ID(ex_sensor_cfg));
  auto cfg_sub = umx::Subscribe(UMX_ID(ex_sensor_cfg), umx::Start::kOldest);
  SensorCfg initial_sub{};
  EX_CHECK(cfg_sub.TryRecv(&initial_sub) == umx::Err::kOk);
  EX_CHECK(initial_sub.rate_hz == 200u);

  EX_CHECK(cfg_pub.Publish(SensorCfg{400u, 0.02f}) == umx::Err::kOk);
  EX_CHECK(cfg_sub.Recv(&initial_sub, 100) == umx::Err::kOk);
  EX_CHECK(initial_sub.rate_hz == 400u);

  /* 2. UMX_OVERWRITE sensor queue drops old frames for slow reader */
  auto imu_pub = umx::Advertise(UMX_ID(ex_imu_ring));
  auto imu_slow = umx::Subscribe(UMX_ID(ex_imu_ring), umx::Start::kOldest);

  for (uint32_t i = 1u; i <= 10u; ++i) {
    ImuSample s{i, static_cast<float>(i) * 9.81f, i ^ 0xCAFEu};
    EX_CHECK(imu_pub.Publish(s) == umx::Err::kOk);
  }

  /* Slow subscriber stayed behind: evictor dragged cons_pos and counted dropped bytes */
  EX_CHECK(imu_slow.DroppedBytes() > 0u);

  uint32_t count = 0u;
  uint32_t last_seq = 0u;
  ImuSample sample{};
  while (imu_slow.TryRecv(&sample) == umx::Err::kOk) {
    EX_CHECK(sample.crc == (sample.seq ^ 0xCAFEu));
    EX_CHECK(sample.seq > last_seq);
    last_seq = sample.seq;
    ++count;
  }
  EX_CHECK(count >= 1u && count <= 4u);
  EX_CHECK(last_seq == 10u);

  std::printf("01_sensor_overwrite PASS (dropped=%u B, received=%u, latest=%u)\n",
              imu_slow.DroppedBytes(), count, last_seq);
  return 0;
}
