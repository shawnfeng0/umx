#include <umx/topic.hpp>
#include "shared_topics.h"

#include <cstdio>
#include <cstdint>
#include <cstring>

#define EX_CHECK(cond)                                                        \
  do {                                                                        \
    if (!(cond)) {                                                            \
      std::fprintf(stderr, "[10_cross_tu_c_cpp] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                               \
    }                                                                         \
  } while (0)

int main() {
  auto cmd_sub  = umx::Subscribe(UMX_ID(shared_motor_cmd), umx::Start::kOldest);
  auto diag_sub = umx::Subscribe(UMX_ID(shared_diag_stream), umx::Start::kOldest);

  EX_CHECK(c_producer_send_batch(5u) == 0);

  for (uint32_t i = 1u; i <= 5u; ++i) {
    motor_cmd_t cmd{};
    EX_CHECK(cmd_sub.TryRecv(&cmd) == umx::Err::kOk);
    EX_CHECK(cmd.seq == i && cmd.target_rpm == static_cast<int32_t>(i * 100u));
  }
  motor_cmd_t extra{};
  EX_CHECK(cmd_sub.TryRecv(&extra) == umx::Err::kEmpty);

  umx::BytesView view;
  EX_CHECK(diag_sub.TryRecvView(&view) == umx::Err::kOk);
  EX_CHECK(view.size() == 8u && std::memcmp(view.data(), "motor_ok", 8u) == 0);
  view.Release();

  std::printf("10_cross_tu_c_cpp PASS\n");
  return 0;
}
