#include <umx/topic.hpp>

#include <cstdio>
#include <cstdint>

struct Command {
  uint32_t cmd_id;
  uint32_t arg;
};

UMX_DEFINE_TOPIC(ex_cmd_q, Command, 6, UMX_LOSSLESS);

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[03_lossless_command_queue] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  auto pub = umx::Advertise(UMX_ID(ex_cmd_q));
  for (uint32_t i = 1u; i <= 5u; ++i) {
    EX_CHECK(pub.Publish(Command{i, i * 10u}) == umx::Err::kOk);
  }

  {
    auto sub1 = umx::Subscribe(UMX_ID(ex_cmd_q), umx::Start::kOldest);
    Command c{};
    EX_CHECK(sub1.TryRecv(&c) == umx::Err::kOk);
    EX_CHECK(c.cmd_id == 1u);
    EX_CHECK(sub1.TryRecv(&c) == umx::Err::kOk);
    EX_CHECK(c.cmd_id == 2u);
    EX_CHECK(sub1.TryRecv(&c) == umx::Err::kOk);
    EX_CHECK(c.cmd_id == 3u);
    /* sub1 closes (1 -> 0): g0 advances past consumed 1..3 */
  }

  /* Subsequent Start::kOldest subscriber starts from unconsumed cmd 4, never replays 1..3 */
  auto sub2 = umx::Subscribe(UMX_ID(ex_cmd_q), umx::Start::kOldest);
  for (uint32_t expected = 4u; expected <= 5u; ++expected) {
    Command c{};
    EX_CHECK(sub2.TryRecv(&c) == umx::Err::kOk);
    EX_CHECK(c.cmd_id == expected);
  }
  Command none{};
  EX_CHECK(sub2.TryRecv(&none) == umx::Err::kEmpty);

  std::printf("03_lossless_command_queue PASS\n");
  return 0;
}
