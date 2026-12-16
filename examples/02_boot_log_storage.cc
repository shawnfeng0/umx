#include <umx/topic.hpp>

#include <cstdio>
#include <cstdint>

struct BootLogEntry {
  uint32_t seq;
  uint32_t code;
};

UMX_DEFINE_TOPIC(ex_boot_log, BootLogEntry, 4, UMX_LOSSLESS);

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[02_boot_log_storage] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  /* Phase 1: Logger thread not started yet (0 subscribers).
   * Boot logs must be retained without discarding; when full, new logs drop with kFull. */
  auto pub = umx::Advertise(UMX_ID(ex_boot_log));
  for (uint32_t i = 1u; i <= 4u; ++i) {
    EX_CHECK(pub.Publish(BootLogEntry{i, 100u + i}) == umx::Err::kOk);
  }
  /* Capacity=4 is now full; publishing 5th fails cleanly with kFull without overwrite */
  EX_CHECK(pub.Publish(BootLogEntry{5u, 105u}) == umx::Err::kFull);

  /* Phase 2: Logger subscriber initializes later with Start::kOldest and drains all 4 logs */
  auto sub = umx::Subscribe(UMX_ID(ex_boot_log), umx::Start::kOldest);
  for (uint32_t expected = 1u; expected <= 4u; ++expected) {
    BootLogEntry entry{};
    EX_CHECK(sub.TryRecv(&entry) == umx::Err::kOk);
    EX_CHECK(entry.seq == expected);
    EX_CHECK(entry.code == 100u + expected);
  }
  BootLogEntry empty{};
  EX_CHECK(sub.TryRecv(&empty) == umx::Err::kEmpty);

  /* Ring space reclaimed once drained; new log can now be published */
  EX_CHECK(pub.Publish(BootLogEntry{6u, 106u}) == umx::Err::kOk);
  EX_CHECK(sub.TryRecv(&empty) == umx::Err::kOk);
  EX_CHECK(empty.seq == 6u);

  std::printf("02_boot_log_storage PASS\n");
  return 0;
}
