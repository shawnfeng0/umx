#include <umx/topic.hpp>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <fstream>
#include <regex>
#include <sstream>
#include <string>

#ifndef UMX_SOURCE_DIR
#define UMX_SOURCE_DIR "."
#endif

typedef struct umx_cross_msg {
  uint32_t seq;
  uint32_t magic;
} umx_cross_msg_t;

UMX_DECLARE_TOPIC(cross_tu_state, umx_cross_msg_t);
UMX_DECLARE_TOPIC(cross_tu_queue, umx_cross_msg_t);
UMX_DECLARE_BYTES(cross_tu_bytes);

extern "C" {
int c_cross_tu_publish_queue(uint32_t seq, uint32_t magic);
int c_cross_tu_publish_state(uint32_t seq, uint32_t magic);
int c_cross_tu_publish_bytes(const void *data, uint32_t len);
}

namespace {

std::string ReadWholeFile(const std::string &path) {
  std::ifstream ifs(path);
  std::ostringstream oss;
  oss << ifs.rdbuf();
  return oss.str();
}

TEST(HeaderHygieneTest, PublicHeadersHaveNoPosixOrZeroringIncludes) {
  const char *paths[] = {
    UMX_SOURCE_DIR "/include/umx/umx.h",
    UMX_SOURCE_DIR "/include/umx/topic.hpp",
    UMX_SOURCE_DIR "/components/umx_poll/include/umx_poll/poll.h",
  };
  const std::regex forbidden(
      R"(^\s*#\s*include\s*[<"].*(pthread\.h|time\.h|zeroring))");

  for (const char *p : paths) {
    std::string content = ReadWholeFile(p);
    ASSERT_FALSE(content.empty()) << "Failed to open public header: " << p;
    std::istringstream iss(content);
    std::string line;
    int lineno = 0;
    while (std::getline(iss, line)) {
      ++lineno;
      ASSERT_FALSE(std::regex_search(line, forbidden))
          << "Forbidden include in " << p << ":" << lineno << " -> " << line;
    }
  }
}

TEST(HeaderHygieneTest, CrossTuC11AndCpp17TopicInterop) {
  /* State topic defined & UMX_INIT-initialized in C11 TU, read in C++17 TU */
  umx_cross_msg_t st{};
  ASSERT_EQ(umx::StateGet(UMX_ID(cross_tu_state), &st), umx::Err::kOk);
  ASSERT_EQ(st.seq, 77u);
  ASSERT_EQ(st.magic, 0x1234u);

  /* Write in C11 helper, receive in C++17 Subscriber<umx_cross_msg_t> */
  ASSERT_EQ(c_cross_tu_publish_state(88u, 0xABCDu), 0);
  ASSERT_EQ(umx::StateGet(UMX_ID(cross_tu_state), &st), umx::Err::kOk);
  ASSERT_EQ(st.seq, 88u);

  /* Queue & Bytes cross-TU handoff between C11 publisher and C++17 subscriber */
  auto q_sub = umx::Subscribe(UMX_ID(cross_tu_queue), umx::Start::kOldest);
  ASSERT_EQ(c_cross_tu_publish_queue(101u, 0x55AAu), 0);
  umx_cross_msg_t qm{};
  ASSERT_EQ(q_sub.TryRecv(&qm), umx::Err::kOk);
  ASSERT_EQ(qm.seq, 101u);
  ASSERT_EQ(qm.magic, 0x55AAu);

  auto b_sub = umx::Subscribe(UMX_ID(cross_tu_bytes), umx::Start::kOldest);
  const char *msg = "cross_tu_ok";
  ASSERT_EQ(c_cross_tu_publish_bytes(msg, 11u), 0);
  char out[32] = {};
  uint32_t rlen = 0u;
  ASSERT_EQ(b_sub.TryRecv(out, sizeof(out), &rlen), umx::Err::kOk);
  ASSERT_EQ(rlen, 11u);
  ASSERT_EQ(std::memcmp(out, "cross_tu_ok", 11u), 0);
}

TEST(HeaderHygieneTest, StackHandleZeroInitAndPollMacrosWorkInCpp) {
  umx_pub_t p = UMX_PUB_INIT;
  umx_sub_t s = UMX_SUB_INIT;
  umx_loan_t l = UMX_LOAN_INIT;
  umx_view_t v = UMX_VIEW_INIT;
  umx_waker_reg_t w = UMX_WAKER_REG_INIT;
  umx_waitset_t ws = UMX_WAITSET_INIT;
  umx_poll_item_t item = UMX_POLL_ITEM(&s);

  ASSERT_EQ(p.topic, nullptr);
  ASSERT_EQ(s.topic, nullptr);
  ASSERT_EQ(l.topic, nullptr);
  ASSERT_EQ(v.sub, nullptr);
  ASSERT_EQ(w.topic, nullptr);
  ASSERT_EQ(ws.initialized, 0u);
  ASSERT_EQ(item.sub, &s);
  ASSERT_FALSE(item.ready);
}

}  // namespace
