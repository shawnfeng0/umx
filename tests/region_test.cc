#include "core/region.h"
#include <umx/types.h>

#include <gtest/gtest.h>

#include <cstring>
#include <string>

namespace {

struct WireImu {
  uint64_t stamp_ns;
  float accel[3];
  uint32_t flags;
};
UMX_ASSERT_WIRE_POD(WireImu, 24);

}  // namespace

TEST(UmxRegionTest, ErrorStringsAndLogHook) {
  ASSERT_STREQ(umx_strerror(UMX_OK), "OK");
  ASSERT_NE(umx_strerror(UMX_ERR_TYPE_MISMATCH), nullptr);
  ASSERT_NE(umx_strerror(UMX_ERR_MODE_MISMATCH), nullptr);
  ASSERT_NE(umx_strerror(static_cast<umx_err>(-999)), nullptr);

  struct Capture {
    int calls{0};
    umx_log_level_t last_level{UMX_LOG_DEBUG};
    std::string last_msg;
  } cap;

  umx_set_log_hook(
      [](umx_log_level_t lvl, const char *msg, void *ctx) {
        auto *c = static_cast<Capture *>(ctx);
        ++c->calls;
        c->last_level = lvl;
        c->last_msg = msg;
      },
      &cap);

  umx::detail::Log(UMX_LOG_WARN, "test-warn");
  ASSERT_EQ(cap.calls, 1);
  ASSERT_EQ(cap.last_level, UMX_LOG_WARN);
  ASSERT_EQ(cap.last_msg, "test-warn");

  umx_set_log_hook(nullptr, nullptr);
  umx::detail::Log(UMX_LOG_ERROR, "silenced");
  ASSERT_EQ(cap.calls, 1);
}

TEST(UmxRegionTest, TopicAndDomainValidation) {
  ASSERT_TRUE(umx::ValidateTopicName("/sensor/imu/0"));
  ASSERT_TRUE(umx::ValidateTopicName("/@rpc/ctrl/req"));
  ASSERT_TRUE(umx::ValidateTopicName("/a"));

  // Reject path traversal, missing leading slash, trailing slash, tilde, empty segments.
  ASSERT_FALSE(umx::ValidateTopicName(nullptr));
  ASSERT_FALSE(umx::ValidateTopicName(""));
  ASSERT_FALSE(umx::ValidateTopicName("/"));
  ASSERT_FALSE(umx::ValidateTopicName("sensor/imu"));
  ASSERT_FALSE(umx::ValidateTopicName("/sensor/imu/"));
  ASSERT_FALSE(umx::ValidateTopicName("/sensor//imu"));
  ASSERT_FALSE(umx::ValidateTopicName("/sensor/../imu"));
  ASSERT_FALSE(umx::ValidateTopicName("/.."));
  ASSERT_FALSE(umx::ValidateTopicName("/."));
  ASSERT_FALSE(umx::ValidateTopicName("/sensor/im~u"));
  ASSERT_FALSE(umx::ValidateTopicName("/sensor/imu name"));

  ASSERT_TRUE(umx::ValidateDomainName("default"));
  ASSERT_TRUE(umx::ValidateDomainName("robot_01-sim"));
  ASSERT_FALSE(umx::ValidateDomainName(""));
  ASSERT_FALSE(umx::ValidateDomainName("../escape"));
  ASSERT_FALSE(umx::ValidateDomainName("a/b"));
}

TEST(UmxRegionTest, StaticRegionAndHeapRegionAlignmentAndMove) {
  alignas(128) uint8_t raw_buf[256];
  std::memset(raw_buf, 0xFF, sizeof(raw_buf));

  umx::StaticRegion sr;
  EXPECT_EQ(sr.Attach(nullptr, 256), UMX_ERR_INVALID);
  EXPECT_EQ(sr.Attach(raw_buf + 1, 128, 64), UMX_ERR_INVALID);  // misaligned
  EXPECT_EQ(sr.Attach(raw_buf, 256, 3), UMX_ERR_INVALID);       // non-pow2 align
  ASSERT_EQ(sr.Attach(raw_buf, sizeof(raw_buf), 128, /*zero_init=*/true), UMX_OK);
  EXPECT_TRUE(sr.valid());
  EXPECT_EQ(sr.data()[0], 0u);

  umx::HeapRegion hr;
  EXPECT_EQ(hr.Allocate(0), UMX_ERR_INVALID);
  ASSERT_EQ(hr.Allocate(512, 128), UMX_OK);
  ASSERT_TRUE(hr.valid());
  EXPECT_EQ(reinterpret_cast<uintptr_t>(hr.data()) % 128u, 0u);
  hr.data()[511] = 0x42;

  umx::HeapRegion moved(std::move(hr));
  EXPECT_FALSE(hr.valid());
  ASSERT_TRUE(moved.valid());
  EXPECT_EQ(moved.data()[511], 0x42);
}
