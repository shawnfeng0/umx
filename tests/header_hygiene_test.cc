// Verify public UMX header hygiene BEFORE pulling in internal/platform/test headers.
#include <umx/node.h>
#include <umx/topic.h>
#include <umx/topic_macros.h>
#include <umx/type_traits.h>
#include <umx/types.h>
#include <umx/umx_c.h>
#include <umx/waker.h>

#if defined(UMX_SINGLE_CORE_MCU)
#error "Public UMX core headers must not transitively include umx_pal/pal.h"
#endif

#if defined(ZERORING_CACHELINE_ALIGN) || defined(ZERORING_SINGLE_CORE)
#error "Public UMX core headers must not transitively include zeroring"
#endif

#if defined(_PTHREAD_H) || defined(PTHREAD_ONCE_INIT)
#error "Public UMX core headers must not transitively include <pthread.h>"
#endif

#include <gtest/gtest.h>
#include <umx/event_loop.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <string>
#include <thread>

namespace {

struct HygienePod {
  static constexpr uint32_t kSchemaVersion = 1u;
  uint32_t seq;
  uint32_t value;
};
UMX_ASSERT_WIRE_POD(HygienePod, 8);

std::string MakeHygieneDomain(const char *tag) {
  static std::atomic<uint32_t> ctr{1u};
  return std::string("hyg_") + tag + "_" +
         std::to_string(ctr.fetch_add(1u, std::memory_order_relaxed));
}

}  // namespace

TEST(HeaderHygieneTest, PublicWaitItemAndWaitAnyWorkWithoutDetailHeaders) {
  const std::string dom = MakeHygieneDomain("waitany");
  umx::NodeOptions nopts{};
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const umx::TopicConfig cfg{4u};
  const umx::SubscribeOptions sopts{false, umx::History::kNone};
  auto pub_a = node.Advertise<HygienePod>("/hyg/a", cfg);
  auto pub_b = node.Advertise("/hyg/b", umx::BytesTopicConfig{256u});
  auto sub_a = node.Subscribe<HygienePod>("/hyg/a", cfg, sopts);
  auto sub_b = node.Subscribe("/hyg/b", umx::BytesTopicConfig{256u}, sopts);
  ASSERT_TRUE(pub_a.valid() && pub_b.valid() && sub_a.valid() && sub_b.valid());

  umx::WaitItem empty_item{};
  ASSERT_FALSE(empty_item.valid());
  const umx::WaitItem items[2] = {umx::WaitItem(sub_a), umx::WaitItem(sub_b)};
  ASSERT_TRUE(items[0].valid());
  ASSERT_TRUE(items[1].valid());

  size_t ready_idx = 99u;
  ASSERT_EQ(umx::WaitAny(items, 2u,
                         10LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                         &ready_idx),
            UMX_ERR_TIMEOUT);

  std::thread producer([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(8));
    const uint32_t b_val = 42u;
    ASSERT_EQ(pub_b.Publish(&b_val, sizeof(b_val)), UMX_OK);
  });

  ASSERT_EQ(umx::WaitAny(items, 2u,
                         2LL * static_cast<int64_t>(umx::pal::kNsPerSec),
                         &ready_idx),
            UMX_OK);
  ASSERT_EQ(ready_idx, 1u);
  umx::BytesView view;
  ASSERT_EQ(sub_b.TryRecv(&view), UMX_OK);
  uint32_t decoded = 0u;
  std::memcpy(&decoded, view.bytes(), sizeof(decoded));
  ASSERT_EQ(decoded, 42u);
  producer.join();
}
