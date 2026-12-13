#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include <umx/node.h>
#include <umx/topic.h>
#include <umx/type_traits.h>

namespace {

struct PlainWirePod {
  uint32_t id;
  float ax;
  float ay;
  float az;
  int16_t raw[4];
};
UMX_ASSERT_WIRE_POD(PlainWirePod, 24);

struct PodWithStdArray {
  uint32_t seq;
  std::array<float, 3> vec;
};

struct TrackedCallbackTask {
  static std::atomic<int> live_instances;

  uint32_t task_id{0u};
  std::string label;
  int (*raw_fn)(int){nullptr};
  std::function<int(int)> closure;

  TrackedCallbackTask() { live_instances.fetch_add(1); }
  TrackedCallbackTask(uint32_t id, std::string l, int (*rf)(int),
                      std::function<int(int)> c)
      : task_id(id), label(std::move(l)), raw_fn(rf), closure(std::move(c)) {
    live_instances.fetch_add(1);
  }
  TrackedCallbackTask(const TrackedCallbackTask &o)
      : task_id(o.task_id), label(o.label), raw_fn(o.raw_fn), closure(o.closure) {
    live_instances.fetch_add(1);
  }
  TrackedCallbackTask(TrackedCallbackTask &&o) noexcept
      : task_id(o.task_id),
        label(std::move(o.label)),
        raw_fn(o.raw_fn),
        closure(std::move(o.closure)) {
    live_instances.fetch_add(1);
  }
  TrackedCallbackTask &operator=(const TrackedCallbackTask &) = default;
  TrackedCallbackTask &operator=(TrackedCallbackTask &&) noexcept = default;
  ~TrackedCallbackTask() { live_instances.fetch_sub(1); }
};

std::atomic<int> TrackedCallbackTask::live_instances{0};

int DoubleIt(int x) { return x * 2; }

std::string UniqueObjDomain(const char *tag) {
  static std::atomic<uint32_t> counter{1};
  return std::string("umx_obj_") + tag + "_" +
         std::to_string(counter.fetch_add(1u));
}

// Compile-time type classification invariants.
static_assert(umx::IsWireSafePod<PlainWirePod>::value,
              "Plain POD must be wire-safe");
static_assert(umx::IsWireSafePod<PodWithStdArray>::value,
              "POD with std::array<float,3> must be wire-safe");
static_assert(!umx::IsWireSafePod<void (*)()>::value,
              "Raw function pointer must not be wire-safe");
static_assert(!umx::IsWireSafePod<int *>::value,
              "Raw pointer must not be wire-safe");
static_assert(!umx::IsWireSafePod<std::string>::value,
              "std::string must route to kObject, not kFixed");
static_assert(!umx::IsWireSafePod<std::unique_ptr<int>>::value,
              "std::unique_ptr must route to kObject, not kFixed");
static_assert(!umx::IsWireSafePod<std::shared_ptr<int>>::value,
              "std::shared_ptr must route to kObject, not kFixed");
static_assert(!umx::IsWireSafePod<std::function<void()>>::value,
              "std::function must route to kObject, not kFixed");
static_assert(umx::IsSerializable<PlainWirePod>::value,
              "PlainWirePod is serializable as wire POD");
static_assert(!umx::IsSerializable<std::string>::value,
              "std::string requires an explicit Codec<T> to be serializable");
static_assert(!umx::IsSerializable<std::unique_ptr<int>>::value,
              "Move-only unique_ptr must not be serializable");
static_assert(!umx::IsSerializable<std::shared_ptr<int>>::value,
              "shared_ptr without Codec must not be serializable");
static_assert(!umx::IsSerializable<std::function<void()>>::value,
              "std::function without Codec must not be serializable");

TEST(UmxObjectTopicTest, LocalObjectRingFunctionPointersLifecycleAndGroups) {
  TrackedCallbackTask::live_instances.store(0);
  {
    umx::NodeOptions nopts{};
    const std::string dom = UniqueObjDomain("obj_cb");
    nopts.domain = dom.c_str();
    umx::Node node(nopts);
    ASSERT_TRUE(node.valid());

    const umx::Topic<TrackedCallbackTask> kTopic(
        "/obj/callbacks", umx::TopicConfig{4u, UMX_BACKPRESSURE});
    auto pub = node.Advertise(kTopic);
    ASSERT_TRUE(pub.valid());

    umx::SubscribeOptions g_opts{};
    g_opts.backpressure = true;
    g_opts.history = umx::History::kNone;

    umx::SubscribeOptions be_opts{};
    be_opts.backpressure = false;
    be_opts.history = umx::History::kNone;

    auto w1 = node.Subscribe(kTopic, g_opts);
    auto obs = node.Subscribe(kTopic, be_opts);
    ASSERT_TRUE(w1.valid() && obs.valid());

    // Fill depth=4 -> 5th returns UMX_ERR_FULL due to backpressured subscriber!
    for (uint32_t i = 0; i < 4u; ++i) {
      int bias = static_cast<int>(i * 10u);
      ASSERT_EQ(pub.Publish(TrackedCallbackTask(
                    i, "job_" + std::to_string(i), &DoubleIt,
                    [bias](int v) { return v + bias; })),
                UMX_OK);
    }
    ASSERT_EQ(pub.Publish(TrackedCallbackTask(99u, "overflow", &DoubleIt,
                                              [](int v) { return v; })),
              UMX_ERR_FULL);

    // Worker consumes 0..3; verify raw fn ptr & std::function work!
    for (uint32_t i = 0; i < 4u; ++i) {
      TrackedCallbackTask got;
      ASSERT_EQ(w1.TryRecv(&got), UMX_OK);
      ASSERT_EQ(got.task_id, i);
      ASSERT_EQ(got.label, "job_" + std::to_string(i));
      ASSERT_NE(got.raw_fn, nullptr);
      ASSERT_EQ(got.raw_fn(5), 10);
      ASSERT_EQ(got.closure(5), 5 + static_cast<int>(i * 10u));
    }

    // Ring drained by strict sub while lossy obs stayed stalled -> pub flows!
    for (uint32_t i = 4u; i < 12u; ++i) {
      ASSERT_EQ(pub.Publish(TrackedCallbackTask(i, "next", &DoubleIt,
                                                [](int v) { return v; })),
                UMX_OK);
      TrackedCallbackTask got;
      ASSERT_EQ(w1.TryRecv(&got), UMX_OK);
      ASSERT_EQ(got.task_id, i);
    }

    // Stalled lossy observer dropped old items without stalling publisher.
    TrackedCallbackTask obs_got;
    ASSERT_EQ(obs.TryRecv(&obs_got), UMX_OK);
    ASSERT_GT(obs.dropped_count(), 0u);
  }
  // Exact 0 leaked C++ objects after node & ring teardown!
  ASSERT_EQ(TrackedCallbackTask::live_instances.load(), 0);
}

TEST(UmxObjectTopicTest, LocalObjectRingMoveOnlyUniquePtr) {
  umx::NodeOptions nopts{};
  const std::string dom = UniqueObjDomain("obj_uptr");
  nopts.domain = dom.c_str();
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const umx::Topic<std::unique_ptr<int>> kTopic(
      "/obj/unique", umx::TopicConfig{4u, UMX_LOSSLESS});
  auto pub = node.Advertise(kTopic);
  auto reader = node.Subscribe(kTopic);
  ASSERT_TRUE(pub.valid() && reader.valid());

  ASSERT_EQ(pub.Publish(std::unique_ptr<int>(new int(1234))), UMX_OK);
  ASSERT_EQ(pub.Publish(std::unique_ptr<int>(new int(5678))), UMX_OK);

  std::unique_ptr<int> out;
  ASSERT_EQ(reader.TryRecv(&out), UMX_OK);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(*out, 1234);

  ASSERT_EQ(reader.TryRecv(&out), UMX_OK);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(*out, 5678);
  ASSERT_EQ(reader.TryRecv(&out), UMX_ERR_EMPTY);
}

}  // namespace
