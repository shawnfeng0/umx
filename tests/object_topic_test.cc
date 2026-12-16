#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

namespace {

struct ObjPayload {
  static std::atomic<int> live;
  static std::atomic<int> ctors;
  static std::atomic<int> dtors;

  uint32_t    id = 0u;
  std::string text;

  ObjPayload() noexcept {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  ObjPayload(uint32_t i, std::string s) noexcept : id(i), text(std::move(s)) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  ObjPayload(const ObjPayload &o) noexcept : id(o.id), text(o.text) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  ObjPayload(ObjPayload &&o) noexcept : id(o.id), text(std::move(o.text)) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  ObjPayload &operator=(const ObjPayload &o) noexcept = default;
  ObjPayload &operator=(ObjPayload &&o) noexcept = default;
  ~ObjPayload() noexcept {
    live.fetch_sub(1, std::memory_order_relaxed);
    dtors.fetch_add(1, std::memory_order_relaxed);
  }

  static void Reset() {
    live.store(0, std::memory_order_relaxed);
    ctors.store(0, std::memory_order_relaxed);
    dtors.store(0, std::memory_order_relaxed);
  }
};

std::atomic<int> ObjPayload::live{0};
std::atomic<int> ObjPayload::ctors{0};
std::atomic<int> ObjPayload::dtors{0};

struct MacroObj {
  uint32_t    id = 0u;
  std::string msg;
  MacroObj() = default;
  MacroObj(uint32_t i, const char *s) : id(i), msg(s) {}
};

using MovePtr = std::unique_ptr<std::string>;

}  // namespace

UMX_DEFINE_TOPIC(ot_macro_state, MacroObj, 1);
UMX_DEFINE_TOPIC(ot_macro_loss, MacroObj, 4, UMX_LOSSLESS);
UMX_DEFINE_TOPIC(ot_macro_comp, MovePtr, 4, UMX_COMPETING);

namespace {

TEST(ObjectTopicTest, GlobalMacroNonPodCleansUpOnProcessExitWithoutAsanLeak) {
  auto sp = umx::Advertise(UMX_ID(ot_macro_state));
  ASSERT_EQ(sp.Emplace(10u, "macro_state_heap_string_for_asan_guard"), umx::Err::kOk);
  ASSERT_EQ(sp.Emplace(11u, "second_macro_state_value"), umx::Err::kOk);
  MacroObj got;
  ASSERT_EQ(umx::StateGet(UMX_ID(ot_macro_state), &got), umx::Err::kOk);
  ASSERT_EQ(got.id, 11u);
  ASSERT_EQ(got.msg, "second_macro_state_value");

  /* Leave unconsumed heap strings in global LOSSLESS & COMPETING topics for NonPodDtorGuard exit sweep */
  auto lp = umx::Advertise(UMX_ID(ot_macro_loss));
  ASSERT_EQ(lp.Emplace(1u, "unconsumed_lossless_heap_payload"), umx::Err::kOk);

  auto cp = umx::Advertise(UMX_ID(ot_macro_comp));
  ASSERT_EQ(cp.Publish(std::make_unique<std::string>("unconsumed_competing_unique_ptr")), umx::Err::kOk);
}

TEST(ObjectTopicTest, LocalLosslessEmplaceViewCopyAndDrainDtorBalance) {
  ObjPayload::Reset();
  {
    umx::Topic<ObjPayload, 4, umx::Mode::kLossless> topic;
    auto pub = umx::Advertise(topic);
    auto sub = umx::Subscribe(topic, umx::Start::kOldest);

    /* Raw C11 read/write must reject NON_POD topic */
    ObjPayload raw_buf;
    ASSERT_EQ(umx_publish(pub.native_handle(), &raw_buf, sizeof(raw_buf)), UMX_ERR_INVALID);
    ASSERT_EQ(umx_try_recv(const_cast<umx_sub_t *>(sub.native_handle()),
                           &raw_buf, sizeof(raw_buf), nullptr), UMX_ERR_INVALID);

    ObjPayload copied_src(1u, "copy_assign_pub");
    ObjPayload moved_src(2u, "move_ctor_pub");
    ASSERT_EQ(pub.Publish(copied_src), umx::Err::kOk);
    ASSERT_EQ(pub.Publish(std::move(moved_src)), umx::Err::kOk);
    ASSERT_EQ(pub.Emplace(3u, "in_place_ctor"), umx::Err::kOk);

    /* Zero-copy read-only View on NON_POD lossless */
    umx::View<ObjPayload> v1;
    ASSERT_EQ(sub.TryRecvView(&v1), umx::Err::kOk);
    ASSERT_EQ(v1->id, 1u);
    ASSERT_EQ(v1->text, "copy_assign_pub");
    v1.Release();

    ObjPayload out;
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.id, 2u);
    ASSERT_EQ(out.text, "move_ctor_pub");

    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.id, 3u);
    ASSERT_EQ(out.text, "in_place_ctor");
  }
  ASSERT_EQ(ObjPayload::ctors.load(), ObjPayload::dtors.load());
  ASSERT_EQ(ObjPayload::live.load(), 0);
}

TEST(ObjectTopicTest, CompetingMoveOnlyUniquePtrLifecycleAndTopicDtorCleanup) {
  static std::atomic<int> item_dtors{0};
  struct Item {
    int id;
    explicit Item(int v) : id(v) {}
    ~Item() { item_dtors.fetch_add(1, std::memory_order_relaxed); }
  };

  item_dtors.store(0, std::memory_order_relaxed);
  {
    umx::Topic<std::unique_ptr<Item>, 4, umx::Mode::kCompeting> topic;
    auto pub = umx::Advertise(topic);
    auto sub = umx::Subscribe(topic, umx::Start::kOldest);

    ASSERT_EQ(pub.Publish(std::make_unique<Item>(1)), umx::Err::kOk);
    ASSERT_EQ(pub.Publish(std::make_unique<Item>(2)), umx::Err::kOk);
    ASSERT_EQ(pub.Emplace(new Item(3)), umx::Err::kOk);

    std::unique_ptr<Item> out;
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_NE(out, nullptr);
    ASSERT_EQ(out->id, 1);
    out.reset();
    ASSERT_EQ(item_dtors.load(), 1);

    /* Items 2 & 3 stay inside queue and must be destroyed by ~Topic() */
  }
  ASSERT_EQ(item_dtors.load(), 3);
}

TEST(ObjectTopicTest, LosslessOneToZeroCloseDestroysConsumedNonPodSlots) {
  ObjPayload::Reset();
  {
    umx::Topic<ObjPayload, 4, umx::Mode::kLossless> topic;
    auto pub = umx::Advertise(topic);
    {
      auto sub = umx::Subscribe(topic, umx::Start::kOldest);
      ASSERT_EQ(pub.Emplace(10u, "consume_then_close"), umx::Err::kOk);
      ObjPayload tmp;
      ASSERT_EQ(sub.TryRecv(&tmp), umx::Err::kOk);
      ASSERT_EQ(tmp.id, 10u);
      /* 1 -> 0 close pushes g0 and triggers reclaim + dtor */
    }
    /* One object consumed cleanly, queue now empty; push unconsumed one cleaned by ~Topic() */
    ASSERT_EQ(pub.Emplace(20u, "unconsumed_destroyed_by_topic_dtor"), umx::Err::kOk);
  }
  ASSERT_EQ(ObjPayload::ctors.load(), ObjPayload::dtors.load());
  ASSERT_EQ(ObjPayload::live.load(), 0);
}

}  // namespace
