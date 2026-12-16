#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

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

template <typename HandleT>
void SelfMoveAssign(HandleT &h) {
  HandleT *alias = &h;
  h = std::move(*alias);
}

TEST(ObjectTopicTest, RaiiHandlesMoveSelfMoveCrossThreadHandoffAndIdempotency) {
  /* 1. Publisher<T> & Subscriber<T> move / self-move / moved-from fast failure */
  {
    umx::Topic<uint32_t, 8, umx::Mode::kLossless> t;
    auto pub1 = umx::Advertise(t);
    ASSERT_TRUE(pub1.valid());
    SelfMoveAssign(pub1);
    ASSERT_TRUE(pub1.valid());

    umx::Publisher<uint32_t> pub2(std::move(pub1));
    ASSERT_FALSE(pub1.valid());
    ASSERT_TRUE(pub2.valid());

    /* Moved-from Publisher fails immediately and Close() is idempotent */
    ASSERT_EQ(pub1.Publish(1u), umx::Err::kInvalid);
    umx::Loan<uint32_t> bad_loan;
    ASSERT_EQ(pub1.Loan(&bad_loan), umx::Err::kInvalid);
    ASSERT_EQ(pub1.Close(), umx::Err::kOk);
    ASSERT_EQ(pub1.Close(), umx::Err::kOk);

    auto pub3 = umx::Advertise(t);
    pub3 = std::move(pub2);
    ASSERT_FALSE(pub2.valid());
    ASSERT_TRUE(pub3.valid());

    auto sub1 = umx::Subscribe(t, umx::Start::kOldest);
    ASSERT_TRUE(sub1.valid());
    SelfMoveAssign(sub1);
    ASSERT_TRUE(sub1.valid());

    umx::Subscriber<uint32_t> sub2(std::move(sub1));
    ASSERT_FALSE(sub1.valid());
    ASSERT_TRUE(sub2.valid());

    /* Moved-from Subscriber must fail fast in 0ms on Wait/Recv */
    uint32_t rx = 0u;
    ASSERT_FALSE(sub1.HasData());
    ASSERT_EQ(sub1.DroppedBytes(), 0u);
    ASSERT_EQ(sub1.TryRecv(&rx), umx::Err::kInvalid);
    umx::View<uint32_t> bad_view;
    ASSERT_EQ(sub1.TryRecvView(&bad_view), umx::Err::kInvalid);
    auto t0 = std::chrono::steady_clock::now();
    ASSERT_EQ(sub1.Wait(500), umx::Err::kInvalid);
    ASSERT_EQ(sub1.Recv(&rx, 500), umx::Err::kInvalid);
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    ASSERT_LT(elapsed, 100);
    ASSERT_EQ(sub1.Close(), umx::Err::kOk);
    ASSERT_EQ(sub1.Close(), umx::Err::kOk);

    /* 2. Loan<uint32_t>: RAII auto-cancel, double Send, Cancel after Send, cross-thread handoff */
    {
      umx::Loan<uint32_t> scoped_loan;
      ASSERT_EQ(pub3.Loan(&scoped_loan), umx::Err::kOk);
      *scoped_loan = 999u;
      /* Scope exit without Send() auto-cancels */
    }
    ASSERT_FALSE(sub2.HasData());

    umx::Loan<uint32_t> l1;
    ASSERT_EQ(pub3.Loan(&l1), umx::Err::kOk);
    SelfMoveAssign(l1);
    ASSERT_TRUE(l1.valid());
    umx::Loan<uint32_t> l2(std::move(l1));
    ASSERT_FALSE(l1.valid());
    ASSERT_EQ(l1.Send(), umx::Err::kInvalid);
    *l2.data() = 123u;
    ASSERT_EQ(l2.Send(), umx::Err::kOk);
    ASSERT_FALSE(l2.valid());
    ASSERT_EQ(l2.Send(), umx::Err::kInvalid); /* Double Send returns kInvalid */
    l2.Cancel();                               /* Cancel after Send is safe no-op */

    umx::Loan<uint32_t> l_cancelled;
    ASSERT_EQ(pub3.Loan(&l_cancelled), umx::Err::kOk);
    l_cancelled.Cancel();
    l_cancelled.Cancel();                      /* Double Cancel is safe no-op */
    ASSERT_EQ(l_cancelled.Send(), umx::Err::kInvalid);

    /* Cross-thread Loan send and cross-thread Loan cancel */
    umx::Loan<uint32_t> xmit_send;
    ASSERT_EQ(pub3.Loan(&xmit_send), umx::Err::kOk);
    std::thread sender([lm = std::move(xmit_send)]() mutable {
      *lm = 456u;
      ASSERT_EQ(lm.Send(), umx::Err::kOk);
    });
    sender.join();

    umx::Loan<uint32_t> xmit_cancel;
    ASSERT_EQ(pub3.Loan(&xmit_cancel), umx::Err::kOk);
    std::thread canceller([lc = std::move(xmit_cancel)]() mutable {
      lc.Cancel();
    });
    canceller.join();

    /* 3. View<uint32_t>: RAII auto-release, self-move, double Release, cross-thread handoff */
    {
      umx::View<uint32_t> scoped_v;
      ASSERT_EQ(sub2.TryRecvView(&scoped_v), umx::Err::kOk);
      ASSERT_EQ(*scoped_v, 123u);
      ASSERT_EQ(sub2.TryRecv(&rx), umx::Err::kBusy);
      SelfMoveAssign(scoped_v);
      ASSERT_TRUE(scoped_v.valid());
      /* Leaving scope auto-releases pin */
    }
    umx::View<uint32_t> v_next;
    ASSERT_EQ(sub2.TryRecvView(&v_next), umx::Err::kOk);
    ASSERT_EQ(*v_next.data(), 456u);
    std::thread releaser([vm = std::move(v_next)]() mutable {
      ASSERT_EQ(*vm, 456u);
      vm.Release();
      vm.Release(); /* Double Release is safe no-op */
    });
    releaser.join();
    ASSERT_EQ(sub2.TryRecv(&rx), umx::Err::kEmpty);
  }

  /* 4. BytesPublisher / BytesSubscriber / BytesLoan / BytesView move & cross-thread handoff */
  {
    umx::BytesTopic<64, umx::Mode::kLossless> bq;
    auto bp1 = umx::Advertise(bq);
    SelfMoveAssign(bp1);
    umx::BytesPublisher bp2(std::move(bp1));
    ASSERT_FALSE(bp1.valid());
    ASSERT_TRUE(bp2.valid());
    ASSERT_EQ(bp1.Publish("x", 1u), umx::Err::kInvalid);
    umx::BytesLoan bl_bad;
    ASSERT_EQ(bp1.Loan(8u, &bl_bad), umx::Err::kInvalid);
    ASSERT_EQ(bp1.Close(), umx::Err::kOk);

    auto bs1 = umx::Subscribe(bq, umx::Start::kOldest);
    SelfMoveAssign(bs1);
    umx::BytesSubscriber bs2(std::move(bs1));
    ASSERT_FALSE(bs1.valid());
    ASSERT_TRUE(bs2.valid());
    uint8_t buf[16] = {};
    uint32_t rlen = 0u;
    ASSERT_FALSE(bs1.HasData());
    ASSERT_EQ(bs1.TryRecv(buf, sizeof(buf), &rlen), umx::Err::kInvalid);
    ASSERT_EQ(bs1.Wait(500), umx::Err::kInvalid);
    ASSERT_EQ(bs1.Recv(buf, sizeof(buf), &rlen, 500), umx::Err::kInvalid);
    ASSERT_EQ(bs1.Close(), umx::Err::kOk);

    {
      /* Hold full 60B capacity loan then drop without Send() -> auto-cancels */
      umx::BytesLoan full_loan;
      ASSERT_EQ(bp2.Loan(60u, &full_loan), umx::Err::kOk);
    }
    ASSERT_FALSE(bs2.HasData());
    ASSERT_EQ(bs2.TryRecv(buf, sizeof(buf), &rlen), umx::Err::kEmpty);

    umx::BytesLoan bl;
    ASSERT_EQ(bp2.Loan(60u, &bl), umx::Err::kOk);
    SelfMoveAssign(bl);
    std::thread bl_sender([bm = std::move(bl)]() mutable {
      std::memcpy(bm.data(), "handoff", 7u);
      ASSERT_EQ(bm.Send(7u), umx::Err::kOk);
      ASSERT_EQ(bm.Send(7u), umx::Err::kInvalid);
    });
    bl_sender.join();

    umx::BytesView bv;
    ASSERT_EQ(bs2.TryRecvView(&bv), umx::Err::kOk);
    SelfMoveAssign(bv);
    std::thread bv_releaser([bvm = std::move(bv)]() mutable {
      ASSERT_EQ(bvm.size(), 7u);
      ASSERT_EQ(std::memcmp(bvm.data(), "handoff", 7u), 0);
      bvm.Release();
      bvm.Release();
    });
    bv_releaser.join();
    ASSERT_EQ(bs2.TryRecv(buf, sizeof(buf), &rlen), umx::Err::kEmpty);
  }
}

TEST(ObjectTopicTest, NonDefaultConstructibleNonPodAndSharedPtrEagerRelease) {
  static std::atomic<int> nd_live{0};
  static std::atomic<int> nd_ctors{0};
  static std::atomic<int> nd_dtors{0};

  struct NoDefaultObj {
    int         val;
    std::string tag;

    NoDefaultObj() = delete;
    NoDefaultObj(int v, std::string s) noexcept : val(v), tag(std::move(s)) {
      nd_live.fetch_add(1, std::memory_order_relaxed);
      nd_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    NoDefaultObj(const NoDefaultObj &o) noexcept : val(o.val), tag(o.tag) {
      nd_live.fetch_add(1, std::memory_order_relaxed);
      nd_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    NoDefaultObj(NoDefaultObj &&o) noexcept : val(o.val), tag(std::move(o.tag)) {
      nd_live.fetch_add(1, std::memory_order_relaxed);
      nd_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    NoDefaultObj &operator=(const NoDefaultObj &o) noexcept {
      val = o.val;
      tag = o.tag;
      return *this;
    }
    NoDefaultObj &operator=(NoDefaultObj &&o) noexcept {
      val = o.val;
      tag = std::move(o.tag);
      return *this;
    }
    ~NoDefaultObj() noexcept {
      nd_live.fetch_sub(1, std::memory_order_relaxed);
      nd_dtors.fetch_add(1, std::memory_order_relaxed);
    }
  };

  nd_live.store(0, std::memory_order_relaxed);
  nd_ctors.store(0, std::memory_order_relaxed);
  nd_dtors.store(0, std::memory_order_relaxed);

  /* 1. Zero eager construction + full lifecycle across State, Lossless, and Competing */
  {
    umx::Topic<NoDefaultObj, 1> st;
    umx::Topic<NoDefaultObj, 4, umx::Mode::kLossless> lq;
    umx::Topic<NoDefaultObj, 4, umx::Mode::kCompeting> cq;
    ASSERT_EQ(nd_ctors.load(), 0);

    auto sp = umx::Advertise(st);
    auto lp = umx::Advertise(lq);
    auto ls = umx::Subscribe(lq, umx::Start::kOldest);
    auto cp = umx::Advertise(cq);
    auto cs = umx::Subscribe(cq, umx::Start::kOldest);

    ASSERT_EQ(sp.Emplace(10, "state_nd"), umx::Err::kOk);
    ASSERT_EQ(lp.Emplace(20, "loss_nd"), umx::Err::kOk);
    ASSERT_EQ(cp.Emplace(30, "comp_nd"), umx::Err::kOk);

    NoDefaultObj dst(0, "");
    ASSERT_EQ(umx::StateGet(st, &dst), umx::Err::kOk);
    ASSERT_EQ(dst.val, 10);
    ASSERT_EQ(dst.tag, "state_nd");

    {
      umx::View<NoDefaultObj> lv;
      ASSERT_EQ(ls.TryRecvView(&lv), umx::Err::kOk);
      ASSERT_EQ(lv->val, 20);
      ASSERT_EQ(lv->tag, "loss_nd");
    }

    ASSERT_EQ(cs.TryRecv(&dst), umx::Err::kOk);
    ASSERT_EQ(dst.val, 30);
    ASSERT_EQ(dst.tag, "comp_nd");
  }
  ASSERT_EQ(nd_ctors.load(), nd_dtors.load());
  ASSERT_EQ(nd_live.load(), 0);

  /* 2. shared_ptr eager release on overwrite/reclaim before topic destruction */
  std::weak_ptr<int> w_st[4];
  {
    umx::Topic<std::shared_ptr<int>, 1> st_ptr;
    auto pub = umx::Advertise(st_ptr);
    for (int i = 0; i < 4; ++i) {
      auto sp = std::make_shared<int>(100 + i);
      w_st[i] = sp;
      ASSERT_EQ(pub.Publish(std::move(sp)), umx::Err::kOk);
    }
    /* Slot 0 was evicted and destructed on 4th Emplace */
    ASSERT_TRUE(w_st[0].expired());
  }
  for (int i = 0; i < 4; ++i) {
    ASSERT_TRUE(w_st[i].expired());
  }

  {
    umx::Topic<std::shared_ptr<int>, 4, umx::Mode::kLossless> lq_ptr;
    auto pub = umx::Advertise(lq_ptr);
    auto sub = umx::Subscribe(lq_ptr, umx::Start::kOldest);
    auto sp = std::make_shared<int>(777);
    std::weak_ptr<int> w = sp;
    ASSERT_EQ(pub.Publish(std::move(sp)), umx::Err::kOk);
    ASSERT_FALSE(w.expired());

    std::shared_ptr<int> out;
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(*out, 777);
    out.reset();
    /* NON_POD lossless eagerly reclaims consumed slot right inside TryRecv */
    ASSERT_TRUE(w.expired());
  }

  {
    umx::Topic<std::shared_ptr<int>, 4, umx::Mode::kCompeting> cq_ptr;
    auto pub = umx::Advertise(cq_ptr);
    auto sub = umx::Subscribe(cq_ptr, umx::Start::kOldest);
    auto sp = std::make_shared<int>(888);
    std::weak_ptr<int> w = sp;
    ASSERT_EQ(pub.Publish(std::move(sp)), umx::Err::kOk);

    std::shared_ptr<int> out;
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(*out, 888);
    out.reset();
    ASSERT_TRUE(w.expired());
  }
}

TEST(ObjectTopicTest, ConcurrentNonPodLosslessBroadcastAndCompetingMoveOnlyStress) {
  /* Part 1: Non-POD Lossless broadcast (2 producers x 150 Emplace + 3 subs: 2 TryRecv, 1 TryRecvView) */
  ObjPayload::Reset();
  {
    umx::Topic<ObjPayload, 16, umx::Mode::kLossless> topic;
    constexpr uint32_t kProducers = 2u;
    constexpr uint32_t kPerProd = 150u;
    constexpr uint32_t kTotal = kProducers * kPerProd;

    auto s_copy1 = umx::Subscribe(topic, umx::Start::kOldest);
    auto s_copy2 = umx::Subscribe(topic, umx::Start::kOldest);
    auto s_view  = umx::Subscribe(topic, umx::Start::kOldest);

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProducers; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(topic);
        for (uint32_t seq = 1u; seq <= kPerProd; ++seq) {
          uint32_t msg_id = (p << 16u) | seq;
          umx::Err rc;
          while ((rc = pub.Emplace(msg_id, "p" + std::to_string(p) + "_" + std::to_string(seq))) ==
                 umx::Err::kFull) {
            std::this_thread::yield();
          }
          ASSERT_EQ(rc, umx::Err::kOk);
        }
      });
    }

    auto run_copy_sub = [&](umx::Subscriber<ObjPayload> &sub) {
      uint32_t expected[kProducers] = {1u, 1u};
      uint32_t got = 0u;
      ObjPayload out;
      while (got < kTotal) {
        umx::Err rc = sub.TryRecv(&out);
        if (rc == umx::Err::kOk) {
          uint32_t pid = out.id >> 16u;
          uint32_t seq = out.id & 0xFFFFu;
          ASSERT_LT(pid, kProducers);
          ASSERT_EQ(seq, expected[pid]);
          ASSERT_EQ(out.text, "p" + std::to_string(pid) + "_" + std::to_string(seq));
          ++expected[pid];
          ++got;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      }
      for (uint32_t p = 0u; p < kProducers; ++p) {
        ASSERT_EQ(expected[p], kPerProd + 1u);
      }
    };

    auto run_view_sub = [&](umx::Subscriber<ObjPayload> &sub) {
      uint32_t expected[kProducers] = {1u, 1u};
      uint32_t got = 0u;
      while (got < kTotal) {
        umx::View<ObjPayload> v;
        umx::Err rc = sub.TryRecvView(&v);
        if (rc == umx::Err::kOk) {
          ASSERT_TRUE(v.valid());
          uint32_t pid = v->id >> 16u;
          uint32_t seq = v->id & 0xFFFFu;
          ASSERT_LT(pid, kProducers);
          ASSERT_EQ(seq, expected[pid]);
          ASSERT_EQ(v->text, "p" + std::to_string(pid) + "_" + std::to_string(seq));
          ++expected[pid];
          ++got;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      }
      for (uint32_t p = 0u; p < kProducers; ++p) {
        ASSERT_EQ(expected[p], kPerProd + 1u);
      }
    };

    std::thread tc1(run_copy_sub, std::ref(s_copy1));
    std::thread tc2(run_copy_sub, std::ref(s_copy2));
    std::thread tv(run_view_sub, std::ref(s_view));
    for (auto &pt : producers) pt.join();
    tc1.join();
    tc2.join();
    tv.join();
  }
  ASSERT_EQ(ObjPayload::ctors.load(std::memory_order_acquire),
            ObjPayload::dtors.load(std::memory_order_acquire));
  ASSERT_EQ(ObjPayload::live.load(std::memory_order_acquire), 0);

  /* Part 2: Competing move-only unique_ptr (4 producers x 100 + 4 consumers) */
  static std::atomic<int> comp_dtors{0};
  comp_dtors.store(0, std::memory_order_relaxed);
  struct CompObj {
    uint32_t id;
    explicit CompObj(uint32_t v) : id(v) {}
    ~CompObj() { comp_dtors.fetch_add(1, std::memory_order_relaxed); }
  };

  constexpr uint32_t kCProd = 4u, kCPerProd = 100u, kCTotal = kCProd * kCPerProd;
  std::atomic<uint32_t> seen[kCTotal];
  for (uint32_t i = 0u; i < kCTotal; ++i) seen[i].store(0u, std::memory_order_relaxed);

  {
    umx::Topic<std::unique_ptr<CompObj>, 32, umx::Mode::kCompeting> cq;
    std::atomic<uint32_t> consumed{0u};

    std::vector<std::thread> consumers;
    for (int c = 0; c < 4; ++c) {
      consumers.emplace_back([&]() {
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        while (consumed.load(std::memory_order_acquire) < kCTotal) {
          std::unique_ptr<CompObj> item;
          umx::Err rc = sub.Recv(&item, 5);
          if (rc == umx::Err::kOk) {
            ASSERT_NE(item, nullptr);
            ASSERT_LT(item->id, kCTotal);
            ASSERT_EQ(seen[item->id].fetch_add(1u, std::memory_order_relaxed), 0u);
            consumed.fetch_add(1u, std::memory_order_acq_rel);
          } else {
            ASSERT_TRUE(rc == umx::Err::kTimeout || rc == umx::Err::kEmpty);
          }
        }
      });
    }

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kCProd; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(cq);
        for (uint32_t i = 0u; i < kCPerProd; ++i) {
          uint32_t id = p * kCPerProd + i;
          auto ptr = std::make_unique<CompObj>(id);
          umx::Err rc;
          while ((rc = pub.Publish(std::move(ptr))) == umx::Err::kFull) {
            std::this_thread::yield();
          }
          ASSERT_EQ(rc, umx::Err::kOk);
        }
      });
    }

    for (auto &pt : producers) pt.join();
    for (auto &ct : consumers) ct.join();
    ASSERT_EQ(consumed.load(std::memory_order_acquire), kCTotal);
  }

  for (uint32_t i = 0u; i < kCTotal; ++i) {
    ASSERT_EQ(seen[i].load(std::memory_order_acquire), 1u);
  }
  ASSERT_EQ(comp_dtors.load(std::memory_order_acquire), static_cast<int>(kCTotal));
}

TEST(ObjectTopicTest, OverAlignedNonPodAndWrappedTopicDtorCleanup) {
  static std::atomic<int> anp_live{0};
  static std::atomic<int> anp_ctors{0};
  static std::atomic<int> anp_dtors{0};
  anp_live.store(0, std::memory_order_relaxed);
  anp_ctors.store(0, std::memory_order_relaxed);
  anp_dtors.store(0, std::memory_order_relaxed);

  struct alignas(64) AlignedNonPod {
    uint64_t    id = 0u;
    std::string tag;

    AlignedNonPod() noexcept {
      anp_live.fetch_add(1, std::memory_order_relaxed);
      anp_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    AlignedNonPod(uint64_t i, std::string t) noexcept : id(i), tag(std::move(t)) {
      anp_live.fetch_add(1, std::memory_order_relaxed);
      anp_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    AlignedNonPod(const AlignedNonPod &o) noexcept : id(o.id), tag(o.tag) {
      anp_live.fetch_add(1, std::memory_order_relaxed);
      anp_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    AlignedNonPod(AlignedNonPod &&o) noexcept : id(o.id), tag(std::move(o.tag)) {
      anp_live.fetch_add(1, std::memory_order_relaxed);
      anp_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    AlignedNonPod &operator=(const AlignedNonPod &o) noexcept = default;
    AlignedNonPod &operator=(AlignedNonPod &&o) noexcept = default;
    ~AlignedNonPod() noexcept {
      anp_live.fetch_sub(1, std::memory_order_relaxed);
      anp_dtors.fetch_add(1, std::memory_order_relaxed);
    }
  };
  static_assert(alignof(AlignedNonPod) == 64u, "AlignedNonPod must be 64-byte aligned");

  {
    /* STATE_OBJ with 64-byte aligned non-POD */
    umx::Topic<AlignedNonPod, 1> st;
    ASSERT_EQ(reinterpret_cast<uintptr_t>(st.raw()->buf) % 64u, 0u);
    auto sp = umx::Advertise(st);
    ASSERT_EQ(sp.Emplace(10u, "st64_a"), umx::Err::kOk);
    ASSERT_EQ(sp.Emplace(20u, "st64_b"), umx::Err::kOk);
    AlignedNonPod sout;
    ASSERT_EQ(umx::StateGet(st, &sout), umx::Err::kOk);
    ASSERT_EQ(sout.id, 20u);
    ASSERT_EQ(sout.tag, "st64_b");

    /* LOSSLESS with 64-byte aligned non-POD + TryRecvView alignment check across physical wrap */
    umx::Topic<AlignedNonPod, 3, umx::Mode::kLossless> lq;
    ASSERT_EQ(reinterpret_cast<uintptr_t>(lq.raw()->buf) % 64u, 0u);
    auto lp = umx::Advertise(lq);
    auto ls = umx::Subscribe(lq, umx::Start::kOldest);
    for (uint64_t i = 1u; i <= 7u; ++i) {
      ASSERT_EQ(lp.Emplace(i, "lq64_" + std::to_string(i)), umx::Err::kOk);
      umx::View<AlignedNonPod> v;
      ASSERT_EQ(ls.TryRecvView(&v), umx::Err::kOk);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(v.data()) % 64u, 0u);
      ASSERT_EQ(v->id, i);
      ASSERT_EQ(v->tag, "lq64_" + std::to_string(i));
      v.Release();
    }
    /* Leave 2 unconsumed items spanning physical wrap for ~Topic() cleanup */
    ASSERT_EQ(lp.Emplace(8u, "unconsumed_wrap_8"), umx::Err::kOk);
    ASSERT_EQ(lp.Emplace(9u, "unconsumed_wrap_9"), umx::Err::kOk);

    /* COMPETING with 64-byte aligned non-POD + unconsumed wrap cleanup */
    umx::Topic<AlignedNonPod, 3, umx::Mode::kCompeting> cq;
    ASSERT_EQ(reinterpret_cast<uintptr_t>(cq.raw()->buf) % 64u, 0u);
    auto cp = umx::Advertise(cq);
    auto cs = umx::Subscribe(cq, umx::Start::kOldest);
    for (uint64_t i = 1u; i <= 5u; ++i) {
      ASSERT_EQ(cp.Emplace(i, "cq64_" + std::to_string(i)), umx::Err::kOk);
      AlignedNonPod out;
      ASSERT_EQ(cs.TryRecv(&out), umx::Err::kOk);
      ASSERT_EQ(out.id, i);
    }
    ASSERT_EQ(cp.Emplace(6u, "cq_left_6"), umx::Err::kOk);
    ASSERT_EQ(cp.Emplace(7u, "cq_left_7"), umx::Err::kOk);
  }
  ASSERT_EQ(anp_ctors.load(std::memory_order_acquire), anp_dtors.load(std::memory_order_acquire));
  ASSERT_EQ(anp_live.load(std::memory_order_acquire), 0);

  /* Wrapped Lossless non-POD topic destroyed with FREE gap + unconsumed slots */
  ObjPayload::Reset();
  {
    umx::Topic<ObjPayload, 5, umx::Mode::kLossless> topic;
    auto pub = umx::Advertise(topic);
    auto sub = umx::Subscribe(topic, umx::Start::kOldest);
    for (uint32_t i = 1u; i <= 7u; ++i) {
      ASSERT_EQ(pub.Emplace(i, "wrap_" + std::to_string(i)), umx::Err::kOk);
      ObjPayload out;
      ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    }
    /* Advance write_pos by one uncommitted FREE slot manually before committing 2 more items
     * to verify umx_queue_destroy_nonpod skips FREE slots via fixed_stride without leaking later items */
    auto *q = static_cast<umx_queue_ram_t *>(topic.raw()->ram);
    umx_pos_t stride = topic.raw()->cap_bytes / 5u;
    umx_pos_t wp = q->write_pos.load(std::memory_order_relaxed);
    q->write_pos.store((wp + stride) % topic.raw()->pos_mod, std::memory_order_release);

    ASSERT_EQ(pub.Emplace(100u, "after_free_gap_1"), umx::Err::kOk);
    ASSERT_EQ(pub.Emplace(101u, "after_free_gap_2"), umx::Err::kOk);
  }
  ASSERT_EQ(ObjPayload::ctors.load(std::memory_order_acquire),
            ObjPayload::dtors.load(std::memory_order_acquire));
  ASSERT_EQ(ObjPayload::live.load(std::memory_order_acquire), 0);
}

}  // namespace



