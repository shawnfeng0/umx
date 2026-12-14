#include <gtest/gtest.h>

#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic.h>
#include <umx/umx_c.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <vector>

namespace {

struct UtPod {
  uint32_t seq;
  float x;
  float y;
};
UMX_ASSERT_WIRE_POD(UtPod, 12);

struct UtMultiWordPod {
  uint32_t a;
  uint32_t b;
  uint32_t c;
  uint32_t d;
};
UMX_ASSERT_WIRE_POD(UtMultiWordPod, 16);

struct SharedHolder {
  std::shared_ptr<int> ptr{};
  uint32_t seq{0u};
};

struct NoDefaultObj {
  int id;
  std::string tag;

  NoDefaultObj() = delete;
  NoDefaultObj(int v, std::string t) noexcept : id(v), tag(std::move(t)) {}
  NoDefaultObj(const NoDefaultObj &) = default;
  NoDefaultObj(NoDefaultObj &&) noexcept = default;
  NoDefaultObj &operator=(const NoDefaultObj &) = default;
  NoDefaultObj &operator=(NoDefaultObj &&) noexcept = default;
};

std::atomic<uint32_t> g_ut_init_calls{0u};

std::string MakeUtDomain(const char *tag) {
  static std::atomic<uint32_t> seq{1u};
  char buf[64];
  std::snprintf(buf, sizeof(buf), "ut_%s_%u", tag,
                seq.fetch_add(1u, std::memory_order_relaxed));
  return std::string(buf);
}

}  // namespace

// Global / file-scope unified §8.4 topic declarations & definitions
UMX_DECLARE_TOPIC(ut_snap_u32, uint32_t);
UMX_DEFINE_TOPIC(ut_snap_u32, uint32_t, 1);

UMX_DEFINE_TOPIC(ut_u32_init_const, uint32_t, 1, UMX_INIT(42u));
UMX_DEFINE_TOPIC(ut_pod_init_agg, UtPod, 1, UMX_INIT({7u, 1.5f, 2.5f}));
UMX_DEFINE_TOPIC(ut_pod_init_val_lambda, UtPod, 4, UMX_INIT([]() -> UtPod {
  return UtPod{11u, -2.0f, 3.0f};
}));
UMX_DEFINE_TOPIC(ut_pod_init_ptr_lambda, UtPod, 4, UMX_BACKPRESSURE,
                 UMX_INIT([](UtPod *p) {
                   p->seq = 99u;
                   p->x = 4.0f;
                   p->y = -5.0f;
                 }));
UMX_DEFINE_TOPIC(ut_init_counter, uint32_t, 1, UMX_INIT([]() -> uint32_t {
  return g_ut_init_calls.fetch_add(1u, std::memory_order_relaxed) + 100u;
}));

UMX_DECLARE_BYTES_TOPIC(ut_bytes_def);
UMX_DEFINE_BYTES_TOPIC(ut_bytes_def, 2048);
UMX_DEFINE_BYTES_TOPIC(ut_bytes_bp, 2048, UMX_BACKPRESSURE);
UMX_DEFINE_BYTES_TOPIC(ut_bytes_lossless, 2048, UMX_LOSSLESS);

namespace {

TEST(UnifiedTopicTest, MacroDefinitionsAndLazyInitPerNodeWithZeroWakeup) {
  // Confirm zero eager invocation before any Node touches UMX_ID(ut_init_counter).
  const uint32_t base_calls = g_ut_init_calls.load(std::memory_order_acquire);

  const std::string dom_a = MakeUtDomain("macro_a");
  const std::string dom_b = MakeUtDomain("macro_b");
  umx::NodeOptions opt_a{};
  opt_a.domain = dom_a.c_str();
  umx::NodeOptions opt_b{};
  opt_b.domain = dom_b.c_str();
  umx::Node node_a(opt_a);
  umx::Node node_b(opt_b);
  ASSERT_TRUE(node_a.valid() && node_b.valid());

  // Lazy per-Node UMX_INIT invocation count & domain isolation
  ASSERT_EQ(g_ut_init_calls.load(std::memory_order_acquire), base_calls);

  // Attaching EventLoop::OnData / waker with History::kNone sees 0 spurious UMX_INIT events.
  {
    const umx::SubscribeOptions none_opts{false, umx::History::kNone};
    auto sub_c = node_a.Subscribe(UMX_ID(ut_init_counter), none_opts);
    ASSERT_TRUE(sub_c.valid());
    ASSERT_FALSE(sub_c.HasData());
    ASSERT_EQ(g_ut_init_calls.load(std::memory_order_acquire), base_calls + 1u);

    umx::EventLoop loop;
    uint32_t loop_hits = 0u;
    auto h = loop.OnData(sub_c, [&](const uint32_t &) { ++loop_hits; });
    ASSERT_TRUE(h.valid());
    ASSERT_EQ(loop.RunOnce(20ULL * umx::pal::kNsPerMs), UMX_ERR_TIMEOUT);
    ASSERT_EQ(loop_hits, 0u);
    ASSERT_TRUE(loop.Remove(h));

    std::atomic<uint32_t> recv_msgs{0u};
    umx::WakerRegistration reg;
    struct WakerCtx {
      umx::Subscriber<uint32_t> *sub;
      std::atomic<uint32_t> *recv_cnt;
    } wctx{&sub_c, &recv_msgs};
    auto on_wake = [](void *ctx, void *) {
      auto *wc = static_cast<WakerCtx *>(ctx);
      uint32_t v = 0u;
      while (wc->sub->TryRecv(&v) == UMX_OK) {
        wc->recv_cnt->fetch_add(1u, std::memory_order_relaxed);
      }
    };
    ASSERT_EQ(reg.Register(sub_c, umx::MakeCallbackWaker(on_wake, &wctx)),
              UMX_OK);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_EQ(recv_msgs.load(std::memory_order_acquire), 0u);
    reg.Unregister();
  }

  uint32_t cnt_val = 0u;
  ASSERT_EQ(node_a.Get(UMX_ID(ut_init_counter), &cnt_val), UMX_OK);
  ASSERT_EQ(cnt_val, base_calls + 100u);
  ASSERT_EQ(g_ut_init_calls.load(std::memory_order_acquire), base_calls + 1u);

  uint32_t cnt_val_b = 0u;
  ASSERT_EQ(node_b.Get(UMX_ID(ut_init_counter), &cnt_val_b), UMX_OK);
  ASSERT_EQ(cnt_val_b, base_calls + 101u);
  ASSERT_EQ(g_ut_init_calls.load(std::memory_order_acquire), base_calls + 2u);

  // 3-arg UMX_DEFINE_TOPIC (no UMX_INIT) returns EMPTY before publish
  uint32_t empty_snap = 0u;
  ASSERT_EQ(node_a.Get(UMX_ID(ut_snap_u32), &empty_snap), UMX_ERR_EMPTY);

  // 4-arg constant UMX_INIT & free-function DefaultNode umx::Get overload
  uint32_t init_u32 = 0u;
  ASSERT_EQ(node_a.Get(UMX_ID(ut_u32_init_const), &init_u32), UMX_OK);
  ASSERT_EQ(init_u32, 42u);

  UtPod def_pod{};
  ASSERT_EQ(umx::Get(UMX_ID(ut_pod_init_agg), &def_pod), UMX_OK);
  ASSERT_EQ(def_pod.seq, 7u);
  ASSERT_FLOAT_EQ(def_pod.x, 1.5f);
  ASSERT_FLOAT_EQ(def_pod.y, 2.5f);

  // Value-returning lambda (4-arg) & pointer-mutating lambda (5-arg + UMX_BACKPRESSURE)
  UtPod lam_pod{};
  ASSERT_EQ(node_a.Get(UMX_ID(ut_pod_init_val_lambda), &lam_pod), UMX_OK);
  ASSERT_EQ(lam_pod.seq, 11u);
  ASSERT_FLOAT_EQ(lam_pod.x, -2.0f);

  UtPod ptr_pod{};
  ASSERT_EQ(node_a.Get(UMX_ID(ut_pod_init_ptr_lambda), &ptr_pod), UMX_OK);
  ASSERT_EQ(ptr_pod.seq, 99u);
  ASSERT_FLOAT_EQ(ptr_pod.x, 4.0f);
  ASSERT_FLOAT_EQ(ptr_pod.y, -5.0f);

  // Bytes macro defaults to 8 B alignment & 3-arg flags work properly
  {
    auto bp2 = node_a.Advertise(UMX_ID(ut_bytes_def));
    auto bs2 = node_a.Subscribe(UMX_ID(ut_bytes_def));
    ASSERT_TRUE(bp2.valid() && bs2.valid());
    ASSERT_EQ(bp2.Info().payload_align, 8u);
    ASSERT_EQ(bp2.Info().flags, 0u);

    auto bp3 = node_a.Advertise(UMX_ID(ut_bytes_bp));
    auto bs3 = node_a.Subscribe(
        UMX_ID(ut_bytes_bp), umx::SubscribeOptions{true, umx::History::kDefault});
    ASSERT_TRUE(bp3.valid() && bs3.valid());
    ASSERT_TRUE(bs3.has_backpressure());
    ASSERT_EQ(bp3.Info().flags, UMX_BACKPRESSURE);

    auto bpl = node_a.Advertise(UMX_ID(ut_bytes_lossless));
    auto bsl = node_a.Subscribe(UMX_ID(ut_bytes_lossless));
    ASSERT_TRUE(bpl.valid() && bsl.valid());
    ASSERT_TRUE(bsl.has_backpressure());
    ASSERT_EQ(bpl.Info().flags, UMX_LOSSLESS);
  }

  // BytesTopicConfig custom 32 B alignment
  {
    const umx::BytesTopicConfig c32{2048u, UMX_BACKPRESSURE, 32u};
    auto pub32 = node_a.Advertise("/ut/bytes_align32", c32);
    auto sub32 = node_a.Subscribe("/ut/bytes_align32", c32);
    ASSERT_TRUE(pub32.valid() && sub32.valid());
    ASSERT_EQ(pub32.Info().payload_align, 32u);
    const char txt[] = "aligned32";
    ASSERT_EQ(pub32.Publish(txt, sizeof(txt)), UMX_OK);
    umx::BytesView bv;
    ASSERT_EQ(sub32.TryRecv(&bv), UMX_OK);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(bv.data()) % 32u, 0u);
    ASSERT_EQ(std::memcmp(bv.data(), txt, sizeof(txt)), 0);
  }
}

TEST(UnifiedTopicTest, SnapU32AndSnapPodConcurrencyAndBusyLoans) {
  const std::string dom = MakeUtDomain("snap_pod");
  umx::NodeOptions opt{};
  opt.domain = dom.c_str();
  umx::Node node(opt);
  ASSERT_TRUE(node.valid());

  // 1) SnapU32 (uint32_t, depth=1, flags=0)
  {
    auto pub = node.Advertise(UMX_ID(ut_snap_u32));
    auto sub = node.Subscribe(UMX_ID(ut_snap_u32));
    ASSERT_TRUE(pub.valid() && sub.valid());

    uint32_t out = 0u;
    ASSERT_EQ(node.Get(UMX_ID(ut_snap_u32), &out), UMX_ERR_EMPTY);
    ASSERT_EQ(pub.Publish(111u), UMX_OK);
    ASSERT_EQ(node.Get(UMX_ID(ut_snap_u32), &out), UMX_OK);
    ASSERT_EQ(out, 111u);

    {
      auto loan = pub.Loan();
      ASSERT_TRUE(loan.valid());
      *loan = 222u;
      ASSERT_EQ(loan.Send(), UMX_OK);
    }
    ASSERT_EQ(sub.TryRecvLatest(&out), UMX_OK);
    ASSERT_EQ(out, 222u);
    ASSERT_EQ(sub.TryRecv(&out), UMX_ERR_EMPTY);

    // 2 writers + 2 readers concurrent stress on SnapU32
    constexpr uint32_t kIters = 10000u;
    std::atomic<bool> start{false};
    std::atomic<bool> writers_done{false};
    std::atomic<uint32_t> bad{0u};

    auto writer_fn = [&](uint32_t tag) {
      auto wp = node.Advertise(UMX_ID(ut_snap_u32));
      ASSERT_TRUE(wp.valid());
      while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
      for (uint32_t i = 1u; i <= kIters; ++i) {
        const uint32_t val = (tag << 24u) | i;
        ASSERT_EQ(wp.Publish(val), UMX_OK);
      }
    };
    auto reader_fn = [&]() {
      auto rs = node.Subscribe(
          UMX_ID(ut_snap_u32),
          umx::SubscribeOptions{false, umx::History::kNone});
      ASSERT_TRUE(rs.valid());
      while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
      uint32_t v = 0u;
      while (!writers_done.load(std::memory_order_acquire)) {
        if (rs.TryRecv(&v) == UMX_OK) {
          const uint32_t tag = v >> 24u;
          const uint32_t num = v & 0x00FFFFFFu;
          if ((tag != 1u && tag != 2u) || num == 0u || num > kIters) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        umx::pal::ThreadYield();
      }
    };

    std::thread w1(writer_fn, 1u);
    std::thread w2(writer_fn, 2u);
    std::thread r1(reader_fn);
    std::thread r2(reader_fn);
    start.store(true, std::memory_order_release);
    w1.join();
    w2.join();
    writers_done.store(true, std::memory_order_release);
    r1.join();
    r2.join();
    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
    ASSERT_EQ(node.Get(UMX_ID(ut_snap_u32), &out), UMX_OK);
    ASSERT_EQ(out & 0x00FFFFFFu, kIters);
  }

  // 2) SnapPod (multi-word POD, depth=1, flags=0): concurrent Loan UMX_ERR_BUSY + tear-free MT
  {
    const umx::Topic<UtMultiWordPod> kSnapPod("/ut/snap_pod", umx::TopicConfig{1u});
    auto pub = node.Advertise(kSnapPod);
    auto sub = node.Subscribe(kSnapPod);
    ASSERT_TRUE(pub.valid() && sub.valid());

    // Initial publish fills slot 0 -> active; 3 free slots remain in 4-slot desktop SnapPod!
    ASSERT_EQ(pub.Publish(UtMultiWordPod{1u, 2u, 3u, 1u ^ 0xA5A5A5A5u}), UMX_OK);
    UtMultiWordPod out{};
    ASSERT_EQ(node.Get(kSnapPod, &out), UMX_OK);
    ASSERT_EQ(out.a, 1u);

    auto loan1 = pub.Loan();
    auto loan2 = pub.Loan();
    auto loan3 = pub.Loan();
    ASSERT_TRUE(loan1.valid() && loan2.valid() && loan3.valid());

    // All 4 slots occupied (1 active + 3 concurrent Loans) -> 4th Loan returns UMX_ERR_BUSY!
    auto loan_busy = pub.Loan();
    ASSERT_FALSE(loan_busy.valid());
    ASSERT_EQ(loan_busy.error(), UMX_ERR_BUSY);

    *loan1 = UtMultiWordPod{7u, 14u, 21u, 7u ^ 0xA5A5A5A5u};
    ASSERT_EQ(loan1.Send(), UMX_OK);
    loan2.Discard();
    loan3.Discard();

    auto loan4 = pub.Loan();
    ASSERT_TRUE(loan4.valid());
    loan4.Discard();

    ASSERT_EQ(node.Get(kSnapPod, &out), UMX_OK);
    ASSERT_EQ(out.a, 7u);
    ASSERT_EQ(out.b, 14u);
    ASSERT_EQ(out.c, 21u);

    // 2 writers + 2 readers multi-word tear-free check
    constexpr uint32_t kPodIters = 10000u;
    std::atomic<bool> start{false};
    std::atomic<bool> writers_done{false};
    std::atomic<uint32_t> torn{0u};

    auto pod_writer = [&](uint32_t base) {
      auto wp = node.Advertise(kSnapPod);
      ASSERT_TRUE(wp.valid());
      while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
      for (uint32_t i = 1u; i <= kPodIters; ++i) {
        const uint32_t k = base + i;
        umx_err rc = UMX_OK;
        while ((rc = wp.Publish(UtMultiWordPod{
                    k, k * 2u, k * 3u, k ^ 0xA5A5A5A5u})) == UMX_ERR_BUSY) {
          umx::pal::ThreadYield();
        }
        ASSERT_EQ(rc, UMX_OK);
      }
    };
    auto pod_reader = [&]() {
      auto rs = node.Subscribe(kSnapPod);
      ASSERT_TRUE(rs.valid());
      while (!start.load(std::memory_order_acquire)) umx::pal::ThreadYield();
      UtMultiWordPod got{};
      while (!writers_done.load(std::memory_order_acquire)) {
        if (rs.TryRecv(&got) == UMX_OK) {
          if (got.b != got.a * 2u || got.c != got.a * 3u ||
              got.d != (got.a ^ 0xA5A5A5A5u)) {
            torn.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        umx::pal::ThreadYield();
      }
    };

    std::thread pw1(pod_writer, 1000u);
    std::thread pw2(pod_writer, 50000u);
    std::thread pr1(pod_reader);
    std::thread pr2(pod_reader);
    start.store(true, std::memory_order_release);
    pw1.join();
    pw2.join();
    writers_done.store(true, std::memory_order_release);
    pr1.join();
    pr2.join();
    ASSERT_EQ(torn.load(std::memory_order_acquire), 0u);
  }
}

TEST(UnifiedTopicTest, SnapObjSharedPtrEagerDropOverflowAndStaticBusy) {
  const std::string dom = MakeUtDomain("snap_obj");
  umx::NodeOptions opt{};
  opt.domain = dom.c_str();

  auto sp1 = std::make_shared<int>(101);
  auto sp2 = std::make_shared<int>(202);
  {
    umx::Node node(opt);
    ASSERT_TRUE(node.valid());

    // 1) Dynamic SnapObj: Get, eager shared_ptr drop on overwrite, dynamic overflow loans
    const umx::Topic<SharedHolder> kObj("/ut/snap_obj", umx::TopicConfig{1u});
    SharedHolder empty_get{};
    ASSERT_EQ(node.Get(kObj, &empty_get), UMX_ERR_EMPTY);

    auto pub = node.Advertise(kObj);
    auto sub = node.Subscribe(kObj);
    ASSERT_TRUE(pub.valid() && sub.valid());

    ASSERT_EQ(pub.Publish(SharedHolder{sp1, 1u}), UMX_OK);
    ASSERT_EQ(sp1.use_count(), 2);

    {
      SharedHolder got{};
      ASSERT_EQ(node.Get(kObj, &got), UMX_OK);
      ASSERT_EQ(got.seq, 1u);
      ASSERT_EQ(*got.ptr, 101);
      ASSERT_EQ(sp1.use_count(), 3);
    }
    ASSERT_EQ(sp1.use_count(), 2);

    // Overwrite eagerly destroys sp1 inside retired slot (drops immediately to 1)!
    ASSERT_EQ(pub.Publish(SharedHolder{sp2, 2u}), UMX_OK);
    ASSERT_EQ(sp1.use_count(), 1);
    ASSERT_EQ(sp2.use_count(), 2);

    // Hold 5 concurrent Loans simultaneously (> 4 inline slots) -> overflow blocks handle all 5!
    {
      std::vector<umx::Loan<SharedHolder>> loans;
      loans.reserve(5u);
      for (uint32_t i = 0u; i < 5u; ++i) {
        auto ln = pub.Loan();
        ASSERT_TRUE(ln.valid());
        ln->seq = 10u + i;
        loans.push_back(std::move(ln));
      }
      ASSERT_EQ(loans.back().Send(), UMX_OK);
      loans.pop_back();
    }

    // Concurrent stress on dynamic SnapObj verifying no refcount leaks or corruption
    std::atomic<bool> stop{false};
    std::atomic<uint32_t> bad{0u};
    auto shared_stress = std::make_shared<int>(777);
    std::thread reader([&]() {
      auto rs = node.Subscribe(kObj);
      ASSERT_TRUE(rs.valid());
      while (!stop.load(std::memory_order_acquire)) {
        SharedHolder h{};
        if (rs.TryRecv(&h) == UMX_OK) {
          if (h.ptr && *h.ptr != 777 && *h.ptr != 202) {
            bad.fetch_add(1u, std::memory_order_relaxed);
          }
        }
        umx::pal::ThreadYield();
      }
    });
    for (uint32_t i = 0u; i < 500u; ++i) {
      ASSERT_EQ(pub.Publish(SharedHolder{shared_stress, 100u + i}), UMX_OK);
    }
    stop.store(true, std::memory_order_release);
    reader.join();
    ASSERT_EQ(bad.load(std::memory_order_acquire), 0u);
  }
  // Node destroyed -> all internal slot objects destroyed cleanly!
  ASSERT_EQ(sp1.use_count(), 1);
  ASSERT_EQ(sp2.use_count(), 1);

  // 2) Static RegisterStatic SnapObj: inline slot exhaustion returns UMX_ERR_BUSY (no heap fallback!)
  {
    umx::Node node(opt);
    ASSERT_TRUE(node.valid());

    alignas(64) static uint8_t s_obj_buf[1024];
    const umx::Topic<SharedHolder> kStaticObj("/ut/static_snap_obj",
                                              umx::TopicConfig{1u});
    const size_t req = umx::Node::RequiredStaticBytes(kStaticObj);
    ASSERT_GT(req, 0u);
    ASSERT_LE(req, sizeof(s_obj_buf));
    ASSERT_EQ(node.RegisterStatic(kStaticObj, s_obj_buf, sizeof(s_obj_buf)),
              UMX_OK);

    auto spub = node.Advertise(kStaticObj);
    ASSERT_TRUE(spub.valid());

    // 4 inline slots can be loaned concurrently; 5th loan & Publish must return UMX_ERR_BUSY!
    std::vector<umx::Loan<SharedHolder>> held;
    held.reserve(4u);
    for (uint32_t i = 0u; i < 4u; ++i) {
      auto ln = spub.Loan();
      ASSERT_TRUE(ln.valid());
      ln->ptr = sp1;
      ln->seq = i + 1u;
      held.push_back(std::move(ln));
    }

    auto overflow_loan = spub.Loan();
    ASSERT_FALSE(overflow_loan.valid());
    ASSERT_EQ(overflow_loan.error(), UMX_ERR_BUSY);
    ASSERT_EQ(spub.Publish(SharedHolder{sp2, 99u}), UMX_ERR_BUSY);

    held.back().Discard();
    held.pop_back();
    ASSERT_EQ(spub.Publish(SharedHolder{sp2, 99u}), UMX_OK);
    held.clear();

    SharedHolder got{};
    ASSERT_EQ(node.Get(kStaticObj, &got), UMX_OK);
    ASSERT_EQ(got.seq, 99u);
    ASSERT_EQ(*got.ptr, 202);
  }
  ASSERT_EQ(sp1.use_count(), 1);
  ASSERT_EQ(sp2.use_count(), 1);
}

TEST(UnifiedTopicTest, SlotRingMpmcRingObjRingAndGetMatrix) {
  const std::string dom = MakeUtDomain("rings_get");
  umx::NodeOptions opt{};
  opt.domain = dom.c_str();
  umx::Node node(opt);
  ASSERT_TRUE(node.valid());

  // 1) SlotRing (depth=4, flags=0, POD & Bytes): FIFO + TryRecvLatest + Get
  {
    const umx::Topic<UtPod> kSlot("/ut/slot_pod", umx::TopicConfig{4u});
    auto pub = node.Advertise(kSlot);
    auto sub = node.Subscribe(kSlot);
    ASSERT_TRUE(pub.valid() && sub.valid());

    UtPod g{};
    ASSERT_EQ(node.Get(kSlot, &g), UMX_ERR_EMPTY);
    for (uint32_t i = 1u; i <= 5u; ++i) {
      ASSERT_EQ(pub.Publish(UtPod{i, 1.0f * i, 2.0f * i}), UMX_OK);
    }
    ASSERT_EQ(node.Get(kSlot, &g), UMX_OK);
    ASSERT_EQ(g.seq, 5u);

    // Depth=4 retained 2,3,4,5; Get did not alter sub's cursor!
    ASSERT_EQ(sub.TryRecv(&g), UMX_OK);
    ASSERT_EQ(g.seq, 2u);
    ASSERT_EQ(sub.TryRecvLatest(&g), UMX_OK);
    ASSERT_EQ(g.seq, 5u);

    const umx::BytesTopic kSlotBytes("/ut/slot_bytes",
                                     umx::BytesTopicConfig{1024u, 0u});
    auto bpub = node.Advertise(kSlotBytes);
    auto bsub = node.Subscribe(kSlotBytes);
    ASSERT_TRUE(bpub.valid() && bsub.valid());
    const uint32_t w0 = 0x1111u;
    const uint32_t w1 = 0x2222u;
    ASSERT_EQ(bpub.Publish(&w0, sizeof(w0)), UMX_OK);
    ASSERT_EQ(bpub.Publish(&w1, sizeof(w1)), UMX_OK);
    umx::BytesView bv;
    ASSERT_EQ(bsub.TryRecv(&bv), UMX_OK);
    uint32_t got_w = 0u;
    std::memcpy(&got_w, bv.data(), sizeof(got_w));
    ASSERT_EQ(got_w, w0);
  }

  // 2) MpmcRing (UMX_BACKPRESSURE & UMX_LOSSLESS): Get vs UMX_ERR_UNSUPPORTED
  {
    const umx::Topic<UtPod> kBp("/ut/mpmc_bp",
                                umx::TopicConfig{4u, UMX_BACKPRESSURE});
    auto pub = node.Advertise(kBp);
    auto s_strict = node.Subscribe(
        kBp, umx::SubscribeOptions{true, umx::History::kAll});
    ASSERT_TRUE(pub.valid() && s_strict.valid());

    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_EQ(pub.Publish(UtPod{i, 0.0f, 0.0f}), UMX_OK);
    }
    ASSERT_EQ(pub.Publish(UtPod{5u, 0.0f, 0.0f}), UMX_ERR_FULL);

    UtPod g{};
    ASSERT_EQ(node.Get(kBp, &g), UMX_OK);
    ASSERT_EQ(g.seq, 4u);
    ASSERT_EQ(s_strict.TryRecv(&g), UMX_OK);
    ASSERT_EQ(g.seq, 1u);

    const umx::Topic<UtPod> kLossless("/ut/mpmc_lossless",
                                      umx::TopicConfig{4u, UMX_LOSSLESS});
    auto qpub = node.Advertise(kLossless);
    ASSERT_TRUE(qpub.valid());
    ASSERT_EQ(node.Get(kLossless, &g), UMX_ERR_UNSUPPORTED);
    for (uint32_t i = 10u; i < 14u; ++i) {
      ASSERT_EQ(qpub.Publish(UtPod{i, 0.0f, 0.0f}), UMX_OK);
    }
    ASSERT_EQ(qpub.Publish(UtPod{14u, 0.0f, 0.0f}), UMX_ERR_FULL);
    auto qsub = node.Subscribe(kLossless);
    ASSERT_TRUE(qsub.valid());
    ASSERT_EQ(qsub.TryRecv(&g), UMX_OK);
    ASSERT_EQ(g.seq, 10u);
  }

  // 3) ObjRing: copyable Get vs UMX_LOSSLESS, move-only 2nd sub BUSY, Emplace NoDefault + OnData
  {
    auto sp = std::make_shared<int>(314);
    const umx::Topic<SharedHolder> kObjBp(
        "/ut/obj_ring_bp", umx::TopicConfig{4u, UMX_BACKPRESSURE});
    auto opub = node.Advertise(kObjBp);
    ASSERT_TRUE(opub.valid());
    ASSERT_EQ(opub.Publish(SharedHolder{sp, 77u}), UMX_OK);
    SharedHolder ogot{};
    ASSERT_EQ(node.Get(kObjBp, &ogot), UMX_OK);
    ASSERT_EQ(ogot.seq, 77u);
    ASSERT_EQ(*ogot.ptr, 314);

    const umx::Topic<SharedHolder> kObjQ("/ut/obj_ring_q",
                                         umx::TopicConfig{4u, UMX_LOSSLESS});
    auto oqpub = node.Advertise(kObjQ);
    ASSERT_TRUE(oqpub.valid());
    ASSERT_EQ(node.Get(kObjQ, &ogot), UMX_ERR_UNSUPPORTED);

    // Move-only unique_ptr: 2nd concurrent sub returns UMX_ERR_BUSY
    const umx::Topic<std::unique_ptr<int>> kMoveTopic(
        "/ut/obj_move", umx::TopicConfig{4u, UMX_LOSSLESS});
    auto mpub = node.Advertise(kMoveTopic);
    auto msub1 = node.Subscribe(kMoveTopic);
    ASSERT_TRUE(mpub.valid() && msub1.valid());

    auto msub2 = node.Subscribe(kMoveTopic);
    ASSERT_FALSE(msub2.valid());
    ASSERT_EQ(msub2.error(), UMX_ERR_BUSY);

    ASSERT_EQ(mpub.Publish(std::make_unique<int>(909)), UMX_OK);
    {
      umx::EventLoop loop;
      int seen = 0;
      auto h = loop.OnData(msub1, [&](std::unique_ptr<int> &&p) {
        if (p) seen = *p;
        loop.Stop();
      });
      ASSERT_TRUE(h.valid());
      ASSERT_EQ(loop.Run(), UMX_OK);
      ASSERT_EQ(seen, 909);
      ASSERT_TRUE(loop.Remove(h));
    }

    msub1.Close();
    auto msub3 = node.Subscribe(kMoveTopic);
    ASSERT_TRUE(msub3.valid());

    // Non-default-constructible Emplace + EventLoop::OnData
    const umx::Topic<NoDefaultObj> kNoDef(
        "/ut/obj_nodefault", umx::TopicConfig{4u, UMX_BACKPRESSURE});
    auto npub = node.Advertise(kNoDef);
    auto nsub = node.Subscribe(kNoDef);
    ASSERT_TRUE(npub.valid() && nsub.valid());
    ASSERT_EQ(npub.Emplace(512, std::string("emplaced")), UMX_OK);

    umx::EventLoop nd_loop;
    int got_id = 0;
    std::string got_tag;
    auto nd_h = nd_loop.OnData(nsub, [&](const NoDefaultObj &obj) {
      got_id = obj.id;
      got_tag = obj.tag;
      nd_loop.Stop();
    });
    ASSERT_TRUE(nd_h.valid());
    ASSERT_EQ(nd_loop.Run(), UMX_OK);
    ASSERT_EQ(got_id, 512);
    ASSERT_EQ(got_tag, "emplaced");
    ASSERT_TRUE(nd_loop.Remove(nd_h));
  }
}

TEST(UnifiedTopicTest, CompactHandleAndMetaFootprints) {
  constexpr size_t kMaxSubBytes = (sizeof(void *) == 4u) ? 40u : 64u;
  ASSERT_LE(sizeof(umx_topic_meta_t), 32u);
  ASSERT_LE(sizeof(umx::Publisher<uint32_t>), 16u);
  ASSERT_LE(sizeof(umx::Subscriber<uint32_t>), kMaxSubBytes);
  ASSERT_LE(sizeof(umx::BytesPublisher), 16u);
  ASSERT_LE(sizeof(umx::BytesSubscriber), kMaxSubBytes);
  ASSERT_LE(sizeof(umx::RawSubscriber), kMaxSubBytes);
}

TEST(UnifiedTopicTest, SchemeXMpmcSubscriberMoveAndManyStaticSubs) {
  const umx::Topic<UtPod> kStrictStatic("/ut/scheme_x_static_move",
                                        umx::TopicConfig{8u, UMX_BACKPRESSURE});
  const umx::Topic<UtPod> kManyStatic("/ut/scheme_x_many_static",
                                      umx::TopicConfig{4u, UMX_BACKPRESSURE});
  const size_t need_bytes = umx::Node::RequiredStaticBytes(kStrictStatic);
  const size_t many_bytes = umx::Node::RequiredStaticBytes(kManyStatic);
  ASSERT_GT(need_bytes, 0u);
  ASSERT_GT(many_bytes, 0u);
  std::unique_ptr<uint8_t[]> static_arena(new uint8_t[need_bytes + 64u]{});
  std::unique_ptr<uint8_t[]> many_arena(new uint8_t[many_bytes + 64u]{});

  umx::NodeOptions opts{};
  opts.domain = "ut_scheme_x";
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  // 1. Move-construct and move-assign an active static MPMC Subscriber (strict
  //    backpressure and non-copyable move-only object).
  ASSERT_EQ(node.RegisterStatic(kStrictStatic, static_arena.get(),
                                need_bytes + 64u),
            UMX_OK);

  auto pub = node.Advertise(kStrictStatic);
  auto sub1 = node.Subscribe(kStrictStatic, umx::SubscribeOptions{true});
  ASSERT_TRUE(pub.valid() && sub1.valid());
  ASSERT_TRUE(sub1.has_backpressure());

  ASSERT_EQ(pub.Publish(UtPod{1u, 1.0f, 2.0f}), UMX_OK);
  ASSERT_EQ(pub.Publish(UtPod{2u, 3.0f, 4.0f}), UMX_OK);
  UtPod got{};
  ASSERT_EQ(sub1.TryRecv(&got), UMX_OK);
  ASSERT_EQ(got.seq, 1u);

  umx::Subscriber<UtPod> sub2(std::move(sub1));
  ASSERT_FALSE(sub1.valid());
  ASSERT_TRUE(sub2.valid());
  ASSERT_TRUE(sub2.has_backpressure());
  ASSERT_EQ(pub.Publish(UtPod{3u, 5.0f, 6.0f}), UMX_OK);
  ASSERT_EQ(sub2.TryRecv(&got), UMX_OK);
  ASSERT_EQ(got.seq, 2u);
  ASSERT_EQ(sub2.TryRecv(&got), UMX_OK);
  ASSERT_EQ(got.seq, 3u);

  umx::Subscriber<UtPod> sub3 = node.Subscribe(kStrictStatic);
  ASSERT_TRUE(sub3.valid());
  sub3 = std::move(sub2);
  ASSERT_FALSE(sub2.valid());
  ASSERT_TRUE(sub3.valid());
  ASSERT_EQ(pub.Publish(UtPod{4u, 7.0f, 8.0f}), UMX_OK);
  ASSERT_EQ(sub3.TryRecv(&got), UMX_OK);
  ASSERT_EQ(got.seq, 4u);
  sub3.Close();
  pub.Close();

  // Move-only object subscriber move must preserve single-consumer exclusivity
  // until the moved-to subscriber actually closes.
  const umx::Topic<std::unique_ptr<int>> kMoveTopic(
      "/ut/scheme_x_moveonly", umx::TopicConfig{4u, UMX_LOSSLESS});
  auto mpub = node.Advertise(kMoveTopic);
  auto msub1 = node.Subscribe(kMoveTopic);
  ASSERT_TRUE(mpub.valid() && msub1.valid());
  umx::Subscriber<std::unique_ptr<int>> msub2(std::move(msub1));
  ASSERT_FALSE(msub1.valid());
  ASSERT_TRUE(msub2.valid());

  auto msub_dup = node.Subscribe(kMoveTopic);
  ASSERT_FALSE(msub_dup.valid());
  ASSERT_EQ(msub_dup.error(), UMX_ERR_BUSY);

  ASSERT_EQ(mpub.Publish(std::make_unique<int>(99)), UMX_OK);
  std::unique_ptr<int> obj_out;
  ASSERT_EQ(msub2.TryRecv(&obj_out), UMX_OK);
  ASSERT_TRUE(obj_out != nullptr);
  ASSERT_EQ(*obj_out, 99);
  msub2.Close();

  auto msub3 = node.Subscribe(kMoveTopic);
  ASSERT_TRUE(msub3.valid());
  msub3.Close();
  mpub.Close();

  // 2. Static MPMC allows full 4 inline HazardPinTable slots concurrently (and
  //    unlimited sequential churn with zero GroupSlot pool), while dynamic MPMC
  //    supports >10 concurrent subscribers cleanly.
  ASSERT_EQ(
      node.RegisterStatic(kManyStatic, many_arena.get(), many_bytes + 64u),
      UMX_OK);
  auto many_pub = node.Advertise(kManyStatic);
  ASSERT_TRUE(many_pub.valid());
  std::vector<umx::Subscriber<UtPod>> ssubs;
  ssubs.reserve(4u);
  for (size_t i = 0u; i < 4u; ++i) {
    ssubs.push_back(node.Subscribe(kManyStatic));
    ASSERT_TRUE(ssubs.back().valid());
  }
  auto fifth_static = node.Subscribe(kManyStatic);
  ASSERT_FALSE(fifth_static.valid());
  ASSERT_EQ(fifth_static.error(), UMX_ERR_BUSY);

  ASSERT_EQ(many_pub.Publish(UtPod{42u, 1.5f, 2.5f}), UMX_OK);
  for (size_t i = 0u; i < 4u; ++i) {
    UtPod p{};
    ASSERT_EQ(ssubs[i].TryRecv(&p), UMX_OK);
    ASSERT_EQ(p.seq, 42u);
  }
  ssubs.clear();
  for (uint32_t round = 0u; round < 12u; ++round) {
    auto seq_sub = node.Subscribe(kManyStatic);
    ASSERT_TRUE(seq_sub.valid());
    ASSERT_EQ(many_pub.Publish(UtPod{100u + round, 0.0f, 0.0f}), UMX_OK);
    UtPod p{};
    ASSERT_EQ(seq_sub.TryRecv(&p), UMX_OK);
    ASSERT_EQ(p.seq, 100u + round);
    seq_sub.Close();
  }
  many_pub.Close();

  const umx::Topic<UtPod> kManyDyn("/ut/scheme_x_many_dyn",
                                   umx::TopicConfig{4u, UMX_BACKPRESSURE});
  auto dpub = node.Advertise(kManyDyn);
  ASSERT_TRUE(dpub.valid());
  std::vector<umx::Subscriber<UtPod>> dsubs;
  dsubs.reserve(12u);
  for (size_t i = 0u; i < 12u; ++i) {
    dsubs.push_back(node.Subscribe(kManyDyn));
    ASSERT_TRUE(dsubs.back().valid());
  }
  ASSERT_EQ(dpub.Publish(UtPod{77u, 3.0f, 4.0f}), UMX_OK);
  for (size_t i = 0u; i < 12u; ++i) {
    UtPod p{};
    ASSERT_EQ(dsubs[i].TryRecv(&p), UMX_OK);
    ASSERT_EQ(p.seq, 77u);
  }
  dsubs.clear();
  dpub.Close();

  // 3. Concurrent publisher eviction while relocating intrusive MPMC Subscriber.
  const umx::Topic<UtPod> kEvictRace("/ut/scheme_x_evict_race",
                                     umx::TopicConfig{4u, UMX_BACKPRESSURE});
  auto epub = node.Advertise(kEvictRace);
  auto esub = node.Subscribe(kEvictRace);
  ASSERT_TRUE(epub.valid() && esub.valid());
  std::atomic<bool> stop_prod{false};
  std::atomic<uint32_t> published{0u};
  std::thread prod([&] {
    uint32_t seq = 1u;
    while (!stop_prod.load(std::memory_order_acquire)) {
      const umx_err rc = epub.Publish(UtPod{seq, 0.0f, 0.0f});
      ASSERT_TRUE(rc == UMX_OK || rc == UMX_ERR_FULL);
      if (rc == UMX_OK) {
        ++seq;
        published.fetch_add(1u, std::memory_order_release);
        if ((seq & 7u) == 0u) umx::pal::ThreadYield();
      } else {
        umx::pal::ThreadYield();
      }
    }
  });

  uint32_t last_seen = 0u;
  umx::Subscriber<UtPod> slots[4];
  slots[0] = std::move(esub);
  while (published.load(std::memory_order_acquire) == 0u) {
    umx::pal::ThreadYield();
  }
  for (int iter = 0; iter < 64; ++iter) {
    const int cur = iter & 3;
    const int nxt = (iter + 1) & 3;
    UtPod msg{};
    if (slots[cur].TryRecv(&msg) == UMX_OK) {
      ASSERT_GT(msg.seq, last_seen);
      last_seen = msg.seq;
    }
    slots[nxt] = std::move(slots[cur]);
    ASSERT_FALSE(slots[cur].valid());
    ASSERT_TRUE(slots[nxt].valid());
    if ((iter & 7) == 7) umx::pal::ThreadYield();
  }
  stop_prod.store(true, std::memory_order_release);
  prod.join();
  ASSERT_GT(published.load(std::memory_order_acquire), 0u);
  for (auto &s : slots) s.Close();
  epub.Close();
}

}  // namespace
