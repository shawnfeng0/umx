#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

void SeedQueueBase(const umx_topic_t *t, umx_pos_t base) {
  auto *q = static_cast<umx_queue_ram_t *>(t->ram);
  q->write_pos.store(base, std::memory_order_relaxed);
  q->release_pos.store(base, std::memory_order_relaxed);
  q->evict_probe_pos.store(base, std::memory_order_relaxed);
  q->g0.store(base, std::memory_order_relaxed);
  if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) {
    static_cast<umx_queue_ovw_ram_t *>(t->ram)->evict_pos.store(base, std::memory_order_relaxed);
  }
}

struct WrapPacket {
  uint32_t seq;
  uint32_t d0;
  uint32_t d1;
  uint32_t chk;
};

/* 1. Non-power-of-2 physical tail wrap: prime depth & non-pow2 Bytes */
TEST(WraparoundTest, Scenario1NonPow2PhysicalTailWrap) {
  {
    umx::Topic<uint32_t, 7, umx::Mode::kLossless> fq;
    auto pub = umx::Advertise(fq);
    auto sub = umx::Subscribe(fq);
    for (uint32_t round = 0u; round < 70u; ++round) {
      ASSERT_EQ(pub.Publish(round), umx::Err::kOk);
      uint32_t v = 0u;
      ASSERT_EQ(sub.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, round);
    }
  }

  umx::BytesTopic<100, umx::Mode::kLossless> bq;
  ASSERT_EQ(bq.raw()->cap_bytes, 100u);
  auto pub = umx::Advertise(bq);
  auto sub = umx::Subscribe(bq);
  uint8_t buf[100] = {};

  /* Flush-to-end exact fit: 20 B payload -> 24 B stride; 4 * 24 = 96, remaining 4 B -> SKIP wrap */
  for (uint32_t i = 0u; i < 4u; ++i) {
    std::memset(buf, static_cast<int>(i + 1u), 20u);
    ASSERT_EQ(pub.Publish(buf, 20u), umx::Err::kOk);
  }
  for (uint32_t i = 0u; i < 3u; ++i) {
    uint32_t rlen = 0u;
    ASSERT_EQ(sub.TryRecv(buf, sizeof(buf), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, 20u);
    ASSERT_EQ(buf[0], static_cast<uint8_t>(i + 1u));
  }
  /* off_w = 96 -> to_end = 4 < fb = 16 -> SKIP | 4 wraps cleanly to offset 0 */
  std::memset(buf, 0x5Au, 12u);
  ASSERT_EQ(pub.Publish(buf, 12u), umx::Err::kOk);
  uint32_t out_len = 0u;
  ASSERT_EQ(sub.TryRecv(buf, sizeof(buf), &out_len), umx::Err::kOk);
  ASSERT_EQ(out_len, 20u);
  ASSERT_EQ(buf[0], 4u);
  ASSERT_EQ(sub.TryRecv(buf, sizeof(buf), &out_len), umx::Err::kOk);
  ASSERT_EQ(out_len, 12u);
  ASSERT_EQ(buf[0], 0x5Au);

  /* Empty large frame (> cap / 2) at non-zero off_w = 16 triggers empty fast-forward cleanly */
  ASSERT_FALSE(sub.HasData());
  for (uint32_t k = 0u; k < 5u; ++k) {
    std::memset(buf, static_cast<int>(0x70u + k), 72u);
    ASSERT_EQ(pub.Publish(buf, 72u), umx::Err::kOk);
    ASSERT_EQ(sub.TryRecv(buf, sizeof(buf), &out_len), umx::Err::kOk);
    ASSERT_EQ(out_len, 72u);
    ASSERT_EQ(buf[0], static_cast<uint8_t>(0x70u + k));
    ASSERT_EQ(buf[71], static_cast<uint8_t>(0x70u + k));
  }
}

/* 2. pos_mod / 2 and pos_mod -> 0 dual wraparound (base % cap == 0 and != 0) */
TEST(WraparoundTest, Scenario2HalfModAndFullModZeroBoundary) {
  umx::BytesTopic<100, umx::Mode::kLossless> bq;
  const umx_pos_t cap = bq.raw()->cap_bytes;
  const umx_pos_t mod = bq.raw()->pos_mod;
  ASSERT_EQ(mod % cap, 0u);

  const umx_pos_t half_aligned = (mod >> 1u) - ((mod >> 1u) % cap);
  const umx_pos_t bases[4] = {
    half_aligned - cap,         /* base % cap == 0 crossing pos_mod / 2 */
    half_aligned - 48u,         /* base % cap != 0 crossing pos_mod / 2 */
    mod - cap,                  /* base % cap == 0 crossing pos_mod -> 0 */
    mod - 48u                   /* base % cap != 0 crossing pos_mod -> 0 */
  };

  for (size_t b = 0u; b < 4u; ++b) {
    SeedQueueBase(bq.raw(), bases[b]);
    auto pub = umx::Advertise(bq);
    auto sub = umx::Subscribe(bq);
    for (uint32_t i = 0u; i < 8u; ++i) {
      uint32_t payload[5] = { i, i + 1u, i + 2u, i + 3u, i ^ 0xBEEFu };
      ASSERT_EQ(pub.Publish(payload, sizeof(payload)), umx::Err::kOk);

      umx::BytesView view;
      ASSERT_EQ(sub.TryRecvView(&view), umx::Err::kOk);
      ASSERT_EQ(view.size(), sizeof(payload));
      uint32_t rd[5] = {};
      std::memcpy(rd, view.data(), sizeof(rd));
      ASSERT_EQ(rd[0], i);
      ASSERT_EQ(rd[4], i ^ 0xBEEFu);
      view.Release();
    }
    ASSERT_FALSE(umx_sub_has_data(sub.native_handle()));
  }
}

/* 3. Loan across physical tail and pos_mod (shrink CAS, shrink SKIP, cancel SKIP, UMX_START_TAIL) */
TEST(WraparoundTest, Scenario3LoanAcrossTailAndMod) {
  umx::BytesTopic<100, umx::Mode::kLossless> bq;
  const umx_pos_t mod = bq.raw()->pos_mod;
  SeedQueueBase(bq.raw(), mod - 24u);  /* off_w = 76, to_end = 24 */

  auto pub = umx::Advertise(bq);
  auto sub = umx::Subscribe(bq);

  /* Case A: Loan wraps via SKIP | 24 to pos=0 (wrapped across mod), then shrink CAS rolls back write_pos */
  {
    umx::BytesLoan l;
    ASSERT_EQ(pub.Loan(40u, &l), umx::Err::kOk);
    ASSERT_EQ(l.capacity(), 40u);
    std::memset(l.data(), 0x11, 8u);
    ASSERT_EQ(l.Send(8u), umx::Err::kOk);
    /* rp/sub still at mod-24 (24 B SKIP) + 12 B frame = 36 B used -> 64 B free;
     * without shrink only 32 B would be free, so 56 B payload (60 B stride) fits iff shrink succeeded. */
    uint8_t big[56] = {};
    big[0] = 0x22u;
    ASSERT_EQ(pub.Publish(big, sizeof(big)), umx::Err::kOk);

    uint8_t rd[100] = {};
    uint32_t len = 0u;
    ASSERT_EQ(sub.TryRecv(rd, sizeof(rd), &len), umx::Err::kOk);
    ASSERT_EQ(len, 8u);
    ASSERT_EQ(rd[0], 0x11u);
    ASSERT_EQ(sub.TryRecv(rd, sizeof(rd), &len), umx::Err::kOk);
    ASSERT_EQ(len, sizeof(big));
    ASSERT_EQ(rd[0], 0x22u);
  }

  /* Case B: Out-of-order shrink failure writes tail SKIP before DATA + UMX_START_TAIL safety */
  SeedQueueBase(bq.raw(), mod - 44u);  /* off_w = 56, to_end = 44 */
  umx::BytesLoan l1, l2;
  ASSERT_EQ(pub.Loan(32u, &l1), umx::Err::kOk);   /* str=36 at mod-44..mod-8 */
  ASSERT_EQ(pub.Loan(16u, &l2), umx::Err::kOk);   /* to_end=8 -> SKIP|8 at mod-8, l2 at 0..20 */
  std::memset(l1.data(), 0xAA, 4u);
  std::memset(l2.data(), 0xBB, 12u);

  /* l2 commits first; UMX_START_TAIL must stop at l1 (FREE) rather than jumping into tail skip */
  ASSERT_EQ(l2.Send(12u), umx::Err::kOk);
  auto sub_tail = umx::Subscribe(bq, umx::Start::kTail);
  ASSERT_FALSE(sub_tail.HasData());

  /* Now l1 shrinks to 4 B -> CAS fails -> tail SKIP | 28 written before DATA | 4 */
  ASSERT_EQ(l1.Send(4u), umx::Err::kOk);
  ASSERT_TRUE(sub_tail.HasData());

  /* Cancel test on fresh loan across mod */
  umx::BytesLoan l3;
  ASSERT_EQ(pub.Loan(12u, &l3), umx::Err::kOk);
  l3.Cancel();
  uint32_t tail_val = 0xCAFEu;
  ASSERT_EQ(pub.Publish(&tail_val, sizeof(tail_val)), umx::Err::kOk);

  uint8_t out[64] = {};
  uint32_t out_len = 0u;
  ASSERT_EQ(sub_tail.TryRecv(out, sizeof(out), &out_len), umx::Err::kOk);
  ASSERT_EQ(out_len, 4u);
  ASSERT_EQ(out[0], 0xAAu);
  ASSERT_EQ(sub_tail.TryRecv(out, sizeof(out), &out_len), umx::Err::kOk);
  ASSERT_EQ(out_len, 12u);
  ASSERT_EQ(out[0], 0xBBu);
  ASSERT_EQ(sub_tail.TryRecv(out, sizeof(out), &out_len), umx::Err::kOk);
  ASSERT_EQ(out_len, sizeof(tail_val));
  uint32_t got_tail = 0u;
  std::memcpy(&got_tail, out, sizeof(got_tail));
  ASSERT_EQ(got_tail, 0xCAFEu);
}

/* 4. Pin/View held across pos_mod reclaiming with two-segment zeroing vs fixed 4B zeroing */
TEST(WraparoundTest, Scenario4ViewPinAndTwoSegmentZeroAcrossMod) {
  {
    umx::Topic<WrapPacket, 5, umx::Mode::kLossless> fq;
    const umx_pos_t cap = fq.raw()->cap_bytes;
    const umx_pos_t mod = fq.raw()->pos_mod;
    const umx_pos_t stride = cap / 5u;
    SeedQueueBase(fq.raw(), mod - 2u * stride);

    auto pub = umx::Advertise(fq);
    auto sub = umx::Subscribe(fq);
    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_EQ(pub.Publish(WrapPacket{i, i, i, i}), umx::Err::kOk);
    }

    umx::View<WrapPacket> pinned;
    ASSERT_EQ(sub.TryRecvView(&pinned), umx::Err::kOk);
    ASSERT_EQ(pinned->seq, 0u);
    /* Holding view returns BUSY on re-recv and clamps release_pos */
    ASSERT_EQ(sub.TryRecvView(&pinned), umx::Err::kBusy);

    for (uint32_t i = 1u; i < 4u; ++i) {
      WrapPacket pkt{};
      ASSERT_EQ(sub.TryRecv(&pkt), umx::Err::kBusy);
    }
    pinned.Release();
  }

  /* Clean fixed-size & Bytes view pin across mod -> 0 */
  {
    umx::Topic<WrapPacket, 5, umx::Mode::kLossless> fq;
    const umx_pos_t mod = fq.raw()->pos_mod;
    const umx_pos_t stride = fq.raw()->cap_bytes / 5u;
    SeedQueueBase(fq.raw(), mod - 2u * stride);
    auto pub = umx::Advertise(fq);
    auto s_view = umx::Subscribe(fq);
    auto s_copy = umx::Subscribe(fq);

    for (uint32_t i = 0u; i < 4u; ++i) {
      ASSERT_EQ(pub.Publish(WrapPacket{i, 1u, 2u, i ^ 3u}), umx::Err::kOk);
    }
    umx::View<WrapPacket> v;
    ASSERT_EQ(s_view.TryRecvView(&v), umx::Err::kOk);
    ASSERT_EQ(v->seq, 0u);
    for (uint32_t i = 0u; i < 4u; ++i) {
      WrapPacket tmp{};
      ASSERT_EQ(s_copy.TryRecv(&tmp), umx::Err::kOk);
      ASSERT_EQ(tmp.seq, i);
      if (i > 0u) {
        ASSERT_EQ(s_view.TryRecv(&tmp), umx::Err::kBusy);
      }
    }
    auto *q = static_cast<umx_queue_ram_t *>(fq.raw()->ram);
    umx_pos_t rp_before = q->release_pos.load(std::memory_order_acquire);
    ASSERT_EQ(rp_before, mod - 2u * stride);

    v.Release();
    /* Release now advances release_pos across mod -> 0 after s_view reads remaining 3 msgs */
    for (uint32_t i = 1u; i < 4u; ++i) {
      WrapPacket tmp{};
      ASSERT_EQ(s_view.TryRecv(&tmp), umx::Err::kOk);
      ASSERT_EQ(tmp.seq, i);
    }
    umx_pos_t rp_after = q->release_pos.load(std::memory_order_acquire);
    ASSERT_EQ(rp_after, 2u * stride);
  }

  umx::BytesTopic<100, umx::Mode::kLossless> bq;
  SeedQueueBase(bq.raw(), bq.raw()->pos_mod - 32u);
  auto bpub = umx::Advertise(bq);
  auto bsub = umx::Subscribe(bq);
  uint8_t msg[24] = {};
  for (uint32_t i = 0u; i < 3u; ++i) {
    std::memset(msg, static_cast<int>(i + 10u), sizeof(msg));
    ASSERT_EQ(bpub.Publish(msg, 20u), umx::Err::kOk);
  }
  umx::BytesView bv;
  ASSERT_EQ(bsub.TryRecvView(&bv), umx::Err::kOk);
  ASSERT_EQ(bv.data()[0], 10u);
  bv.Release();
  uint32_t rlen = 0u;
  ASSERT_EQ(bsub.TryRecv(msg, sizeof(msg), &rlen), umx::Err::kOk);
  ASSERT_EQ(msg[0], 11u);
  ASSERT_EQ(bsub.TryRecv(msg, sizeof(msg), &rlen), umx::Err::kOk);
  ASSERT_EQ(msg[0], 12u);
}

/* 5. Overwrite eviction across pos_mod, dropped_bytes, optimistic retry, and all-FREE BUSY */
TEST(WraparoundTest, Scenario5OverwriteEvictionAcrossModAndAllFreeBusy) {
  {
    umx::BytesTopic<100, umx::Mode::kOverwrite> obq;
    const umx_pos_t mod = obq.raw()->pos_mod;
    SeedQueueBase(obq.raw(), mod - 32u);

    auto pub = umx::Advertise(obq);
    auto slow = umx::Subscribe(obq);

    uint8_t p[20] = {};
    /* Publish 6 frames of 20 B payload (24 B stride), overflowing cap=100 across mod */
    for (uint32_t i = 1u; i <= 6u; ++i) {
      std::memset(p, static_cast<int>(i), sizeof(p));
      ASSERT_EQ(pub.Publish(p, sizeof(p)), umx::Err::kOk);
    }
    ASSERT_GT(slow.DroppedBytes(), 0u);
    uint8_t got[32] = {};
    uint32_t rlen = 0u;
    ASSERT_EQ(slow.TryRecv(got, sizeof(got), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(p));
    /* Must land on exact valid frame header (all bytes equal) */
    for (size_t k = 1u; k < sizeof(p); ++k) ASSERT_EQ(got[k], got[0]);
    ASSERT_GE(got[0], 3u);
  }

  /* Concurrent writer + reader stress right across pos_mod boundary */
  {
    umx::Topic<WrapPacket, 5, umx::Mode::kOverwrite> fq;
    const umx_pos_t stride = fq.raw()->cap_bytes / 5u;
    SeedQueueBase(fq.raw(), fq.raw()->pos_mod - 2u * stride);
    auto pub = umx::Advertise(fq);
    auto sub = umx::Subscribe(fq);

    std::atomic<bool> stop{false};
    std::thread r([&]() {
      while (!stop.load(std::memory_order_acquire)) {
        WrapPacket pkt{};
        if (sub.TryRecv(&pkt) == umx::Err::kOk) {
          ASSERT_EQ(pkt.chk, pkt.seq ^ 0xABCDu);
        }
      }
    });
    for (uint32_t i = 1u; i <= 500u; ++i) {
      ASSERT_EQ(pub.Publish(WrapPacket{i, i, i, i ^ 0xABCDu}), umx::Err::kOk);
    }
    stop.store(true, std::memory_order_release);
    r.join();
  }

  /* All-FREE slots under white-box lockless condition return immediate UMX_ERR_BUSY */
  {
    umx::Topic<uint32_t, 3, umx::Mode::kOverwrite> fq;
    auto *ovw = static_cast<umx_queue_ovw_ram_t *>(fq.raw()->ram);
    ovw->base.write_pos.store(fq.raw()->cap_bytes, std::memory_order_relaxed); /* rp=0, wp=cap, all headers FREE(0) */
    auto pub = umx::Advertise(fq);
    ASSERT_EQ(pub.Publish(99u), umx::Err::kBusy);
  }
}

/* 6. Lossless g0 boot retention & 1 -> 0 close across pos_mod */
TEST(WraparoundTest, Scenario6LosslessBootRetentionAndOneToZeroAcrossMod) {
  umx::Topic<uint32_t, 5, umx::Mode::kLossless> lq;
  const umx_pos_t stride = lq.raw()->cap_bytes / 5u;
  SeedQueueBase(lq.raw(), lq.raw()->pos_mod - 2u * stride);

  auto pub = umx::Advertise(lq);
  for (uint32_t i = 1u; i <= 5u; ++i) {
    ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
  }
  ASSERT_EQ(pub.Publish(6u), umx::Err::kFull);

  {
    auto sub1 = umx::Subscribe(lq, umx::Start::kOldest);
    uint32_t v = 0u;
    ASSERT_EQ(sub1.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(v, 1u);
    ASSERT_EQ(sub1.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(v, 2u);
    /* sub1 closes (1 -> 0), advancing g0 past consumed 1 & 2 across mod */
  }

  auto sub2 = umx::Subscribe(lq, umx::Start::kOldest);
  for (uint32_t expected = 3u; expected <= 5u; ++expected) {
    uint32_t v = 0u;
    ASSERT_EQ(sub2.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(v, expected);
  }
  uint32_t dummy = 0u;
  ASSERT_EQ(sub2.TryRecv(&dummy), umx::Err::kEmpty);
}

/* 7. Competing workers across pos_mod, unique_ptr move-out, and START_TAIL rejection */
TEST(WraparoundTest, Scenario7CompetingWorkersMoveOutAcrossMod) {
  static std::atomic<int> ptr_dtors{0};
  struct PtrObj {
    int val = 0;
    PtrObj() = default;
    explicit PtrObj(int v) : val(v) {}
    ~PtrObj() { ptr_dtors.fetch_add(1, std::memory_order_relaxed); }
  };

  ptr_dtors.store(0, std::memory_order_relaxed);
  constexpr uint32_t kTotal = 40u;
  {
    umx::Topic<std::unique_ptr<PtrObj>, 5, umx::Mode::kCompeting> cq;
    const umx_pos_t stride = cq.raw()->cap_bytes / 5u;
    SeedQueueBase(cq.raw(), cq.raw()->pos_mod - 2u * stride);

    /* UMX_START_TAIL must be rejected for COMPETING */
    umx_sub_t bad = UMX_SUB_INIT;
    ASSERT_EQ(umx_open_sub(cq.raw(), UMX_START_TAIL, &bad), UMX_ERR_INVALID);

    auto pub = umx::Advertise(cq);
    auto w1 = umx::Subscribe(cq, umx::Start::kOldest);
    auto w2 = umx::Subscribe(cq, umx::Start::kOldest);

    std::atomic<uint64_t> sum{0u};
    std::atomic<uint32_t> cnt{0u};
    std::atomic<bool> stop{false};

    auto run_worker = [&](umx::Subscriber<std::unique_ptr<PtrObj>> &s) {
      while (!stop.load(std::memory_order_acquire) || s.HasData()) {
        std::unique_ptr<PtrObj> item;
        if (s.TryRecv(&item) == umx::Err::kOk) {
          ASSERT_NE(item, nullptr);
          sum.fetch_add(static_cast<uint64_t>(item->val), std::memory_order_relaxed);
          cnt.fetch_add(1u, std::memory_order_acq_rel);
        } else {
          std::this_thread::yield();
        }
      }
    };

    std::thread t1(run_worker, std::ref(w1));
    std::thread t2(run_worker, std::ref(w2));
    for (uint32_t i = 1u; i <= kTotal; ++i) {
      auto ptr = std::make_unique<PtrObj>(static_cast<int>(i));
      while (pub.Publish(std::move(ptr)) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    while (cnt.load(std::memory_order_acquire) < kTotal) {
      std::this_thread::yield();
    }
    stop.store(true, std::memory_order_release);
    t1.join();
    t2.join();
    ASSERT_EQ(sum.load(), (uint64_t)kTotal * (kTotal + 1u) / 2u);
  }
  ASSERT_EQ(ptr_dtors.load(), static_cast<int>(kTotal));
}

/* 8. State STATE_PP (30-bit gen) & STATE_OBJ (26-bit gen) wraparound past max -> 1 */
TEST(WraparoundTest, Scenario8StateGenOverflowWraparound) {
  /* STATE_PP 30-bit wraparound */
  {
    umx::Topic<uint32_t, 1> st;
    auto *ram = static_cast<umx_state_pp_ram_t *>(st.raw()->ram);
    ram->ctrl.store((UMX_PP_GEN_MASK - 1u) << UMX_PP_GEN_SHIFT, std::memory_order_relaxed);
    auto pub = umx::Advertise(st);
    auto sub = umx::Subscribe(st, umx::Start::kOldest);

    uint32_t v = 0u;
    ASSERT_EQ(sub.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(pub.Publish(111u), umx::Err::kOk);
    ASSERT_EQ(sub.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(v, 111u);
    ASSERT_EQ((ram->ctrl.load() >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK, UMX_PP_GEN_MASK);

    /* Next publish wraps UMX_PP_GEN_MASK -> 1 (skipping 0) */
    ASSERT_EQ(pub.Publish(222u), umx::Err::kOk);
    ASSERT_EQ((ram->ctrl.load() >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK, 1u);
    ASSERT_TRUE(sub.HasData());
    ASSERT_EQ(sub.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(v, 222u);
    ASSERT_EQ(sub.TryRecv(&v), umx::Err::kEmpty);
  }

  /* STATE_OBJ 26-bit wraparound */
  {
    struct ObjWrap {
      uint32_t x = 0u;
      std::string s;
      ObjWrap() = default;
      ObjWrap(uint32_t a, std::string b) : x(a), s(std::move(b)) {}
    };
    umx::Topic<ObjWrap, 1> st;
    auto *ram = static_cast<umx_state_obj_ram_t *>(st.raw()->ram);
    ram->ctrl.store((UMX_OBJ_GEN_MASK - 1u) << UMX_OBJ_GEN_SHIFT, std::memory_order_relaxed);

    auto pub = umx::Advertise(st);
    auto sub = umx::Subscribe(st, umx::Start::kTail);
    ASSERT_FALSE(sub.HasData());

    ASSERT_EQ(pub.Emplace(1u, "max"), umx::Err::kOk);
    ASSERT_EQ((ram->ctrl.load() >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK, UMX_OBJ_GEN_MASK);
    ObjWrap out;
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.x, 1u);

    ASSERT_EQ(pub.Emplace(2u, "wrapped"), umx::Err::kOk);
    ASSERT_EQ((ram->ctrl.load() >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK, 1u);
    ASSERT_TRUE(sub.HasData());
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.x, 2u);
    ASSERT_EQ(out.s, "wrapped");
  }
}

/* 9. Long-paused Overwrite slow sub across pos_mod/2 and pos_mod -> 0 (>7 full laps) */
TEST(WraparoundTest, Scenario9LongPausedOverwriteSubAcrossHalfAndFullMod) {
  umx::BytesTopic<100, umx::Mode::kOverwrite> obq;
  const umx_pos_t cap = obq.raw()->cap_bytes;
  const umx_pos_t mod = obq.raw()->pos_mod;
  const umx_pos_t half_aligned = (mod >> 1u) - ((mod >> 1u) % cap);
  const umx_pos_t bases[2] = { half_aligned - 32u, mod - 32u };

  for (size_t b = 0u; b < 2u; ++b) {
    SeedQueueBase(obq.raw(), bases[b]);
    auto pub  = umx::Advertise(obq);
    auto slow = umx::Subscribe(obq, umx::Start::kOldest);

    uint8_t msg[20] = {};
    for (uint32_t i = 1u; i <= 30u; ++i) {
      uint32_t chk = i ^ 0xCAFEBABEu;
      std::memcpy(msg, &i, sizeof(i));
      std::memcpy(msg + 4u, &chk, sizeof(chk));
      for (size_t k = 8u; k < sizeof(msg); ++k) {
        msg[k] = static_cast<uint8_t>((i * 7u + k) & 0xFFu);
      }
      ASSERT_EQ(pub.Publish(msg, sizeof(msg)), umx::Err::kOk);
    }
    ASSERT_GT(slow.DroppedBytes(), 0u);

    uint32_t count = 0u, last_seq = 0u;
    uint8_t  out[32] = {};
    uint32_t rlen = 0u;
    umx::Err rc;
    while ((rc = slow.TryRecv(out, sizeof(out), &rlen)) == umx::Err::kOk) {
      ASSERT_EQ(rlen, sizeof(msg));
      uint32_t seq = 0u, chk = 0u;
      std::memcpy(&seq, out, sizeof(seq));
      std::memcpy(&chk, out + 4u, sizeof(chk));
      ASSERT_EQ(chk, seq ^ 0xCAFEBABEu);
      for (size_t k = 8u; k < sizeof(msg); ++k) {
        ASSERT_EQ(out[k], static_cast<uint8_t>((seq * 7u + k) & 0xFFu));
      }
      ASSERT_GT(seq, last_seq);
      last_seq = seq;
      ++count;
    }
    ASSERT_EQ(rc, umx::Err::kEmpty);
    ASSERT_GE(count, 1u);
    ASSERT_EQ(last_seq, 30u);
  }
}

/* 10. Concurrent var-len Bytes Loan+shrink + TryRecvView + 0B crossing pos_mod -> 0 */
TEST(WraparoundTest, Scenario10ConcurrentVarLenBytesLoanShrinkViewAcrossMod) {
  umx::BytesTopic<128, umx::Mode::kLossless> bq;
  const umx_pos_t mod = bq.raw()->pos_mod;
  SeedQueueBase(bq.raw(), mod - 64u);

  auto s_copy = umx::Subscribe(bq, umx::Start::kOldest);
  auto s_view = umx::Subscribe(bq, umx::Start::kOldest);

  constexpr uint32_t kProds = 2u, kPerProd = 100u, kEmptyTotal = 20u, kNonEmptyPerProd = 90u, kAllTotal = 200u;

  auto fill_frame = [](uint8_t *buf, uint32_t pid, uint32_t seq, uint32_t len) {
    ASSERT_GE(len, 12u);
    ASSERT_LE(len, 36u);
    std::memcpy(buf, &pid, sizeof(pid));
    std::memcpy(buf + 4u, &seq, sizeof(seq));
    uint32_t chk = (pid * 1315423911u) ^ (seq * 2654435761u) ^ len;
    for (uint32_t i = 8u; i < len - 4u; ++i) {
      buf[i] = static_cast<uint8_t>((pid + seq + i) & 0xFFu);
      chk ^= static_cast<uint32_t>(buf[i]) << ((i & 3u) * 8u);
    }
    std::memcpy(buf + (len - 4u), &chk, sizeof(chk));
  };

  auto check_frame = [](const uint8_t *buf, uint32_t len, uint32_t *out_pid, uint32_t *out_seq) {
    ASSERT_GE(len, 12u);
    ASSERT_LE(len, 36u);
    uint32_t pid = 0u, seq = 0u, got_chk = 0u;
    std::memcpy(&pid, buf, sizeof(pid));
    std::memcpy(&seq, buf + 4u, sizeof(seq));
    std::memcpy(&got_chk, buf + (len - 4u), sizeof(got_chk));
    uint32_t expected_chk = (pid * 1315423911u) ^ (seq * 2654435761u) ^ len;
    for (uint32_t i = 8u; i < len - 4u; ++i) {
      ASSERT_EQ(buf[i], static_cast<uint8_t>((pid + seq + i) & 0xFFu));
      expected_chk ^= static_cast<uint32_t>(buf[i]) << ((i & 3u) * 8u);
    }
    ASSERT_EQ(got_chk, expected_chk);
    *out_pid = pid;
    *out_seq = seq;
  };

  std::vector<std::thread> producers;
  for (uint32_t p = 0u; p < kProds; ++p) {
    producers.emplace_back([&, p]() {
      auto pub = umx::Advertise(bq);
      uint8_t buf[36] = {};
      uint32_t seq = 0u;
      for (uint32_t i = 1u; i <= kPerProd; ++i) {
        bool use_loan = ((i % 2u) == 0u);
        if ((i % 10u) == 0u) {
          if (use_loan) {
            umx::BytesLoan l;
            while (pub.Loan(40u, &l) == umx::Err::kFull) std::this_thread::yield();
            ASSERT_EQ(l.Send(0u), umx::Err::kOk);
          } else {
            while (pub.Publish(nullptr, 0u) == umx::Err::kFull) std::this_thread::yield();
          }
        } else {
          ++seq;
          uint32_t len = 12u + ((p * 7u + i * 5u) % 25u);
          if (use_loan) {
            umx::BytesLoan l;
            while (pub.Loan(40u, &l) == umx::Err::kFull) std::this_thread::yield();
            fill_frame(l.data(), p, seq, len);
            ASSERT_EQ(l.Send(len), umx::Err::kOk);
          } else {
            fill_frame(buf, p, seq, len);
            while (pub.Publish(buf, len) == umx::Err::kFull) std::this_thread::yield();
          }
        }
      }
    });
  }

  std::thread t_copy([&]() {
    uint32_t expected[kProds] = {1u, 1u};
    uint32_t empty_cnt = 0u, total = 0u;
    uint8_t  buf[64] = {};
    while (total < kAllTotal) {
      uint32_t rlen = 0u;
      umx::Err rc = s_copy.TryRecv(buf, sizeof(buf), &rlen);
      if (rc == umx::Err::kOk) {
        if (rlen == 0u) {
          ++empty_cnt;
        } else {
          uint32_t pid = 0u, seq = 0u;
          check_frame(buf, rlen, &pid, &seq);
          ASSERT_LT(pid, kProds);
          ASSERT_EQ(seq, expected[pid]);
          ++expected[pid];
        }
        ++total;
      } else {
        ASSERT_EQ(rc, umx::Err::kEmpty);
        std::this_thread::yield();
      }
    }
    ASSERT_EQ(empty_cnt, kEmptyTotal);
    for (uint32_t p = 0u; p < kProds; ++p) ASSERT_EQ(expected[p], kNonEmptyPerProd + 1u);
  });

  std::thread t_view([&]() {
    uint32_t expected[kProds] = {1u, 1u};
    uint32_t empty_cnt = 0u, total = 0u;
    while (total < kAllTotal) {
      umx::BytesView bv;
      umx::Err rc = s_view.TryRecvView(&bv);
      if (rc == umx::Err::kOk) {
        ASSERT_TRUE(bv.valid());
        if (bv.size() == 0u) {
          ++empty_cnt;
        } else {
          uint32_t pid = 0u, seq = 0u;
          check_frame(bv.data(), bv.size(), &pid, &seq);
          ASSERT_LT(pid, kProds);
          ASSERT_EQ(seq, expected[pid]);
          ++expected[pid];
        }
        bv.Release();
        ++total;
      } else {
        ASSERT_EQ(rc, umx::Err::kEmpty);
        std::this_thread::yield();
      }
    }
    ASSERT_EQ(empty_cnt, kEmptyTotal);
    for (uint32_t p = 0u; p < kProds; ++p) ASSERT_EQ(expected[p], kNonEmptyPerProd + 1u);
  });

  for (auto &pt : producers) pt.join();
  t_copy.join();
  t_view.join();

  auto *q = static_cast<umx_queue_ram_t *>(bq.raw()->ram);
  ASSERT_LT(q->write_pos.load(std::memory_order_acquire), mod >> 1u);
}

/* 11. Concurrent STATE_PP (30-bit) and STATE_OBJ (26-bit) generation rollover stress */
TEST(WraparoundTest, Scenario11ConcurrentStatePpAndObjGenRolloverStress) {
  /* Sub-case A: STATE_PP 30-bit rollover */
  {
    umx::Topic<WrapPacket, 1> st;
    {
      auto pub_init = umx::Advertise(st);
      ASSERT_EQ(pub_init.Publish(WrapPacket{1u, 1u, 2u, 1u ^ 0x55AAu}), umx::Err::kOk);
    }
    auto *ram = static_cast<umx_state_pp_ram_t *>(st.raw()->ram);
    uint32_t low = ram->ctrl.load(std::memory_order_relaxed) & ~(UMX_PP_GEN_MASK << UMX_PP_GEN_SHIFT);
    ram->ctrl.store(low | ((UMX_PP_GEN_MASK - 50u) << UMX_PP_GEN_SHIFT), std::memory_order_relaxed);

    std::atomic<int>      readers_ready{0};
    std::atomic<bool>     writer_done{false};
    std::atomic<uint64_t> total_reads{0u};

    std::thread r_sub([&]() {
      auto sub = umx::Subscribe(st, umx::Start::kOldest);
      readers_ready.fetch_add(1, std::memory_order_acq_rel);
      WrapPacket pkt{};
      while (!writer_done.load(std::memory_order_acquire)) {
        umx::Err rc = sub.TryRecv(&pkt);
        ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
        if (rc == umx::Err::kOk) {
          ASSERT_EQ(pkt.chk, pkt.seq ^ 0x55AAu);
          total_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
    });

    std::thread r_get([&]() {
      readers_ready.fetch_add(1, std::memory_order_acq_rel);
      WrapPacket pkt{};
      while (!writer_done.load(std::memory_order_acquire)) {
        umx::Err rc = umx::StateGet(st, &pkt);
        ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
        if (rc == umx::Err::kOk) {
          ASSERT_EQ(pkt.chk, pkt.seq ^ 0x55AAu);
          total_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
    });

    while (readers_ready.load(std::memory_order_acquire) < 2) {
      std::this_thread::yield();
    }

    auto pub = umx::Advertise(st);
    for (uint32_t s = 2u; s <= 201u; ++s) {
      ASSERT_EQ(pub.Publish(WrapPacket{s, s, s + 1u, s ^ 0x55AAu}), umx::Err::kOk);
    }
    writer_done.store(true, std::memory_order_release);
    r_sub.join();
    r_get.join();

    ASSERT_GT(total_reads.load(std::memory_order_acquire), 0u);
    uint32_t final_gen = (ram->ctrl.load(std::memory_order_acquire) >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK;
    ASSERT_NE(final_gen, 0u);
    ASSERT_LT(final_gen, 500u);
    WrapPacket fin{};
    ASSERT_EQ(umx::StateGet(st, &fin), umx::Err::kOk);
    ASSERT_EQ(fin.seq, 201u);
    ASSERT_EQ(fin.chk, 201u ^ 0x55AAu);
  }

  /* Sub-case B: STATE_OBJ 26-bit rollover */
  {
    struct ObjRoll {
      uint32_t    seq = 0u;
      std::string tag;
      uint32_t    chk = 0u;
      ObjRoll() = default;
      ObjRoll(uint32_t s, std::string t, uint32_t c) : seq(s), tag(std::move(t)), chk(c) {}
    };

    umx::Topic<ObjRoll, 1> st;
    {
      auto pub_init = umx::Advertise(st);
      ASSERT_EQ(pub_init.Emplace(1u, std::string("r_1"), 1u ^ 0xA55Au), umx::Err::kOk);
    }
    auto *ram = static_cast<umx_state_obj_ram_t *>(st.raw()->ram);
    uint32_t low = ram->ctrl.load(std::memory_order_relaxed) & ~(UMX_OBJ_GEN_MASK << UMX_OBJ_GEN_SHIFT);
    ram->ctrl.store(low | ((UMX_OBJ_GEN_MASK - 50u) << UMX_OBJ_GEN_SHIFT), std::memory_order_relaxed);

    std::atomic<int>      readers_ready{0};
    std::atomic<bool>     writer_done{false};
    std::atomic<uint64_t> total_reads{0u};

    auto verify_roll = [](const ObjRoll &out) {
      ASSERT_GE(out.seq, 1u);
      ASSERT_EQ(out.chk, out.seq ^ 0xA55Au);
      ASSERT_EQ(out.tag, "r_" + std::to_string(out.seq));
    };

    std::thread r_sub([&]() {
      auto sub = umx::Subscribe(st, umx::Start::kOldest);
      readers_ready.fetch_add(1, std::memory_order_acq_rel);
      ObjRoll out;
      while (!writer_done.load(std::memory_order_acquire)) {
        umx::Err rc = sub.TryRecv(&out);
        ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
        if (rc == umx::Err::kOk) {
          verify_roll(out);
          total_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
    });

    std::thread r_get([&]() {
      readers_ready.fetch_add(1, std::memory_order_acq_rel);
      ObjRoll out;
      while (!writer_done.load(std::memory_order_acquire)) {
        umx::Err rc = umx::StateGet(st, &out);
        ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
        if (rc == umx::Err::kOk) {
          verify_roll(out);
          total_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
    });

    while (readers_ready.load(std::memory_order_acquire) < 2) {
      std::this_thread::yield();
    }

    auto pub = umx::Advertise(st);
    for (uint32_t s = 2u; s <= 151u; ++s) {
      umx::Err rc;
      while ((rc = pub.Emplace(s, "r_" + std::to_string(s), s ^ 0xA55Au)) == umx::Err::kBusy) {
        std::this_thread::yield();
      }
      ASSERT_EQ(rc, umx::Err::kOk);
    }
    writer_done.store(true, std::memory_order_release);
    r_sub.join();
    r_get.join();

    ASSERT_GT(total_reads.load(std::memory_order_acquire), 0u);
    uint32_t final_gen = (ram->ctrl.load(std::memory_order_acquire) >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK;
    ASSERT_NE(final_gen, 0u);
    ASSERT_LT(final_gen, 500u);
    ObjRoll fin;
    ASSERT_EQ(umx::StateGet(st, &fin), umx::Err::kOk);
    ASSERT_EQ(fin.seq, 151u);
    ASSERT_EQ(fin.tag, "r_151");
    ASSERT_EQ(fin.chk, 151u ^ 0xA55Au);
  }
}

}  // namespace

