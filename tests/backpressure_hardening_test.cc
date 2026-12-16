#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

namespace {

struct BackpressureFrame {
  uint32_t seq;
  uint32_t words[4];
  uint32_t crc;
};

uint32_t ComputeCrc(uint32_t seq, uint32_t w0) {
  return (seq * 2654435761u) ^ w0 ^ 0xA55A5AA5u;
}

TEST(BackpressureHardeningTest, OverwriteSlowAndFastReadersUnderContentedEviction) {
  umx::Topic<BackpressureFrame, 5, umx::Mode::kOverwrite> topic;
  auto p1 = umx::Advertise(topic);
  auto p2 = umx::Advertise(topic);
  auto slow = umx::Subscribe(topic, umx::Start::kOldest);
  auto fast = umx::Subscribe(topic, umx::Start::kOldest);

  /* Burst fill to force eviction against slow reader */
  for (uint32_t i = 1u; i <= 50u; ++i) {
    BackpressureFrame f{i, {i, i + 1u, i + 2u, i + 3u}, ComputeCrc(i, i)};
    ASSERT_EQ(p1.Publish(f), umx::Err::kOk);
  }
  uint32_t dropped1 = slow.DroppedBytes();
  ASSERT_GT(dropped1, 0u);
  BackpressureFrame out{};
  uint32_t last_seq = 0u;
  while (slow.TryRecv(&out) == umx::Err::kOk) {
    ASSERT_EQ(out.crc, ComputeCrc(out.seq, out.words[0]));
    ASSERT_GT(out.seq, last_seq);
    last_seq = out.seq;
  }
  ASSERT_EQ(last_seq, 50u);
  ASSERT_GE(slow.DroppedBytes(), dropped1);

  /* Multi-producer + concurrent fast reader optimistic retry consistency */
  std::atomic<bool> reader_started{false};
  std::atomic<bool> stop{false};
  std::thread reader_t([&]() {
    uint32_t seen = 0u;
    reader_started.store(true, std::memory_order_release);
    while (!stop.load(std::memory_order_acquire) || fast.HasData()) {
      BackpressureFrame f{};
      if (fast.TryRecv(&f) == umx::Err::kOk) {
        ASSERT_EQ(f.crc, ComputeCrc(f.seq, f.words[0]));
        ++seen;
      }
    }
    ASSERT_GE(seen, 1u);
  });

  while (!reader_started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  auto writer_fn = [](umx::Publisher<BackpressureFrame> &p, uint32_t offset) {
    for (uint32_t i = 1u; i <= 400u; ++i) {
      uint32_t s = offset + i;
      BackpressureFrame f{s, {s, s + 1u, s + 2u, s + 3u}, ComputeCrc(s, s)};
      umx::Err e = p.Publish(f);
      ASSERT_TRUE(e == umx::Err::kOk || e == umx::Err::kBusy);
    }
  };
  std::thread w1(writer_fn, std::ref(p1), 1000u);
  std::thread w2(writer_fn, std::ref(p2), 2000u);
  w1.join();
  w2.join();
  stop.store(true, std::memory_order_release);
  reader_t.join();
}

TEST(BackpressureHardeningTest, LosslessBootRetentionFullHalfRingAndUndersizePreservesCursor) {
  umx::BytesTopic<96, umx::Mode::kLossless> topic;
  auto pub = umx::Advertise(topic);

  /* Zero subscribers: retain all messages up to cap, then fail cleanly with kFull */
  uint8_t msg[20] = {};
  uint32_t pushed = 0u;
  while (true) {
    std::memset(msg, static_cast<int>(pushed + 1u), sizeof(msg));
    umx::Err e = pub.Publish(msg, sizeof(msg));
    if (e == umx::Err::kFull) break;
    ASSERT_EQ(e, umx::Err::kOk);
    ++pushed;
  }
  ASSERT_EQ(pushed, 4u); /* 4 * 24 B stride == 96 B */

  auto sub = umx::Subscribe(topic, umx::Start::kOldest);
  uint8_t small[8] = {};
  uint32_t needed = 0u;
  ASSERT_EQ(sub.TryRecv(small, sizeof(small), &needed), umx::Err::kSize);
  ASSERT_EQ(needed, sizeof(msg));
  ASSERT_TRUE(sub.HasData());

  /* Drain first 3 -> half-ring/progress frees space cleanly */
  uint8_t rbuf[32] = {};
  for (uint32_t i = 1u; i <= pushed; ++i) {
    uint32_t rlen = 0u;
    ASSERT_EQ(sub.TryRecv(rbuf, sizeof(rbuf), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(msg));
    ASSERT_EQ(rbuf[0], static_cast<uint8_t>(i));
  }
  ASSERT_FALSE(sub.HasData());

  /* Empty-ring large frame > cap/2 fast-forwards and delivers reliably */
  uint8_t large[64] = {};
  std::memset(large, 0x3Cu, sizeof(large));
  ASSERT_EQ(pub.Publish(large, sizeof(large)), umx::Err::kOk);
  uint8_t large_out[80] = {};
  uint32_t large_len = 0u;
  ASSERT_EQ(sub.TryRecv(large_out, sizeof(large_out), &large_len), umx::Err::kOk);
  ASSERT_EQ(large_len, sizeof(large));
  ASSERT_EQ(large_out[0], 0x3Cu);
  ASSERT_EQ(large_out[63], 0x3Cu);
}

TEST(BackpressureHardeningTest, LoanShrinkCancelAndConcurrentStartTail) {
  umx::BytesTopic<128, umx::Mode::kLossless> topic;
  auto pub = umx::Advertise(topic);

  /* Hold an uncommitted Loan at front; another producer commits behind it */
  umx::BytesLoan pending;
  ASSERT_EQ(pub.Loan(40u, &pending), umx::Err::kOk);
  std::memset(pending.data(), 0x11, 8u);

  const uint8_t after_msg[8] = {1, 2, 3, 4, 5, 6, 7, 8};
  ASSERT_EQ(pub.Publish(after_msg, sizeof(after_msg)), umx::Err::kOk);

  /* Start::kTail opened now must stop at pending FREE header and see nothing yet */
  auto tail_sub = umx::Subscribe(topic, umx::Start::kTail);
  ASSERT_FALSE(tail_sub.HasData());

  /* Shrink pending -> forces SKIP | (44 - 12) before DATA | 8; after_msg remains intact */
  ASSERT_EQ(pending.Send(8u), umx::Err::kOk);
  ASSERT_TRUE(tail_sub.HasData());

  /* Verify both frames arrive in exact order */
  uint8_t out[64] = {};
  uint32_t rlen = 0u;
  ASSERT_EQ(tail_sub.TryRecv(out, sizeof(out), &rlen), umx::Err::kOk);
  ASSERT_EQ(rlen, 8u);
  ASSERT_EQ(out[0], 0x11u);

  ASSERT_EQ(tail_sub.TryRecv(out, sizeof(out), &rlen), umx::Err::kOk);
  ASSERT_EQ(rlen, sizeof(after_msg));
  ASSERT_EQ(std::memcmp(out, after_msg, sizeof(after_msg)), 0);

  /* Cancelled loan does not stall subsequent publishes */
  umx::BytesLoan canceled;
  ASSERT_EQ(pub.Loan(24u, &canceled), umx::Err::kOk);
  canceled.Cancel();
  const uint32_t fin = 0xDEADBEEFu;
  ASSERT_EQ(pub.Publish(&fin, sizeof(fin)), umx::Err::kOk);
  ASSERT_EQ(tail_sub.TryRecv(out, sizeof(out), &rlen), umx::Err::kOk);
  ASSERT_EQ(rlen, sizeof(fin));
  uint32_t fin_out = 0u;
  std::memcpy(&fin_out, out, sizeof(fin_out));
  ASSERT_EQ(fin_out, fin);
}

struct alignas(16) Aligned16 {
  uint64_t a;
  uint64_t b;
};

struct alignas(32) Aligned32 {
  uint64_t v[4];
};

struct alignas(64) Aligned64 {
  uint64_t v[8];
};

UMX_DEFINE_TOPIC(bp_aligned32_state, Aligned32, 1, UMX_INIT({{11u, 22u, 33u, 44u}}));
UMX_DEFINE_TOPIC(bp_aligned64_lossless, Aligned64, 4, UMX_LOSSLESS);

TEST(BackpressureHardeningTest, OverAlignedStructsPreserveAlignmentAndIntegrity) {
  static_assert(alignof(Aligned16) == 16u, "Aligned16 must have 16-byte alignment");
  static_assert(alignof(Aligned32) == 32u, "Aligned32 must have 32-byte alignment");
  static_assert(alignof(Aligned64) == 64u, "Aligned64 must have 64-byte alignment");

  /* File-scope UMX_DEFINE_TOPIC State (32-byte aligned, initialized) */
  const umx_topic_t *st32_raw = UMX_ID(bp_aligned32_state).ptr;
  ASSERT_EQ(reinterpret_cast<uintptr_t>(st32_raw->buf) % 32u, 0u);
  ASSERT_EQ(st32_raw->elem_align, 32u);
  ASSERT_EQ(st32_raw->payload_offset, 32u);

  Aligned32 s32{};
  ASSERT_EQ(umx::StateGet(UMX_ID(bp_aligned32_state), &s32), umx::Err::kOk);
  ASSERT_EQ(s32.v[0], 11u);
  ASSERT_EQ(s32.v[1], 22u);
  ASSERT_EQ(s32.v[2], 33u);
  ASSERT_EQ(s32.v[3], 44u);

  auto st32_pub = umx::Advertise(UMX_ID(bp_aligned32_state));
  ASSERT_EQ(st32_pub.Publish(Aligned32{{99u, 88u, 77u, 66u}}), umx::Err::kOk);
  ASSERT_EQ(umx::StateGet(UMX_ID(bp_aligned32_state), &s32), umx::Err::kOk);
  ASSERT_EQ(s32.v[0], 99u);
  ASSERT_EQ(s32.v[1], 88u);
  ASSERT_EQ(s32.v[2], 77u);
  ASSERT_EQ(s32.v[3], 66u);
  /* Restore initial payload so --gtest_repeat=N remains idempotent */
  ASSERT_EQ(st32_pub.Publish(Aligned32{{11u, 22u, 33u, 44u}}), umx::Err::kOk);

  /* File-scope UMX_DEFINE_TOPIC Lossless queue (64-byte aligned, zero-copy Loan/View wraparound) */
  const umx_topic_t *q64_raw = UMX_ID(bp_aligned64_lossless).ptr;
  ASSERT_EQ(reinterpret_cast<uintptr_t>(q64_raw->buf) % 64u, 0u);
  ASSERT_EQ(q64_raw->elem_align, 64u);
  ASSERT_EQ(q64_raw->payload_offset, 64u);

  auto q64_pub = umx::Advertise(UMX_ID(bp_aligned64_lossless));
  auto q64_sub = umx::Subscribe(UMX_ID(bp_aligned64_lossless), umx::Start::kTail);
  for (uint64_t iter = 1u; iter <= 12u; ++iter) {
    umx::Loan<Aligned64> loan;
    ASSERT_EQ(q64_pub.Loan(&loan), umx::Err::kOk);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(loan.data()) % 64u, 0u);
    for (size_t k = 0u; k < 8u; ++k) {
      loan->v[k] = iter * 100u + static_cast<uint64_t>(k);
    }
    ASSERT_EQ(loan.Send(), umx::Err::kOk);

    umx::View<Aligned64> view;
    ASSERT_EQ(q64_sub.TryRecvView(&view), umx::Err::kOk);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(view.data()) % 64u, 0u);
    for (size_t k = 0u; k < 8u; ++k) {
      ASSERT_EQ(view->v[k], iter * 100u + static_cast<uint64_t>(k));
    }
    view.Release();
  }

  /* Stack umx::Topic instances for 16B, 32B, 64B alignments */
  umx::Topic<Aligned16, 1> cpp_state16;
  ASSERT_EQ(reinterpret_cast<uintptr_t>(cpp_state16.raw()->buf) % 16u, 0u);
  auto sp16 = umx::Advertise(cpp_state16);
  ASSERT_EQ(sp16.Publish(Aligned16{0x1122334455667788ULL, 0x99AABBCCDDEEFF00ULL}), umx::Err::kOk);
  Aligned16 out16{};
  ASSERT_EQ(umx::StateGet(cpp_state16, &out16), umx::Err::kOk);
  ASSERT_EQ(out16.a, 0x1122334455667788ULL);
  ASSERT_EQ(out16.b, 0x99AABBCCDDEEFF00ULL);

  umx::Topic<Aligned16, 4, umx::Mode::kOverwrite> cpp_ovw16;
  ASSERT_EQ(reinterpret_cast<uintptr_t>(cpp_ovw16.raw()->buf) % 16u, 0u);
  auto op16 = umx::Advertise(cpp_ovw16);
  auto os16 = umx::Subscribe(cpp_ovw16, umx::Start::kOldest);
  for (uint64_t i = 1u; i <= 10u; ++i) {
    ASSERT_EQ(op16.Publish(Aligned16{i, i ^ 0xFFFFu}), umx::Err::kOk);
  }
  uint64_t last16 = 0u;
  while (os16.TryRecv(&out16) == umx::Err::kOk) {
    ASSERT_EQ(out16.b, out16.a ^ 0xFFFFu);
    ASSERT_GT(out16.a, last16);
    last16 = out16.a;
  }
  ASSERT_EQ(last16, 10u);

  umx::Topic<Aligned32, 4, umx::Mode::kLossless> cpp_loss32;
  ASSERT_EQ(reinterpret_cast<uintptr_t>(cpp_loss32.raw()->buf) % 32u, 0u);
  auto lp32 = umx::Advertise(cpp_loss32);
  auto ls32 = umx::Subscribe(cpp_loss32, umx::Start::kOldest);
  for (uint64_t i = 1u; i <= 8u; ++i) {
    umx::Loan<Aligned32> loan;
    ASSERT_EQ(lp32.Loan(&loan), umx::Err::kOk);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(loan.data()) % 32u, 0u);
    for (size_t k = 0u; k < 4u; ++k) loan->v[k] = i + k;
    ASSERT_EQ(loan.Send(), umx::Err::kOk);

    umx::View<Aligned32> view;
    ASSERT_EQ(ls32.TryRecvView(&view), umx::Err::kOk);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(view.data()) % 32u, 0u);
    for (size_t k = 0u; k < 4u; ++k) ASSERT_EQ(view->v[k], i + k);
    view.Release();
  }

  umx::Topic<Aligned64, 4, umx::Mode::kLossless> cpp_loss64;
  ASSERT_EQ(reinterpret_cast<uintptr_t>(cpp_loss64.raw()->buf) % 64u, 0u);
  auto lp64 = umx::Advertise(cpp_loss64);
  auto ls64 = umx::Subscribe(cpp_loss64, umx::Start::kOldest);
  for (uint64_t i = 1u; i <= 8u; ++i) {
    umx::Loan<Aligned64> loan;
    ASSERT_EQ(lp64.Loan(&loan), umx::Err::kOk);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(loan.data()) % 64u, 0u);
    for (size_t k = 0u; k < 8u; ++k) loan->v[k] = (i << 8u) | k;
    ASSERT_EQ(loan.Send(), umx::Err::kOk);

    umx::View<Aligned64> view;
    ASSERT_EQ(ls64.TryRecvView(&view), umx::Err::kOk);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(view.data()) % 64u, 0u);
    for (size_t k = 0u; k < 8u; ++k) ASSERT_EQ(view->v[k], (i << 8u) | k);
    view.Release();
  }

  /* Stack C UMX_TOPIC_STORAGE(Aligned64, 4) round-trip + Loan/View alignment */
  UMX_TOPIC_STORAGE(Aligned64, 4) st64;
  const umx_topic_t *t64 = UMX_TOPIC_INIT(&st64, UMX_LOSSLESS);
  ASSERT_NE(t64, nullptr);
  ASSERT_EQ(reinterpret_cast<uintptr_t>(t64->buf) % 64u, 0u);

  umx_pub_t c_pub = UMX_PUB_INIT;
  umx_sub_t c_sub = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(t64, &c_pub), UMX_OK);
  ASSERT_EQ(umx_open_sub(t64, UMX_START_OLDEST, &c_sub), UMX_OK);
  for (uint64_t i = 1u; i <= 8u; ++i) {
    umx_loan_t c_loan = UMX_LOAN_INIT;
    ASSERT_EQ(umx_loan(&c_pub, sizeof(Aligned64), &c_loan), UMX_OK);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(c_loan.payload) % 64u, 0u);
    auto *dst = static_cast<Aligned64 *>(c_loan.payload);
    for (size_t k = 0u; k < 8u; ++k) dst->v[k] = i * 10u + k;
    ASSERT_EQ(umx_loan_send(&c_loan, sizeof(Aligned64)), UMX_OK);

    umx_view_t c_view = UMX_VIEW_INIT;
    ASSERT_EQ(umx_try_recv_view(&c_sub, &c_view), UMX_OK);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(c_view.payload) % 64u, 0u);
    const auto *src = static_cast<const Aligned64 *>(c_view.payload);
    for (size_t k = 0u; k < 8u; ++k) ASSERT_EQ(src->v[k], i * 10u + k);
    ASSERT_EQ(umx_view_release(&c_view), UMX_OK);
  }
  ASSERT_EQ(umx_close_sub(&c_sub), UMX_OK);
  ASSERT_EQ(umx_close_pub(&c_pub), UMX_OK);
}

template <umx::Mode M>
void RunHeaderSpoofingCheck() {
  constexpr uint32_t kSpoofWords[4] = {
    0x40000004u, /* valid UMX_HDR_DATA | 4 */
    0x40000011u, /* valid UMX_HDR_DATA | 17 */
    0x80000008u, /* valid UMX_HDR_SKIP | 8 */
    0x80000010u  /* valid UMX_HDR_SKIP | 16 */
  };

  umx::BytesTopic<128, M> ring;
  auto pub = umx::Advertise(ring);
  auto sub = umx::Subscribe(ring, umx::Start::kOldest);

  uint8_t payload[64] = {};
  uint8_t rx[64] = {};
  for (uint32_t lap = 0u; lap < 600u; ++lap) {
    uint32_t len = 1u + ((lap * 11u) % 43u);
    for (uint32_t i = 0u; i < len; ++i) {
      uint32_t w = kSpoofWords[(lap + (i / 4u)) & 3u];
      payload[i] = static_cast<uint8_t>((w >> ((i & 3u) * 8u)) & 0xFFu);
    }
    ASSERT_EQ(pub.Publish(payload, len), umx::Err::kOk);

    uint32_t rlen = 0u;
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, len);
    ASSERT_EQ(std::memcmp(rx, payload, len), 0);

    /* Next lap offset must be zeroed cleanly and never decode a phantom frame */
    ASSERT_FALSE(sub.HasData());
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kEmpty);
  }
}

TEST(BackpressureHardeningTest, AdversarialHeaderSpoofingPayloadNeverCorruptsNextLap) {
  RunHeaderSpoofingCheck<umx::Mode::kOverwrite>();
  RunHeaderSpoofingCheck<umx::Mode::kLossless>();
  RunHeaderSpoofingCheck<umx::Mode::kCompeting>();
}

TEST(BackpressureHardeningTest, FullArenaSkipZeroShrinkAndCancelStormNeverLoops) {
  /* Part 1A: 100% full of SKIP frames via cancelled Loans on BytesTopic<64, kLossless> */
  {
    umx::BytesTopic<64, umx::Mode::kLossless> bq;
    auto pub = umx::Advertise(bq);
    auto sub = umx::Subscribe(bq, umx::Start::kOldest);

    umx::BytesLoan held[4];
    for (int i = 0; i < 4; ++i) {
      ASSERT_EQ(pub.Loan(12u, &held[i]), umx::Err::kOk); /* 16 B stride * 4 == 64 B */
    }
    umx::BytesLoan extra;
    ASSERT_EQ(pub.Loan(4u, &extra), umx::Err::kFull);

    for (int i = 0; i < 4; ++i) {
      held[i].Cancel();
    }
    uint8_t rx[64] = {};
    uint32_t rlen = 0u;
    ASSERT_FALSE(sub.HasData());
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kEmpty);

    uint8_t max_frame[60] = {};
    std::memset(max_frame, 0xA5, sizeof(max_frame));
    ASSERT_EQ(pub.Publish(max_frame, sizeof(max_frame)), umx::Err::kOk);
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(max_frame));
    ASSERT_EQ(std::memcmp(rx, max_frame, sizeof(max_frame)), 0);
  }

  /* Part 1B: 100% full of SKIP frames on BytesTopic<64, kCompeting> */
  {
    umx::BytesTopic<64, umx::Mode::kCompeting> cq;
    auto pub = umx::Advertise(cq);
    auto sub = umx::Subscribe(cq, umx::Start::kOldest);

    umx::BytesLoan held[4];
    for (int i = 0; i < 4; ++i) {
      ASSERT_EQ(pub.Loan(12u, &held[i]), umx::Err::kOk);
    }
    for (int i = 0; i < 4; ++i) {
      held[i].Cancel();
    }
    uint8_t rx[64] = {};
    uint32_t rlen = 0u;
    ASSERT_FALSE(sub.HasData());
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kEmpty);

    uint8_t max_frame[60] = {};
    std::memset(max_frame, 0x5Au, sizeof(max_frame));
    ASSERT_EQ(pub.Publish(max_frame, sizeof(max_frame)), umx::Err::kOk);
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(max_frame));
    ASSERT_EQ(std::memcmp(rx, max_frame, sizeof(max_frame)), 0);
  }

  /* Part 1C: 100% full of SKIP frames on fixed Topic<uint32_t, 4, kLossless> */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> fq;
    auto pub = umx::Advertise(fq);
    auto sub = umx::Subscribe(fq, umx::Start::kOldest);

    umx::Loan<uint32_t> held[4];
    for (int i = 0; i < 4; ++i) {
      ASSERT_EQ(pub.Loan(&held[i]), umx::Err::kOk);
    }
    umx::Loan<uint32_t> extra;
    ASSERT_EQ(pub.Loan(&extra), umx::Err::kFull);
    for (int i = 0; i < 4; ++i) {
      held[i].Cancel();
    }
    uint32_t v = 0u;
    ASSERT_FALSE(sub.HasData());
    ASSERT_EQ(sub.TryRecv(&v), umx::Err::kEmpty);
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    }
    for (uint32_t i = 1u; i <= 4u; ++i) {
      ASSERT_EQ(sub.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, i);
    }
  }

  /* Part 2: 300-iteration cancel + shrink-to-0 storm + Loan(0) + out-of-order shrink-to-0 */
  {
    umx::BytesTopic<64, umx::Mode::kLossless> bq;
    auto pub = umx::Advertise(bq);
    auto sub = umx::Subscribe(bq, umx::Start::kOldest);
    uint8_t rx[64] = {};
    uint32_t rlen = 99u;

    for (uint32_t i = 0u; i < 300u; ++i) {
      uint32_t req = (i % 60u) + 1u;
      umx::BytesLoan l;
      ASSERT_EQ(pub.Loan(req, &l), umx::Err::kOk);
      if ((i & 1u) == 0u) {
        l.Cancel();
        ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kEmpty);
      } else {
        ASSERT_EQ(l.Send(0u), umx::Err::kOk);
        rlen = 99u;
        ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
        ASSERT_EQ(rlen, 0u);
      }
    }

    umx::BytesLoan l0;
    ASSERT_EQ(pub.Loan(0u, &l0), umx::Err::kOk);
    ASSERT_EQ(l0.Send(0u), umx::Err::kOk);
    rlen = 99u;
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, 0u);

    /* Out-of-order shrink to 0 (l2 commits 8 B while l1 held, then l1 shrinks to 0) */
    umx::BytesLoan ol1, ol2;
    ASSERT_EQ(pub.Loan(24u, &ol1), umx::Err::kOk);
    ASSERT_EQ(pub.Loan(12u, &ol2), umx::Err::kOk);
    std::memcpy(ol2.data(), "12345678", 8u);
    ASSERT_EQ(ol2.Send(8u), umx::Err::kOk);
    ASSERT_EQ(ol1.Send(0u), umx::Err::kOk);

    rlen = 99u;
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, 0u);
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, 8u);
    ASSERT_EQ(std::memcmp(rx, "12345678", 8u), 0);

    uint8_t full[60] = {};
    std::memset(full, 0x3Cu, sizeof(full));
    ASSERT_EQ(pub.Publish(full, sizeof(full)), umx::Err::kOk);
    ASSERT_EQ(sub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(full));
    ASSERT_EQ(std::memcmp(rx, full, sizeof(full)), 0);
  }
}

template <umx::Mode M>
void RunMinCapBytesCheck() {
  umx::BytesTopic<8, M> bq;
  ASSERT_EQ(bq.raw()->cap_bytes, 8u);
  auto pub = umx::Advertise(bq);
  auto sub = umx::Subscribe(bq, umx::Start::kOldest);

  uint8_t buf[8] = {};
  uint32_t rlen = 0u;
  for (uint32_t round = 0u; round < 15u; ++round) {
    for (uint32_t len = 0u; len <= 4u; ++len) {
      uint8_t tx[4] = {};
      for (uint32_t k = 0u; k < len; ++k) tx[k] = static_cast<uint8_t>(round + k + 1u);
      ASSERT_EQ(pub.Publish(len > 0u ? static_cast<const void *>(tx) : nullptr, len), umx::Err::kOk);
      rlen = 99u;
      ASSERT_EQ(sub.TryRecv(buf, sizeof(buf), &rlen), umx::Err::kOk);
      ASSERT_EQ(rlen, len);
      if (len > 0u) {
        ASSERT_EQ(std::memcmp(buf, tx, len), 0);
      }
    }
  }
  ASSERT_EQ(pub.Publish(buf, 5u), umx::Err::kSize);
}

template <umx::Mode M>
void RunDepth2Uint8Check() {
  umx::Topic<uint8_t, 2, M> fq;
  auto pub = umx::Advertise(fq);
  auto sub = umx::Subscribe(fq, umx::Start::kOldest);
  for (uint8_t i = 0u; i < 30u; ++i) {
    ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    uint8_t out = 0u;
    ASSERT_EQ(sub.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out, i);
  }
}

template <typename OddT>
void RunOddPodMatrix(uint8_t seed_base) {
  {
    umx::Topic<OddT, 1> st;
    auto p = umx::Advertise(st);
    for (uint8_t i = 1u; i <= 5u; ++i) {
      OddT in{};
      std::memset(&in, static_cast<int>(seed_base + i), sizeof(OddT));
      ASSERT_EQ(p.Publish(in), umx::Err::kOk);
      OddT out{};
      ASSERT_EQ(umx::StateGet(st, &out), umx::Err::kOk);
      ASSERT_EQ(std::memcmp(&in, &out, sizeof(OddT)), 0);
    }
  }
  {
    umx::Topic<OddT, 5, umx::Mode::kOverwrite> ovw;
    auto p = umx::Advertise(ovw);
    auto s = umx::Subscribe(ovw, umx::Start::kOldest);
    for (uint8_t i = 1u; i <= 15u; ++i) {
      OddT in{};
      std::memset(&in, static_cast<int>(seed_base + i), sizeof(OddT));
      ASSERT_EQ(p.Publish(in), umx::Err::kOk);
      OddT out{};
      ASSERT_EQ(s.TryRecv(&out), umx::Err::kOk);
      ASSERT_EQ(std::memcmp(&in, &out, sizeof(OddT)), 0);
    }
  }
  {
    umx::Topic<OddT, 5, umx::Mode::kLossless> lq;
    auto p = umx::Advertise(lq);
    auto s = umx::Subscribe(lq, umx::Start::kOldest);
    for (uint8_t i = 1u; i <= 15u; ++i) {
      umx::Loan<OddT> loan;
      ASSERT_EQ(p.Loan(&loan), umx::Err::kOk);
      std::memset(loan.data(), static_cast<int>(seed_base + i), sizeof(OddT));
      ASSERT_EQ(loan.Send(), umx::Err::kOk);

      umx::View<OddT> view;
      ASSERT_EQ(s.TryRecvView(&view), umx::Err::kOk);
      OddT expected{};
      std::memset(&expected, static_cast<int>(seed_base + i), sizeof(OddT));
      ASSERT_EQ(std::memcmp(view.data(), &expected, sizeof(OddT)), 0);
      view.Release();
    }
  }
}

TEST(BackpressureHardeningTest, PathologicalGeometryMinCapOddSizesAlign128HugeAndOversizeFrames) {
  /* 1. Minimum capacity topics */
  RunMinCapBytesCheck<umx::Mode::kOverwrite>();
  RunMinCapBytesCheck<umx::Mode::kLossless>();
  RunMinCapBytesCheck<umx::Mode::kCompeting>();
  RunDepth2Uint8Check<umx::Mode::kOverwrite>();
  RunDepth2Uint8Check<umx::Mode::kLossless>();
  RunDepth2Uint8Check<umx::Mode::kCompeting>();

  /* 2. Odd-sized POD structs (sizeof == 1, 3, 13) */
  struct Odd1  { uint8_t b[1]; };
  struct Odd3  { uint8_t b[3]; };
  struct Odd13 { uint8_t b[13]; };
  static_assert(sizeof(Odd1) == 1u && sizeof(Odd3) == 3u && sizeof(Odd13) == 13u, "Odd size mismatch");
  RunOddPodMatrix<Odd1>(10u);
  RunOddPodMatrix<Odd3>(40u);
  RunOddPodMatrix<Odd13>(80u);

  /* 3. alignas(128) across State, C++ Lossless, and UMX_TOPIC_STORAGE */
  struct alignas(128) Aligned128 {
    uint64_t a;
    uint64_t b;
  };
  static_assert(alignof(Aligned128) == 128u, "Aligned128 alignment mismatch");
  {
    umx::Topic<Aligned128, 1> st128;
    ASSERT_EQ(reinterpret_cast<uintptr_t>(st128.raw()->buf) % 128u, 0u);
    auto sp = umx::Advertise(st128);
    ASSERT_EQ(sp.Publish(Aligned128{0x1234u, 0x5678u}), umx::Err::kOk);
    Aligned128 sout{};
    ASSERT_EQ(umx::StateGet(st128, &sout), umx::Err::kOk);
    ASSERT_EQ(sout.a, 0x1234u);
    ASSERT_EQ(sout.b, 0x5678u);

    umx::Topic<Aligned128, 3, umx::Mode::kLossless> q128;
    ASSERT_EQ(reinterpret_cast<uintptr_t>(q128.raw()->buf) % 128u, 0u);
    auto qp = umx::Advertise(q128);
    auto qs = umx::Subscribe(q128, umx::Start::kOldest);
    for (uint64_t i = 1u; i <= 9u; ++i) {
      umx::Loan<Aligned128> loan;
      ASSERT_EQ(qp.Loan(&loan), umx::Err::kOk);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(loan.data()) % 128u, 0u);
      *loan = Aligned128{i, i * 100u};
      ASSERT_EQ(loan.Send(), umx::Err::kOk);

      umx::View<Aligned128> view;
      ASSERT_EQ(qs.TryRecvView(&view), umx::Err::kOk);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(view.data()) % 128u, 0u);
      ASSERT_EQ(view->a, i);
      ASSERT_EQ(view->b, i * 100u);
      view.Release();
    }

    UMX_TOPIC_STORAGE(Aligned128, 3) st_raw128;
    const umx_topic_t *t128 = UMX_TOPIC_INIT(&st_raw128, UMX_LOSSLESS);
    ASSERT_NE(t128, nullptr);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(t128->buf) % 128u, 0u);
    umx_pub_t cp = UMX_PUB_INIT;
    umx_sub_t cs = UMX_SUB_INIT;
    ASSERT_EQ(umx_open_pub(t128, &cp), UMX_OK);
    ASSERT_EQ(umx_open_sub(t128, UMX_START_OLDEST, &cs), UMX_OK);
    for (uint64_t i = 1u; i <= 6u; ++i) {
      umx_loan_t cl = UMX_LOAN_INIT;
      ASSERT_EQ(umx_loan(&cp, sizeof(Aligned128), &cl), UMX_OK);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(cl.payload) % 128u, 0u);
      auto *dst = static_cast<Aligned128 *>(cl.payload);
      dst->a = i + 10u;
      dst->b = i + 20u;
      ASSERT_EQ(umx_loan_send(&cl, sizeof(Aligned128)), UMX_OK);

      umx_view_t cv = UMX_VIEW_INIT;
      ASSERT_EQ(umx_try_recv_view(&cs, &cv), UMX_OK);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(cv.payload) % 128u, 0u);
      const auto *src = static_cast<const Aligned128 *>(cv.payload);
      ASSERT_EQ(src->a, i + 10u);
      ASSERT_EQ(src->b, i + 20u);
      ASSERT_EQ(umx_view_release(&cv), UMX_OK);
    }
    ASSERT_EQ(umx_close_sub(&cs), UMX_OK);
    ASSERT_EQ(umx_close_pub(&cp), UMX_OK);
  }

  /* 4. Huge 100%-capacity frame (96 B payload in 100 B BytesTopic) from non-zero off_w */
  {
    umx::BytesTopic<100, umx::Mode::kOverwrite> obq;
    auto opub = umx::Advertise(obq);
    auto osub = umx::Subscribe(obq, umx::Start::kOldest);
    const uint8_t small[8] = {1, 2, 3, 4, 5, 6, 7, 8};
    ASSERT_EQ(opub.Publish(small, sizeof(small)), umx::Err::kOk);
    ASSERT_EQ(opub.Publish(small, sizeof(small)), umx::Err::kOk);

    uint8_t huge[96] = {};
    for (size_t i = 0u; i < sizeof(huge); ++i) huge[i] = static_cast<uint8_t>(i ^ 0x5Au);
    ASSERT_EQ(opub.Publish(huge, sizeof(huge)), umx::Err::kOk);

    uint8_t rx[100] = {};
    uint32_t rlen = 0u;
    ASSERT_EQ(osub.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(huge));
    ASSERT_EQ(std::memcmp(rx, huge, sizeof(huge)), 0);
  }

  {
    umx::BytesTopic<100, umx::Mode::kLossless> lbq;
    auto lpub = umx::Advertise(lbq);
    auto lsub = umx::Subscribe(lbq, umx::Start::kOldest);
    const uint8_t small[8] = {9, 8, 7, 6, 5, 4, 3, 2};
    for (int i = 0; i < 3; ++i) {
      ASSERT_EQ(lpub.Publish(small, sizeof(small)), umx::Err::kOk);
    }
    uint8_t huge[96] = {};
    for (size_t i = 0u; i < sizeof(huge); ++i) huge[i] = static_cast<uint8_t>(i ^ 0xA5u);
    ASSERT_EQ(lpub.Publish(huge, sizeof(huge)), umx::Err::kFull);

    std::thread consumer([&]() {
      uint8_t rx[100] = {};
      for (int idx = 0; idx < 4; ++idx) {
        uint32_t rlen = 0u;
        ASSERT_EQ(lsub.Recv(rx, sizeof(rx), &rlen, 1000), umx::Err::kOk);
        if (idx < 3) {
          ASSERT_EQ(rlen, sizeof(small));
        } else {
          ASSERT_EQ(rlen, sizeof(huge));
          ASSERT_EQ(std::memcmp(rx, huge, sizeof(huge)), 0);
        }
      }
    });
    while (lpub.Publish(huge, sizeof(huge)) == umx::Err::kFull) {
      std::this_thread::yield();
    }
    consumer.join();
  }

  /* 5. Oversize length rejections must not corrupt write_pos */
  {
    umx::BytesTopic<64, umx::Mode::kLossless> lq;
    auto lp = umx::Advertise(lq);
    auto ls = umx::Subscribe(lq, umx::Start::kOldest);
    uint8_t big_buf[64] = {};
    umx::BytesLoan bad_loan;

    ASSERT_EQ(lp.Publish(big_buf, 61u), umx::Err::kSize);
    ASSERT_EQ(lp.Publish(big_buf, 64u), umx::Err::kSize);
    ASSERT_EQ(lp.Publish(big_buf, 0x3FFFFFFFu), umx::Err::kSize);
    ASSERT_EQ(lp.Publish(big_buf, UINT32_MAX), umx::Err::kSize);
    ASSERT_EQ(lp.Loan(61u, &bad_loan), umx::Err::kSize);
    ASSERT_EQ(lp.Loan(0x3FFFFFFFu, &bad_loan), umx::Err::kSize);
    ASSERT_EQ(lp.Loan(UINT32_MAX, &bad_loan), umx::Err::kSize);

    const uint8_t ok[16] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    ASSERT_EQ(lp.Publish(ok, sizeof(ok)), umx::Err::kOk);
    uint8_t rx[32] = {};
    uint32_t rlen = 0u;
    ASSERT_EQ(ls.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(ok));
    ASSERT_EQ(std::memcmp(rx, ok, sizeof(ok)), 0);

    umx::BytesTopic<64, umx::Mode::kOverwrite> oq;
    auto op = umx::Advertise(oq);
    auto os = umx::Subscribe(oq, umx::Start::kOldest);
    ASSERT_EQ(op.Publish(big_buf, 61u), umx::Err::kSize);
    ASSERT_EQ(op.Publish(big_buf, UINT32_MAX), umx::Err::kSize);
    ASSERT_EQ(op.Publish(ok, sizeof(ok)), umx::Err::kOk);
    ASSERT_EQ(os.TryRecv(rx, sizeof(rx), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(ok));
    ASSERT_EQ(std::memcmp(rx, ok, sizeof(ok)), 0);
  }
}

TEST(BackpressureHardeningTest, OverwriteBytesUndersizePreservesCursorAndReclaimFastForwardContention) {
  /* Part 1: OVERWRITE BytesTopic undersize dst returns kSize, populates out_len, preserves cursor */
  {
    umx::BytesTopic<64, umx::Mode::kOverwrite> obq;
    auto pub = umx::Advertise(obq);
    auto sub = umx::Subscribe(obq, umx::Start::kOldest);

    const uint8_t payload[16] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    ASSERT_EQ(pub.Publish(payload, sizeof(payload)), umx::Err::kOk);

    uint8_t small[8] = {};
    uint32_t needed = 0u;
    ASSERT_EQ(sub.TryRecv(small, sizeof(small), &needed), umx::Err::kSize);
    ASSERT_EQ(needed, sizeof(payload));
    ASSERT_TRUE(sub.HasData());

    uint8_t full[32] = {};
    uint32_t rlen = 0u;
    ASSERT_EQ(sub.TryRecv(full, sizeof(full), &rlen), umx::Err::kOk);
    ASSERT_EQ(rlen, sizeof(payload));
    ASSERT_EQ(std::memcmp(full, payload, sizeof(payload)), 0);
    ASSERT_FALSE(sub.HasData());
  }

  /* Part 2: Concurrent fast-forward (> cap/2 large frames) + small frames contention on BytesTopic<96, kLossless> */
  {
    umx::BytesTopic<96, umx::Mode::kLossless> bq;
    static constexpr uint32_t kProds = 2u, kPerProd = 250u, kTotal = kProds * kPerProd;

    auto s_copy = umx::Subscribe(bq, umx::Start::kOldest);
    auto s_view = umx::Subscribe(bq, umx::Start::kOldest);

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(bq);
        uint8_t buf[60] = {};
        for (uint32_t seq = 1u; seq <= kPerProd; ++seq) {
          uint32_t len = ((seq % 3u) == 0u) ? 56u : 12u;
          std::memcpy(buf, &p, sizeof(p));
          std::memcpy(buf + 4u, &seq, sizeof(seq));
          for (uint32_t k = 8u; k < len; ++k) {
            buf[k] = static_cast<uint8_t>((p * 17u + seq + k) & 0xFFu);
          }
          while (pub.Publish(buf, len) == umx::Err::kFull) {
            std::this_thread::yield();
          }
        }
      });
    }

    auto verify_buf = [](const uint8_t *data, uint32_t len, uint32_t expected[kProds]) {
      ASSERT_TRUE(len == 12u || len == 56u);
      uint32_t pid = 0u, seq = 0u;
      std::memcpy(&pid, data, sizeof(pid));
      std::memcpy(&seq, data + 4u, sizeof(seq));
      ASSERT_LT(pid, kProds);
      ASSERT_EQ(seq, expected[pid]);
      for (uint32_t k = 8u; k < len; ++k) {
        ASSERT_EQ(data[k], static_cast<uint8_t>((pid * 17u + seq + k) & 0xFFu));
      }
      ++expected[pid];
    };

    std::thread tc([&]() {
      uint32_t expected[kProds] = {1u, 1u};
      uint8_t rx[64] = {};
      for (uint32_t got = 0u; got < kTotal;) {
        uint32_t rlen = 0u;
        umx::Err rc = s_copy.TryRecv(rx, sizeof(rx), &rlen);
        if (rc == umx::Err::kOk) {
          verify_buf(rx, rlen, expected);
          ++got;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      }
    });

    std::thread tv([&]() {
      uint32_t expected[kProds] = {1u, 1u};
      for (uint32_t got = 0u; got < kTotal;) {
        umx::BytesView bv;
        umx::Err rc = s_view.TryRecvView(&bv);
        if (rc == umx::Err::kOk) {
          verify_buf(bv.data(), bv.size(), expected);
          bv.Release();
          ++got;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      }
    });

    for (auto &pt : producers) pt.join();
    tc.join();
    tv.join();
  }

  /* Part 3: Heavy pin-vs-reclaim Dekker Pass-2 contention on small-depth COMPETING queue */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kCompeting> cq;
    constexpr uint32_t kProds = 2u, kPerProd = 400u, kTotal = kProds * kPerProd;
    std::atomic<uint32_t> consumed{0u};
    std::atomic<uint64_t> sum{0u};

    std::vector<std::thread> consumers;
    for (int c = 0; c < 4; ++c) {
      consumers.emplace_back([&, c]() {
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        bool use_view = ((c & 1) == 0);
        while (consumed.load(std::memory_order_acquire) < kTotal) {
          if (use_view) {
            umx::View<uint32_t> v;
            umx::Err rc = sub.TryRecvView(&v);
            if (rc == umx::Err::kOk) {
              sum.fetch_add(*v, std::memory_order_relaxed);
              v.Release();
              consumed.fetch_add(1u, std::memory_order_acq_rel);
            } else {
              ASSERT_EQ(rc, umx::Err::kEmpty);
              std::this_thread::yield();
            }
          } else {
            uint32_t val = 0u;
            umx::Err rc = sub.TryRecv(&val);
            if (rc == umx::Err::kOk) {
              sum.fetch_add(val, std::memory_order_relaxed);
              consumed.fetch_add(1u, std::memory_order_acq_rel);
            } else {
              ASSERT_EQ(rc, umx::Err::kEmpty);
              std::this_thread::yield();
            }
          }
        }
      });
    }

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(cq);
        for (uint32_t i = 1u; i <= kPerProd; ++i) {
          uint32_t val = p * kPerProd + i;
          while (pub.Publish(val) == umx::Err::kFull) {
            std::this_thread::yield();
          }
        }
      });
    }

    for (auto &pt : producers) pt.join();
    for (auto &ct : consumers) ct.join();
    ASSERT_EQ(consumed.load(std::memory_order_acquire), kTotal);
    ASSERT_EQ(sum.load(std::memory_order_relaxed),
              static_cast<uint64_t>(kTotal) * (kTotal + 1u) / 2u);
  }
}

}  // namespace



