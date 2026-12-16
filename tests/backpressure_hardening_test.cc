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
  std::atomic<bool> stop{false};
  std::thread reader_t([&]() {
    uint32_t seen = 0u;
    while (!stop.load(std::memory_order_acquire)) {
      BackpressureFrame f{};
      if (fast.TryRecv(&f) == umx::Err::kOk) {
        ASSERT_EQ(f.crc, ComputeCrc(f.seq, f.words[0]));
        ++seen;
      }
    }
    ASSERT_GE(seen, 1u);
  });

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

}  // namespace

