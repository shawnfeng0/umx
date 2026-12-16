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

}  // namespace
