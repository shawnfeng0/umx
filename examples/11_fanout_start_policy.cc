#include <umx/topic.hpp>

#include <cstdio>
#include <cstdint>

struct SensorFrame {
  uint32_t seq;
  uint32_t value;
};

struct LargeFrame {
  uint32_t frame_id;
  uint32_t words[16];
};

UMX_DEFINE_TOPIC(ex_fanout_q, SensorFrame, 4, UMX_OVERWRITE);
UMX_DEFINE_TOPIC(ex_lossless_loan_q, LargeFrame, 4, UMX_LOSSLESS);

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[11_fanout_start_policy] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  /* 1. 1P3S fanout: fast reader vs slow reader + Start::kTail late subscriber */
  {
    auto pub      = umx::Advertise(UMX_ID(ex_fanout_q));
    auto sub_fast = umx::Subscribe(UMX_ID(ex_fanout_q), umx::Start::kOldest);
    auto sub_slow = umx::Subscribe(UMX_ID(ex_fanout_q), umx::Start::kOldest);

    uint32_t fast_count = 0u;
    for (uint32_t i = 1u; i <= 12u; ++i) {
      EX_CHECK(pub.Publish(SensorFrame{i, i * 10u}) == umx::Err::kOk);
      SensorFrame f{};
      EX_CHECK(sub_fast.TryRecv(&f) == umx::Err::kOk);
      EX_CHECK(f.seq == i && f.value == i * 10u);
      ++fast_count;
    }
    EX_CHECK(fast_count == 12u);
    EX_CHECK(sub_fast.DroppedBytes() == 0u);
    EX_CHECK(sub_slow.DroppedBytes() > 0u);

    /* Open late subscriber with Start::kTail: ignores all 12 previous samples */
    auto sub_tail = umx::Subscribe(UMX_ID(ex_fanout_q), umx::Start::kTail);
    EX_CHECK(!sub_tail.HasData());

    /* Slow subscriber catches up only on retained recent frames without blocking publisher */
    uint32_t slow_last = 0u;
    SensorFrame sf{};
    while (sub_slow.TryRecv(&sf) == umx::Err::kOk) {
      EX_CHECK(sf.seq > slow_last && sf.value == sf.seq * 10u);
      slow_last = sf.seq;
    }
    EX_CHECK(slow_last == 12u);

    /* Burst 2: publish 2 new frames -> Start::kTail sees only frames 13 and 14 */
    EX_CHECK(pub.Publish(SensorFrame{13u, 130u}) == umx::Err::kOk);
    EX_CHECK(pub.Publish(SensorFrame{14u, 140u}) == umx::Err::kOk);

    SensorFrame tf{};
    EX_CHECK(sub_tail.TryRecv(&tf) == umx::Err::kOk && tf.seq == 13u);
    EX_CHECK(sub_tail.TryRecv(&tf) == umx::Err::kOk && tf.seq == 14u);
    EX_CHECK(sub_tail.TryRecv(&tf) == umx::Err::kEmpty);
  }

  /* 2. Typed fixed-struct zero-copy Loan<T> & View<T> + Start::kOldest vs Start::kTail */
  {
    auto pub = umx::Advertise(UMX_ID(ex_lossless_loan_q));
    for (uint32_t i = 1u; i <= 2u; ++i) {
      umx::Loan<LargeFrame> loan;
      EX_CHECK(pub.Loan(&loan) == umx::Err::kOk && loan.valid());
      loan->frame_id = i;
      loan->words[0] = i * 111u;
      EX_CHECK(loan.Send() == umx::Err::kOk);
    }

    auto sub_oldest = umx::Subscribe(UMX_ID(ex_lossless_loan_q), umx::Start::kOldest);
    auto sub_tail   = umx::Subscribe(UMX_ID(ex_lossless_loan_q), umx::Start::kTail);

    EX_CHECK(sub_oldest.HasData());
    EX_CHECK(!sub_tail.HasData());

    for (uint32_t i = 1u; i <= 2u; ++i) {
      umx::View<LargeFrame> v;
      EX_CHECK(sub_oldest.TryRecvView(&v) == umx::Err::kOk && v.valid());
      EX_CHECK(v->frame_id == i && v->words[0] == i * 111u);
      v.Release();
    }

    umx::Loan<LargeFrame> loan3;
    EX_CHECK(pub.Loan(&loan3) == umx::Err::kOk);
    loan3->frame_id = 3u;
    loan3->words[0] = 333u;
    EX_CHECK(loan3.Send() == umx::Err::kOk);

    umx::View<LargeFrame> v_oldest;
    umx::View<LargeFrame> v_tail;
    EX_CHECK(sub_oldest.TryRecvView(&v_oldest) == umx::Err::kOk && v_oldest->frame_id == 3u);
    EX_CHECK(sub_tail.TryRecvView(&v_tail) == umx::Err::kOk && v_tail->frame_id == 3u);
    /* Both subscribers point to the identical zero-copy payload address in the ring */
    EX_CHECK(v_oldest.data() == v_tail.data());
  }

  std::printf("11_fanout_start_policy PASS\n");
  return 0;
}
