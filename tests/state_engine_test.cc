#include <umx/topic.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

struct PpSample {
  uint32_t seq;
  float    gain;
  uint32_t chk;
};

UMX_DEFINE_TOPIC(se_pp_init_topic, PpSample, 1, UMX_INIT({42u, 3.5f, 42u ^ 0xA5A5u}));
UMX_DEFINE_TOPIC(se_pp_empty_topic, PpSample, 1);

struct TrackedNonPod {
  static std::atomic<int> live;
  static std::atomic<int> ctors;
  static std::atomic<int> dtors;

  static std::mutex              gate_mtx;
  static std::condition_variable gate_cv;
  static std::atomic<int>        paused_readers;
  static std::atomic<bool>       release_readers;
  static std::atomic<uint64_t>   stall_id;

  uint64_t    id = 0u;
  std::string label;

  TrackedNonPod() noexcept : id(0u) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedNonPod(uint64_t i, std::string l) noexcept : id(i), label(std::move(l)) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedNonPod(const TrackedNonPod &o) noexcept : id(o.id), label(o.label) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedNonPod(TrackedNonPod &&o) noexcept : id(o.id), label(std::move(o.label)) {
    live.fetch_add(1, std::memory_order_relaxed);
    ctors.fetch_add(1, std::memory_order_relaxed);
  }
  TrackedNonPod &operator=(const TrackedNonPod &o) noexcept {
    if (this != &o) {
      if (o.id == stall_id.load(std::memory_order_acquire) && o.id != 0u) {
        std::unique_lock<std::mutex> lk(gate_mtx);
        paused_readers.fetch_add(1, std::memory_order_acq_rel);
        gate_cv.notify_all();
        gate_cv.wait(lk, []() { return release_readers.load(std::memory_order_acquire); });
      }
      id    = o.id;
      label = o.label;
    }
    return *this;
  }
  TrackedNonPod &operator=(TrackedNonPod &&o) noexcept {
    if (this != &o) {
      id    = o.id;
      label = std::move(o.label);
    }
    return *this;
  }
  ~TrackedNonPod() noexcept {
    live.fetch_sub(1, std::memory_order_relaxed);
    dtors.fetch_add(1, std::memory_order_relaxed);
  }

  static void ResetCounters() {
    live.store(0, std::memory_order_relaxed);
    ctors.store(0, std::memory_order_relaxed);
    dtors.store(0, std::memory_order_relaxed);
    paused_readers.store(0, std::memory_order_relaxed);
    release_readers.store(false, std::memory_order_relaxed);
    stall_id.store(0u, std::memory_order_relaxed);
  }
};

std::atomic<int>        TrackedNonPod::live{0};
std::atomic<int>        TrackedNonPod::ctors{0};
std::atomic<int>        TrackedNonPod::dtors{0};
std::mutex              TrackedNonPod::gate_mtx;
std::condition_variable TrackedNonPod::gate_cv;
std::atomic<int>        TrackedNonPod::paused_readers{0};
std::atomic<bool>       TrackedNonPod::release_readers{false};
std::atomic<uint64_t>   TrackedNonPod::stall_id{0u};

TEST(StateEngineTest, StatePpInitStartModesSizeAndEdgeErrors) {
  PpSample s{};
  ASSERT_EQ(umx_state_get(UMX_ID(se_pp_init_topic), &s, sizeof(s)), UMX_OK);
  ASSERT_EQ(s.seq, 42u);
  ASSERT_FLOAT_EQ(s.gain, 3.5f);

  umx_sub_t sub_old = UMX_SUB_INIT;
  umx_sub_t sub_tail = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_sub(UMX_ID(se_pp_init_topic), UMX_START_OLDEST, &sub_old), UMX_OK);
  ASSERT_EQ(umx_open_sub(UMX_ID(se_pp_init_topic), UMX_START_TAIL, &sub_tail), UMX_OK);

  /* START_TAIL misses initial value; START_OLDEST sees it once and not twice */
  uint32_t out_len = 0u;
  PpSample tmp{};
  ASSERT_EQ(umx_try_recv(&sub_tail, &tmp, sizeof(tmp), &out_len), UMX_ERR_EMPTY);

  /* Undersized buffer returns UMX_ERR_SIZE without advancing cons_pos */
  uint8_t tiny[2] = {};
  uint32_t need = 0u;
  ASSERT_EQ(umx_try_recv(&sub_old, tiny, sizeof(tiny), &need), UMX_ERR_SIZE);
  ASSERT_EQ(need, sizeof(PpSample));
  ASSERT_TRUE(umx_sub_has_data(&sub_old));

  ASSERT_EQ(umx_try_recv(&sub_old, &tmp, sizeof(tmp), &out_len), UMX_OK);
  ASSERT_EQ(tmp.seq, 42u);
  ASSERT_EQ(umx_try_recv(&sub_old, &tmp, sizeof(tmp), &out_len), UMX_ERR_EMPTY);

  /* State rejects Loan, View, invalid Start, and wrong publish size */
  umx_pub_t pub = UMX_PUB_INIT;
  ASSERT_EQ(umx_open_pub(UMX_ID(se_pp_init_topic), &pub), UMX_OK);
  umx_loan_t loan = UMX_LOAN_INIT;
  ASSERT_EQ(umx_loan(&pub, sizeof(PpSample), &loan), UMX_ERR_INVALID);
  umx_view_t view = UMX_VIEW_INIT;
  ASSERT_EQ(umx_try_recv_view(&sub_old, &view), UMX_ERR_INVALID);
  umx_sub_t bad_sub = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_sub(UMX_ID(se_pp_init_topic), static_cast<umx_start_t>(99), &bad_sub), UMX_ERR_INVALID);
  ASSERT_EQ(umx_publish(&pub, &tmp, 1u), UMX_ERR_SIZE);

  PpSample nxt{43u, 1.25f, 43u ^ 0xA5A5u};
  ASSERT_EQ(umx_publish(&pub, &nxt, sizeof(nxt)), UMX_OK);
  ASSERT_EQ(umx_try_recv(&sub_tail, &tmp, sizeof(tmp), nullptr), UMX_OK);
  ASSERT_EQ(tmp.seq, 43u);
  ASSERT_EQ(umx_try_recv(&sub_old, &tmp, sizeof(tmp), nullptr), UMX_OK);
  ASSERT_EQ(tmp.seq, 43u);

  PpSample restore{42u, 3.5f, 42u ^ 0xA5A5u};
  ASSERT_EQ(umx_publish(&pub, &restore, sizeof(restore)), UMX_OK);
  ASSERT_EQ(umx_close_sub(&sub_old), UMX_OK);
  ASSERT_EQ(umx_close_sub(&sub_tail), UMX_OK);
  ASSERT_EQ(umx_close_pub(&pub), UMX_OK);
}

TEST(StateEngineTest, StatePpMultiWriterBusyNeverReturnsBusyToReaders) {
  auto *ram = static_cast<umx_state_pp_ram_t *>(UMX_ID(se_pp_empty_topic).ptr->ram);
  umx_pub_t p1 = UMX_PUB_INIT, p2 = UMX_PUB_INIT;
  umx_sub_t r1 = UMX_SUB_INIT, r2 = UMX_SUB_INIT;
  ASSERT_EQ(umx_open_pub(UMX_ID(se_pp_empty_topic), &p1), UMX_OK);
  ASSERT_EQ(umx_open_pub(UMX_ID(se_pp_empty_topic), &p2), UMX_OK);
  ASSERT_EQ(umx_open_sub(UMX_ID(se_pp_empty_topic), UMX_START_OLDEST, &r1), UMX_OK);
  ASSERT_EQ(umx_open_sub(UMX_ID(se_pp_empty_topic), UMX_START_OLDEST, &r2), UMX_OK);

  PpSample seed{10u, 2.0f, 10u ^ 0x5555u};
  ASSERT_EQ(umx_publish(&p1, &seed, sizeof(seed)), UMX_OK);

  /* White-box hold WRITING bit: second writer returns BUSY while reader succeeds cleanly */
  uint32_t prev = ram->ctrl.fetch_or(UMX_PP_WRITING_BIT, std::memory_order_acq_rel);
  ASSERT_EQ(umx_publish(&p2, &seed, sizeof(seed)), UMX_ERR_BUSY);
  PpSample rd{};
  ASSERT_EQ(umx_try_recv(&r1, &rd, sizeof(rd), nullptr), UMX_OK);
  ASSERT_EQ(rd.seq, 10u);
  ram->ctrl.store(prev, std::memory_order_release);

  /* Concurrent 2-writer + 2-reader stress */
  std::atomic<bool> stop{false};
  auto writer = [&](umx_pub_t *p, uint32_t base) {
    for (uint32_t i = 1u; i <= 1000u; ++i) {
      uint32_t val = base + i;
      PpSample msg{val, static_cast<float>(i), val ^ 0x5555u};
      umx_err_t rc = umx_publish(p, &msg, sizeof(msg));
      ASSERT_TRUE(rc == UMX_OK || rc == UMX_ERR_BUSY);
    }
  };
  auto reader = [&](umx_sub_t *r) {
    while (!stop.load(std::memory_order_acquire)) {
      PpSample out{};
      umx_err_t rc = umx_try_recv(r, &out, sizeof(out), nullptr);
      ASSERT_TRUE(rc == UMX_OK || rc == UMX_ERR_EMPTY);
      if (rc == UMX_OK) {
        ASSERT_EQ(out.chk, out.seq ^ 0x5555u);
      }
      umx_err_t grc = umx_state_get(UMX_ID(se_pp_empty_topic), &out, sizeof(out));
      ASSERT_TRUE(grc == UMX_OK || grc == UMX_ERR_EMPTY);
      if (grc == UMX_OK) {
        ASSERT_EQ(out.chk, out.seq ^ 0x5555u);
      }
    }
  };

  std::thread t_r1(reader, &r1), t_r2(reader, &r2);
  std::thread t_w1(writer, &p1, 10000u), t_w2(writer, &p2, 20000u);
  t_w1.join();
  t_w2.join();
  stop.store(true, std::memory_order_release);
  t_r1.join();
  t_r2.join();

  ASSERT_EQ(umx_close_sub(&r1), UMX_OK);
  ASSERT_EQ(umx_close_sub(&r2), UMX_OK);
  ASSERT_EQ(umx_close_pub(&p1), UMX_OK);
  ASSERT_EQ(umx_close_pub(&p2), UMX_OK);
}

TEST(StateEngineTest, StateObjThreeSlotSaturationNonBlockingAndCtorDtorBalance) {
  TrackedNonPod::ResetCounters();
  {
    umx::Topic<TrackedNonPod, 1> topic;
    auto pub = umx::Advertise(topic);
    auto sub1 = umx::Subscribe(topic);
    auto sub2 = umx::Subscribe(topic);
    auto sub_tail = umx::Subscribe(topic, umx::Start::kTail);

    /* Raw C11 POD-only APIs must reject UMX_FLAG_NON_POD topic */
    TrackedNonPod raw_tmp;
    ASSERT_EQ(umx_publish(pub.native_handle(), &raw_tmp, sizeof(raw_tmp)), UMX_ERR_INVALID);
    ASSERT_EQ(umx_state_get(topic.raw(), &raw_tmp, sizeof(raw_tmp)), UMX_ERR_INVALID);
    ASSERT_EQ(umx_try_recv(const_cast<umx_sub_t *>(sub1.native_handle()), &raw_tmp, sizeof(raw_tmp), nullptr),
              UMX_ERR_INVALID);

    TrackedNonPod out_tail;
    ASSERT_EQ(sub_tail.TryRecv(&out_tail), umx::Err::kEmpty);

    /* Publish v=1 -> slot 0; pause sub1 inside slow copy assignment holding slot 0 */
    ASSERT_EQ(pub.Emplace(1u, "one"), umx::Err::kOk);
    TrackedNonPod::stall_id.store(1u, std::memory_order_release);
    TrackedNonPod out1;
    std::thread reader1([&]() {
      ASSERT_EQ(sub1.TryRecv(&out1), umx::Err::kOk);
    });
    {
      std::unique_lock<std::mutex> lk(TrackedNonPod::gate_mtx);
      TrackedNonPod::gate_cv.wait(lk, []() {
        return TrackedNonPod::paused_readers.load(std::memory_order_acquire) >= 1;
      });
    }

    /* Single slow reader (slot 0) NEVER blocks publisher -> goes to slot 1 */
    ASSERT_EQ(pub.Emplace(2u, "two"), umx::Err::kOk);

    /* Pause sub2 inside copy of slot 1 -> now slot 0 & slot 1 are referenced */
    TrackedNonPod::stall_id.store(2u, std::memory_order_release);
    TrackedNonPod out2;
    std::thread reader2([&]() {
      ASSERT_EQ(sub2.TryRecv(&out2), umx::Err::kOk);
    });
    {
      std::unique_lock<std::mutex> lk(TrackedNonPod::gate_mtx);
      TrackedNonPod::gate_cv.wait(lk, []() {
        return TrackedNonPod::paused_readers.load(std::memory_order_acquire) >= 2;
      });
    }

    /* Publish v=3 -> goes to free slot 2 (now active=2, refs[0]>0, refs[1]>0) */
    ASSERT_EQ(pub.Emplace(3u, "three"), umx::Err::kOk);

    /* Fourth publish finds slot 0 & slot 1 referenced and slot 2 active -> immediate BUSY */
    ASSERT_EQ(pub.Emplace(4u, "four"), umx::Err::kBusy);

    /* Release both slow readers -> slots reclaim immediately and v=4 succeeds */
    {
      std::lock_guard<std::mutex> lk(TrackedNonPod::gate_mtx);
      TrackedNonPod::release_readers.store(true, std::memory_order_release);
    }
    TrackedNonPod::gate_cv.notify_all();
    reader1.join();
    reader2.join();
    ASSERT_EQ(out1.id, 1u);
    ASSERT_EQ(out2.id, 2u);

    ASSERT_EQ(pub.Emplace(4u, "four"), umx::Err::kOk);
    TrackedNonPod latest;
    ASSERT_EQ(umx::StateGet(topic, &latest), umx::Err::kOk);
    ASSERT_EQ(latest.id, 4u);
    ASSERT_EQ(latest.label, "four");
  }
  ASSERT_EQ(TrackedNonPod::ctors.load(), TrackedNonPod::dtors.load());
  ASSERT_EQ(TrackedNonPod::live.load(), 0);
}

TEST(StateEngineTest, StateObjHighContentionMultiWriterMultiReaderStress) {
  static std::atomic<int> so_live{0};
  static std::atomic<int> so_ctors{0};
  static std::atomic<int> so_dtors{0};
  so_live.store(0, std::memory_order_relaxed);
  so_ctors.store(0, std::memory_order_relaxed);
  so_dtors.store(0, std::memory_order_relaxed);

  struct StateStressObj {
    uint64_t    seq = 0u;
    std::string payload;
    uint64_t    chk = 0u;

    StateStressObj() noexcept {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StateStressObj(uint64_t s, std::string p, uint64_t c) noexcept
        : seq(s), payload(std::move(p)), chk(c) {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StateStressObj(const StateStressObj &o) noexcept
        : seq(o.seq), payload(o.payload), chk(o.chk) {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StateStressObj(StateStressObj &&o) noexcept
        : seq(o.seq), payload(std::move(o.payload)), chk(o.chk) {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StateStressObj &operator=(const StateStressObj &o) noexcept = default;
    StateStressObj &operator=(StateStressObj &&o) noexcept = default;
    ~StateStressObj() noexcept {
      so_live.fetch_sub(1, std::memory_order_relaxed);
      so_dtors.fetch_add(1, std::memory_order_relaxed);
    }
  };

  {
    umx::Topic<StateStressObj, 1> topic;
    {
      auto pub_init = umx::Advertise(topic);
      ASSERT_EQ(pub_init.Emplace(1ULL, std::string("obj_1"), 1ULL ^ 0x5A5AA5A5ULL), umx::Err::kOk);
    }

    std::atomic<int>      readers_ready{0};
    std::atomic<bool>     writers_done{false};
    std::atomic<uint64_t> total_reads{0u};

    auto verify_obj = [&](const StateStressObj &out) {
      ASSERT_GE(out.seq, 1u);
      ASSERT_EQ(out.chk, out.seq ^ 0x5A5AA5A5ULL);
      ASSERT_EQ(out.payload, "obj_" + std::to_string(out.seq));
    };

    auto run_sub_reader = [&]() {
      auto sub = umx::Subscribe(topic, umx::Start::kOldest);
      readers_ready.fetch_add(1, std::memory_order_acq_rel);
      StateStressObj out;
      while (!writers_done.load(std::memory_order_acquire)) {
        umx::Err rc = sub.TryRecv(&out);
        ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
        if (rc == umx::Err::kOk) {
          verify_obj(out);
          total_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
      umx::Err rc = sub.TryRecv(&out);
      ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
      if (rc == umx::Err::kOk) {
        verify_obj(out);
        total_reads.fetch_add(1u, std::memory_order_relaxed);
      }
    };

    auto run_state_get_reader = [&]() {
      readers_ready.fetch_add(1, std::memory_order_acq_rel);
      StateStressObj out;
      while (!writers_done.load(std::memory_order_acquire)) {
        umx::Err rc = umx::StateGet(topic, &out);
        ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
        if (rc == umx::Err::kOk) {
          verify_obj(out);
          total_reads.fetch_add(1u, std::memory_order_relaxed);
        } else {
          std::this_thread::yield();
        }
      }
      umx::Err rc = umx::StateGet(topic, &out);
      ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
      if (rc == umx::Err::kOk) {
        verify_obj(out);
        total_reads.fetch_add(1u, std::memory_order_relaxed);
      }
    };

    std::vector<std::thread> readers;
    readers.emplace_back(run_sub_reader);
    readers.emplace_back(run_sub_reader);
    readers.emplace_back(run_state_get_reader);
    readers.emplace_back(run_state_get_reader);

    while (readers_ready.load(std::memory_order_acquire) < 4) {
      std::this_thread::yield();
    }

    std::vector<std::thread> writers;
    for (uint64_t w = 0u; w < 2u; ++w) {
      writers.emplace_back([&, w]() {
        auto pub = umx::Advertise(topic);
        uint32_t ok_writes = 0u;
        for (uint64_t i = 0u; i < 400u; ++i) {
          uint64_t seq = 1000ULL * (w + 1ULL) + i;
          umx::Err rc = pub.Emplace(seq, "obj_" + std::to_string(seq), seq ^ 0x5A5AA5A5ULL);
          ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kBusy);
          if (rc == umx::Err::kOk) {
            ++ok_writes;
          } else {
            std::this_thread::yield();
          }
        }
        ASSERT_GT(ok_writes, 0u);
      });
    }

    for (auto &wt : writers) wt.join();
    writers_done.store(true, std::memory_order_release);
    for (auto &rt : readers) rt.join();

    ASSERT_GT(total_reads.load(std::memory_order_acquire), 0u);
  }
  ASSERT_EQ(so_ctors.load(std::memory_order_acquire), so_dtors.load(std::memory_order_acquire));
  ASSERT_EQ(so_live.load(std::memory_order_acquire), 0);
}

TEST(StateEngineTest, StateSubscriberMoveRelocationPreservesGenAndEmptyMoveClosesOld) {
  /* 1. STATE_PP Subscriber move-construct & move-assign preserve generation cursor */
  {
    umx::Topic<PpSample, 1> st;
    auto pub = umx::Advertise(st);
    ASSERT_EQ(pub.Publish(PpSample{1u, 1.0f, 1u ^ 0xA5A5u}), umx::Err::kOk);

    auto sub1 = umx::Subscribe(st, umx::Start::kOldest);
    PpSample out{};
    ASSERT_EQ(sub1.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.seq, 1u);
    ASSERT_EQ(sub1.TryRecv(&out), umx::Err::kEmpty);

    umx::Subscriber<PpSample> sub2(std::move(sub1));
    ASSERT_FALSE(sub1.valid());
    ASSERT_TRUE(sub2.valid());
    ASSERT_FALSE(sub2.HasData());
    ASSERT_EQ(sub2.TryRecv(&out), umx::Err::kEmpty);

    ASSERT_EQ(pub.Publish(PpSample{2u, 2.0f, 2u ^ 0xA5A5u}), umx::Err::kOk);
    ASSERT_TRUE(sub2.HasData());
    ASSERT_EQ(sub2.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.seq, 2u);

    auto sub3 = umx::Subscribe(st, umx::Start::kOldest);
    sub3 = std::move(sub2);
    ASSERT_FALSE(sub2.valid());
    ASSERT_TRUE(sub3.valid());
    ASSERT_EQ(sub3.TryRecv(&out), umx::Err::kEmpty);

    ASSERT_EQ(pub.Publish(PpSample{3u, 3.0f, 3u ^ 0xA5A5u}), umx::Err::kOk);
    ASSERT_EQ(sub3.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out.seq, 3u);

    /* Move-assigning an empty default Subscriber onto an active State Subscriber closes cleanly */
    umx::Subscriber<PpSample> empty_sub;
    ASSERT_FALSE(empty_sub.valid());
    sub3 = std::move(empty_sub);
    ASSERT_FALSE(sub3.valid());
    ASSERT_EQ(sub3.TryRecv(&out), umx::Err::kInvalid);
  }

  /* 2. STATE_OBJ Subscriber move-construct & move-assign preserve generation cursor */
  {
    umx::Topic<std::string, 1> st_obj;
    auto pub = umx::Advertise(st_obj);
    ASSERT_EQ(pub.Emplace("gen_1"), umx::Err::kOk);

    auto s1 = umx::Subscribe(st_obj, umx::Start::kOldest);
    std::string out;
    ASSERT_EQ(s1.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out, "gen_1");

    umx::Subscriber<std::string> s2(std::move(s1));
    ASSERT_FALSE(s1.valid());
    ASSERT_TRUE(s2.valid());
    ASSERT_EQ(s2.TryRecv(&out), umx::Err::kEmpty);

    ASSERT_EQ(pub.Emplace("gen_2"), umx::Err::kOk);
    ASSERT_EQ(s2.TryRecv(&out), umx::Err::kOk);
    ASSERT_EQ(out, "gen_2");

    umx::Subscriber<std::string> empty_obj_sub;
    s2 = std::move(empty_obj_sub);
    ASSERT_FALSE(s2.valid());
    ASSERT_EQ(s2.TryRecv(&out), umx::Err::kInvalid);
  }

  /* 3. Move-assigning empty Subscriber onto stalled LOSSLESS Subscriber closes old & unblocks queue */
  {
    umx::Topic<uint32_t, 4, umx::Mode::kLossless> lq;
    auto pub = umx::Advertise(lq);
    auto fast = umx::Subscribe(lq, umx::Start::kOldest);
    auto slow = umx::Subscribe(lq, umx::Start::kOldest);

    for (uint32_t i = 1u; i <= 4u; ++i) ASSERT_EQ(pub.Publish(i), umx::Err::kOk);
    for (uint32_t i = 1u; i <= 4u; ++i) {
      uint32_t v = 0u;
      ASSERT_EQ(fast.TryRecv(&v), umx::Err::kOk);
      ASSERT_EQ(v, i);
    }
    ASSERT_EQ(pub.Publish(5u), umx::Err::kFull);

    umx::Subscriber<uint32_t> empty_q;
    slow = std::move(empty_q);
    ASSERT_FALSE(slow.valid());
    ASSERT_EQ(pub.Publish(5u), umx::Err::kOk);
    uint32_t v = 0u;
    ASSERT_EQ(fast.TryRecv(&v), umx::Err::kOk);
    ASSERT_EQ(v, 5u);
  }
}

TEST(StateEngineTest, StateObjDeterministicWritingBitReturnsBusyWithoutBlockingReaders) {
  static std::mutex              wb_mtx;
  static std::condition_variable wb_cv;
  static std::atomic<bool>       wb_entered{false};
  static std::atomic<bool>       wb_release{false};
  static std::atomic<int>        wb_live{0};
  static std::atomic<int>        wb_ctors{0};
  static std::atomic<int>        wb_dtors{0};

  wb_entered.store(false, std::memory_order_relaxed);
  wb_release.store(false, std::memory_order_relaxed);
  wb_live.store(0, std::memory_order_relaxed);
  wb_ctors.store(0, std::memory_order_relaxed);
  wb_dtors.store(0, std::memory_order_relaxed);

  struct StalledCtorObj {
    uint32_t    id = 0u;
    std::string label;

    StalledCtorObj() noexcept {
      wb_live.fetch_add(1, std::memory_order_relaxed);
      wb_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StalledCtorObj(uint32_t i, const char *l) noexcept : id(i), label(l) {
      wb_live.fetch_add(1, std::memory_order_relaxed);
      wb_ctors.fetch_add(1, std::memory_order_relaxed);
      if (i == 999u) {
        std::unique_lock<std::mutex> lk(wb_mtx);
        wb_entered.store(true, std::memory_order_release);
        wb_cv.notify_all();
        wb_cv.wait(lk, []() { return wb_release.load(std::memory_order_acquire); });
      }
    }
    StalledCtorObj(const StalledCtorObj &o) noexcept : id(o.id), label(o.label) {
      wb_live.fetch_add(1, std::memory_order_relaxed);
      wb_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StalledCtorObj(StalledCtorObj &&o) noexcept : id(o.id), label(std::move(o.label)) {
      wb_live.fetch_add(1, std::memory_order_relaxed);
      wb_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StalledCtorObj &operator=(const StalledCtorObj &o) noexcept = default;
    StalledCtorObj &operator=(StalledCtorObj &&o) noexcept = default;
    ~StalledCtorObj() noexcept {
      wb_live.fetch_sub(1, std::memory_order_relaxed);
      wb_dtors.fetch_add(1, std::memory_order_relaxed);
    }
  };

  {
    umx::Topic<StalledCtorObj, 1> topic;
    auto pub1 = umx::Advertise(topic);
    auto pub2 = umx::Advertise(topic);
    auto sub  = umx::Subscribe(topic, umx::Start::kOldest);

    ASSERT_EQ(pub1.Emplace(1u, "initial"), umx::Err::kOk);

    std::thread writer1([&]() {
      ASSERT_EQ(pub1.Emplace(999u, "stalled_writer"), umx::Err::kOk);
    });

    {
      std::unique_lock<std::mutex> lk(wb_mtx);
      wb_cv.wait(lk, []() { return wb_entered.load(std::memory_order_acquire); });
    }

    /* Writer 1 holds UMX_OBJ_WRITING_BIT -> Writer 2 must deterministically get kBusy */
    ASSERT_EQ(pub2.Emplace(1000u, "contender"), umx::Err::kBusy);

    /* Readers must NEVER observe kBusy while Writer 1 is constructing */
    StalledCtorObj got;
    ASSERT_EQ(umx::StateGet(topic, &got), umx::Err::kOk);
    ASSERT_EQ(got.id, 1u);
    ASSERT_EQ(got.label, "initial");
    ASSERT_EQ(sub.TryRecv(&got), umx::Err::kOk);
    ASSERT_EQ(got.id, 1u);

    {
      std::lock_guard<std::mutex> lk(wb_mtx);
      wb_release.store(true, std::memory_order_release);
    }
    wb_cv.notify_all();
    writer1.join();

    ASSERT_EQ(sub.TryRecv(&got), umx::Err::kOk);
    ASSERT_EQ(got.id, 999u);
    ASSERT_EQ(got.label, "stalled_writer");
  }
  ASSERT_EQ(wb_ctors.load(std::memory_order_acquire), wb_dtors.load(std::memory_order_acquire));
  ASSERT_EQ(wb_live.load(std::memory_order_acquire), 0);
}

}  // namespace


