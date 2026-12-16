#include <umx/topic.hpp>

#include <atomic>
#include <cstdio>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

struct AppConfig {
  uint32_t version = 0u;
  uint32_t rate_hz = 0u;
  std::string label;
};

struct TrackedObj {
  uint32_t seq = 0u;
  std::atomic<int> *live_cnt = nullptr;
  std::string text;

  TrackedObj() = default;
  TrackedObj(uint32_t s, std::atomic<int> *cnt, const char *t)
      : seq(s), live_cnt(cnt), text(t) {
    if (live_cnt != nullptr) live_cnt->fetch_add(1, std::memory_order_relaxed);
  }
  TrackedObj(const TrackedObj &o) : seq(o.seq), live_cnt(o.live_cnt), text(o.text) {
    if (live_cnt != nullptr) live_cnt->fetch_add(1, std::memory_order_relaxed);
  }
  TrackedObj &operator=(const TrackedObj &o) {
    if (this != &o) {
      if (live_cnt != nullptr) live_cnt->fetch_sub(1, std::memory_order_relaxed);
      seq = o.seq;
      live_cnt = o.live_cnt;
      text = o.text;
      if (live_cnt != nullptr) live_cnt->fetch_add(1, std::memory_order_relaxed);
    }
    return *this;
  }
  ~TrackedObj() {
    if (live_cnt != nullptr) live_cnt->fetch_sub(1, std::memory_order_relaxed);
  }
};

struct JobPayload {
  uint32_t id = 0u;
  std::atomic<uint32_t> *destroyed = nullptr;

  JobPayload(uint32_t i, std::atomic<uint32_t> *d) : id(i), destroyed(d) {}
  ~JobPayload() {
    if (destroyed != nullptr) destroyed->fetch_add(1u, std::memory_order_relaxed);
  }
};

UMX_DEFINE_TOPIC(ex_app_cfg, std::shared_ptr<const AppConfig>, 1);

#define EX_CHECK(cond)                                                     \
  do {                                                                     \
    if (!(cond)) {                                                         \
      std::fprintf(stderr, "[09_nonpod_objects] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                            \
    }                                                                      \
  } while (0)

int main() {
  /* 1. STATE_OBJ with std::shared_ptr + scoped TrackedObj lifecycle verification */
  {
    auto cfg_pub = umx::Advertise(UMX_ID(ex_app_cfg));
    auto v1 = std::make_shared<const AppConfig>(AppConfig{1u, 100u, "profile_alpha_long_heap_name"});
    EX_CHECK(cfg_pub.Emplace(v1) == umx::Err::kOk);

    std::shared_ptr<const AppConfig> snap1;
    EX_CHECK(umx::StateGet(UMX_ID(ex_app_cfg), &snap1) == umx::Err::kOk);
    EX_CHECK(snap1 && snap1->version == 1u && snap1->rate_hz == 100u);

    auto v2 = std::make_shared<const AppConfig>(AppConfig{2u, 250u, "profile_beta_long_heap_name"});
    EX_CHECK(cfg_pub.Publish(v2) == umx::Err::kOk);

    std::shared_ptr<const AppConfig> snap2;
    EX_CHECK(umx::StateGet(UMX_ID(ex_app_cfg), &snap2) == umx::Err::kOk);
    EX_CHECK(snap2 && snap2->version == 2u && snap2->rate_hz == 250u);
    /* Existing shared_ptr held by reader stays alive and untouched */
    EX_CHECK(snap1->version == 1u);
  }

  {
    std::atomic<int> live_objs{0};
    {
      umx::Topic<TrackedObj, 1> st;
      auto pub = umx::Advertise(st);
      TrackedObj out;
      EX_CHECK(pub.Emplace(1u, &live_objs, "tracked_state_obj_v1") == umx::Err::kOk);
      EX_CHECK(pub.Emplace(2u, &live_objs, "tracked_state_obj_v2") == umx::Err::kOk);
      EX_CHECK(umx::StateGet(st, &out) == umx::Err::kOk);
      EX_CHECK(out.seq == 2u);
      EX_CHECK(live_objs.load(std::memory_order_relaxed) >= 1);
    }
    EX_CHECK(live_objs.load(std::memory_order_relaxed) == 0);
  }

  /* 2. UMX_LOSSLESS with copyable std::string (depth=4, 2 independent subscribers) */
  {
    umx::Topic<std::string, 4, umx::Mode::kLossless> str_q;
    auto pub  = umx::Advertise(str_q);
    auto sub1 = umx::Subscribe(str_q, umx::Start::kOldest);
    auto sub2 = umx::Subscribe(str_q, umx::Start::kOldest);

    for (uint32_t i = 1u; i <= 4u; ++i) {
      std::string msg = "nonpod_lossless_string_payload_" + std::to_string(i);
      EX_CHECK(pub.Publish(msg) == umx::Err::kOk);
    }
    EX_CHECK(pub.Publish(std::string("overflow_msg")) == umx::Err::kFull);

    for (uint32_t i = 1u; i <= 4u; ++i) {
      std::string expected = "nonpod_lossless_string_payload_" + std::to_string(i);
      std::string s1, s2;
      EX_CHECK(sub1.TryRecv(&s1) == umx::Err::kOk && s1 == expected);
      EX_CHECK(sub2.TryRecv(&s2) == umx::Err::kOk && s2 == expected);
    }
    std::string extra;
    EX_CHECK(sub1.TryRecv(&extra) == umx::Err::kEmpty);
    EX_CHECK(sub2.TryRecv(&extra) == umx::Err::kEmpty);
  }

  /* 3. UMX_COMPETING with move-only std::unique_ptr<JobPayload> across 2 workers */
  {
    constexpr uint32_t kTotalJobs = 12u;
    std::atomic<uint32_t> destroyed_jobs{0u};
    std::atomic<uint32_t> processed_cnt{0u};
    std::atomic<uint32_t> processed_sum{0u};

    umx::Topic<std::unique_ptr<JobPayload>, 8, umx::Mode::kCompeting> job_q;
    auto pub = umx::Advertise(job_q);
    auto sub_a = umx::Subscribe(job_q);
    auto sub_b = umx::Subscribe(job_q);

    auto worker_fn = [&](umx::Subscriber<std::unique_ptr<JobPayload>> *sub) {
      for (;;) {
        std::unique_ptr<JobPayload> job;
        if (sub->Recv(&job, UMX_WAIT_FOREVER) != umx::Err::kOk) break;
        if (!job) break;  /* nullptr sentinel triggers clean worker exit */
        processed_sum.fetch_add(job->id, std::memory_order_relaxed);
        processed_cnt.fetch_add(1u, std::memory_order_relaxed);
      }
    };

    std::thread t1(worker_fn, &sub_a);
    std::thread t2(worker_fn, &sub_b);

    uint32_t expected_sum = 0u;
    for (uint32_t i = 1u; i <= kTotalJobs; ++i) {
      expected_sum += i;
      auto ptr = std::make_unique<JobPayload>(i, &destroyed_jobs);
      while (pub.Publish(std::move(ptr)) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    for (int w = 0; w < 2; ++w) {
      std::unique_ptr<JobPayload> stop;
      while (pub.Publish(std::move(stop)) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }

    t1.join();
    t2.join();

    EX_CHECK(processed_cnt.load() == kTotalJobs);
    EX_CHECK(processed_sum.load() == expected_sum);
    EX_CHECK(destroyed_jobs.load() == kTotalJobs);
  }

  std::printf("09_nonpod_objects PASS\n");
  return 0;
}
