#include <umx/topic.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <thread>
#include <vector>

struct Task {
  uint32_t value;
  bool     stop;
};

class WorkerPool {
 public:
  explicit WorkerPool(size_t num_workers) : workers_(num_workers) {
    for (size_t i = 0u; i < num_workers; ++i) {
      subs_.emplace_back(umx::Subscribe(queue_));
    }
    for (size_t i = 0u; i < num_workers; ++i) {
      workers_[i] = std::thread([this, i]() { Run(i); });
    }
  }

  ~WorkerPool() {
    auto pub = umx::Advertise(queue_);
    for (size_t i = 0u; i < workers_.size(); ++i) {
      while (pub.Publish(Task{0u, true}) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    for (auto &w : workers_) {
      if (w.joinable()) w.join();
    }
  }

  bool Submit(uint32_t val) {
    auto pub = umx::Advertise(queue_);
    while (true) {
      umx::Err e = pub.Publish(Task{val, false});
      if (e == umx::Err::kOk) return true;
      if (e != umx::Err::kFull) return false;
      std::this_thread::yield();
    }
  }

  uint64_t sum() const { return sum_.load(std::memory_order_acquire); }
  uint32_t processed() const { return processed_.load(std::memory_order_acquire); }
  bool had_error() const { return err_.load(std::memory_order_acquire); }

 private:
  void Run(size_t idx) {
    auto &sub = subs_[idx];
    for (;;) {
      Task t{};
      if (sub.Recv(&t, UMX_WAIT_FOREVER) != umx::Err::kOk) {
        err_.store(true, std::memory_order_release);
        return;
      }
      if (t.stop) return;
      sum_.fetch_add(t.value, std::memory_order_relaxed);
      processed_.fetch_add(1u, std::memory_order_acq_rel);
    }
  }

  umx::Topic<Task, 32, umx::Mode::kCompeting> queue_;
  std::vector<umx::Subscriber<Task>>          subs_;
  std::vector<std::thread>                    workers_;
  std::atomic<uint64_t>                       sum_{0u};
  std::atomic<uint32_t>                       processed_{0u};
  std::atomic<bool>                           err_{false};
};

int main() {
  constexpr uint32_t kTasks = 200u;
  uint64_t total_sum = 0u;
  uint32_t total_cnt = 0u;
  bool bad = false;

  {
    WorkerPool pool(4u);
    for (uint32_t i = 1u; i <= kTasks; ++i) {
      if (!pool.Submit(i)) return 1;
    }
    while (pool.processed() < kTasks) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    total_sum = pool.sum();
    total_cnt = pool.processed();
    bad = pool.had_error();
  }

  uint64_t expected = static_cast<uint64_t>(kTasks) * (kTasks + 1u) / 2u;
  if (bad || total_cnt != kTasks || total_sum != expected) {
    std::fprintf(stderr, "[04_thread_pool] FAIL cnt=%u sum=%llu expected=%llu\n",
                 total_cnt, static_cast<unsigned long long>(total_sum),
                 static_cast<unsigned long long>(expected));
    return 1;
  }
  std::printf("04_thread_pool PASS (tasks=%u, sum=%llu)\n",
              total_cnt, static_cast<unsigned long long>(total_sum));
  return 0;
}
