/**
 * @file event_loop.h
 * Three-in-one zero-thread EventLoop (OnData + OnDataWithDeadline + AddPeriodic)
 * and explicit single-thread AsyncDispatcher for UMX.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <new>
#include <type_traits>
#include <utility>

#include <umx/node.h>
#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {

struct EventHandle {
  uint32_t id{0u};

  bool valid() const noexcept { return id != 0u; }
  explicit operator bool() const noexcept { return valid(); }
  bool operator==(const EventHandle &rhs) const noexcept { return id == rhs.id; }
  bool operator!=(const EventHandle &rhs) const noexcept { return id != rhs.id; }
};

namespace detail {

/// Lightweight move-only callable container with 32-byte inline SBO.
template <typename Sig>
class Callback;

template <typename Ret, typename... Args>
class Callback<Ret(Args...)> {
 public:
  static constexpr size_t kSboBytes = 32u;

  Callback() noexcept = default;
  ~Callback() noexcept { Reset(); }

  Callback(const Callback &) = delete;
  Callback &operator=(const Callback &) = delete;

  Callback(Callback &&other) noexcept { MoveFrom(other); }

  Callback &operator=(Callback &&other) noexcept {
    if (this != &other) {
      Reset();
      MoveFrom(other);
    }
    return *this;
  }

  template <typename Fn,
            typename Decayed = typename std::decay<Fn>::type,
            typename std::enable_if<!std::is_same<Decayed, Callback>::value,
                                    int>::type = 0>
  Callback(Fn &&fn) noexcept {
    Assign(std::forward<Fn>(fn));
  }

  bool valid() const noexcept { return invoke_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }

  Ret operator()(Args... args) const {
    return invoke_(const_cast<void *>(Ptr()), std::forward<Args>(args)...);
  }

  void Reset() noexcept {
    if (destroy_) {
      destroy_(Ptr(), is_heap_);
    }
    invoke_ = nullptr;
    destroy_ = nullptr;
    move_ = nullptr;
    heap_ptr_ = nullptr;
    is_heap_ = false;
  }

 private:
  void *Ptr() noexcept { return is_heap_ ? heap_ptr_ : static_cast<void *>(sbo_); }
  const void *Ptr() const noexcept {
    return is_heap_ ? heap_ptr_ : static_cast<const void *>(sbo_);
  }

  template <typename Fn>
  void Assign(Fn &&fn) noexcept {
    using Decayed = typename std::decay<Fn>::type;
    constexpr bool kFitsSbo =
        (sizeof(Decayed) <= kSboBytes) &&
        (alignof(Decayed) <= alignof(::max_align_t));
    if constexpr (kFitsSbo) {
      ::new (static_cast<void *>(sbo_)) Decayed(std::forward<Fn>(fn));
      is_heap_ = false;
      heap_ptr_ = nullptr;
    } else {
      Decayed *p = pal::New<Decayed>(std::forward<Fn>(fn));
      if (!p) {
        return;
      }
      is_heap_ = true;
      heap_ptr_ = p;
    }
    invoke_ = &InvokeImpl<Decayed>;
    destroy_ = &DestroyImpl<Decayed>;
    move_ = &MoveImpl<Decayed>;
  }

  void MoveFrom(Callback &other) noexcept {
    if (!other.invoke_) return;
    invoke_ = other.invoke_;
    destroy_ = other.destroy_;
    move_ = other.move_;
    is_heap_ = other.is_heap_;
    if (other.is_heap_) {
      heap_ptr_ = other.heap_ptr_;
      other.heap_ptr_ = nullptr;
    } else {
      other.move_(static_cast<void *>(sbo_), static_cast<void *>(other.sbo_));
      other.destroy_(static_cast<void *>(other.sbo_), false);
    }
    other.invoke_ = nullptr;
    other.destroy_ = nullptr;
    other.move_ = nullptr;
    other.is_heap_ = false;
  }

  template <typename Decayed>
  static Ret InvokeImpl(void *obj, Args... args) {
    return (*static_cast<Decayed *>(obj))(std::forward<Args>(args)...);
  }

  template <typename Decayed>
  static void DestroyImpl(void *obj, bool is_heap) noexcept {
    auto *p = static_cast<Decayed *>(obj);
    if (is_heap) {
      pal::Delete(p);
    } else {
      p->~Decayed();
    }
  }

  template <typename Decayed>
  static void MoveImpl(void *dst, void *src) noexcept {
    ::new (dst) Decayed(static_cast<Decayed &&>(*static_cast<Decayed *>(src)));
  }

  using InvokeFn = Ret (*)(void *, Args...);
  using DestroyFn = void (*)(void *, bool);
  using MoveFn = void (*)(void *, void *);

  alignas(::max_align_t) uint8_t sbo_[kSboBytes]{};
  void *heap_ptr_{nullptr};
  InvokeFn invoke_{nullptr};
  DestroyFn destroy_{nullptr};
  MoveFn move_{nullptr};
  bool is_heap_{false};
};

// C++17 dispatch helpers supporting POD, non-trivial copyable, and move-only T.
template <typename T, typename Fn>
void DispatchTypedCb(Fn &fn, T &msg, const SampleMeta &meta) {
  if constexpr (std::is_copy_constructible_v<T> &&
                std::is_invocable_v<Fn &, const T &, const SampleMeta &>) {
    fn(static_cast<const T &>(msg), meta);
  } else if constexpr (std::is_copy_constructible_v<T> &&
                       std::is_invocable_v<Fn &, const T &>) {
    fn(static_cast<const T &>(msg));
  } else if constexpr (std::is_invocable_v<Fn &, T &&, const SampleMeta &>) {
    fn(static_cast<T &&>(msg), meta);
  } else {
    fn(static_cast<T &&>(msg));
  }
}

template <typename Fn>
void DispatchBytesCb(Fn &fn, BytesView &view) {
  if constexpr (std::is_invocable_v<Fn &, BytesView &, const SampleMeta &>) {
    fn(view, view.meta());
  } else if constexpr (std::is_invocable_v<Fn &, const BytesView &,
                                           const SampleMeta &>) {
    fn(static_cast<const BytesView &>(view), view.meta());
  } else if constexpr (std::is_invocable_v<Fn &, BytesView &&,
                                           const SampleMeta &>) {
    fn(static_cast<BytesView &&>(view), view.meta());
  } else if constexpr (std::is_invocable_v<Fn &, BytesView &&>) {
    fn(static_cast<BytesView &&>(view));
  } else {
    fn(view);
  }
}

template <typename T, typename Fn>
struct TypedSubDispatch {
  Subscriber<T> *sub;
  Fn fn;
  bool latest_only;

  int operator()() {
    alignas(T) uint8_t storage[sizeof(T)];
    T *ptr = reinterpret_cast<T *>(storage);
    SampleMeta meta{};
    const umx_err rc =
        NodeAccess::TryRecvConstruct(*sub, ptr, &meta, latest_only);
    if (rc != UMX_OK) {
      return 0;
    }
    struct Guard {
      T *p;
      ~Guard() noexcept { p->~T(); }
    } guard{ptr};
    DispatchTypedCb(fn, *ptr, meta);
    return latest_only ? 2 : 1;
  }
};

template <typename Fn>
struct BytesSubDispatch {
  BytesSubscriber *sub;
  Fn fn;
  bool latest_only;

  int operator()() {
    BytesView view;
    const umx_err rc =
        latest_only ? sub->TryRecvLatest(&view) : sub->TryRecv(&view);
    if (rc != UMX_OK) {
      return 0;
    }
    DispatchBytesCb(fn, view);
    return latest_only ? 2 : 1;
  }
};

template <typename Fn>
struct RawSubDispatch {
  RawSubscriber *sub;
  Fn fn;

  int operator()() {
    if (!sub->HasData()) {
      return 0;
    }
    fn(*sub);
    return 2;  // Invoke once per tick; user controls consumption.
  }
};

}  // namespace detail

// ============================================================================
// EventLoop (Three-in-One Zero-Thread Dispatcher)
// ============================================================================

class EventLoop {
 public:
  EventLoop() noexcept;
  ~EventLoop() noexcept;

  EventLoop(const EventLoop &) = delete;
  EventLoop(EventLoop &&) = delete;
  EventLoop &operator=(const EventLoop &) = delete;
  EventLoop &operator=(EventLoop &&) = delete;

  void SetMaxDrainPerTick(uint32_t max_drain) noexcept;

  // ---- 1. Notification: OnData / OnLatestData ----

  template <typename T, typename Fn>
  EventHandle OnData(Subscriber<T> &sub, Fn &&on_data,
                     bool latest_only = false) noexcept {
    if (!sub.valid()) return EventHandle{};
    using Decayed = typename std::decay<Fn>::type;
    detail::Callback<int()> dispatch(detail::TypedSubDispatch<T, Decayed>{
        &sub, std::forward<Fn>(on_data), latest_only});
    return AddWatcher(WaitItem(sub), std::move(dispatch), 0u,
                      detail::Callback<void()>{});
  }

  template <typename Fn>
  EventHandle OnData(BytesSubscriber &sub, Fn &&on_data,
                     bool latest_only = false) noexcept {
    if (!sub.valid()) return EventHandle{};
    using Decayed = typename std::decay<Fn>::type;
    detail::Callback<int()> dispatch(detail::BytesSubDispatch<Decayed>{
        &sub, std::forward<Fn>(on_data), latest_only});
    return AddWatcher(WaitItem(sub), std::move(dispatch), 0u,
                      detail::Callback<void()>{});
  }

  template <typename Fn>
  EventHandle OnData(RawSubscriber &sub, Fn &&on_data) noexcept {
    if (!sub.valid()) return EventHandle{};
    using Decayed = typename std::decay<Fn>::type;
    detail::Callback<int()> dispatch(
        detail::RawSubDispatch<Decayed>{&sub, std::forward<Fn>(on_data)});
    return AddWatcher(WaitItem(sub), std::move(dispatch), 0u,
                      detail::Callback<void()>{});
  }

  // ---- 2. Deadline Watchdog: OnDataWithDeadline ----

  template <typename T, typename DataFn, typename TimeoutFn>
  EventHandle OnDataWithDeadline(Subscriber<T> &sub, uint64_t deadline_ns,
                                 DataFn &&on_data, TimeoutFn &&on_timeout,
                                 bool latest_only = false) noexcept {
    if (!sub.valid() || deadline_ns == 0u) return EventHandle{};
    using DecayedData = typename std::decay<DataFn>::type;
    detail::Callback<int()> dispatch(detail::TypedSubDispatch<T, DecayedData>{
        &sub, std::forward<DataFn>(on_data), latest_only});
    detail::Callback<void()> timeout_cb(std::forward<TimeoutFn>(on_timeout));
    return AddWatcher(WaitItem(sub), std::move(dispatch), deadline_ns,
                      std::move(timeout_cb));
  }

  template <typename DataFn, typename TimeoutFn>
  EventHandle OnDataWithDeadline(BytesSubscriber &sub, uint64_t deadline_ns,
                                 DataFn &&on_data, TimeoutFn &&on_timeout,
                                 bool latest_only = false) noexcept {
    if (!sub.valid() || deadline_ns == 0u) return EventHandle{};
    using DecayedData = typename std::decay<DataFn>::type;
    detail::Callback<int()> dispatch(detail::BytesSubDispatch<DecayedData>{
        &sub, std::forward<DataFn>(on_data), latest_only});
    detail::Callback<void()> timeout_cb(std::forward<TimeoutFn>(on_timeout));
    return AddWatcher(WaitItem(sub), std::move(dispatch), deadline_ns,
                      std::move(timeout_cb));
  }

  template <typename DataFn, typename TimeoutFn>
  EventHandle OnDataWithDeadline(RawSubscriber &sub, uint64_t deadline_ns,
                                 DataFn &&on_data,
                                 TimeoutFn &&on_timeout) noexcept {
    if (!sub.valid() || deadline_ns == 0u) return EventHandle{};
    using DecayedData = typename std::decay<DataFn>::type;
    detail::Callback<int()> dispatch(detail::RawSubDispatch<DecayedData>{
        &sub, std::forward<DataFn>(on_data)});
    detail::Callback<void()> timeout_cb(std::forward<TimeoutFn>(on_timeout));
    return AddWatcher(WaitItem(sub), std::move(dispatch), deadline_ns,
                      std::move(timeout_cb));
  }

  // ---- 3. Phase-Aligned Interval Timer: AddPeriodic ----

  template <typename Fn>
  EventHandle AddPeriodic(uint64_t period_ns, Fn &&on_tick) noexcept {
    if (period_ns == 0u) return EventHandle{};
    detail::Callback<void()> cb(std::forward<Fn>(on_tick));
    return AddTimer(period_ns, std::move(cb));
  }

  bool Remove(EventHandle handle) noexcept;
  umx_err RunOnce(int64_t timeout_ns = -1,
                  size_t *dispatched_out = nullptr) noexcept;
  umx_err Run() noexcept;
  void Stop() noexcept;
  void ResetStop() noexcept;

  bool stop_requested() const noexcept {
    return stop_requested_.load(std::memory_order_acquire);
  }

 private:
  struct WatcherEntry;
  struct TimerEntry;

  void SignalWakeup() noexcept;
  EventHandle AddWatcher(const WaitItem &item,
                         detail::Callback<int()> &&dispatch,
                         uint64_t deadline_ns,
                         detail::Callback<void()> &&on_timeout) noexcept;
  EventHandle AddTimer(uint64_t period_ns,
                       detail::Callback<void()> &&on_tick) noexcept;
  void UnlinkWatcherLocked(WatcherEntry *target) noexcept;
  void UnlinkTimerLocked(TimerEntry *target) noexcept;
  size_t DispatchWatchers(uint32_t round_epoch) noexcept;
  size_t DispatchTimers(uint32_t round_epoch) noexcept;

  std::atomic<bool> stop_requested_{false};

  pal::Mutex mu_{};
  pal::CondVar cv_{};
  pal::WakeEvent wake_ev_{};
  uint64_t loop_thread_id_{0u};
  uint32_t next_handle_id_{1u};
  uint32_t dispatch_epoch_{0u};
  uint32_t max_drain_per_tick_{16u};
  size_t watcher_count_{0u};
  WatcherEntry *watchers_head_{nullptr};
  TimerEntry *timers_head_{nullptr};
};

// ============================================================================
// AsyncDispatcher (Optional Explicit Single-Thread Background EventLoop)
// ============================================================================

class AsyncDispatcher {
 public:
  AsyncDispatcher() noexcept = default;
  ~AsyncDispatcher() noexcept { Stop(); }

  AsyncDispatcher(const AsyncDispatcher &) = delete;
  AsyncDispatcher(AsyncDispatcher &&) = delete;
  AsyncDispatcher &operator=(const AsyncDispatcher &) = delete;
  AsyncDispatcher &operator=(AsyncDispatcher &&) = delete;

  umx_err Start(const DispatcherOptions &opts = DispatcherOptions{}) noexcept;
  void Stop() noexcept;

  bool running() const noexcept {
    return running_.load(std::memory_order_acquire);
  }

  EventLoop &loop() noexcept { return loop_; }
  const EventLoop &loop() const noexcept { return loop_; }

  template <typename Sub, typename... Args>
  EventHandle OnData(Sub &sub, Args &&...args) noexcept {
    return loop_.OnData(sub, std::forward<Args>(args)...);
  }

  template <typename Sub, typename... Args>
  EventHandle OnDataWithDeadline(Sub &sub, Args &&...args) noexcept {
    return loop_.OnDataWithDeadline(sub, std::forward<Args>(args)...);
  }

  template <typename Fn>
  EventHandle AddPeriodic(uint64_t period_ns, Fn &&on_tick) noexcept {
    return loop_.AddPeriodic(period_ns, std::forward<Fn>(on_tick));
  }

  bool Remove(EventHandle handle) noexcept { return loop_.Remove(handle); }

 private:
  static void WorkerEntry(void *ctx) noexcept;

  EventLoop loop_{};
  pal::Thread thread_{};
  pal::Mutex state_mu_{};
  std::atomic<bool> running_{false};
};

}  // namespace umx
