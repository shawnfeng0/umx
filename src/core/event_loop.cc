#include <umx/event_loop.h>

#include <new>

#include "core/dispatcher.h"
#include "core/wake.h"
#include <umx/waker.h>

namespace umx {

struct EventLoop::WatcherEntry {
  uint32_t id{0u};
  detail::WaitChannelItem wait_item{};
  detail::ChannelBacking *backing{nullptr};
  detail::NotifyHub *notify_hub{nullptr};
  detail::WatcherNode notify_node{};
  bool registered{false};
  detail::Callback<int()> dispatch{};
  uint64_t deadline_ns{0u};
  uint64_t next_deadline_ns{0u};
  detail::Callback<void()> on_timeout{};
  uint32_t last_visited_epoch{0u};
  bool active{true};
  bool in_dispatch{false};
  bool pending_delete{false};
  bool external_removing{false};
  WatcherEntry *next{nullptr};
};

struct EventLoop::TimerEntry {
  uint32_t id{0u};
  uint64_t period_ns{0u};
  uint64_t next_fire_ns{0u};
  detail::Callback<void()> on_tick{};
  uint32_t last_visited_epoch{0u};
  bool active{true};
  bool in_dispatch{false};
  bool pending_delete{false};
  bool external_removing{false};
  TimerEntry *next{nullptr};
};

namespace {

uint64_t AddSatU64(uint64_t a, uint64_t b) noexcept {
  return (UINT64_MAX - a < b) ? UINT64_MAX : (a + b);
}

uint32_t AllocHandleIdLocked(uint32_t &next_id) noexcept {
  const uint32_t id = next_id++;
  if (next_id == 0u) next_id = 1u;
  return id;
}

template <typename T>
void AppendTailLocked(T *&head, T *entry) noexcept {
  T **tail = &head;
  while (*tail != nullptr) tail = &((*tail)->next);
  *tail = entry;
}

template <typename T>
void UnlinkEntryLocked(T *&head, T *target) noexcept {
  T **pp = &head;
  while (*pp != nullptr) {
    if (*pp == target) {
      *pp = target->next;
      target->next = nullptr;
      return;
    }
    pp = &((*pp)->next);
  }
}

template <typename Entry>
void UnregisterWatcherEntry(Entry *w) noexcept {
  if (w->registered) {
    if (w->notify_hub) w->notify_hub->UnregisterWatcher(&w->notify_node);
    w->registered = false;
  }
}

template <typename Entry>
void DestroyWatcherEntry(Entry *w) noexcept {
  UnregisterWatcherEntry(w);
  detail::ReleaseChannelBacking(w->backing);
  w->backing = nullptr;
  pal::Delete(w);
}

template <typename T>
T *FinishDispatchLocked(T *&head, T *target, pal::CondVar &cv) noexcept {
  target->in_dispatch = false;
  if (!target->pending_delete) return nullptr;
  if (target->external_removing) {
    cv.NotifyAll();
    return nullptr;
  }
  UnlinkEntryLocked(head, target);
  return target;
}

template <typename T>
bool RemoveEntryLocked(T *&head, uint32_t id, bool on_loop_thread,
                       pal::Mutex &mu, pal::CondVar &cv, pal::WakeEvent &wake_ev,
                       T **out_to_delete) noexcept {
  for (T *e = head; e != nullptr; e = e->next) {
    if (e->id == id && !e->pending_delete) {
      e->active = false;
      e->pending_delete = true;
      if (on_loop_thread) {
        if (!e->in_dispatch) {
          UnlinkEntryLocked(head, e);
          *out_to_delete = e;
        }
        // If in_dispatch on loop thread, Dispatch* deletes on return.
      } else {
        e->external_removing = true;
        wake_ev.Signal();
        while (e->in_dispatch) {
          wake_ev.Signal();
          cv.Wait(mu);
        }
        UnlinkEntryLocked(head, e);
        *out_to_delete = e;
      }
      return true;
    }
  }
  return false;
}

}  // namespace

EventLoop::EventLoop() noexcept = default;

EventLoop::~EventLoop() noexcept {
  stop_requested_.store(true, std::memory_order_release);
  wake_ev_.Signal();

  // First unregister all watchers while hot headers kept alive by retained
  // ChannelBackings are still valid (prevents UAF on DirectSlot/Shutdown).
  for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
    UnregisterWatcherEntry(w);
  }
  while (watchers_head_) {
    WatcherEntry *w = watchers_head_;
    watchers_head_ = w->next;
    detail::ReleaseChannelBacking(w->backing);
    w->backing = nullptr;
    pal::Delete(w);
  }
  while (timers_head_) {
    TimerEntry *t = timers_head_;
    timers_head_ = t->next;
    pal::Delete(t);
  }
}

void EventLoop::SetMaxDrainPerTick(uint32_t max_drain) noexcept {
  pal::LockGuard<pal::Mutex> lk(mu_);
  max_drain_per_tick_ = (max_drain == 0u) ? 1u : max_drain;
}

void EventLoop::SignalWakeup() noexcept { wake_ev_.Signal(); }

EventHandle EventLoop::AddWatcher(
    const WaitItem &wait_item, detail::Callback<int()> &&dispatch,
    uint64_t deadline_ns, detail::Callback<void()> &&on_timeout) noexcept {
  const detail::WaitChannelItem item = detail::MakeWaitChannelItem(wait_item);
  if (!item.hot || !item.pred || !dispatch.valid()) return EventHandle{};
  detail::ChannelBacking *backing =
      detail::RetainChannelBackingForWaitItem(wait_item);
  if (!backing) return EventHandle{};
  detail::NotifyHub *hub = detail::EnsureDefaultNotifyHub();
  if (!hub) {
    detail::ReleaseChannelBacking(backing);
    return EventHandle{};
  }

  auto *entry = pal::New<WatcherEntry>();
  if (!entry) {
    detail::ReleaseChannelBacking(backing);
    return EventHandle{};
  }
  entry->wait_item = item;
  entry->backing = backing;
  entry->notify_hub = hub;
  entry->dispatch = static_cast<detail::Callback<int()> &&>(dispatch);
  entry->deadline_ns = deadline_ns;
  entry->on_timeout = static_cast<detail::Callback<void()> &&>(on_timeout);
  if (deadline_ns > 0u) {
    entry->next_deadline_ns = AddSatU64(pal::MonotonicTimeNs(), deadline_ns);
  }

  const umx_err reg_rc = hub->RegisterWatcher(
      item.hot, &entry->notify_node,
      detail::MakeDirectWakeEventWaker(&wake_ev_), /*wake_on_add=*/true);
  if (reg_rc != UMX_OK) {
    detail::ReleaseChannelBacking(entry->backing);
    entry->backing = nullptr;
    pal::Delete(entry);
    return EventHandle{};
  }
  entry->registered = true;

  uint32_t assigned_id = 0u;
  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    assigned_id = AllocHandleIdLocked(next_handle_id_);
    entry->id = assigned_id;
    AppendTailLocked(watchers_head_, entry);
    SignalWakeup();
  }
  return EventHandle{assigned_id};
}

EventHandle EventLoop::AddTimer(uint64_t period_ns,
                                detail::Callback<void()> &&on_tick) noexcept {
  if (period_ns == 0u || !on_tick.valid()) return EventHandle{};
  auto *entry = pal::New<TimerEntry>();
  if (!entry) return EventHandle{};
  entry->period_ns = period_ns;
  entry->next_fire_ns = AddSatU64(pal::MonotonicTimeNs(), period_ns);
  entry->on_tick = static_cast<detail::Callback<void()> &&>(on_tick);

  uint32_t assigned_id = 0u;
  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    assigned_id = AllocHandleIdLocked(next_handle_id_);
    entry->id = assigned_id;
    AppendTailLocked(timers_head_, entry);
    SignalWakeup();
  }
  return EventHandle{assigned_id};
}

bool EventLoop::Remove(EventHandle handle) noexcept {
  if (!handle.valid()) return false;

  WatcherEntry *w_to_delete = nullptr;
  TimerEntry *t_to_delete = nullptr;
  bool found = false;
  {
    pal::UniqueLock<pal::Mutex> lk(mu_);
    const bool on_loop =
        (loop_thread_id_ != 0u && loop_thread_id_ == pal::CurrentThreadId());
    found = RemoveEntryLocked(watchers_head_, handle.id, on_loop, mu_, cv_,
                              wake_ev_, &w_to_delete);
    if (!found) {
      found = RemoveEntryLocked(timers_head_, handle.id, on_loop, mu_, cv_,
                                wake_ev_, &t_to_delete);
    }
  }

  if (w_to_delete) DestroyWatcherEntry(w_to_delete);
  if (t_to_delete) pal::Delete(t_to_delete);
  return found;
}

size_t EventLoop::DispatchWatchers(uint32_t round_epoch) noexcept {
  size_t dispatched = 0u;

  for (;;) {
    WatcherEntry *target = nullptr;
    uint32_t max_drain = 16u;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      max_drain = max_drain_per_tick_;
      for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
        if (w->active && !w->pending_delete &&
            w->last_visited_epoch != round_epoch) {
          w->last_visited_epoch = round_epoch;
          w->in_dispatch = true;
          target = w;
          break;
        }
      }
    }
    if (!target) break;

    size_t local_drained = 0u;
    for (uint32_t i = 0u; i < max_drain; ++i) {
      if (stop_requested_.load(std::memory_order_acquire)) break;
      {
        pal::LockGuard<pal::Mutex> lk(mu_);
        if (!target->active || target->pending_delete) break;
      }
      const int rc = target->dispatch();
      if (rc == 0) break;
      ++local_drained;
      if (rc == 2) break;
    }

    if (local_drained > 0u) {
      dispatched += local_drained;
      if (target->deadline_ns > 0u) {
        target->next_deadline_ns =
            AddSatU64(pal::MonotonicTimeNs(), target->deadline_ns);
      }
    } else if (target->deadline_ns > 0u && target->on_timeout.valid()) {
      const uint64_t now = pal::MonotonicTimeNs();
      if (now >= target->next_deadline_ns) {
        target->next_deadline_ns = AddSatU64(now, target->deadline_ns);
        target->on_timeout();
        ++dispatched;
      }
    }

    WatcherEntry *deferred_delete = nullptr;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      deferred_delete = FinishDispatchLocked(watchers_head_, target, cv_);
    }
    if (deferred_delete) DestroyWatcherEntry(deferred_delete);
  }

  return dispatched;
}

size_t EventLoop::DispatchTimers(uint32_t round_epoch) noexcept {
  size_t dispatched = 0u;

  for (;;) {
    TimerEntry *target = nullptr;
    const uint64_t now = pal::MonotonicTimeNs();
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      for (TimerEntry *t = timers_head_; t != nullptr; t = t->next) {
        if (t->active && !t->pending_delete &&
            t->last_visited_epoch != round_epoch) {
          t->last_visited_epoch = round_epoch;
          if (now >= t->next_fire_ns) {
            t->in_dispatch = true;
            target = t;
            break;
          }
        }
      }
    }
    if (!target) break;

    // Phase-aligned next fire timestamp (O(1) skip if overloaded, zero drift).
    const uint64_t overdue = now - target->next_fire_ns;
    const uint64_t periods = (overdue / target->period_ns) + 1u;
    const uint64_t step = (periods > UINT64_MAX / target->period_ns)
                              ? UINT64_MAX
                              : (periods * target->period_ns);
    target->next_fire_ns = AddSatU64(target->next_fire_ns, step);

    target->on_tick();
    ++dispatched;

    TimerEntry *deferred_delete = nullptr;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      deferred_delete = FinishDispatchLocked(timers_head_, target, cv_);
    }
    if (deferred_delete) pal::Delete(deferred_delete);
  }

  return dispatched;
}

umx_err EventLoop::RunOnce(int64_t timeout_ns,
                           size_t *dispatched_out) noexcept {
  if (dispatched_out) {
    *dispatched_out = 0u;
  }
  if (stop_requested_.load(std::memory_order_acquire)) {
    return UMX_ERR_CANCELED;
  }

  const bool non_blocking = (timeout_ns == 0);
  const bool has_outer_deadline = (timeout_ns > 0);
  const uint64_t outer_deadline_ns =
      has_outer_deadline
          ? AddSatU64(pal::MonotonicTimeNs(), static_cast<uint64_t>(timeout_ns))
          : UINT64_MAX;

  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    loop_thread_id_ = pal::CurrentThreadId();
  }

  struct ThreadIdGuard {
    EventLoop *self;
    ~ThreadIdGuard() noexcept {
      pal::LockGuard<pal::Mutex> lk(self->mu_);
      self->loop_thread_id_ = 0u;
    }
  } tid_guard{this};

  for (;;) {
    (void)wake_ev_.TryWait();
    if (stop_requested_.load(std::memory_order_acquire)) {
      return UMX_ERR_CANCELED;
    }

    uint32_t round_epoch = 0u;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      round_epoch = ++dispatch_epoch_;
      if (round_epoch == 0u) {
        round_epoch = ++dispatch_epoch_;
      }
    }

    size_t dispatched = 0u;
    dispatched += DispatchWatchers(round_epoch);
    dispatched += DispatchTimers(round_epoch);

    if (dispatched > 0u) {
      if (dispatched_out) {
        *dispatched_out = dispatched;
      }
      return UMX_OK;
    }
    if (stop_requested_.load(std::memory_order_acquire)) {
      return UMX_ERR_CANCELED;
    }
    if (non_blocking) {
      return UMX_ERR_TIMEOUT;
    }

    const uint64_t now = pal::MonotonicTimeNs();
    if (has_outer_deadline && now >= outer_deadline_ns) {
      return UMX_ERR_TIMEOUT;
    }

    // Compute the earliest next deadline across timers, watchdogs, and outer
    // timeout, and check if any watcher's hub needs Plan A lazy startup retry.
    uint64_t next_wake_ns = outer_deadline_ns;
    bool has_deadline = has_outer_deadline;
    detail::NotifyHub *retry_hub = nullptr;
    detail::ChannelBacking *retry_backing = nullptr;

    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
        if (!w->active || w->pending_delete) continue;
        if (!retry_hub) {
          detail::NotifyHub *hub = w->notify_hub;
          if (hub && hub->NeedLazyRetry()) {
            retry_hub = hub;
            retry_backing = w->backing;
            detail::RetainChannelBacking(retry_backing);
          }
        }
        if (w->deadline_ns > 0u && w->on_timeout.valid()) {
          if (!has_deadline || w->next_deadline_ns < next_wake_ns) {
            next_wake_ns = w->next_deadline_ns;
            has_deadline = true;
          }
        }
      }
      for (TimerEntry *t = timers_head_; t != nullptr; t = t->next) {
        if (!t->active || t->pending_delete) continue;
        if (!has_deadline || t->next_fire_ns < next_wake_ns) {
          next_wake_ns = t->next_fire_ns;
          has_deadline = true;
        }
      }
    }

    if (retry_hub) {
      const umx_err retry_rc =
          retry_hub->StartDispatcher(nullptr, /*wait_if_starting=*/false);
      detail::ReleaseChannelBacking(retry_backing);
      if (retry_rc != UMX_OK) {
        return retry_rc;
      }
      continue;
    }

    if (has_deadline && next_wake_ns <= now) {
      // An internal timer or watchdog already hit while scanning -> dispatch immediately!
      continue;
    }

    if (has_deadline) {
      uint64_t diff = next_wake_ns - now;
      if (pal::HasClockHook() && diff > 1000000ULL) {
        diff = 1000000ULL;
      }
      if (diff > static_cast<uint64_t>(INT64_MAX)) {
        diff = static_cast<uint64_t>(INT64_MAX);
      }
      (void)wake_ev_.WaitForNs(diff);
    } else if (pal::HasClockHook()) {
      (void)wake_ev_.WaitForNs(1000000ULL);
    } else {
      wake_ev_.Wait();
    }
    // Loop around to check stop_requested_, dispatch newly arrived data, or
    // handle expired timers/outer timeout cleanly.
  }
}

umx_err EventLoop::Run() noexcept {
  for (;;) {
    const umx_err rc = RunOnce(-1, nullptr);
    if (rc == UMX_ERR_CANCELED) {
      return UMX_OK;
    }
    if (rc != UMX_OK && rc != UMX_ERR_TIMEOUT) {
      return rc;
    }
  }
}

void EventLoop::Stop() noexcept {
  stop_requested_.store(true, std::memory_order_seq_cst);
  SignalWakeup();
}

void EventLoop::ResetStop() noexcept {
  stop_requested_.store(false, std::memory_order_seq_cst);
}

}  // namespace umx
