#include <umx/event_loop.h>

#include <new>
#include <string.h>

#include <umx/detail/dispatcher.h>
#include <umx/waker.h>

namespace umx {

namespace {

uint64_t AddSatU64(uint64_t a, uint64_t b) noexcept {
  return (UINT64_MAX - a < b) ? UINT64_MAX : (a + b);
}

const char *ExtractGroupKey(const char *prefix, const char *topic) noexcept {
  if (!topic) return "";
  if (!prefix || prefix[0] == '\0' ||
      (prefix[0] == '/' && prefix[1] == '\0')) {
    return (topic[0] == '/') ? (topic + 1) : topic;
  }
  size_t plen = ::strlen(prefix);
  while (plen > 1u && prefix[plen - 1u] == '/') {
    --plen;
  }
  if (::strncmp(topic, prefix, plen) == 0) {
    if (topic[plen] == '/') {
      return topic + plen + 1u;
    }
    if (topic[plen] == '\0') {
      return "";
    }
  }
  return topic;
}

}  // namespace

struct EventLoop::WatcherEntry {
  uint32_t id{0u};
  detail::WaitChannelItem wait_item{};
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
  bool internal_silent{false};
  TimerEntry *next{nullptr};
};

struct EventLoop::GroupMember {
  char topic[kMaxTopicLength + 1u]{};
  EventHandle watcher_handle{};
  void *owned_sub{nullptr};
  void (*destroy_sub)(void *){nullptr};
  GroupMember *next{nullptr};
};

struct EventLoop::GroupEntry {
  uint32_t id{0u};
  Node *node{nullptr};
  char prefix[kMaxTopicLength + 1u]{};
  EventHandle scan_timer_handle{};
  detail::GroupAttachCb attach_cb{};
  void *user_cb_ptr{nullptr};
  void (*destroy_user_cb)(void *){nullptr};
  GroupMember *members_head{nullptr};
  std::atomic<bool> pending_delete{false};
  bool discovered_any_last_scan{false};
  GroupEntry *next{nullptr};
};

EventLoop::EventLoop() noexcept = default;

EventLoop::~EventLoop() noexcept {
  stop_requested_.store(true, std::memory_order_release);
  wake_ev_.Signal();

  // First unregister all watchers while hot headers kept alive by group-owned
  // subscribers are still guaranteed valid (prevents UAF on hot_ in DirectSlot).
  for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
    if (w->registered) {
      if (w->notify_hub) {
        w->notify_hub->UnregisterWatcher(&w->notify_node);
      }
      w->registered = false;
    }
  }

  // Destroy groups so member subscribers & shared user callbacks are freed
  // before deleting watcher/timer lists.
  GroupEntry *g = groups_head_;
  groups_head_ = nullptr;
  while (g) {
    GroupEntry *nxt = g->next;
    DestroyGroup(g, /*already_removed_children=*/true);
    g = nxt;
  }

  WatcherEntry *w = watchers_head_;
  watchers_head_ = nullptr;
  while (w) {
    WatcherEntry *nxt = w->next;
    pal::Delete(w);
    w = nxt;
  }
  TimerEntry *t = timers_head_;
  timers_head_ = nullptr;
  while (t) {
    TimerEntry *nxt = t->next;
    pal::Delete(t);
    t = nxt;
  }
}

void EventLoop::SetMaxDrainPerTick(uint32_t max_drain) noexcept {
  pal::LockGuard<pal::Mutex> lk(mu_);
  max_drain_per_tick_ = (max_drain == 0u) ? 1u : max_drain;
}

void EventLoop::SignalWakeup() noexcept {
  wake_ev_.Signal();
}

EventHandle EventLoop::AddWatcher(
    const detail::WaitChannelItem &item, detail::Callback<int()> &&dispatch,
    uint64_t deadline_ns, detail::Callback<void()> &&on_timeout) noexcept {
  if (!item.hot || !item.pred || !dispatch.valid()) {
    return EventHandle{};
  }
  detail::NotifyHub *hub = detail::ResolveHubForHot(item.hot);
  if (!hub) {
    return EventHandle{};
  }

  auto *entry = pal::New<WatcherEntry>();
  if (!entry) {
    return EventHandle{};
  }
  entry->wait_item = item;
  entry->notify_hub = hub;
  entry->dispatch = static_cast<detail::Callback<int()> &&>(dispatch);
  entry->deadline_ns = deadline_ns;
  entry->on_timeout = static_cast<detail::Callback<void()> &&>(on_timeout);
  if (deadline_ns > 0u) {
    entry->next_deadline_ns = AddSatU64(pal::MonotonicTimeNs(), deadline_ns);
  }

  const umx_err reg_rc = hub->RegisterWatcher(
      item.hot, &entry->notify_node, MakeDirectWakeEventWaker(&wake_ev_),
      /*wake_on_add=*/true);
  if (reg_rc != UMX_OK) {
    pal::Delete(entry);
    return EventHandle{};
  }
  entry->registered = true;

  uint32_t assigned_id = 0u;
  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    assigned_id = next_handle_id_++;
    if (next_handle_id_ == 0u) next_handle_id_ = 1u;
    entry->id = assigned_id;

    // Append to tail to preserve deterministic registration order.
    WatcherEntry **tail = &watchers_head_;
    while (*tail != nullptr) {
      tail = &((*tail)->next);
    }
    *tail = entry;
    ++watcher_count_;
    SignalWakeup();
  }
  return EventHandle{assigned_id};
}

EventHandle EventLoop::AddTimer(uint64_t period_ns,
                                detail::Callback<void()> &&on_tick) noexcept {
  if (period_ns == 0u || !on_tick.valid()) {
    return EventHandle{};
  }

  auto *entry = pal::New<TimerEntry>();
  if (!entry) {
    return EventHandle{};
  }
  entry->period_ns = period_ns;
  entry->next_fire_ns = AddSatU64(pal::MonotonicTimeNs(), period_ns);
  entry->on_tick = static_cast<detail::Callback<void()> &&>(on_tick);

  uint32_t assigned_id = 0u;
  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    assigned_id = next_handle_id_++;
    if (next_handle_id_ == 0u) next_handle_id_ = 1u;
    entry->id = assigned_id;

    TimerEntry **tail = &timers_head_;
    while (*tail != nullptr) {
      tail = &((*tail)->next);
    }
    *tail = entry;
    SignalWakeup();
  }
  return EventHandle{assigned_id};
}

void EventLoop::UnlinkWatcherLocked(WatcherEntry *target) noexcept {
  WatcherEntry **pp = &watchers_head_;
  while (*pp != nullptr) {
    if (*pp == target) {
      *pp = target->next;
      target->next = nullptr;
      if (watcher_count_ > 0u) {
        --watcher_count_;
      }
      return;
    }
    pp = &((*pp)->next);
  }
}

void EventLoop::UnlinkTimerLocked(TimerEntry *target) noexcept {
  TimerEntry **pp = &timers_head_;
  while (*pp != nullptr) {
    if (*pp == target) {
      *pp = target->next;
      target->next = nullptr;
      return;
    }
    pp = &((*pp)->next);
  }
}

void EventLoop::UnlinkGroupLocked(GroupEntry *target) noexcept {
  GroupEntry **pp = &groups_head_;
  while (*pp != nullptr) {
    if (*pp == target) {
      *pp = target->next;
      target->next = nullptr;
      return;
    }
    pp = &((*pp)->next);
  }
}

void EventLoop::ScanGroup(GroupEntry *group) noexcept {
  if (!group || !group->node ||
      group->pending_delete.load(std::memory_order_acquire)) {
    return;
  }
  group->discovered_any_last_scan = false;

  struct ScanCtx {
    EventLoop *loop;
    GroupEntry *group;
    bool attached_any;
  } ctx{this, group, false};

  (void)group->node->ListTopics(
      group->prefix,
      [](const TopicInfo *info, void *raw) -> bool {
        auto *sc = static_cast<ScanCtx *>(raw);
        if (!info || sc->group->pending_delete.load(std::memory_order_acquire)) {
          return false;
        }

        for (GroupMember *m = sc->group->members_head; m != nullptr;
             m = m->next) {
          if (::strcmp(m->topic, info->topic) == 0) {
            return true;  // Already attached.
          }
        }

        auto *mem = pal::New<GroupMember>();
        if (!mem) return false;
        const size_t tlen = ::strlen(info->topic);
        const size_t copy_len =
            tlen > kMaxTopicLength ? kMaxTopicLength : tlen;
        ::memcpy(mem->topic, info->topic, copy_len);
        mem->topic[copy_len] = '\0';

        const char *key = ExtractGroupKey(sc->group->prefix, mem->topic);
        detail::GroupMemberAttach attach{};
        if (!sc->group->attach_cb(*info, mem->topic, key, &attach) ||
            !attach.owned_sub || !attach.destroy_sub ||
            !attach.dispatch.valid()) {
          if (attach.owned_sub && attach.destroy_sub) {
            attach.destroy_sub(attach.owned_sub);
          }
          pal::Delete(mem);
          return true;
        }

        const EventHandle wh = sc->loop->AddWatcher(
            attach.wait_item, std::move(attach.dispatch), 0u,
            detail::Callback<void()>{});
        if (!wh.valid()) {
          attach.destroy_sub(attach.owned_sub);
          pal::Delete(mem);
          return false;  // Watcher table full.
        }

        mem->watcher_handle = wh;
        mem->owned_sub = attach.owned_sub;
        mem->destroy_sub = attach.destroy_sub;
        mem->next = sc->group->members_head;
        sc->group->members_head = mem;
        sc->attached_any = true;
        return true;
      },
      &ctx);

  group->discovered_any_last_scan = ctx.attached_any;
}

void EventLoop::DestroyGroup(GroupEntry *group,
                             bool already_removed_children) noexcept {
  if (!group) return;
  if (!already_removed_children && group->scan_timer_handle.valid()) {
    (void)Remove(group->scan_timer_handle);
    group->scan_timer_handle = EventHandle{};
  }
  GroupMember *m = group->members_head;
  group->members_head = nullptr;
  while (m) {
    GroupMember *nxt = m->next;
    if (!already_removed_children && m->watcher_handle.valid()) {
      (void)Remove(m->watcher_handle);
    }
    if (m->owned_sub && m->destroy_sub) {
      m->destroy_sub(m->owned_sub);
    }
    pal::Delete(m);
    m = nxt;
  }
  if (group->user_cb_ptr && group->destroy_user_cb) {
    group->destroy_user_cb(group->user_cb_ptr);
    group->user_cb_ptr = nullptr;
  }
  pal::Delete(group);
}

void EventLoop::CleanupPendingGroups() noexcept {
  for (;;) {
    GroupEntry *target = nullptr;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      for (GroupEntry *g = groups_head_; g != nullptr; g = g->next) {
        if (g->pending_delete.load(std::memory_order_acquire)) {
          UnlinkGroupLocked(g);
          target = g;
          break;
        }
      }
    }
    if (!target) break;
    // Children were already marked removed when Remove(group_handle) ran on the
    // loop thread, and all callbacks have returned before CleanupPendingGroups().
    DestroyGroup(target, /*already_removed_children=*/true);
  }
}

EventHandle EventLoop::AddGroup(Node *node, const char *prefix,
                                uint64_t poll_interval_ns,
                                detail::GroupAttachCb &&attach_cb,
                                void *user_cb_ptr,
                                void (*destroy_user_cb)(void *)) noexcept {
  if (!node || !prefix || !attach_cb.valid()) {
    if (user_cb_ptr && destroy_user_cb) destroy_user_cb(user_cb_ptr);
    return EventHandle{};
  }
  const size_t plen = ::strlen(prefix);
  if (plen > kMaxTopicLength) {
    if (user_cb_ptr && destroy_user_cb) destroy_user_cb(user_cb_ptr);
    return EventHandle{};
  }

  auto *group = pal::New<GroupEntry>();
  if (!group) {
    if (user_cb_ptr && destroy_user_cb) destroy_user_cb(user_cb_ptr);
    return EventHandle{};
  }
  group->node = node;
  ::memcpy(group->prefix, prefix, plen + 1u);
  group->attach_cb = static_cast<detail::GroupAttachCb &&>(attach_cb);
  group->user_cb_ptr = user_cb_ptr;
  group->destroy_user_cb = destroy_user_cb;

  uint32_t assigned_id = 0u;
  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    assigned_id = next_handle_id_++;
    if (next_handle_id_ == 0u) next_handle_id_ = 1u;
    group->id = assigned_id;
  }

  // Immediate initial discovery so already-active members attach with 0 ms delay.
  ScanGroup(group);

  // Register silent periodic rescan timer if requested.
  if (poll_interval_ns > 0u) {
    auto *timer = pal::New<TimerEntry>();
    if (!timer) {
      DestroyGroup(group, /*already_removed_children=*/false);
      return EventHandle{};
    }
    timer->period_ns = poll_interval_ns;
    timer->next_fire_ns = AddSatU64(pal::MonotonicTimeNs(), poll_interval_ns);
    timer->internal_silent = true;
    EventLoop *self = this;
    timer->on_tick = detail::Callback<void()>([self, group]() {
      self->ScanGroup(group);
    });

    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      const uint32_t tid = next_handle_id_++;
      if (next_handle_id_ == 0u) next_handle_id_ = 1u;
      timer->id = tid;
      TimerEntry **tail = &timers_head_;
      while (*tail != nullptr) {
        tail = &((*tail)->next);
      }
      *tail = timer;
      group->scan_timer_handle = EventHandle{tid};
    }
  }

  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    GroupEntry **tail = &groups_head_;
    while (*tail != nullptr) {
      tail = &((*tail)->next);
    }
    *tail = group;
    SignalWakeup();
  }
  return EventHandle{assigned_id};
}

bool EventLoop::Remove(EventHandle handle) noexcept {
  if (!handle.valid()) {
    return false;
  }

  WatcherEntry *w_to_delete = nullptr;
  TimerEntry *t_to_delete = nullptr;
  GroupEntry *g_ext_to_delete = nullptr;
  GroupEntry *g_loop_to_deactivate = nullptr;

  {
    pal::UniqueLock<pal::Mutex> lk(mu_);
    const uint64_t self_tid = pal::CurrentThreadId();
    const bool on_loop_thread =
        (loop_thread_id_ != 0u && loop_thread_id_ == self_tid);

    // Search watchers first.
    for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
      if (w->id == handle.id && !w->pending_delete) {
        w->active = false;
        w->pending_delete = true;
        if (on_loop_thread) {
          if (!w->in_dispatch) {
            UnlinkWatcherLocked(w);
            w_to_delete = w;
          }
          // If in_dispatch on loop thread, DispatchWatchers deletes on return.
        } else {
          w->external_removing = true;
          SignalWakeup();
          while (w->in_dispatch) {
            SignalWakeup();
            cv_.Wait(mu_);
          }
          UnlinkWatcherLocked(w);
          w_to_delete = w;
        }
        break;
      }
    }

    if (!w_to_delete) {
      // Search timers.
      for (TimerEntry *t = timers_head_; t != nullptr; t = t->next) {
        if (t->id == handle.id && !t->pending_delete) {
          t->active = false;
          t->pending_delete = true;
          if (on_loop_thread) {
            if (!t->in_dispatch) {
              UnlinkTimerLocked(t);
              t_to_delete = t;
            }
          } else {
            t->external_removing = true;
            SignalWakeup();
            while (t->in_dispatch) {
              cv_.Wait(mu_);
            }
            UnlinkTimerLocked(t);
            t_to_delete = t;
          }
          break;
        }
      }
    }

    if (!w_to_delete && !t_to_delete) {
      // Search dynamic groups.
      for (GroupEntry *g = groups_head_; g != nullptr; g = g->next) {
        if (g->id == handle.id &&
            !g->pending_delete.load(std::memory_order_acquire)) {
          g->pending_delete.store(true, std::memory_order_release);
          if (on_loop_thread) {
            g_loop_to_deactivate = g;
          } else {
            UnlinkGroupLocked(g);
            g_ext_to_delete = g;
          }
          break;
        }
      }
    }
  }

  if (w_to_delete) {
    if (w_to_delete->registered) {
      if (w_to_delete->notify_hub) {
        w_to_delete->notify_hub->UnregisterWatcher(&w_to_delete->notify_node);
      }
      w_to_delete->registered = false;
    }
    pal::Delete(w_to_delete);
    return true;
  }
  if (t_to_delete) {
    pal::Delete(t_to_delete);
    return true;
  }
  if (g_ext_to_delete) {
    DestroyGroup(g_ext_to_delete, /*already_removed_children=*/false);
    return true;
  }
  if (g_loop_to_deactivate) {
    // Running on the loop thread (likely inside a member callback): deactivate
    // scan timer and all member watchers immediately; CleanupPendingGroups()
    // frees member subscribers and user callback right after dispatch finishes.
    if (g_loop_to_deactivate->scan_timer_handle.valid()) {
      (void)Remove(g_loop_to_deactivate->scan_timer_handle);
      g_loop_to_deactivate->scan_timer_handle = EventHandle{};
    }
    for (GroupMember *m = g_loop_to_deactivate->members_head; m != nullptr;
         m = m->next) {
      if (m->watcher_handle.valid()) {
        (void)Remove(m->watcher_handle);
        m->watcher_handle = EventHandle{};
      }
    }
    return true;
  }

  // Check if we marked a currently-dispatching entry on the loop thread.
  {
    pal::LockGuard<pal::Mutex> lk(mu_);
    for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
      if (w->id == handle.id && w->pending_delete && !w->external_removing) {
        return true;
      }
    }
    for (TimerEntry *t = timers_head_; t != nullptr; t = t->next) {
      if (t->id == handle.id && t->pending_delete && !t->external_removing) {
        return true;
      }
    }
  }
  return false;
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
    if (!target) {
      break;
    }

    size_t local_drained = 0u;
    for (uint32_t i = 0u; i < max_drain; ++i) {
      if (stop_requested_.load(std::memory_order_acquire)) {
        break;
      }
      // Re-check active before draining another burst sample if removed in cb.
      {
        pal::LockGuard<pal::Mutex> lk(mu_);
        if (!target->active || target->pending_delete) {
          break;
        }
      }
      const int rc = target->dispatch();
      if (rc == 0) {
        break;
      }
      ++local_drained;
      if (rc == 2) {
        break;
      }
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
      target->in_dispatch = false;
      if (target->pending_delete) {
        if (target->external_removing) {
          cv_.NotifyAll();
        } else {
          UnlinkWatcherLocked(target);
          deferred_delete = target;
        }
      }
    }
    if (deferred_delete) {
      if (deferred_delete->registered) {
        if (deferred_delete->notify_hub) {
          deferred_delete->notify_hub->UnregisterWatcher(
              &deferred_delete->notify_node);
        }
        deferred_delete->registered = false;
      }
      pal::Delete(deferred_delete);
    }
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
    if (!target) {
      break;
    }

    // Phase-aligned next fire timestamp (O(1) skip if overloaded, zero drift).
    const uint64_t overdue = now - target->next_fire_ns;
    const uint64_t periods = (overdue / target->period_ns) + 1u;
    const uint64_t step = (periods > UINT64_MAX / target->period_ns)
                              ? UINT64_MAX
                              : (periods * target->period_ns);
    target->next_fire_ns = AddSatU64(target->next_fire_ns, step);

    target->on_tick();
    if (!target->internal_silent) {
      ++dispatched;
    }

    TimerEntry *deferred_delete = nullptr;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      target->in_dispatch = false;
      if (target->pending_delete) {
        if (target->external_removing) {
          cv_.NotifyAll();
        } else {
          UnlinkTimerLocked(target);
          deferred_delete = target;
        }
      }
    }
    if (deferred_delete) {
      pal::Delete(deferred_delete);
    }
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

    // If an internal group rescan timer just attached newly discovered members,
    // immediately check them once so buffered/TransientLocal data dispatches now.
    bool any_new_group_members = false;
    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      for (GroupEntry *g = groups_head_; g != nullptr; g = g->next) {
        if (g->discovered_any_last_scan) {
          g->discovered_any_last_scan = false;
          any_new_group_members = true;
        }
      }
      if (any_new_group_members) {
        round_epoch = ++dispatch_epoch_;
        if (round_epoch == 0u) {
          round_epoch = ++dispatch_epoch_;
        }
      }
    }
    if (any_new_group_members) {
      dispatched += DispatchWatchers(round_epoch);
    }

    CleanupPendingGroups();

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

    {
      pal::LockGuard<pal::Mutex> lk(mu_);
      for (WatcherEntry *w = watchers_head_; w != nullptr; w = w->next) {
        if (!w->active || w->pending_delete) continue;
        if (!retry_hub) {
          detail::NotifyHub *hub = detail::ResolveHubForHot(w->wait_item.hot);
          if (hub && hub->NeedLazyRetry()) {
            retry_hub = hub;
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

// ============================================================================
// AsyncDispatcher
// ============================================================================

void AsyncDispatcher::WorkerEntry(void *ctx) noexcept {
  auto *self = static_cast<AsyncDispatcher *>(ctx);
  (void)self->loop_.Run();
  self->running_.store(false, std::memory_order_release);
}

umx_err AsyncDispatcher::Start(const AsyncDispatcherOptions &opts) noexcept {
  pal::LockGuard<pal::Mutex> lk(state_mu_);
  if (thread_.joinable()) {
    return UMX_ERR_BUSY;
  }
  loop_.ResetStop();
  running_.store(true, std::memory_order_release);

  pal::ThreadOptions topts{};
  topts.stack_bytes = opts.stack_bytes;
  topts.stack_buf = opts.stack_buf;
  topts.priority = opts.priority;
  topts.name = opts.name;
  if (!thread_.Start(&AsyncDispatcher::WorkerEntry, this, topts)) {
    running_.store(false, std::memory_order_release);
    return UMX_ERR_NO_MEM;
  }
  return UMX_OK;
}

void AsyncDispatcher::Stop() noexcept {
  pal::LockGuard<pal::Mutex> lk(state_mu_);
  loop_.Stop();
  if (thread_.joinable()) {
    thread_.Join();
  }
  running_.store(false, std::memory_order_release);
}

}  // namespace umx
