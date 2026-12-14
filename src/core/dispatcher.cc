#include "core/dispatcher.h"

#include <new>
#include <stdlib.h>
#include <string.h>

#if defined(__linux__)
#include <unistd.h>
#endif

#if !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
#include <semaphore.h>
#endif

#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
#include "cmsis_os2.h"
#elif defined(__ZEPHYR__)
#include <zephyr/kernel.h>
#endif

namespace umx {
namespace detail {

namespace {

#if UMX_SINGLE_CORE_MCU
constexpr uint32_t kMaxNotifyHubs = 16u;
#else
constexpr uint32_t kMaxNotifyHubs = 256u;
#endif

std::atomic<NotifyHub *> g_hubs[kMaxNotifyHubs]{};
std::atomic<uint32_t> g_hub_claimed[kMaxNotifyHubs]{};
std::atomic<uint32_t> g_disp_start_fail_count{0u};

static_assert(sizeof(std::atomic<NotifyHub *>) == sizeof(void *),
              "atomic<NotifyHub*> must be pointer-sized");

struct DefaultHubStorage {
  std::atomic<uint32_t> init_state{0u};  // 0=uninit, 1=initing, 2=ready, 3=destroyed
  alignas(NotifyHub) uint8_t raw[sizeof(NotifyHub)];
};

DefaultHubStorage g_default_hub;

static constexpr NotifyRuntimeOps kNotifyRuntimeOps{
    &NotifyHotHeader,
    &UnbindHotHeader,
    &ReleaseDomainNotifyHub,
};

#if !UMX_SINGLE_CORE_MCU
void AtExitShutdownDefaultHub() noexcept {
  uint32_t expected = 2u;
  if (!g_default_hub.init_state.compare_exchange_strong(
          expected, 3u, std::memory_order_acq_rel, std::memory_order_acquire)) {
    return;
  }
  g_hubs[0].store(nullptr, std::memory_order_seq_cst);
  auto *h = reinterpret_cast<NotifyHub *>(g_default_hub.raw);
  h->Shutdown();
  h->~NotifyHub();
}
#endif

bool AtomicDecIfPositive(std::atomic<uint32_t> &v) noexcept {
  uint32_t cur = v.load(std::memory_order_acquire);
  while (cur != 0u) {
    if (v.compare_exchange_weak(cur, cur - 1u, std::memory_order_acq_rel,
                                std::memory_order_acquire)) {
      return true;
    }
  }
  return false;
}

inline WatcherNode *WakerNodePtr(uint8_t *storage) noexcept {
  return std::launder(reinterpret_cast<WatcherNode *>(storage));
}

inline const WatcherNode *WakerNodePtr(const uint8_t *storage) noexcept {
  return std::launder(reinterpret_cast<const WatcherNode *>(storage));
}

}  // namespace

void SetDispatcherStartFailCountForTest(uint32_t fail_count) noexcept {
  g_disp_start_fail_count.store(fail_count, std::memory_order_seq_cst);
}

uint32_t GetDispatcherStartFailCountForTest() noexcept {
  return g_disp_start_fail_count.load(std::memory_order_acquire);
}

NotifyHub *DefaultNotifyHub() noexcept {
  const uint32_t st = g_default_hub.init_state.load(std::memory_order_acquire);
  if (UMX_LIKELY(st == 2u)) {
    return g_hubs[0].load(std::memory_order_acquire);
  }
  if (st == 3u) {
    return nullptr;
  }
  uint32_t expected = 0u;
  if (g_default_hub.init_state.compare_exchange_strong(
          expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
    auto *h = ::new (static_cast<void *>(g_default_hub.raw)) NotifyHub(0u);
    g_hubs[0].store(h, std::memory_order_release);
    g_notify_ops.store(&kNotifyRuntimeOps, std::memory_order_release);
#if !UMX_SINGLE_CORE_MCU
    (void)::atexit(&AtExitShutdownDefaultHub);
#endif
    g_default_hub.init_state.store(2u, std::memory_order_release);
    return h;
  }
  for (;;) {
    const uint32_t cur =
        g_default_hub.init_state.load(std::memory_order_acquire);
    if (cur == 2u) {
      return g_hubs[0].load(std::memory_order_acquire);
    }
    if (cur == 3u) {
      return nullptr;
    }
    pal::PauseOrYield();
  }
}

NotifyHub *ResolveHubForHot(const ChannelHotHeader *hot) noexcept {
  if (!hot) {
    return nullptr;
  }
  const uint32_t packed = hot->notify_topic_id.load(std::memory_order_acquire);
  const uint32_t hub_id = ChannelHotHeader::UnpackHubId(packed);
  if (hub_id == 0u) {
    return DefaultNotifyHub();
  }
  if (hub_id >= kMaxNotifyHubs) {
    return nullptr;
  }
  return g_hubs[hub_id].load(std::memory_order_acquire);
}

NotifyHub *EnsureDomainNotifyHub(DomainContext *domain) noexcept {
  if (!domain) {
    return DefaultNotifyHub();
  }
  NotifyHub *existing = domain->notify_hub.load(std::memory_order_acquire);
  if (UMX_LIKELY(existing != nullptr)) {
    return existing;
  }

  pal::LockGuard<pal::Mutex> lk(RegistryMutex());
  existing = domain->notify_hub.load(std::memory_order_acquire);
  if (existing != nullptr) {
    return existing;
  }

  g_notify_ops.store(&kNotifyRuntimeOps, std::memory_order_release);

  if (domain->is_default_domain) {
    NotifyHub *def = DefaultNotifyHub();
    if (!def) {
      return nullptr;
    }
    (void)def->Configure(domain->dispatcher_opts, domain->dispatcher_mode, 0u);
    domain->hub_id.store(0u, std::memory_order_release);
    domain->owns_hub = false;
    domain->notify_hub.store(def, std::memory_order_release);
    return def;
  }

  uint32_t dyn_hub_id = 0u;
  auto *hub = pal::New<NotifyHub>(0u);
  if (hub && RegisterDynamicHub(hub, &dyn_hub_id)) {
    const umx_err cfg_rc = hub->Configure(
        domain->dispatcher_opts, domain->dispatcher_mode,
        MpscEventRing::kDefaultCapacity);
    if (cfg_rc != UMX_OK) {
      hub->Shutdown();
      pal::Delete(hub);
      return nullptr;
    }
    domain->hub_id.store(dyn_hub_id, std::memory_order_release);
    domain->owns_hub = true;
    domain->notify_hub.store(hub, std::memory_order_release);
    return hub;
  }

  if (hub) {
    pal::Delete(hub);
  }
  NotifyHub *fallback = DefaultNotifyHub();
  domain->hub_id.store(0u, std::memory_order_release);
  domain->owns_hub = false;
  domain->notify_hub.store(fallback, std::memory_order_release);
  return fallback;
}

void ReleaseDomainNotifyHub(DomainContext *domain) noexcept {
  if (!domain) {
    return;
  }
  NotifyHub *hub = domain->notify_hub.load(std::memory_order_acquire);
  if (!hub) {
    return;
  }
  if (domain->owns_hub) {
    domain->notify_hub.store(nullptr, std::memory_order_release);
    hub->Shutdown();
    pal::Delete(hub);
  } else if (domain->is_default_domain) {
    domain->notify_hub.store(nullptr, std::memory_order_release);
    if (g_default_hub.init_state.load(std::memory_order_acquire) == 2u) {
      hub->ResetForReuse();
    }
  }
}

bool RegisterDynamicHub(NotifyHub *hub, uint32_t *out_hub_id) noexcept {
  if (!hub || !out_hub_id) {
    return false;
  }
  for (uint32_t i = 1u; i < kMaxNotifyHubs; ++i) {
    uint32_t expected = 0u;
    if (g_hub_claimed[i].compare_exchange_strong(expected, 1u,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_relaxed)) {
      hub->SetHubId(i);
      *out_hub_id = i;
      g_hubs[i].store(hub, std::memory_order_release);
      return true;
    }
  }
  return false;
}

void UnregisterDynamicHub(uint32_t hub_id) noexcept {
  if (hub_id > 0u && hub_id < kMaxNotifyHubs) {
    g_hubs[hub_id].store(nullptr, std::memory_order_seq_cst);
    g_hub_claimed[hub_id].store(0u, std::memory_order_release);
  }
}

// ============================================================================
// NotifyHub Implementation
// ============================================================================

NotifyHub::NotifyHub(uint32_t hub_id) noexcept : hub_id_(hub_id) {
  for (uint32_t i = 0u; i < kMaxChunks; ++i) {
    chunks_[i].store(nullptr, std::memory_order_relaxed);
  }
  default_opts_.stack_bytes = 0u;
  default_opts_.stack_buf = nullptr;
  default_opts_.priority = UMX_DISPATCHER_PRIORITY_DEFAULT;
  default_opts_.name = nullptr;
}

NotifyHub::~NotifyHub() noexcept { Shutdown(); }

umx_err NotifyHub::Configure(const DispatcherOptions &opts, DispatcherMode mode,
                             uint32_t event_ring_cap) noexcept {
  if (mode != DispatcherMode::kLazy &&
      mode != DispatcherMode::kExplicitOnly &&
      mode != DispatcherMode::kExternal) {
    return UMX_ERR_INVALID;
  }
  default_opts_ = opts;
  mode_ = mode;
  if (event_ring_cap > 0u) {
    if (!event_ring_.Init(event_ring_cap)) {
      return UMX_ERR_NO_MEM;
    }
  }
  return UMX_OK;
}

NotifyHub::TopicNotifySlot *NotifyHub::GetSlot(
    uint32_t topic_id) const noexcept {
  if (topic_id == 0u) {
    return nullptr;
  }
  const uint32_t idx = topic_id - 1u;
#if UMX_NOTIFY_INLINE_SLOTS > 0
  if (idx < kInlineSlots) {
    return const_cast<TopicNotifySlot *>(&inline_slots_[idx]);
  }
#endif
  const uint32_t dyn_idx = idx - kInlineSlots;
  const uint32_t chunk_idx = dyn_idx / kDynamicChunkSlots;
  const uint32_t offset = dyn_idx % kDynamicChunkSlots;
  if (chunk_idx >= kMaxChunks) {
    return nullptr;
  }
  TopicNotifySlot *chunk = chunks_[chunk_idx].load(std::memory_order_acquire);
  if (!chunk) {
    return nullptr;
  }
  return &chunk[offset];
}

uint32_t NotifyHub::BindTopicSlotLocked(ChannelHotHeader *hot) noexcept {
  const uint32_t packed = hot->notify_topic_id.load(std::memory_order_acquire);
  const uint32_t existing_tid = ChannelHotHeader::UnpackTopicId(packed);
  if (existing_tid != 0u &&
      ChannelHotHeader::UnpackHubId(packed) == hub_id_) {
    TopicNotifySlot *s = GetSlot(existing_tid);
    if (s && s->IsInUse() && s->hot.load(std::memory_order_acquire) == hot) {
      return existing_tid;
    }
  }

  const uint32_t cur_alloc = allocated_slots_.load(std::memory_order_relaxed);
  for (uint32_t idx = 0u; idx < cur_alloc; ++idx) {
    TopicNotifySlot *s = GetSlot(idx + 1u);
    if (s && s->direct_state.load(std::memory_order_acquire) == 0u &&
        s->ref_watchers.load(std::memory_order_acquire) == 0u) {
      s->watchers_head = nullptr;
      s->dispatch_epoch.store(0u, std::memory_order_relaxed);
      s->direct_target = nullptr;
      s->direct_extra = 0u;
      s->hot.store(hot, std::memory_order_release);
      s->direct_state.store(TopicNotifySlot::kSlotInUse,
                            std::memory_order_release);
      const uint32_t tid = idx + 1u;
      hot->notify_topic_id.store(ChannelHotHeader::PackNotifyId(hub_id_, tid),
                                 std::memory_order_release);
      return tid;
    }
  }

  const uint32_t next_chunk = (cur_alloc - kInlineSlots) / kDynamicChunkSlots;
  if (next_chunk >= kMaxChunks) {
    return 0u;
  }
  void *mem = pal::AllocAligned(
      static_cast<size_t>(kDynamicChunkSlots) * sizeof(TopicNotifySlot),
      alignof(TopicNotifySlot));
  if (!mem) {
    return 0u;
  }
  auto *chunk = static_cast<TopicNotifySlot *>(mem);
  for (uint32_t i = 0u; i < kDynamicChunkSlots; ++i) {
    ::new (&chunk[i]) TopicNotifySlot{};
  }
  chunks_[next_chunk].store(chunk, std::memory_order_release);
  const uint32_t tid = cur_alloc + 1u;

  chunk[0].watchers_head = nullptr;
  chunk[0].dispatch_epoch.store(0u, std::memory_order_relaxed);
  chunk[0].direct_target = nullptr;
  chunk[0].direct_extra = 0u;
  chunk[0].hot.store(hot, std::memory_order_release);
  chunk[0].direct_state.store(TopicNotifySlot::kSlotInUse,
                               std::memory_order_release);
  allocated_slots_.store(cur_alloc + kDynamicChunkSlots,
                         std::memory_order_release);
  hot->notify_topic_id.store(ChannelHotHeader::PackNotifyId(hub_id_, tid),
                             std::memory_order_release);
  return tid;
}

void NotifyHub::UnbindTopicSlot(ChannelHotHeader *hot) noexcept {
  if (!hot) {
    return;
  }
  const uint32_t packed = hot->notify_topic_id.load(std::memory_order_acquire);
  const uint32_t tid = ChannelHotHeader::UnpackTopicId(packed);
  if (tid == 0u) {
    hot->notify_flags.store(0u, std::memory_order_seq_cst);
    return;
  }

  pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
  hot->notify_flags.store(0u, std::memory_order_seq_cst);
  hot->notify_topic_id.store(ChannelHotHeader::PackNotifyId(hub_id_, 0u),
                             std::memory_order_release);
  TopicNotifySlot *s = GetSlot(tid);
  if (s && s->hot.load(std::memory_order_acquire) == hot) {
    pal::LockGuard<pal::Mutex> dlk(direct_mu_);
    uint32_t st = s->direct_state.load(std::memory_order_acquire);
    if ((st & TopicNotifySlot::kDirectRefMask) != 0u) {
      (void)direct_drain_ev_.TryWait();
      while ((st & TopicNotifySlot::kDirectRefMask) != 0u) {
        const uint32_t refs = st & TopicNotifySlot::kDirectRefMask;
        const uint32_t next = (st & ~TopicNotifySlot::kDirectRefMask) |
                              (refs - 1u) | TopicNotifySlot::kDirectClosing;
        if (s->direct_state.compare_exchange_weak(
                st, next, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
          break;
        }
      }
      while ((s->direct_state.load(std::memory_order_acquire) &
              TopicNotifySlot::kDirectRefMask) != 0u) {
        direct_drain_ev_.Wait();
      }
    }
    s->direct_state.store(0u, std::memory_order_seq_cst);
    s->hot.store(nullptr, std::memory_order_release);
    if (s->ref_watchers.load(std::memory_order_acquire) == 0u) {
      s->watchers_head = nullptr;
    }
    s->direct_target = nullptr;
    s->direct_extra = 0u;
  }
}

bool NotifyHub::IsOnDispatcherThread() const noexcept {
  const uint64_t self = pal::CurrentThreadId();
  const uint32_t lo = disp_tid_lo_.load(std::memory_order_acquire);
  const uint32_t hi = disp_tid_hi_.load(std::memory_order_acquire);
  const uint64_t d_tid =
      (static_cast<uint64_t>(hi) << 32u) | static_cast<uint64_t>(lo);
  return d_tid != 0u && d_tid == self;
}

void NotifyHub::InvokeDirectAdapter(uint8_t kind, void *target,
                                    uint32_t extra) noexcept {
  switch (kind) {
    case kWakerWakeEvent:
      if (target) {
        static_cast<pal::WakeEvent *>(target)->Signal();
      }
      break;
    case kWakerPosixEventfd: {
#if defined(__linux__)
      const uint64_t one = 1u;
      const ssize_t wr = ::write(static_cast<int>(extra), &one, sizeof(one));
      (void)wr;
#else
      (void)extra;
#endif
      break;
    }
    case kWakerPosixSem:
#if !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
      if (target) {
        (void)sem_post(static_cast<sem_t *>(target));
      }
#endif
      break;
    case kWakerRtx5Sem:
#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
      if (target) {
        (void)osSemaphoreRelease(static_cast<osSemaphoreId_t>(target));
      }
#endif
      break;
    case kWakerRtx5Evflags:
#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
      if (target) {
        (void)osEventFlagsSet(static_cast<osEventFlagsId_t>(target), extra);
      }
#endif
      break;
    case kWakerZephyrSem:
#if defined(__ZEPHYR__)
      if (target) {
        k_sem_give(static_cast<struct k_sem *>(target));
      }
#endif
      break;
    case kWakerZephyrPoll:
#if defined(__ZEPHYR__)
      if (target) {
        (void)k_poll_signal_raise(static_cast<struct k_poll_signal *>(target),
                                  static_cast<int>(extra));
      }
#endif
      break;
    default:
      break;
  }
}

void NotifyHub::LinkWatcher(TopicNotifySlot *slot, WatcherNode *node) noexcept {
  if (!slot || !node || node->is_linked()) {
    return;
  }
  node->prev = nullptr;
  node->next = slot->watchers_head;
  if (slot->watchers_head != nullptr) {
    slot->watchers_head->prev = node;
  }
  slot->watchers_head = node;
  node->set_linked(true);
}

void NotifyHub::UnlinkWatcher(TopicNotifySlot *slot,
                              WatcherNode *node) noexcept {
  if (!slot || !node || !node->is_linked()) {
    return;
  }
  if (cur_iter_next_ == node) {
    cur_iter_next_ = node->next;
  }
  if (node->prev != nullptr) {
    node->prev->next = node->next;
  } else if (slot->watchers_head == node) {
    slot->watchers_head = node->next;
  }
  if (node->next != nullptr) {
    node->next->prev = node->prev;
  }
  node->prev = nullptr;
  node->next = nullptr;
  node->set_linked(false);
}

void NotifyHub::ReleaseWatcherRef(TopicNotifySlot *slot) noexcept {
  if (!slot) {
    return;
  }
  const uint32_t prev =
      slot->ref_watchers.fetch_sub(1u, std::memory_order_seq_cst);
  ChannelHotHeader *h = slot->hot.load(std::memory_order_acquire);
  if (prev == 1u && h != nullptr) {
    h->notify_flags.fetch_and(
        ~(ChannelHotHeader::kFlagHasWatchers | ChannelHotHeader::kFlagDirty),
        std::memory_order_seq_cst);
    if (slot->ref_watchers.load(std::memory_order_seq_cst) != 0u) {
      h->notify_flags.fetch_or(ChannelHotHeader::kFlagHasWatchers,
                               std::memory_order_seq_cst);
      const uint32_t next_ep =
          slot->dispatch_epoch.load(std::memory_order_relaxed) + 1u;
      slot->dispatch_epoch.store(next_ep, std::memory_order_release);
    }
  }
}

void NotifyHub::PushPendingAddLocked(WatcherNode *node) noexcept {
  node->prev = pending_add_tail_;
  node->next = nullptr;
  if (pending_add_tail_ != nullptr) {
    pending_add_tail_->next = node;
  } else {
    pending_add_head_ = node;
  }
  pending_add_tail_ = node;
}

WatcherNode *NotifyHub::PopPendingAddLocked() noexcept {
  WatcherNode *n = pending_add_head_;
  if (!n) {
    return nullptr;
  }
  pending_add_head_ = n->next;
  if (pending_add_head_ != nullptr) {
    pending_add_head_->prev = nullptr;
  } else {
    pending_add_tail_ = nullptr;
  }
  n->prev = nullptr;
  n->next = nullptr;
  n->clear_pending_add();
  return n;
}

bool NotifyHub::RemovePendingAddLocked(WatcherNode *target) noexcept {
  if (!target || !target->is_pending_add()) {
    return false;
  }
  if (target->prev != nullptr) {
    target->prev->next = target->next;
  } else if (pending_add_head_ == target) {
    pending_add_head_ = target->next;
  }
  if (target->next != nullptr) {
    target->next->prev = target->prev;
  } else if (pending_add_tail_ == target) {
    pending_add_tail_ = target->prev;
  }
  target->prev = nullptr;
  target->next = nullptr;
  target->clear_pending_add();
  return true;
}

void NotifyHub::PushPendingRemoveLocked(RemoveCmd *cmd) noexcept {
  cmd->next = nullptr;
  if (pending_remove_tail_ != nullptr) {
    pending_remove_tail_->next = cmd;
  } else {
    pending_remove_head_ = cmd;
  }
  pending_remove_tail_ = cmd;
}

NotifyHub::RemoveCmd *NotifyHub::PopPendingRemoveLocked() noexcept {
  RemoveCmd *c = pending_remove_head_;
  if (!c) {
    return nullptr;
  }
  pending_remove_head_ = c->next;
  if (pending_remove_head_ == nullptr) {
    pending_remove_tail_ = nullptr;
  }
  c->next = nullptr;
  return c;
}

void NotifyHub::HandleStartFailureLocked() noexcept {
  while (RemoveCmd *c = PopPendingRemoveLocked()) {
    TopicNotifySlot *slot = GetSlot(c->topic_id);
    WatcherNode *n = c->node;
    pal::WakeEvent *ack = c->ack_ev;
    if (n) {
      if (n->is_pending_add()) {
        RemovePendingAddLocked(n);
      }
      if (n->is_linked() && slot) {
        UnlinkWatcher(slot, n);
      }
      if (n->is_ref_held() && slot) {
        n->clear_ref_held();
        ReleaseWatcherRef(slot);
      }
    }
    if (ack) {
      ack->Signal();
    }
  }

  for (WatcherNode *n = pending_add_head_; n != nullptr; n = n->next) {
    if (n->wake_on_add()) {
      if (n->waker.priv_kind_ == kWakerCallback) {
        if (n->waker.priv_on_ready_) {
          n->waker.priv_on_ready_(n->waker.priv_ctx_,
                                  n->waker.priv_sub_token_);
        }
      } else {
        InvokeDirectAdapter(n->waker.priv_kind_, n->waker.priv_ctx_,
                            n->waker.priv_extra_);
      }
    }
  }
}

umx_err NotifyHub::StartDispatcher(const DispatcherOptions *override_opts,
                                   bool wait_if_starting) noexcept {
  const bool is_explicit = (override_opts != nullptr);
  if (mode_ == DispatcherMode::kExternal) {
    return is_explicit ? UMX_ERR_UNSUPPORTED : UMX_OK;
  }
  if (!is_explicit && mode_ == DispatcherMode::kExplicitOnly &&
      state_.load(std::memory_order_acquire) != kRunning) {
    return UMX_ERR_STATE;
  }

  for (;;) {
    const uint32_t st = state_.load(std::memory_order_acquire);
    if (st == kRunning) {
      return UMX_OK;
    }
    if (st == kStopped) {
      return UMX_ERR_CANCELED;
    }
    if (st == kNone) {
      uint32_t expected = kNone;
      if (state_.compare_exchange_strong(expected, kStarting,
                                         std::memory_order_acq_rel,
                                         std::memory_order_acquire)) {
        {
          pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
          spawning_ = true;
          disp_entered_ = false;
        }

        const DispatcherOptions &use_opts =
            override_opts ? *override_opts : default_opts_;
        pal::ThreadOptions topts{};
        topts.stack_bytes = (use_opts.stack_bytes > 0u)
                                ? use_opts.stack_bytes
                                : UMX_DISPATCHER_STACK_BYTES_DEFAULT;
        topts.stack_buf = use_opts.stack_buf;
        topts.priority = use_opts.priority;
        topts.name = use_opts.name ? use_opts.name : "umx_disp";
        topts.explicit_sched = true;

        bool started_ok = false;
        if (AtomicDecIfPositive(g_disp_start_fail_count)) {
          started_ok = false;
        } else {
          started_ok =
              thread_.Start(&NotifyHub::DispatcherThreadEntry, this, topts);
        }

        if (!started_ok) {
          pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
          spawning_ = false;
          state_.store(kNone, std::memory_order_seq_cst);
          HandleStartFailureLocked();
          start_cv_.NotifyAll();
          return UMX_ERR_NO_MEM;
        }

        {
          pal::UniqueLock<pal::Mutex> lk(ctrl_mu_);
          spawning_ = false;
          if (disp_entered_ &&
              state_.load(std::memory_order_acquire) == kStarting) {
            state_.store(kRunning, std::memory_order_seq_cst);
          }
          start_cv_.NotifyAll();
          if (wait_if_starting) {
            while (state_.load(std::memory_order_acquire) == kStarting &&
                   stop_requested_.load(std::memory_order_acquire) == 0u) {
              dispatcher_wake_.Signal();
              start_cv_.Wait(ctrl_mu_);
            }
          }
        }
        dispatcher_wake_.Signal();
        return UMX_OK;
      }
      continue;
    }

    // st == kStarting: another caller is creating the dispatcher thread.
    if (!wait_if_starting) {
      return UMX_OK;
    }
    {
      pal::UniqueLock<pal::Mutex> lk(ctrl_mu_);
      while (state_.load(std::memory_order_acquire) == kStarting &&
             stop_requested_.load(std::memory_order_acquire) == 0u) {
        start_cv_.Wait(ctrl_mu_);
      }
      if (state_.load(std::memory_order_acquire) == kRunning) {
        return UMX_OK;
      }
      if (state_.load(std::memory_order_acquire) == kStopped) {
        return UMX_ERR_CANCELED;
      }
    }
  }
}

void NotifyHub::StopDispatcher() noexcept {
  bool need_join = false;
  {
    pal::UniqueLock<pal::Mutex> lk(ctrl_mu_);
    while (spawning_ || state_.load(std::memory_order_acquire) == kStarting) {
      dispatcher_wake_.Signal();
      start_cv_.Wait(ctrl_mu_);
    }
    stop_requested_.store(1u, std::memory_order_seq_cst);
    const uint32_t st = state_.load(std::memory_order_acquire);
    if (st != kStopped) {
      state_.store(kStopped, std::memory_order_seq_cst);
      need_join = thread_.joinable();
    }
    start_cv_.NotifyAll();
  }
  dispatcher_wake_.Signal();
  if (need_join) {
    thread_.Join();
  }
  DrainControlQueue();
}

void NotifyHub::Shutdown() noexcept {
  if (shutdown_done_) {
    return;
  }
  shutdown_done_ = true;
  StopDispatcher();

  for (uint32_t c = 0u; c < kMaxChunks; ++c) {
    TopicNotifySlot *chunk =
        chunks_[c].exchange(nullptr, std::memory_order_acq_rel);
    if (chunk) {
      for (uint32_t i = 0u; i < kDynamicChunkSlots; ++i) {
        chunk[i].~TopicNotifySlot();
      }
      pal::FreeAligned(chunk);
    }
  }
  allocated_slots_.store(kInlineSlots, std::memory_order_release);
  if (hub_id_ > 0u) {
    UnregisterDynamicHub(hub_id_);
  }
}

void NotifyHub::ResetForReuse() noexcept {
  StopDispatcher();
  for (uint32_t c = 0u; c < kMaxChunks; ++c) {
    TopicNotifySlot *chunk =
        chunks_[c].exchange(nullptr, std::memory_order_acq_rel);
    if (chunk) {
      for (uint32_t i = 0u; i < kDynamicChunkSlots; ++i) {
        chunk[i].~TopicNotifySlot();
      }
      pal::FreeAligned(chunk);
    }
  }
  allocated_slots_.store(kInlineSlots, std::memory_order_release);
#if UMX_NOTIFY_INLINE_SLOTS > 0
  for (uint32_t i = 0u; i < kInlineSlots; ++i) {
    inline_slots_[i].hot.store(nullptr, std::memory_order_relaxed);
    inline_slots_[i].watchers_head = nullptr;
    inline_slots_[i].ref_watchers.store(0u, std::memory_order_relaxed);
    inline_slots_[i].dispatch_epoch.store(0u, std::memory_order_relaxed);
    inline_slots_[i].direct_state.store(0u, std::memory_order_relaxed);
    inline_slots_[i].direct_extra = 0u;
    inline_slots_[i].direct_target = nullptr;
  }
#endif
  (void)event_ring_.Init(MpscEventRing::kDefaultCapacity);
  pending_add_head_ = nullptr;
  pending_add_tail_ = nullptr;
  pending_remove_head_ = nullptr;
  pending_remove_tail_ = nullptr;
  cur_iter_next_ = nullptr;
  state_.store(kNone, std::memory_order_release);
  stop_requested_.store(0u, std::memory_order_release);
  disp_tid_lo_.store(0u, std::memory_order_release);
  disp_tid_hi_.store(0u, std::memory_order_release);
  external_draining_.store(0u, std::memory_order_release);
  rescan_all_count_.store(0u, std::memory_order_release);
  dispatched_events_.store(0u, std::memory_order_release);
  spawning_ = false;
  disp_entered_ = false;
  shutdown_done_ = false;
  mode_ = DispatcherMode::kLazy;
  default_opts_.stack_bytes = 0u;
  default_opts_.stack_buf = nullptr;
  default_opts_.priority = UMX_DISPATCHER_PRIORITY_DEFAULT;
  default_opts_.name = nullptr;
}

umx_err NotifyHub::DrainExternal() noexcept {
  if (mode_ != DispatcherMode::kExternal) {
    return UMX_ERR_STATE;
  }
  uint32_t expected = 0u;
  if (!external_draining_.compare_exchange_strong(expected, 1u,
                                                  std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
    return UMX_ERR_BUSY;
  }
  const uint64_t self = pal::CurrentThreadId();
  disp_tid_lo_.store(static_cast<uint32_t>(self & 0xFFFFFFFFu),
                     std::memory_order_release);
  disp_tid_hi_.store(static_cast<uint32_t>(self >> 32u),
                     std::memory_order_release);

  DrainOnce();

  disp_tid_lo_.store(0u, std::memory_order_release);
  disp_tid_hi_.store(0u, std::memory_order_release);
  external_draining_.store(0u, std::memory_order_release);
  return UMX_OK;
}

umx_err NotifyHub::RegisterWatcher(ChannelHotHeader *hot, WatcherNode *node,
                                   const umx_waker_t &waker,
                                   bool wake_on_add) noexcept {
  if (!hot || !node || node->is_registered()) {
    return UMX_ERR_INVALID;
  }
  if (waker.priv_kind_ == kWakerCallback) {
    if (!waker.priv_on_ready_) {
      return UMX_ERR_INVALID;
    }
  } else {
    if (waker.priv_kind_ == kWakerPosixEventfd) {
      if (static_cast<int>(waker.priv_extra_) < 0) {
        return UMX_ERR_INVALID;
      }
    } else if (!waker.priv_ctx_) {
      return UMX_ERR_INVALID;
    }
  }

  uint32_t tid = 0u;
  {
    pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
    if (state_.load(std::memory_order_acquire) == kStopped) {
      return UMX_ERR_CANCELED;
    }
    tid = BindTopicSlotLocked(hot);
  }
  if (tid == 0u) {
    return UMX_ERR_NO_MEM;
  }

  TopicNotifySlot *slot = GetSlot(tid);
  if (!slot) {
    return UMX_ERR_INVALID;
  }

  // Try vetted single-slot direct fast path first.
  if (waker.priv_kind_ != kWakerCallback) {
    pal::LockGuard<pal::Mutex> dlk(direct_mu_);
    const uint32_t dst = slot->direct_state.load(std::memory_order_acquire);
    if (dst == TopicNotifySlot::kSlotInUse) {
      slot->direct_target = waker.priv_ctx_;
      slot->direct_extra = waker.priv_extra_;
      const uint32_t packed_direct =
          TopicNotifySlot::kSlotInUse |
          ((static_cast<uint32_t>(waker.priv_kind_)
            << TopicNotifySlot::kDirectKindShift) &
           TopicNotifySlot::kDirectKindMask) |
          1u;
      slot->direct_state.store(packed_direct, std::memory_order_release);
      hot->notify_flags.fetch_or(ChannelHotHeader::kFlagHasDirect,
                                 std::memory_order_seq_cst);
      node->prev = nullptr;
      node->next = nullptr;
      node->hub = this;
      node->hot = hot;
      node->topic_id = tid;
      node->add_epoch_snap = 0u;
      node->waker = waker;
      node->owner_flags = WatcherNode::kFlagDirectSlot |
                          WatcherNode::kFlagRegistered |
                          (wake_on_add ? WatcherNode::kFlagWakeOnAdd : 0u);
      node->ctrl_flags = 0u;
      node->disp_flags = 0u;
      return UMX_OK;
    }
    // 2+ direct adapters on the same topic overflow cleanly to dispatcher.
  }

  {
    pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
    const uint32_t st = state_.load(std::memory_order_acquire);
    if (st == kStopped) {
      return UMX_ERR_CANCELED;
    }
    if (mode_ == DispatcherMode::kExplicitOnly && st != kRunning) {
      return UMX_ERR_STATE;
    }

    slot->ref_watchers.fetch_add(1u, std::memory_order_seq_cst);
    hot->notify_flags.fetch_or(ChannelHotHeader::kFlagHasWatchers,
                               std::memory_order_seq_cst);
    const uint32_t epoch_snap =
        slot->dispatch_epoch.load(std::memory_order_seq_cst);

    node->prev = nullptr;
    node->next = nullptr;
    node->hub = this;
    node->hot = hot;
    node->topic_id = tid;
    node->add_epoch_snap = epoch_snap;
    node->waker = waker;
    node->owner_flags = WatcherNode::kFlagRegistered |
                        (wake_on_add ? WatcherNode::kFlagWakeOnAdd : 0u);
    node->ctrl_flags = WatcherNode::kFlagPendingAdd;
    node->disp_flags = WatcherNode::kFlagRefHeld;

    PushPendingAddLocked(node);
  }

  const umx_err drc = StartDispatcher(nullptr, /*wait_if_starting=*/false);
  if (drc != UMX_OK) {
    UnregisterWatcher(node);
    return drc;
  }

  dispatcher_wake_.Signal();
  return UMX_OK;
}

void NotifyHub::UnregisterWatcher(WatcherNode *node) noexcept {
  if (!node || !node->is_registered()) {
    return;
  }
  ChannelHotHeader *hot = node->hot;
  TopicNotifySlot *slot = GetSlot(node->topic_id);

  if (node->is_direct_slot()) {
    if (slot) {
      pal::LockGuard<pal::Mutex> dlk(direct_mu_);
      if (hot && slot->hot.load(std::memory_order_acquire) == hot) {
        hot->notify_flags.fetch_and(~ChannelHotHeader::kFlagHasDirect,
                                    std::memory_order_seq_cst);
      }
      (void)direct_drain_ev_.TryWait();
      uint32_t st = slot->direct_state.load(std::memory_order_acquire);
      while ((st & TopicNotifySlot::kDirectRefMask) != 0u) {
        const uint32_t refs = st & TopicNotifySlot::kDirectRefMask;
        const uint32_t next = (st & ~TopicNotifySlot::kDirectRefMask) |
                              (refs - 1u) | TopicNotifySlot::kDirectClosing;
        if (slot->direct_state.compare_exchange_weak(
                st, next, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
          break;
        }
      }
      while ((slot->direct_state.load(std::memory_order_acquire) &
              TopicNotifySlot::kDirectRefMask) != 0u) {
        direct_drain_ev_.Wait();
      }
      slot->direct_target = nullptr;
      slot->direct_extra = 0u;
      const uint32_t cur_st =
          slot->direct_state.load(std::memory_order_acquire);
      slot->direct_state.store(cur_st & TopicNotifySlot::kSlotInUse,
                               std::memory_order_release);
    }
    node->ResetFlags();
    node->hub = nullptr;
    node->hot = nullptr;
    node->topic_id = 0u;
    return;
  }

  if (IsOnDispatcherThread()) {
    bool need_rel_ref = false;
    {
      pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
      if (node->is_pending_add()) {
        RemovePendingAddLocked(node);
        if (node->is_ref_held()) {
          node->clear_ref_held();
          need_rel_ref = true;
        }
      }
    }
    if (node->is_linked()) {
      UnlinkWatcher(slot, node);
      if (node->is_ref_held()) {
        node->clear_ref_held();
        need_rel_ref = true;
      }
    }
    if (need_rel_ref) {
      ReleaseWatcherRef(slot);
    }
    node->ResetFlags();
    node->hub = nullptr;
    node->hot = nullptr;
    node->topic_id = 0u;
    return;
  }

  pal::WakeEvent ack_ev;
  RemoveCmd rem{};
  bool wait_ack = false;
  {
    pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
    if (node->is_pending_add()) {
      RemovePendingAddLocked(node);
      if (node->is_ref_held()) {
        node->clear_ref_held();
        ReleaseWatcherRef(slot);
      }
    } else {
      const uint32_t st = state_.load(std::memory_order_acquire);
      if (st == kNone || st == kStopped || mode_ == DispatcherMode::kExternal) {
        if (node->is_linked()) {
          UnlinkWatcher(slot, node);
        }
        if (node->is_ref_held()) {
          node->clear_ref_held();
          ReleaseWatcherRef(slot);
        }
      } else {
        rem.next = nullptr;
        rem.topic_id = node->topic_id;
        rem.node = node;
        rem.ack_ev = &ack_ev;
        PushPendingRemoveLocked(&rem);
        wait_ack = true;
      }
    }
  }

  if (wait_ack) {
    dispatcher_wake_.Signal();
    ack_ev.Wait();
  }

  node->ResetFlags();
  node->hub = nullptr;
  node->hot = nullptr;
  node->topic_id = 0u;
}

void NotifyHub::DrainControlQueue() noexcept {
  for (;;) {
    RemoveCmd *rem = nullptr;
    WatcherNode *add_node = nullptr;
    {
      pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
      rem = PopPendingRemoveLocked();
      if (!rem) {
        add_node = PopPendingAddLocked();
      }
    }
    if (!rem && !add_node) {
      break;
    }

    if (rem != nullptr) {
      TopicNotifySlot *slot = GetSlot(rem->topic_id);
      WatcherNode *n = rem->node;
      pal::WakeEvent *ack = rem->ack_ev;
      if (n && slot) {
        if (n->is_linked()) {
          UnlinkWatcher(slot, n);
        }
        if (n->is_ref_held()) {
          n->clear_ref_held();
          ReleaseWatcherRef(slot);
        }
      }
      if (ack) {
        ack->Signal();
      }
      continue;
    }

    TopicNotifySlot *slot = GetSlot(add_node->topic_id);
    ChannelHotHeader *h =
        slot ? slot->hot.load(std::memory_order_acquire) : nullptr;
    if (!slot || !slot->IsInUse() || h == nullptr) {
      if (add_node->is_ref_held()) {
        add_node->clear_ref_held();
        ReleaseWatcherRef(slot);
      }
      continue;
    }
    LinkWatcher(slot, add_node);
    h->notify_flags.fetch_or(ChannelHotHeader::kFlagHasWatchers,
                             std::memory_order_seq_cst);
    const uint32_t cur_ep =
        slot->dispatch_epoch.load(std::memory_order_acquire);
    if (add_node->wake_on_add() || cur_ep != add_node->add_epoch_snap) {
      if (add_node->waker.priv_kind_ == kWakerCallback) {
        if (add_node->waker.priv_on_ready_) {
          add_node->waker.priv_on_ready_(add_node->waker.priv_ctx_,
                                         add_node->waker.priv_sub_token_);
        }
      } else {
        InvokeDirectAdapter(add_node->waker.priv_kind_,
                            add_node->waker.priv_ctx_,
                            add_node->waker.priv_extra_);
      }
    }
  }
}

void NotifyHub::DispatchTopic(uint32_t topic_id) noexcept {
  TopicNotifySlot *slot = GetSlot(topic_id);
  ChannelHotHeader *h =
      slot ? slot->hot.load(std::memory_order_acquire) : nullptr;
  if (!slot || !slot->IsInUse() || h == nullptr) {
    return;
  }

  // Clear dirty BEFORE invoking callbacks so concurrent publishes re-trigger.
  h->notify_flags.fetch_and(~ChannelHotHeader::kFlagDirty,
                            std::memory_order_seq_cst);
  const uint32_t next_ep =
      slot->dispatch_epoch.load(std::memory_order_relaxed) + 1u;
  slot->dispatch_epoch.store(next_ep, std::memory_order_release);
  dispatched_events_.fetch_add(1u, std::memory_order_relaxed);

  WatcherNode *w = slot->watchers_head;
  while (w != nullptr) {
    cur_iter_next_ = w->next;
    const umx_waker_t waker = w->waker;
    if (waker.priv_kind_ == kWakerCallback) {
      if (waker.priv_on_ready_) {
        waker.priv_on_ready_(waker.priv_ctx_, waker.priv_sub_token_);
      }
    } else {
      InvokeDirectAdapter(waker.priv_kind_, waker.priv_ctx_,
                          waker.priv_extra_);
    }
    w = cur_iter_next_;
    cur_iter_next_ = nullptr;
  }
}

void NotifyHub::RescanAllTopics(bool count_as_overflow) noexcept {
  if (count_as_overflow) {
    rescan_all_count_.fetch_add(1u, std::memory_order_relaxed);
  }
  const uint32_t total = allocated_slots_.load(std::memory_order_acquire);
  for (uint32_t tid = 1u; tid <= total; ++tid) {
    TopicNotifySlot *slot = GetSlot(tid);
    if (!slot || !slot->IsInUse() || slot->watchers_head == nullptr) {
      continue;
    }
    ChannelHotHeader *h = slot->hot.load(std::memory_order_acquire);
    if (h != nullptr &&
        (h->notify_flags.load(std::memory_order_acquire) &
         ChannelHotHeader::kFlagDirty) != 0u) {
      DispatchTopic(tid);
    }
  }
}

void NotifyHub::DrainOnce() noexcept {
  DrainControlQueue();
  if (event_ring_.ConsumeRescanAll()) {
    RescanAllTopics(/*count_as_overflow=*/true);
  }
  uint32_t tid = 0u;
  while (event_ring_.TryPop(&tid)) {
    DrainControlQueue();
    DispatchTopic(tid);
  }
  DrainControlQueue();
}

void NotifyHub::DispatcherThreadEntry(void *raw) noexcept {
  static_cast<NotifyHub *>(raw)->DispatcherMain();
}

void NotifyHub::DispatcherMain() noexcept {
  const uint64_t tid = pal::CurrentThreadId();
  disp_tid_lo_.store(static_cast<uint32_t>(tid & 0xFFFFFFFFu),
                     std::memory_order_release);
  disp_tid_hi_.store(static_cast<uint32_t>(tid >> 32u),
                     std::memory_order_release);
  {
    pal::LockGuard<pal::Mutex> lk(ctrl_mu_);
    disp_entered_ = true;
    if (!spawning_ && state_.load(std::memory_order_acquire) == kStarting) {
      state_.store(kRunning, std::memory_order_seq_cst);
      start_cv_.NotifyAll();
    }
  }

  // Drain any control commands queued before thread startup, then scan once
  // for pre-existing events without charging an overflow rescan.
  DrainControlQueue();
  RescanAllTopics(/*count_as_overflow=*/false);

  while (stop_requested_.load(std::memory_order_acquire) == 0u) {
    DrainOnce();
    if (stop_requested_.load(std::memory_order_acquire) != 0u) {
      break;
    }
    dispatcher_wake_.Wait();
  }

  DrainControlQueue();
  disp_tid_lo_.store(0u, std::memory_order_release);
  disp_tid_hi_.store(0u, std::memory_order_release);
}

NotifyStats NotifyHub::stats() const noexcept {
  NotifyStats s{};
  s.dispatched_events = dispatched_events_.load(std::memory_order_acquire);
  s.rescan_all_count = rescan_all_count_.load(std::memory_order_acquire);
  s.event_overflow_count = event_ring_.overflow_count();
  return s;
}

void NotifyHotHeader(ChannelHotHeader *hot) noexcept {
  if (!hot) {
    return;
  }
#if !defined(UMX_TSAN_ACTIVE)
  std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
  const uint32_t flags = hot->notify_flags.load(std::memory_order_seq_cst);
  if (UMX_LIKELY((flags & ChannelHotHeader::kFlagAnyActive) == 0u)) {
    return;
  }

  const uint32_t packed = hot->notify_topic_id.load(std::memory_order_acquire);
  const uint32_t hub_id = ChannelHotHeader::UnpackHubId(packed);
  const uint32_t tid = ChannelHotHeader::UnpackTopicId(packed);
  if (tid == 0u || hub_id >= kMaxNotifyHubs) {
    return;
  }
  NotifyHub *hub = g_hubs[hub_id].load(std::memory_order_acquire);
  if (!hub) {
    return;
  }
  NotifyHub::TopicNotifySlot *slot = hub->GetSlot(tid);
  if (!slot) {
    return;
  }

  if ((flags & ChannelHotHeader::kFlagHasDirect) != 0u) {
    uint32_t st = slot->direct_state.load(std::memory_order_acquire);
    while ((st & (NotifyHub::TopicNotifySlot::kSlotInUse |
                  NotifyHub::TopicNotifySlot::kDirectClosing)) ==
               NotifyHub::TopicNotifySlot::kSlotInUse &&
           (st & NotifyHub::TopicNotifySlot::kDirectRefMask) != 0u &&
           (st & NotifyHub::TopicNotifySlot::kDirectRefMask) <
               NotifyHub::TopicNotifySlot::kDirectRefMask) {
      if (slot->direct_state.compare_exchange_weak(
              st, st + 1u, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        const uint8_t dkind = static_cast<uint8_t>(
            (st & NotifyHub::TopicNotifySlot::kDirectKindMask) >>
            NotifyHub::TopicNotifySlot::kDirectKindShift);
        NotifyHub::InvokeDirectAdapter(dkind, slot->direct_target,
                                       slot->direct_extra);
        const uint32_t prev =
            slot->direct_state.fetch_sub(1u, std::memory_order_acq_rel);
        if (UMX_UNLIKELY(
                (prev & NotifyHub::TopicNotifySlot::kDirectClosing) != 0u &&
                (prev & NotifyHub::TopicNotifySlot::kDirectRefMask) == 1u)) {
          hub->direct_drain_ev_.Signal();
        }
        break;
      }
    }
  }

  if ((flags & ChannelHotHeader::kFlagHasWatchers) != 0u) {
    const uint32_t prev = hot->notify_flags.fetch_or(
        ChannelHotHeader::kFlagDirty, std::memory_order_acq_rel);
    if ((prev & ChannelHotHeader::kFlagDirty) == 0u) {
      (void)hub->event_ring_.TryPush(tid);
      hub->dispatcher_wake_.Signal();
    }
  }
}

void UnbindHotHeader(ChannelHotHeader *hot) noexcept {
  if (!hot) {
    return;
  }
  const uint32_t packed = hot->notify_topic_id.load(std::memory_order_acquire);
  const uint32_t tid = ChannelHotHeader::UnpackTopicId(packed);
  const uint32_t hub_id = ChannelHotHeader::UnpackHubId(packed);
  if (tid == 0u || hub_id >= kMaxNotifyHubs) {
    hot->notify_flags.store(0u, std::memory_order_seq_cst);
    return;
  }
  NotifyHub *hub = g_hubs[hub_id].load(std::memory_order_acquire);
  if (hub) {
    hub->UnbindTopicSlot(hot);
  }
}

umx_err SubscriberBase::AttachWaker(const umx_waker_t &waker,
                                    WakerRegistration *out_reg) const noexcept {
  if (!out_reg) return UMX_ERR_INVALID;
  if (!valid()) return error() != UMX_OK ? error() : UMX_ERR_INVALID;
  return EngineAccess::RegisterWaker(*out_reg, *this, waker, false);
}

}  // namespace detail

// ============================================================================
// WakerRegistration & Node Dispatcher Controls
// ============================================================================

WakerRegistration::WakerRegistration() noexcept {
  static_assert(sizeof(detail::WatcherNode) <= kNodeStorageBytes,
                "WakerRegistration::kNodeStorageBytes too small for WatcherNode");
  static_assert(alignof(detail::WatcherNode) <= alignof(void *),
                "WakerRegistration::storage_ alignment insufficient");
  ::new (static_cast<void *>(detail::EngineAccess::WakerStorage(*this)))
      detail::WatcherNode{};
}

WakerRegistration::~WakerRegistration() noexcept {
  Unregister();
  detail::WakerNodePtr(detail::EngineAccess::WakerStorage(*this))
      ->~WatcherNode();
}

umx_err WakerRegistration::RegisterBase(const detail::SubscriberBase &sub,
                                        const umx_waker_t &waker,
                                        bool wake_on_add) noexcept {
  Unregister();
  if (!sub.valid()) {
    return sub.error() != UMX_OK ? sub.error() : UMX_ERR_INVALID;
  }
  detail::ChannelBacking *b = detail::EngineAccess::SubBacking(sub);
  if (!b) return UMX_ERR_INVALID;
  detail::NotifyHub *hub = detail::EnsureDomainNotifyHub(b->domain);
  if (!hub) return UMX_ERR_INVALID;
  detail::ChannelHotHeader *hot = &b->hot;
  detail::RetainBacking(b);
  const umx_err rc = hub->RegisterWatcher(
      hot, detail::WakerNodePtr(detail::EngineAccess::WakerStorage(*this)),
      waker, wake_on_add);
  if (rc != UMX_OK) {
    detail::ReleaseBacking(b);
    return rc;
  }
  detail::EngineAccess::WakerBacking(*this) = b;
  return UMX_OK;
}

void WakerRegistration::Unregister() noexcept {
  detail::WatcherNode *node =
      detail::WakerNodePtr(detail::EngineAccess::WakerStorage(*this));
  if (node->is_registered() && node->hub != nullptr) {
    node->hub->UnregisterWatcher(node);
  }
  detail::ChannelBacking *&bref = detail::EngineAccess::WakerBacking(*this);
  if (bref != nullptr) {
    detail::ChannelBacking *b = bref;
    bref = nullptr;
    detail::ReleaseBacking(b);
  }
}

bool WakerRegistration::active() const noexcept {
  return detail::WakerNodePtr(detail::EngineAccess::WakerStorage(*this))
      ->is_registered();
}

umx_err Node::StartDispatcher(const DispatcherOptions &opts) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  detail::NotifyHub *hub = detail::EnsureDomainNotifyHub(domain_);
  if (!hub) return UMX_ERR_NO_MEM;
  return hub->StartDispatcher(&opts, /*wait_if_starting=*/true);
}

void Node::StopDispatcher() noexcept {
  if (!valid()) return;
  detail::NotifyHub *hub = detail::EnsureDomainNotifyHub(domain_);
  if (hub) {
    hub->StopDispatcher();
  }
}

umx_err Node::DrainDispatcher() noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  detail::NotifyHub *hub = detail::EnsureDomainNotifyHub(domain_);
  if (!hub) return UMX_ERR_NO_MEM;
  return hub->DrainExternal();
}

bool Node::dispatcher_running() const noexcept {
  if (!valid() || !domain_) return false;
  detail::NotifyHub *hub = domain_->notify_hub.load(std::memory_order_acquire);
  return hub ? hub->running() : false;
}

NotifyStats Node::notify_stats() const noexcept {
  if (!valid() || !domain_) return NotifyStats{};
  detail::NotifyHub *hub = domain_->notify_hub.load(std::memory_order_acquire);
  return hub ? hub->stats() : NotifyStats{};
}

}  // namespace umx
