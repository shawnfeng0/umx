/**
 * @file dispatcher.h
 * Process-scoped / domain-scoped NotifyHub, packed TopicNotifySlot bitmap,
 * intrusive O(1) control queues, and direct hardware/RTOS/OS waker fast path.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include "core/channel_backing.h"
#include "core/channel_header.h"
#include "core/notify_ring.h"
#include <umx/waker.h>
#include <umx_pal/pal.h>

namespace umx {
namespace detail {

class NotifyHub;

struct WatcherNode {
  static constexpr uint8_t kFlagWakeOnAdd = (1u << 0);
  static constexpr uint8_t kFlagDirectSlot = (1u << 1);
  static constexpr uint8_t kFlagRegistered = (1u << 2);

  static constexpr uint8_t kFlagPendingAdd = (1u << 0);

  static constexpr uint8_t kFlagLinked = (1u << 0);
  static constexpr uint8_t kFlagRefHeld = (1u << 1);

  WatcherNode *prev{nullptr};
  WatcherNode *next{nullptr};
  NotifyHub *hub{nullptr};
  ChannelHotHeader *hot{nullptr};
  uint32_t topic_id{0u};
  uint32_t add_epoch_snap{0u};
  umx_waker_t waker{};
  uint8_t owner_flags{0u};
  uint8_t ctrl_flags{0u};
  uint8_t disp_flags{0u};

  bool wake_on_add() const noexcept {
    return (owner_flags & kFlagWakeOnAdd) != 0u;
  }
  bool is_direct_slot() const noexcept {
    return (owner_flags & kFlagDirectSlot) != 0u;
  }
  bool is_registered() const noexcept {
    return (owner_flags & kFlagRegistered) != 0u;
  }
  bool is_pending_add() const noexcept {
    return (ctrl_flags & kFlagPendingAdd) != 0u;
  }
  bool is_linked() const noexcept { return (disp_flags & kFlagLinked) != 0u; }
  bool is_ref_held() const noexcept {
    return (disp_flags & kFlagRefHeld) != 0u;
  }

  void set_linked(bool v) noexcept {
    if (v) {
      disp_flags |= kFlagLinked;
    } else {
      disp_flags &= static_cast<uint8_t>(~kFlagLinked);
    }
  }
  void clear_pending_add() noexcept {
    ctrl_flags &= static_cast<uint8_t>(~kFlagPendingAdd);
  }
  void clear_ref_held() noexcept {
    disp_flags &= static_cast<uint8_t>(~kFlagRefHeld);
  }
  void ResetFlags() noexcept {
    owner_flags = 0u;
    ctrl_flags = 0u;
    disp_flags = 0u;
  }
};

class NotifyHub {
 public:
#ifndef UMX_NOTIFY_INLINE_SLOTS
#if UMX_SINGLE_CORE_MCU
#define UMX_NOTIFY_INLINE_SLOTS 4u
#else
#define UMX_NOTIFY_INLINE_SLOTS 16u
#endif
#endif
  static constexpr uint32_t kInlineSlots =
      static_cast<uint32_t>(UMX_NOTIFY_INLINE_SLOTS);
#if UMX_SINGLE_CORE_MCU
  static constexpr uint32_t kDynamicChunkSlots = 8u;
  static constexpr uint32_t kMaxChunks = 16u;
#else
  static constexpr uint32_t kDynamicChunkSlots = 64u;
  static constexpr uint32_t kMaxChunks = 64u;
#endif

  enum LifecycleState : uint32_t {
    kNone = 0u,
    kStarting = 1u,
    kRunning = 2u,
    kStopped = 3u,
  };

  explicit NotifyHub(uint32_t hub_id = 0u) noexcept;
  ~NotifyHub() noexcept;

  NotifyHub(const NotifyHub &) = delete;
  NotifyHub &operator=(const NotifyHub &) = delete;

  umx_err Configure(const DispatcherOptions &opts, DispatcherMode mode,
                    uint32_t event_ring_cap = 0u) noexcept;

  uint32_t hub_id() const noexcept { return hub_id_; }
  DispatcherMode mode() const noexcept { return mode_; }
  const DispatcherOptions &default_opts() const noexcept {
    return default_opts_;
  }
  bool running() const noexcept {
    return state_.load(std::memory_order_acquire) == kRunning;
  }
  bool NeedLazyRetry() const noexcept {
    return mode_ == DispatcherMode::kLazy &&
           state_.load(std::memory_order_acquire) == kNone;
  }

  umx_err StartDispatcher(const DispatcherOptions *override_opts,
                          bool wait_if_starting) noexcept;
  void StopDispatcher() noexcept;
  void Shutdown() noexcept;
  void ResetForReuse() noexcept;
  umx_err DrainExternal() noexcept;

  umx_err RegisterWatcher(ChannelHotHeader *hot, WatcherNode *node,
                          const umx_waker_t &waker, bool wake_on_add) noexcept;
  void UnregisterWatcher(WatcherNode *node) noexcept;

  void UnbindTopicSlot(ChannelHotHeader *hot) noexcept;

  NotifyStats stats() const noexcept;

 private:
  friend void NotifyHotHeader(ChannelHotHeader *hot) noexcept;
  friend void UnbindHotHeader(ChannelHotHeader *hot) noexcept;
  friend bool RegisterDynamicHub(NotifyHub *hub, uint32_t *out_hub_id) noexcept;
  void SetHubId(uint32_t id) noexcept { hub_id_ = id; }

  struct TopicNotifySlot {
    static constexpr uint32_t kDirectClosing = 0x80000000u;
    static constexpr uint32_t kSlotInUse = 0x40000000u;
    static constexpr uint32_t kDirectKindShift = 24u;
    static constexpr uint32_t kDirectKindMask = 0x3F000000u;
    static constexpr uint32_t kDirectRefMask = 0x00FFFFFFu;

    std::atomic<ChannelHotHeader *> hot{nullptr};
    WatcherNode *watchers_head{nullptr};
    std::atomic<uint32_t> ref_watchers{0u};
    std::atomic<uint32_t> dispatch_epoch{0u};
    std::atomic<uint32_t> direct_state{0u};
    uint32_t direct_extra{0u};
    void *direct_target{nullptr};

    bool IsInUse() const noexcept {
      return (direct_state.load(std::memory_order_acquire) & kSlotInUse) != 0u;
    }
  };

  static_assert(
      sizeof(TopicNotifySlot) == (sizeof(void *) == 4u ? 28u : 40u),
      "TopicNotifySlot must stay compact (28 B M3 / 40 B x64)");

  struct RemoveCmd {
    RemoveCmd *next{nullptr};
    uint32_t topic_id{0u};
    WatcherNode *node{nullptr};
    pal::WakeEvent *ack_ev{nullptr};
  };

  static void DispatcherThreadEntry(void *raw) noexcept;
  static void InvokeDirectAdapter(uint8_t kind, void *target,
                                  uint32_t extra) noexcept;

  TopicNotifySlot *GetSlot(uint32_t topic_id) const noexcept;
  uint32_t BindTopicSlotLocked(ChannelHotHeader *hot) noexcept;
  bool IsOnDispatcherThread() const noexcept;

  void LinkWatcher(TopicNotifySlot *slot, WatcherNode *node) noexcept;
  void UnlinkWatcher(TopicNotifySlot *slot, WatcherNode *node) noexcept;
  void ReleaseWatcherRef(TopicNotifySlot *slot) noexcept;

  void PushPendingAddLocked(WatcherNode *node) noexcept;
  WatcherNode *PopPendingAddLocked() noexcept;
  bool RemovePendingAddLocked(WatcherNode *target) noexcept;
  void PushPendingRemoveLocked(RemoveCmd *cmd) noexcept;
  RemoveCmd *PopPendingRemoveLocked() noexcept;
  void HandleStartFailureLocked() noexcept;

  void DrainControlQueue() noexcept;
  void DispatchTopic(uint32_t topic_id) noexcept;
  void RescanAllTopics(bool count_as_overflow) noexcept;
  void DrainOnce() noexcept;
  void DispatcherMain() noexcept;

  MpscEventRing event_ring_{};

  WatcherNode *pending_add_head_{nullptr};
  WatcherNode *pending_add_tail_{nullptr};
  RemoveCmd *pending_remove_head_{nullptr};
  RemoveCmd *pending_remove_tail_{nullptr};

#if UMX_NOTIFY_INLINE_SLOTS > 0
  TopicNotifySlot inline_slots_[kInlineSlots]{};
#endif
  std::atomic<TopicNotifySlot *> chunks_[kMaxChunks]{};
  std::atomic<uint32_t> allocated_slots_{kInlineSlots};

  pal::Mutex ctrl_mu_{};
  pal::CondVar start_cv_{};
  pal::WakeEvent dispatcher_wake_{};

  pal::Mutex direct_mu_{};
  pal::WakeEvent direct_drain_ev_{};

  std::atomic<uint32_t> state_{kNone};
  std::atomic<uint32_t> stop_requested_{0u};
  std::atomic<uint32_t> disp_tid_lo_{0u};
  std::atomic<uint32_t> disp_tid_hi_{0u};
  std::atomic<uint32_t> external_draining_{0u};
  std::atomic<uint32_t> rescan_all_count_{0u};
  std::atomic<uint32_t> dispatched_events_{0u};

  bool spawning_{false};
  bool disp_entered_{false};
  bool shutdown_done_{false};

  pal::Thread thread_{};
  WatcherNode *cur_iter_next_{nullptr};

  DispatcherMode mode_{DispatcherMode::kLazy};
  DispatcherOptions default_opts_{};
  uint32_t hub_id_{0u};
};

/// Global hub table helpers. Hub 0 is the process-wide DefaultNotifyHub().
NotifyHub *DefaultNotifyHub() noexcept;
NotifyHub *ResolveHubForHot(const ChannelHotHeader *hot) noexcept;
NotifyHub *EnsureDomainNotifyHub(DomainContext *domain) noexcept;
void ReleaseDomainNotifyHub(DomainContext *domain) noexcept;
bool RegisterDynamicHub(NotifyHub *hub, uint32_t *out_hub_id) noexcept;
void UnregisterDynamicHub(uint32_t hub_id) noexcept;

/// Publish-side / ISR-safe notification hook operating on ChannelHotHeader.
void NotifyHotHeader(ChannelHotHeader *hot) noexcept;

/// Unbind a ChannelHotHeader from its NotifyHub slot on channel teardown.
void UnbindHotHeader(ChannelHotHeader *hot) noexcept;

enum WakerAdapterKind : uint8_t {
  kWakerCallback = 0u,
  kWakerWakeEvent = 1u,
  kWakerPosixEventfd = 2u,
  kWakerPosixSem = 3u,
  kWakerRtx5Sem = 4u,
  kWakerRtx5Evflags = 5u,
  kWakerZephyrSem = 6u,
  kWakerZephyrPoll = 7u,
};

inline umx_waker_t MakeDirectWakeEventWaker(pal::WakeEvent *ev,
                                            void *sub_token = nullptr) noexcept {
  umx_waker_t w{};
  w.priv_on_ready_ = nullptr;
  w.priv_ctx_ = ev;
  w.priv_sub_token_ = sub_token;
  w.priv_extra_ = 0u;
  w.priv_kind_ = kWakerWakeEvent;
  return w;
}

/// Test-only fault injection for dispatcher thread start failures (Plan A).
void SetDispatcherStartFailCountForTest(uint32_t fail_count) noexcept;
uint32_t GetDispatcherStartFailCountForTest() noexcept;

}  // namespace detail
}  // namespace umx
