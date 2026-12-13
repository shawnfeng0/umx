/**
 * @file dispatcher.h
 * Internal Node-level notification hub & dispatcher thread (lock-free hot path
 * for publishers/ISRs via MpscEventRing + intrusive watcher lists + vetted
 * single-slot direct fast-path notifiers).
 *
 * Embedded & 32-bit MCU invariants:
 *   - 32-bit atomics ONLY (zero std::atomic<uint64_t> -> zero __atomic_*_8)
 *   - Zero STL containers, zero exceptions, zero RTTI, zero spin-waits
 *   - Compact inline capacity on MCU, chunked growth without pointer invalidation
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include "core/channel_header.h"
#include "core/notify_ring.h"
#include <umx/types.h>
#include <umx/waker.h>
#include <umx_pal/pal.h>

namespace umx {
namespace detail {

class NotifyHub;

/// Intrusive watcher node embedded inside subscriber wait contexts, EventLoop
/// entries, and WakerRegistration objects (zero heap allocation).
struct WatcherNode {
  WatcherNode *prev{nullptr};
  WatcherNode *next{nullptr};
  NotifyHub *hub{nullptr};
  ChannelHotHeader *hot{nullptr};
  uint32_t topic_id{0u};
  umx_waker_t waker{};
  uint32_t add_epoch_snap{0u};
  bool wake_on_add{false};
  bool is_direct_slot{false};
  bool linked{false};
  bool registered{false};
};

class NotifyHub {
 public:
#if UMX_SINGLE_CORE_MCU
  static constexpr uint32_t kCtrlRingCap = 16u;
  static constexpr uint32_t kChunkSlots = 16u;
  static constexpr uint32_t kMaxChunks = 16u;
#else
  static constexpr uint32_t kCtrlRingCap = 128u;
  static constexpr uint32_t kChunkSlots = 64u;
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

    std::atomic<ChannelHotHeader *> hot{nullptr};
    WatcherNode *watchers_head{nullptr};
    std::atomic<uint32_t> ref_watchers{0u};
    std::atomic<uint32_t> dispatch_epoch{0u};
    std::atomic<uint32_t> direct_state{0u};
    void *direct_target{nullptr};
    uint32_t direct_extra{0u};
    uint8_t direct_kind{0u};
    std::atomic<uint32_t> in_use{0u};
  };

  struct ControlCmd {
    enum Kind : uint8_t {
      kAdd = 1u,
      kRemove = 2u,
    };
    Kind kind{kAdd};
    uint32_t topic_id{0u};
    WatcherNode *node{nullptr};
    uint32_t epoch_snap{0u};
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
  bool PopControlCmdLocked(ControlCmd *out) noexcept;
  bool PushControlCmdLocked(const ControlCmd &cmd) noexcept;
  bool RemovePendingAddLocked(WatcherNode *target) noexcept;
  void HandleStartFailureLocked() noexcept;

  void DrainControlQueue() noexcept;
  void DispatchTopic(uint32_t topic_id) noexcept;
  void RescanAllTopics(bool count_as_overflow) noexcept;
  void DrainOnce() noexcept;
  void DispatcherMain() noexcept;

  MpscEventRing event_ring_{};

  ControlCmd ctrl_ring_[kCtrlRingCap]{};
  uint32_t ctrl_head_{0u};
  uint32_t ctrl_tail_{0u};
  uint32_t ctrl_count_{0u};

  TopicNotifySlot inline_slots_[kChunkSlots]{};
  std::atomic<TopicNotifySlot *> chunks_[kMaxChunks]{};
  std::atomic<uint32_t> allocated_slots_{kChunkSlots};

  pal::Mutex ctrl_mu_{};
  pal::CondVar ctrl_space_cv_{};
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
