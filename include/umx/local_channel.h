/**
 * @file local_channel.h
 * Tier 0: Process-local / RTOS-local non-trivial C++ object channel
 * (`ObjectRing<T>` & `LocalTopic<T>`), strictly locked to `Scope::kProcess`.
 *
 * Thin typed shell over non-template `zeroring::detail::MpmcRingCore` +
 * 16-byte `detail::ChannelHotHeader` notification:
 *   - 100% lock-free MPMC data path (zero global mutex on Publish / TryRecv)
 *   - Full placement-new construction (`Publish`, `Emplace`) & deterministic `~T()`
 *     (does NOT require `T` to be default-constructible!)
 *   - Supports both copyable objects (unlimited broadcast + competing groups)
 *     and move-only objects (`std::unique_ptr`, via `TryRecvMove` / `RecvMove`)
 *   - Same-topic mixed `kBackpressure` / `kOverwrite` readers & competing groups
 *   - 0B default bare object slot (`enable_meta == false`), optional 24B
 *     `CompactMetaHeader` when `enable_meta == true`
 */

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <atomic>
#include <new>
#include <type_traits>
#include <utility>

#include <umx/detail/channel_header.h>
#include <umx/detail/dispatcher.h>
#include <umx/detail/wake.h>
#include <umx/types.h>
#include <umx_pal/pal.h>
#include <zeroring/detail/mpmc_core.h>

namespace umx {

struct LocalChannelConfig {
  uint32_t queue_depth{8u};
  TopicMode mode{TopicMode::kStream};
  History history{History::kDefault};
  bool enable_meta{false};
};

/// Compile-time descriptor for a process-local (never cross-process/exported)
/// non-trivial object topic.
template <typename T>
struct LocalTopic {
  static_assert(std::is_destructible<T>::value,
                "umx::LocalTopic<T> requires destructible type T");
  static constexpr Scope kScope = Scope::kProcess;
  using MessageType = T;

  const char *path;
  LocalChannelConfig config;

  constexpr explicit LocalTopic(
      const char *p, LocalChannelConfig cfg = LocalChannelConfig{}) noexcept
      : path(p), config(cfg) {}
};

namespace detail {

constexpr uint32_t LocalRoundUpPow2U32(uint32_t v) noexcept {
  if (v <= 1u) return 1u;
  uint32_t p = 1u;
  while (p < v) {
    p <<= 1u;
  }
  return p;
}

template <typename T, uint32_t MetaOffset>
void LocalDestroyObjectSlot(void *raw, size_t count) noexcept {
  (void)count;
  auto *obj = reinterpret_cast<T *>(static_cast<uint8_t *>(raw) + MetaOffset);
  obj->~T();
}

inline void OnLocalRingPublished(void *ctx) noexcept {
  auto *hot = static_cast<ChannelHotHeader *>(ctx);
#if defined(__SANITIZE_THREAD__)
  hot->published_count.fetch_add(1u, std::memory_order_seq_cst);
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
  hot->published_count.fetch_add(1u, std::memory_order_seq_cst);
#endif
#endif
  NotifyChannel(hot, /*shared=*/false);
}

inline zeroring::SubscribeStart LocalResolveStart(
    History req_hist, const LocalChannelConfig &cfg) noexcept {
  const History eff =
      (req_hist != History::kDefault)
          ? req_hist
          : ResolveTopicHistory(cfg.mode, cfg.history);
  if (eff == History::kNone) {
    return zeroring::SubscribeStart::kTail;
  }
  if (eff == History::kAll) {
    return zeroring::SubscribeStart::kOldestAvailable;
  }
  return zeroring::SubscribeStart::kLatestSample;
}

inline bool LocalMpmcHasData(
    const zeroring::detail::MpmcRingCore &c,
    const zeroring::detail::MpmcRingCore::GroupSlot *group) noexcept {
  if (!group) return false;
  const uint32_t cp = group->cons_pos.load(std::memory_order_acquire);
  const uint32_t wp = c.load_write_pos_acquire();
  if (cp == wp) return false;
  const uint32_t dist = wp - cp;
  if (dist > c.capacity_bytes()) return true;

  uint32_t scan = cp;
  while ((scan - cp) < dist) {
    const uint32_t hdr = c.load_header(scan & c.mask(), std::memory_order_acquire);
    const uint32_t kind = hdr & zeroring::detail::MpmcRingCore::kKindMask;
    if (zeroring::detail::IsFrameDataKind(kind)) return true;
    if (kind == zeroring::detail::MpmcRingCore::kKindSkip) {
      const uint32_t step = hdr & zeroring::detail::MpmcRingCore::kPayloadMask;
      if (step == 0u || step > dist - (scan - cp)) break;
      scan += step;
      continue;
    }
    break;
  }
  return false;
}

#if ZERORING_HAS_PMR
class LocalPalMemoryResource final : public std::pmr::memory_resource {
 protected:
  void *do_allocate(size_t bytes, size_t alignment) override {
    return pal::AllocAligned(bytes, alignment);
  }
  void do_deallocate(void *p, size_t /*bytes*/, size_t /*alignment*/) override {
    pal::FreeAligned(p);
  }
  bool do_is_equal(
      const std::pmr::memory_resource &other) const noexcept override {
    return this == &other;
  }
};

inline zeroring::MemoryResource *GetLocalPalMr() noexcept {
  static LocalPalMemoryResource s_mr;
  return &s_mr;
}
#else
inline zeroring::MemoryResource *GetLocalPalMr() noexcept { return nullptr; }
#endif

}  // namespace detail

template <typename T>
class ObjectReader;

/// Process-local / RTOS-local lock-free MPMC ring for arbitrary non-trivial C++ objects.
template <typename T>
class ObjectRing {
 public:
  static_assert(std::is_destructible<T>::value,
                "umx::ObjectRing<T> requires destructible type T");
  static constexpr Scope kScope = Scope::kProcess;
  static constexpr uint32_t kObjAlign =
      static_cast<uint32_t>(alignof(T) > 4u ? alignof(T) : 4u);
  static constexpr uint32_t kMetaWireAlign =
      kObjAlign > 8u ? kObjAlign : 8u;
  static constexpr uint32_t kMetaOffset =
      (static_cast<uint32_t>(sizeof(detail::CompactMetaHeader)) +
       (kObjAlign - 1u)) &
      ~(kObjAlign - 1u);

  ObjectRing() noexcept = default;
  explicit ObjectRing(const LocalChannelConfig &cfg) noexcept {
    (void)Init(cfg);
  }

  ~ObjectRing() noexcept { Destroy(); }

  ObjectRing(const ObjectRing &) = delete;
  ObjectRing &operator=(const ObjectRing &) = delete;

  umx_err Init(const LocalChannelConfig &cfg = LocalChannelConfig{}) noexcept {
    Destroy();
    if (cfg.queue_depth == 0u || cfg.queue_depth > 65536u) {
      return UMX_ERR_INVALID;
    }
    const uint32_t qd = detail::LocalRoundUpPow2U32(
        cfg.queue_depth < 2u ? 2u : cfg.queue_depth);

    const uint32_t frame_align = cfg.enable_meta ? kMetaWireAlign : kObjAlign;
    const uint32_t payload_off = frame_align;
    const uint32_t meta_off = cfg.enable_meta ? kMetaOffset : 0u;
    const uint32_t raw_wire =
        meta_off + static_cast<uint32_t>(sizeof(T));
    const uint32_t raw_fb = zeroring::detail::FrameBytesRuntime(
        1u, raw_wire, frame_align, payload_off);
    const uint32_t stride_fb = detail::LocalRoundUpPow2U32(raw_fb);
    if (static_cast<uint64_t>(stride_fb) * qd >
        zeroring::detail::MpmcRingCore::kMaxBufferBytes) {
      return UMX_ERR_INVALID;
    }

    const uint32_t padded_elem_sz = stride_fb - payload_off;
    const uint32_t cap_bytes = stride_fb * qd;

    hot_.published_count.store(0u, std::memory_order_relaxed);
    hot_.notify_flags.store(0u, std::memory_order_relaxed);
    hot_.notify_topic_id.store(0u, std::memory_order_relaxed);
    hot_.active_endpoints.store(0u, std::memory_order_relaxed);
    hooks_.ctx = &hot_;
    hooks_.on_publish = &detail::OnLocalRingPublished;

    const bool is_queue = (cfg.mode == TopicMode::kQueue);
    zeroring::MpmcOptions mopt{};
    mopt.capacity_bytes = cap_bytes;
    mopt.overflow_policy = is_queue
                               ? zeroring::OverflowPolicy::kWaitAllReaders
                               : zeroring::OverflowPolicy::kDropOldest;
    mopt.retention_policy = zeroring::RetentionPolicy::kDefault;
    mopt.drop_when_no_readers = !is_queue;
    mopt.notify_hooks = &hooks_;
    mopt.memory = detail::GetLocalPalMr();

    auto *state = pal::New<CoreHolder>(mopt, padded_elem_sz, frame_align,
                                       payload_off, cfg.enable_meta);
    if (!state) return UMX_ERR_NO_MEM;
    if (state->core.arena().data() == nullptr) {
      pal::Delete(state);
      return UMX_ERR_NO_MEM;
    }

    if (is_queue) {
      state->uses_g0_queue_floor = true;
      if (state->core.attach_consumer_group(
              0u, zeroring::SubscribeStart::kOldestAvailable, /*is_strict=*/true,
              /*attach_pin=*/nullptr) != nullptr) {
        state->g0_floor_attached = true;
      }
    }

    holder_ = state;
    cfg_ = cfg;
    cfg_.queue_depth = qd;
    meta_offset_ = meta_off;
    capacity_ = qd;
    return UMX_OK;
  }

  void Destroy() noexcept {
    detail::UnbindHotHeader(&hot_);
    if (holder_) {
      if (holder_->g0_floor_attached) {
        holder_->core.detach_group(&holder_->core.groups().default_group(),
                                   /*is_subscriber=*/false);
        holder_->g0_floor_attached = false;
      }
      pal::Delete(holder_);
      holder_ = nullptr;
    }
    capacity_ = 0u;
    meta_offset_ = 0u;
  }

  bool valid() const noexcept { return holder_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }
  uint32_t capacity() const noexcept { return capacity_; }
  uint32_t SubscriberCount() const noexcept { return hot_.active_subs(); }

  template <typename U = T,
            typename std::enable_if<std::is_copy_constructible<U>::value,
                                    int>::type = 0>
  umx_err Publish(const T &value, uint64_t stamp_ns = 0u, uint16_t flags = 0u,
                  uint32_t source_id = 0u) noexcept {
    return Emplace(stamp_ns, flags, source_id, value);
  }

  template <typename U = T,
            typename std::enable_if<std::is_move_constructible<U>::value,
                                    int>::type = 0>
  umx_err Publish(T &&value, uint64_t stamp_ns = 0u, uint16_t flags = 0u,
                  uint32_t source_id = 0u) noexcept {
    return Emplace(stamp_ns, flags, source_id, std::move(value));
  }

  template <typename... Args>
  umx_err Emplace(uint64_t stamp_ns, uint16_t flags, uint32_t source_id,
                  Args &&...args) noexcept {
    if (!holder_) return UMX_ERR_INVALID;
    auto &c = holder_->core;
    uint32_t frame_pos = 0u;
    uint32_t fb = 0u;
    if (!c.try_reserve_raw(1u, frame_pos, fb)) {
      return UMX_ERR_FULL;
    }
    const uint32_t frame_off = frame_pos & c.mask();
    auto *base = static_cast<uint8_t *>(c.payload_ptr(frame_off));
    if (cfg_.enable_meta) {
      const uint64_t now_ns = pal::MonotonicTimeNs();
      detail::CompactMetaHeader m{};
      m.published_ns = now_ns;
      m.stamp_ns = (stamp_ns != 0u) ? stamp_ns : now_ns;
      m.source_id = source_id;
      m.flags = flags;
      m.reserved = 0u;
      ::memcpy(base, &m, sizeof(m));
    }
    ::new (static_cast<void *>(base + meta_offset_))
        T(std::forward<Args>(args)...);
    c.store_header(frame_off, zeroring::detail::MpmcRingCore::kKindData | 1u,
                   std::memory_order_release);
    c.on_frame_committed(1u);
    return UMX_OK;
  }

 private:
  friend class ObjectReader<T>;

  static constexpr zeroring::detail::TypeErasedDestroyRangeFn SelectDestroyFn(
      bool enable_meta) noexcept {
    if (std::is_trivially_destructible<T>::value) {
      return nullptr;
    }
    return enable_meta ? &detail::LocalDestroyObjectSlot<T, kMetaOffset>
                       : &detail::LocalDestroyObjectSlot<T, 0u>;
  }

  struct CoreHolder {
    zeroring::detail::MpmcRingCore::GroupSlot inline_groups[2]{};
    zeroring::detail::MpmcRingCore core;
    pal::Mutex floor_mu{};
    uint32_t active_strict_readers{0u};
    bool uses_g0_queue_floor{false};
    bool g0_floor_attached{false};

    CoreHolder(const zeroring::MpmcOptions &mopt, uint32_t elem_sz,
               uint32_t frame_align, uint32_t payload_off,
               bool enable_meta) noexcept
        : core(mopt, elem_sz, frame_align, payload_off,
               std::is_trivially_copyable<T>::value,
               std::is_copy_assignable<T>::value, SelectDestroyFn(enable_meta),
               inline_groups, 2u) {}
  };

  CoreHolder *holder_{nullptr};
  detail::ChannelHotHeader hot_{};
  zeroring::NotifyHooks hooks_{};
  LocalChannelConfig cfg_{};
  uint32_t capacity_{0u};
  uint32_t meta_offset_{0u};
};

/// Reader endpoint attached to a process-local `ObjectRing<T>`.
template <typename T>
class ObjectReader {
 public:
  ObjectReader() noexcept = default;
  ~ObjectReader() noexcept { Close(); }

  ObjectReader(const ObjectReader &) = delete;
  ObjectReader &operator=(const ObjectReader &) = delete;

  ObjectReader(ObjectReader &&other) noexcept
      : ring_(other.ring_),
        state_(other.state_),
        max_age_ns_(other.max_age_ns_),
        expired_count_(other.expired_count_) {
    other.ring_ = nullptr;
    other.state_ = nullptr;
    other.max_age_ns_ = 0u;
    other.expired_count_ = 0u;
  }

  ObjectReader &operator=(ObjectReader &&other) noexcept {
    if (this != &other) {
      Close();
      ring_ = other.ring_;
      state_ = other.state_;
      max_age_ns_ = other.max_age_ns_;
      expired_count_ = other.expired_count_;
      other.ring_ = nullptr;
      other.state_ = nullptr;
      other.max_age_ns_ = 0u;
      other.expired_count_ = 0u;
    }
    return *this;
  }

  umx_err Bind(ObjectRing<T> &ring,
               const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    if (!ring.valid()) return UMX_ERR_INVALID;
    if (opts.overflow != OverflowMode::kOverwrite &&
        opts.overflow != OverflowMode::kBackpressure) {
      return UMX_ERR_INVALID;
    }
    if (ring.cfg_.mode == TopicMode::kBroadcast &&
        (opts.overflow == OverflowMode::kBackpressure || opts.group_id != 0u)) {
      return UMX_ERR_MODE_MISMATCH;
    }
    if ((opts.group_id &
         zeroring::detail::ConsumerGroupTable::kExclusiveSubBit) != 0u) {
      return UMX_ERR_INVALID;
    }

    Close();

    auto *rs = pal::New<ReaderState>();
    if (!rs) return UMX_ERR_NO_MEM;

    auto &c = ring.holder_->core;
    const zeroring::SubscribeStart start =
        detail::LocalResolveStart(opts.history, ring.cfg_);
    const bool want_bp = (ring.cfg_.mode == TopicMode::kQueue) ||
                         (opts.overflow == OverflowMode::kBackpressure);
    const zeroring::DeliveryMode deliv =
        want_bp ? zeroring::DeliveryMode::kStrict
                : zeroring::DeliveryMode::kBestEffort;

    const bool use_consumer =
        !std::is_copy_assignable<T>::value || (opts.group_id != 0u);
    bool ok = false;
    if (use_consumer) {
      zeroring::ConsumerOptions copts{
          opts.group_id, start, deliv, zeroring::ConsumePolicy::kSequential};
      rs->is_subscriber = false;
      ok = c.init_consumer(copts, rs->group_id, rs->delivery_mode,
                           rs->consume_policy, rs->is_strict, rs->group,
                           rs->primary_pin);
    } else {
      zeroring::SubscriberOptions sopts{
          start, deliv, zeroring::ConsumePolicy::kSequential};
      rs->is_subscriber = true;
      rs->group = &rs->embedded_group;
      ok = c.init_subscriber(sopts, &rs->embedded_group, rs->delivery_mode,
                             rs->consume_policy, rs->is_strict, rs->primary_pin);
    }

    if (!ok) {
      pal::Delete(rs);
      if (opts.group_id != 0u && c.group_members(opts.group_id) > 0u) {
        return UMX_ERR_MODE_MISMATCH;
      }
      return UMX_ERR_NO_MEM;
    }

    if (ring.holder_->uses_g0_queue_floor && rs->is_strict) {
      pal::LockGuard<pal::Mutex> lk(ring.holder_->floor_mu);
      ++ring.holder_->active_strict_readers;
      if (ring.holder_->g0_floor_attached) {
        c.detach_group(&c.groups().default_group(), /*is_subscriber=*/false);
        ring.holder_->g0_floor_attached = false;
      }
    }

    ring.hot_.active_endpoints.fetch_add(detail::ChannelHotHeader::kSubStep,
                                         std::memory_order_acq_rel);
    ring_ = &ring;
    state_ = rs;
    expired_count_ = 0u;
    return UMX_OK;
  }

  void Close() noexcept {
    if (ring_ && state_) {
      const bool was_strict = state_->is_strict;
      ring_->holder_->core.teardown_reader(state_->pending, state_->primary_pin,
                                           state_->group, state_->is_subscriber);
      pal::Delete(state_);
      state_ = nullptr;

      if (ring_->holder_->uses_g0_queue_floor && was_strict) {
        pal::LockGuard<pal::Mutex> lk(ring_->holder_->floor_mu);
        if (ring_->holder_->active_strict_readers > 0u) {
          --ring_->holder_->active_strict_readers;
        }
        if (ring_->holder_->active_strict_readers == 0u &&
            !ring_->holder_->g0_floor_attached) {
          if (ring_->holder_->core.attach_consumer_group(
                  0u, zeroring::SubscribeStart::kOldestAvailable,
                  /*is_strict=*/true, /*attach_pin=*/nullptr) != nullptr) {
            ring_->holder_->g0_floor_attached = true;
          }
        }
      }

      ring_->hot_.active_endpoints.fetch_sub(detail::ChannelHotHeader::kSubStep,
                                             std::memory_order_acq_rel);
      ring_ = nullptr;
    } else {
      if (state_) {
        pal::Delete(state_);
        state_ = nullptr;
      }
      ring_ = nullptr;
    }
  }

  bool valid() const noexcept { return ring_ != nullptr && state_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }

  void SetMaxAgeNs(uint64_t max_age_ns) noexcept { max_age_ns_ = max_age_ns; }
  uint64_t max_age_ns() const noexcept { return max_age_ns_; }
  uint64_t expired_count() const noexcept { return expired_count_; }
  uint32_t group_id() const noexcept { return state_ ? state_->group_id : 0u; }
  bool has_backpressure() const noexcept {
    return state_ && state_->is_strict;
  }

  uint64_t dropped_count() const noexcept {
    return (state_ && state_->group)
               ? state_->group->dropped_frames.load(std::memory_order_acquire)
               : 0u;
  }

  bool HasData() const noexcept {
    return valid() &&
           detail::LocalMpmcHasData(ring_->holder_->core, state_->group);
  }

  detail::WaitChannelItem MakeWaitItem() const noexcept {
    if (!valid()) return detail::WaitChannelItem{};
    detail::WaitChannelItem item{};
    item.hot = &ring_->hot_;
    item.pred = &ObjectReader::HasDataPred;
    item.ctx = const_cast<ObjectReader *>(this);
    item.shared = false;
    return item;
  }

  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    if (!valid()) return UMX_ERR_INVALID;
    detail::WakeOptions wopts{};
    wopts.shared = false;
    return detail::WaitChannelBell(&ring_->hot_, &ObjectReader::HasDataPred,
                                   const_cast<ObjectReader *>(this), timeout_ns,
                                   wopts, cancel);
  }

  template <typename U = T,
            typename std::enable_if<std::is_copy_assignable<U>::value,
                                    int>::type = 0>
  umx_err TryRecv(T *out, SampleMeta *meta_out = nullptr) noexcept {
    return TryRecvImpl(out, meta_out, /*move_out=*/false, /*latest=*/false);
  }

  template <typename U = T,
            typename std::enable_if<std::is_copy_assignable<U>::value,
                                    int>::type = 0>
  umx_err TryRecvLatest(T *out, SampleMeta *meta_out = nullptr) noexcept {
    return TryRecvImpl(out, meta_out, /*move_out=*/false, /*latest=*/true);
  }

  template <typename U = T,
            typename std::enable_if<std::is_move_assignable<U>::value,
                                    int>::type = 0>
  umx_err TryRecvMove(T *out, SampleMeta *meta_out = nullptr) noexcept {
    return TryRecvImpl(out, meta_out, /*move_out=*/true, /*latest=*/false);
  }

  template <typename U = T,
            typename std::enable_if<std::is_move_assignable<U>::value,
                                    int>::type = 0>
  umx_err TryRecvLatestMove(T *out, SampleMeta *meta_out = nullptr) noexcept {
    return TryRecvImpl(out, meta_out, /*move_out=*/true, /*latest=*/true);
  }

  template <typename U = T,
            typename std::enable_if<std::is_copy_assignable<U>::value,
                                    int>::type = 0>
  umx_err Recv(T *out, int64_t timeout_ns = -1, SampleMeta *meta_out = nullptr,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    return RecvLoop(out, timeout_ns, meta_out, cancel, /*move_out=*/false);
  }

  template <typename U = T,
            typename std::enable_if<std::is_move_assignable<U>::value,
                                    int>::type = 0>
  umx_err RecvMove(T *out, int64_t timeout_ns = -1,
                   SampleMeta *meta_out = nullptr,
                   const std::atomic<bool> *cancel = nullptr) noexcept {
    return RecvLoop(out, timeout_ns, meta_out, cancel, /*move_out=*/true);
  }

 private:
  struct ReaderState {
    zeroring::detail::MpmcRingCore::GroupSlot embedded_group{};
    zeroring::detail::MpmcRingCore::GroupSlot *group{nullptr};
    zeroring::detail::MpmcRingCore::PinSlot *primary_pin{nullptr};
    zeroring::detail::MpmcCompactPendingFrame pending{};
    uint32_t group_id{0u};
    zeroring::DeliveryMode delivery_mode{zeroring::DeliveryMode::kAuto};
    zeroring::ConsumePolicy consume_policy{zeroring::ConsumePolicy::kSequential};
    bool is_strict{false};
    bool is_subscriber{false};
  };

  static bool HasDataPred(void *ctx) noexcept {
    return static_cast<const ObjectReader *>(ctx)->HasData();
  }

  umx_err TryRecvImpl(T *out, SampleMeta *meta_out, bool move_out,
                      bool latest) noexcept {
    if (!valid() || !out) return UMX_ERR_INVALID;
    auto &c = ring_->holder_->core;
    const bool has_meta = ring_->cfg_.enable_meta;
    const zeroring::ConsumePolicy cp =
        latest ? zeroring::ConsumePolicy::kLatest
               : zeroring::ConsumePolicy::kSequential;

    for (;;) {
      zeroring::detail::MpmcClaimedSpan span{};
      zeroring::detail::MpmcRingCore::PinSlot *pin =
          state_->is_subscriber
              ? c.claim_sub_batch_raw(state_->group, state_->primary_pin, cp,
                                      1u, span)
              : c.claim_competing_batch_raw(state_->group, state_->primary_pin,
                                            cp, state_->is_strict, 1u, span);
      if (!pin) return UMX_ERR_EMPTY;

      auto *base = static_cast<uint8_t *>(c.payload_ptr(span.first_data_off));
      SampleMeta m{};
      if (has_meta) {
        detail::CompactMetaHeader hdr{};
        ::memcpy(&hdr, base, sizeof(hdr));
        if (max_age_ns_ > 0u) {
          const uint64_t now = pal::MonotonicTimeNs();
          if (now > hdr.published_ns &&
              (now - hdr.published_ns) > max_age_ns_) {
            c.release_pin_batch(pin);
            ++expired_count_;
            continue;
          }
        }
        m.published_ns = hdr.published_ns;
        m.stamp_ns = hdr.stamp_ns;
        m.source_id = hdr.source_id;
        m.payload_len = static_cast<uint32_t>(sizeof(T));
        m.flags = hdr.flags;
      } else {
        m.payload_len = static_cast<uint32_t>(sizeof(T));
      }

      auto *obj = reinterpret_cast<T *>(base + ring_->meta_offset_);
      AssignOut(out, obj, move_out && !state_->is_subscriber);
      c.release_pin_batch(pin);
      if (meta_out) *meta_out = m;
      return UMX_OK;
    }
  }

  template <typename U = T,
            typename std::enable_if<std::is_copy_assignable<U>::value &&
                                        std::is_move_assignable<U>::value,
                                    int>::type = 0>
  static void AssignOut(T *dst, T *src, bool move_out) noexcept {
    if (move_out) {
      *dst = std::move(*src);
    } else {
      *dst = *src;
    }
  }

  template <typename U = T,
            typename std::enable_if<std::is_copy_assignable<U>::value &&
                                        !std::is_move_assignable<U>::value,
                                    int>::type = 0>
  static void AssignOut(T *dst, T *src, bool /*move_out*/) noexcept {
    *dst = *src;
  }

  template <typename U = T,
            typename std::enable_if<!std::is_copy_assignable<U>::value &&
                                        std::is_move_assignable<U>::value,
                                    int>::type = 0>
  static void AssignOut(T *dst, T *src, bool /*move_out*/) noexcept {
    *dst = std::move(*src);
  }

  umx_err RecvLoop(T *out, int64_t timeout_ns, SampleMeta *meta_out,
                   const std::atomic<bool> *cancel, bool move_out) noexcept {
    if (!valid() || !out) return UMX_ERR_INVALID;
    const bool infinite = (timeout_ns < 0);
    const uint64_t deadline =
        (timeout_ns > 0)
            ? (pal::MonotonicTimeNs() + static_cast<uint64_t>(timeout_ns))
            : 0u;
    for (;;) {
      const umx_err rc =
          TryRecvImpl(out, meta_out, move_out, /*latest=*/false);
      if (rc != UMX_ERR_EMPTY) return rc;
      if (timeout_ns == 0) return UMX_ERR_TIMEOUT;
      int64_t rem = -1;
      if (!infinite) {
        const uint64_t now = pal::MonotonicTimeNs();
        if (now >= deadline) return UMX_ERR_TIMEOUT;
        rem = static_cast<int64_t>(deadline - now);
      }
      const umx_err wrc = WaitForData(rem, cancel);
      if (wrc != UMX_OK) return wrc;
    }
  }

  ObjectRing<T> *ring_{nullptr};
  ReaderState *state_{nullptr};
  uint64_t max_age_ns_{0u};
  uint64_t expired_count_{0u};
};

}  // namespace umx
