/**
 * @file node.cc
 * Core UMX runtime: DomainContext, ProcessRegistry, lean 5-engine split
 * ChannelBacking hierarchy, single-contiguous static/dynamic allocation,
 * lazy UMX_INIT seeding, and unified lock-free Pub/Sub/Get implementations.
 */

#include <umx/node.h>

#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <atomic>
#include <new>
#include <type_traits>

#include "core/channel_header.h"
#include "core/dispatcher.h"
#include "core/wake.h"
#include <umx/detail/object_ops.h>
#include <umx_pal/pal.h>

#include <zeroring/core/config.h>
#include <zeroring/core/frame_common.h>
#include <zeroring/detail/mpmc_core.h>
#include <zeroring/slot_pubsub_ring.h>

namespace umx {

using detail::LoanBase;
using detail::PublisherBase;
using detail::RawChannelConfig;
using detail::SubscriberBase;

namespace {

// ============================================================================
// Compile-Time / Constant Limits & Helpers
// ============================================================================

#if UMX_SINGLE_CORE_MCU
constexpr uint32_t kDefaultEventRingCap = 64u;
constexpr uint32_t kStaticMpmcReaderPoolCount = 4u;
#else
constexpr uint32_t kDefaultEventRingCap = 512u;
constexpr uint32_t kStaticMpmcReaderPoolCount = 8u;
#endif

constexpr uint32_t kSnapNoActive = 0xFFFFFFFFu;
constexpr uint32_t kSnapSeqValidBit = 0x80000000u;

inline constexpr size_t AlignUpSize(size_t v, size_t a) noexcept {
  return (v + (a - 1u)) & ~(a - 1u);
}

inline uintptr_t AlignUpAddr(uintptr_t v, size_t a) noexcept {
  return (v + static_cast<uintptr_t>(a - 1u)) &
         ~static_cast<uintptr_t>(a - 1u);
}

inline uint32_t RoundUpPow2U32(uint32_t v) noexcept {
  if (v <= 1u) return 1u;
  --v;
  v |= v >> 1u;
  v |= v >> 2u;
  v |= v >> 4u;
  v |= v >> 8u;
  v |= v >> 16u;
  return v + 1u;
}

inline bool IsPow2In(uint32_t v, uint32_t lo, uint32_t hi) noexcept {
  return v >= lo && v <= hi && (v & (v - 1u)) == 0u;
}

inline bool IsValidPublicFlags(uint32_t flags) noexcept {
  return flags == 0u || flags == UMX_BACKPRESSURE || flags == UMX_LOSSLESS;
}

inline uint32_t BumpSnapSeq(detail::ChannelHotHeader *hot) noexcept {
  uint32_t cur = hot->published_count.load(std::memory_order_relaxed);
  uint32_t next = 0u;
  do {
    next = (cur + 1u) | kSnapSeqValidBit;
  } while (!hot->published_count.compare_exchange_weak(
      cur, next, std::memory_order_release, std::memory_order_relaxed));
  return next;
}

#if ZERORING_HAS_PMR
class PalMemoryResource final : public zeroring::MemoryResource {
 protected:
  void *do_allocate(size_t bytes, size_t alignment) override {
    return pal::AllocAligned(bytes, alignment);
  }
  void do_deallocate(void *p, size_t /*bytes*/, size_t /*alignment*/) override {
    pal::FreeAligned(p);
  }
  bool do_is_equal(
      const zeroring::MemoryResource &other) const noexcept override {
    return this == &other;
  }
};

struct GlobalPalMr {
  std::atomic<uint32_t> init_state{0u};
  alignas(PalMemoryResource) uint8_t raw[sizeof(PalMemoryResource)]{};

  zeroring::MemoryResource *Get() noexcept {
    if (UMX_LIKELY(init_state.load(std::memory_order_acquire) == 2u)) {
      return std::launder(reinterpret_cast<PalMemoryResource *>(raw));
    }
    uint32_t expected = 0u;
    if (init_state.compare_exchange_strong(expected, 1u,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
      ::new (raw) PalMemoryResource();
      init_state.store(2u, std::memory_order_release);
      return std::launder(reinterpret_cast<PalMemoryResource *>(raw));
    }
    while (init_state.load(std::memory_order_acquire) != 2u) {
      pal::CpuRelax();
    }
    return std::launder(reinterpret_cast<PalMemoryResource *>(raw));
  }
};

GlobalPalMr g_pal_mr;
#endif

zeroring::MemoryResource *GetUmxMemoryResource() noexcept {
#if ZERORING_HAS_PMR
  return g_pal_mr.Get();
#else
  return nullptr;
#endif
}

// Mirror of zeroring::detail::SlotPubSubSubscriberCore {core, next_seq, dropped}
// allowing SubscriberBase to stay 20 B (M3) / 32 B (x64).
struct SlotSubMirror {
  zeroring::detail::SlotPubSubRingCore *core;
  uint32_t next_seq;
  uint32_t dropped;
};

static_assert(sizeof(SlotSubMirror) ==
                  sizeof(zeroring::detail::SlotPubSubSubscriberCore),
              "SlotSubMirror size mismatch");
static_assert(
    std::is_trivially_destructible<zeroring::detail::SlotPubSubSubscriberCore>::value &&
        std::is_standard_layout<zeroring::detail::SlotPubSubSubscriberCore>::value,
    "SlotPubSubSubscriberCore must remain trivially destructible and standard-layout");

inline void SaveSlotSub(const zeroring::detail::SlotPubSubSubscriberCore &sub,
                        uint32_t *out_next_seq, uint32_t *out_dropped) noexcept {
  SlotSubMirror m{};
  ::memcpy(&m, &sub, sizeof(m));
  *out_next_seq = m.next_seq;
  *out_dropped = m.dropped;
}

inline zeroring::detail::SlotPubSubSubscriberCore RestoreSlotSub(
    zeroring::detail::SlotPubSubRingCore *core, uint32_t next_seq,
    uint32_t dropped) noexcept {
  zeroring::detail::SlotPubSubSubscriberCore sub(core,
                                                 zeroring::SubscribeStart::kTail);
  SlotSubMirror m{core, next_seq, dropped};
  ::memcpy(static_cast<void *>(&sub), &m, sizeof(m));
  return sub;
}

inline zeroring::SubscribeStart ResolveSubscribeStart(
    History req, History topic_default) noexcept {
  const History eff = (req != History::kDefault) ? req : topic_default;
  switch (eff) {
    case History::kNone:
      return zeroring::SubscribeStart::kTail;
    case History::kLatest:
      return zeroring::SubscribeStart::kLatestSample;
    case History::kAll:
      return zeroring::SubscribeStart::kOldestAvailable;
    case History::kDefault:
    default:
      return zeroring::SubscribeStart::kLatestSample;
  }
}

struct MpmcReaderState {
  zeroring::detail::MpmcRingCore::GroupSlot embedded_group{};
  zeroring::detail::MpmcRingCore::GroupSlot *group{nullptr};
  zeroring::detail::HazardPinTable::PinSlot *primary_pin{nullptr};
  bool is_strict{false};
  bool from_static_pool{false};
  std::atomic<bool> pool_in_use{false};
};

}  // namespace

namespace detail {

// ============================================================================
// Lean Non-Virtual Base & 5 Engine Types
// ============================================================================

enum class EngineKind : uint8_t {
  kSnapU32 = 0u,
  kSnapPod = 1u,
  kSnapObj = 2u,
  kSlotRing = 3u,
  kMpmcRing = 4u,
};

constexpr uint8_t kBackingStatic = (1u << 0);
constexpr uint8_t kBackingOwnsMeta = (1u << 1);

struct ChannelBacking {
  std::atomic<uint32_t> refcount{1u};
  EngineKind engine_kind{EngineKind::kSnapU32};
  uint8_t encoding{0u};
  uint8_t backing_flags{0u};
  uint8_t reserved{0u};
  const umx_topic_meta_t *meta{nullptr};
  DomainContext *domain{nullptr};
  ChannelBacking *next{nullptr};
  ChannelHotHeader hot{};

  bool is_static() const noexcept {
    return (backing_flags & kBackingStatic) != 0u;
  }

  uint32_t public_flags() const noexcept {
    return meta ? (static_cast<uint32_t>(meta->flags) & kPublicTopicFlagMask)
                : 0u;
  }

  PayloadKind payload_kind() const noexcept {
    return meta ? static_cast<PayloadKind>(meta->payload_kind)
                : PayloadKind::kFixed;
  }
};

static_assert(!std::is_polymorphic<ChannelBacking>::value,
              "ChannelBacking must have zero vptr overhead");
static_assert(sizeof(ChannelBacking) == (sizeof(void *) == 4u ? 36u : 48u),
              "ChannelBacking must be 36 B (M3) / 48 B (x86-64)");

// 1. SnapU32Channel (depth==1, !bp && !lossless, POD size<=4 && align<=4)
struct SnapU32Channel {
  ChannelBacking base{};
  std::atomic<uint32_t> value{0u};
};

static_assert(sizeof(SnapU32Channel) == (sizeof(void *) == 4u ? 40u : 56u),
              "SnapU32Channel must be 40 B (M3) / 56 B (x86-64)");

// 2. SnapPodChannel (depth==1, !bp && !lossless, POD size>4 || align>4)
struct SnapPodChannel {
  static constexpr uint32_t kSlots = UMX_SINGLE_CORE_MCU ? 3u : 4u;
  static constexpr uint32_t kVerWriting = 0x80000000u;
  static constexpr uint32_t kVerActive = 0x40000000u;
  static constexpr uint32_t kVerSeqMask = 0x3FFFFFFFu;

  ChannelBacking base{};
  std::atomic<uint32_t> active_idx{kSnapNoActive};
  std::atomic<uint32_t> ver[kSlots]{};
  uint32_t payload_size{0u};
  uint32_t slot_stride{0u};
  uint32_t word_count{0u};
  uint8_t *slots_base{nullptr};

  std::atomic<uint32_t> *SlotWords(uint32_t idx) const noexcept {
    return reinterpret_cast<std::atomic<uint32_t> *>(
        slots_base + static_cast<size_t>(idx) * slot_stride);
  }

  void WriteSlotWords(uint32_t idx, const void *src) noexcept {
    auto *dst_words = SlotWords(idx);
    const auto *src_bytes = static_cast<const uint8_t *>(src);
    const uint32_t full_words = payload_size / 4u;
    for (uint32_t w = 0u; w < full_words; ++w) {
      uint32_t v = 0u;
      ::memcpy(&v, src_bytes + w * 4u, 4u);
      dst_words[w].store(v, std::memory_order_relaxed);
    }
    const uint32_t rem = payload_size & 3u;
    if (rem != 0u) {
      uint32_t v = 0u;
      ::memcpy(&v, src_bytes + full_words * 4u, rem);
      dst_words[full_words].store(v, std::memory_order_relaxed);
    }
  }

  void ReadSlotWords(uint32_t idx, void *dst) const noexcept {
    const auto *src_words = SlotWords(idx);
    auto *dst_bytes = static_cast<uint8_t *>(dst);
    const uint32_t full_words = payload_size / 4u;
    for (uint32_t w = 0u; w < full_words; ++w) {
      const uint32_t v = src_words[w].load(std::memory_order_relaxed);
      ::memcpy(dst_bytes + w * 4u, &v, 4u);
    }
    const uint32_t rem = payload_size & 3u;
    if (rem != 0u) {
      const uint32_t v = src_words[full_words].load(std::memory_order_relaxed);
      ::memcpy(dst_bytes + full_words * 4u, &v, rem);
    }
  }

  bool AcquireWriteSlot(uint32_t *out_idx, uint32_t *out_claimed_ver) noexcept {
    for (uint32_t attempt = 0u; attempt < kSlots * 2u; ++attempt) {
      const uint32_t cur_act = active_idx.load(std::memory_order_acquire);
      for (uint32_t i = 0u; i < kSlots; ++i) {
        if (i == cur_act) continue;
        uint32_t v = ver[i].load(std::memory_order_acquire);
        if ((v & (kVerWriting | kVerActive)) != 0u) continue;
        const uint32_t next_seq = (v + 1u) & kVerSeqMask;
        const uint32_t writing_v = kVerWriting | next_seq;
        if (ver[i].compare_exchange_strong(v, writing_v,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
          *out_idx = i;
          *out_claimed_ver = writing_v;
          return true;
        }
      }
    }
    return false;
  }

  void CommitSlot(uint32_t idx, uint32_t claimed_ver, bool notify) noexcept {
    std::atomic_thread_fence(std::memory_order_release);
    const uint32_t ready_v = kVerActive | (claimed_ver & kVerSeqMask);
    ver[idx].store(ready_v, std::memory_order_release);
    const uint32_t prev = active_idx.exchange(idx, std::memory_order_acq_rel);
    if (prev != kSnapNoActive && prev != idx) {
      ver[prev].fetch_and(~kVerActive, std::memory_order_acq_rel);
    }
    (void)BumpSnapSeq(&base.hot);
    if (notify) {
      NotifyChannel(&base.hot);
    }
  }

  void DiscardSlot(uint32_t idx, uint32_t claimed_ver) noexcept {
    uint32_t expected = claimed_ver;
    (void)ver[idx].compare_exchange_strong(expected, claimed_ver & kVerSeqMask,
                                           std::memory_order_acq_rel,
                                           std::memory_order_relaxed);
  }

  bool ReadLatest(void *dst) const noexcept {
    for (uint32_t spin = 0u;; ++spin) {
      const uint32_t idx = active_idx.load(std::memory_order_acquire);
      if (idx == kSnapNoActive || idx >= kSlots) {
        return false;
      }
      const uint32_t v1 = ver[idx].load(std::memory_order_acquire);
      if ((v1 & kVerWriting) != 0u) {
        if ((spin & 7u) == 7u) pal::PauseOrYield();
        continue;
      }
      ReadSlotWords(idx, dst);
      std::atomic_thread_fence(std::memory_order_acquire);
      const uint32_t v2 = ver[idx].load(std::memory_order_acquire);
      if (v1 == v2 && (v2 & kVerWriting) == 0u) {
        return true;
      }
      if ((spin & 7u) == 7u) {
        pal::PauseOrYield();
      }
    }
  }
};

// 3. SnapObjChannel (depth==1, !bp && !lossless, non-trivial copyable T)
struct SnapObjChannel {
  static constexpr uint32_t kInlineSlots = UMX_SINGLE_CORE_MCU ? 3u : 4u;
#if !UMX_SINGLE_CORE_MCU
  static constexpr uint32_t kOverflowCount = 60u;
#else
  static constexpr uint32_t kOverflowCount = 0u;
#endif
  static constexpr uint32_t kWriting = 0x80000000u;
  static constexpr uint32_t kActive = 0x40000000u;
  static constexpr uint32_t kHasObj = 0x20000000u;
  static constexpr uint32_t kRefMask = 0x1FFFFFFFu;

  struct ObjSlotCtrl {
    std::atomic<uint32_t> state{0u};
  };

  ChannelBacking base{};
  std::atomic<uint32_t> active_idx{kSnapNoActive};
  ObjSlotCtrl inline_ctrl[kInlineSlots]{};
  const ObjectTypeOps *ops{nullptr};
  uint32_t payload_size{0u};
  uint32_t payload_align{1u};
  uint32_t slot_stride{0u};
  uint8_t *inline_slots_base{nullptr};
#if !UMX_SINGLE_CORE_MCU
  std::atomic<void *> overflow_blocks[kOverflowCount]{};
  uint32_t overflow_payload_off{0u};
#endif

  ObjSlotCtrl *CtrlAt(uint32_t idx) const noexcept {
    if (idx < kInlineSlots) {
      return const_cast<ObjSlotCtrl *>(&inline_ctrl[idx]);
    }
#if !UMX_SINGLE_CORE_MCU
    const uint32_t ov = idx - kInlineSlots;
    if (ov < kOverflowCount) {
      void *blk = overflow_blocks[ov].load(std::memory_order_acquire);
      return static_cast<ObjSlotCtrl *>(blk);
    }
#endif
    return nullptr;
  }

  void *PayloadAt(uint32_t idx) const noexcept {
    if (idx < kInlineSlots) {
      return inline_slots_base + static_cast<size_t>(idx) * slot_stride;
    }
#if !UMX_SINGLE_CORE_MCU
    const uint32_t ov = idx - kInlineSlots;
    if (ov < kOverflowCount) {
      void *blk = overflow_blocks[ov].load(std::memory_order_acquire);
      return blk ? static_cast<uint8_t *>(blk) + overflow_payload_off : nullptr;
    }
#endif
    return nullptr;
  }

  bool AcquireWriteSlot(uint32_t *out_idx) noexcept {
    const uint32_t max_scan =
        (base.is_static() || kOverflowCount == 0u)
            ? kInlineSlots
            : (kInlineSlots + kOverflowCount);
    for (uint32_t i = 0u; i < max_scan; ++i) {
      if (i == active_idx.load(std::memory_order_acquire)) continue;
      ObjSlotCtrl *ctrl = CtrlAt(i);
      if (!ctrl) {
#if !UMX_SINGLE_CORE_MCU
        if (!base.is_static() && i >= kInlineSlots) {
          const uint32_t ov = i - kInlineSlots;
          const size_t blk_align =
              std::max<size_t>(alignof(ObjSlotCtrl), payload_align);
          const size_t blk_size = overflow_payload_off + slot_stride;
          void *blk = pal::AllocAligned(blk_size, blk_align);
          if (!blk) return false;
          auto *ov_ctrl = ::new (blk) ObjSlotCtrl();
          ov_ctrl->state.store(kWriting, std::memory_order_relaxed);
          void *expected = nullptr;
          if (overflow_blocks[ov].compare_exchange_strong(
                  expected, blk, std::memory_order_acq_rel,
                  std::memory_order_acquire)) {
            *out_idx = i;
            return true;
          }
          pal::FreeAligned(blk);
          // Retry newly installed slot controlled by peer below:
          ctrl = CtrlAt(i);
          if (!ctrl) continue;
        } else {
          continue;
        }
#else
        continue;
#endif
      }
      uint32_t s = ctrl->state.load(std::memory_order_acquire);
      if ((s & (kWriting | kActive | kRefMask)) != 0u) continue;
      if (ctrl->state.compare_exchange_strong(s, s | kWriting,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
        if ((s & kHasObj) != 0u && ops && ops->destroy) {
          ops->destroy(PayloadAt(i));
          ctrl->state.store(kWriting, std::memory_order_release);
        }
        *out_idx = i;
        return true;
      }
    }
    return false;
  }

  void RetireSlot(uint32_t idx) noexcept {
    ObjSlotCtrl *ctrl = CtrlAt(idx);
    if (!ctrl) return;
    uint32_t cur = ctrl->state.load(std::memory_order_acquire);
    for (;;) {
      const uint32_t cleared = cur & ~kActive;
      if ((cleared & (kWriting | kRefMask)) == 0u &&
          (cleared & kHasObj) != 0u) {
        const uint32_t claim = cleared | kWriting;
        if (ctrl->state.compare_exchange_weak(cur, claim,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          if (ops && ops->destroy) {
            ops->destroy(PayloadAt(idx));
          }
          ctrl->state.store(0u, std::memory_order_release);
          return;
        }
      } else {
        if (ctrl->state.compare_exchange_weak(cur, cleared,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          return;
        }
      }
    }
  }

  void PublishSlot(uint32_t idx, bool notify) noexcept {
    ObjSlotCtrl *ctrl = CtrlAt(idx);
    ctrl->state.store(kActive | kHasObj, std::memory_order_release);
    const uint32_t prev = active_idx.exchange(idx, std::memory_order_acq_rel);
    if (prev != kSnapNoActive && prev != idx) {
      RetireSlot(prev);
    }
    (void)BumpSnapSeq(&base.hot);
    if (notify) {
      NotifyChannel(&base.hot);
    }
  }

  bool AcquireReadPin(uint32_t *out_idx) noexcept {
    for (uint32_t spin = 0u;; ++spin) {
      const uint32_t idx = active_idx.load(std::memory_order_acquire);
      if (idx == kSnapNoActive) return false;
      ObjSlotCtrl *ctrl = CtrlAt(idx);
      if (!ctrl) continue;
      uint32_t s = ctrl->state.load(std::memory_order_acquire);
      while ((s & (kActive | kHasObj)) == (kActive | kHasObj) &&
             (s & kWriting) == 0u && (s & kRefMask) < kRefMask) {
        if (ctrl->state.compare_exchange_weak(s, s + 1u,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          *out_idx = idx;
          return true;
        }
      }
      if ((spin & 7u) == 7u) {
        pal::PauseOrYield();
      }
    }
  }

  void UnpinSlot(uint32_t idx) noexcept {
    ObjSlotCtrl *ctrl = CtrlAt(idx);
    if (!ctrl) return;
    uint32_t cur = ctrl->state.load(std::memory_order_acquire);
    for (;;) {
      const uint32_t refs = cur & kRefMask;
      const uint32_t dec = (cur & ~kRefMask) | (refs > 0u ? (refs - 1u) : 0u);
      if ((dec & (kActive | kWriting | kRefMask)) == 0u &&
          (dec & kHasObj) != 0u) {
        const uint32_t claim = dec | kWriting;
        if (ctrl->state.compare_exchange_weak(cur, claim,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          if (ops && ops->destroy) {
            ops->destroy(PayloadAt(idx));
          }
          ctrl->state.store(0u, std::memory_order_release);
          return;
        }
      } else {
        if (ctrl->state.compare_exchange_weak(cur, dec,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          return;
        }
      }
    }
  }

  void DiscardSlot(uint32_t idx, bool constructed) noexcept {
    ObjSlotCtrl *ctrl = CtrlAt(idx);
    if (!ctrl) return;
    if (constructed && ops && ops->destroy) {
      ops->destroy(PayloadAt(idx));
    }
    ctrl->state.store(0u, std::memory_order_release);
  }

  ~SnapObjChannel() noexcept {
    for (uint32_t i = 0u; i < kInlineSlots; ++i) {
      if ((inline_ctrl[i].state.load(std::memory_order_acquire) & kHasObj) !=
              0u &&
          ops && ops->destroy) {
        ops->destroy(PayloadAt(i));
      }
    }
#if !UMX_SINGLE_CORE_MCU
    for (uint32_t ov = 0u; ov < kOverflowCount; ++ov) {
      void *blk = overflow_blocks[ov].load(std::memory_order_acquire);
      if (blk) {
        auto *ctrl = static_cast<ObjSlotCtrl *>(blk);
        if ((ctrl->state.load(std::memory_order_acquire) & kHasObj) != 0u &&
            ops && ops->destroy) {
          ops->destroy(static_cast<uint8_t *>(blk) + overflow_payload_off);
        }
        pal::FreeAligned(blk);
      }
    }
#endif
  }
};

// 4. SlotRingChannel (depth>1 or kBytes, flags==0, POD)
struct SlotRingChannel {
  ChannelBacking base{};
  zeroring::detail::SlotPubSubRingCore slot_core;
  uint32_t max_user_bytes{0u};

  SlotRingChannel(const zeroring::SlotPubSubOptions &sopt, uint32_t elem_sz,
                  uint32_t elem_align, bool var_len, uint32_t max_bytes) noexcept
      : slot_core(sopt, elem_sz, elem_align, var_len),
        max_user_bytes(max_bytes) {}
};

// 5. MpmcRingChannel (kFixed/kBytes/kObject, queued or UMX_BACKPRESSURE/UMX_LOSSLESS)
struct MpmcRingChannel {
  ChannelBacking base{};
  zeroring::detail::MpmcRingCore::GroupSlot inline_groups[2]{};
  zeroring::detail::MpmcRingCore mpmc_core;
  const ObjectTypeOps *ops{nullptr};
  MpmcReaderState *static_reader_pool{nullptr};
  uint32_t static_reader_pool_count{0u};
  std::atomic<uint32_t> active_move_sub{0u};
  uint32_t active_strict_readers{0u};
  uint32_t max_user_bytes{0u};
  bool uses_g0_floor{false};
  bool g0_floor_attached{false};

  MpmcRingChannel(const zeroring::MpmcOptions &mopt, uint32_t elem_sz,
                  uint32_t frame_align, uint32_t payload_off,
                  const ObjectTypeOps *type_ops) noexcept
      : mpmc_core(mopt, elem_sz, frame_align, payload_off,
                  /*is_trivially_copyable=*/(type_ops == nullptr),
                  type_ops ? type_ops->is_copyable : true,
                  type_ops ? type_ops->destroy_range : nullptr, inline_groups,
                  2u),
        ops(type_ops) {}
};

// ============================================================================
// Domain & Process-Wide Registry
// ============================================================================

struct DomainContext {
  char name[kMaxDomainLength + 1u]{};
  std::atomic<uint32_t> node_refcount{1u};
  std::atomic<uint32_t> live_refcount{1u};
  ChannelBacking *channels_head{nullptr};
  NotifyHub *notify_hub{nullptr};
  uint32_t hub_id{0u};
  DispatcherMode dispatcher_mode{DispatcherMode::kLazy};
  bool owns_hub{false};
  DomainContext *next{nullptr};
};

}  // namespace detail

namespace {

using namespace detail;

struct ProcessRegistry {
  pal::Mutex mu{};
  DomainContext *domains_head{nullptr};
};

ProcessRegistry g_registry;

struct DefaultNodeStorage {
  std::atomic<uint32_t> state{0u};  // 0=uninit, 1=initing, 2=ready, 3=destroyed
  alignas(Node) uint8_t buf[sizeof(Node)]{};
};

DefaultNodeStorage g_default_node;

#if !UMX_SINGLE_CORE_MCU
void AtExitDestroyDefaultNode() noexcept {
  uint32_t st = g_default_node.state.load(std::memory_order_acquire);
  if (st == 2u && g_default_node.state.compare_exchange_strong(
                      st, 3u, std::memory_order_acq_rel,
                      std::memory_order_acquire)) {
    reinterpret_cast<Node *>(g_default_node.buf)->~Node();
  }
}
#endif

// ============================================================================
// Allocation, Retain, Destruction & MpmcReader Pool Helpers
// ============================================================================

inline void RetainDomainStorage(DomainContext *d) noexcept {
  if (d) {
    d->live_refcount.fetch_add(1u, std::memory_order_relaxed);
  }
}

void ReleaseDomainStorage(DomainContext *d) noexcept {
  if (!d) return;
  if (d->live_refcount.fetch_sub(1u, std::memory_order_acq_rel) != 1u) {
    return;
  }
  NotifyHub *hub = d->owns_hub ? d->notify_hub : nullptr;
  if (hub) {
    hub->Shutdown();
    pal::Delete(hub);
  }
  pal::Delete(d);
}

inline void RetainBacking(ChannelBacking *b) noexcept {
  if (b) {
    b->refcount.fetch_add(1u, std::memory_order_relaxed);
  }
}

void DestroyChannelBacking(ChannelBacking *b) noexcept {
  if (!b) return;
  DomainContext *dom = b->domain;
  if (dom && dom->notify_hub) {
    dom->notify_hub->UnbindTopicSlot(&b->hot);
  }
  const bool is_static = b->is_static();
  switch (b->engine_kind) {
    case EngineKind::kSnapU32:
      reinterpret_cast<SnapU32Channel *>(b)->~SnapU32Channel();
      break;
    case EngineKind::kSnapPod:
      reinterpret_cast<SnapPodChannel *>(b)->~SnapPodChannel();
      break;
    case EngineKind::kSnapObj:
      reinterpret_cast<SnapObjChannel *>(b)->~SnapObjChannel();
      break;
    case EngineKind::kSlotRing:
      reinterpret_cast<SlotRingChannel *>(b)->~SlotRingChannel();
      break;
    case EngineKind::kMpmcRing:
      reinterpret_cast<MpmcRingChannel *>(b)->~MpmcRingChannel();
      break;
  }
  if (!is_static) {
    pal::FreeAligned(b);
  }
  if (dom) {
    ReleaseDomainStorage(dom);
  }
}

inline void ReleaseBacking(ChannelBacking *b) noexcept {
  if (b && b->refcount.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
    DestroyChannelBacking(b);
  }
}

inline zeroring::detail::MpmcRingCore *GetMpmcCore(ChannelBacking *b) noexcept {
  if (!b || b->engine_kind != EngineKind::kMpmcRing) return nullptr;
  return &reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
}

MpmcReaderState *AllocMpmcReader(ChannelBacking *b) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (b->is_static() && m->static_reader_pool != nullptr) {
    for (uint32_t i = 0u; i < m->static_reader_pool_count; ++i) {
      bool expected = false;
      if (m->static_reader_pool[i].pool_in_use.compare_exchange_strong(
              expected, true, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        MpmcReaderState *rs = &m->static_reader_pool[i];
        rs->group = nullptr;
        rs->primary_pin = nullptr;
        rs->is_strict = false;
        rs->from_static_pool = true;
        return rs;
      }
    }
    return nullptr;
  }
  auto *rs = pal::New<MpmcReaderState>();
  if (rs) {
    rs->from_static_pool = false;
  }
  return rs;
}

void FreeMpmcReader(MpmcReaderState *rs) noexcept {
  if (!rs) return;
  if (rs->from_static_pool) {
    rs->group = nullptr;
    rs->primary_pin = nullptr;
    rs->pool_in_use.store(false, std::memory_order_release);
  } else {
    pal::Delete(rs);
  }
}

// ============================================================================
// Single Contiguous Engine Layout Computation & Construction
// ============================================================================

struct EngineLayoutPlan {
  EngineKind kind{EngineKind::kSnapU32};
  size_t block_align{8u};
  size_t data_off{0u};
  size_t pool_off{0u};
  size_t meta_off{0u};
  size_t name_off{0u};
  size_t total_bytes{0u};

  uint32_t max_user_bytes{0u};
  uint32_t snap_slot_stride{0u};
  uint32_t snap_word_count{0u};

  zeroring::SlotPubSubOptions slot_opt{};
  size_t slot_ext_bytes{0u};

  uint32_t mpmc_cap_bytes{0u};
  uint32_t mpmc_elem_size{0u};
  uint32_t mpmc_frame_align{0u};
  uint32_t mpmc_payload_off{0u};
#if !UMX_SINGLE_CORE_MCU
  uint32_t obj_ov_payload_off{0u};
#endif
};

umx_err ValidateRawConfig(const char *path, const RawChannelConfig &cfg) noexcept {
  if (!path || !ValidateTopicName(path)) return UMX_ERR_INVALID;
  if (cfg.depth == 0u) return UMX_ERR_INVALID;
  if (!IsValidPublicFlags(cfg.flags)) return UMX_ERR_INVALID;
  if (!IsPow2In(cfg.payload_align, 1u, 4096u)) return UMX_ERR_INVALID;

  if (cfg.payload_kind == PayloadKind::kBytes) {
    if (cfg.payload_size != 0u || cfg.depth > (1u << 29u)) {
      return UMX_ERR_INVALID;
    }
  } else if (cfg.payload_kind == PayloadKind::kFixed) {
    if (cfg.payload_size == 0u) return UMX_ERR_INVALID;
  } else if (cfg.payload_kind == PayloadKind::kObject) {
    if (cfg.payload_size == 0u || !cfg.object_ops) return UMX_ERR_INVALID;
    if (cfg.depth == 1u && cfg.flags == 0u && !cfg.object_ops->is_copyable) {
      return UMX_ERR_UNSUPPORTED;
    }
  } else {
    return UMX_ERR_INVALID;
  }
  return UMX_OK;
}

EngineKind SelectEngineKind(const RawChannelConfig &cfg) noexcept {
  if (cfg.payload_kind == PayloadKind::kObject) {
    return (cfg.depth == 1u && cfg.flags == 0u) ? EngineKind::kSnapObj
                                                : EngineKind::kMpmcRing;
  }
  if (cfg.payload_kind == PayloadKind::kFixed) {
    if (cfg.depth == 1u && cfg.flags == 0u) {
      return (cfg.payload_size <= 4u && cfg.payload_align <= 4u)
                 ? EngineKind::kSnapU32
                 : EngineKind::kSnapPod;
    }
    return (cfg.flags == 0u) ? EngineKind::kSlotRing : EngineKind::kMpmcRing;
  }
  // kBytes
  return (cfg.flags == 0u) ? EngineKind::kSlotRing : EngineKind::kMpmcRing;
}

bool BuildEngineLayoutPlan(const RawChannelConfig &cfg, bool is_static,
                           size_t path_buf_len, EngineLayoutPlan *out) noexcept {
  EngineLayoutPlan p{};
  p.kind = SelectEngineKind(cfg);
  size_t cur = 0u;
  size_t align = 1u;

  switch (p.kind) {
    case EngineKind::kSnapU32: {
      align = alignof(SnapU32Channel);
      cur = sizeof(SnapU32Channel);
      p.max_user_bytes = cfg.payload_size;
      break;
    }
    case EngineKind::kSnapPod: {
      const uint32_t slot_align =
          cfg.payload_align < 4u ? 4u : cfg.payload_align;
      p.snap_word_count = (cfg.payload_size + 3u) / 4u;
      const size_t raw_slot =
          static_cast<size_t>(p.snap_word_count) * sizeof(std::atomic<uint32_t>);
      p.snap_slot_stride =
          static_cast<uint32_t>(AlignUpSize(raw_slot, slot_align));
      align = std::max(alignof(SnapPodChannel), static_cast<size_t>(slot_align));
      cur = AlignUpSize(sizeof(SnapPodChannel), slot_align);
      p.data_off = cur;
      cur += static_cast<size_t>(SnapPodChannel::kSlots) * p.snap_slot_stride;
      p.max_user_bytes = cfg.payload_size;
      break;
    }
    case EngineKind::kSnapObj: {
      const uint32_t slot_align = cfg.payload_align;
      p.snap_slot_stride =
          static_cast<uint32_t>(AlignUpSize(cfg.payload_size, slot_align));
      align = std::max(alignof(SnapObjChannel), static_cast<size_t>(slot_align));
      cur = AlignUpSize(sizeof(SnapObjChannel), slot_align);
      p.data_off = cur;
      cur += static_cast<size_t>(SnapObjChannel::kInlineSlots) *
             p.snap_slot_stride;
      p.max_user_bytes = cfg.payload_size;
#if !UMX_SINGLE_CORE_MCU
      p.obj_ov_payload_off = static_cast<uint32_t>(
          AlignUpSize(sizeof(SnapObjChannel::ObjSlotCtrl), slot_align));
#endif
      break;
    }
    case EngineKind::kSlotRing: {
      const bool is_bytes = (cfg.payload_kind == PayloadKind::kBytes);
      if (is_bytes) {
        uint32_t gran = cfg.payload_align < 32u ? 32u : cfg.payload_align;
        gran = RoundUpPow2U32(gran);
        uint32_t caps = static_cast<uint32_t>((cfg.depth + gran - 1u) / gran);
        if (caps < 4u) caps = 4u;
        p.slot_opt.capacity = RoundUpPow2U32(caps);
        p.slot_opt.granule_bytes = gran;
      } else {
        p.slot_opt.capacity = cfg.depth < 2u ? 2u : RoundUpPow2U32(cfg.depth);
      }
      p.slot_opt.enable_notify = false;
      p.slot_opt.notify_hooks = nullptr;

      const uint32_t elem_sz = is_bytes ? 1u : cfg.payload_size;
      const auto layout = zeroring::detail::SlotPubSubRingCore::ComputeLayout(
          p.slot_opt, elem_sz, cfg.payload_align, is_bytes);
      const size_t ext_align = std::max(
          std::max<size_t>(alignof(void *),
                           std::max<size_t>(cfg.payload_align, layout.data_align)),
          static_cast<size_t>(zeroring::kCacheLineSize));
      align = std::max(alignof(SlotRingChannel), ext_align);
      cur = AlignUpSize(sizeof(SlotRingChannel), ext_align);
      p.data_off = cur;
      p.slot_ext_bytes = layout.total_bytes;
      cur += p.slot_ext_bytes;
      p.max_user_bytes =
          is_bytes ? (((p.slot_opt.capacity >> 1u) * p.slot_opt.granule_bytes) -
                      static_cast<uint32_t>(sizeof(uint32_t)))
                   : cfg.payload_size;
      break;
    }
    case EngineKind::kMpmcRing: {
      const bool is_bytes = (cfg.payload_kind == PayloadKind::kBytes);
      p.mpmc_frame_align = std::max<uint32_t>(
          cfg.payload_align,
          static_cast<uint32_t>(zeroring::kDefaultFrameAlign));
      p.mpmc_payload_off = p.mpmc_frame_align;

      if (is_bytes) {
        p.mpmc_elem_size = 1u;
        const size_t min_cap = std::max<size_t>(
            static_cast<size_t>(p.mpmc_frame_align) * 4u, cfg.depth);
        zeroring::MpmcOptions mopt{};
        mopt.capacity_bytes = min_cap;
        p.mpmc_cap_bytes = zeroring::detail::MpmcRingCore::NormalizeCapacityBytes(
            mopt, 1u, p.mpmc_frame_align, p.mpmc_payload_off);
        p.max_user_bytes =
            static_cast<uint32_t>(p.mpmc_cap_bytes - p.mpmc_payload_off);
      } else {
        const uint32_t qd_pow2 =
            RoundUpPow2U32(cfg.depth < 2u ? 2u : cfg.depth);
        const uint32_t raw_fb = zeroring::detail::FrameBytesRuntime(
            1u, cfg.payload_size, p.mpmc_frame_align, p.mpmc_payload_off);
        const uint32_t stride_fb = RoundUpPow2U32(raw_fb);
        if (static_cast<uint64_t>(stride_fb) * qd_pow2 >
            zeroring::detail::MpmcRingCore::kMaxBufferBytes) {
          return false;
        }
        p.mpmc_elem_size = stride_fb - p.mpmc_payload_off;
        p.mpmc_cap_bytes = stride_fb * qd_pow2;
        p.max_user_bytes = cfg.payload_size;
      }

#if ZERORING_HAS_PMR
      const bool embed_arena = is_static;
#else
      const bool embed_arena = true;
#endif
      const size_t base_struct_sz = sizeof(MpmcRingChannel);
      const size_t base_struct_al = alignof(MpmcRingChannel);
      align = base_struct_al;
      cur = base_struct_sz;
      if (embed_arena) {
        const size_t arena_al = std::max<size_t>(
            std::max<size_t>(p.mpmc_frame_align, alignof(std::max_align_t)),
            static_cast<size_t>(zeroring::kCacheLineSize));
        align = std::max(align, arena_al);
        cur = AlignUpSize(cur, arena_al);
        p.data_off = cur;
        cur += p.mpmc_cap_bytes;
      }

      if (is_static) {
        cur = AlignUpSize(cur, alignof(MpmcReaderState));
        p.pool_off = cur;
        cur += kStaticMpmcReaderPoolCount * sizeof(MpmcReaderState);
        align = std::max(align, alignof(MpmcReaderState));
      }
      break;
    }
  }

  if (cfg.static_meta == nullptr) {
    cur = AlignUpSize(cur, alignof(umx_topic_meta_t));
    p.meta_off = cur;
    cur += sizeof(umx_topic_meta_t);
    p.name_off = cur;
    cur += path_buf_len;
    align = std::max(align, alignof(umx_topic_meta_t));
  }

  p.block_align = align;
  p.total_bytes = cur;
  *out = p;
  return true;
}

bool SeedInitialValue(ChannelBacking *b, umx_init_fn_t init_fn,
                      const RawChannelConfig &cfg) noexcept {
  if (!init_fn) return true;

  switch (b->engine_kind) {
    case EngineKind::kSnapU32: {
      auto *s = reinterpret_cast<SnapU32Channel *>(b);
      uint32_t val = 0u;
      init_fn(&val);
      s->value.store(val, std::memory_order_release);
      (void)BumpSnapSeq(&b->hot);
      return true;
    }
    case EngineKind::kSnapPod: {
      auto *s = reinterpret_cast<SnapPodChannel *>(b);
      uint32_t idx = 0u;
      uint32_t cver = 0u;
      if (!s->AcquireWriteSlot(&idx, &cver)) return false;
      alignas(16) uint8_t sbo[128]{};
      void *tmp = sbo;
      void *heap_tmp = nullptr;
      if (cfg.payload_size > sizeof(sbo) || cfg.payload_align > 16u) {
        heap_tmp = pal::AllocAligned(cfg.payload_size, cfg.payload_align);
        if (!heap_tmp) {
          s->DiscardSlot(idx, cver);
          return false;
        }
        ::memset(heap_tmp, 0, cfg.payload_size);
        tmp = heap_tmp;
      }
      init_fn(tmp);
      s->WriteSlotWords(idx, tmp);
      if (heap_tmp) pal::FreeAligned(heap_tmp);
      s->CommitSlot(idx, cver, /*notify=*/false);
      return true;
    }
    case EngineKind::kSnapObj: {
      auto *s = reinterpret_cast<SnapObjChannel *>(b);
      uint32_t idx = 0u;
      if (!s->AcquireWriteSlot(&idx)) return false;
      init_fn(s->PayloadAt(idx));
      s->PublishSlot(idx, /*notify=*/false);
      return true;
    }
    case EngineKind::kSlotRing: {
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      alignas(16) uint8_t sbo[128]{};
      void *tmp = sbo;
      void *heap_tmp = nullptr;
      if (cfg.payload_size > sizeof(sbo) || cfg.payload_align > 16u) {
        heap_tmp = pal::AllocAligned(cfg.payload_size, cfg.payload_align);
        if (!heap_tmp) return false;
        ::memset(heap_tmp, 0, cfg.payload_size);
        tmp = heap_tmp;
      }
      init_fn(tmp);
      const bool ok = r->slot_core.try_publish_fixed_raw(tmp, cfg.payload_size);
      if (heap_tmp) pal::FreeAligned(heap_tmp);
      return ok;
    }
    case EngineKind::kMpmcRing: {
      auto *c = GetMpmcCore(b);
      uint32_t pos = 0u;
      uint32_t fb = 0u;
      if (!c->try_reserve_raw(1u, pos, fb)) return false;
      const uint32_t frame_off = pos & c->mask();
      init_fn(c->payload_ptr(frame_off));
      c->store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                      std::memory_order_release);
      c->on_frame_committed(1u);
      return true;
    }
  }
  return false;
}

ChannelBacking *CreateEngineChannel(DomainContext *domain, const char *path,
                                    const RawChannelConfig &cfg,
                                    void *static_buf, size_t static_bytes,
                                    umx_err *out_err) noexcept {
  const bool is_static = (static_buf != nullptr);
  const size_t path_len = ::strlen(path);

  EngineLayoutPlan plan{};
  if (!BuildEngineLayoutPlan(cfg, is_static, path_len + 1u, &plan)) {
    if (out_err) *out_err = UMX_ERR_INVALID;
    return nullptr;
  }

  void *base_mem = nullptr;
  if (is_static) {
    const uintptr_t raw_addr = reinterpret_cast<uintptr_t>(static_buf);
    const uintptr_t aligned_addr = AlignUpAddr(raw_addr, plan.block_align);
    const size_t align_pad = static_cast<size_t>(aligned_addr - raw_addr);
    if (static_bytes < align_pad ||
        (static_bytes - align_pad) < plan.total_bytes) {
      if (out_err) *out_err = UMX_ERR_NO_MEM;
      return nullptr;
    }
    base_mem = reinterpret_cast<void *>(aligned_addr);
    ::memset(base_mem, 0, plan.total_bytes);
  } else {
    base_mem = pal::AllocAligned(plan.total_bytes, plan.block_align);
    if (!base_mem) {
      if (out_err) *out_err = UMX_ERR_NO_MEM;
      return nullptr;
    }
    ::memset(base_mem, 0, plan.total_bytes);
  }

  auto *raw_bytes = static_cast<uint8_t *>(base_mem);
  const umx_topic_meta_t *meta_ptr = cfg.static_meta;
  uint8_t bflags = is_static ? kBackingStatic : 0u;
  if (!meta_ptr) {
    auto *dyn_meta =
        reinterpret_cast<umx_topic_meta_t *>(raw_bytes + plan.meta_off);
    char *name_dst = reinterpret_cast<char *>(raw_bytes + plan.name_off);
    ::memcpy(name_dst, path, path_len + 1u);
    dyn_meta->name = name_dst;
    dyn_meta->type_hash = cfg.type_hash;
    dyn_meta->payload_size = cfg.payload_size;
    dyn_meta->depth = cfg.depth;
    dyn_meta->payload_align = static_cast<uint16_t>(cfg.payload_align);
    dyn_meta->payload_kind = static_cast<uint8_t>(cfg.payload_kind);
    dyn_meta->flags = static_cast<uint8_t>(cfg.flags);
    dyn_meta->init_fn = cfg.init_fn;
    meta_ptr = dyn_meta;
    bflags |= kBackingOwnsMeta;
  }

  ChannelBacking *b = nullptr;
  const bool is_lossless = (cfg.flags == UMX_LOSSLESS);

  switch (plan.kind) {
    case EngineKind::kSnapU32: {
      auto *s = ::new (base_mem) SnapU32Channel();
      b = &s->base;
      break;
    }
    case EngineKind::kSnapPod: {
      auto *s = ::new (base_mem) SnapPodChannel();
      s->payload_size = cfg.payload_size;
      s->slot_stride = plan.snap_slot_stride;
      s->word_count = plan.snap_word_count;
      s->slots_base = raw_bytes + plan.data_off;
      for (uint32_t i = 0u; i < SnapPodChannel::kSlots; ++i) {
        auto *w = s->SlotWords(i);
        for (uint32_t k = 0u; k < s->word_count; ++k) {
          ::new (&w[k]) std::atomic<uint32_t>(0u);
        }
      }
      b = &s->base;
      break;
    }
    case EngineKind::kSnapObj: {
      auto *s = ::new (base_mem) SnapObjChannel();
      s->ops = cfg.object_ops;
      s->payload_size = cfg.payload_size;
      s->payload_align = cfg.payload_align;
      s->slot_stride = plan.snap_slot_stride;
      s->inline_slots_base = raw_bytes + plan.data_off;
#if !UMX_SINGLE_CORE_MCU
      s->overflow_payload_off = plan.obj_ov_payload_off;
#endif
      b = &s->base;
      break;
    }
    case EngineKind::kSlotRing: {
      zeroring::SlotPubSubOptions sopt = plan.slot_opt;
      sopt.external_buffer = raw_bytes + plan.data_off;
      sopt.external_bytes = plan.slot_ext_bytes;
      const bool is_bytes = (cfg.payload_kind == PayloadKind::kBytes);
      auto *r = ::new (base_mem) SlotRingChannel(
          sopt, is_bytes ? 1u : cfg.payload_size, cfg.payload_align, is_bytes,
          plan.max_user_bytes);
      if (is_bytes) {
        r->max_user_bytes =
            static_cast<uint32_t>(r->slot_core.max_var_payload_bytes());
      }
      b = &r->base;
      break;
    }
    case EngineKind::kMpmcRing: {
#if ZERORING_HAS_PMR
      const bool embed_arena = is_static;
#else
      const bool embed_arena = true;
#endif
      zeroring::MpmcOptions mopt{};
      mopt.capacity_bytes = plan.mpmc_cap_bytes;
      mopt.overflow_policy = is_lossless ? zeroring::OverflowPolicy::kWaitAllReaders
                                         : zeroring::OverflowPolicy::kDropOldest;
      mopt.retention_policy = zeroring::RetentionPolicy::kDefault;
      mopt.drop_when_no_readers = false;
      mopt.notify_hooks = nullptr;
      mopt.memory = GetUmxMemoryResource();
      if (embed_arena) {
        mopt.external_buffer = raw_bytes + plan.data_off;
        mopt.external_bytes = plan.mpmc_cap_bytes;
      }

      auto *m = ::new (base_mem) MpmcRingChannel(
          mopt, plan.mpmc_elem_size, plan.mpmc_frame_align,
          plan.mpmc_payload_off, cfg.object_ops);
      if (m->mpmc_core.arena().data() == nullptr) {
        m->~MpmcRingChannel();
        if (!is_static) pal::FreeAligned(base_mem);
        if (out_err) *out_err = UMX_ERR_NO_MEM;
        return nullptr;
      }
      m->max_user_bytes = plan.max_user_bytes;
      if (is_static) {
        m->static_reader_pool =
            reinterpret_cast<MpmcReaderState *>(raw_bytes + plan.pool_off);
        m->static_reader_pool_count = kStaticMpmcReaderPoolCount;
        for (uint32_t i = 0u; i < kStaticMpmcReaderPoolCount; ++i) {
          ::new (&m->static_reader_pool[i]) MpmcReaderState();
          m->static_reader_pool[i].from_static_pool = true;
        }
      }
      if (is_lossless) {
        m->uses_g0_floor = true;
        if (m->mpmc_core.attach_consumer_group(
                0u, zeroring::SubscribeStart::kOldestAvailable,
                /*is_strict=*/true, /*attach_pin=*/nullptr) != nullptr) {
          m->g0_floor_attached = true;
        }
      }
      b = &m->base;
      break;
    }
  }

  b->refcount.store(1u, std::memory_order_relaxed);
  b->engine_kind = plan.kind;
  b->encoding = static_cast<uint8_t>(cfg.encoding);
  b->backing_flags = bflags;
  b->meta = meta_ptr;
  b->domain = domain;
  RetainDomainStorage(domain);
  b->next = nullptr;
  b->hot.notify_topic_id.store(
      ChannelHotHeader::PackNotifyId(domain ? domain->hub_id : 0u, 0u),
      std::memory_order_release);

  if (cfg.init_fn != nullptr) {
    if (!SeedInitialValue(b, cfg.init_fn, cfg)) {
      DestroyChannelBacking(b);
      if (out_err) *out_err = UMX_ERR_NO_MEM;
      return nullptr;
    }
  }

  if (out_err) *out_err = UMX_OK;
  return b;
}

umx_err CheckContractCompat(const ChannelBacking *b,
                            const RawChannelConfig &cfg) noexcept {
  const umx_topic_meta_t *m = b->meta;
  const PayloadKind existing_kind = static_cast<PayloadKind>(m->payload_kind);
  if ((existing_kind == PayloadKind::kBytes) !=
      (cfg.payload_kind == PayloadKind::kBytes)) {
    return UMX_ERR_MODE_MISMATCH;
  }
  if (existing_kind != cfg.payload_kind) {
    return UMX_ERR_TYPE_MISMATCH;
  }
  if (cfg.payload_kind != PayloadKind::kBytes) {
    if (m->payload_size != cfg.payload_size ||
        m->payload_align != cfg.payload_align) {
      return UMX_ERR_TYPE_MISMATCH;
    }
  }
  if (cfg.type_hash != 0u && m->type_hash != 0u &&
      cfg.type_hash != m->type_hash) {
    return UMX_ERR_TYPE_MISMATCH;
  }
  if ((static_cast<uint32_t>(m->flags) & kPublicTopicFlagMask) != cfg.flags) {
    return UMX_ERR_MODE_MISMATCH;
  }
  if (m->depth != cfg.depth) {
    return UMX_ERR_MODE_MISMATCH;
  }
  return UMX_OK;
}

ChannelBacking *FindChannelLocked(DomainContext *d, const char *path) noexcept {
  for (ChannelBacking *b = d->channels_head; b != nullptr; b = b->next) {
    if (b->meta && b->meta->name && ::strcmp(b->meta->name, path) == 0) {
      return b;
    }
  }
  return nullptr;
}

umx_err EnsureChannelRetained(DomainContext *d, const char *path,
                              const RawChannelConfig &cfg,
                              ChannelBacking **out_b) noexcept {
  const umx_err vrc = ValidateRawConfig(path, cfg);
  if (vrc != UMX_OK) return vrc;

  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (ChannelBacking *ex = FindChannelLocked(d, path)) {
      const umx_err crc = CheckContractCompat(ex, cfg);
      if (crc != UMX_OK) return crc;
      RetainBacking(ex);
      *out_b = ex;
      return UMX_OK;
    }
  }

  umx_err crc = UMX_OK;
  ChannelBacking *cand =
      CreateEngineChannel(d, path, cfg, nullptr, 0u, &crc);
  if (!cand) return crc;

  ChannelBacking *winner = nullptr;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (ChannelBacking *ex = FindChannelLocked(d, path)) {
      const umx_err krc = CheckContractCompat(ex, cfg);
      if (krc != UMX_OK) {
        winner = nullptr;
        crc = krc;
      } else {
        RetainBacking(ex);
        winner = ex;
      }
    } else {
      cand->next = d->channels_head;
      d->channels_head = cand;
      RetainBacking(cand);  // 1 ref for domain list, 1 ref for caller
      winner = cand;
      cand = nullptr;
    }
  }

  if (cand) {
    DestroyChannelBacking(cand);
  }
  if (!winner) return crc;
  *out_b = winner;
  return UMX_OK;
}

DomainContext *AcquireDomain(const NodeOptions &opts, umx_err *out_err) noexcept {
  const char *dname = (opts.domain && opts.domain[0] != '\0') ? opts.domain
                                                              : kDefaultDomainName;
  if (!ValidateDomainName(dname)) {
    if (out_err) *out_err = UMX_ERR_INVALID;
    return nullptr;
  }

  pal::LockGuard<pal::Mutex> lk(g_registry.mu);
  for (DomainContext *d = g_registry.domains_head; d != nullptr; d = d->next) {
    if (::strcmp(d->name, dname) == 0) {
      d->node_refcount.fetch_add(1u, std::memory_order_relaxed);
      if (out_err) *out_err = UMX_OK;
      return d;
    }
  }

  auto *d = pal::New<DomainContext>();
  if (!d) {
    if (out_err) *out_err = UMX_ERR_NO_MEM;
    return nullptr;
  }
  const size_t dlen = ::strlen(dname);
  ::memcpy(d->name, dname, dlen + 1u);
  d->dispatcher_mode = opts.dispatcher_mode;

  uint32_t dyn_hub_id = 0u;
  auto *hub = pal::New<NotifyHub>(0u);
  if (hub && RegisterDynamicHub(hub, &dyn_hub_id)) {
    const umx_err cfg_rc =
        hub->Configure(opts.dispatcher, opts.dispatcher_mode, kDefaultEventRingCap);
    if (cfg_rc != UMX_OK) {
      hub->Shutdown();
      pal::Delete(hub);
      pal::Delete(d);
      if (out_err) *out_err = cfg_rc;
      return nullptr;
    }
    d->notify_hub = hub;
    d->hub_id = dyn_hub_id;
    d->owns_hub = true;
  } else {
    if (hub) pal::Delete(hub);
    d->notify_hub = DefaultNotifyHub();
    d->hub_id = 0u;
    d->owns_hub = false;
  }

  d->next = g_registry.domains_head;
  g_registry.domains_head = d;
  if (out_err) *out_err = UMX_OK;
  return d;
}

void ReleaseDomain(DomainContext *d) noexcept {
  if (!d) return;
  ChannelBacking *channels_to_release = nullptr;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (d->node_refcount.fetch_sub(1u, std::memory_order_acq_rel) != 1u) {
      return;
    }
    DomainContext **pp = &g_registry.domains_head;
    while (*pp != nullptr) {
      if (*pp == d) {
        *pp = d->next;
        d->next = nullptr;
        break;
      }
      pp = &((*pp)->next);
    }
    channels_to_release = d->channels_head;
    d->channels_head = nullptr;
  }

  ChannelBacking *cur = channels_to_release;
  while (cur != nullptr) {
    ChannelBacking *nxt = cur->next;
    cur->next = nullptr;
    ReleaseBacking(cur);
    cur = nxt;
  }

  ReleaseDomainStorage(d);
}

TopicInfo MakeTopicInfo(const ChannelBacking *b) noexcept {
  TopicInfo info{};
  if (!b || !b->meta) return info;
  info.topic = b->meta->name;
  info.type_hash = b->meta->type_hash;
  info.payload_size = b->meta->payload_size;
  info.payload_align = b->meta->payload_align;
  info.queue_depth = b->meta->depth;
  info.payload_kind = static_cast<PayloadKind>(b->meta->payload_kind);
  info.encoding = static_cast<Encoding>(b->encoding);
  info.flags = static_cast<uint8_t>(b->public_flags());
  const uint32_t ep = b->hot.active_endpoints.load(std::memory_order_acquire);
  info.active_pubs = static_cast<uint16_t>(ep & 0xFFFFu);
  info.active_subs = static_cast<uint16_t>(ep >> 16u);
  return info;
}

bool SubHasDataPred(void *ctx) noexcept {
  return ctx && static_cast<const SubscriberBase *>(ctx)->HasData();
}

// Helper for reading a single fixed/var MpmcRing frame sequentially or latest.
template <bool IsLatest>
bool MpmcScanAndClaim(zeroring::detail::MpmcRingCore *c, MpmcReaderState *rs,
                      zeroring::detail::HazardPinTable::PinSlot *&out_pin,
                      uint32_t &out_off, uint32_t &out_cnt) noexcept {
  if (!IsLatest) {
    for (;;) {
      zeroring::detail::MpmcClaimedSpan span;
      auto *pin = c->claim_sub_batch_raw(
          rs->group, rs->primary_pin, zeroring::ConsumePolicy::kSequential, 1u,
          span);
      if (!pin) return false;

      uint32_t scan = span.start_pos;
      while (scan != span.end_pos) {
        const uint32_t off = scan & c->mask();
        const uint32_t hdr = c->load_header(off, std::memory_order_acquire);
        const uint32_t kind = hdr & zeroring::detail::kFrameKindMask;
        if (ZERORING_LIKELY(zeroring::detail::IsFrameDataKind(kind))) {
          out_pin = pin;
          out_off = off;
          out_cnt = hdr & zeroring::detail::kFramePayloadMask;
          return true;
        }
        if (kind == zeroring::detail::kFrameKindSkip) {
          scan += (hdr & zeroring::detail::kFramePayloadMask);
        } else {
          break;
        }
      }
      c->release_pin_batch(pin);
    }
  }

  zeroring::detail::HazardPinTable::PinSlot *best_pin = nullptr;
  uint32_t best_off = 0u;
  uint32_t best_cnt = 0u;
  uint32_t best_fb = 0u;
  uint32_t dropped_frames_total = 0u;
  uint32_t dropped_bytes_total = 0u;

  for (uint32_t pass = 0u; pass < 16u; ++pass) {
    zeroring::detail::MpmcClaimedSpan span;
    auto *pin = c->claim_sub_batch_raw(
        rs->group, rs->primary_pin, zeroring::ConsumePolicy::kSequential,
        zeroring::detail::MpmcRingCore::kMaxBatchFrames, span);
    if (!pin) break;

    uint32_t scan = span.start_pos;
    uint32_t last_off = 0u;
    uint32_t last_cnt = 0u;
    uint32_t data_frames = 0u;
    uint32_t data_bytes_sum = 0u;
    uint32_t last_fb = 0u;

    while (scan != span.end_pos) {
      const uint32_t off = scan & c->mask();
      const uint32_t hdr = c->load_header(off, std::memory_order_acquire);
      const uint32_t kind = hdr & zeroring::detail::kFrameKindMask;
      if (ZERORING_LIKELY(zeroring::detail::IsFrameDataKind(kind))) {
        const uint32_t cnt = hdr & zeroring::detail::kFramePayloadMask;
        const uint32_t fb = c->frame_bytes(cnt);
        last_off = off;
        last_cnt = cnt;
        data_bytes_sum += fb;
        last_fb = fb;
        ++data_frames;
        scan += fb;
      } else if (kind == zeroring::detail::kFrameKindSkip) {
        scan += (hdr & zeroring::detail::kFramePayloadMask);
      } else {
        break;
      }
    }

    if (data_frames == 0u) {
      c->release_pin_batch(pin);
      continue;
    }

    if (best_pin != nullptr) {
      dropped_frames_total += 1u;
      dropped_bytes_total += best_fb;
      c->release_pin_batch(best_pin);
    }
    dropped_frames_total += (data_frames - 1u);
    dropped_bytes_total += (data_bytes_sum - last_fb);
    best_pin = pin;
    best_off = last_off;
    best_cnt = last_cnt;
    best_fb = last_fb;
  }

  if (!best_pin) return false;
  if (dropped_frames_total > 0u) {
    rs->embedded_group.dropped_frames.fetch_add(dropped_frames_total,
                                                std::memory_order_relaxed);
    rs->embedded_group.dropped_bytes.fetch_add(dropped_bytes_total,
                                               std::memory_order_relaxed);
  }
  out_pin = best_pin;
  out_off = best_off;
  out_cnt = best_cnt;
  return true;
}

}  // namespace

// ============================================================================
// BytesView
// ============================================================================

void BytesView::MoveFrom(BytesView &other) noexcept {
  backing_ = other.backing_;
  heap_buf_ = other.heap_buf_;
  data_ = other.data_;
  mpmc_pin_ = other.mpmc_pin_;
  size_ = other.size_;
  meta_ = other.meta_;

  other.backing_ = nullptr;
  other.heap_buf_ = nullptr;
  other.data_ = nullptr;
  other.mpmc_pin_ = nullptr;
  other.size_ = 0u;
  other.meta_ = SampleMeta{};
}

void BytesView::Reset() noexcept {
  if (mpmc_pin_ && backing_) {
    if (auto *c = GetMpmcCore(backing_)) {
      c->release_pin_batch(
          static_cast<zeroring::detail::HazardPinTable::PinSlot *>(mpmc_pin_));
    }
    mpmc_pin_ = nullptr;
  }
  if (heap_buf_) {
    pal::FreeAligned(heap_buf_);
    heap_buf_ = nullptr;
  }
  if (backing_) {
    ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  data_ = nullptr;
  size_ = 0u;
  meta_ = SampleMeta{};
}

// ============================================================================
// WaitItem & WakerRegistration
// ============================================================================

namespace {

inline detail::WatcherNode *WakerNodePtr(uint8_t *storage) noexcept {
  return reinterpret_cast<detail::WatcherNode *>(storage);
}

inline const detail::WatcherNode *WakerNodePtr(const uint8_t *storage) noexcept {
  return reinterpret_cast<const detail::WatcherNode *>(storage);
}

}  // namespace

bool WaitItem::valid() const noexcept {
  return sub_ != nullptr && sub_->valid();
}

WakerRegistration::WakerRegistration() noexcept {
  static_assert(sizeof(detail::WatcherNode) <= kNodeStorageBytes,
                "WakerRegistration::kNodeStorageBytes too small for WatcherNode");
  static_assert(alignof(detail::WatcherNode) <= alignof(void *),
                "WakerRegistration::storage_ alignment insufficient");
  ::new (static_cast<void *>(storage_)) detail::WatcherNode{};
}

WakerRegistration::~WakerRegistration() noexcept {
  Unregister();
  WakerNodePtr(storage_)->~WatcherNode();
}

umx_err WakerRegistration::RegisterBase(const detail::SubscriberBase &sub,
                                        const umx_waker_t &waker,
                                        bool wake_on_add) noexcept {
  Unregister();
  if (!sub.valid()) return sub.error() != UMX_OK ? sub.error() : UMX_ERR_INVALID;
  detail::ChannelBacking *b = detail::NodeAccess::SubBacking(sub);
  if (!b) return UMX_ERR_INVALID;
  detail::ChannelHotHeader *hot = &b->hot;
  detail::NotifyHub *hub = detail::ResolveHubForHot(hot);
  if (!hub) return UMX_ERR_INVALID;
  RetainBacking(b);
  const umx_err rc =
      hub->RegisterWatcher(hot, WakerNodePtr(storage_), waker, wake_on_add);
  if (rc != UMX_OK) {
    ReleaseBacking(b);
    return rc;
  }
  backing_ = b;
  return UMX_OK;
}

void WakerRegistration::Unregister() noexcept {
  detail::WatcherNode *node = WakerNodePtr(storage_);
  if (node->registered && node->hub != nullptr) {
    node->hub->UnregisterWatcher(node);
  }
  if (backing_ != nullptr) {
    detail::ChannelBacking *b = backing_;
    backing_ = nullptr;
    ReleaseBacking(b);
  }
}

bool WakerRegistration::active() const noexcept {
  return WakerNodePtr(storage_)->registered;
}

namespace detail {

WaitChannelItem MakeWaitChannelItem(const SubscriberBase &sub) noexcept {
  WaitChannelItem item{};
  if (!sub.valid()) return item;
  item.hot = &NodeAccess::SubBacking(sub)->hot;
  item.pred = &SubHasDataPred;
  item.ctx = const_cast<SubscriberBase *>(&sub);
  return item;
}

WaitChannelItem MakeWaitChannelItem(const WaitItem &item) noexcept {
  const SubscriberBase *sub = NodeAccess::SubBase(item);
  if (!sub) return WaitChannelItem{};
  return MakeWaitChannelItem(*sub);
}

ChannelHotHeader *GetHotHeader(const WaitItem &item) noexcept {
  return MakeWaitChannelItem(item).hot;
}

void RetainChannelBacking(ChannelBacking *b) noexcept { RetainBacking(b); }

ChannelBacking *RetainChannelBackingForWaitItem(const WaitItem &item) noexcept {
  const SubscriberBase *sub = NodeAccess::SubBase(item);
  if (!sub || !sub->valid()) return nullptr;
  ChannelBacking *b = NodeAccess::SubBacking(*sub);
  if (!b) return nullptr;
  RetainBacking(b);
  return b;
}

void ReleaseChannelBacking(ChannelBacking *b) noexcept { ReleaseBacking(b); }

// ============================================================================
// LoanBase
// ============================================================================

void LoanBase::MoveFrom(LoanBase &other) noexcept {
  backing_ = other.backing_;
  heap_buf_ = other.heap_buf_;
  capacity_ = other.capacity_;
  frame_pos_ = other.frame_pos_;
  reserved_fb_ = other.reserved_fb_;
  slot_idx_ = other.slot_idx_;
  slot_ver_ = other.slot_ver_;
  err_ = other.err_;
  kind_ = other.kind_;
  uses_sbo_ = other.uses_sbo_;
  constructed_ = other.constructed_;
  if (uses_sbo_) {
    ::memcpy(sbo_, other.sbo_, sizeof(sbo_));
    const uintptr_t off =
        reinterpret_cast<uintptr_t>(other.user_ptr_) -
        reinterpret_cast<uintptr_t>(other.sbo_);
    user_ptr_ = sbo_ + off;
  } else {
    user_ptr_ = other.user_ptr_;
  }

  other.backing_ = nullptr;
  other.user_ptr_ = nullptr;
  other.heap_buf_ = nullptr;
  other.capacity_ = 0u;
  other.frame_pos_ = 0u;
  other.reserved_fb_ = 0u;
  other.slot_idx_ = 0u;
  other.slot_ver_ = 0u;
  other.err_ = UMX_ERR_INVALID;
  other.kind_ = kNone;
  other.uses_sbo_ = false;
  other.constructed_ = false;
}

void LoanBase::Discard() noexcept {
  if (backing_) {
    switch (kind_) {
      case kSnapU32:
      case kSnapPodStaged:
        if (kind_ == kSnapPodStaged) {
          reinterpret_cast<SnapPodChannel *>(backing_)
              ->DiscardSlot(slot_idx_, slot_ver_);
        }
        break;
      case kSnapPodDirect:
        reinterpret_cast<SnapPodChannel *>(backing_)
            ->DiscardSlot(slot_idx_, slot_ver_);
        break;
      case kSnapObj:
        reinterpret_cast<SnapObjChannel *>(backing_)
            ->DiscardSlot(slot_idx_, constructed_);
        break;
      case kSlotFixed:
      case kSlotVar:
        break;
      case kMpmcFixed:
      case kMpmcVar:
      case kObjRing: {
        if (constructed_ && kind_ == kObjRing) {
          auto *m = reinterpret_cast<MpmcRingChannel *>(backing_);
          if (m->ops && m->ops->destroy) {
            m->ops->destroy(user_ptr_);
          }
        }
        auto *c = GetMpmcCore(backing_);
        const uint32_t frame_off = frame_pos_ & c->mask();
        if (!c->try_shrink_frame_tail(frame_pos_, reserved_fb_, 0u)) {
          c->store_header(
              frame_off, zeroring::detail::kFrameKindSkip | reserved_fb_,
              std::memory_order_release);
        }
        c->notify_space();
        break;
      }
      default:
        break;
    }
    if (heap_buf_) {
      pal::FreeAligned(heap_buf_);
      heap_buf_ = nullptr;
    }
    ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  user_ptr_ = nullptr;
  capacity_ = 0u;
  frame_pos_ = 0u;
  reserved_fb_ = 0u;
  slot_idx_ = 0u;
  slot_ver_ = 0u;
  err_ = UMX_ERR_INVALID;
  kind_ = kNone;
  uses_sbo_ = false;
  constructed_ = false;
}

umx_err LoanBase::SendFixed() noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  umx_err rc = UMX_OK;

  switch (kind_) {
    case kSnapU32: {
      auto *s = reinterpret_cast<SnapU32Channel *>(b);
      uint32_t val = 0u;
      ::memcpy(&val, user_ptr_, b->meta->payload_size);
      s->value.store(val, std::memory_order_release);
      (void)BumpSnapSeq(&b->hot);
      NotifyChannel(&b->hot);
      break;
    }
    case kSnapPodDirect: {
      auto *s = reinterpret_cast<SnapPodChannel *>(b);
      s->CommitSlot(slot_idx_, slot_ver_, /*notify=*/true);
      break;
    }
    case kSnapPodStaged: {
      auto *s = reinterpret_cast<SnapPodChannel *>(b);
      s->WriteSlotWords(slot_idx_, user_ptr_);
      s->CommitSlot(slot_idx_, slot_ver_, /*notify=*/true);
      break;
    }
    case kSlotFixed: {
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      if (r->slot_core.try_publish_fixed_raw(user_ptr_,
                                              b->meta->payload_size)) {
        NotifyChannel(&b->hot);
      } else {
        rc = UMX_ERR_BUSY;
      }
      break;
    }
    case kMpmcFixed: {
      auto *m = reinterpret_cast<MpmcRingChannel *>(b);
      auto &c = m->mpmc_core;
      const uint32_t frame_off = frame_pos_ & c.mask();
      c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                     std::memory_order_release);
      c.on_frame_committed(1u);
      NotifyChannel(&b->hot);
      break;
    }
    default:
      rc = UMX_ERR_INVALID;
      break;
  }

  if (heap_buf_) {
    pal::FreeAligned(heap_buf_);
    heap_buf_ = nullptr;
  }
  backing_ = nullptr;
  user_ptr_ = nullptr;
  capacity_ = 0u;
  kind_ = kNone;
  uses_sbo_ = false;
  constructed_ = false;
  err_ = UMX_ERR_INVALID;
  ReleaseBacking(b);
  return rc;
}

umx_err LoanBase::SendObject() noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  umx_err rc = UMX_OK;

  if (kind_ == kSnapObj) {
    auto *s = reinterpret_cast<SnapObjChannel *>(b);
    constructed_ = false;
    s->PublishSlot(slot_idx_, /*notify=*/true);
  } else if (kind_ == kObjRing) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    auto &c = m->mpmc_core;
    constructed_ = false;
    const uint32_t frame_off = frame_pos_ & c.mask();
    c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                   std::memory_order_release);
    c.on_frame_committed(1u);
    NotifyChannel(&b->hot);
  } else {
    rc = UMX_ERR_INVALID;
  }

  backing_ = nullptr;
  user_ptr_ = nullptr;
  capacity_ = 0u;
  kind_ = kNone;
  uses_sbo_ = false;
  err_ = UMX_ERR_INVALID;
  ReleaseBacking(b);
  return rc;
}

umx_err LoanBase::SendVar(uint32_t actual_len) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (actual_len == 0u || actual_len > capacity_) {
    Discard();
    return UMX_ERR_INVALID;
  }
  ChannelBacking *b = backing_;
  umx_err rc = UMX_OK;

  if (kind_ == kSlotVar) {
    auto *r = reinterpret_cast<SlotRingChannel *>(b);
    if (r->slot_core.try_publish_var_raw(user_ptr_, actual_len)) {
      NotifyChannel(&b->hot);
    } else {
      rc = UMX_ERR_BUSY;
    }
    if (heap_buf_) {
      pal::FreeAligned(heap_buf_);
      heap_buf_ = nullptr;
    }
  } else if (kind_ == kMpmcVar) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    auto &c = m->mpmc_core;
    const uint32_t frame_off = frame_pos_ & c.mask();
    const uint32_t used_count = actual_len;
    const uint32_t used_fb = c.frame_bytes(used_count);
    if (reserved_fb_ > used_fb) {
      if (!c.try_shrink_frame_tail(frame_pos_, reserved_fb_, used_fb)) {
        c.store_header(frame_off + used_fb,
                       zeroring::detail::kFrameKindSkip | (reserved_fb_ - used_fb),
                       std::memory_order_release);
      }
    }
    c.store_header(frame_off, zeroring::detail::kFrameKindData | used_count,
                   std::memory_order_release);
    c.on_frame_committed(used_count);
    NotifyChannel(&b->hot);
  } else {
    Discard();
    return UMX_ERR_INVALID;
  }

  backing_ = nullptr;
  user_ptr_ = nullptr;
  capacity_ = 0u;
  kind_ = kNone;
  uses_sbo_ = false;
  err_ = UMX_ERR_INVALID;
  ReleaseBacking(b);
  return rc;
}

// ============================================================================
// PublisherBase
// ============================================================================

void PublisherBase::Close() noexcept {
  if (backing_) {
    backing_->hot.active_endpoints.fetch_sub(ChannelHotHeader::kPubStep,
                                             std::memory_order_acq_rel);
    ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  err_ = UMX_ERR_INVALID;
}

TopicInfo PublisherBase::Info() const noexcept {
  return MakeTopicInfo(backing_);
}

PayloadKind PublisherBase::payload_kind() const noexcept {
  return backing_ ? backing_->payload_kind() : PayloadKind::kFixed;
}

umx_err PublisherBase::LoanFixed(LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;

  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kFixed) return UMX_ERR_UNSUPPORTED;
  const uint32_t pay_sz = b->meta->payload_size;
  const uint32_t pay_al = b->meta->payload_align;

  switch (b->engine_kind) {
    case EngineKind::kSnapU32: {
      RetainBacking(b);
      out->backing_ = b;
      out->user_ptr_ = out->sbo_;
      ::memset(out->sbo_, 0, sizeof(uint32_t));
      out->capacity_ = pay_sz;
      out->kind_ = LoanBase::kSnapU32;
      out->uses_sbo_ = true;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
    case EngineKind::kSnapPod: {
      auto *s = reinterpret_cast<SnapPodChannel *>(b);
      uint32_t idx = 0u;
      uint32_t cver = 0u;
      if (!s->AcquireWriteSlot(&idx, &cver)) return UMX_ERR_BUSY;
#if defined(__SANITIZE_THREAD__)
      if (pay_sz <= LoanBase::kSboBytes && pay_al <= 16u) {
        out->user_ptr_ = out->sbo_;
        out->uses_sbo_ = true;
      } else {
        void *mem = pal::AllocAligned(pay_sz, pay_al);
        if (!mem) {
          s->DiscardSlot(idx, cver);
          return UMX_ERR_NO_MEM;
        }
        out->heap_buf_ = mem;
        out->user_ptr_ = mem;
        out->uses_sbo_ = false;
      }
      out->kind_ = LoanBase::kSnapPodStaged;
#else
      out->user_ptr_ = s->SlotWords(idx);
      out->uses_sbo_ = false;
      out->kind_ = LoanBase::kSnapPodDirect;
#endif
      RetainBacking(b);
      out->backing_ = b;
      out->capacity_ = pay_sz;
      out->slot_idx_ = idx;
      out->slot_ver_ = cver;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
    case EngineKind::kSlotRing: {
      if (pay_sz <= LoanBase::kSboBytes && pay_al <= 16u) {
        out->user_ptr_ = out->sbo_;
        out->uses_sbo_ = true;
      } else {
        void *mem = pal::AllocAligned(pay_sz, pay_al);
        if (!mem) return UMX_ERR_NO_MEM;
        out->heap_buf_ = mem;
        out->user_ptr_ = mem;
        out->uses_sbo_ = false;
      }
      RetainBacking(b);
      out->backing_ = b;
      out->capacity_ = pay_sz;
      out->kind_ = LoanBase::kSlotFixed;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
    case EngineKind::kMpmcRing: {
      auto &c = reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
      uint32_t pos = 0u;
      uint32_t fb = 0u;
      if (!c.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
      RetainBacking(b);
      out->backing_ = b;
      out->user_ptr_ = c.payload_ptr(pos & c.mask());
      out->capacity_ = pay_sz;
      out->frame_pos_ = pos;
      out->reserved_fb_ = fb;
      out->kind_ = LoanBase::kMpmcFixed;
      out->uses_sbo_ = false;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
    default:
      return UMX_ERR_UNSUPPORTED;
  }
}

umx_err PublisherBase::LoanObject(LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;

  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kObject) return UMX_ERR_UNSUPPORTED;
  if (b->engine_kind == EngineKind::kSnapObj) {
    auto *s = reinterpret_cast<SnapObjChannel *>(b);
    uint32_t idx = 0u;
    if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = s->PayloadAt(idx);
    out->capacity_ = s->payload_size;
    out->slot_idx_ = idx;
    out->kind_ = LoanBase::kSnapObj;
    out->constructed_ = false;
    out->err_ = UMX_OK;
    return UMX_OK;
  }
  if (b->engine_kind == EngineKind::kMpmcRing) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    uint32_t pos = 0u;
    uint32_t fb = 0u;
    if (!m->mpmc_core.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = m->mpmc_core.payload_ptr(pos & m->mpmc_core.mask());
    out->capacity_ = m->max_user_bytes;
    out->frame_pos_ = pos;
    out->reserved_fb_ = fb;
    out->kind_ = LoanBase::kObjRing;
    out->constructed_ = false;
    out->err_ = UMX_OK;
    return UMX_OK;
  }
  return UMX_ERR_UNSUPPORTED;
}

umx_err PublisherBase::LoanVar(uint32_t size, LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;

  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;

  if (b->engine_kind == EngineKind::kSlotRing) {
    auto *r = reinterpret_cast<SlotRingChannel *>(b);
    if (size == 0u || size > r->max_user_bytes) return UMX_ERR_INVALID;
    const uint32_t align = b->meta->payload_align;
    if (size <= LoanBase::kSboBytes && align <= 16u) {
      out->user_ptr_ = out->sbo_;
      out->uses_sbo_ = true;
    } else {
      void *mem = pal::AllocAligned(size, align);
      if (!mem) return UMX_ERR_NO_MEM;
      out->heap_buf_ = mem;
      out->user_ptr_ = mem;
      out->uses_sbo_ = false;
    }
    RetainBacking(b);
    out->backing_ = b;
    out->capacity_ = size;
    out->kind_ = LoanBase::kSlotVar;
    out->err_ = UMX_OK;
    return UMX_OK;
  }

  if (b->engine_kind == EngineKind::kMpmcRing) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    if (size == 0u || size > m->max_user_bytes) return UMX_ERR_INVALID;
    uint32_t pos = 0u;
    uint32_t fb = 0u;
    if (!m->mpmc_core.try_reserve_raw(size, pos, fb)) return UMX_ERR_FULL;
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = m->mpmc_core.payload_ptr(pos & m->mpmc_core.mask());
    out->capacity_ = size;
    out->frame_pos_ = pos;
    out->reserved_fb_ = fb;
    out->kind_ = LoanBase::kMpmcVar;
    out->uses_sbo_ = false;
    out->err_ = UMX_OK;
    return UMX_OK;
  }
  return UMX_ERR_UNSUPPORTED;
}

umx_err PublisherBase::PublishFixed(const void *data, size_t size) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kFixed) return UMX_ERR_UNSUPPORTED;
  if (!data || size != b->meta->payload_size) return UMX_ERR_INVALID;

  switch (b->engine_kind) {
    case EngineKind::kSnapU32: {
      auto *s = reinterpret_cast<SnapU32Channel *>(b);
      uint32_t v = 0u;
      ::memcpy(&v, data, size);
      s->value.store(v, std::memory_order_release);
      (void)BumpSnapSeq(&b->hot);
      NotifyChannel(&b->hot);
      return UMX_OK;
    }
    case EngineKind::kSnapPod: {
      auto *s = reinterpret_cast<SnapPodChannel *>(b);
      uint32_t idx = 0u;
      uint32_t cver = 0u;
      if (!s->AcquireWriteSlot(&idx, &cver)) return UMX_ERR_BUSY;
      s->WriteSlotWords(idx, data);
      s->CommitSlot(idx, cver, /*notify=*/true);
      return UMX_OK;
    }
    case EngineKind::kSlotRing: {
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      if (!r->slot_core.try_publish_fixed_raw(data, size)) return UMX_ERR_BUSY;
      NotifyChannel(&b->hot);
      return UMX_OK;
    }
    case EngineKind::kMpmcRing: {
      auto &c = reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
      uint32_t pos = 0u;
      uint32_t fb = 0u;
      if (!c.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
      const uint32_t frame_off = pos & c.mask();
      ::memcpy(c.payload_ptr(frame_off), data, size);
      c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                     std::memory_order_release);
      c.on_frame_committed(1u);
      NotifyChannel(&b->hot);
      return UMX_OK;
    }
    default:
      return UMX_ERR_UNSUPPORTED;
  }
}

umx_err PublisherBase::PublishObjectCopy(const void *src) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!src) return UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kObject) return UMX_ERR_UNSUPPORTED;

  if (b->engine_kind == EngineKind::kSnapObj) {
    auto *s = reinterpret_cast<SnapObjChannel *>(b);
    if (!s->ops || !s->ops->copy_construct) return UMX_ERR_UNSUPPORTED;
    uint32_t idx = 0u;
    if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
    s->ops->copy_construct(s->PayloadAt(idx), src);
    s->PublishSlot(idx, /*notify=*/true);
    return UMX_OK;
  }
  if (b->engine_kind == EngineKind::kMpmcRing) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    if (!m->ops || !m->ops->copy_construct) return UMX_ERR_UNSUPPORTED;
    uint32_t pos = 0u;
    uint32_t fb = 0u;
    if (!m->mpmc_core.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
    const uint32_t frame_off = pos & m->mpmc_core.mask();
    m->ops->copy_construct(m->mpmc_core.payload_ptr(frame_off), src);
    m->mpmc_core.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                              std::memory_order_release);
    m->mpmc_core.on_frame_committed(1u);
    NotifyChannel(&b->hot);
    return UMX_OK;
  }
  return UMX_ERR_UNSUPPORTED;
}

umx_err PublisherBase::PublishObjectMove(void *src) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!src) return UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kObject) return UMX_ERR_UNSUPPORTED;

  if (b->engine_kind == EngineKind::kSnapObj) {
    auto *s = reinterpret_cast<SnapObjChannel *>(b);
    if (!s->ops || !s->ops->move_construct) return UMX_ERR_UNSUPPORTED;
    uint32_t idx = 0u;
    if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
    s->ops->move_construct(s->PayloadAt(idx), src);
    s->PublishSlot(idx, /*notify=*/true);
    return UMX_OK;
  }
  if (b->engine_kind == EngineKind::kMpmcRing) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    if (!m->ops || !m->ops->move_construct) return UMX_ERR_UNSUPPORTED;
    uint32_t pos = 0u;
    uint32_t fb = 0u;
    if (!m->mpmc_core.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
    const uint32_t frame_off = pos & m->mpmc_core.mask();
    m->ops->move_construct(m->mpmc_core.payload_ptr(frame_off), src);
    m->mpmc_core.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                              std::memory_order_release);
    m->mpmc_core.on_frame_committed(1u);
    NotifyChannel(&b->hot);
    return UMX_OK;
  }
  return UMX_ERR_UNSUPPORTED;
}

umx_err PublisherBase::PublishVar(const void *data, size_t size) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (size > static_cast<size_t>(UINT32_MAX)) return UMX_ERR_INVALID;
  if (size > 0u && !data) return UMX_ERR_INVALID;

  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;

  if (b->engine_kind == EngineKind::kSlotRing) {
    auto *r = reinterpret_cast<SlotRingChannel *>(b);
    if (size == 0u || size > r->max_user_bytes) return UMX_ERR_INVALID;
    if (!r->slot_core.try_publish_var_raw(data, size)) return UMX_ERR_BUSY;
    NotifyChannel(&b->hot);
    return UMX_OK;
  }

  if (b->engine_kind == EngineKind::kMpmcRing) {
    auto *m = reinterpret_cast<MpmcRingChannel *>(b);
    if (size == 0u || size > m->max_user_bytes) return UMX_ERR_INVALID;
    if (!m->mpmc_core.try_push_bytes_batch(data, size)) return UMX_ERR_FULL;
    NotifyChannel(&b->hot);
    return UMX_OK;
  }
  return UMX_ERR_UNSUPPORTED;
}

// ============================================================================
// SubscriberBase
// ============================================================================

void SubscriberBase::Close() noexcept {
  if (backing_) {
    ChannelBacking *b = backing_;
    if (b->engine_kind == EngineKind::kMpmcRing) {
      auto *m = reinterpret_cast<MpmcRingChannel *>(b);
      if (m->ops && !m->ops->is_copyable) {
        m->active_move_sub.store(0u, std::memory_order_release);
      }
      if (mpmc_reader_) {
        auto *rs = static_cast<MpmcReaderState *>(mpmc_reader_);
        mpmc_reader_ = nullptr;
        auto *c = &m->mpmc_core;
        const bool was_strict = rs->is_strict;
        zeroring::detail::MpmcCompactPendingFrame no_pend{};
        c->teardown_reader(no_pend, rs->primary_pin, rs->group,
                           /*is_subscriber=*/true);
        FreeMpmcReader(rs);

        if (m->uses_g0_floor && was_strict) {
          pal::LockGuard<pal::Mutex> lk(g_registry.mu);
          if (m->active_strict_readers > 0u) {
            --(m->active_strict_readers);
          }
          if (m->active_strict_readers == 0u && !m->g0_floor_attached) {
            if (c->attach_consumer_group(
                    0u, zeroring::SubscribeStart::kOldestAvailable,
                    /*is_strict=*/true, /*attach_pin=*/nullptr) != nullptr) {
              m->g0_floor_attached = true;
            }
          }
        }
      }
    }
    b->hot.active_endpoints.fetch_sub(ChannelHotHeader::kSubStep,
                                      std::memory_order_acq_rel);
    ReleaseBacking(b);
    backing_ = nullptr;
  }
  slot_next_seq_ = 0u;
  slot_dropped_ = 0u;
  err_ = UMX_ERR_INVALID;
}

TopicInfo SubscriberBase::Info() const noexcept {
  return MakeTopicInfo(backing_);
}

PayloadKind SubscriberBase::payload_kind() const noexcept {
  return backing_ ? backing_->payload_kind() : PayloadKind::kFixed;
}

bool SubscriberBase::HasData() const noexcept {
  if (!valid()) return false;
  ChannelBacking *b = backing_;
  switch (b->engine_kind) {
    case EngineKind::kSnapU32:
    case EngineKind::kSnapPod:
    case EngineKind::kSnapObj: {
      const uint32_t cur =
          b->hot.published_count.load(std::memory_order_acquire);
      return cur != 0u && cur != slot_next_seq_;
    }
    case EngineKind::kSlotRing: {
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      auto s = RestoreSlotSub(&r->slot_core, slot_next_seq_, slot_dropped_);
      return s.has_data();
    }
    case EngineKind::kMpmcRing: {
      auto *rs = static_cast<MpmcReaderState *>(mpmc_reader_);
      if (!rs || !rs->group) return false;
      auto *c = GetMpmcCore(b);
      for (uint32_t attempt = 0u; attempt < 4u; ++attempt) {
        uint32_t p = rs->group->cons_pos.load(std::memory_order_acquire);
        const uint32_t wp = c->load_write_pos_acquire();
        if (p == wp) return false;
        const uint32_t cap = static_cast<uint32_t>(c->capacity_bytes());
        if (static_cast<uint32_t>(wp - p) > cap) continue;
        while (p != wp && static_cast<uint32_t>(wp - p) <= cap) {
          const uint32_t off = p & c->mask();
          const uint32_t hdr = c->load_header(off, std::memory_order_acquire);
          const uint32_t kind = hdr & zeroring::detail::kFrameKindMask;
          if (zeroring::detail::IsFrameDataKind(kind)) return true;
          if (kind == zeroring::detail::kFrameKindSkip) {
            p += (hdr & zeroring::detail::kFramePayloadMask);
            continue;
          }
          break;
        }
        return false;
      }
      return false;
    }
  }
  return false;
}

uint32_t SubscriberBase::dropped_count() const noexcept {
  if (!valid()) return 0u;
  ChannelBacking *b = backing_;
  if (b->engine_kind == EngineKind::kSnapU32 ||
      b->engine_kind == EngineKind::kSnapPod ||
      b->engine_kind == EngineKind::kSnapObj ||
      b->engine_kind == EngineKind::kSlotRing) {
    return slot_dropped_;
  }
  auto *rs = static_cast<MpmcReaderState *>(mpmc_reader_);
  return rs ? rs->embedded_group.dropped_frames.load(std::memory_order_acquire)
            : 0u;
}

bool SubscriberBase::has_backpressure() const noexcept {
  if (!valid()) return false;
  if (backing_->engine_kind != EngineKind::kMpmcRing) {
    return false;
  }
  auto *rs = static_cast<const MpmcReaderState *>(mpmc_reader_);
  return rs && rs->is_strict;
}

umx_err SubscriberBase::WaitForData(int64_t timeout_ns,
                                    const std::atomic<bool> *cancel) const
    noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  return WaitChannelBell(&backing_->hot, &SubHasDataPred,
                         const_cast<SubscriberBase *>(this), timeout_ns, cancel);
}

umx_err SubscriberBase::AttachWaker(const umx_waker_t &waker,
                                    WakerRegistration *out_reg) const noexcept {
  if (!out_reg) return UMX_ERR_INVALID;
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  return out_reg->RegisterBase(*this, waker);
}

namespace {

inline void RecordSnapConsume(uint32_t pub_seq, uint32_t *next_seq,
                              uint32_t *dropped) noexcept {
  if (*next_seq != 0u) {
    const uint32_t adv = (pub_seq - *next_seq) & 0x7FFFFFFFu;
    if (adv > 1u) {
      *dropped += (adv - 1u);
    }
  }
  *next_seq = pub_seq;
}

}  // namespace

struct SubOps {
  template <bool Latest>
  static umx_err TryRecvFixed(SubscriberBase *self, void *out, size_t size,
                              SampleMeta *meta_out) noexcept {
    if (!self->valid()) return self->err_ != UMX_OK ? self->err_ : UMX_ERR_INVALID;
    ChannelBacking *b = self->backing_;
    if (b->payload_kind() != PayloadKind::kFixed) return UMX_ERR_UNSUPPORTED;
    const uint32_t pay_sz = b->meta->payload_size;
    if (!out) return UMX_ERR_INVALID;
    if (size < pay_sz) {
      if (!self->HasData()) return UMX_ERR_EMPTY;
      if (meta_out) meta_out->payload_len = pay_sz;
      return UMX_ERR_NO_MEM;
    }

    switch (b->engine_kind) {
      case EngineKind::kSnapU32: {
        const uint32_t pub1 =
            b->hot.published_count.load(std::memory_order_acquire);
        if (pub1 == 0u || pub1 == self->slot_next_seq_) return UMX_ERR_EMPTY;
        const uint32_t v =
            reinterpret_cast<const SnapU32Channel *>(b)->value.load(
                std::memory_order_acquire);
        ::memcpy(out, &v, pay_sz);
        RecordSnapConsume(pub1, &self->slot_next_seq_, &self->slot_dropped_);
        if (meta_out) meta_out->payload_len = pay_sz;
        return UMX_OK;
      }
      case EngineKind::kSnapPod: {
        const uint32_t pub1 =
            b->hot.published_count.load(std::memory_order_acquire);
        if (pub1 == 0u || pub1 == self->slot_next_seq_) return UMX_ERR_EMPTY;
        if (!reinterpret_cast<const SnapPodChannel *>(b)->ReadLatest(out)) {
          return UMX_ERR_EMPTY;
        }
        RecordSnapConsume(pub1, &self->slot_next_seq_, &self->slot_dropped_);
        if (meta_out) meta_out->payload_len = pay_sz;
        return UMX_OK;
      }
      case EngineKind::kSlotRing: {
        auto *r = reinterpret_cast<SlotRingChannel *>(b);
        auto sub = RestoreSlotSub(&r->slot_core, self->slot_next_seq_,
                                  self->slot_dropped_);
        const bool ok = Latest ? sub.try_pop_latest_fixed_raw(out, pay_sz)
                               : sub.try_pop_fixed_raw(out, pay_sz);
        SaveSlotSub(sub, &self->slot_next_seq_, &self->slot_dropped_);
        if (!ok) return UMX_ERR_EMPTY;
        if (meta_out) meta_out->payload_len = pay_sz;
        return UMX_OK;
      }
      case EngineKind::kMpmcRing: {
        auto *m = reinterpret_cast<MpmcRingChannel *>(b);
        auto *rs = static_cast<MpmcReaderState *>(self->mpmc_reader_);
        if (!rs) return UMX_ERR_INVALID;
        zeroring::detail::HazardPinTable::PinSlot *pin = nullptr;
        uint32_t off = 0u;
        uint32_t cnt = 0u;
        if (!MpmcScanAndClaim<Latest>(&m->mpmc_core, rs, pin, off, cnt)) {
          return UMX_ERR_EMPTY;
        }
        ::memcpy(out, m->mpmc_core.payload_ptr(off), pay_sz);
        m->mpmc_core.release_pin_batch(pin);
        if (meta_out) meta_out->payload_len = pay_sz;
        return UMX_OK;
      }
      default:
        return UMX_ERR_UNSUPPORTED;
    }
  }

  template <bool Latest, bool Construct>
  static umx_err TryRecvObject(SubscriberBase *self, void *dst,
                               SampleMeta *meta_out) noexcept {
    if (!self->valid()) return self->err_ != UMX_OK ? self->err_ : UMX_ERR_INVALID;
    ChannelBacking *b = self->backing_;
    if constexpr (Construct) {
      if (!dst) return UMX_ERR_INVALID;
      if (b->payload_kind() == PayloadKind::kFixed) {
        return TryRecvFixed<Latest>(self, dst, b->meta->payload_size, meta_out);
      }
      if (b->payload_kind() != PayloadKind::kObject) {
        return UMX_ERR_UNSUPPORTED;
      }
    } else {
      if (b->payload_kind() != PayloadKind::kObject) {
        return UMX_ERR_UNSUPPORTED;
      }
      if (!dst) return UMX_ERR_INVALID;
    }

    if (b->engine_kind == EngineKind::kSnapObj) {
      auto *s = reinterpret_cast<SnapObjChannel *>(b);
      const uint32_t pub1 =
          b->hot.published_count.load(std::memory_order_acquire);
      if (pub1 == 0u || pub1 == self->slot_next_seq_) return UMX_ERR_EMPTY;
      const auto copy_fn =
          Construct ? (s->ops ? s->ops->copy_construct : nullptr)
                    : (s->ops ? s->ops->copy_assign : nullptr);
      if (!copy_fn) return UMX_ERR_UNSUPPORTED;
      uint32_t idx = 0u;
      if (!s->AcquireReadPin(&idx)) return UMX_ERR_EMPTY;
      copy_fn(dst, s->PayloadAt(idx));
      s->UnpinSlot(idx);
      RecordSnapConsume(pub1, &self->slot_next_seq_, &self->slot_dropped_);
      if (meta_out) meta_out->payload_len = s->payload_size;
      return UMX_OK;
    }

    if (b->engine_kind == EngineKind::kMpmcRing) {
      auto *m = reinterpret_cast<MpmcRingChannel *>(b);
      auto *rs = static_cast<MpmcReaderState *>(self->mpmc_reader_);
      if (!rs || !m->ops) return UMX_ERR_INVALID;
      zeroring::detail::HazardPinTable::PinSlot *pin = nullptr;
      uint32_t off = 0u;
      uint32_t cnt = 0u;
      if (!MpmcScanAndClaim<Latest>(&m->mpmc_core, rs, pin, off, cnt)) {
        return UMX_ERR_EMPTY;
      }
      void *src = m->mpmc_core.payload_ptr(off);
      if constexpr (Construct) {
        if (m->ops->is_copyable) {
          m->ops->copy_construct(dst, src);
        } else {
          m->ops->move_construct(dst, src);
        }
      } else {
        if (m->ops->is_copyable) {
          m->ops->copy_assign(dst, src);
        } else {
          m->ops->move_assign(dst, src);
        }
      }
      m->mpmc_core.release_pin_batch(pin);
      if (meta_out) meta_out->payload_len = m->max_user_bytes;
      return UMX_OK;
    }
    return UMX_ERR_UNSUPPORTED;
  }

  template <bool Latest>
  static umx_err TryRecvVarView(SubscriberBase *self, BytesView *out) noexcept {
    if (!out) return UMX_ERR_INVALID;
    out->Reset();
    if (!self->valid()) return self->err_ != UMX_OK ? self->err_ : UMX_ERR_INVALID;
    ChannelBacking *b = self->backing_;
    if (b->payload_kind() != PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;

    if (b->engine_kind == EngineKind::kSlotRing) {
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      auto sub = RestoreSlotSub(&r->slot_core, self->slot_next_seq_,
                                self->slot_dropped_);
      if (!sub.has_data()) return UMX_ERR_EMPTY;
      const uint32_t alloc_cap = r->max_user_bytes;
      void *buf = pal::AllocAligned(alloc_cap, b->meta->payload_align);
      if (!buf) return UMX_ERR_NO_MEM;
      const auto res = Latest ? sub.try_read_latest_var_raw(buf, alloc_cap)
                              : sub.try_read_var_raw(buf, alloc_cap);
      SaveSlotSub(sub, &self->slot_next_seq_, &self->slot_dropped_);
      if (res.count == 0u) {
        pal::FreeAligned(buf);
        return res.truncated ? UMX_ERR_NO_MEM : UMX_ERR_EMPTY;
      }
      const uint32_t actual_len = static_cast<uint32_t>(res.count);
      RetainBacking(b);
      out->backing_ = b;
      out->heap_buf_ = buf;
      out->data_ = static_cast<const uint8_t *>(buf);
      out->size_ = actual_len;
      out->meta_.payload_len = actual_len;
      return UMX_OK;
    }

    if (b->engine_kind == EngineKind::kMpmcRing) {
      auto *m = reinterpret_cast<MpmcRingChannel *>(b);
      auto *rs = static_cast<MpmcReaderState *>(self->mpmc_reader_);
      zeroring::detail::HazardPinTable::PinSlot *pin = nullptr;
      uint32_t off = 0u;
      uint32_t cnt = 0u;
      if (!MpmcScanAndClaim<Latest>(&m->mpmc_core, rs, pin, off, cnt)) {
        return UMX_ERR_EMPTY;
      }
      const auto *base_ptr =
          static_cast<const uint8_t *>(m->mpmc_core.payload_ptr(off));
      RetainBacking(b);
      out->backing_ = b;
      out->mpmc_pin_ = pin;
      out->data_ = base_ptr;
      out->size_ = cnt;
      out->meta_.payload_len = cnt;
      return UMX_OK;
    }
    return UMX_ERR_UNSUPPORTED;
  }

  template <bool Latest>
  static umx_err TryRecvVarCopy(SubscriberBase *self, void *out, size_t buf_cap,
                                uint32_t *out_len,
                                SampleMeta *meta_out) noexcept {
    if (!self->valid()) return self->err_ != UMX_OK ? self->err_ : UMX_ERR_INVALID;
    if (self->backing_->payload_kind() != PayloadKind::kBytes) {
      return UMX_ERR_UNSUPPORTED;
    }
    if (buf_cap > 0u && !out) return UMX_ERR_INVALID;

    if (self->backing_->engine_kind == EngineKind::kSlotRing) {
      auto *r = reinterpret_cast<SlotRingChannel *>(self->backing_);
      auto sub = RestoreSlotSub(&r->slot_core, self->slot_next_seq_,
                                self->slot_dropped_);
      const auto res = Latest ? sub.try_read_latest_var_raw(out, buf_cap)
                              : sub.try_read_var_raw(out, buf_cap);
      SaveSlotSub(sub, &self->slot_next_seq_, &self->slot_dropped_);
      if (res.truncated) {
        const uint32_t req = static_cast<uint32_t>(res.required);
        if (out_len) *out_len = req;
        if (meta_out) meta_out->payload_len = req;
        return UMX_ERR_NO_MEM;
      }
      if (res.count == 0u) {
        return UMX_ERR_EMPTY;
      }
      const uint32_t actual_len = static_cast<uint32_t>(res.count);
      if (out_len) *out_len = actual_len;
      if (meta_out) meta_out->payload_len = actual_len;
      return UMX_OK;
    }

    BytesView view;
    const umx_err rc = TryRecvVarView<Latest>(self, &view);
    if (rc != UMX_OK) return rc;
    if (view.size() > buf_cap) {
      if (out_len) *out_len = view.size();
      if (meta_out) *meta_out = view.meta();
      return UMX_ERR_NO_MEM;
    }
    if (view.size() > 0u) {
      ::memcpy(out, view.data(), view.size());
    }
    if (out_len) *out_len = view.size();
    if (meta_out) *meta_out = view.meta();
    return UMX_OK;
  }
};

umx_err SubscriberBase::TryRecvFixed(void *out, size_t size,
                                     SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvFixed<false>(this, out, size, meta_out);
}

umx_err SubscriberBase::TryRecvLatestFixed(void *out, size_t size,
                                           SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvFixed<true>(this, out, size, meta_out);
}

umx_err SubscriberBase::RecvFixed(void *out, size_t size, int64_t timeout_ns,
                                  SampleMeta *meta_out,
                                  const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvFixed(out, size, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::TryRecvObject(void *out, SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvObject<false, false>(this, out, meta_out);
}

umx_err SubscriberBase::TryRecvLatestObject(void *out,
                                            SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvObject<true, false>(this, out, meta_out);
}

umx_err SubscriberBase::RecvObject(void *out, int64_t timeout_ns,
                                   SampleMeta *meta_out,
                                   const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvObject(out, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::TryRecvConstructRaw(void *uninit_dst,
                                            SampleMeta *meta_out,
                                            bool latest_only) noexcept {
  return latest_only ? SubOps::TryRecvObject<true, true>(this, uninit_dst, meta_out)
                     : SubOps::TryRecvObject<false, true>(this, uninit_dst, meta_out);
}

umx_err SubscriberBase::TryRecvVarView(BytesView *out) noexcept {
  return SubOps::TryRecvVarView<false>(this, out);
}

umx_err SubscriberBase::TryRecvLatestVarView(BytesView *out) noexcept {
  return SubOps::TryRecvVarView<true>(this, out);
}

umx_err SubscriberBase::RecvVarView(BytesView *out, int64_t timeout_ns,
                                    const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvVarView(out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::TryRecvVarCopy(void *out, size_t buf_cap,
                                       uint32_t *out_len,
                                       SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvVarCopy<false>(this, out, buf_cap, out_len, meta_out);
}

umx_err SubscriberBase::TryRecvLatestVarCopy(void *out, size_t buf_cap,
                                             uint32_t *out_len,
                                             SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvVarCopy<true>(this, out, buf_cap, out_len, meta_out);
}

umx_err SubscriberBase::RecvVarCopy(void *out, size_t buf_cap, uint32_t *out_len,
                                    int64_t timeout_ns, SampleMeta *meta_out,
                                    const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvVarCopy(out, buf_cap, out_len, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

}  // namespace detail

umx_err WaitAny(const WaitItem *items, size_t count, int64_t timeout_ns,
                size_t *out_ready_index,
                const std::atomic<bool> *cancel) noexcept {
  if (!items || count == 0u || count > detail::kMaxWaitAnyChannels) {
    return UMX_ERR_INVALID;
  }
  constexpr size_t kInlineItems = 16u;
  detail::WaitChannelItem stack_items[kInlineItems]{};
  detail::WaitChannelItem *raw_items = stack_items;
  void *heap_items = nullptr;
  if (count > kInlineItems) {
    heap_items = pal::AllocAligned(
        count * sizeof(detail::WaitChannelItem),
        alignof(detail::WaitChannelItem));
    if (!heap_items) return UMX_ERR_NO_MEM;
    raw_items = static_cast<detail::WaitChannelItem *>(heap_items);
  }
  for (size_t i = 0u; i < count; ++i) {
    raw_items[i] = detail::MakeWaitChannelItem(items[i]);
  }
  const umx_err rc = detail::WaitAnyChannel(raw_items, count, timeout_ns,
                                            out_ready_index, cancel);
  if (heap_items) {
    pal::FreeAligned(heap_items);
  }
  return rc;
}

// ============================================================================
// Node Lifecycle, Dispatcher, Discovery, RegisterStatic & Get
// ============================================================================

Node::Node(const NodeOptions &opts) noexcept {
  umx_err rc = UMX_OK;
  domain_ = AcquireDomain(opts, &rc);
  err_ = rc;
  dispatcher_mode_ = domain_ ? domain_->dispatcher_mode : opts.dispatcher_mode;
}

Node::~Node() noexcept { Close(); }

Node::Node(Node &&other) noexcept
    : domain_(other.domain_),
      dispatcher_mode_(other.dispatcher_mode_),
      err_(other.err_) {
  other.domain_ = nullptr;
  other.err_ = UMX_ERR_INVALID;
}

Node &Node::operator=(Node &&other) noexcept {
  if (this != &other) {
    Close();
    domain_ = other.domain_;
    dispatcher_mode_ = other.dispatcher_mode_;
    err_ = other.err_;
    other.domain_ = nullptr;
    other.err_ = UMX_ERR_INVALID;
  }
  return *this;
}

const char *Node::domain() const noexcept {
  return domain_ ? domain_->name : "";
}

void Node::Close() noexcept {
  if (domain_) {
    ReleaseDomain(domain_);
    domain_ = nullptr;
  }
  err_ = UMX_ERR_INVALID;
}

umx_err Node::StartDispatcher(const DispatcherOptions &opts) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  return domain_->notify_hub->StartDispatcher(&opts, /*wait_if_starting=*/true);
}

void Node::StopDispatcher() noexcept {
  if (valid() && domain_->notify_hub) {
    domain_->notify_hub->StopDispatcher();
  }
}

umx_err Node::DrainDispatcher() noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  return domain_->notify_hub->DrainExternal();
}

bool Node::dispatcher_running() const noexcept {
  if (!valid() || !domain_->notify_hub) return false;
  return domain_->notify_hub->running();
}

NotifyStats Node::notify_stats() const noexcept {
  if (!valid() || !domain_->notify_hub) return NotifyStats{};
  return domain_->notify_hub->stats();
}

umx_err Node::OpenPublisherRaw(const char *path, const RawChannelConfig &cfg,
                               PublisherBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Close();
  if (!valid()) {
    out->err_ = err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
    return out->err_;
  }
  ChannelBacking *b = nullptr;
  const umx_err rc = EnsureChannelRetained(domain_, path, cfg, &b);
  if (rc != UMX_OK) {
    out->err_ = rc;
    return rc;
  }
  b->hot.active_endpoints.fetch_add(ChannelHotHeader::kPubStep,
                                    std::memory_order_acq_rel);
  out->backing_ = b;
  out->err_ = UMX_OK;
  return UMX_OK;
}

umx_err Node::AttachSubscriberToBacking(detail::ChannelBacking *b,
                                         const SubscribeOptions &opts,
                                         SubscriberBase *out) noexcept {
  if (opts.history != History::kDefault && opts.history != History::kNone &&
      opts.history != History::kLatest && opts.history != History::kAll) {
    ReleaseBacking(b);
    return UMX_ERR_INVALID;
  }
  const uint32_t tflags = b->public_flags();
  const bool is_lossless = (tflags == UMX_LOSSLESS);
  const History eff_hist = ResolveTopicHistory(tflags, opts.history);

  switch (b->engine_kind) {
    case EngineKind::kSnapU32:
    case EngineKind::kSnapPod:
    case EngineKind::kSnapObj: {
      if (opts.backpressure) {
        ReleaseBacking(b);
        return UMX_ERR_MODE_MISMATCH;
      }
      if (eff_hist == History::kNone) {
        out->slot_next_seq_ =
            b->hot.published_count.load(std::memory_order_acquire);
      } else {
        out->slot_next_seq_ = 0u;
      }
      out->slot_dropped_ = 0u;
      b->hot.active_endpoints.fetch_add(ChannelHotHeader::kSubStep,
                                        std::memory_order_acq_rel);
      out->backing_ = b;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
    case EngineKind::kSlotRing: {
      if (opts.backpressure) {
        ReleaseBacking(b);
        return UMX_ERR_MODE_MISMATCH;
      }
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      const zeroring::SubscribeStart start =
          ResolveSubscribeStart(opts.history, History::kLatest);
      zeroring::detail::SlotPubSubSubscriberCore tmp(&r->slot_core, start);
      SaveSlotSub(tmp, &out->slot_next_seq_, &out->slot_dropped_);
      b->hot.active_endpoints.fetch_add(ChannelHotHeader::kSubStep,
                                        std::memory_order_acq_rel);
      out->backing_ = b;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
    case EngineKind::kMpmcRing: {
      auto *m = reinterpret_cast<MpmcRingChannel *>(b);
      if (m->ops && !m->ops->is_copyable) {
        uint32_t expected = 0u;
        if (!m->active_move_sub.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
          ReleaseBacking(b);
          return UMX_ERR_BUSY;
        }
      }
      auto *c = &m->mpmc_core;
      MpmcReaderState *rs = AllocMpmcReader(b);
      if (!rs) {
        if (m->ops && !m->ops->is_copyable) {
          m->active_move_sub.store(0u, std::memory_order_release);
        }
        const umx_err rc = b->is_static() ? UMX_ERR_BUSY : UMX_ERR_NO_MEM;
        ReleaseBacking(b);
        return rc;
      }

      const zeroring::DeliveryMode deliv =
          (is_lossless || opts.backpressure) ? zeroring::DeliveryMode::kStrict
                                             : zeroring::DeliveryMode::kBestEffort;
      const zeroring::SubscribeStart start = ResolveSubscribeStart(
          opts.history, is_lossless ? History::kAll : History::kLatest);

      zeroring::SubscriberOptions sopts{};
      sopts.start = start;
      sopts.delivery = deliv;
      sopts.consume = zeroring::ConsumePolicy::kSequential;
      rs->group = &rs->embedded_group;
      zeroring::DeliveryMode unused_deliv{};
      zeroring::ConsumePolicy unused_consume{};
      if (!c->init_subscriber(sopts, &rs->embedded_group, unused_deliv,
                              unused_consume, rs->is_strict,
                              rs->primary_pin)) {
        FreeMpmcReader(rs);
        if (m->ops && !m->ops->is_copyable) {
          m->active_move_sub.store(0u, std::memory_order_release);
        }
        const umx_err rc = b->is_static() ? UMX_ERR_BUSY : UMX_ERR_NO_MEM;
        ReleaseBacking(b);
        return rc;
      }

      if (m->uses_g0_floor && rs->is_strict) {
        pal::LockGuard<pal::Mutex> lk(g_registry.mu);
        ++(m->active_strict_readers);
        if (m->g0_floor_attached) {
          c->detach_group(&c->groups().default_group(), /*is_subscriber=*/false);
          m->g0_floor_attached = false;
        }
      }

      b->hot.active_endpoints.fetch_add(ChannelHotHeader::kSubStep,
                                        std::memory_order_acq_rel);
      out->backing_ = b;
      out->mpmc_reader_ = rs;
      out->err_ = UMX_OK;
      return UMX_OK;
    }
  }
  ReleaseBacking(b);
  return UMX_ERR_INVALID;
}

umx_err Node::OpenSubscriberRaw(const char *path, const RawChannelConfig &cfg,
                                const SubscribeOptions &opts,
                                SubscriberBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Close();
  if (!valid()) {
    out->err_ = err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
    return out->err_;
  }
  ChannelBacking *b = nullptr;
  const umx_err rc = EnsureChannelRetained(domain_, path, cfg, &b);
  if (rc != UMX_OK) {
    out->err_ = rc;
    return rc;
  }
  const umx_err arc = AttachSubscriberToBacking(b, opts, out);
  if (arc != UMX_OK) {
    out->err_ = arc;
  }
  return arc;
}

umx_err Node::OpenDynamicSubscriberRaw(const char *path,
                                       const SubscribeOptions &opts,
                                       SubscriberBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Close();
  if (!valid()) {
    out->err_ = err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
    return out->err_;
  }
  if (!path || !ValidateTopicName(path)) {
    out->err_ = UMX_ERR_INVALID;
    return UMX_ERR_INVALID;
  }
  ChannelBacking *b = nullptr;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    b = FindChannelLocked(domain_, path);
    if (!b) {
      out->err_ = UMX_ERR_NOT_FOUND;
      return UMX_ERR_NOT_FOUND;
    }
    RetainBacking(b);
  }
  const umx_err arc = AttachSubscriberToBacking(b, opts, out);
  if (arc != UMX_OK) {
    out->err_ = arc;
  }
  return arc;
}

namespace {

struct PeekLatestObjCtx {
  const ObjectTypeOps *ops;
  void *dst;
};

void PeekPodRawCb(const void *payload, uint32_t /*elem_count*/,
                  void *ctx) noexcept {
  struct PeekPodCtx {
    void *dst;
    uint32_t size;
  };
  auto *p = static_cast<PeekPodCtx *>(ctx);
  ::memcpy(p->dst, payload, p->size);
}

void PeekObjRawCb(const void *payload, uint32_t /*elem_count*/,
                  void *ctx) noexcept {
  auto *p = static_cast<PeekLatestObjCtx *>(ctx);
  if (p->ops && p->ops->copy_assign) {
    p->ops->copy_assign(p->dst, payload);
  }
}

}  // namespace

umx_err Node::GetTopicRaw(const char *path, const RawChannelConfig &cfg,
                          void *out_buf) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!out_buf) return UMX_ERR_INVALID;
  if (cfg.payload_kind == PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;

  ChannelBacking *b = nullptr;
  const umx_err rc = EnsureChannelRetained(domain_, path, cfg, &b);
  if (rc != UMX_OK) return rc;

  umx_err grc = UMX_ERR_EMPTY;
  const uint32_t pay_sz = b->meta->payload_size;
  if (b->public_flags() == UMX_LOSSLESS) {
    ReleaseBacking(b);
    return UMX_ERR_UNSUPPORTED;
  }

  switch (b->engine_kind) {
    case EngineKind::kSnapU32: {
      if (b->hot.published_count.load(std::memory_order_acquire) != 0u) {
        const uint32_t v =
            reinterpret_cast<const SnapU32Channel *>(b)->value.load(
                std::memory_order_acquire);
        ::memcpy(out_buf, &v, pay_sz);
        grc = UMX_OK;
      } else {
        grc = UMX_ERR_EMPTY;
      }
      break;
    }
    case EngineKind::kSnapPod: {
      if (b->hot.published_count.load(std::memory_order_acquire) != 0u) {
        grc = reinterpret_cast<const SnapPodChannel *>(b)->ReadLatest(out_buf)
                  ? UMX_OK
                  : UMX_ERR_BUSY;
      } else {
        grc = UMX_ERR_EMPTY;
      }
      break;
    }
    case EngineKind::kSnapObj: {
      auto *s = reinterpret_cast<SnapObjChannel *>(b);
      if (b->hot.published_count.load(std::memory_order_acquire) == 0u) {
        grc = UMX_ERR_EMPTY;
      } else if (!s->ops || !s->ops->copy_assign) {
        grc = UMX_ERR_UNSUPPORTED;
      } else {
        uint32_t idx = 0u;
        if (!s->AcquireReadPin(&idx)) {
          grc = UMX_ERR_EMPTY;
        } else {
          s->ops->copy_assign(out_buf, s->PayloadAt(idx));
          s->UnpinSlot(idx);
          grc = UMX_OK;
        }
      }
      break;
    }
    case EngineKind::kSlotRing: {
      auto *r = reinterpret_cast<SlotRingChannel *>(b);
      zeroring::detail::SlotPubSubSubscriberCore tmp(
          &r->slot_core, zeroring::SubscribeStart::kLatestSample);
      grc = tmp.try_pop_latest_fixed_raw(out_buf, pay_sz) ? UMX_OK
                                                          : UMX_ERR_EMPTY;
      break;
    }
    case EngineKind::kMpmcRing: {
      auto *m = reinterpret_cast<MpmcRingChannel *>(b);
      if (b->payload_kind() == PayloadKind::kObject) {
        if (!m->ops || !m->ops->copy_assign) {
          grc = UMX_ERR_UNSUPPORTED;
        } else {
          PeekLatestObjCtx ctx{m->ops, out_buf};
          grc = m->mpmc_core.try_peek_latest_frame_raw(&PeekObjRawCb, &ctx)
                    ? UMX_OK
                    : UMX_ERR_EMPTY;
        }
      } else {
        struct {
          void *dst;
          uint32_t size;
        } ctx{out_buf, pay_sz};
        grc = m->mpmc_core.try_peek_latest_frame_raw(&PeekPodRawCb, &ctx)
                  ? UMX_OK
                  : UMX_ERR_EMPTY;
      }
      break;
    }
  }

  ReleaseBacking(b);
  return grc;
}

umx_err Node::ListTopics(const char *prefix, TopicListCallback cb,
                         void *user_ctx) const noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!cb) return UMX_ERR_INVALID;

  const char *pfx = (prefix && prefix[0] != '\0') ? prefix : "/";
  if (::strcmp(pfx, "/") != 0 && !ValidateTopicName(pfx)) {
    return UMX_ERR_INVALID;
  }
  const size_t plen = ::strlen(pfx);
  const bool match_all = (plen == 1u && pfx[0] == '/');

  constexpr size_t kStackSnap = 32u;
  ChannelBacking *stack_list[kStackSnap]{};
  size_t cap = kStackSnap;
  size_t count = 0u;
  ChannelBacking **list = stack_list;
  bool heap_list = false;

  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    for (ChannelBacking *b = domain_->channels_head; b != nullptr;
         b = b->next) {
      if (!b->meta || !b->meta->name) continue;
      const char *name = b->meta->name;
      if (!match_all) {
        if (::strncmp(name, pfx, plen) != 0) continue;
        if (name[plen] != '\0' && name[plen] != '/') continue;
      }
      if (count == cap) {
        const size_t new_cap = cap * 2u;
        auto *grown = static_cast<ChannelBacking **>(
            pal::Alloc(new_cap * sizeof(ChannelBacking *)));
        if (!grown) {
          for (size_t i = 0u; i < count; ++i) ReleaseBacking(list[i]);
          if (heap_list) pal::Free(list);
          return UMX_ERR_NO_MEM;
        }
        ::memcpy(grown, list, count * sizeof(ChannelBacking *));
        if (heap_list) pal::Free(list);
        list = grown;
        cap = new_cap;
        heap_list = true;
      }
      RetainBacking(b);
      list[count++] = b;
    }
  }

  for (size_t i = 0u; i < count; ++i) {
    const TopicInfo info = MakeTopicInfo(list[i]);
    const bool keep_going = cb(&info, user_ctx);
    if (!keep_going) {
      for (size_t j = i; j < count; ++j) ReleaseBacking(list[j]);
      if (heap_list) pal::Free(list);
      return UMX_OK;
    }
    ReleaseBacking(list[i]);
  }
  if (heap_list) pal::Free(list);
  return UMX_OK;
}

size_t Node::RequiredStaticBytesRaw(const RawChannelConfig &cfg,
                                    const char *exact_path) noexcept {
  if (cfg.depth == 0u || !IsValidPublicFlags(cfg.flags) ||
      !IsPow2In(cfg.payload_align, 1u, 4096u)) {
    return 0u;
  }
  if (cfg.payload_kind == PayloadKind::kBytes) {
    if (cfg.payload_size != 0u || cfg.depth > (1u << 29u)) return 0u;
  } else if (cfg.payload_kind == PayloadKind::kFixed) {
    if (cfg.payload_size == 0u) return 0u;
  } else if (cfg.payload_kind == PayloadKind::kObject) {
    if (cfg.payload_size == 0u || !cfg.object_ops) return 0u;
  } else {
    return 0u;
  }

  size_t path_buf_len = kMaxTopicLength + 1u;
  if (cfg.static_meta != nullptr) {
    path_buf_len = 0u;
  } else if (exact_path != nullptr && ValidateTopicName(exact_path)) {
    path_buf_len = ::strlen(exact_path) + 1u;
  }

  EngineLayoutPlan plan{};
  if (!BuildEngineLayoutPlan(cfg, /*is_static=*/true, path_buf_len, &plan)) {
    return 0u;
  }
  const size_t align_pad =
      (plan.block_align > alignof(void *)) ? (plan.block_align - alignof(void *))
                                           : 0u;
  return plan.total_bytes + align_pad;
}

umx_err Node::RegisterStaticRaw(const char *path, const RawChannelConfig &cfg,
                                void *static_buf,
                                size_t static_bytes) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!static_buf || static_bytes == 0u) return UMX_ERR_INVALID;
  const umx_err vrc = ValidateRawConfig(path, cfg);
  if (vrc != UMX_OK) return vrc;

  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (FindChannelLocked(domain_, path) != nullptr) {
      return UMX_ERR_EXIST;
    }
  }

  umx_err crc = UMX_OK;
  ChannelBacking *cand =
      CreateEngineChannel(domain_, path, cfg, static_buf, static_bytes, &crc);
  if (!cand) return crc;

  bool existed = false;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (FindChannelLocked(domain_, path) != nullptr) {
      existed = true;
    } else {
      cand->next = domain_->channels_head;
      domain_->channels_head = cand;
    }
  }
  if (existed) {
    DestroyChannelBacking(cand);
    return UMX_ERR_EXIST;
  }
  return UMX_OK;
}

Node &DefaultNode() noexcept {
  const uint32_t st = g_default_node.state.load(std::memory_order_acquire);
  if (UMX_LIKELY(st == 2u)) {
    return *reinterpret_cast<Node *>(g_default_node.buf);
  }
  if (st == 3u) {
    return *reinterpret_cast<Node *>(g_default_node.buf);
  }
  uint32_t expected = 0u;
  if (g_default_node.state.compare_exchange_strong(
          expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
    ::new (static_cast<void *>(g_default_node.buf)) Node(NodeOptions{});
#if !UMX_SINGLE_CORE_MCU
    (void)::atexit(&AtExitDestroyDefaultNode);
#endif
    g_default_node.state.store(2u, std::memory_order_release);
  } else {
    while (g_default_node.state.load(std::memory_order_acquire) == 1u) {
      pal::PauseOrYield();
    }
  }
  return *reinterpret_cast<Node *>(g_default_node.buf);
}

}  // namespace umx
