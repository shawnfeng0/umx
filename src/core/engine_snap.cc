/**
 * @file engine_snap.cc
 * Unified lock-free snapshot engine (umx_engine_snap_ops) for multi-word PODs
 * and copyable non-trivial C++ objects (zero staging hacks, 64B M3 header).
 */

#include <string.h>

#include <algorithm>
#include <atomic>
#include <new>

#include "core/channel_backing.h"
#include <umx_pal/pal.h>

namespace umx {
namespace detail {
namespace {

struct SnapChannel {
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

  struct SlotCtrl {
    std::atomic<uint32_t> state{0u};
  };

  ChannelBacking base{};
  std::atomic<uint32_t> active_idx{kSnapNoActive};
  SlotCtrl inline_ctrl[kInlineSlots]{};
  const ObjectTypeOps *ops{nullptr};
  uint32_t payload_size{0u};
  uint32_t slot_stride{0u};
  uint8_t *inline_slots_base{nullptr};
#if !UMX_SINGLE_CORE_MCU
  uint32_t payload_align{1u};
  uint32_t overflow_payload_off{0u};
  std::atomic<void *> *overflow_blocks{nullptr};
#endif

  SlotCtrl *CtrlAt(uint32_t idx) const noexcept {
    if (idx < kInlineSlots) {
      return const_cast<SlotCtrl *>(&inline_ctrl[idx]);
    }
#if !UMX_SINGLE_CORE_MCU
    const uint32_t ov = idx - kInlineSlots;
    if (overflow_blocks && ov < kOverflowCount) {
      void *blk = overflow_blocks[ov].load(std::memory_order_acquire);
      return static_cast<SlotCtrl *>(blk);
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
    if (overflow_blocks && ov < kOverflowCount) {
      void *blk = overflow_blocks[ov].load(std::memory_order_acquire);
      return blk ? static_cast<uint8_t *>(blk) + overflow_payload_off : nullptr;
    }
#endif
    return nullptr;
  }

  bool AcquireWriteSlot(uint32_t *out_idx) noexcept {
    const bool allow_overflow =
#if !UMX_SINGLE_CORE_MCU
        (!base.is_static() && overflow_blocks != nullptr);
#else
        false;
#endif
    const uint32_t max_scan =
        allow_overflow ? (kInlineSlots + kOverflowCount) : kInlineSlots;
    for (uint32_t i = 0u; i < max_scan; ++i) {
      if (i == active_idx.load(std::memory_order_acquire)) continue;
      SlotCtrl *ctrl = CtrlAt(i);
      if (!ctrl) {
#if !UMX_SINGLE_CORE_MCU
        if (allow_overflow && i >= kInlineSlots) {
          const uint32_t ov = i - kInlineSlots;
          const size_t blk_align =
              std::max<size_t>(alignof(SlotCtrl), payload_align);
          const size_t blk_size = overflow_payload_off + slot_stride;
          void *blk = pal::AllocAligned(blk_size, blk_align);
          if (!blk) return false;
          ::memset(blk, 0, blk_size);
          auto *ov_ctrl = ::new (blk) SlotCtrl();
          ov_ctrl->state.store(kWriting, std::memory_order_relaxed);
          void *expected = nullptr;
          if (overflow_blocks[ov].compare_exchange_strong(
                  expected, blk, std::memory_order_acq_rel,
                  std::memory_order_acquire)) {
            *out_idx = i;
            return true;
          }
          pal::FreeAligned(blk);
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

  void ReleaseSlotState(uint32_t idx, bool clear_active) noexcept {
    SlotCtrl *ctrl = CtrlAt(idx);
    if (!ctrl) return;
    uint32_t cur = ctrl->state.load(std::memory_order_acquire);
    for (;;) {
      uint32_t next = clear_active ? (cur & ~kActive) : cur;
      if (!clear_active) {
        const uint32_t refs = next & kRefMask;
        next = (next & ~kRefMask) | (refs > 0u ? (refs - 1u) : 0u);
      }
      if ((next & (kActive | kWriting | kRefMask)) == 0u &&
          (next & kHasObj) != 0u && ops && ops->destroy) {
        if (ctrl->state.compare_exchange_weak(cur, next | kWriting,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
          ops->destroy(PayloadAt(idx));
          ctrl->state.store(0u, std::memory_order_release);
          return;
        }
      } else if (ctrl->state.compare_exchange_weak(cur, next,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
        return;
      }
    }
  }

  void PublishSlot(uint32_t idx, bool notify) noexcept {
    SlotCtrl *ctrl = CtrlAt(idx);
    ctrl->state.store(kActive | kHasObj, std::memory_order_release);
    const uint32_t prev = active_idx.exchange(idx, std::memory_order_acq_rel);
    if (prev != kSnapNoActive && prev != idx) {
      ReleaseSlotState(prev, /*clear_active=*/true);
    }
    (void)BumpSnapSeq(&base.hot);
    if (notify) {
      NotifyChannelHot(&base.hot);
    }
  }

  bool AcquireReadPin(uint32_t *out_idx) noexcept {
    for (uint32_t spin = 0u;; ++spin) {
      const uint32_t idx = active_idx.load(std::memory_order_acquire);
      if (idx == kSnapNoActive) return false;
      SlotCtrl *ctrl = CtrlAt(idx);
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
    ReleaseSlotState(idx, /*clear_active=*/false);
  }

  void DiscardSlot(uint32_t idx, bool constructed) noexcept {
    SlotCtrl *ctrl = CtrlAt(idx);
    if (!ctrl) return;
    if (constructed && ops && ops->destroy) {
      ops->destroy(PayloadAt(idx));
    }
    ctrl->state.store(0u, std::memory_order_release);
  }

  ~SnapChannel() noexcept {
    for (uint32_t i = 0u; i < kInlineSlots; ++i) {
      if ((inline_ctrl[i].state.load(std::memory_order_acquire) & kHasObj) !=
              0u &&
          ops && ops->destroy) {
        ops->destroy(PayloadAt(i));
      }
    }
#if !UMX_SINGLE_CORE_MCU
    if (overflow_blocks) {
      for (uint32_t ov = 0u; ov < kOverflowCount; ++ov) {
        void *blk = overflow_blocks[ov].load(std::memory_order_acquire);
        if (blk) {
          auto *ctrl = static_cast<SlotCtrl *>(blk);
          if ((ctrl->state.load(std::memory_order_acquire) & kHasObj) != 0u &&
              ops && ops->destroy) {
            ops->destroy(static_cast<uint8_t *>(blk) + overflow_payload_off);
          }
          pal::FreeAligned(blk);
        }
      }
    }
#endif
  }
};

#if UMX_SINGLE_CORE_MCU
static_assert(sizeof(SnapChannel) == 64u,
              "SnapChannel M3 header must stay 64 B (112 B for 16B POD)");
#endif

bool ComputeSnapLayout(const RawChannelConfig &cfg, bool is_static,
                       EngineLayoutInfo *out) noexcept {
  const uint32_t slot_align = cfg.payload_align;
  out->param1 =
      static_cast<uint32_t>(AlignUpSize(cfg.payload_size, slot_align));
  out->block_align =
      std::max(alignof(SnapChannel), static_cast<size_t>(slot_align));
  out->data_off = AlignUpSize(sizeof(SnapChannel), slot_align);
  size_t cur = out->data_off +
               static_cast<size_t>(SnapChannel::kInlineSlots) * out->param1;
  out->aux_size = 0u;
#if !UMX_SINGLE_CORE_MCU
  out->param2 = static_cast<uint32_t>(
      AlignUpSize(sizeof(SnapChannel::SlotCtrl), slot_align));
  if (!is_static) {
    out->block_align =
        std::max(out->block_align, alignof(std::atomic<void *>));
    cur = AlignUpSize(cur, alignof(std::atomic<void *>));
    out->aux_size = cur;
    cur += static_cast<size_t>(SnapChannel::kOverflowCount) *
           sizeof(std::atomic<void *>);
  }
#else
  (void)is_static;
#endif
  out->total_bytes = cur;
  out->max_user_bytes = cfg.payload_size;
  return true;
}

ChannelBacking *ConstructSnap(void *base_mem, const RawChannelConfig &cfg,
                              const EngineLayoutInfo &plan,
                              const umx_topic_meta_t * /*meta_ptr*/,
                              bool /*is_lossless*/,
                              umx_err * /*out_err*/) noexcept {
  auto *raw_bytes = static_cast<uint8_t *>(base_mem);
  auto *s = ::new (base_mem) SnapChannel();
  s->ops = cfg.object_ops;
  s->payload_size = cfg.payload_size;
  s->slot_stride = plan.param1;
  s->inline_slots_base = raw_bytes + plan.data_off;
#if !UMX_SINGLE_CORE_MCU
  s->payload_align = cfg.payload_align;
  s->overflow_payload_off = plan.param2;
  if (plan.aux_size != 0u) {
    s->overflow_blocks =
        reinterpret_cast<std::atomic<void *> *>(raw_bytes + plan.aux_size);
    for (uint32_t ov = 0u; ov < SnapChannel::kOverflowCount; ++ov) {
      ::new (&s->overflow_blocks[ov]) std::atomic<void *>(nullptr);
    }
  }
#endif
  return &s->base;
}

void DestroySnap(ChannelBacking *b) noexcept {
  reinterpret_cast<SnapChannel *>(b)->~SnapChannel();
}

bool SeedSnap(ChannelBacking *b, umx_init_fn_t init_fn,
              const RawChannelConfig & /*cfg*/) noexcept {
  auto *s = reinterpret_cast<SnapChannel *>(b);
  uint32_t idx = 0u;
  if (!s->AcquireWriteSlot(&idx)) return false;
  init_fn(s->PayloadAt(idx));
  s->PublishSlot(idx, /*notify=*/false);
  return true;
}

umx_err GetSnapTopic(ChannelBacking *b, void *out_buf) noexcept {
  auto *s = reinterpret_cast<SnapChannel *>(b);
  if (b->hot.published_count.load(std::memory_order_acquire) == 0u) {
    return UMX_ERR_EMPTY;
  }
  if (s->ops && !s->ops->copy_assign) return UMX_ERR_UNSUPPORTED;
  uint32_t idx = 0u;
  if (!s->AcquireReadPin(&idx)) return UMX_ERR_EMPTY;
  void *src = s->PayloadAt(idx);
  if (s->ops) {
    s->ops->copy_assign(out_buf, src);
  } else {
    ::memcpy(out_buf, src, s->payload_size);
  }
  s->UnpinSlot(idx);
  return UMX_OK;
}

umx_err LoanSnap(ChannelBacking *b, LoanBase *out) noexcept {
  auto *s = reinterpret_cast<SnapChannel *>(b);
  uint32_t idx = 0u;
  if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanUserPtr(*out) = s->PayloadAt(idx);
  EngineAccess::LoanCapacity(*out) = s->payload_size;
  EngineAccess::LoanSlotIdx(*out) = idx;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSnap;
  EngineAccess::LoanUsesSbo(*out) = false;
  EngineAccess::LoanConstructed(*out) = false;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendSnapLoan(ChannelBacking *b, LoanBase *loan,
                     uint32_t /*var_len*/) noexcept {
  EngineAccess::LoanConstructed(*loan) = false;
  reinterpret_cast<SnapChannel *>(b)->PublishSlot(
      EngineAccess::LoanSlotIdx(*loan), /*notify=*/true);
  return UMX_OK;
}

void DiscardSnapLoan(ChannelBacking *b, LoanBase *loan) noexcept {
  reinterpret_cast<SnapChannel *>(b)->DiscardSlot(
      EngineAccess::LoanSlotIdx(*loan), EngineAccess::LoanConstructed(*loan));
}

umx_err PublishSnapFixed(ChannelBacking *b, const void *data,
                         size_t size) noexcept {
  auto *s = reinterpret_cast<SnapChannel *>(b);
  uint32_t idx = 0u;
  if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
  ::memcpy(s->PayloadAt(idx), data, size);
  s->PublishSlot(idx, /*notify=*/true);
  return UMX_OK;
}

umx_err PublishSnapObject(ChannelBacking *b, void *src, bool is_move) noexcept {
  auto *s = reinterpret_cast<SnapChannel *>(b);
  if (!s->ops) return UMX_ERR_UNSUPPORTED;
  if (is_move ? !s->ops->move_construct : !s->ops->copy_construct) {
    return UMX_ERR_UNSUPPORTED;
  }
  uint32_t idx = 0u;
  if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
  if (is_move) {
    s->ops->move_construct(s->PayloadAt(idx), src);
  } else {
    s->ops->copy_construct(s->PayloadAt(idx), src);
  }
  s->PublishSlot(idx, /*notify=*/true);
  return UMX_OK;
}

umx_err TryRecvSnapImpl(SubscriberBase *sub, void *dst, SampleMeta *meta_out,
                        bool is_object, bool construct) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *s = reinterpret_cast<SnapChannel *>(b);
  const uint32_t pub1 =
      b->hot.published_count.load(std::memory_order_acquire);
  if (pub1 == 0u || pub1 == EngineAccess::SubNextSeq(*sub)) {
    return UMX_ERR_EMPTY;
  }
  const auto copy_fn =
      (is_object && s->ops)
          ? (construct ? s->ops->copy_construct : s->ops->copy_assign)
          : nullptr;
  if (is_object && !copy_fn) return UMX_ERR_UNSUPPORTED;

  uint32_t idx = 0u;
  if (!s->AcquireReadPin(&idx)) return UMX_ERR_EMPTY;
  void *src = s->PayloadAt(idx);
  if (is_object) {
    copy_fn(dst, src);
  } else {
    ::memcpy(dst, src, s->payload_size);
  }
  s->UnpinSlot(idx);
  RecordSnapConsume(pub1, sub);
  if (meta_out) meta_out->payload_len = s->payload_size;
  return UMX_OK;
}

umx_err TryRecvSnapFixed(SubscriberBase *sub, void *out, size_t /*size*/,
                         SampleMeta *meta_out,
                         bool /*latest_only*/) noexcept {
  return TryRecvSnapImpl(sub, out, meta_out, false, false);
}

umx_err TryRecvSnapObject(SubscriberBase *sub, void *dst, SampleMeta *meta_out,
                          bool /*latest_only*/, bool construct) noexcept {
  return TryRecvSnapImpl(sub, dst, meta_out, true, construct);
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_snap_ops = {
    umx::detail::EngineKind::kSnap,
    &umx::detail::ComputeSnapLayout,
    &umx::detail::ConstructSnap,
    &umx::detail::DestroySnap,
    &umx::detail::SeedSnap,
    &umx::detail::AttachSnapSub,
    nullptr,
    nullptr,
    &umx::detail::SnapHasData,
    nullptr,
    &umx::detail::GetSnapTopic,
    &umx::detail::LoanSnap,
    &umx::detail::LoanSnap,
    nullptr,
    &umx::detail::SendSnapLoan,
    &umx::detail::DiscardSnapLoan,
    &umx::detail::PublishSnapFixed,
    &umx::detail::PublishSnapObject,
    nullptr,
    &umx::detail::TryRecvSnapFixed,
    &umx::detail::TryRecvSnapObject,
    nullptr,
    nullptr,
};
