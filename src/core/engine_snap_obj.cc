/**
 * @file engine_snap_obj.cc
 * Lock-free non-trivial copyable object snapshot engine (umx_engine_snap_obj_ops).
 */

#include <algorithm>
#include <atomic>
#include <new>

#include "core/channel_backing.h"
#include <umx_pal/pal.h>

namespace umx {
namespace detail {
namespace {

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
      NotifyChannelHot(&base.hot);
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

bool ComputeSnapObjLayout(const RawChannelConfig &cfg, bool /*is_static*/,
                          EngineLayoutInfo *out) noexcept {
  const uint32_t slot_align = cfg.payload_align;
  out->param1 =
      static_cast<uint32_t>(AlignUpSize(cfg.payload_size, slot_align));
  out->block_align =
      std::max(alignof(SnapObjChannel), static_cast<size_t>(slot_align));
  out->data_off = AlignUpSize(sizeof(SnapObjChannel), slot_align);
  out->total_bytes = out->data_off +
                     static_cast<size_t>(SnapObjChannel::kInlineSlots) *
                         out->param1;
  out->max_user_bytes = cfg.payload_size;
#if !UMX_SINGLE_CORE_MCU
  out->param2 = static_cast<uint32_t>(
      AlignUpSize(sizeof(SnapObjChannel::ObjSlotCtrl), slot_align));
#endif
  return true;
}

ChannelBacking *ConstructSnapObj(void *base_mem, const RawChannelConfig &cfg,
                                 const EngineLayoutInfo &plan,
                                 const umx_topic_meta_t * /*meta_ptr*/,
                                 bool /*is_lossless*/,
                                 umx_err * /*out_err*/) noexcept {
  auto *raw_bytes = static_cast<uint8_t *>(base_mem);
  auto *s = ::new (base_mem) SnapObjChannel();
  s->ops = cfg.object_ops;
  s->payload_size = cfg.payload_size;
  s->payload_align = cfg.payload_align;
  s->slot_stride = plan.param1;
  s->inline_slots_base = raw_bytes + plan.data_off;
#if !UMX_SINGLE_CORE_MCU
  s->overflow_payload_off = plan.param2;
#endif
  return &s->base;
}

void DestroySnapObj(ChannelBacking *b) noexcept {
  reinterpret_cast<SnapObjChannel *>(b)->~SnapObjChannel();
}

bool SeedSnapObj(ChannelBacking *b, umx_init_fn_t init_fn,
                 const RawChannelConfig & /*cfg*/) noexcept {
  auto *s = reinterpret_cast<SnapObjChannel *>(b);
  uint32_t idx = 0u;
  if (!s->AcquireWriteSlot(&idx)) return false;
  init_fn(s->PayloadAt(idx));
  s->PublishSlot(idx, /*notify=*/false);
  return true;
}

umx_err GetSnapObjTopic(ChannelBacking *b, void *out_buf) noexcept {
  auto *s = reinterpret_cast<SnapObjChannel *>(b);
  if (b->hot.published_count.load(std::memory_order_acquire) == 0u) {
    return UMX_ERR_EMPTY;
  }
  if (!s->ops || !s->ops->copy_assign) return UMX_ERR_UNSUPPORTED;
  uint32_t idx = 0u;
  if (!s->AcquireReadPin(&idx)) return UMX_ERR_EMPTY;
  s->ops->copy_assign(out_buf, s->PayloadAt(idx));
  s->UnpinSlot(idx);
  return UMX_OK;
}

umx_err LoanSnapObj(ChannelBacking *b, LoanBase *out) noexcept {
  auto *s = reinterpret_cast<SnapObjChannel *>(b);
  uint32_t idx = 0u;
  if (!s->AcquireWriteSlot(&idx)) return UMX_ERR_BUSY;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanUserPtr(*out) = s->PayloadAt(idx);
  EngineAccess::LoanCapacity(*out) = s->payload_size;
  EngineAccess::LoanSlotIdx(*out) = idx;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSnapObj;
  EngineAccess::LoanConstructed(*out) = false;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendSnapObjLoan(ChannelBacking *b, LoanBase *loan,
                        uint32_t /*var_len*/) noexcept {
  EngineAccess::LoanConstructed(*loan) = false;
  reinterpret_cast<SnapObjChannel *>(b)->PublishSlot(
      EngineAccess::LoanSlotIdx(*loan), /*notify=*/true);
  return UMX_OK;
}

void DiscardSnapObjLoan(ChannelBacking *b, LoanBase *loan) noexcept {
  reinterpret_cast<SnapObjChannel *>(b)->DiscardSlot(
      EngineAccess::LoanSlotIdx(*loan), EngineAccess::LoanConstructed(*loan));
}

umx_err PublishSnapObj(ChannelBacking *b, void *src, bool is_move) noexcept {
  auto *s = reinterpret_cast<SnapObjChannel *>(b);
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

umx_err TryRecvSnapObj(SubscriberBase *sub, void *dst, SampleMeta *meta_out,
                       bool /*latest_only*/, bool construct) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *s = reinterpret_cast<SnapObjChannel *>(b);
  const uint32_t pub1 =
      b->hot.published_count.load(std::memory_order_acquire);
  if (pub1 == 0u || pub1 == EngineAccess::SubNextSeq(*sub)) {
    return UMX_ERR_EMPTY;
  }
  const auto copy_fn =
      construct ? (s->ops ? s->ops->copy_construct : nullptr)
                : (s->ops ? s->ops->copy_assign : nullptr);
  if (!copy_fn) return UMX_ERR_UNSUPPORTED;
  uint32_t idx = 0u;
  if (!s->AcquireReadPin(&idx)) return UMX_ERR_EMPTY;
  copy_fn(dst, s->PayloadAt(idx));
  s->UnpinSlot(idx);
  RecordSnapConsume(pub1, sub);
  if (meta_out) meta_out->payload_len = s->payload_size;
  return UMX_OK;
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_snap_obj_ops = {
    umx::detail::EngineKind::kSnapObj,
    &umx::detail::ComputeSnapObjLayout,
    &umx::detail::ConstructSnapObj,
    &umx::detail::DestroySnapObj,
    &umx::detail::SeedSnapObj,
    &umx::detail::AttachSnapSub,
    nullptr,
    nullptr,
    &umx::detail::SnapHasData,
    nullptr,
    &umx::detail::GetSnapObjTopic,
    nullptr,
    &umx::detail::LoanSnapObj,
    nullptr,
    &umx::detail::SendSnapObjLoan,
    &umx::detail::DiscardSnapObjLoan,
    nullptr,
    &umx::detail::PublishSnapObj,
    nullptr,
    nullptr,
    &umx::detail::TryRecvSnapObj,
    nullptr,
    nullptr,
    nullptr,
};
