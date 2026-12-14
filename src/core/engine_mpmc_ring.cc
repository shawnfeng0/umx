/**
 * @file engine_mpmc_ring.cc
 * MPMC backpressure / lossless / object-queue ring engine
 * (umx_engine_mpmc_ring_ops) with Scheme X zero-pool intrusive GroupSlot.
 */

#include <string.h>

#include <algorithm>
#include <atomic>
#include <new>

#include "core/channel_backing.h"
#include <umx_pal/pal.h>
#include <zeroring/core/config.h>
#include <zeroring/core/frame_common.h>
#include <zeroring/detail/mpmc_core.h>

namespace umx {
namespace detail {
namespace {

using GroupSlot = zeroring::detail::MpmcRingCore::GroupSlot;
using PinSlot = zeroring::detail::HazardPinTable::PinSlot;

static_assert(sizeof(GroupSlot) == SubscriberBase::kMpmcGroupSlotBytes,
              "SubscriberBase::kMpmcGroupSlotBytes must match GroupSlot size");
static_assert(alignof(GroupSlot) <= alignof(void *),
              "GroupSlot alignment must fit alignof(void *)");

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

struct MpmcRingChannel {
  ChannelBacking base{};
  GroupSlot inline_groups[1]{};
  zeroring::detail::MpmcRingCore mpmc_core;
  const ObjectTypeOps *ops{nullptr};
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
                  1u),
        ops(type_ops) {}
};

inline GroupSlot *GroupSlotPtr(SubscriberBase *sub) noexcept {
  return std::launder(
      reinterpret_cast<GroupSlot *>(EngineAccess::MpmcGroupStorage(*sub)));
}

inline const GroupSlot *GroupSlotPtrConst(const SubscriberBase *sub) noexcept {
  return std::launder(reinterpret_cast<const GroupSlot *>(
      EngineAccess::MpmcGroupStorage(*sub)));
}

inline zeroring::SubscribeStart ResolveMpmcStart(History req,
                                                 History topic_default) noexcept {
  const History eff = (req != History::kDefault) ? req : topic_default;
  switch (eff) {
    case History::kNone:
      return zeroring::SubscribeStart::kTail;
    case History::kAll:
      return zeroring::SubscribeStart::kOldestAvailable;
    case History::kLatest:
    case History::kDefault:
    default:
      return zeroring::SubscribeStart::kLatestSample;
  }
}

bool MpmcScanAndClaim(zeroring::detail::MpmcRingCore *c, GroupSlot *gs,
                      PinSlot *primary_pin, bool is_latest, PinSlot *&out_pin,
                      uint32_t &out_off, uint32_t &out_cnt) noexcept {
  if (!is_latest) {
    for (;;) {
      zeroring::detail::MpmcClaimedSpan span;
      auto *pin = c->claim_sub_batch_raw(
          gs, primary_pin, zeroring::ConsumePolicy::kSequential, 1u, span);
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

  PinSlot *best_pin = nullptr;
  uint32_t best_off = 0u;
  uint32_t best_cnt = 0u;
  uint32_t best_fb = 0u;
  uint32_t dropped_frames_total = 0u;
  uint32_t dropped_bytes_total = 0u;

  for (uint32_t pass = 0u; pass < 16u; ++pass) {
    zeroring::detail::MpmcClaimedSpan span;
    auto *pin = c->claim_sub_batch_raw(
        gs, primary_pin, zeroring::ConsumePolicy::kSequential,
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
    gs->dropped_frames.fetch_add(dropped_frames_total,
                                 std::memory_order_relaxed);
    gs->dropped_bytes.fetch_add(dropped_bytes_total, std::memory_order_relaxed);
  }
  out_pin = best_pin;
  out_off = best_off;
  out_cnt = best_cnt;
  return true;
}

bool ComputeMpmcLayout(const RawChannelConfig &cfg, bool is_static,
                       EngineLayoutInfo *out) noexcept {
  const bool is_bytes = (cfg.payload_kind == PayloadKind::kBytes);
  const uint32_t frame_align = std::max<uint32_t>(
      cfg.payload_align, static_cast<uint32_t>(zeroring::kDefaultFrameAlign));
  const uint32_t payload_off = frame_align;

  uint32_t elem_size = 0u;
  uint32_t cap_bytes = 0u;
  uint32_t max_user_bytes = 0u;

  if (is_bytes) {
    elem_size = 1u;
    const size_t min_cap =
        std::max<size_t>(static_cast<size_t>(frame_align) * 4u, cfg.depth);
    zeroring::MpmcOptions mopt{};
    mopt.capacity_bytes = min_cap;
    cap_bytes = zeroring::detail::MpmcRingCore::NormalizeCapacityBytes(
        mopt, 1u, frame_align, payload_off);
    max_user_bytes = static_cast<uint32_t>(cap_bytes - payload_off);
  } else {
    const uint32_t qd_pow2 = RoundUpPow2U32(cfg.depth < 2u ? 2u : cfg.depth);
    const uint32_t raw_fb = zeroring::detail::FrameBytesRuntime(
        1u, cfg.payload_size, frame_align, payload_off);
    const uint32_t stride_fb = RoundUpPow2U32(raw_fb);
    if (static_cast<uint64_t>(stride_fb) * qd_pow2 >
        zeroring::detail::MpmcRingCore::kMaxBufferBytes) {
      return false;
    }
    elem_size = stride_fb - payload_off;
    cap_bytes = stride_fb * qd_pow2;
    max_user_bytes = cfg.payload_size;
  }

#if ZERORING_HAS_PMR
  const bool embed_arena = is_static;
#else
  (void)is_static;
  const bool embed_arena = true;
#endif
  size_t cur = sizeof(MpmcRingChannel);
  size_t align = alignof(MpmcRingChannel);
  size_t data_off = 0u;
  if (embed_arena) {
    const size_t arena_al = std::max<size_t>(
        std::max<size_t>(frame_align, alignof(std::max_align_t)),
        static_cast<size_t>(zeroring::kCacheLineSize));
    align = std::max(align, arena_al);
    cur = AlignUpSize(cur, arena_al);
    data_off = cur;
    cur += cap_bytes;
  }

  out->block_align = align;
  out->data_off = data_off;
  out->total_bytes = cur;
  out->max_user_bytes = max_user_bytes;
  out->param0 = elem_size;
  out->param1 = frame_align;
  out->param2 = payload_off;
  out->aux_size = cap_bytes;
  return true;
}

ChannelBacking *ConstructMpmc(void *base_mem, const RawChannelConfig &cfg,
                              const EngineLayoutInfo &plan,
                              const umx_topic_meta_t * /*meta_ptr*/,
                              bool is_lossless, umx_err *out_err) noexcept {
  auto *raw_bytes = static_cast<uint8_t *>(base_mem);
#if ZERORING_HAS_PMR
  const bool embed_arena = (plan.data_off != 0u);
#else
  const bool embed_arena = true;
#endif
  zeroring::MpmcOptions mopt{};
  mopt.capacity_bytes = plan.aux_size;
  mopt.overflow_policy = is_lossless ? zeroring::OverflowPolicy::kWaitAllReaders
                                     : zeroring::OverflowPolicy::kDropOldest;
  mopt.retention_policy = zeroring::RetentionPolicy::kDefault;
  mopt.drop_when_no_readers = false;
  mopt.notify_hooks = nullptr;
  mopt.memory = GetUmxMemoryResource();
  if (embed_arena) {
    mopt.external_buffer = raw_bytes + plan.data_off;
    mopt.external_bytes = plan.aux_size;
  }

  auto *m = ::new (base_mem) MpmcRingChannel(
      mopt, plan.param0, plan.param1, plan.param2, cfg.object_ops);
  if (m->mpmc_core.arena().data() == nullptr) {
    m->~MpmcRingChannel();
    if (out_err) *out_err = UMX_ERR_NO_MEM;
    return nullptr;
  }
  m->max_user_bytes = plan.max_user_bytes;
  if (is_lossless) {
    m->uses_g0_floor = true;
    if (m->mpmc_core.attach_consumer_group(
            0u, zeroring::SubscribeStart::kOldestAvailable,
            /*is_strict=*/true, /*attach_pin=*/nullptr) != nullptr) {
      m->g0_floor_attached = true;
    }
  }
  return &m->base;
}

void DestroyMpmc(ChannelBacking *b) noexcept {
  reinterpret_cast<MpmcRingChannel *>(b)->~MpmcRingChannel();
}

bool SeedMpmc(ChannelBacking *b, umx_init_fn_t init_fn,
              const RawChannelConfig & /*cfg*/) noexcept {
  auto &c = reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
  uint32_t pos = 0u;
  uint32_t fb = 0u;
  if (!c.try_reserve_raw(1u, pos, fb)) return false;
  const uint32_t frame_off = pos & c.mask();
  init_fn(c.payload_ptr(frame_off));
  c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                 std::memory_order_release);
  c.on_frame_committed(1u);
  return true;
}

umx_err AttachMpmcSub(ChannelBacking *b, const SubscribeOptions &opts,
                      SubscriberBase *out) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  const bool is_lossless = (b->public_flags() == UMX_LOSSLESS);
  if (m->ops && !m->ops->is_copyable) {
    uint32_t expected = 0u;
    if (!m->active_move_sub.compare_exchange_strong(expected, 1u,
                                                    std::memory_order_acq_rel,
                                                    std::memory_order_acquire)) {
      return UMX_ERR_BUSY;
    }
  }

  auto *c = &m->mpmc_core;
  const zeroring::DeliveryMode deliv =
      (is_lossless || opts.backpressure) ? zeroring::DeliveryMode::kStrict
                                         : zeroring::DeliveryMode::kBestEffort;
  const zeroring::SubscribeStart start = ResolveMpmcStart(
      opts.history, is_lossless ? History::kAll : History::kLatest);

  zeroring::SubscriberOptions sopts{};
  sopts.start = start;
  sopts.delivery = deliv;
  sopts.consume = zeroring::ConsumePolicy::kSequential;

  GroupSlot *gs = ::new (
      static_cast<void *>(EngineAccess::MpmcGroupStorage(*out))) GroupSlot{};
  PinSlot *primary_pin = nullptr;
  bool actual_is_strict = false;
  zeroring::DeliveryMode unused_deliv{};
  zeroring::ConsumePolicy unused_consume{};
  if (!c->init_subscriber(sopts, gs, unused_deliv, unused_consume,
                          actual_is_strict, primary_pin)) {
    gs->~GroupSlot();
    if (m->ops && !m->ops->is_copyable) {
      m->active_move_sub.store(0u, std::memory_order_release);
    }
    return b->is_static() ? UMX_ERR_BUSY : UMX_ERR_NO_MEM;
  }

  EngineAccess::SubPrimaryPin(*out) = primary_pin;
  EngineAccess::SubFlags(*out) = static_cast<uint8_t>(
      kSubFlagMpmcAttached | (actual_is_strict ? kSubFlagStrict : 0u));

  if (m->uses_g0_floor && actual_is_strict) {
    pal::LockGuard<pal::Mutex> lk(RegistryMutex());
    ++(m->active_strict_readers);
    if (m->g0_floor_attached) {
      c->detach_group(&c->groups().default_group(), /*is_subscriber=*/false);
      m->g0_floor_attached = false;
    }
  }
  return UMX_OK;
}

void CloseMpmcSub(ChannelBacking *b, SubscriberBase *sub) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if ((EngineAccess::SubFlags(*sub) & kSubFlagMpmcAttached) == 0u) {
    return;
  }
  if (m->ops && !m->ops->is_copyable) {
    m->active_move_sub.store(0u, std::memory_order_release);
  }
  auto *gs = GroupSlotPtr(sub);
  auto *pin = static_cast<PinSlot *>(EngineAccess::SubPrimaryPin(*sub));
  const bool was_strict =
      (EngineAccess::SubFlags(*sub) & kSubFlagStrict) != 0u;
  EngineAccess::SubPrimaryPin(*sub) = nullptr;
  EngineAccess::SubFlags(*sub) = 0u;

  auto *c = &m->mpmc_core;
  zeroring::detail::MpmcCompactPendingFrame no_pend{};
  c->teardown_reader(no_pend, pin, gs, /*is_subscriber=*/true);
  gs->~GroupSlot();

  if (m->uses_g0_floor && was_strict) {
    pal::LockGuard<pal::Mutex> lk(RegistryMutex());
    if (m->active_strict_readers > 0u) {
      --(m->active_strict_readers);
    }
    if (m->active_strict_readers == 0u && !m->g0_floor_attached) {
      if (c->attach_consumer_group(0u,
                                   zeroring::SubscribeStart::kOldestAvailable,
                                   /*is_strict=*/true,
                                   /*attach_pin=*/nullptr) != nullptr) {
        m->g0_floor_attached = true;
      }
    }
  }
}

void MoveMpmcSub(ChannelBacking *b, SubscriberBase *dst,
                 SubscriberBase *src) noexcept {
  if ((EngineAccess::SubFlags(*src) & kSubFlagMpmcAttached) == 0u) {
    return;
  }
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  GroupSlot *new_slot = ::new (
      static_cast<void *>(EngineAccess::MpmcGroupStorage(*dst))) GroupSlot{};
  GroupSlot *old_slot = GroupSlotPtr(src);
  m->mpmc_core.relocate_subscriber(old_slot, new_slot);
  old_slot->~GroupSlot();
  EngineAccess::SubPrimaryPin(*dst) = EngineAccess::SubPrimaryPin(*src);
  EngineAccess::SubPrimaryPin(*src) = nullptr;
}

bool MpmcSubHasData(const ChannelBacking *b,
                    const SubscriberBase *sub) noexcept {
  if ((EngineAccess::SubFlags(*sub) & kSubFlagMpmcAttached) == 0u) {
    return false;
  }
  const GroupSlot *gs = GroupSlotPtrConst(sub);
  auto *c = &reinterpret_cast<MpmcRingChannel *>(const_cast<ChannelBacking *>(b))
                 ->mpmc_core;
  for (uint32_t attempt = 0u; attempt < 4u; ++attempt) {
    uint32_t p = gs->cons_pos.load(std::memory_order_acquire);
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

uint32_t MpmcSubDropped(const ChannelBacking * /*b*/,
                        const SubscriberBase *sub) noexcept {
  if ((EngineAccess::SubFlags(*sub) & kSubFlagMpmcAttached) == 0u) {
    return 0u;
  }
  return GroupSlotPtrConst(sub)->dropped_frames.load(std::memory_order_acquire);
}

struct PeekLatestObjCtx {
  const ObjectTypeOps *ops;
  void *dst;
};

struct PeekPodCtx {
  void *dst;
  uint32_t size;
};

void PeekPodRawCb(const void *payload, uint32_t /*elem_count*/,
                  void *ctx) noexcept {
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

umx_err GetMpmcTopic(ChannelBacking *b, void *out_buf) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (b->payload_kind() == PayloadKind::kObject) {
    if (!m->ops || !m->ops->copy_assign) return UMX_ERR_UNSUPPORTED;
    PeekLatestObjCtx ctx{m->ops, out_buf};
    return m->mpmc_core.try_peek_latest_frame_raw(&PeekObjRawCb, &ctx)
               ? UMX_OK
               : UMX_ERR_EMPTY;
  }
  PeekPodCtx ctx{out_buf, b->meta->payload_size};
  return m->mpmc_core.try_peek_latest_frame_raw(&PeekPodRawCb, &ctx)
             ? UMX_OK
             : UMX_ERR_EMPTY;
}

umx_err LoanMpmcFixed(ChannelBacking *b, LoanBase *out) noexcept {
  auto &c = reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
  uint32_t pos = 0u;
  uint32_t fb = 0u;
  if (!c.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanUserPtr(*out) = c.payload_ptr(pos & c.mask());
  EngineAccess::LoanCapacity(*out) = b->meta->payload_size;
  EngineAccess::LoanFramePos(*out) = pos;
  EngineAccess::LoanReservedFb(*out) = fb;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanMpmcFixed;
  EngineAccess::LoanUsesSbo(*out) = false;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err LoanMpmcObject(ChannelBacking *b, LoanBase *out) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  uint32_t pos = 0u;
  uint32_t fb = 0u;
  if (!m->mpmc_core.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanUserPtr(*out) =
      m->mpmc_core.payload_ptr(pos & m->mpmc_core.mask());
  EngineAccess::LoanCapacity(*out) = m->max_user_bytes;
  EngineAccess::LoanFramePos(*out) = pos;
  EngineAccess::LoanReservedFb(*out) = fb;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanObjRing;
  EngineAccess::LoanConstructed(*out) = false;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err LoanMpmcVar(ChannelBacking *b, uint32_t size, LoanBase *out) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (size == 0u || size > m->max_user_bytes) return UMX_ERR_INVALID;
  uint32_t pos = 0u;
  uint32_t fb = 0u;
  if (!m->mpmc_core.try_reserve_raw(size, pos, fb)) return UMX_ERR_FULL;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanUserPtr(*out) =
      m->mpmc_core.payload_ptr(pos & m->mpmc_core.mask());
  EngineAccess::LoanCapacity(*out) = size;
  EngineAccess::LoanFramePos(*out) = pos;
  EngineAccess::LoanReservedFb(*out) = fb;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanMpmcVar;
  EngineAccess::LoanUsesSbo(*out) = false;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendMpmcLoan(ChannelBacking *b, LoanBase *loan,
                     uint32_t var_len) noexcept {
  auto &c = reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
  const uint32_t pos = EngineAccess::LoanFramePos(*loan);
  const uint32_t frame_off = pos & c.mask();
  const uint8_t kind = EngineAccess::LoanKind(*loan);

  if (kind == EngineAccess::kLoanObjRing) {
    EngineAccess::LoanConstructed(*loan) = false;
    c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                   std::memory_order_release);
    c.on_frame_committed(1u);
  } else if (kind == EngineAccess::kLoanMpmcVar) {
    const uint32_t used_count = var_len;
    const uint32_t used_fb = c.frame_bytes(used_count);
    const uint32_t reserved_fb = EngineAccess::LoanReservedFb(*loan);
    if (reserved_fb > used_fb) {
      if (!c.try_shrink_frame_tail(pos, reserved_fb, used_fb)) {
        c.store_header(
            frame_off + used_fb,
            zeroring::detail::kFrameKindSkip | (reserved_fb - used_fb),
            std::memory_order_release);
      }
    }
    c.store_header(frame_off, zeroring::detail::kFrameKindData | used_count,
                   std::memory_order_release);
    c.on_frame_committed(used_count);
  } else {
    c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                   std::memory_order_release);
    c.on_frame_committed(1u);
  }
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

void DiscardMpmcLoan(ChannelBacking *b, LoanBase *loan) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (EngineAccess::LoanConstructed(*loan) &&
      EngineAccess::LoanKind(*loan) == EngineAccess::kLoanObjRing) {
    if (m->ops && m->ops->destroy) {
      m->ops->destroy(EngineAccess::LoanUserPtr(*loan));
    }
  }
  auto &c = m->mpmc_core;
  const uint32_t pos = EngineAccess::LoanFramePos(*loan);
  const uint32_t reserved_fb = EngineAccess::LoanReservedFb(*loan);
  const uint32_t frame_off = pos & c.mask();
  if (!c.try_shrink_frame_tail(pos, reserved_fb, 0u)) {
    c.store_header(frame_off, zeroring::detail::kFrameKindSkip | reserved_fb,
                   std::memory_order_release);
  }
  c.notify_space();
}

umx_err PublishMpmcFixed(ChannelBacking *b, const void *data,
                         size_t size) noexcept {
  auto &c = reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core;
  uint32_t pos = 0u;
  uint32_t fb = 0u;
  if (!c.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
  const uint32_t frame_off = pos & c.mask();
  ::memcpy(c.payload_ptr(frame_off), data, size);
  c.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                 std::memory_order_release);
  c.on_frame_committed(1u);
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err PublishMpmcObject(ChannelBacking *b, void *src, bool is_move) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (!m->ops) return UMX_ERR_UNSUPPORTED;
  if (is_move ? !m->ops->move_construct : !m->ops->copy_construct) {
    return UMX_ERR_UNSUPPORTED;
  }
  uint32_t pos = 0u;
  uint32_t fb = 0u;
  if (!m->mpmc_core.try_reserve_raw(1u, pos, fb)) return UMX_ERR_FULL;
  const uint32_t frame_off = pos & m->mpmc_core.mask();
  if (is_move) {
    m->ops->move_construct(m->mpmc_core.payload_ptr(frame_off), src);
  } else {
    m->ops->copy_construct(m->mpmc_core.payload_ptr(frame_off), src);
  }
  m->mpmc_core.store_header(frame_off, zeroring::detail::kFrameKindData | 1u,
                            std::memory_order_release);
  m->mpmc_core.on_frame_committed(1u);
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err PublishMpmcVar(ChannelBacking *b, const void *data,
                       size_t size) noexcept {
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (size == 0u || size > m->max_user_bytes) return UMX_ERR_INVALID;
  if (!m->mpmc_core.try_push_bytes_batch(data, size)) return UMX_ERR_FULL;
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err TryRecvMpmcFixed(SubscriberBase *sub, void *out, size_t /*size*/,
                         SampleMeta *meta_out, bool latest_only) noexcept {
  if ((EngineAccess::SubFlags(*sub) & kSubFlagMpmcAttached) == 0u) {
    return UMX_ERR_INVALID;
  }
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  PinSlot *pin = nullptr;
  uint32_t off = 0u;
  uint32_t cnt = 0u;
  auto *primary_pin = static_cast<PinSlot *>(EngineAccess::SubPrimaryPin(*sub));
  if (!MpmcScanAndClaim(&m->mpmc_core, GroupSlotPtr(sub), primary_pin,
                        latest_only, pin, off, cnt)) {
    return UMX_ERR_EMPTY;
  }
  const uint32_t pay_sz = b->meta->payload_size;
  ::memcpy(out, m->mpmc_core.payload_ptr(off), pay_sz);
  m->mpmc_core.release_pin_batch(pin);
  if (meta_out) meta_out->payload_len = pay_sz;
  return UMX_OK;
}

umx_err TryRecvMpmcObject(SubscriberBase *sub, void *dst, SampleMeta *meta_out,
                          bool latest_only, bool construct) noexcept {
  if ((EngineAccess::SubFlags(*sub) & kSubFlagMpmcAttached) == 0u) {
    return UMX_ERR_INVALID;
  }
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  if (!m->ops) return UMX_ERR_INVALID;
  PinSlot *pin = nullptr;
  uint32_t off = 0u;
  uint32_t cnt = 0u;
  auto *primary_pin = static_cast<PinSlot *>(EngineAccess::SubPrimaryPin(*sub));
  if (!MpmcScanAndClaim(&m->mpmc_core, GroupSlotPtr(sub), primary_pin,
                        latest_only, pin, off, cnt)) {
    return UMX_ERR_EMPTY;
  }
  void *src = m->mpmc_core.payload_ptr(off);
  if (construct) {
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

umx_err TryRecvMpmcVarView(SubscriberBase *sub, BytesView *out,
                           bool latest_only) noexcept {
  if ((EngineAccess::SubFlags(*sub) & kSubFlagMpmcAttached) == 0u) {
    return UMX_ERR_INVALID;
  }
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *m = reinterpret_cast<MpmcRingChannel *>(b);
  PinSlot *pin = nullptr;
  uint32_t off = 0u;
  uint32_t cnt = 0u;
  auto *primary_pin = static_cast<PinSlot *>(EngineAccess::SubPrimaryPin(*sub));
  if (!MpmcScanAndClaim(&m->mpmc_core, GroupSlotPtr(sub), primary_pin,
                        latest_only, pin, off, cnt)) {
    return UMX_ERR_EMPTY;
  }
  const auto *base_ptr =
      static_cast<const uint8_t *>(m->mpmc_core.payload_ptr(off));
  RetainBacking(b);
  EngineAccess::SetBytesView(out, b, nullptr, pin, base_ptr, cnt);
  return UMX_OK;
}

umx_err TryRecvMpmcVarCopy(SubscriberBase *sub, void *out, size_t buf_cap,
                           uint32_t *out_len, SampleMeta *meta_out,
                           bool latest_only) noexcept {
  BytesView view;
  const umx_err rc = TryRecvMpmcVarView(sub, &view, latest_only);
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

void ReleaseMpmcViewPin(ChannelBacking *b, void *pin) noexcept {
  reinterpret_cast<MpmcRingChannel *>(b)->mpmc_core.release_pin_batch(
      static_cast<PinSlot *>(pin));
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_mpmc_ring_ops = {
    umx::detail::EngineKind::kMpmcRing,
    &umx::detail::ComputeMpmcLayout,
    &umx::detail::ConstructMpmc,
    &umx::detail::DestroyMpmc,
    &umx::detail::SeedMpmc,
    &umx::detail::AttachMpmcSub,
    &umx::detail::CloseMpmcSub,
    &umx::detail::MoveMpmcSub,
    &umx::detail::MpmcSubHasData,
    &umx::detail::MpmcSubDropped,
    &umx::detail::GetMpmcTopic,
    &umx::detail::LoanMpmcFixed,
    &umx::detail::LoanMpmcObject,
    &umx::detail::LoanMpmcVar,
    &umx::detail::SendMpmcLoan,
    &umx::detail::DiscardMpmcLoan,
    &umx::detail::PublishMpmcFixed,
    &umx::detail::PublishMpmcObject,
    &umx::detail::PublishMpmcVar,
    &umx::detail::TryRecvMpmcFixed,
    &umx::detail::TryRecvMpmcObject,
    &umx::detail::TryRecvMpmcVarCopy,
    &umx::detail::TryRecvMpmcVarView,
    &umx::detail::ReleaseMpmcViewPin,
};
