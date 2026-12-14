/**
 * @file engine_slot_common.h
 * Internal shared layout & subscriber cursor mirror helpers for SlotFixed and
 * SlotBytes split engines.
 */

#pragma once

#include <string.h>

#include <algorithm>
#include <new>
#include <type_traits>

#include "core/channel_backing.h"
#include <zeroring/core/config.h>
#include <zeroring/slot_pubsub_ring.h>

namespace umx {
namespace detail {

struct SlotSubMirror {
  zeroring::detail::SlotPubSubRingCore *core;
  uint32_t next_seq;
  uint32_t dropped;
};

static_assert(
    sizeof(SlotSubMirror) == sizeof(zeroring::detail::SlotPubSubSubscriberCore),
    "SlotSubMirror size mismatch");
static_assert(
    std::is_trivially_destructible<
        zeroring::detail::SlotPubSubSubscriberCore>::value &&
        std::is_standard_layout<
            zeroring::detail::SlotPubSubSubscriberCore>::value,
    "SlotPubSubSubscriberCore must remain trivially destructible and standard-layout");

inline void SaveSlotSub(const zeroring::detail::SlotPubSubSubscriberCore &sub,
                        SubscriberBase *out) noexcept {
  SlotSubMirror m{};
  ::memcpy(&m, &sub, sizeof(m));
  EngineAccess::SubNextSeq(*out) = m.next_seq;
  EngineAccess::SubDropped(*out) = m.dropped;
}

inline zeroring::detail::SlotPubSubSubscriberCore RestoreSlotSub(
    zeroring::detail::SlotPubSubRingCore *core,
    const SubscriberBase *sub) noexcept {
  zeroring::detail::SlotPubSubSubscriberCore s(core,
                                               zeroring::SubscribeStart::kTail);
  SlotSubMirror m{core, EngineAccess::SubNextSeq(*sub),
                  EngineAccess::SubDropped(*sub)};
  ::memcpy(static_cast<void *>(&s), &m, sizeof(m));
  return s;
}

inline zeroring::SubscribeStart ResolveSlotStart(History req) noexcept {
  const History eff = (req != History::kDefault) ? req : History::kLatest;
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

struct SlotRingChannel {
  ChannelBacking base{};
  zeroring::detail::SlotPubSubRingCore slot_core;
  uint32_t max_user_bytes{0u};

  SlotRingChannel(const zeroring::SlotPubSubOptions &sopt, uint32_t elem_sz,
                  uint32_t elem_align, bool var_len, uint32_t max_bytes) noexcept
      : slot_core(sopt, elem_sz, elem_align, var_len),
        max_user_bytes(max_bytes) {}
};

inline bool ComputeSlotRingLayoutImpl(const RawChannelConfig &cfg, bool is_bytes,
                                      EngineLayoutInfo *out) noexcept {
  zeroring::SlotPubSubOptions sopt{};
  if (is_bytes) {
    uint32_t gran = cfg.payload_align < 32u ? 32u : cfg.payload_align;
    gran = RoundUpPow2U32(gran);
    uint32_t caps = static_cast<uint32_t>((cfg.depth + gran - 1u) / gran);
    if (caps < 4u) caps = 4u;
    sopt.capacity = RoundUpPow2U32(caps);
    sopt.granule_bytes = gran;
  } else {
    sopt.capacity = cfg.depth < 2u ? 2u : RoundUpPow2U32(cfg.depth);
  }
  sopt.enable_notify = false;
  sopt.notify_hooks = nullptr;

  const uint32_t elem_sz = is_bytes ? 1u : cfg.payload_size;
  const auto layout = zeroring::detail::SlotPubSubRingCore::ComputeLayout(
      sopt, elem_sz, cfg.payload_align, is_bytes);
  const size_t ext_align = std::max(
      std::max<size_t>(alignof(void *),
                       std::max<size_t>(cfg.payload_align, layout.data_align)),
      static_cast<size_t>(zeroring::kCacheLineSize));

  out->block_align = std::max(alignof(SlotRingChannel), ext_align);
  out->data_off = AlignUpSize(sizeof(SlotRingChannel), ext_align);
  out->aux_size = layout.total_bytes;
  out->total_bytes = out->data_off + out->aux_size;
  out->param0 = static_cast<uint32_t>(sopt.capacity);
  out->param1 = static_cast<uint32_t>(sopt.granule_bytes);
  out->max_user_bytes =
      is_bytes ? (((sopt.capacity >> 1u) * sopt.granule_bytes) -
                  static_cast<uint32_t>(sizeof(uint32_t)))
               : cfg.payload_size;
  return true;
}

inline ChannelBacking *ConstructSlotRingImpl(void *base_mem,
                                             const RawChannelConfig &cfg,
                                             const EngineLayoutInfo &plan,
                                             bool is_bytes) noexcept {
  auto *raw_bytes = static_cast<uint8_t *>(base_mem);
  zeroring::SlotPubSubOptions sopt{};
  sopt.capacity = plan.param0;
  sopt.granule_bytes = plan.param1;
  sopt.enable_notify = false;
  sopt.notify_hooks = nullptr;
  sopt.external_buffer = raw_bytes + plan.data_off;
  sopt.external_bytes = plan.aux_size;
  auto *r = ::new (base_mem) SlotRingChannel(
      sopt, is_bytes ? 1u : cfg.payload_size, cfg.payload_align, is_bytes,
      plan.max_user_bytes);
  return &r->base;
}

inline void DestroySlotRing(ChannelBacking *b) noexcept {
  reinterpret_cast<SlotRingChannel *>(b)->~SlotRingChannel();
}

inline umx_err AttachSlotSub(ChannelBacking *b, const SubscribeOptions &opts,
                             SubscriberBase *out) noexcept {
  if (opts.backpressure) {
    return UMX_ERR_MODE_MISMATCH;
  }
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  const zeroring::SubscribeStart start = ResolveSlotStart(opts.history);
  zeroring::detail::SlotPubSubSubscriberCore tmp(&r->slot_core, start);
  SaveSlotSub(tmp, out);
  return UMX_OK;
}

inline bool SlotSubHasData(const ChannelBacking *b,
                           const SubscriberBase *sub) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(const_cast<ChannelBacking *>(b));
  auto s = RestoreSlotSub(&r->slot_core, sub);
  return s.has_data();
}

}  // namespace detail
}  // namespace umx
