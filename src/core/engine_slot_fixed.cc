/**
 * @file engine_slot_fixed.cc
 * Fixed-payload lossy SlotPubSubRing engine (umx_engine_slot_fixed_ops).
 */

#include <string.h>

#include "core/channel_backing.h"
#include "core/engine_slot_common.h"
#include <umx_pal/pal.h>

namespace umx {
namespace detail {
namespace {

bool ComputeSlotFixedLayout(const RawChannelConfig &cfg, bool /*is_static*/,
                            EngineLayoutInfo *out) noexcept {
  return ComputeSlotRingLayoutImpl(cfg, /*is_bytes=*/false, out);
}

ChannelBacking *ConstructSlotFixed(void *base_mem, const RawChannelConfig &cfg,
                                   const EngineLayoutInfo &plan,
                                   const umx_topic_meta_t * /*meta_ptr*/,
                                   bool /*is_lossless*/,
                                   umx_err * /*out_err*/) noexcept {
  return ConstructSlotRingImpl(base_mem, cfg, plan, /*is_bytes=*/false);
}

bool SeedSlotFixed(ChannelBacking *b, umx_init_fn_t init_fn,
                   const RawChannelConfig &cfg) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  alignas(16) uint8_t sbo[128]{};
  void *heap_tmp = nullptr;
  bool uses_sbo = false;
  void *tmp = AllocLoanStageBuffer(cfg.payload_size, cfg.payload_align, sbo,
                                   sizeof(sbo), &heap_tmp, &uses_sbo);
  if (!tmp) return false;
  if (!uses_sbo) {
    ::memset(tmp, 0, cfg.payload_size);
  }
  init_fn(tmp);
  const bool ok = r->slot_core.try_publish_fixed_raw(tmp, cfg.payload_size);
  if (heap_tmp) pal::FreeAligned(heap_tmp);
  return ok;
}

umx_err GetSlotFixedTopic(ChannelBacking *b, void *out_buf) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  zeroring::detail::SlotPubSubSubscriberCore tmp(
      &r->slot_core, zeroring::SubscribeStart::kLatestSample);
  return tmp.try_pop_latest_fixed_raw(out_buf, b->meta->payload_size)
             ? UMX_OK
             : UMX_ERR_EMPTY;
}

umx_err LoanSlotFixed(ChannelBacking *b, LoanBase *out) noexcept {
  const uint32_t pay_sz = b->meta->payload_size;
  const uint32_t pay_al = b->meta->payload_align;
  void *heap_buf = nullptr;
  bool uses_sbo = false;
  void *mem = AllocLoanStageBuffer(pay_sz, pay_al, EngineAccess::LoanSbo(*out),
                                   LoanBase::kSboBytes, &heap_buf, &uses_sbo);
  if (!mem) return UMX_ERR_NO_MEM;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanHeapBuf(*out) = heap_buf;
  EngineAccess::LoanUserPtr(*out) = mem;
  EngineAccess::LoanUsesSbo(*out) = uses_sbo;
  EngineAccess::LoanCapacity(*out) = pay_sz;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSlotFixed;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendSlotFixedLoan(ChannelBacking *b, LoanBase *loan,
                          uint32_t /*var_len*/) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  if (!r->slot_core.try_publish_fixed_raw(EngineAccess::LoanUserPtr(*loan),
                                          b->meta->payload_size)) {
    return UMX_ERR_BUSY;
  }
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err PublishSlotFixed(ChannelBacking *b, const void *data,
                           size_t size) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  if (!r->slot_core.try_publish_fixed_raw(data, size)) return UMX_ERR_BUSY;
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err TryRecvSlotFixed(SubscriberBase *sub, void *out, size_t /*size*/,
                         SampleMeta *meta_out, bool latest_only) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  const uint32_t pay_sz = b->meta->payload_size;
  auto s = RestoreSlotSub(&r->slot_core, sub);
  const bool ok = latest_only ? s.try_pop_latest_fixed_raw(out, pay_sz)
                              : s.try_pop_fixed_raw(out, pay_sz);
  SaveSlotSub(s, sub);
  if (!ok) return UMX_ERR_EMPTY;
  if (meta_out) meta_out->payload_len = pay_sz;
  return UMX_OK;
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_slot_fixed_ops = {
    umx::detail::EngineKind::kSlotFixed,
    &umx::detail::ComputeSlotFixedLayout,
    &umx::detail::ConstructSlotFixed,
    &umx::detail::DestroySlotRing,
    &umx::detail::SeedSlotFixed,
    &umx::detail::AttachSlotSub,
    nullptr,
    nullptr,
    &umx::detail::SlotSubHasData,
    nullptr,
    &umx::detail::GetSlotFixedTopic,
    &umx::detail::LoanSlotFixed,
    nullptr,
    nullptr,
    &umx::detail::SendSlotFixedLoan,
    nullptr,
    &umx::detail::PublishSlotFixed,
    nullptr,
    nullptr,
    &umx::detail::TryRecvSlotFixed,
    nullptr,
    nullptr,
    nullptr,
    nullptr,
};
