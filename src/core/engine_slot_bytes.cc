/**
 * @file engine_slot_bytes.cc
 * Variable-length lossy SlotPubSubRing engine (umx_engine_slot_bytes_ops).
 */

#include <string.h>

#include "core/channel_backing.h"
#include "core/engine_slot_common.h"
#include <umx_pal/pal.h>

namespace umx {
namespace detail {
namespace {

bool ComputeSlotBytesLayout(const RawChannelConfig &cfg, bool /*is_static*/,
                            EngineLayoutInfo *out) noexcept {
  return ComputeSlotRingLayoutImpl(cfg, /*is_bytes=*/true, out);
}

ChannelBacking *ConstructSlotBytes(void *base_mem, const RawChannelConfig &cfg,
                                   const EngineLayoutInfo &plan,
                                   const umx_topic_meta_t * /*meta_ptr*/,
                                   bool /*is_lossless*/,
                                   umx_err * /*out_err*/) noexcept {
  ChannelBacking *b =
      ConstructSlotRingImpl(base_mem, cfg, plan, /*is_bytes=*/true);
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  r->max_user_bytes =
      static_cast<uint32_t>(r->slot_core.max_var_payload_bytes());
  return b;
}

umx_err LoanSlotVar(ChannelBacking *b, uint32_t size, LoanBase *out) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  if (size == 0u || size > r->max_user_bytes) return UMX_ERR_INVALID;
  const uint32_t align = b->meta->payload_align;
  void *heap_buf = nullptr;
  bool uses_sbo = false;
  void *mem = AllocLoanStageBuffer(size, align, EngineAccess::LoanSbo(*out),
                                   LoanBase::kSboBytes, &heap_buf, &uses_sbo);
  if (!mem) return UMX_ERR_NO_MEM;
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanHeapBuf(*out) = heap_buf;
  EngineAccess::LoanUserPtr(*out) = mem;
  EngineAccess::LoanUsesSbo(*out) = uses_sbo;
  EngineAccess::LoanCapacity(*out) = size;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSlotVar;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendSlotVarLoan(ChannelBacking *b, LoanBase *loan,
                        uint32_t var_len) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  if (!r->slot_core.try_publish_var_raw(EngineAccess::LoanUserPtr(*loan),
                                        var_len)) {
    return UMX_ERR_BUSY;
  }
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err PublishSlotVar(ChannelBacking *b, const void *data,
                         size_t size) noexcept {
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  if (size == 0u || size > r->max_user_bytes) return UMX_ERR_INVALID;
  if (!r->slot_core.try_publish_var_raw(data, size)) return UMX_ERR_BUSY;
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err TryRecvSlotVarCopy(SubscriberBase *sub, void *out, size_t buf_cap,
                           uint32_t *out_len, SampleMeta *meta_out,
                           bool latest_only) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  auto s = RestoreSlotSub(&r->slot_core, sub);
  const auto res = latest_only ? s.try_read_latest_var_raw(out, buf_cap)
                               : s.try_read_var_raw(out, buf_cap);
  SaveSlotSub(s, sub);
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

umx_err TryRecvSlotVarView(SubscriberBase *sub, BytesView *out,
                           bool latest_only) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  auto *r = reinterpret_cast<SlotRingChannel *>(b);
  auto s = RestoreSlotSub(&r->slot_core, sub);
  if (!s.has_data()) return UMX_ERR_EMPTY;
  const uint32_t alloc_cap = r->max_user_bytes;
  void *buf = pal::AllocAligned(alloc_cap, b->meta->payload_align);
  if (!buf) return UMX_ERR_NO_MEM;
  const auto res = latest_only ? s.try_read_latest_var_raw(buf, alloc_cap)
                               : s.try_read_var_raw(buf, alloc_cap);
  SaveSlotSub(s, sub);
  if (res.count == 0u) {
    pal::FreeAligned(buf);
    return res.truncated ? UMX_ERR_NO_MEM : UMX_ERR_EMPTY;
  }
  const uint32_t actual_len = static_cast<uint32_t>(res.count);
  RetainBacking(b);
  EngineAccess::SetBytesView(out, b, buf, nullptr,
                             static_cast<const uint8_t *>(buf), actual_len);
  return UMX_OK;
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_slot_bytes_ops = {
    umx::detail::EngineKind::kSlotBytes,
    &umx::detail::ComputeSlotBytesLayout,
    &umx::detail::ConstructSlotBytes,
    &umx::detail::DestroySlotRing,
    nullptr,
    &umx::detail::AttachSlotSub,
    nullptr,
    nullptr,
    &umx::detail::SlotSubHasData,
    nullptr,
    nullptr,
    nullptr,
    nullptr,
    &umx::detail::LoanSlotVar,
    &umx::detail::SendSlotVarLoan,
    nullptr,
    nullptr,
    nullptr,
    &umx::detail::PublishSlotVar,
    nullptr,
    nullptr,
    &umx::detail::TryRecvSlotVarCopy,
    &umx::detail::TryRecvSlotVarView,
    nullptr,
};
