/**
 * @file engine_snap_u32.cc
 * Lock-free single-word (<= 4 B, align <= 4) snapshot engine (umx_engine_snap_u32_ops).
 */

#include <string.h>

#include <atomic>
#include <new>
#include <type_traits>

#include "core/channel_backing.h"
#include <umx_pal/pal.h>

namespace umx {
namespace detail {
namespace {

struct SnapU32Channel {
  ChannelBacking base{};
  std::atomic<uint32_t> value{0u};
};

static_assert(sizeof(SnapU32Channel) == (sizeof(void *) == 4u ? 40u : 56u),
              "SnapU32Channel must be 40 B (M3) / 56 B (x86-64)");

bool ComputeSnapU32Layout(const RawChannelConfig &cfg, bool /*is_static*/,
                          EngineLayoutInfo *out) noexcept {
  out->block_align = alignof(SnapU32Channel);
  out->total_bytes = sizeof(SnapU32Channel);
  out->max_user_bytes = cfg.payload_size;
  return true;
}

ChannelBacking *ConstructSnapU32(void *base_mem,
                                 const RawChannelConfig & /*cfg*/,
                                 const EngineLayoutInfo & /*plan*/,
                                 const umx_topic_meta_t * /*meta_ptr*/,
                                 bool /*is_lossless*/,
                                 umx_err * /*out_err*/) noexcept {
  auto *s = ::new (base_mem) SnapU32Channel();
  return &s->base;
}

bool SeedSnapU32(ChannelBacking *b, umx_init_fn_t init_fn,
                 const RawChannelConfig & /*cfg*/) noexcept {
  auto *s = reinterpret_cast<SnapU32Channel *>(b);
  uint32_t val = 0u;
  init_fn(&val);
  s->value.store(val, std::memory_order_release);
  (void)BumpSnapSeq(&b->hot);
  return true;
}

umx_err GetSnapU32Topic(ChannelBacking *b, void *out_buf) noexcept {
  if (b->hot.published_count.load(std::memory_order_acquire) == 0u) {
    return UMX_ERR_EMPTY;
  }
  const uint32_t v =
      reinterpret_cast<const SnapU32Channel *>(b)->value.load(
          std::memory_order_acquire);
  ::memcpy(out_buf, &v, b->meta->payload_size);
  return UMX_OK;
}

umx_err LoanSnapU32Fixed(ChannelBacking *b, LoanBase *out) noexcept {
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  uint8_t *sbo = EngineAccess::LoanSbo(*out);
  EngineAccess::LoanUserPtr(*out) = sbo;
  ::memset(sbo, 0, sizeof(uint32_t));
  EngineAccess::LoanCapacity(*out) = b->meta->payload_size;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSnapU32;
  EngineAccess::LoanUsesSbo(*out) = true;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendSnapU32Loan(ChannelBacking *b, LoanBase *loan,
                        uint32_t /*var_len*/) noexcept {
  auto *s = reinterpret_cast<SnapU32Channel *>(b);
  uint32_t val = 0u;
  ::memcpy(&val, EngineAccess::LoanUserPtr(*loan), b->meta->payload_size);
  s->value.store(val, std::memory_order_release);
  (void)BumpSnapSeq(&b->hot);
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err PublishSnapU32Fixed(ChannelBacking *b, const void *data,
                            size_t size) noexcept {
  auto *s = reinterpret_cast<SnapU32Channel *>(b);
  uint32_t v = 0u;
  ::memcpy(&v, data, size);
  s->value.store(v, std::memory_order_release);
  (void)BumpSnapSeq(&b->hot);
  NotifyChannelHot(&b->hot);
  return UMX_OK;
}

umx_err TryRecvSnapU32Fixed(SubscriberBase *sub, void *out, size_t /*size*/,
                            SampleMeta *meta_out,
                            bool /*latest_only*/) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  const uint32_t pub1 =
      b->hot.published_count.load(std::memory_order_acquire);
  if (pub1 == 0u || pub1 == EngineAccess::SubNextSeq(*sub)) {
    return UMX_ERR_EMPTY;
  }
  const uint32_t pay_sz = b->meta->payload_size;
  const uint32_t v =
      reinterpret_cast<const SnapU32Channel *>(b)->value.load(
          std::memory_order_acquire);
  ::memcpy(out, &v, pay_sz);
  RecordSnapConsume(pub1, sub);
  if (meta_out) meta_out->payload_len = pay_sz;
  return UMX_OK;
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_snap_u32_ops = {
    umx::detail::EngineKind::kSnapU32,
    &umx::detail::ComputeSnapU32Layout,
    &umx::detail::ConstructSnapU32,
    nullptr,
    &umx::detail::SeedSnapU32,
    &umx::detail::AttachSnapSub,
    nullptr,
    nullptr,
    &umx::detail::SnapHasData,
    nullptr,
    &umx::detail::GetSnapU32Topic,
    &umx::detail::LoanSnapU32Fixed,
    nullptr,
    nullptr,
    &umx::detail::SendSnapU32Loan,
    nullptr,
    &umx::detail::PublishSnapU32Fixed,
    nullptr,
    nullptr,
    &umx::detail::TryRecvSnapU32Fixed,
    nullptr,
    nullptr,
    nullptr,
    nullptr,
};
