/**
 * @file engine_snap_pod.cc
 * Lock-free multi-word POD snapshot engine (umx_engine_snap_pod_ops).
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
      NotifyChannelHot(&base.hot);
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

bool ComputeSnapPodLayout(const RawChannelConfig &cfg, bool /*is_static*/,
                          EngineLayoutInfo *out) noexcept {
  const uint32_t slot_align =
      cfg.payload_align < 4u ? 4u : cfg.payload_align;
  out->param0 = (cfg.payload_size + 3u) / 4u;
  const size_t raw_slot =
      static_cast<size_t>(out->param0) * sizeof(std::atomic<uint32_t>);
  out->param1 = static_cast<uint32_t>(AlignUpSize(raw_slot, slot_align));
  out->block_align =
      std::max(alignof(SnapPodChannel), static_cast<size_t>(slot_align));
  out->data_off = AlignUpSize(sizeof(SnapPodChannel), slot_align);
  out->total_bytes =
      out->data_off + static_cast<size_t>(SnapPodChannel::kSlots) * out->param1;
  out->max_user_bytes = cfg.payload_size;
  return true;
}

ChannelBacking *ConstructSnapPod(void *base_mem, const RawChannelConfig &cfg,
                                 const EngineLayoutInfo &plan,
                                 const umx_topic_meta_t * /*meta_ptr*/,
                                 bool /*is_lossless*/,
                                 umx_err * /*out_err*/) noexcept {
  auto *raw_bytes = static_cast<uint8_t *>(base_mem);
  auto *s = ::new (base_mem) SnapPodChannel();
  s->payload_size = cfg.payload_size;
  s->slot_stride = plan.param1;
  s->word_count = plan.param0;
  s->slots_base = raw_bytes + plan.data_off;
  for (uint32_t i = 0u; i < SnapPodChannel::kSlots; ++i) {
    auto *w = s->SlotWords(i);
    for (uint32_t k = 0u; k < s->word_count; ++k) {
      ::new (&w[k]) std::atomic<uint32_t>(0u);
    }
  }
  return &s->base;
}

bool SeedSnapPod(ChannelBacking *b, umx_init_fn_t init_fn,
                 const RawChannelConfig &cfg) noexcept {
  auto *s = reinterpret_cast<SnapPodChannel *>(b);
  uint32_t idx = 0u;
  uint32_t cver = 0u;
  if (!s->AcquireWriteSlot(&idx, &cver)) return false;

  alignas(16) uint8_t sbo[128]{};
  void *heap_tmp = nullptr;
  bool uses_sbo = false;
  void *tmp = AllocLoanStageBuffer(cfg.payload_size, cfg.payload_align, sbo,
                                   sizeof(sbo), &heap_tmp, &uses_sbo);
  if (!tmp) {
    s->DiscardSlot(idx, cver);
    return false;
  }
  if (!uses_sbo) {
    ::memset(tmp, 0, cfg.payload_size);
  }
  init_fn(tmp);
  s->WriteSlotWords(idx, tmp);
  if (heap_tmp) pal::FreeAligned(heap_tmp);
  s->CommitSlot(idx, cver, /*notify=*/false);
  return true;
}

umx_err GetSnapPodTopic(ChannelBacking *b, void *out_buf) noexcept {
  if (b->hot.published_count.load(std::memory_order_acquire) == 0u) {
    return UMX_ERR_EMPTY;
  }
  return reinterpret_cast<const SnapPodChannel *>(b)->ReadLatest(out_buf)
             ? UMX_OK
             : UMX_ERR_BUSY;
}

umx_err LoanSnapPodFixed(ChannelBacking *b, LoanBase *out) noexcept {
  auto *s = reinterpret_cast<SnapPodChannel *>(b);
  uint32_t idx = 0u;
  uint32_t cver = 0u;
  if (!s->AcquireWriteSlot(&idx, &cver)) return UMX_ERR_BUSY;

  const uint32_t pay_sz = b->meta->payload_size;
#if defined(__SANITIZE_THREAD__)
  const uint32_t pay_al = b->meta->payload_align;
  void *heap_buf = nullptr;
  bool uses_sbo = false;
  void *mem = AllocLoanStageBuffer(pay_sz, pay_al, EngineAccess::LoanSbo(*out),
                                   LoanBase::kSboBytes, &heap_buf, &uses_sbo);
  if (!mem) {
    s->DiscardSlot(idx, cver);
    return UMX_ERR_NO_MEM;
  }
  EngineAccess::LoanHeapBuf(*out) = heap_buf;
  EngineAccess::LoanUserPtr(*out) = mem;
  EngineAccess::LoanUsesSbo(*out) = uses_sbo;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSnapPodStaged;
#else
  EngineAccess::LoanUserPtr(*out) = s->SlotWords(idx);
  EngineAccess::LoanUsesSbo(*out) = false;
  EngineAccess::LoanKind(*out) = EngineAccess::kLoanSnapPodDirect;
#endif
  RetainBacking(b);
  EngineAccess::LoanBacking(*out) = b;
  EngineAccess::LoanCapacity(*out) = pay_sz;
  EngineAccess::LoanSlotIdx(*out) = idx;
  EngineAccess::LoanSlotVer(*out) = cver;
  EngineAccess::LoanErr(*out) = UMX_OK;
  return UMX_OK;
}

umx_err SendSnapPodLoan(ChannelBacking *b, LoanBase *loan,
                        uint32_t /*var_len*/) noexcept {
  auto *s = reinterpret_cast<SnapPodChannel *>(b);
  if (EngineAccess::LoanKind(*loan) == EngineAccess::kLoanSnapPodStaged) {
    s->WriteSlotWords(EngineAccess::LoanSlotIdx(*loan),
                      EngineAccess::LoanUserPtr(*loan));
  }
  s->CommitSlot(EngineAccess::LoanSlotIdx(*loan),
                EngineAccess::LoanSlotVer(*loan), /*notify=*/true);
  return UMX_OK;
}

void DiscardSnapPodLoan(ChannelBacking *b, LoanBase *loan) noexcept {
  reinterpret_cast<SnapPodChannel *>(b)->DiscardSlot(
      EngineAccess::LoanSlotIdx(*loan), EngineAccess::LoanSlotVer(*loan));
}

umx_err PublishSnapPodFixed(ChannelBacking *b, const void *data,
                            size_t /*size*/) noexcept {
  auto *s = reinterpret_cast<SnapPodChannel *>(b);
  uint32_t idx = 0u;
  uint32_t cver = 0u;
  if (!s->AcquireWriteSlot(&idx, &cver)) return UMX_ERR_BUSY;
  s->WriteSlotWords(idx, data);
  s->CommitSlot(idx, cver, /*notify=*/true);
  return UMX_OK;
}

umx_err TryRecvSnapPodFixed(SubscriberBase *sub, void *out, size_t /*size*/,
                            SampleMeta *meta_out,
                            bool /*latest_only*/) noexcept {
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  const uint32_t pub1 =
      b->hot.published_count.load(std::memory_order_acquire);
  if (pub1 == 0u || pub1 == EngineAccess::SubNextSeq(*sub)) {
    return UMX_ERR_EMPTY;
  }
  if (!reinterpret_cast<const SnapPodChannel *>(b)->ReadLatest(out)) {
    return UMX_ERR_EMPTY;
  }
  RecordSnapConsume(pub1, sub);
  if (meta_out) meta_out->payload_len = b->meta->payload_size;
  return UMX_OK;
}

}  // namespace
}  // namespace detail
}  // namespace umx

extern "C" const struct umx_engine_ops_s umx_engine_snap_pod_ops = {
    umx::detail::EngineKind::kSnapPod,
    &umx::detail::ComputeSnapPodLayout,
    &umx::detail::ConstructSnapPod,
    nullptr,
    &umx::detail::SeedSnapPod,
    &umx::detail::AttachSnapSub,
    nullptr,
    nullptr,
    &umx::detail::SnapHasData,
    nullptr,
    &umx::detail::GetSnapPodTopic,
    &umx::detail::LoanSnapPodFixed,
    nullptr,
    nullptr,
    &umx::detail::SendSnapPodLoan,
    &umx::detail::DiscardSnapPodLoan,
    &umx::detail::PublishSnapPodFixed,
    nullptr,
    nullptr,
    &umx::detail::TryRecvSnapPodFixed,
    nullptr,
    nullptr,
    nullptr,
    nullptr,
};
