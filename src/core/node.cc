/**
 * @file node.cc
 * Core UMX runtime: ProcessRegistry, generic EngineOps dispatch,
 * lazy NotifyRuntimeOps hook (zero Dispatcher/ZeroRing link dependency for polling).
 */

#include <umx/node.h>

#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <atomic>
#include <new>

#include "core/channel_backing.h"
#include "core/channel_header.h"
#include <umx/detail/object_ops.h>
#include <umx_pal/pal.h>

namespace umx {

using detail::LoanBase;
using detail::PublisherBase;
using detail::RawChannelConfig;
using detail::SubscriberBase;

namespace detail {

std::atomic<const NotifyRuntimeOps *> g_notify_ops{nullptr};

}  // namespace detail

namespace {

using namespace detail;

struct ProcessRegistry {
  pal::Mutex mu{};
  uint32_t node_refcount{0u};
  uint32_t live_backings{0u};
  ChannelBacking *channels_head{nullptr};
  DispatcherOptions dispatcher_opts{};
  DispatcherMode dispatcher_mode{DispatcherMode::kLazy};
};

ProcessRegistry g_registry;
std::atomic<const EngineOps *>
    g_engines[static_cast<size_t>(EngineKind::kEngineCount)]{};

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

inline bool IsValidPublicFlags(uint32_t flags) noexcept {
  return flags == 0u || flags == UMX_BACKPRESSURE || flags == UMX_LOSSLESS;
}

void DestroyChannelBacking(ChannelBacking *b,
                           bool count_as_live = true) noexcept {
  if (!b) return;
  const NotifyRuntimeOps *nops =
      g_notify_ops.load(std::memory_order_acquire);
  if (nops && nops->unbind_hot) {
    nops->unbind_hot(&b->hot);
  }
  const bool is_static = b->is_static();
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (ops && ops->destroy) {
    ops->destroy(b);
  }
  if (!is_static) {
    pal::FreeAligned(b);
  }
  if (count_as_live) {
    bool should_reset = false;
    {
      pal::LockGuard<pal::Mutex> lk(g_registry.mu);
      if (g_registry.live_backings > 0u &&
          --g_registry.live_backings == 0u &&
          g_registry.node_refcount == 0u) {
        should_reset = true;
      }
    }
    if (should_reset && nops && nops->reset_default_hub) {
      nops->reset_default_hub();
    }
  }
}

umx_err ValidateRawConfig(const char *path,
                          const RawChannelConfig &cfg) noexcept {
  if (!path || !ValidateTopicName(path)) return UMX_ERR_INVALID;
  if (cfg.depth == 0u || !cfg.engine_ops) return UMX_ERR_INVALID;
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

bool BuildFullLayoutPlan(const RawChannelConfig &cfg, bool is_static,
                         size_t path_buf_len, EngineLayoutInfo *out) noexcept {
  if (!cfg.engine_ops || !cfg.engine_ops->compute_layout) return false;
  EngineLayoutInfo plan{};
  if (!cfg.engine_ops->compute_layout(cfg, is_static, &plan)) {
    return false;
  }
  if (cfg.static_meta == nullptr) {
    size_t cur = AlignUpSize(plan.total_bytes, alignof(umx_topic_meta_t));
    plan.meta_off = cur;
    cur += sizeof(umx_topic_meta_t);
    plan.name_off = cur;
    cur += path_buf_len;
    plan.block_align =
        std::max(plan.block_align, alignof(umx_topic_meta_t));
    plan.total_bytes = cur;
  }
  *out = plan;
  return true;
}

ChannelBacking *CreateEngineChannel(const char *path,
                                    const RawChannelConfig &cfg,
                                    void *static_buf, size_t static_bytes,
                                    umx_err *out_err) noexcept {
  if (!cfg.engine_ops || !cfg.engine_ops->construct) {
    if (out_err) *out_err = UMX_ERR_INVALID;
    return nullptr;
  }
  RegisterEngineOps(cfg.engine_ops);

  const bool is_static = (static_buf != nullptr);
  const size_t path_len = ::strlen(path);

  EngineLayoutInfo plan{};
  if (!BuildFullLayoutPlan(cfg, is_static, path_len + 1u, &plan)) {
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

  const bool is_lossless = (cfg.flags == UMX_LOSSLESS);
  umx_err crc = UMX_OK;
  ChannelBacking *b = cfg.engine_ops->construct(
      base_mem, cfg, plan, meta_ptr, is_lossless, &crc);
  if (!b) {
    if (!is_static) pal::FreeAligned(base_mem);
    if (out_err) *out_err = (crc != UMX_OK) ? crc : UMX_ERR_NO_MEM;
    return nullptr;
  }

  b->refcount.store(1u, std::memory_order_relaxed);
  b->engine_kind = cfg.engine_ops->kind;
  b->encoding = static_cast<uint8_t>(cfg.encoding);
  b->backing_flags = bflags;
  b->meta = meta_ptr;
  b->next = nullptr;
  b->hot.notify_topic_id.store(0u, std::memory_order_release);

  if (cfg.init_fn != nullptr && cfg.engine_ops->seed_init != nullptr) {
    if (!cfg.engine_ops->seed_init(b, cfg.init_fn, cfg)) {
      DestroyChannelBacking(b, /*count_as_live=*/false);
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

ChannelBacking *FindChannelLocked(const char *path) noexcept {
  for (ChannelBacking *b = g_registry.channels_head; b != nullptr; b = b->next) {
    if (b->meta && b->meta->name && ::strcmp(b->meta->name, path) == 0) {
      return b;
    }
  }
  return nullptr;
}

umx_err EnsureChannelRetained(const char *path, const RawChannelConfig &cfg,
                              ChannelBacking **out_b) noexcept {
  const umx_err vrc = ValidateRawConfig(path, cfg);
  if (vrc != UMX_OK) return vrc;

  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (ChannelBacking *ex = FindChannelLocked(path)) {
      const umx_err crc = CheckContractCompat(ex, cfg);
      if (crc != UMX_OK) return crc;
      RetainBacking(ex);
      *out_b = ex;
      return UMX_OK;
    }
  }

  umx_err crc = UMX_OK;
  ChannelBacking *cand = CreateEngineChannel(path, cfg, nullptr, 0u, &crc);
  if (!cand) return crc;

  ChannelBacking *winner = nullptr;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (ChannelBacking *ex = FindChannelLocked(path)) {
      const umx_err krc = CheckContractCompat(ex, cfg);
      if (krc != UMX_OK) {
        winner = nullptr;
        crc = krc;
      } else {
        RetainBacking(ex);
        winner = ex;
      }
    } else {
      cand->next = g_registry.channels_head;
      g_registry.channels_head = cand;
      ++g_registry.live_backings;
      RetainBacking(cand);  // 1 ref for registry list, 1 ref for caller
      winner = cand;
      cand = nullptr;
    }
  }

  if (cand) {
    DestroyChannelBacking(cand, /*count_as_live=*/false);
  }
  if (!winner) return crc;
  *out_b = winner;
  return UMX_OK;
}

bool AcquireNodeRef(const NodeOptions &opts, DispatcherMode *out_effective_mode,
                    umx_err *out_err) noexcept {
  if (opts.dispatcher_mode != DispatcherMode::kLazy &&
      opts.dispatcher_mode != DispatcherMode::kExplicitOnly &&
      opts.dispatcher_mode != DispatcherMode::kExternal) {
    if (out_err) *out_err = UMX_ERR_INVALID;
    return false;
  }

  pal::LockGuard<pal::Mutex> lk(g_registry.mu);
  if (g_registry.node_refcount == 0u) {
    g_registry.dispatcher_opts = opts.dispatcher;
    g_registry.dispatcher_mode = opts.dispatcher_mode;
  }
  ++g_registry.node_refcount;
  if (out_effective_mode) *out_effective_mode = g_registry.dispatcher_mode;
  if (out_err) *out_err = UMX_OK;
  return true;
}

void ReleaseNodeRef() noexcept {
  ChannelBacking *channels_to_release = nullptr;
  bool should_reset = false;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (g_registry.node_refcount == 0u || --g_registry.node_refcount != 0u) {
      return;
    }
    channels_to_release = g_registry.channels_head;
    g_registry.channels_head = nullptr;
    should_reset = (g_registry.live_backings == 0u);
  }

  ChannelBacking *cur = channels_to_release;
  while (cur != nullptr) {
    ChannelBacking *nxt = cur->next;
    cur->next = nullptr;
    ReleaseBacking(cur);
    cur = nxt;
  }

  if (should_reset) {
    const NotifyRuntimeOps *nops =
        g_notify_ops.load(std::memory_order_acquire);
    if (nops && nops->reset_default_hub) {
      nops->reset_default_hub();
    }
  }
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

}  // namespace

namespace detail {

// ============================================================================
// Shared Internal Helpers Exported via channel_backing.h
// ============================================================================

pal::Mutex &RegistryMutex() noexcept { return g_registry.mu; }

void GetDispatcherConfig(DispatcherOptions *out_opts,
                         DispatcherMode *out_mode) noexcept {
  if (out_opts) *out_opts = g_registry.dispatcher_opts;
  if (out_mode) *out_mode = g_registry.dispatcher_mode;
}

void ResetDefaultNodeForTest() noexcept {
  uint32_t st = g_default_node.state.load(std::memory_order_acquire);
  if (st == 2u && g_default_node.state.compare_exchange_strong(
                      st, 0u, std::memory_order_acq_rel,
                      std::memory_order_acquire)) {
    reinterpret_cast<Node *>(g_default_node.buf)->~Node();
  }
}

void RetainBacking(ChannelBacking *b) noexcept {
  if (b) {
    b->refcount.fetch_add(1u, std::memory_order_relaxed);
  }
}

void ReleaseBacking(ChannelBacking *b) noexcept {
  if (b && b->refcount.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
    DestroyChannelBacking(b);
  }
}

void RegisterEngineOps(const EngineOps *ops) noexcept {
  if (!ops) return;
  const size_t idx = static_cast<size_t>(ops->kind);
  if (idx < static_cast<size_t>(EngineKind::kEngineCount)) {
    g_engines[idx].store(ops, std::memory_order_release);
  }
}

const EngineOps *GetRegisteredEngineOps(EngineKind kind) noexcept {
  const size_t idx = static_cast<size_t>(kind);
  if (idx >= static_cast<size_t>(EngineKind::kEngineCount)) return nullptr;
  return g_engines[idx].load(std::memory_order_acquire);
}

uint32_t BumpSnapSeq(ChannelHotHeader *hot) noexcept {
  uint32_t cur = hot->published_count.load(std::memory_order_relaxed);
  uint32_t next = 0u;
  do {
    next = (cur + 1u) | kSnapSeqValidBit;
  } while (!hot->published_count.compare_exchange_weak(
      cur, next, std::memory_order_release, std::memory_order_relaxed));
  return next;
}

void RecordSnapConsume(uint32_t pub_seq, SubscriberBase *sub) noexcept {
  uint32_t &next_seq = EngineAccess::SubNextSeq(*sub);
  if (next_seq != 0u) {
    const uint32_t adv = (pub_seq - next_seq) & 0x7FFFFFFFu;
    if (adv > 1u) {
      EngineAccess::SubDropped(*sub) += (adv - 1u);
    }
  }
  next_seq = pub_seq;
}

umx_err AttachSnapSub(ChannelBacking *b, const SubscribeOptions &opts,
                      SubscriberBase *out) noexcept {
  if (opts.backpressure) {
    return UMX_ERR_MODE_MISMATCH;
  }
  const History eff_hist = ResolveTopicHistory(b->public_flags(), opts.history);
  EngineAccess::SubNextSeq(*out) =
      (eff_hist == History::kNone)
          ? b->hot.published_count.load(std::memory_order_acquire)
          : 0u;
  EngineAccess::SubDropped(*out) = 0u;
  return UMX_OK;
}

bool SnapHasData(const ChannelBacking *b, const SubscriberBase *sub) noexcept {
  const uint32_t cur = b->hot.published_count.load(std::memory_order_acquire);
  return cur != 0u && cur != EngineAccess::SubNextSeq(*sub);
}

void *AllocLoanStageBuffer(uint32_t size, uint32_t align, void *sbo,
                           size_t sbo_size, void **out_heap,
                           bool *out_uses_sbo) noexcept {
  if (size <= sbo_size && align <= 16u) {
    *out_heap = nullptr;
    *out_uses_sbo = true;
    return sbo;
  }
  void *mem = pal::AllocAligned(size, align);
  if (!mem) {
    *out_heap = nullptr;
    *out_uses_sbo = false;
    return nullptr;
  }
  *out_heap = mem;
  *out_uses_sbo = false;
  return mem;
}

bool SubHasDataPred(void *ctx) noexcept {
  return ctx && static_cast<const SubscriberBase *>(ctx)->HasData();
}

}  // namespace detail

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
    const detail::EngineOps *ops =
        detail::GetRegisteredEngineOps(backing_->engine_kind);
    if (ops && ops->release_view_pin) {
      ops->release_view_pin(backing_, mpmc_pin_);
    }
    mpmc_pin_ = nullptr;
  }
  if (heap_buf_) {
    pal::FreeAligned(heap_buf_);
    heap_buf_ = nullptr;
  }
  if (backing_) {
    detail::ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  data_ = nullptr;
  size_ = 0u;
  meta_ = SampleMeta{};
}

namespace detail {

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

void LoanBase::FinishSend(umx_err /*rc*/) noexcept {
  ChannelBacking *b = backing_;
  if (heap_buf_) {
    pal::FreeAligned(heap_buf_);
    heap_buf_ = nullptr;
  }
  backing_ = nullptr;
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
  if (b) {
    ReleaseBacking(b);
  }
}

void LoanBase::Discard() noexcept {
  if (backing_) {
    const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
    if (ops && ops->discard_loan) {
      ops->discard_loan(backing_, this);
    }
  }
  FinishSend(UMX_ERR_INVALID);
}

umx_err LoanBase::SendFixed() noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (kind_ != kSnapU32 && kind_ != kSnapPodDirect &&
      kind_ != kSnapPodStaged && kind_ != kSlotFixed && kind_ != kMpmcFixed) {
    FinishSend(UMX_ERR_INVALID);
    return UMX_ERR_INVALID;
  }
  const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
  const umx_err rc = (ops && ops->send_loan)
                         ? ops->send_loan(backing_, this, 0u)
                         : UMX_ERR_INVALID;
  FinishSend(rc);
  return rc;
}

umx_err LoanBase::SendObject() noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (kind_ != kSnapObj && kind_ != kObjRing) {
    FinishSend(UMX_ERR_INVALID);
    return UMX_ERR_INVALID;
  }
  const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
  const umx_err rc = (ops && ops->send_loan)
                         ? ops->send_loan(backing_, this, 0u)
                         : UMX_ERR_INVALID;
  FinishSend(rc);
  return rc;
}

umx_err LoanBase::SendVar(uint32_t actual_len) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (actual_len == 0u || actual_len > capacity_) {
    Discard();
    return UMX_ERR_INVALID;
  }
  if (kind_ != kSlotVar && kind_ != kMpmcVar) {
    Discard();
    return UMX_ERR_INVALID;
  }
  const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
  const umx_err rc = (ops && ops->send_loan)
                         ? ops->send_loan(backing_, this, actual_len)
                         : UMX_ERR_INVALID;
  FinishSend(rc);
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

umx_err PublisherBase::LoanFixed(LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kFixed) return UMX_ERR_UNSUPPORTED;
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->loan_fixed) return UMX_ERR_UNSUPPORTED;
  return ops->loan_fixed(b, out);
}

umx_err PublisherBase::LoanObject(LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kObject) return UMX_ERR_UNSUPPORTED;
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->loan_object) return UMX_ERR_UNSUPPORTED;
  return ops->loan_object(b, out);
}

umx_err PublisherBase::LoanVar(uint32_t size, LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->loan_var) return UMX_ERR_UNSUPPORTED;
  return ops->loan_var(b, size, out);
}

umx_err PublisherBase::PublishFixed(const void *data, size_t size) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kFixed) return UMX_ERR_UNSUPPORTED;
  if (!data || size != b->meta->payload_size) return UMX_ERR_INVALID;
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->publish_fixed) return UMX_ERR_UNSUPPORTED;
  return ops->publish_fixed(b, data, size);
}

umx_err PublisherBase::PublishObject(void *src, bool is_move) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!src) return UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kObject) return UMX_ERR_UNSUPPORTED;
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->publish_object) return UMX_ERR_UNSUPPORTED;
  return ops->publish_object(b, src, is_move);
}

umx_err PublisherBase::PublishVar(const void *data, size_t size) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (size > static_cast<size_t>(UINT32_MAX)) return UMX_ERR_INVALID;
  if (size > 0u && !data) return UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  if (b->payload_kind() != PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;
  const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->publish_var) return UMX_ERR_UNSUPPORTED;
  return ops->publish_var(b, data, size);
}

// ============================================================================
// SubscriberBase
// ============================================================================

void SubscriberBase::Close() noexcept {
  if (backing_) {
    ChannelBacking *b = backing_;
    const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
    if (ops && ops->close_sub) {
      ops->close_sub(b, this);
    } else {
      state_.slot.next_seq = 0u;
      state_.slot.dropped = 0u;
    }
    b->hot.active_endpoints.fetch_sub(ChannelHotHeader::kSubStep,
                                      std::memory_order_acq_rel);
    ReleaseBacking(b);
    backing_ = nullptr;
  } else {
    state_.slot.next_seq = 0u;
    state_.slot.dropped = 0u;
  }
  sub_flags_ = 0u;
  err_code_ = static_cast<int16_t>(UMX_ERR_INVALID);
}

void SubscriberBase::MoveFrom(SubscriberBase &other) noexcept {
  backing_ = other.backing_;
  err_code_ = other.err_code_;
  sub_flags_ = other.sub_flags_;
  if (backing_) {
    const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
    if (ops && ops->move_sub) {
      ops->move_sub(backing_, this, &other);
    } else {
      state_.slot = other.state_.slot;
      other.state_.slot.next_seq = 0u;
      other.state_.slot.dropped = 0u;
    }
  }
  other.backing_ = nullptr;
  other.sub_flags_ = 0u;
  other.err_code_ = static_cast<int16_t>(UMX_ERR_INVALID);
}

TopicInfo SubscriberBase::Info() const noexcept {
  return MakeTopicInfo(backing_);
}

bool SubscriberBase::HasData() const noexcept {
  if (!valid()) return false;
  const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
  return (ops && ops->sub_has_data) ? ops->sub_has_data(backing_, this)
                                     : false;
}

uint32_t SubscriberBase::dropped_count() const noexcept {
  if (!valid()) return 0u;
  const EngineOps *ops = GetRegisteredEngineOps(backing_->engine_kind);
  if (ops && ops->sub_dropped_count) {
    return ops->sub_dropped_count(backing_, this);
  }
  return state_.slot.dropped;
}

bool SubscriberBase::has_backpressure() const noexcept {
  if (!valid()) return false;
  return backing_->engine_kind == EngineKind::kMpmcRing &&
         (sub_flags_ & kSubFlagStrict) != 0u;
}

struct SubOps {
  static umx_err TryRecvFixed(SubscriberBase *self, void *out, size_t size,
                              SampleMeta *meta_out, bool latest_only) noexcept {
    if (!self->valid()) {
      return self->error() != UMX_OK ? self->error() : UMX_ERR_INVALID;
    }
    ChannelBacking *b = self->backing_;
    if (b->payload_kind() != PayloadKind::kFixed) return UMX_ERR_UNSUPPORTED;
    const uint32_t pay_sz = b->meta->payload_size;
    if (!out) return UMX_ERR_INVALID;
    if (size < pay_sz) {
      if (!self->HasData()) return UMX_ERR_EMPTY;
      if (meta_out) meta_out->payload_len = pay_sz;
      return UMX_ERR_NO_MEM;
    }
    const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
    if (!ops || !ops->try_recv_fixed) return UMX_ERR_UNSUPPORTED;
    return ops->try_recv_fixed(self, out, size, meta_out, latest_only);
  }

  static umx_err TryRecvObject(SubscriberBase *self, void *dst,
                               SampleMeta *meta_out, bool latest_only,
                               bool construct) noexcept {
    if (!self->valid()) {
      return self->error() != UMX_OK ? self->error() : UMX_ERR_INVALID;
    }
    ChannelBacking *b = self->backing_;
    if (construct) {
      if (!dst) return UMX_ERR_INVALID;
      if (b->payload_kind() == PayloadKind::kFixed) {
        return TryRecvFixed(self, dst, b->meta->payload_size, meta_out,
                            latest_only);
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
    const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
    if (!ops || !ops->try_recv_object) return UMX_ERR_UNSUPPORTED;
    return ops->try_recv_object(self, dst, meta_out, latest_only, construct);
  }

  static umx_err TryRecvVarView(SubscriberBase *self, BytesView *out,
                                bool latest_only) noexcept {
    if (!out) return UMX_ERR_INVALID;
    out->Reset();
    if (!self->valid()) {
      return self->error() != UMX_OK ? self->error() : UMX_ERR_INVALID;
    }
    ChannelBacking *b = self->backing_;
    if (b->payload_kind() != PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;
    const EngineOps *ops = GetRegisteredEngineOps(b->engine_kind);
    if (!ops || !ops->try_recv_var_view) return UMX_ERR_UNSUPPORTED;
    return ops->try_recv_var_view(self, out, latest_only);
  }
};

umx_err SubscriberBase::TryRecvFixed(void *out, size_t size,
                                     SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvFixed(this, out, size, meta_out, false);
}

umx_err SubscriberBase::TryRecvLatestFixed(void *out, size_t size,
                                           SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvFixed(this, out, size, meta_out, true);
}

umx_err SubscriberBase::TryRecvObject(void *out, SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvObject(this, out, meta_out, false, false);
}

umx_err SubscriberBase::TryRecvLatestObject(void *out,
                                            SampleMeta *meta_out) noexcept {
  return SubOps::TryRecvObject(this, out, meta_out, true, false);
}

umx_err SubscriberBase::TryRecvConstructRaw(void *uninit_dst,
                                            SampleMeta *meta_out,
                                            bool latest_only) noexcept {
  return SubOps::TryRecvObject(this, uninit_dst, meta_out, latest_only, true);
}

umx_err SubscriberBase::TryRecvVarView(BytesView *out) noexcept {
  return SubOps::TryRecvVarView(this, out, false);
}

umx_err SubscriberBase::TryRecvLatestVarView(BytesView *out) noexcept {
  return SubOps::TryRecvVarView(this, out, true);
}

}  // namespace detail

// ============================================================================
// Node Lifecycle, Open/Attach, Discovery, RegisterStatic & Get
// ============================================================================

Node::Node(const NodeOptions &opts) noexcept {
  umx_err rc = UMX_OK;
  DispatcherMode eff_mode = opts.dispatcher_mode;
  open_ = AcquireNodeRef(opts, &eff_mode, &rc);
  err_ = rc;
  dispatcher_mode_ = eff_mode;
}

Node::~Node() noexcept { Close(); }

Node::Node(Node &&other) noexcept
    : open_(other.open_),
      dispatcher_mode_(other.dispatcher_mode_),
      err_(other.err_) {
  other.open_ = false;
  other.err_ = UMX_ERR_INVALID;
}

Node &Node::operator=(Node &&other) noexcept {
  if (this != &other) {
    Close();
    open_ = other.open_;
    dispatcher_mode_ = other.dispatcher_mode_;
    err_ = other.err_;
    other.open_ = false;
    other.err_ = UMX_ERR_INVALID;
  }
  return *this;
}

void Node::Close() noexcept {
  if (open_) {
    ReleaseNodeRef();
    open_ = false;
  }
  err_ = UMX_ERR_INVALID;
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
  const umx_err rc = EnsureChannelRetained(path, cfg, &b);
  if (rc != UMX_OK) {
    out->err_ = rc;
    return rc;
  }
  b->hot.active_endpoints.fetch_add(detail::ChannelHotHeader::kPubStep,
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
    detail::ReleaseBacking(b);
    return UMX_ERR_INVALID;
  }
  const detail::EngineOps *ops =
      detail::GetRegisteredEngineOps(b->engine_kind);
  if (!ops || !ops->attach_sub) {
    detail::ReleaseBacking(b);
    return UMX_ERR_INVALID;
  }
  const umx_err rc = ops->attach_sub(b, opts, out);
  if (rc != UMX_OK) {
    detail::ReleaseBacking(b);
    return rc;
  }
  b->hot.active_endpoints.fetch_add(detail::ChannelHotHeader::kSubStep,
                                    std::memory_order_acq_rel);
  out->backing_ = b;
  out->SetError(UMX_OK);
  return UMX_OK;
}

umx_err Node::OpenSubscriberRaw(const char *path, const RawChannelConfig &cfg,
                                const SubscribeOptions &opts,
                                SubscriberBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Close();
  if (!valid()) {
    const umx_err nrc = err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
    out->SetError(nrc);
    return nrc;
  }
  ChannelBacking *b = nullptr;
  const umx_err rc = EnsureChannelRetained(path, cfg, &b);
  if (rc != UMX_OK) {
    out->SetError(rc);
    return rc;
  }
  const umx_err arc = AttachSubscriberToBacking(b, opts, out);
  if (arc != UMX_OK) {
    out->SetError(arc);
  }
  return arc;
}

umx_err Node::GetTopicRaw(const char *path, const RawChannelConfig &cfg,
                          void *out_buf) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!out_buf) return UMX_ERR_INVALID;
  if (cfg.payload_kind == PayloadKind::kBytes) return UMX_ERR_UNSUPPORTED;

  ChannelBacking *b = nullptr;
  const umx_err rc = EnsureChannelRetained(path, cfg, &b);
  if (rc != UMX_OK) return rc;

  if (b->public_flags() == UMX_LOSSLESS) {
    detail::ReleaseBacking(b);
    return UMX_ERR_UNSUPPORTED;
  }
  const detail::EngineOps *ops =
      detail::GetRegisteredEngineOps(b->engine_kind);
  const umx_err grc =
      (ops && ops->get_topic) ? ops->get_topic(b, out_buf) : UMX_ERR_UNSUPPORTED;
  detail::ReleaseBacking(b);
  return grc;
}

size_t Node::RequiredStaticBytesRaw(const RawChannelConfig &cfg,
                                    const char *exact_path) noexcept {
  if (cfg.depth == 0u || !IsValidPublicFlags(cfg.flags) ||
      !detail::IsPow2In(cfg.payload_align, 1u, 4096u) || !cfg.engine_ops) {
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

  detail::EngineLayoutInfo plan{};
  if (!BuildFullLayoutPlan(cfg, /*is_static=*/true, path_buf_len, &plan)) {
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
    if (FindChannelLocked(path) != nullptr) {
      return UMX_ERR_EXIST;
    }
  }

  umx_err crc = UMX_OK;
  ChannelBacking *cand =
      CreateEngineChannel(path, cfg, static_buf, static_bytes, &crc);
  if (!cand) return crc;

  bool existed = false;
  {
    pal::LockGuard<pal::Mutex> lk(g_registry.mu);
    if (FindChannelLocked(path) != nullptr) {
      existed = true;
    } else {
      cand->next = g_registry.channels_head;
      g_registry.channels_head = cand;
      ++g_registry.live_backings;
    }
  }
  if (existed) {
    DestroyChannelBacking(cand, /*count_as_live=*/false);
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
