/**
 * @file channel_backing.h
 * Internal channel backing, domain context, EngineOps vtable contract, and
 * lazy NotifyRuntimeOps hook shared across node, engines, wake, and dispatcher.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <new>
#include <type_traits>

#include "core/channel_header.h"
#include <umx/detail/object_ops.h>
#include <umx/node.h>
#include <umx/waker.h>
#include <umx_pal/pal.h>

#if defined(__SANITIZE_THREAD__)
#define UMX_TSAN_ACTIVE 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define UMX_TSAN_ACTIVE 1
#endif
#endif

namespace umx {
namespace detail {

struct ChannelBacking;
struct DomainContext;
class NotifyHub;

enum class EngineKind : uint8_t {
  kSnapU32 = 0u,
  kSnapPod = 1u,
  kSnapObj = 2u,
  kSlotFixed = 3u,
  kSlotBytes = 4u,
  kMpmcRing = 5u,
  kEngineCount = 6u,
};

constexpr uint8_t kBackingStatic = (1u << 0);
constexpr uint8_t kBackingOwnsMeta = (1u << 1);

constexpr uint32_t kSnapNoActive = 0xFFFFFFFFu;
constexpr uint32_t kSnapSeqValidBit = 0x80000000u;

constexpr uint8_t kSubFlagStrict = (1u << 0);
constexpr uint8_t kSubFlagMpmcAttached = (1u << 1);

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

struct DomainContext {
  char name[kMaxDomainLength + 1u]{};
  std::atomic<uint32_t> node_refcount{1u};
  std::atomic<uint32_t> live_refcount{1u};
  ChannelBacking *channels_head{nullptr};
  std::atomic<NotifyHub *> notify_hub{nullptr};
  std::atomic<uint32_t> hub_id{0u};
  DispatcherOptions dispatcher_opts{};
  DispatcherMode dispatcher_mode{DispatcherMode::kLazy};
  bool is_default_domain{false};
  bool owns_hub{false};
  DomainContext *next{nullptr};
};

struct EngineLayoutInfo {
  size_t block_align{8u};
  size_t data_off{0u};
  size_t meta_off{0u};
  size_t name_off{0u};
  size_t total_bytes{0u};
  uint32_t max_user_bytes{0u};
  uint32_t param0{0u};  /**< snap word_count / slot capacity / mpmc elem_size */
  uint32_t param1{0u};  /**< snap stride / slot granule / mpmc frame_align */
  uint32_t param2{0u};  /**< obj overflow payload offset / mpmc payload_off */
  size_t aux_size{0u};  /**< slot external bytes / mpmc capacity_bytes */
};

struct NotifyRuntimeOps {
  void (*notify_hot)(ChannelHotHeader *hot) noexcept;
  void (*unbind_hot)(ChannelHotHeader *hot) noexcept;
  void (*release_domain_hub)(DomainContext *dom) noexcept;
};

extern std::atomic<const NotifyRuntimeOps *> g_notify_ops;

inline void NotifyChannelHot(ChannelHotHeader *hot) noexcept {
  if (UMX_UNLIKELY(!hot)) {
    return;
  }
#if !defined(UMX_TSAN_ACTIVE)
  std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
  const uint32_t flags = hot->notify_flags.load(std::memory_order_seq_cst);
  if (UMX_LIKELY((flags & ChannelHotHeader::kFlagAnyActive) == 0u)) {
    return;
  }
  const NotifyRuntimeOps *ops =
      g_notify_ops.load(std::memory_order_acquire);
  if (UMX_LIKELY(ops != nullptr && ops->notify_hot != nullptr)) {
    ops->notify_hot(hot);
  }
}

struct EngineAccess {
  // BytesView helpers
  static void SetBytesView(BytesView *out, ChannelBacking *b, void *heap_buf,
                           void *mpmc_pin, const uint8_t *data,
                           uint32_t size) noexcept {
    out->backing_ = b;
    out->heap_buf_ = heap_buf;
    out->mpmc_pin_ = mpmc_pin;
    out->data_ = data;
    out->size_ = size;
    out->meta_.payload_len = size;
  }

  static void *MpmcPin(const BytesView &v) noexcept { return v.mpmc_pin_; }

  // WakerRegistration helpers
  static uint8_t *WakerStorage(WakerRegistration &reg) noexcept {
    return reg.storage_;
  }
  static const uint8_t *WakerStorage(const WakerRegistration &reg) noexcept {
    return reg.storage_;
  }
  static ChannelBacking *&WakerBacking(WakerRegistration &reg) noexcept {
    return reg.backing_;
  }
  static umx_err RegisterWaker(WakerRegistration &reg,
                               const SubscriberBase &sub,
                               const umx_waker_t &waker,
                               bool wake_on_add = false) noexcept {
    return reg.RegisterBase(sub, waker, wake_on_add);
  }

  // LoanBase helpers & kinds
  static constexpr uint8_t kLoanNone = LoanBase::kNone;
  static constexpr uint8_t kLoanSnapU32 = LoanBase::kSnapU32;
  static constexpr uint8_t kLoanSnapPodDirect = LoanBase::kSnapPodDirect;
  static constexpr uint8_t kLoanSnapPodStaged = LoanBase::kSnapPodStaged;
  static constexpr uint8_t kLoanSnapObj = LoanBase::kSnapObj;
  static constexpr uint8_t kLoanSlotFixed = LoanBase::kSlotFixed;
  static constexpr uint8_t kLoanSlotVar = LoanBase::kSlotVar;
  static constexpr uint8_t kLoanMpmcFixed = LoanBase::kMpmcFixed;
  static constexpr uint8_t kLoanMpmcVar = LoanBase::kMpmcVar;
  static constexpr uint8_t kLoanObjRing = LoanBase::kObjRing;

  static void FinishLoanSend(LoanBase &l, umx_err rc) noexcept {
    l.FinishSend(rc);
  }
  static ChannelBacking *&LoanBacking(LoanBase &l) noexcept {
    return l.backing_;
  }
  static void *&LoanUserPtr(LoanBase &l) noexcept { return l.user_ptr_; }
  static void *&LoanHeapBuf(LoanBase &l) noexcept { return l.heap_buf_; }
  static uint32_t &LoanCapacity(LoanBase &l) noexcept { return l.capacity_; }
  static uint32_t &LoanFramePos(LoanBase &l) noexcept { return l.frame_pos_; }
  static uint32_t &LoanReservedFb(LoanBase &l) noexcept {
    return l.reserved_fb_;
  }
  static uint32_t &LoanSlotIdx(LoanBase &l) noexcept { return l.slot_idx_; }
  static uint32_t &LoanSlotVer(LoanBase &l) noexcept { return l.slot_ver_; }
  static umx_err &LoanErr(LoanBase &l) noexcept { return l.err_; }
  static uint8_t &LoanKind(LoanBase &l) noexcept { return l.kind_; }
  static bool &LoanUsesSbo(LoanBase &l) noexcept { return l.uses_sbo_; }
  static bool &LoanConstructed(LoanBase &l) noexcept { return l.constructed_; }
  static uint8_t *LoanSbo(LoanBase &l) noexcept { return l.sbo_; }

  // SubscriberBase helpers
  static ChannelBacking *SubBacking(const SubscriberBase &s) noexcept {
    return s.backing_;
  }
  static ChannelBacking *&SubBackingRef(SubscriberBase &s) noexcept {
    return s.backing_;
  }
  static uint32_t &SubNextSeq(SubscriberBase &s) noexcept {
    return s.state_.slot.next_seq;
  }
  static uint32_t SubNextSeq(const SubscriberBase &s) noexcept {
    return s.state_.slot.next_seq;
  }
  static uint32_t &SubDropped(SubscriberBase &s) noexcept {
    return s.state_.slot.dropped;
  }
  static uint32_t SubDropped(const SubscriberBase &s) noexcept {
    return s.state_.slot.dropped;
  }
  static void *&SubPrimaryPin(SubscriberBase &s) noexcept {
    return s.state_.mpmc.primary_pin;
  }
  static void *SubPrimaryPin(const SubscriberBase &s) noexcept {
    return s.state_.mpmc.primary_pin;
  }
  static uint8_t *MpmcGroupStorage(SubscriberBase &s) noexcept {
    return s.state_.mpmc.group_storage;
  }
  static const uint8_t *MpmcGroupStorage(const SubscriberBase &s) noexcept {
    return s.state_.mpmc.group_storage;
  }
  static uint8_t &SubFlags(SubscriberBase &s) noexcept { return s.sub_flags_; }
  static uint8_t SubFlags(const SubscriberBase &s) noexcept {
    return s.sub_flags_;
  }
  static void SetSubError(SubscriberBase &s, umx_err rc) noexcept {
    s.SetError(rc);
  }
  static umx_err SubError(const SubscriberBase &s) noexcept {
    return s.error();
  }

  // Node helpers (used by dispatcher.cc)
  static DomainContext *NodeDomain(const Node &n) noexcept {
    return n.domain_;
  }
  static bool NodeValid(const Node &n) noexcept { return n.valid(); }
  static umx_err NodeError(const Node &n) noexcept { return n.error(); }
};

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

// Shared runtime primitives implemented in node.cc
pal::Mutex &RegistryMutex() noexcept;
void RetainBacking(ChannelBacking *b) noexcept;
void ReleaseBacking(ChannelBacking *b) noexcept;
void RegisterEngineOps(const struct umx_engine_ops_s *ops) noexcept;
const struct umx_engine_ops_s *GetRegisteredEngineOps(EngineKind kind) noexcept;

umx_err AttachSnapSub(ChannelBacking *b, const SubscribeOptions &opts,
                      SubscriberBase *out) noexcept;
bool SnapHasData(const ChannelBacking *b, const SubscriberBase *sub) noexcept;
uint32_t BumpSnapSeq(ChannelHotHeader *hot) noexcept;
void RecordSnapConsume(uint32_t pub_seq, SubscriberBase *sub) noexcept;

void *AllocLoanStageBuffer(uint32_t size, uint32_t align, void *sbo,
                           size_t sbo_size, void **out_heap,
                           bool *out_uses_sbo) noexcept;
bool SubHasDataPred(void *ctx) noexcept;

}  // namespace detail
}  // namespace umx

struct umx_engine_ops_s {
  umx::detail::EngineKind kind;

  bool (*compute_layout)(const umx::detail::RawChannelConfig &cfg,
                         bool is_static,
                         umx::detail::EngineLayoutInfo *out) noexcept;
  umx::detail::ChannelBacking *(*construct)(
      void *base_mem, const umx::detail::RawChannelConfig &cfg,
      const umx::detail::EngineLayoutInfo &plan,
      const umx_topic_meta_t *meta_ptr, bool is_lossless,
      umx_err *out_err) noexcept;
  void (*destroy)(umx::detail::ChannelBacking *b) noexcept;
  bool (*seed_init)(umx::detail::ChannelBacking *b, umx_init_fn_t init_fn,
                    const umx::detail::RawChannelConfig &cfg) noexcept;

  umx_err (*attach_sub)(umx::detail::ChannelBacking *b,
                        const umx::SubscribeOptions &opts,
                        umx::detail::SubscriberBase *out) noexcept;
  void (*close_sub)(umx::detail::ChannelBacking *b,
                    umx::detail::SubscriberBase *sub) noexcept;
  void (*move_sub)(umx::detail::ChannelBacking *b,
                   umx::detail::SubscriberBase *dst,
                   umx::detail::SubscriberBase *src) noexcept;
  bool (*sub_has_data)(const umx::detail::ChannelBacking *b,
                       const umx::detail::SubscriberBase *sub) noexcept;
  uint32_t (*sub_dropped_count)(const umx::detail::ChannelBacking *b,
                                const umx::detail::SubscriberBase *sub) noexcept;

  umx_err (*get_topic)(umx::detail::ChannelBacking *b, void *out_buf) noexcept;

  umx_err (*loan_fixed)(umx::detail::ChannelBacking *b,
                        umx::detail::LoanBase *out) noexcept;
  umx_err (*loan_object)(umx::detail::ChannelBacking *b,
                         umx::detail::LoanBase *out) noexcept;
  umx_err (*loan_var)(umx::detail::ChannelBacking *b, uint32_t size,
                      umx::detail::LoanBase *out) noexcept;
  umx_err (*send_loan)(umx::detail::ChannelBacking *b,
                       umx::detail::LoanBase *loan, uint32_t var_len) noexcept;
  void (*discard_loan)(umx::detail::ChannelBacking *b,
                       umx::detail::LoanBase *loan) noexcept;

  umx_err (*publish_fixed)(umx::detail::ChannelBacking *b, const void *data,
                           size_t size) noexcept;
  umx_err (*publish_object)(umx::detail::ChannelBacking *b, void *src,
                            bool is_move) noexcept;
  umx_err (*publish_var)(umx::detail::ChannelBacking *b, const void *data,
                         size_t size) noexcept;

  umx_err (*try_recv_fixed)(umx::detail::SubscriberBase *sub, void *out,
                            size_t size, umx::SampleMeta *meta_out,
                            bool latest_only) noexcept;
  umx_err (*try_recv_object)(umx::detail::SubscriberBase *sub, void *dst,
                             umx::SampleMeta *meta_out, bool latest_only,
                             bool construct) noexcept;
  umx_err (*try_recv_var_copy)(umx::detail::SubscriberBase *sub, void *out,
                               size_t buf_cap, uint32_t *out_len,
                               umx::SampleMeta *meta_out,
                               bool latest_only) noexcept;
  umx_err (*try_recv_var_view)(umx::detail::SubscriberBase *sub,
                               umx::BytesView *out, bool latest_only) noexcept;
  void (*release_view_pin)(umx::detail::ChannelBacking *b, void *pin) noexcept;
};

namespace umx {
namespace detail {
using EngineOps = ::umx_engine_ops_s;
}  // namespace detail
}  // namespace umx
