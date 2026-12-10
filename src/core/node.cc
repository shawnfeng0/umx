#include <umx/node.h>

#include <new>
#include <stdlib.h>
#include <string.h>

#include <zeroring/detail/mpmc_core.h>
#include <zeroring/slot_pubsub_ring.h>

namespace umx {

namespace {

constexpr uint32_t kStaticMpmcReaderPoolCount = 4u;

uint32_t RoundUpPow2U32(uint32_t v) noexcept {
  if (v <= 1u) return 1u;
  --v;
  v |= v >> 1u;
  v |= v >> 2u;
  v |= v >> 4u;
  v |= v >> 8u;
  v |= v >> 16u;
  return v + 1u;
}

size_t RoundUpPow2Size(size_t v) noexcept {
  if (v <= 1u) return 1u;
  --v;
  v |= v >> 1u;
  v |= v >> 2u;
  v |= v >> 4u;
  v |= v >> 8u;
  v |= v >> 16u;
#if SIZE_MAX > 0xFFFFFFFFu
  v |= v >> 32u;
#endif
  return v + 1u;
}

constexpr bool IsPow2U32(uint32_t v) noexcept {
  return v != 0u && (v & (v - 1u)) == 0u;
}

constexpr size_t AlignUpSize(size_t v, size_t align) noexcept {
  return (v + align - 1u) & ~(align - 1u);
}

constexpr uint32_t AlignUpU32(uint32_t v, uint32_t align) noexcept {
  return (v + align - 1u) & ~(align - 1u);
}

void OnChannelPublished(void *ctx) noexcept {
  auto *hot = static_cast<ChannelHotHeader *>(ctx);
#if defined(__SANITIZE_THREAD__)
  hot->published_count.fetch_add(1u, std::memory_order_seq_cst);
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
  hot->published_count.fetch_add(1u, std::memory_order_seq_cst);
#endif
#endif
  NotifyChannel(hot, /*shared=*/false);
}

#if ZERORING_HAS_PMR
class PalMemoryResource final : public std::pmr::memory_resource {
 protected:
  void *do_allocate(size_t bytes, size_t alignment) override {
    return pal::AllocAligned(bytes, alignment);
  }
  void do_deallocate(void *p, size_t /*bytes*/, size_t /*alignment*/) override {
    pal::FreeAligned(p);
  }
  bool do_is_equal(
      const std::pmr::memory_resource &other) const noexcept override {
    return this == &other;
  }
};

struct GlobalPalMr {
  std::atomic<uint32_t> init_state{0u};
  alignas(PalMemoryResource) uint8_t raw[sizeof(PalMemoryResource)];

  zeroring::MemoryResource *Get() noexcept {
    if (UMX_LIKELY(init_state.load(std::memory_order_acquire) == 2u)) {
      return reinterpret_cast<PalMemoryResource *>(raw);
    }
    uint32_t expected = 0u;
    if (init_state.compare_exchange_strong(expected, 1u,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
      ::new (raw) PalMemoryResource();
      init_state.store(2u, std::memory_order_release);
      return reinterpret_cast<PalMemoryResource *>(raw);
    }
    while (init_state.load(std::memory_order_acquire) != 2u) {
      pal::CpuRelax();
    }
    return reinterpret_cast<PalMemoryResource *>(raw);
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

zeroring::SubscribeStart ResolveSubscribeStart(
    StartPosition sp, Durability durability, OverflowPolicy overflow,
    RetentionPolicy retention) noexcept {
  if (sp == StartPosition::kFromCurrent) {
    return zeroring::SubscribeStart::kTail;
  }
  if (sp == StartPosition::kFromLatest) {
    return zeroring::SubscribeStart::kLatestSample;
  }
  if (sp == StartPosition::kFromEarliest) {
    return zeroring::SubscribeStart::kOldestAvailable;
  }
  if (retention == RetentionPolicy::kAtLeastOneConsumed) {
    return zeroring::SubscribeStart::kOldestAvailable;
  }
  if (durability == Durability::kTransientLocal) {
    return (overflow == OverflowPolicy::kRejectNew)
               ? zeroring::SubscribeStart::kOldestAvailable
               : zeroring::SubscribeStart::kLatestSample;
  }
  return zeroring::SubscribeStart::kTail;
}

zeroring::ConsumePolicy ToZrConsume(ConsumePolicy p) noexcept {
  return (p == ConsumePolicy::kLatest) ? zeroring::ConsumePolicy::kLatest
                                       : zeroring::ConsumePolicy::kSequential;
}

zeroring::DeliveryMode ToZrDelivery(DeliveryMode d) noexcept {
  if (d == DeliveryMode::kStrict) return zeroring::DeliveryMode::kStrict;
  if (d == DeliveryMode::kBestEffort) return zeroring::DeliveryMode::kBestEffort;
  return zeroring::DeliveryMode::kAuto;
}

struct ComputedGeometry {
  QueuePolicy resolved_policy{QueuePolicy::kBestEffort};
  Scope eff_scope{Scope::kProcess};
  uint8_t enable_meta{0u};
  uint32_t payload_align{8u};
  uint32_t wire_align{8u};
  uint32_t meta_stride{0u};
  uint32_t queue_depth_pow2{8u};
  // For kBestEffort (SlotPubSubRingCore):
  zeroring::detail::SlotPubSubRingCore::Layout slot_layout{};
  uint32_t fixed_wire_bytes{0u};
  // For kReliable (MpmcRingCore):
  uint32_t mpmc_elem_size{1u};
  uint32_t mpmc_frame_align{4u};
  uint32_t mpmc_payload_off{4u};
  uint32_t mpmc_cap_bytes{0u};
  uint32_t mpmc_max_user_bytes{0u};
};

bool ComputeChannelGeometry(const RawChannelConfig &cfg,
                            ComputedGeometry *out) noexcept {
  if (!out) return false;
  if (cfg.policy == QueuePolicy::kBestEffort &&
      (cfg.overflow == OverflowPolicy::kRejectNew ||
       cfg.retention == RetentionPolicy::kAtLeastOneConsumed)) {
    return false;
  }
  const uint32_t raw_qd = (cfg.queue_depth == 0u) ? 8u : cfg.queue_depth;
  if (raw_qd > (1u << 24u)) return false;

  const uint32_t p_align = (cfg.payload_align == 0u)
                               ? ((cfg.mode == ChannelMode::kZeroCopy) ? 64u : 8u)
                               : cfg.payload_align;
  if (!IsPow2U32(p_align) || p_align > 4096u) return false;

  ComputedGeometry g{};
  g.resolved_policy =
      ResolveQueuePolicy(cfg.policy, cfg.overflow, cfg.retention);
  g.eff_scope =
      (cfg.scope == Scope::kExportable) ? Scope::kExportable : Scope::kProcess;
  g.enable_meta =
      (cfg.enable_meta || g.eff_scope == Scope::kExportable) ? 1u : 0u;
  g.payload_align = p_align;
  const uint32_t min_wire_align = (g.enable_meta != 0u) ? 8u : 4u;
  g.wire_align = (p_align > min_wire_align) ? p_align : min_wire_align;
  g.meta_stride = (g.enable_meta != 0u)
                      ? AlignUpU32(static_cast<uint32_t>(sizeof(CompactMetaHeader)),
                                   p_align)
                      : 0u;
  g.queue_depth_pow2 = RoundUpPow2U32(raw_qd < 2u ? 2u : raw_qd);

  if (cfg.mode == ChannelMode::kInline) {
    if (cfg.payload_size == 0u || cfg.payload_size > (1u << 26u)) return false;
    g.fixed_wire_bytes = g.meta_stride + cfg.payload_size;

    if (g.resolved_policy == QueuePolicy::kBestEffort) {
      zeroring::SlotPubSubOptions sopt{};
      sopt.capacity = g.queue_depth_pow2;
      g.slot_layout = zeroring::detail::SlotPubSubRingCore::ComputeLayout(
          sopt, g.fixed_wire_bytes, g.wire_align, /*var_len=*/false);
    } else {
      g.mpmc_frame_align = g.wire_align;
      g.mpmc_payload_off = g.wire_align;
      const uint32_t raw_fb =
          zeroring::detail::FrameBytesRuntime(1u, g.fixed_wire_bytes,
                                              g.mpmc_frame_align,
                                              g.mpmc_payload_off);
      const uint32_t stride_fb = RoundUpPow2U32(raw_fb);
      if (static_cast<uint64_t>(stride_fb) * g.queue_depth_pow2 >
          zeroring::detail::MpmcRingCore::kMaxBufferBytes) {
        return false;
      }
      g.mpmc_elem_size = stride_fb - g.mpmc_payload_off;
      g.mpmc_cap_bytes = stride_fb * g.queue_depth_pow2;
      g.mpmc_max_user_bytes = cfg.payload_size;
    }
    *out = g;
    return true;
  }

  if (cfg.mode == ChannelMode::kZeroCopy) {
    const size_t req_arena = (cfg.arena_bytes == 0u) ? 65536u : cfg.arena_bytes;
    if (req_arena > zeroring::detail::MpmcRingCore::kMaxBufferBytes) {
      return false;
    }

    if (g.resolved_policy == QueuePolicy::kBestEffort) {
      const uint32_t gran = (g.wire_align > 32u) ? g.wire_align : 32u;
      size_t slots_by_arena = (req_arena + gran - 1u) / gran;
      if (slots_by_arena < 4u) slots_by_arena = 4u;
      if (slots_by_arena < g.queue_depth_pow2) {
        slots_by_arena = g.queue_depth_pow2;
      }
      const size_t slot_cnt = RoundUpPow2Size(slots_by_arena);
      if (slot_cnt > zeroring::detail::SlotPubSubRingCore::kMaxSlots) {
        return false;
      }
      zeroring::SlotPubSubOptions sopt{};
      sopt.capacity = slot_cnt;
      sopt.granule_bytes = gran;
      g.slot_layout = zeroring::detail::SlotPubSubRingCore::ComputeLayout(
          sopt, 1u, g.wire_align, /*var_len=*/true);
      const size_t max_var_wire =
          (static_cast<size_t>(g.slot_layout.slot_count >> 1u) *
           g.slot_layout.granule_size) -
          sizeof(uint32_t);
      if (max_var_wire <= g.meta_stride) return false;
      const uint32_t max_possible =
          static_cast<uint32_t>(max_var_wire - g.meta_stride);
      if (cfg.payload_size > 0u && cfg.payload_size > max_possible) {
        return false;
      }
      g.mpmc_max_user_bytes =
          (cfg.payload_size > 0u) ? cfg.payload_size : max_possible;
    } else {
      g.mpmc_elem_size = 1u;
      g.mpmc_frame_align = g.wire_align;
      g.mpmc_payload_off = g.wire_align;
      const size_t min_cap =
          static_cast<size_t>(g.mpmc_frame_align) * 4u > req_arena
              ? static_cast<size_t>(g.mpmc_frame_align) * 4u
              : req_arena;
      const size_t pow2_cap = RoundUpPow2Size(min_cap);
      if (pow2_cap > zeroring::detail::MpmcRingCore::kMaxBufferBytes) {
        return false;
      }
      g.mpmc_cap_bytes = static_cast<uint32_t>(pow2_cap);
      if (g.mpmc_cap_bytes <= g.mpmc_payload_off + g.meta_stride) {
        return false;
      }
      const uint32_t max_possible =
          g.mpmc_cap_bytes - g.mpmc_payload_off - g.meta_stride;
      if (cfg.payload_size > 0u && cfg.payload_size > max_possible) {
        return false;
      }
      g.mpmc_max_user_bytes =
          (cfg.payload_size > 0u) ? cfg.payload_size : max_possible;
    }
    *out = g;
    return true;
  }

  return false;
}

bool MatchesTopicPrefix(const char *topic, const char *prefix) noexcept {
  if (!topic) return false;
  if (!prefix || prefix[0] == '\0' ||
      (prefix[0] == '/' && prefix[1] == '\0')) {
    return true;
  }
  const size_t plen = ::strlen(prefix);
  if (::strncmp(topic, prefix, plen) != 0) {
    return false;
  }
  if (prefix[plen - 1u] == '/') {
    return true;
  }
  return topic[plen] == '\0' || topic[plen] == '/';
}

void FillTopicInfoFromHeaders(const char *topic,
                              const ChannelContractHeader *c,
                              const ChannelHotHeader *h, bool is_shm,
                              TopicInfo *out) noexcept {
  *out = TopicInfo{};
  const size_t tlen = ::strlen(topic);
  const size_t copy_len = tlen > kMaxTopicLength ? kMaxTopicLength : tlen;
  ::memcpy(out->topic, topic, copy_len);
  out->topic[copy_len] = '\0';
  out->mode = static_cast<ChannelMode>(c->channel_mode);
  out->policy = static_cast<QueuePolicy>(c->queue_policy);
  out->scope = static_cast<Scope>(c->scope);
  out->encoding = static_cast<Encoding>(c->encoding);
  out->overflow = static_cast<OverflowPolicy>(c->overflow_policy);
  out->durability = static_cast<Durability>(c->durability);
  out->retention = static_cast<RetentionPolicy>(c->retention_policy);
  out->type_hash = c->type_hash;
  out->payload_size = c->payload_size;
  out->queue_depth = c->queue_depth;
  out->active_pubs = h->active_pubs();
  out->active_subs = h->active_subs();
  out->enable_meta = (c->enable_meta != 0u);
  out->is_shm = is_shm;
}

void WriteMetaHeader(void *base, uint32_t source_id, uint64_t stamp_ns,
                     uint16_t flags) noexcept {
  const uint64_t now_ns = pal::MonotonicTimeNs();
  CompactMetaHeader hdr{};
  hdr.published_ns = now_ns;
  hdr.stamp_ns = (stamp_ns != 0u) ? stamp_ns : now_ns;
  hdr.source_id = source_id;
  hdr.flags = flags;
  hdr.reserved = 0u;
  ::memcpy(base, &hdr, sizeof(hdr));
}

void ReadMetaHeader(const void *base, uint32_t payload_len,
                    SampleMeta *out) noexcept {
  CompactMetaHeader hdr{};
  ::memcpy(&hdr, base, sizeof(hdr));
  *out = SampleMeta{};
  out->published_ns = hdr.published_ns;
  out->stamp_ns = hdr.stamp_ns;
  out->source_id = hdr.source_id;
  out->payload_len = payload_len;
  out->flags = hdr.flags;
}

}  // namespace

namespace detail {

struct MpmcReaderState {
  zeroring::detail::MpmcRingCore::GroupSlot embedded_group{};
  zeroring::detail::MpmcRingCore::GroupSlot *group{nullptr};
  zeroring::detail::MpmcRingCore::PinSlot *primary_pin{nullptr};
  zeroring::detail::MpmcCompactPendingFrame pending{};
  uint32_t group_id{0u};
  uint32_t last_reported_dropped_bytes{0u};
  zeroring::DeliveryMode delivery_mode{zeroring::DeliveryMode::kAuto};
  zeroring::ConsumePolicy consume_policy{zeroring::ConsumePolicy::kSequential};
  bool is_strict{false};
  bool is_subscriber{false};
  bool from_static_pool{false};
  std::atomic<uint32_t> pool_in_use{0u};
};

struct ChannelBacking {
  std::atomic<uint32_t> refcount{1u};
  bool in_process_registry{false};
  bool is_shm{false};
  bool is_static{false};
  bool has_slot_core{false};
  bool has_mpmc_core{false};

  ChannelContractHeader contract{};
  ChannelHotHeader hot{};
  zeroring::NotifyHooks notify_hooks{};

  uint32_t wire_align{8u};
  uint32_t meta_stride{0u};
  uint32_t fixed_wire_bytes{0u};
  uint32_t max_user_bytes{0u};

  char domain[kMaxDomainLength + 1u]{};
  char topic[kMaxTopicLength + 1u]{};

  StaticRegion static_reg{};
  HeapRegion heap_reg{};

  // Engine storage (exactly one active per ChannelBacking based on contract.queue_policy)
  union EngineStorage {
    EngineStorage() noexcept {}
    ~EngineStorage() noexcept {}
    zeroring::detail::SlotPubSubRingCore slot_core;
    zeroring::detail::MpmcRingCore mpmc_core;
  } engine;

  zeroring::detail::MpmcRingCore::GroupSlot inline_groups[2]{};
  MpmcReaderState *static_reader_pool{nullptr};
  uint32_t static_reader_pool_count{0u};

  // Protects kRejectNew 0-strict-reader floor holder (`default_group` g0) transitions
  pal::Mutex floor_mu{};
  uint32_t active_strict_readers{0u};
  bool uses_g0_reject_floor{false};
  bool g0_floor_attached{false};

  ChannelBacking *next{nullptr};

  ~ChannelBacking() noexcept {
    if (static_reader_pool) {
      for (uint32_t i = 0u; i < static_reader_pool_count; ++i) {
        static_reader_pool[i].~MpmcReaderState();
      }
      static_reader_pool = nullptr;
    }
    if (has_mpmc_core) {
      if (g0_floor_attached) {
        engine.mpmc_core.detach_group(&engine.mpmc_core.groups().default_group(),
                                      /*is_subscriber=*/false);
        g0_floor_attached = false;
      }
      engine.mpmc_core.~MpmcRingCore();
      has_mpmc_core = false;
    }
    if (has_slot_core) {
      engine.slot_core.~SlotPubSubRingCore();
      has_slot_core = false;
    }
  }

  umx_err Init(const RawChannelConfig &cfg, const ComputedGeometry &g,
               void *static_buf, size_t static_bytes) noexcept {
    contract.type_hash = cfg.type_hash;
    contract.payload_size =
        (cfg.mode == ChannelMode::kInline) ? cfg.payload_size : g.mpmc_max_user_bytes;
    contract.payload_align = g.payload_align;
    contract.queue_depth = g.queue_depth_pow2;
    contract.channel_mode = static_cast<uint8_t>(cfg.mode);
    contract.queue_policy = static_cast<uint8_t>(g.resolved_policy);
    contract.encoding = static_cast<uint8_t>(cfg.encoding);
    contract.scope = static_cast<uint8_t>(g.eff_scope);
    contract.overflow_policy = static_cast<uint8_t>(cfg.overflow);
    contract.durability = static_cast<uint8_t>(cfg.durability);
    contract.retention_policy = static_cast<uint8_t>(cfg.retention);
    contract.enable_meta = g.enable_meta;

    wire_align = g.wire_align;
    meta_stride = g.meta_stride;
    fixed_wire_bytes = g.fixed_wire_bytes;
    max_user_bytes = (cfg.mode == ChannelMode::kInline) ? cfg.payload_size
                                                        : g.mpmc_max_user_bytes;

    notify_hooks.ctx = &hot;
    notify_hooks.on_publish = &OnChannelPublished;

    if (g.resolved_policy == QueuePolicy::kBestEffort) {
      const size_t req_align =
          g.slot_layout.data_align > 64u ? g.slot_layout.data_align : 64u;
      void *ext_ptr = nullptr;
      size_t ext_len = 0u;

      if (static_buf != nullptr) {
        const umx_err src =
            static_reg.Attach(static_buf, static_bytes, 1u, /*zero_init=*/true);
        if (src != UMX_OK) return src;
        uintptr_t base_addr = reinterpret_cast<uintptr_t>(static_buf);
        uintptr_t aligned_addr =
            (base_addr + req_align - 1u) & ~(static_cast<uintptr_t>(req_align - 1u));
        const size_t pad = static_cast<size_t>(aligned_addr - base_addr);
        if (static_bytes < pad || (static_bytes - pad) < g.slot_layout.total_bytes) {
          return UMX_ERR_NO_MEM;
        }
        ext_ptr = reinterpret_cast<void *>(aligned_addr);
        ext_len = static_bytes - pad;
        is_static = true;
      } else {
        const umx_err arc =
            heap_reg.Allocate(g.slot_layout.total_bytes, req_align);
        if (arc != UMX_OK) return arc;
        ext_ptr = heap_reg.data();
        ext_len = heap_reg.size();
      }

      zeroring::SlotPubSubOptions sopt{};
      sopt.capacity = g.slot_layout.slot_count;
      sopt.granule_bytes = g.slot_layout.granule_size;
      sopt.notify_hooks = &notify_hooks;
      sopt.external_buffer = ext_ptr;
      sopt.external_bytes = ext_len;
      sopt.memory = GetUmxMemoryResource();

      const uint32_t elem_sz =
          (cfg.mode == ChannelMode::kInline) ? g.fixed_wire_bytes : 1u;
      ::new (&engine.slot_core) zeroring::detail::SlotPubSubRingCore(
          sopt, elem_sz, g.wire_align, cfg.mode == ChannelMode::kZeroCopy);
      has_slot_core = true;
      return UMX_OK;
    }

    // QueuePolicy::kReliable -> zeroring::detail::MpmcRingCore
    zeroring::MpmcOptions mopt{};
    mopt.capacity_bytes = g.mpmc_cap_bytes;
    mopt.overflow_policy =
        (cfg.overflow == OverflowPolicy::kRejectNew)
            ? zeroring::OverflowPolicy::kWaitAllReaders
            : zeroring::OverflowPolicy::kDropOldest;
    mopt.retention_policy =
        (cfg.retention == RetentionPolicy::kAtLeastOneConsumed)
            ? zeroring::RetentionPolicy::kAtLeastOneConsumed
            : zeroring::RetentionPolicy::kDefault;
    mopt.drop_when_no_readers =
        (cfg.overflow == OverflowPolicy::kOverwriteOldest &&
         cfg.retention == RetentionPolicy::kDefault);
    mopt.notify_hooks = &notify_hooks;
    mopt.memory = GetUmxMemoryResource();

    if (static_buf != nullptr) {
      const umx_err src =
          static_reg.Attach(static_buf, static_bytes, 1u, /*zero_init=*/true);
      if (src != UMX_OK) return src;
      const size_t arena_align =
          g.mpmc_frame_align > 64u ? g.mpmc_frame_align : 64u;
      const uintptr_t base_addr = reinterpret_cast<uintptr_t>(static_buf);
      const uintptr_t arena_addr =
          (base_addr + arena_align - 1u) & ~(static_cast<uintptr_t>(arena_align - 1u));
      const size_t pad1 = static_cast<size_t>(arena_addr - base_addr);
      if (static_bytes < pad1 || (static_bytes - pad1) < g.mpmc_cap_bytes) {
        return UMX_ERR_NO_MEM;
      }
      const uintptr_t after_arena = arena_addr + g.mpmc_cap_bytes;
      const uintptr_t pool_addr =
          (after_arena + alignof(MpmcReaderState) - 1u) &
          ~(static_cast<uintptr_t>(alignof(MpmcReaderState) - 1u));
      const size_t pool_bytes =
          kStaticMpmcReaderPoolCount * sizeof(MpmcReaderState);
      if ((static_bytes - static_cast<size_t>(pool_addr - base_addr)) <
          pool_bytes) {
        return UMX_ERR_NO_MEM;
      }

      mopt.external_buffer = reinterpret_cast<void *>(arena_addr);
      mopt.external_bytes = g.mpmc_cap_bytes;
      is_static = true;

      static_reader_pool = reinterpret_cast<MpmcReaderState *>(pool_addr);
      static_reader_pool_count = kStaticMpmcReaderPoolCount;
      for (uint32_t i = 0u; i < kStaticMpmcReaderPoolCount; ++i) {
        ::new (&static_reader_pool[i]) MpmcReaderState();
        static_reader_pool[i].from_static_pool = true;
      }
    } else {
#if !ZERORING_HAS_PMR
      const size_t arena_align =
          g.mpmc_frame_align > 64u ? g.mpmc_frame_align : 64u;
      const umx_err arc = heap_reg.Allocate(g.mpmc_cap_bytes, arena_align);
      if (arc != UMX_OK) return arc;
      mopt.external_buffer = heap_reg.data();
      mopt.external_bytes = heap_reg.size();
#endif
    }

    ::new (&engine.mpmc_core) zeroring::detail::MpmcRingCore(
        mopt, g.mpmc_elem_size, g.mpmc_frame_align, g.mpmc_payload_off,
        /*is_trivially_copyable=*/true, /*is_copy_assignable=*/true,
        /*destroy_fn=*/nullptr, inline_groups, 2u);
    has_mpmc_core = true;

    if (engine.mpmc_core.arena().data() == nullptr) {
      return UMX_ERR_NO_MEM;
    }

    if (cfg.overflow == OverflowPolicy::kRejectNew &&
        cfg.retention == RetentionPolicy::kDefault) {
      uses_g0_reject_floor = true;
      if (engine.mpmc_core.attach_consumer_group(
              0u, zeroring::SubscribeStart::kOldestAvailable, /*is_strict=*/true,
              /*attach_pin=*/nullptr) != nullptr) {
        g0_floor_attached = true;
      }
    }

    return UMX_OK;
  }

  umx_err VerifyMatch(const RawChannelConfig &cfg,
                      const ComputedGeometry &g) const noexcept {
    if (contract.channel_mode != static_cast<uint8_t>(cfg.mode)) {
      return UMX_ERR_QOS_MISMATCH;
    }
    if (cfg.type_hash != 0u && contract.type_hash != 0u &&
        cfg.type_hash != contract.type_hash) {
      return UMX_ERR_TYPE_MISMATCH;
    }
    if (cfg.mode == ChannelMode::kInline) {
      if (cfg.payload_size != contract.payload_size ||
          g.payload_align > contract.payload_align) {
        return UMX_ERR_TYPE_MISMATCH;
      }
    } else {
      if (g.payload_align > contract.payload_align) {
        return UMX_ERR_QOS_MISMATCH;
      }
    }
    if (contract.queue_policy != static_cast<uint8_t>(g.resolved_policy) ||
        contract.overflow_policy != static_cast<uint8_t>(cfg.overflow) ||
        contract.durability != static_cast<uint8_t>(cfg.durability) ||
        contract.retention_policy != static_cast<uint8_t>(cfg.retention) ||
        contract.encoding != static_cast<uint8_t>(cfg.encoding) ||
        contract.scope != static_cast<uint8_t>(g.eff_scope) ||
        contract.enable_meta != g.enable_meta) {
      return UMX_ERR_QOS_MISMATCH;
    }
    if (cfg.queue_depth != 0u && g.queue_depth_pow2 != contract.queue_depth) {
      return UMX_ERR_QOS_MISMATCH;
    }
    return UMX_OK;
  }

  MpmcReaderState *AllocMpmcReader() noexcept {
    for (uint32_t i = 0u; i < static_reader_pool_count; ++i) {
      uint32_t expected = 0u;
      if (static_reader_pool[i].pool_in_use.compare_exchange_strong(
              expected, 1u, std::memory_order_acq_rel,
              std::memory_order_relaxed)) {
        MpmcReaderState *s = &static_reader_pool[i];
        s->group = nullptr;
        s->primary_pin = nullptr;
        s->pending = {};
        s->group_id = 0u;
        s->last_reported_dropped_bytes = 0u;
        s->is_strict = false;
        s->is_subscriber = false;
        return s;
      }
    }
    if (is_static) return nullptr;
    return pal::New<MpmcReaderState>();
  }

  void FreeMpmcReader(MpmcReaderState *s) noexcept {
    if (!s) return;
    if (s->from_static_pool) {
      s->pool_in_use.store(0u, std::memory_order_release);
    } else {
      pal::Delete(s);
    }
  }
};

namespace {

struct ProcessRegistry {
  std::atomic<uint32_t> init_state{0u};
  alignas(pal::Mutex) uint8_t mu_raw[sizeof(pal::Mutex)];
  ChannelBacking *head{nullptr};

  pal::Mutex &Mu() noexcept {
    if (UMX_LIKELY(init_state.load(std::memory_order_acquire) == 2u)) {
      return *reinterpret_cast<pal::Mutex *>(mu_raw);
    }
    uint32_t expected = 0u;
    if (init_state.compare_exchange_strong(expected, 1u,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
      ::new (mu_raw) pal::Mutex();
      head = nullptr;
      init_state.store(2u, std::memory_order_release);
      return *reinterpret_cast<pal::Mutex *>(mu_raw);
    }
    while (init_state.load(std::memory_order_acquire) != 2u) {
      pal::CpuRelax();
    }
    return *reinterpret_cast<pal::Mutex *>(mu_raw);
  }

  ChannelBacking *FindLocked(const char *domain,
                             const char *topic) const noexcept {
    for (ChannelBacking *cur = head; cur != nullptr; cur = cur->next) {
      if (::strcmp(cur->domain, domain) == 0 &&
          ::strcmp(cur->topic, topic) == 0) {
        return cur;
      }
    }
    return nullptr;
  }

  void InsertLocked(ChannelBacking *b) noexcept {
    b->in_process_registry = true;
    b->next = head;
    head = b;
  }

  void UnlinkLocked(ChannelBacking *b) noexcept {
    ChannelBacking **pp = &head;
    while (*pp != nullptr) {
      if (*pp == b) {
        *pp = b->next;
        b->next = nullptr;
        b->in_process_registry = false;
        return;
      }
      pp = &((*pp)->next);
    }
  }
};

ProcessRegistry g_proc_reg;

bool MpmcReaderHasData(const zeroring::detail::MpmcRingCore &c,
                       const MpmcReaderState &rs) noexcept {
  if (rs.pending) return true;
  if (!rs.group) return false;
  const uint32_t cp = rs.group->cons_pos.load(std::memory_order_acquire);
  const uint32_t wp = c.load_write_pos_acquire();
  if (cp == wp) return false;
  const uint32_t dist = wp - cp;
  if (dist > c.capacity_bytes()) return true;

  uint32_t scan = cp;
  while ((scan - cp) < dist) {
    const uint32_t hdr = c.load_header(scan & c.mask(), std::memory_order_acquire);
    const uint32_t kind = hdr & zeroring::detail::MpmcRingCore::kKindMask;
    if (zeroring::detail::IsFrameDataKind(kind)) {
      return true;
    }
    if (kind == zeroring::detail::MpmcRingCore::kKindSkip) {
      const uint32_t step = hdr & zeroring::detail::MpmcRingCore::kPayloadMask;
      if (step == 0u || step > dist - (scan - cp)) break;
      scan += step;
      continue;
    }
    break;
  }
  return false;
}

}  // namespace

void RetainBacking(ChannelBacking *b) noexcept {
  if (b) {
    b->refcount.fetch_add(1u, std::memory_order_acq_rel);
  }
}

void ReleaseBacking(ChannelBacking *b) noexcept {
  if (!b) return;
  if (!b->in_process_registry) {
    if (b->refcount.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
      pal::Delete(b);
    }
    return;
  }

  uint32_t cur = b->refcount.load(std::memory_order_acquire);
  while (cur > 1u) {
    if (b->refcount.compare_exchange_weak(cur, cur - 1u,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
      return;
    }
  }

  bool should_delete = false;
  {
    pal::LockGuard<pal::Mutex> lk(g_proc_reg.Mu());
    if (b->refcount.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
      g_proc_reg.UnlinkLocked(b);
      should_delete = true;
    }
  }
  if (should_delete) {
    pal::Delete(b);
  }
}

ChannelMode BackingMode(const ChannelBacking *b) noexcept {
  return b ? static_cast<ChannelMode>(b->contract.channel_mode)
           : ChannelMode::kInline;
}

const ChannelContractHeader *BackingContract(const ChannelBacking *b) noexcept {
  return b ? &b->contract : nullptr;
}

// ============================================================================
// detail::LoanBase
// ============================================================================

LoanBase::LoanBase(LoanBase &&other) noexcept { MoveFrom(other); }

LoanBase &LoanBase::operator=(LoanBase &&other) noexcept {
  if (this != &other) {
    Discard();
    MoveFrom(other);
  }
  return *this;
}

void LoanBase::MoveFrom(LoanBase &other) noexcept {
  backing_ = other.backing_;
  heap_buf_ = other.heap_buf_;
  capacity_ = other.capacity_;
  frame_pos_ = other.frame_pos_;
  reserved_fb_ = other.reserved_fb_;
  source_id_ = other.source_id_;
  err_ = other.err_;
  is_mpmc_ = other.is_mpmc_;
  uses_sbo_ = other.uses_sbo_;

  if (uses_sbo_) {
    const ptrdiff_t off =
        static_cast<uint8_t *>(other.user_ptr_) - other.sbo_;
    ::memcpy(sbo_, other.sbo_, kSboBytes);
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
  other.err_ = UMX_ERR_INVALID;
  other.is_mpmc_ = false;
  other.uses_sbo_ = false;
}

void LoanBase::Discard() noexcept {
  if (backing_) {
    if (is_mpmc_) {
      auto &c = backing_->engine.mpmc_core;
      const uint32_t frame_off = frame_pos_ & c.mask();
      if (!c.try_shrink_frame_tail(frame_pos_, reserved_fb_, 0u)) {
        c.store_header(
            frame_off,
            zeroring::detail::MpmcRingCore::kKindSkip | reserved_fb_,
            std::memory_order_release);
      }
      c.notify_space();
    }
    if (heap_buf_) {
      pal::FreeAligned(heap_buf_);
      heap_buf_ = nullptr;
    }
    ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  user_ptr_ = nullptr;
  capacity_ = 0u;
  frame_pos_ = 0u;
  reserved_fb_ = 0u;
  err_ = UMX_ERR_INVALID;
  is_mpmc_ = false;
  uses_sbo_ = false;
}

umx_err LoanBase::SendFixed(uint64_t stamp_ns, uint16_t flags) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  ChannelBacking *b = backing_;

  if (is_mpmc_) {
    auto &c = b->engine.mpmc_core;
    const uint32_t frame_off = frame_pos_ & c.mask();
    if (b->contract.enable_meta != 0u) {
      WriteMetaHeader(c.payload_ptr(frame_off), source_id_, stamp_ns, flags);
    }
    c.store_header(frame_off, zeroring::detail::MpmcRingCore::kKindData | 1u,
                   std::memory_order_release);
    c.on_frame_committed(1u);

    backing_ = nullptr;
    user_ptr_ = nullptr;
    capacity_ = 0u;
    is_mpmc_ = false;
    err_ = UMX_ERR_INVALID;
    ReleaseBacking(b);
    return UMX_OK;
  }

  uint8_t *wire_base = uses_sbo_ ? sbo_ : static_cast<uint8_t *>(heap_buf_);
  if (b->contract.enable_meta != 0u) {
    WriteMetaHeader(wire_base, source_id_, stamp_ns, flags);
  }
  const bool ok =
      b->engine.slot_core.try_publish_fixed_raw(wire_base, b->fixed_wire_bytes);
  if (heap_buf_) {
    pal::FreeAligned(heap_buf_);
    heap_buf_ = nullptr;
  }
  backing_ = nullptr;
  user_ptr_ = nullptr;
  capacity_ = 0u;
  uses_sbo_ = false;
  err_ = UMX_ERR_INVALID;
  ReleaseBacking(b);
  return ok ? UMX_OK : UMX_ERR_BUSY;
}

umx_err LoanBase::SendVar(uint32_t actual_len, uint64_t stamp_ns,
                          uint16_t flags) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (actual_len > capacity_ || (actual_len == 0u && backing_->meta_stride == 0u)) {
    Discard();
    return UMX_ERR_INVALID;
  }
  ChannelBacking *b = backing_;

  if (is_mpmc_) {
    auto &c = b->engine.mpmc_core;
    const uint32_t frame_off = frame_pos_ & c.mask();
    if (b->contract.enable_meta != 0u) {
      WriteMetaHeader(c.payload_ptr(frame_off), source_id_, stamp_ns, flags);
    }
    const uint32_t used_wire = b->meta_stride + actual_len;
    const uint32_t used_fb = c.frame_bytes(used_wire);
    const uint32_t tail_fb = reserved_fb_ - used_fb;
    if (tail_fb > 0u) {
      if (!c.try_shrink_frame_tail(frame_pos_, reserved_fb_, used_fb)) {
        c.store_header(
            frame_off + used_fb,
            zeroring::detail::MpmcRingCore::kKindSkip | tail_fb,
            std::memory_order_release);
      }
    }
    c.store_header(frame_off,
                   zeroring::detail::MpmcRingCore::kKindData | used_wire,
                   std::memory_order_release);
    c.on_frame_committed(used_wire);

    backing_ = nullptr;
    user_ptr_ = nullptr;
    capacity_ = 0u;
    is_mpmc_ = false;
    err_ = UMX_ERR_INVALID;
    ReleaseBacking(b);
    return UMX_OK;
  }

  uint8_t *wire_base = uses_sbo_ ? sbo_ : static_cast<uint8_t *>(heap_buf_);
  if (b->contract.enable_meta != 0u) {
    WriteMetaHeader(wire_base, source_id_, stamp_ns, flags);
  }
  const size_t used_wire = static_cast<size_t>(b->meta_stride) + actual_len;
  const bool ok =
      b->engine.slot_core.try_publish_var_raw(wire_base, used_wire);
  if (heap_buf_) {
    pal::FreeAligned(heap_buf_);
    heap_buf_ = nullptr;
  }
  backing_ = nullptr;
  user_ptr_ = nullptr;
  capacity_ = 0u;
  uses_sbo_ = false;
  err_ = UMX_ERR_INVALID;
  ReleaseBacking(b);
  return ok ? UMX_OK : UMX_ERR_BUSY;
}

// ============================================================================
// detail::PublisherBase
// ============================================================================

PublisherBase::PublisherBase(PublisherBase &&other) noexcept
    : backing_(other.backing_),
      source_id_(other.source_id_),
      err_(other.err_) {
  other.backing_ = nullptr;
  other.source_id_ = 0u;
  other.err_ = UMX_ERR_INVALID;
}

PublisherBase &PublisherBase::operator=(PublisherBase &&other) noexcept {
  if (this != &other) {
    Close();
    backing_ = other.backing_;
    source_id_ = other.source_id_;
    err_ = other.err_;
    other.backing_ = nullptr;
    other.source_id_ = 0u;
    other.err_ = UMX_ERR_INVALID;
  }
  return *this;
}

umx_err PublisherBase::Bind(ChannelBacking *b, uint32_t source_id) noexcept {
  Close();
  if (!b) {
    err_ = UMX_ERR_INVALID;
    return err_;
  }
  b->hot.active_endpoints.fetch_add(ChannelHotHeader::kPubStep,
                                    std::memory_order_acq_rel);
  backing_ = b;
  source_id_ = source_id;
  err_ = UMX_OK;
  return UMX_OK;
}

void PublisherBase::Close() noexcept {
  if (backing_) {
    backing_->hot.active_endpoints.fetch_sub(ChannelHotHeader::kPubStep,
                                             std::memory_order_acq_rel);
    ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  err_ = UMX_ERR_INVALID;
}

ChannelMode PublisherBase::mode() const noexcept {
  return BackingMode(backing_);
}

const ChannelContractHeader *PublisherBase::contract() const noexcept {
  return BackingContract(backing_);
}

uint32_t PublisherBase::SubscriberCount() const noexcept {
  return valid() ? backing_->hot.active_subs() : 0u;
}

umx_err PublisherBase::PublishFixed(const void *data, uint64_t stamp_ns,
                                    uint16_t flags) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (!data) return UMX_ERR_INVALID;

  ChannelBacking *b = backing_;
  const uint32_t pay_sz = b->contract.payload_size;

  if (b->has_slot_core) {
    if (b->contract.enable_meta == 0u) {
      return b->engine.slot_core.try_publish_fixed_raw(data, pay_sz)
                 ? UMX_OK
                 : UMX_ERR_BUSY;
    }
    alignas(16) uint8_t stack_buf[256];
    if (b->fixed_wire_bytes <= sizeof(stack_buf) && b->wire_align <= 16u) {
      WriteMetaHeader(stack_buf, source_id_, stamp_ns, flags);
      ::memcpy(stack_buf + b->meta_stride, data, pay_sz);
      return b->engine.slot_core.try_publish_fixed_raw(stack_buf,
                                                       b->fixed_wire_bytes)
                 ? UMX_OK
                 : UMX_ERR_BUSY;
    }
    LoanBase loan;
    const umx_err lrc = LoanFixed(&loan);
    if (lrc != UMX_OK) return lrc;
    ::memcpy(loan.data(), data, pay_sz);
    return loan.SendFixed(stamp_ns, flags);
  }

  // QueuePolicy::kReliable -> MpmcRingCore
  auto &c = b->engine.mpmc_core;
  uint32_t frame_pos = 0u;
  uint32_t fb = 0u;
  if (!c.try_reserve_raw(1u, frame_pos, fb)) {
    return UMX_ERR_FULL;
  }
  const uint32_t frame_off = frame_pos & c.mask();
  auto *base = static_cast<uint8_t *>(c.payload_ptr(frame_off));
  if (b->contract.enable_meta != 0u) {
    WriteMetaHeader(base, source_id_, stamp_ns, flags);
  }
  ::memcpy(base + b->meta_stride, data, pay_sz);
  c.store_header(frame_off, zeroring::detail::MpmcRingCore::kKindData | 1u,
                 std::memory_order_release);
  c.maybe_notify_after_publish(frame_pos, frame_pos + fb);
  return UMX_OK;
}

umx_err PublisherBase::PublishVar(const void *data, uint32_t size,
                                  uint64_t stamp_ns, uint16_t flags) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if ((!data && size > 0u) || size > backing_->max_user_bytes ||
      (size == 0u && backing_->meta_stride == 0u)) {
    return UMX_ERR_INVALID;
  }

  ChannelBacking *b = backing_;
  if (b->has_slot_core) {
    if (b->contract.enable_meta == 0u) {
      return b->engine.slot_core.try_publish_var_raw(data, size)
                 ? UMX_OK
                 : UMX_ERR_BUSY;
    }
    const size_t wire_len = static_cast<size_t>(b->meta_stride) + size;
    alignas(16) uint8_t stack_buf[512];
    if (wire_len <= sizeof(stack_buf) && b->wire_align <= 16u) {
      WriteMetaHeader(stack_buf, source_id_, stamp_ns, flags);
      if (size > 0u) {
        ::memcpy(stack_buf + b->meta_stride, data, size);
      }
      return b->engine.slot_core.try_publish_var_raw(stack_buf, wire_len)
                 ? UMX_OK
                 : UMX_ERR_BUSY;
    }
    LoanBase loan;
    const umx_err lrc = LoanVar(size, &loan);
    if (lrc != UMX_OK) return lrc;
    if (size > 0u) {
      ::memcpy(loan.data(), data, size);
    }
    return loan.SendVar(size, stamp_ns, flags);
  }

  // QueuePolicy::kReliable -> MpmcRingCore
  auto &c = b->engine.mpmc_core;
  const uint32_t wire_len = b->meta_stride + size;
  if (b->contract.enable_meta == 0u) {
    return c.try_push_bytes_batch(data, wire_len) ? UMX_OK : UMX_ERR_FULL;
  }
  uint32_t frame_pos = 0u;
  uint32_t fb = 0u;
  if (!c.try_reserve_raw(wire_len, frame_pos, fb)) {
    return UMX_ERR_FULL;
  }
  const uint32_t frame_off = frame_pos & c.mask();
  auto *base = static_cast<uint8_t *>(c.payload_ptr(frame_off));
  WriteMetaHeader(base, source_id_, stamp_ns, flags);
  if (size > 0u) {
    ::memcpy(base + b->meta_stride, data, size);
  }
  c.store_header(frame_off,
                 zeroring::detail::MpmcRingCore::kKindData | wire_len,
                 std::memory_order_release);
  c.maybe_notify_after_publish(frame_pos, frame_pos + fb);
  return UMX_OK;
}

umx_err PublisherBase::PublishRaw(const void *data, uint32_t len,
                                  uint64_t stamp_ns, uint16_t flags) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (backing_->contract.channel_mode ==
      static_cast<uint8_t>(ChannelMode::kInline)) {
    if (len != backing_->contract.payload_size || !data) {
      return UMX_ERR_INVALID;
    }
    return PublishFixed(data, stamp_ns, flags);
  }
  return PublishVar(data, len, stamp_ns, flags);
}

umx_err PublisherBase::LoanFixed(LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;

  ChannelBacking *b = backing_;
  const uint32_t pay_sz = b->contract.payload_size;

  if (b->has_mpmc_core) {
    auto &c = b->engine.mpmc_core;
    uint32_t frame_pos = 0u;
    uint32_t fb = 0u;
    if (!c.try_reserve_raw(1u, frame_pos, fb)) {
      return UMX_ERR_FULL;
    }
    auto *base = static_cast<uint8_t *>(c.payload_ptr(frame_pos & c.mask()));
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = base + b->meta_stride;
    out->capacity_ = pay_sz;
    out->frame_pos_ = frame_pos;
    out->reserved_fb_ = fb;
    out->source_id_ = source_id_;
    out->is_mpmc_ = true;
    out->uses_sbo_ = false;
    out->err_ = UMX_OK;
    return UMX_OK;
  }

  if (b->fixed_wire_bytes <= LoanBase::kSboBytes && b->wire_align <= 16u) {
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = out->sbo_ + b->meta_stride;
    out->capacity_ = pay_sz;
    out->source_id_ = source_id_;
    out->is_mpmc_ = false;
    out->uses_sbo_ = true;
    out->err_ = UMX_OK;
    return UMX_OK;
  }

  void *mem = pal::AllocAligned(b->fixed_wire_bytes, b->wire_align);
  if (!mem) return UMX_ERR_NO_MEM;
  RetainBacking(b);
  out->backing_ = b;
  out->heap_buf_ = mem;
  out->user_ptr_ = static_cast<uint8_t *>(mem) + b->meta_stride;
  out->capacity_ = pay_sz;
  out->source_id_ = source_id_;
  out->is_mpmc_ = false;
  out->uses_sbo_ = false;
  out->err_ = UMX_OK;
  return UMX_OK;
}

umx_err PublisherBase::LoanVar(uint32_t size, LoanBase *out) noexcept {
  if (!out) return UMX_ERR_INVALID;
  out->Discard();
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  if (size > backing_->max_user_bytes ||
      (size == 0u && backing_->meta_stride == 0u)) {
    return UMX_ERR_INVALID;
  }

  ChannelBacking *b = backing_;
  const uint32_t wire_len = b->meta_stride + size;

  if (b->has_mpmc_core) {
    auto &c = b->engine.mpmc_core;
    uint32_t frame_pos = 0u;
    uint32_t fb = 0u;
    if (!c.try_reserve_raw(wire_len, frame_pos, fb)) {
      return UMX_ERR_FULL;
    }
    auto *base = static_cast<uint8_t *>(c.payload_ptr(frame_pos & c.mask()));
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = base + b->meta_stride;
    out->capacity_ = size;
    out->frame_pos_ = frame_pos;
    out->reserved_fb_ = fb;
    out->source_id_ = source_id_;
    out->is_mpmc_ = true;
    out->uses_sbo_ = false;
    out->err_ = UMX_OK;
    return UMX_OK;
  }

  if (wire_len <= LoanBase::kSboBytes && b->wire_align <= 16u) {
    RetainBacking(b);
    out->backing_ = b;
    out->user_ptr_ = out->sbo_ + b->meta_stride;
    out->capacity_ = size;
    out->source_id_ = source_id_;
    out->is_mpmc_ = false;
    out->uses_sbo_ = true;
    out->err_ = UMX_OK;
    return UMX_OK;
  }

  void *mem = pal::AllocAligned(wire_len, b->wire_align);
  if (!mem) return UMX_ERR_NO_MEM;
  RetainBacking(b);
  out->backing_ = b;
  out->heap_buf_ = mem;
  out->user_ptr_ = static_cast<uint8_t *>(mem) + b->meta_stride;
  out->capacity_ = size;
  out->source_id_ = source_id_;
  out->is_mpmc_ = false;
  out->uses_sbo_ = false;
  out->err_ = UMX_OK;
  return UMX_OK;
}

// ============================================================================
// detail::SubscriberBase
// ============================================================================

namespace {

struct SlotSubMirror {
  zeroring::detail::SlotPubSubRingCore *core;
  uint32_t next_seq;
  uint32_t dropped;
};

static_assert(
    sizeof(SlotSubMirror) ==
            sizeof(zeroring::detail::SlotPubSubSubscriberCore) &&
        std::is_standard_layout<
            zeroring::detail::SlotPubSubSubscriberCore>::value &&
        std::is_trivially_destructible<
            zeroring::detail::SlotPubSubSubscriberCore>::value,
    "SlotSubMirror must match standard-layout SlotPubSubSubscriberCore");

inline void LoadSlotSub(zeroring::detail::SlotPubSubRingCore *core,
                        uint32_t next_seq, uint32_t dropped,
                        zeroring::detail::SlotPubSubSubscriberCore *out) noexcept {
  const SlotSubMirror m{core, next_seq, dropped};
  ::memcpy(static_cast<void *>(out), &m, sizeof(m));
}

inline void SaveSlotSub(
    const zeroring::detail::SlotPubSubSubscriberCore &sub,
    uint32_t *out_next_seq, uint32_t *out_dropped) noexcept {
  SlotSubMirror m{};
  ::memcpy(&m, static_cast<const void *>(&sub), sizeof(m));
  *out_next_seq = m.next_seq;
  *out_dropped = m.dropped;
}

}  // namespace

SubscriberBase::SubscriberBase(SubscriberBase &&other) noexcept
    : backing_(other.backing_),
      mpmc_reader_(other.mpmc_reader_),
      max_age_ns_(other.max_age_ns_),
      expired_count_(other.expired_count_),
      slot_next_seq_(other.slot_next_seq_),
      slot_dropped_(other.slot_dropped_),
      consume_(other.consume_),
      err_(other.err_) {
  other.backing_ = nullptr;
  other.mpmc_reader_ = nullptr;
  other.max_age_ns_ = 0u;
  other.expired_count_ = 0u;
  other.slot_next_seq_ = 0u;
  other.slot_dropped_ = 0u;
  other.err_ = UMX_ERR_INVALID;
}

SubscriberBase &SubscriberBase::operator=(SubscriberBase &&other) noexcept {
  if (this != &other) {
    Close();
    backing_ = other.backing_;
    mpmc_reader_ = other.mpmc_reader_;
    max_age_ns_ = other.max_age_ns_;
    expired_count_ = other.expired_count_;
    slot_next_seq_ = other.slot_next_seq_;
    slot_dropped_ = other.slot_dropped_;
    consume_ = other.consume_;
    err_ = other.err_;
    other.backing_ = nullptr;
    other.mpmc_reader_ = nullptr;
    other.max_age_ns_ = 0u;
    other.expired_count_ = 0u;
    other.slot_next_seq_ = 0u;
    other.slot_dropped_ = 0u;
    other.err_ = UMX_ERR_INVALID;
  }
  return *this;
}

umx_err SubscriberBase::Bind(ChannelBacking *b,
                             const SubscribeOptions &opts) noexcept {
  Close();
  if (!b) {
    err_ = UMX_ERR_INVALID;
    return err_;
  }

  const auto overflow = static_cast<OverflowPolicy>(b->contract.overflow_policy);
  const auto durability = static_cast<Durability>(b->contract.durability);
  const auto retention =
      static_cast<RetentionPolicy>(b->contract.retention_policy);
  const bool eff_strict =
      (opts.delivery == DeliveryMode::kStrict) ||
      (opts.delivery == DeliveryMode::kAuto &&
       overflow == OverflowPolicy::kRejectNew);

  if (eff_strict && opts.consume == ConsumePolicy::kLatest) {
    err_ = UMX_ERR_INVALID;
    return err_;
  }

  const zeroring::SubscribeStart start =
      ResolveSubscribeStart(opts.start_pos, durability, overflow, retention);

  if (b->has_slot_core) {
    if (opts.delivery == DeliveryMode::kStrict || opts.group_id != 0u) {
      err_ = UMX_ERR_QOS_MISMATCH;
      return err_;
    }
    zeroring::detail::SlotPubSubSubscriberCore tmp(&b->engine.slot_core, start);
    SaveSlotSub(tmp, &slot_next_seq_, &slot_dropped_);
    consume_ = opts.consume;
    b->hot.active_endpoints.fetch_add(ChannelHotHeader::kSubStep,
                                      std::memory_order_acq_rel);
    backing_ = b;
    err_ = UMX_OK;
    return UMX_OK;
  }

  // QueuePolicy::kReliable -> MpmcRingCore
  auto &c = b->engine.mpmc_core;
  if ((opts.group_id &
       zeroring::detail::ConsumerGroupTable::kExclusiveSubBit) != 0u) {
    err_ = UMX_ERR_INVALID;
    return err_;
  }

  MpmcReaderState *rs = b->AllocMpmcReader();
  if (!rs) {
    err_ = b->is_static ? UMX_ERR_BUSY : UMX_ERR_NO_MEM;
    return err_;
  }

  bool ok = false;
  if (opts.group_id == 0u) {
    zeroring::SubscriberOptions sopts{};
    sopts.start = start;
    sopts.delivery = ToZrDelivery(opts.delivery);
    sopts.consume = ToZrConsume(opts.consume);
    rs->is_subscriber = true;
    rs->group = &rs->embedded_group;
    ok = c.init_subscriber(sopts, &rs->embedded_group, rs->delivery_mode,
                           rs->consume_policy, rs->is_strict, rs->primary_pin);
  } else {
    zeroring::ConsumerOptions copts{};
    copts.group_id = opts.group_id;
    copts.start = start;
    copts.delivery = ToZrDelivery(opts.delivery);
    copts.consume = ToZrConsume(opts.consume);
    rs->is_subscriber = false;
    ok = c.init_consumer(copts, rs->group_id, rs->delivery_mode,
                         rs->consume_policy, rs->is_strict, rs->group,
                         rs->primary_pin);
  }

  if (!ok) {
    b->FreeMpmcReader(rs);
    if (opts.group_id != 0u && c.group_members(opts.group_id) > 0u) {
      err_ = UMX_ERR_QOS_MISMATCH;
    } else {
      err_ = b->is_static ? UMX_ERR_BUSY : UMX_ERR_NO_MEM;
    }
    return err_;
  }

  if (b->uses_g0_reject_floor && rs->is_strict) {
    pal::LockGuard<pal::Mutex> lk(b->floor_mu);
    ++b->active_strict_readers;
    if (b->g0_floor_attached) {
      c.detach_group(&c.groups().default_group(), /*is_subscriber=*/false);
      b->g0_floor_attached = false;
    }
  }

  b->hot.active_endpoints.fetch_add(ChannelHotHeader::kSubStep,
                                    std::memory_order_acq_rel);
  backing_ = b;
  mpmc_reader_ = rs;
  consume_ = opts.consume;
  err_ = UMX_OK;
  return UMX_OK;
}

void SubscriberBase::Close() noexcept {
  if (backing_) {
    ChannelBacking *b = backing_;
    if (mpmc_reader_) {
      MpmcReaderState *rs = mpmc_reader_;
      mpmc_reader_ = nullptr;
      const bool was_strict = rs->is_strict;
      b->engine.mpmc_core.teardown_reader(rs->pending, rs->primary_pin,
                                          rs->group, rs->is_subscriber);
      b->FreeMpmcReader(rs);

      if (b->uses_g0_reject_floor && was_strict) {
        pal::LockGuard<pal::Mutex> lk(b->floor_mu);
        if (b->active_strict_readers > 0u) {
          --b->active_strict_readers;
        }
        if (b->active_strict_readers == 0u && !b->g0_floor_attached) {
          if (b->engine.mpmc_core.attach_consumer_group(
                  0u, zeroring::SubscribeStart::kOldestAvailable,
                  /*is_strict=*/true, /*attach_pin=*/nullptr) != nullptr) {
            b->g0_floor_attached = true;
          }
        }
      }
    }
    b->hot.active_endpoints.fetch_sub(ChannelHotHeader::kSubStep,
                                      std::memory_order_acq_rel);
    ReleaseBacking(b);
    backing_ = nullptr;
  }
  slot_next_seq_ = 0u;
  slot_dropped_ = 0u;
  err_ = UMX_ERR_INVALID;
}

ChannelMode SubscriberBase::mode() const noexcept {
  return BackingMode(backing_);
}

const ChannelContractHeader *SubscriberBase::contract() const noexcept {
  return BackingContract(backing_);
}

TopicInfo SubscriberBase::Info() const noexcept {
  TopicInfo info{};
  if (!valid()) return info;
  FillTopicInfoFromHeaders(backing_->topic, &backing_->contract, &backing_->hot,
                           backing_->is_shm, &info);
  return info;
}

bool SubscriberBase::HasData() const noexcept {
  if (!valid()) return false;
  if (backing_->has_slot_core) {
    zeroring::detail::SlotPubSubSubscriberCore tmp;
    LoadSlotSub(&backing_->engine.slot_core, slot_next_seq_, slot_dropped_,
                &tmp);
    return tmp.has_data();
  }
  return mpmc_reader_ &&
         MpmcReaderHasData(backing_->engine.mpmc_core, *mpmc_reader_);
}

bool SubscriberBase::HasDataPred(void *ctx) noexcept {
  return static_cast<const SubscriberBase *>(ctx)->HasData();
}

WaitChannelItem SubscriberBase::MakeWaitItem() const noexcept {
  if (!valid()) return WaitChannelItem{};
  WaitChannelItem item{};
  item.hot = &backing_->hot;
  item.pred = &SubscriberBase::HasDataPred;
  item.ctx = const_cast<SubscriberBase *>(this);
  item.shared = false;
  return item;
}

umx_err SubscriberBase::WaitForData(
    int64_t timeout_ns, const std::atomic<bool> *cancel) const noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  WakeOptions wopts{};
  wopts.shared = false;
  return WaitChannelBell(&backing_->hot, &SubscriberBase::HasDataPred,
                         const_cast<SubscriberBase *>(this), timeout_ns, wopts,
                         cancel);
}

bool SubscriberBase::IsExpired(const SampleMeta &m) const noexcept {
  if (max_age_ns_ == 0u || backing_->contract.enable_meta == 0u) {
    return false;
  }
  const uint64_t now = pal::MonotonicTimeNs();
  return now > m.published_ns && (now - m.published_ns) > max_age_ns_;
}

umx_err SubscriberBase::TryTakeFixed(void *dst,
                                     SampleMeta *meta_out) noexcept {
  if (!valid() || !dst) return UMX_ERR_INVALID;
  ChannelBacking *b = backing_;
  const uint32_t pay_sz = b->contract.payload_size;
  const bool has_meta = (b->contract.enable_meta != 0u);

  if (b->has_slot_core) {
    zeroring::detail::SlotPubSubSubscriberCore sub;
    LoadSlotSub(&b->engine.slot_core, slot_next_seq_, slot_dropped_, &sub);

    auto sync_back = [&]() noexcept {
      SaveSlotSub(sub, &slot_next_seq_, &slot_dropped_);
    };

    for (;;) {
      if (!has_meta) {
        const bool ok = (consume_ == ConsumePolicy::kLatest)
                            ? sub.try_pop_latest_fixed_raw(dst, pay_sz)
                            : sub.try_pop_fixed_raw(dst, pay_sz);
        sync_back();
        if (!ok) return UMX_ERR_EMPTY;
        if (meta_out) {
          *meta_out = SampleMeta{};
          meta_out->payload_len = pay_sz;
        }
        return UMX_OK;
      }

      alignas(16) uint8_t stack_buf[256];
      uint8_t *heap_tmp = nullptr;
      uint8_t *wire_buf = stack_buf;
      if (b->fixed_wire_bytes > sizeof(stack_buf) || b->wire_align > 16u) {
        heap_tmp = static_cast<uint8_t *>(
            pal::AllocAligned(b->fixed_wire_bytes, b->wire_align));
        if (!heap_tmp) return UMX_ERR_NO_MEM;
        wire_buf = heap_tmp;
      }

      const bool ok =
          (consume_ == ConsumePolicy::kLatest)
              ? sub.try_pop_latest_fixed_raw(wire_buf, b->fixed_wire_bytes)
              : sub.try_pop_fixed_raw(wire_buf, b->fixed_wire_bytes);
      sync_back();
      if (!ok) {
        if (heap_tmp) pal::FreeAligned(heap_tmp);
        return UMX_ERR_EMPTY;
      }

      SampleMeta m{};
      ReadMetaHeader(wire_buf, pay_sz, &m);
      if (IsExpired(m)) {
        if (heap_tmp) pal::FreeAligned(heap_tmp);
        ++expired_count_;
        continue;
      }
      ::memcpy(dst, wire_buf + b->meta_stride, pay_sz);
      if (heap_tmp) pal::FreeAligned(heap_tmp);
      if (meta_out) *meta_out = m;
      return UMX_OK;
    }
  }

  // QueuePolicy::kReliable -> MpmcRingCore
  auto &c = b->engine.mpmc_core;
  MpmcReaderState *rs = mpmc_reader_;
  if (!rs) return UMX_ERR_INVALID;

  for (;;) {
    zeroring::detail::MpmcClaimedSpan span{};
    zeroring::detail::MpmcRingCore::PinSlot *pin =
        rs->is_subscriber
            ? c.claim_sub_batch_raw(rs->group, rs->primary_pin,
                                    rs->consume_policy, 1u, span)
            : c.claim_competing_batch_raw(rs->group, rs->primary_pin,
                                          rs->consume_policy, rs->is_strict, 1u,
                                          span);
    if (!pin) return UMX_ERR_EMPTY;

    const auto *base =
        static_cast<const uint8_t *>(c.payload_ptr(span.first_data_off));
    SampleMeta m{};
    if (has_meta) {
      ReadMetaHeader(base, pay_sz, &m);
      if (IsExpired(m)) {
        c.release_pin_batch(pin);
        ++expired_count_;
        continue;
      }
    } else {
      m.payload_len = pay_sz;
    }
    ::memcpy(dst, base + b->meta_stride, pay_sz);
    c.release_pin_batch(pin);
    if (meta_out) *meta_out = m;
    return UMX_OK;
  }
}

umx_err SubscriberBase::TakeFixed(void *dst, int64_t timeout_ns,
                                  SampleMeta *meta_out,
                                  const std::atomic<bool> *cancel) noexcept {
  if (!valid() || !dst) return UMX_ERR_INVALID;
  const bool infinite = (timeout_ns < 0);
  const uint64_t deadline =
      (timeout_ns > 0)
          ? (pal::MonotonicTimeNs() + static_cast<uint64_t>(timeout_ns))
          : 0u;
  for (;;) {
    const umx_err rc = TryTakeFixed(dst, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    if (timeout_ns == 0) return UMX_ERR_TIMEOUT;
    int64_t rem = -1;
    if (!infinite) {
      const uint64_t now = pal::MonotonicTimeNs();
      if (now >= deadline) return UMX_ERR_TIMEOUT;
      rem = static_cast<int64_t>(deadline - now);
    }
    const umx_err wrc = WaitForData(rem, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::TryTakeView(BytesView *out_view) noexcept {
  if (!valid() || !out_view) return UMX_ERR_INVALID;
  if (backing_->contract.channel_mode !=
      static_cast<uint8_t>(ChannelMode::kZeroCopy)) {
    return UMX_ERR_UNSUPPORTED;
  }
  out_view->Release();

  ChannelBacking *b = backing_;
  const bool has_meta = (b->contract.enable_meta != 0u);

  if (b->has_mpmc_core) {
    auto &c = b->engine.mpmc_core;
    MpmcReaderState *rs = mpmc_reader_;
    if (!rs) return UMX_ERR_INVALID;

    for (;;) {
      zeroring::detail::MpmcClaimedSpan span{};
      zeroring::detail::MpmcRingCore::PinSlot *pin =
          rs->is_subscriber
              ? c.claim_sub_batch_raw(rs->group, rs->primary_pin,
                                      rs->consume_policy, 1u, span)
              : c.claim_competing_batch_raw(rs->group, rs->primary_pin,
                                            rs->consume_policy, rs->is_strict,
                                            1u, span);
      if (!pin) return UMX_ERR_EMPTY;

      const auto *base =
          static_cast<const uint8_t *>(c.payload_ptr(span.first_data_off));
      const uint32_t wire_len = span.first_data_count;
      if (wire_len < b->meta_stride) {
        c.release_pin_batch(pin);
        return UMX_ERR_CORRUPTED;
      }
      const uint32_t user_len = wire_len - b->meta_stride;
      SampleMeta m{};
      if (has_meta) {
        ReadMetaHeader(base, user_len, &m);
        if (IsExpired(m)) {
          c.release_pin_batch(pin);
          ++expired_count_;
          continue;
        }
      } else {
        m.payload_len = user_len;
      }

      RetainBacking(b);
      out_view->backing_ = b;
      out_view->data_ = base + b->meta_stride;
      out_view->pin_slot_ = pin;
      out_view->owned_buf_ = nullptr;
      out_view->meta_ = m;
      out_view->size_ = user_len;
      out_view->valid_ = true;
      return UMX_OK;
    }
  }

  // QueuePolicy::kBestEffort -> SlotPubSubRingCore (multi-slot VarLen Seqlock)
  zeroring::detail::SlotPubSubSubscriberCore sub;
  LoadSlotSub(&b->engine.slot_core, slot_next_seq_, slot_dropped_, &sub);

  auto sync_back = [&]() noexcept {
    SaveSlotSub(sub, &slot_next_seq_, &slot_dropped_);
  };

  for (;;) {
    const zeroring::PubSubReadResult probe =
        (consume_ == ConsumePolicy::kLatest)
            ? sub.try_read_latest_var_raw(nullptr, 0u)
            : sub.try_read_var_raw(nullptr, 0u);
    if (!probe.truncated || probe.required == 0u) {
      sync_back();
      return UMX_ERR_EMPTY;
    }

    const size_t alloc_sz = probe.required;
    auto *owned =
        static_cast<uint8_t *>(pal::AllocAligned(alloc_sz, b->wire_align));
    if (!owned) {
      sync_back();
      return UMX_ERR_NO_MEM;
    }

    const zeroring::PubSubReadResult rd =
        (consume_ == ConsumePolicy::kLatest)
            ? sub.try_read_latest_var_raw(owned, alloc_sz)
            : sub.try_read_var_raw(owned, alloc_sz);
    if (rd.truncated) {
      pal::FreeAligned(owned);
      continue;
    }
    sync_back();
    if (rd.count == 0u) {
      pal::FreeAligned(owned);
      return UMX_ERR_EMPTY;
    }
    if (rd.count < b->meta_stride) {
      pal::FreeAligned(owned);
      return UMX_ERR_CORRUPTED;
    }

    const uint32_t user_len =
        static_cast<uint32_t>(rd.count) - b->meta_stride;
    SampleMeta m{};
    if (has_meta) {
      ReadMetaHeader(owned, user_len, &m);
      if (IsExpired(m)) {
        pal::FreeAligned(owned);
        ++expired_count_;
        continue;
      }
    } else {
      m.payload_len = user_len;
    }

    RetainBacking(b);
    out_view->backing_ = b;
    out_view->data_ = owned + b->meta_stride;
    out_view->pin_slot_ = nullptr;
    out_view->owned_buf_ = owned;
    out_view->meta_ = m;
    out_view->size_ = user_len;
    out_view->valid_ = true;
    return UMX_OK;
  }
}

umx_err SubscriberBase::TakeView(BytesView *out_view, int64_t timeout_ns,
                                 const std::atomic<bool> *cancel) noexcept {
  if (!valid() || !out_view) return UMX_ERR_INVALID;
  const bool infinite = (timeout_ns < 0);
  const uint64_t deadline =
      (timeout_ns > 0)
          ? (pal::MonotonicTimeNs() + static_cast<uint64_t>(timeout_ns))
          : 0u;
  for (;;) {
    const umx_err rc = TryTakeView(out_view);
    if (rc != UMX_ERR_EMPTY) return rc;
    if (timeout_ns == 0) return UMX_ERR_TIMEOUT;
    int64_t rem = -1;
    if (!infinite) {
      const uint64_t now = pal::MonotonicTimeNs();
      if (now >= deadline) return UMX_ERR_TIMEOUT;
      rem = static_cast<int64_t>(deadline - now);
    }
    const umx_err wrc = WaitForData(rem, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::TryTakeRaw(void *dst, uint32_t max_len,
                                   SampleMeta *meta_out) noexcept {
  if (!valid() || (max_len > 0u && !dst)) return UMX_ERR_INVALID;
  ChannelBacking *b = backing_;

  if (b->contract.channel_mode == static_cast<uint8_t>(ChannelMode::kInline)) {
    const uint32_t pay_sz = b->contract.payload_size;
    if (max_len < pay_sz) {
      if (!HasData()) return UMX_ERR_EMPTY;
      if (meta_out) {
        *meta_out = SampleMeta{};
        meta_out->payload_len = pay_sz;
      }
      return UMX_ERR_NO_MEM;
    }
    return TryTakeFixed(dst, meta_out);
  }

  // ChannelMode::kZeroCopy
  if (b->has_slot_core && b->contract.enable_meta == 0u) {
    zeroring::detail::SlotPubSubSubscriberCore sub;
    LoadSlotSub(&b->engine.slot_core, slot_next_seq_, slot_dropped_, &sub);

    const zeroring::PubSubReadResult rd =
        (consume_ == ConsumePolicy::kLatest)
            ? sub.try_read_latest_var_raw(dst, max_len)
            : sub.try_read_var_raw(dst, max_len);
    SaveSlotSub(sub, &slot_next_seq_, &slot_dropped_);

    if (rd.truncated) {
      if (meta_out) {
        *meta_out = SampleMeta{};
        meta_out->payload_len = static_cast<uint32_t>(rd.required);
      }
      return UMX_ERR_NO_MEM;
    }
    if (rd.count == 0u) return UMX_ERR_EMPTY;
    if (meta_out) {
      *meta_out = SampleMeta{};
      meta_out->payload_len = static_cast<uint32_t>(rd.count);
    }
    return UMX_OK;
  }

  BytesView view;
  const umx_err rc = TryTakeView(&view);
  if (rc != UMX_OK) return rc;
  if (meta_out) *meta_out = view.meta();
  if (view.size() > max_len) {
    return UMX_ERR_NO_MEM;
  }
  if (view.size() > 0u) {
    ::memcpy(dst, view.bytes(), view.size());
  }
  return UMX_OK;
}

umx_err SubscriberBase::TakeRaw(void *dst, uint32_t max_len, int64_t timeout_ns,
                                SampleMeta *meta_out,
                                const std::atomic<bool> *cancel) noexcept {
  if (!valid()) return err_ != UMX_OK ? err_ : UMX_ERR_INVALID;
  const bool infinite = (timeout_ns < 0);
  const uint64_t deadline =
      (timeout_ns > 0)
          ? (pal::MonotonicTimeNs() + static_cast<uint64_t>(timeout_ns))
          : 0u;
  for (;;) {
    const umx_err rc = TryTakeRaw(dst, max_len, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    if (timeout_ns == 0) return UMX_ERR_TIMEOUT;
    int64_t rem = -1;
    if (!infinite) {
      const uint64_t now = pal::MonotonicTimeNs();
      if (now >= deadline) return UMX_ERR_TIMEOUT;
      rem = static_cast<int64_t>(deadline - now);
    }
    const umx_err wrc = WaitForData(rem, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

uint64_t SubscriberBase::dropped_count() const noexcept {
  if (!valid()) return 0u;
  if (backing_->has_slot_core) {
    return slot_dropped_;
  }
  if (mpmc_reader_ && mpmc_reader_->group) {
    return mpmc_reader_->group->dropped_frames.load(std::memory_order_acquire);
  }
  return 0u;
}

uint32_t SubscriberBase::group_id() const noexcept {
  if (!valid() || !mpmc_reader_) return 0u;
  return mpmc_reader_->group_id;
}

bool SubscriberBase::is_strict() const noexcept {
  return valid() && mpmc_reader_ && mpmc_reader_->is_strict;
}

}  // namespace detail

// ============================================================================
// BytesView
// ============================================================================

BytesView::BytesView(BytesView &&other) noexcept
    : backing_(other.backing_),
      data_(other.data_),
      pin_slot_(other.pin_slot_),
      owned_buf_(other.owned_buf_),
      meta_(other.meta_),
      size_(other.size_),
      valid_(other.valid_) {
  other.backing_ = nullptr;
  other.data_ = nullptr;
  other.pin_slot_ = nullptr;
  other.owned_buf_ = nullptr;
  other.meta_ = SampleMeta{};
  other.size_ = 0u;
  other.valid_ = false;
}

BytesView &BytesView::operator=(BytesView &&other) noexcept {
  if (this != &other) {
    Release();
    backing_ = other.backing_;
    data_ = other.data_;
    pin_slot_ = other.pin_slot_;
    owned_buf_ = other.owned_buf_;
    meta_ = other.meta_;
    size_ = other.size_;
    valid_ = other.valid_;
    other.backing_ = nullptr;
    other.data_ = nullptr;
    other.pin_slot_ = nullptr;
    other.owned_buf_ = nullptr;
    other.meta_ = SampleMeta{};
    other.size_ = 0u;
    other.valid_ = false;
  }
  return *this;
}

void BytesView::Release() noexcept {
  if (pin_slot_ && backing_ && backing_->has_mpmc_core) {
    backing_->engine.mpmc_core.release_pin_batch(
        static_cast<zeroring::detail::MpmcRingCore::PinSlot *>(pin_slot_));
  }
  pin_slot_ = nullptr;
  if (owned_buf_) {
    pal::FreeAligned(owned_buf_);
    owned_buf_ = nullptr;
  }
  if (backing_) {
    detail::ReleaseBacking(backing_);
    backing_ = nullptr;
  }
  data_ = nullptr;
  size_ = 0u;
  meta_ = SampleMeta{};
  valid_ = false;
}

// ============================================================================
// Node
// ============================================================================

struct Node::PinnedListNode {
  detail::ChannelBacking *backing{nullptr};
  PinnedListNode *next{nullptr};
};

Node::Node(const NodeOptions &opts) noexcept
    : source_id_(opts.source_id), shm_file_mode_(opts.shm_file_mode) {
  const char *dom = opts.domain;
  if (!dom || dom[0] == '\0') {
    dom = "default";
  }
  if (!ValidateDomainName(dom)) {
    err_ = UMX_ERR_INVALID;
    return;
  }
  const size_t dlen = ::strlen(dom);
  ::memcpy(domain_, dom, dlen + 1u);
  err_ = UMX_OK;
}

Node::~Node() noexcept {
  PinnedListNode *cur = nullptr;
  {
    pal::LockGuard<pal::Mutex> lk(detail::g_proc_reg.Mu());
    cur = pinned_head_;
    pinned_head_ = nullptr;
  }
  while (cur != nullptr) {
    PinnedListNode *nxt = cur->next;
    detail::ReleaseBacking(cur->backing);
    pal::Delete(cur);
    cur = nxt;
  }
}

Node::Node(Node &&other) noexcept
    : source_id_(other.source_id_),
      shm_file_mode_(other.shm_file_mode_),
      pinned_head_(other.pinned_head_),
      err_(other.err_) {
  ::memcpy(domain_, other.domain_, sizeof(domain_));
  other.pinned_head_ = nullptr;
  other.err_ = UMX_ERR_INVALID;
}

Node &Node::operator=(Node &&other) noexcept {
  if (this != &other) {
    PinnedListNode *cur = nullptr;
    {
      pal::LockGuard<pal::Mutex> lk(detail::g_proc_reg.Mu());
      cur = pinned_head_;
      pinned_head_ = other.pinned_head_;
      other.pinned_head_ = nullptr;
    }
    while (cur != nullptr) {
      PinnedListNode *nxt = cur->next;
      detail::ReleaseBacking(cur->backing);
      pal::Delete(cur);
      cur = nxt;
    }
    ::memcpy(domain_, other.domain_, sizeof(domain_));
    source_id_ = other.source_id_;
    shm_file_mode_ = other.shm_file_mode_;
    err_ = other.err_;
    other.err_ = UMX_ERR_INVALID;
  }
  return *this;
}

void Node::TrackPinnedBacking(detail::ChannelBacking *b) noexcept {
  if (!b) return;
  for (PinnedListNode *cur = pinned_head_; cur != nullptr; cur = cur->next) {
    if (cur->backing == b) return;
  }
  auto *node = pal::New<PinnedListNode>();
  if (!node) return;
  detail::RetainBacking(b);
  node->backing = b;
  node->next = pinned_head_;
  pinned_head_ = node;
}

size_t Node::RequiredStaticBytes(const RawChannelConfig &cfg) noexcept {
  ComputedGeometry g{};
  if (!ComputeChannelGeometry(cfg, &g)) return 0u;
  if (g.resolved_policy == QueuePolicy::kBestEffort) {
    const size_t align_slack =
        g.slot_layout.data_align > 64u ? g.slot_layout.data_align : 64u;
    return g.slot_layout.total_bytes + align_slack;
  }
  const size_t align_slack =
      g.mpmc_frame_align > 64u ? g.mpmc_frame_align : 64u;
  const size_t pool_bytes =
      kStaticMpmcReaderPoolCount * sizeof(detail::MpmcReaderState) +
      alignof(detail::MpmcReaderState);
  return static_cast<size_t>(g.mpmc_cap_bytes) + align_slack + pool_bytes;
}

size_t Node::RequiredStaticBytes(uint32_t payload_size, uint32_t payload_align,
                                 const TopicQos &qos) noexcept {
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kInline;
  cfg.payload_size = payload_size;
  cfg.payload_align = payload_align;
  cfg.queue_depth = qos.queue_depth;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;
  return RequiredStaticBytes(cfg);
}

size_t Node::RequiredStaticBytes(const BytesTopicQos &qos) noexcept {
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kZeroCopy;
  cfg.payload_size = qos.max_payload_size;
  cfg.payload_align = qos.payload_align;
  cfg.queue_depth = qos.queue_depth;
  cfg.arena_bytes = qos.arena_bytes;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;
  return RequiredStaticBytes(cfg);
}

umx_err Node::OpenOrCreateBacking(const char *path, const RawChannelConfig &cfg,
                                  detail::ChannelBacking **out) noexcept {
  *out = nullptr;
  if (!valid()) return err_;
  if (!ValidateTopicName(path)) return UMX_ERR_INVALID;

  ComputedGeometry g{};
  if (!ComputeChannelGeometry(cfg, &g)) return UMX_ERR_INVALID;

  pal::LockGuard<pal::Mutex> lk(detail::g_proc_reg.Mu());
  detail::ChannelBacking *existing =
      detail::g_proc_reg.FindLocked(domain_, path);
  if (existing) {
    const umx_err vrc = existing->VerifyMatch(cfg, g);
    if (vrc != UMX_OK) return vrc;
    detail::RetainBacking(existing);
    *out = existing;
    return UMX_OK;
  }

  auto *b = pal::New<detail::ChannelBacking>();
  if (!b) return UMX_ERR_NO_MEM;
  const umx_err irc = b->Init(cfg, g, /*static_buf=*/nullptr, 0u);
  if (irc != UMX_OK) {
    pal::Delete(b);
    return irc;
  }
  ::memcpy(b->domain, domain_, sizeof(b->domain));
  const size_t plen = ::strlen(path);
  ::memcpy(b->topic, path, plen + 1u);
  detail::g_proc_reg.InsertLocked(b);
  *out = b;
  TrackPinnedBacking(b);
  return UMX_OK;
}

umx_err Node::OpenExistingBacking(const char *path,
                                  detail::ChannelBacking **out) noexcept {
  *out = nullptr;
  if (!valid()) return err_;
  if (!ValidateTopicName(path)) return UMX_ERR_INVALID;

  pal::LockGuard<pal::Mutex> lk(detail::g_proc_reg.Mu());
  detail::ChannelBacking *existing =
      detail::g_proc_reg.FindLocked(domain_, path);
  if (existing) {
    detail::RetainBacking(existing);
    *out = existing;
    return UMX_OK;
  }
  return UMX_ERR_NOT_FOUND;
}

detail::PublisherBase Node::AdvertiseTypedRaw(const char *path,
                                              size_t payload_size,
                                              size_t payload_align,
                                              const TopicQos &qos,
                                              uint32_t type_hash) noexcept {
  if (!valid()) return detail::PublisherBase(err_);
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kInline;
  cfg.type_hash = type_hash;
  cfg.payload_size = static_cast<uint32_t>(payload_size);
  cfg.payload_align = static_cast<uint32_t>(payload_align);
  cfg.queue_depth = qos.queue_depth;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;

  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenOrCreateBacking(path, cfg, &backing);
  if (rc != UMX_OK) return detail::PublisherBase(rc);

  detail::PublisherBase pub;
  const umx_err brc = pub.Bind(backing, source_id_);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return detail::PublisherBase(brc);
  }
  return pub;
}

detail::SubscriberBase Node::SubscribeTypedRaw(
    const char *path, size_t payload_size, size_t payload_align,
    const TopicQos &qos, uint32_t type_hash,
    const SubscribeOptions &opts) noexcept {
  if (!valid()) return detail::SubscriberBase(err_);
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kInline;
  cfg.type_hash = type_hash;
  cfg.payload_size = static_cast<uint32_t>(payload_size);
  cfg.payload_align = static_cast<uint32_t>(payload_align);
  cfg.queue_depth = qos.queue_depth;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;

  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenOrCreateBacking(path, cfg, &backing);
  if (rc != UMX_OK) return detail::SubscriberBase(rc);

  detail::SubscriberBase sub;
  const umx_err brc = sub.Bind(backing, opts);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return detail::SubscriberBase(brc);
  }
  return sub;
}

BytesPublisher Node::AdvertiseBytes(const char *path, BytesTopicQos qos,
                                    uint32_t type_hash) noexcept {
  if (!valid()) return BytesPublisher(err_);
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kZeroCopy;
  cfg.type_hash = type_hash;
  cfg.payload_size = qos.max_payload_size;
  cfg.payload_align = qos.payload_align;
  cfg.queue_depth = qos.queue_depth;
  cfg.arena_bytes = qos.arena_bytes;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;

  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenOrCreateBacking(path, cfg, &backing);
  if (rc != UMX_OK) return BytesPublisher(rc);

  detail::PublisherBase pub;
  const umx_err brc = pub.Bind(backing, source_id_);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return BytesPublisher(brc);
  }
  return BytesPublisher(static_cast<detail::PublisherBase &&>(pub));
}

BytesSubscriber Node::SubscribeBytes(const char *path, BytesTopicQos qos,
                                     uint32_t type_hash,
                                     const SubscribeOptions &opts) noexcept {
  if (!valid()) return BytesSubscriber(err_);
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kZeroCopy;
  cfg.type_hash = type_hash;
  cfg.payload_size = qos.max_payload_size;
  cfg.payload_align = qos.payload_align;
  cfg.queue_depth = qos.queue_depth;
  cfg.arena_bytes = qos.arena_bytes;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;

  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenOrCreateBacking(path, cfg, &backing);
  if (rc != UMX_OK) return BytesSubscriber(rc);

  detail::SubscriberBase sub;
  const umx_err brc = sub.Bind(backing, opts);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return BytesSubscriber(brc);
  }
  return BytesSubscriber(static_cast<detail::SubscriberBase &&>(sub));
}

RawPublisher Node::AdvertiseRaw(const char *path) noexcept {
  if (!valid()) return RawPublisher(err_);
  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenExistingBacking(path, &backing);
  if (rc != UMX_OK) return RawPublisher(rc);

  detail::PublisherBase pub;
  const umx_err brc = pub.Bind(backing, source_id_);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return RawPublisher(brc);
  }
  return RawPublisher(static_cast<detail::PublisherBase &&>(pub));
}

RawPublisher Node::AdvertiseRaw(const char *path,
                                const RawChannelConfig &cfg) noexcept {
  if (!valid()) return RawPublisher(err_);
  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenOrCreateBacking(path, cfg, &backing);
  if (rc != UMX_OK) return RawPublisher(rc);

  detail::PublisherBase pub;
  const umx_err brc = pub.Bind(backing, source_id_);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return RawPublisher(brc);
  }
  return RawPublisher(static_cast<detail::PublisherBase &&>(pub));
}

RawSubscriber Node::SubscribeRaw(const char *path,
                                 const SubscribeOptions &opts) noexcept {
  if (!valid()) return RawSubscriber(err_);
  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenExistingBacking(path, &backing);
  if (rc != UMX_OK) return RawSubscriber(rc);

  detail::SubscriberBase sub;
  const umx_err brc = sub.Bind(backing, opts);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return RawSubscriber(brc);
  }
  return RawSubscriber(static_cast<detail::SubscriberBase &&>(sub));
}

RawSubscriber Node::SubscribeRaw(const char *path, const RawChannelConfig &cfg,
                                 const SubscribeOptions &opts) noexcept {
  if (!valid()) return RawSubscriber(err_);
  detail::ChannelBacking *backing = nullptr;
  const umx_err rc = OpenOrCreateBacking(path, cfg, &backing);
  if (rc != UMX_OK) return RawSubscriber(rc);

  detail::SubscriberBase sub;
  const umx_err brc = sub.Bind(backing, opts);
  if (brc != UMX_OK) {
    detail::ReleaseBacking(backing);
    return RawSubscriber(brc);
  }
  return RawSubscriber(static_cast<detail::SubscriberBase &&>(sub));
}

umx_err Node::RegisterStaticRaw(const char *path, void *buffer, size_t size,
                                const RawChannelConfig &cfg) noexcept {
  if (!valid()) return err_;
  if (!ValidateTopicName(path) || !buffer || size == 0u) {
    return UMX_ERR_INVALID;
  }

  ComputedGeometry g{};
  if (!ComputeChannelGeometry(cfg, &g)) return UMX_ERR_INVALID;

  pal::LockGuard<pal::Mutex> lk(detail::g_proc_reg.Mu());
  if (detail::g_proc_reg.FindLocked(domain_, path) != nullptr) {
    return UMX_ERR_EXIST;
  }

  auto *b = pal::New<detail::ChannelBacking>();
  if (!b) return UMX_ERR_NO_MEM;
  const umx_err irc = b->Init(cfg, g, buffer, size);
  if (irc != UMX_OK) {
    pal::Delete(b);
    return irc;
  }

  ::memcpy(b->domain, domain_, sizeof(b->domain));
  const size_t plen = ::strlen(path);
  ::memcpy(b->topic, path, plen + 1u);
  detail::g_proc_reg.InsertLocked(b);

  auto *pnode = pal::New<PinnedListNode>();
  if (!pnode) {
    detail::g_proc_reg.UnlinkLocked(b);
    pal::Delete(b);
    return UMX_ERR_NO_MEM;
  }
  pnode->backing = b;
  pnode->next = pinned_head_;
  pinned_head_ = pnode;
  return UMX_OK;
}

umx_err Node::RegisterStaticTypedRaw(const char *path, void *buffer,
                                     size_t size, size_t payload_size,
                                     size_t payload_align, const TopicQos &qos,
                                     uint32_t type_hash) noexcept {
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kInline;
  cfg.type_hash = type_hash;
  cfg.payload_size = static_cast<uint32_t>(payload_size);
  cfg.payload_align = static_cast<uint32_t>(payload_align);
  cfg.queue_depth = qos.queue_depth;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;
  return RegisterStaticRaw(path, buffer, size, cfg);
}

umx_err Node::RegisterStaticBytes(const char *path, void *buffer, size_t size,
                                  const BytesTopicQos &qos,
                                  uint32_t type_hash) noexcept {
  RawChannelConfig cfg{};
  cfg.mode = ChannelMode::kZeroCopy;
  cfg.type_hash = type_hash;
  cfg.payload_size = qos.max_payload_size;
  cfg.payload_align = qos.payload_align;
  cfg.queue_depth = qos.queue_depth;
  cfg.arena_bytes = qos.arena_bytes;
  cfg.policy = qos.policy;
  cfg.overflow = qos.overflow;
  cfg.durability = qos.durability;
  cfg.scope = qos.scope;
  cfg.encoding = qos.encoding;
  cfg.retention = qos.retention;
  cfg.enable_meta = qos.enable_meta;
  return RegisterStaticRaw(path, buffer, size, cfg);
}

umx_err Node::ListTopics(const char *prefix, TopicListCallback cb,
                         void *ctx) const noexcept {
  if (!valid() || !cb) return UMX_ERR_INVALID;

  TopicInfo sbo_snap[4];
  TopicInfo *snap = sbo_snap;
  TopicInfo *heap_snap = nullptr;
  size_t snap_count = 0u;

  {
    pal::LockGuard<pal::Mutex> lk(detail::g_proc_reg.Mu());
    size_t matches = 0u;
    for (detail::ChannelBacking *cur = detail::g_proc_reg.head; cur != nullptr;
         cur = cur->next) {
      if (::strcmp(cur->domain, domain_) == 0 &&
          MatchesTopicPrefix(cur->topic, prefix)) {
        ++matches;
      }
    }
    if (matches > 4u) {
      heap_snap = static_cast<TopicInfo *>(
          pal::AllocAligned(matches * sizeof(TopicInfo), alignof(TopicInfo)));
      if (!heap_snap) return UMX_ERR_NO_MEM;
      snap = heap_snap;
    }
    if (matches > 0u) {
      for (detail::ChannelBacking *cur = detail::g_proc_reg.head;
           cur != nullptr && snap_count < matches; cur = cur->next) {
        if (::strcmp(cur->domain, domain_) == 0 &&
            MatchesTopicPrefix(cur->topic, prefix)) {
          FillTopicInfoFromHeaders(cur->topic, &cur->contract, &cur->hot,
                                   cur->is_shm, &snap[snap_count++]);
        }
      }
    }
  }

  for (size_t i = 0u; i < snap_count; ++i) {
    if (!cb(&snap[i], ctx)) {
      break;
    }
  }

  if (heap_snap) {
    pal::FreeAligned(heap_snap);
  }
  return UMX_OK;
}

umx_err Node::UnlinkTopic(const char *path) const noexcept {
  if (!valid()) return err_;
  (void)path;
  return UMX_ERR_UNSUPPORTED;
}

}  // namespace umx
