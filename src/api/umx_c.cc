/**
 * @file umx_c.cc
 * Unified C11 ABI implementation delegating to UMX C++17 Node,
 * PublisherBase, SubscriberBase, BytesPublisher/Subscriber, and RawSubscriber.
 */

#include <umx/umx_c.h>

#include <string.h>

#include <atomic>
#include <new>

#include <umx/node.h>
#include <umx/topic.h>
#include <umx/type_traits.h>
#include <umx_pal/pal.h>

struct umx_node_s {
  umx::Node owned_storage{};
  umx::Node *impl_ptr{nullptr};
  bool owned{true};

  umx_node_s() noexcept = default;
  explicit umx_node_s(const umx::NodeOptions &opts) noexcept
      : owned_storage(opts), impl_ptr(&owned_storage), owned(true) {}
};

struct umx_topic_pub_s {
  umx::detail::PublisherBase impl{};
};

struct umx_topic_sub_s {
  umx::detail::SubscriberBase impl{};
};

struct umx_bytes_pub_s {
  umx::BytesPublisher impl{};
  explicit umx_bytes_pub_s(umx::BytesPublisher &&p) noexcept
      : impl(static_cast<umx::BytesPublisher &&>(p)) {}
};

struct umx_bytes_loan_s {
  umx::BytesLoan impl{};
  explicit umx_bytes_loan_s(umx::BytesLoan &&l) noexcept
      : impl(static_cast<umx::BytesLoan &&>(l)) {}
};

struct umx_bytes_sub_s {
  umx::BytesSubscriber impl{};
  explicit umx_bytes_sub_s(umx::BytesSubscriber &&s) noexcept
      : impl(static_cast<umx::BytesSubscriber &&>(s)) {}
};

struct umx_raw_sub_s {
  umx::RawSubscriber impl{};
  explicit umx_raw_sub_s(umx::RawSubscriber &&s) noexcept
      : impl(static_cast<umx::RawSubscriber &&>(s)) {}
};

struct umx_sample_view_s {
  umx::BytesView impl{};
  explicit umx_sample_view_s(umx::BytesView &&v) noexcept
      : impl(static_cast<umx::BytesView &&>(v)) {}
};

struct umx_waker_handle_s {
  umx::WakerRegistration reg{};
};

namespace {

struct DefaultCNodeStorage {
  std::atomic<uint32_t> init_state{0u};
  alignas(umx_node_s) uint8_t raw[sizeof(umx_node_s)]{};
};

DefaultCNodeStorage g_default_c_node;

umx::Node *ResolveNode(umx_node_t *node) noexcept {
  if (!node) return &umx::DefaultNode();
  return node->impl_ptr;
}

const umx::Node *ResolveConstNode(const umx_node_t *node) noexcept {
  if (!node) return &umx::DefaultNode();
  return node->impl_ptr;
}

void ToCppDispatcherOpts(const umx_dispatcher_options_t &src,
                         umx::DispatcherOptions *dst) noexcept {
  dst->stack_bytes = src.stack_bytes;
  dst->stack_buf = src.stack_buf;
  dst->priority =
      src.has_priority ? src.priority : UMX_DISPATCHER_PRIORITY_DEFAULT;
  dst->name = src.name;
}

umx::SubscribeOptions MakeSubOptions(const umx_sub_options_t *opts) noexcept {
  umx::SubscribeOptions out{};
  if (!opts) return out;
  out.backpressure = opts->backpressure;
  out.history = static_cast<umx::History>(opts->history);
  return out;
}

void CopyMetaToC(const umx::SampleMeta &src,
                 umx_sample_meta_t *dst) noexcept {
  if (!dst) return;
  dst->payload_len = src.payload_len;
}

void CopyTopicInfoToC(const umx::TopicInfo &src,
                      umx_topic_info_t *dst) noexcept {
  if (!dst) return;
  dst->topic = src.topic;
  dst->type_hash = src.type_hash;
  dst->payload_size = src.payload_size;
  dst->payload_align = src.payload_align;
  dst->queue_depth = src.queue_depth;
  dst->payload_kind = static_cast<umx_payload_kind_t>(src.payload_kind);
  dst->encoding = static_cast<umx_encoding_t>(src.encoding);
  dst->flags = src.flags;
  dst->active_pubs = src.active_pubs;
  dst->active_subs = src.active_subs;
}

struct TopicListBridgeCtx {
  umx_topic_list_cb cb;
  void *ctx;
};

bool TopicListBridge(const umx::TopicInfo *info, void *raw) noexcept {
  auto *b = static_cast<TopicListBridgeCtx *>(raw);
  if (!b || !b->cb || !info) return false;
  umx_topic_info_t cinfo{};
  CopyTopicInfoToC(*info, &cinfo);
  return b->cb(&cinfo, b->ctx);
}

const struct umx_engine_ops_s *SelectCAbiFixedEngineOps(
    uint32_t payload_size, uint32_t payload_align, uint32_t depth,
    uint32_t flags) noexcept {
  if (depth == 1u && flags == 0u) {
    return (payload_size <= 4u && payload_align <= 4u)
               ? &umx_engine_snap_u32_ops
               : &umx_engine_snap_pod_ops;
  }
  return (flags == 0u) ? &umx_engine_slot_fixed_ops
                       : &umx_engine_mpmc_ring_ops;
}

umx_err BuildRawCfgFromMeta(const umx_topic_meta_t *meta,
                            umx::detail::RawChannelConfig *out_cfg) noexcept {
  if (!meta || !meta->name || !out_cfg) return UMX_ERR_INVALID;
  if (meta->payload_kind == UMX_PAYLOAD_BYTES) return UMX_ERR_MODE_MISMATCH;
  if (meta->payload_kind != UMX_PAYLOAD_FIXED) return UMX_ERR_UNSUPPORTED;

  umx::detail::RawChannelConfig cfg{};
  cfg.payload_kind = umx::PayloadKind::kFixed;
  cfg.encoding = umx::Encoding::kRawPod;
  cfg.payload_size = meta->payload_size;
  cfg.payload_align = meta->payload_align != 0u ? meta->payload_align : 1u;
  cfg.depth = meta->depth;
  cfg.type_hash = meta->type_hash;
  cfg.flags = static_cast<uint32_t>(meta->flags) &
              umx::detail::kPublicTopicFlagMask;
  cfg.static_meta =
      ((meta->flags & umx::detail::kTopicMetaStaticFlag) != 0u) ? meta
                                                                : nullptr;
  cfg.object_ops = nullptr;
  cfg.init_fn = meta->init_fn;
  cfg.engine_ops = SelectCAbiFixedEngineOps(
      cfg.payload_size, cfg.payload_align, cfg.depth, cfg.flags);
  *out_cfg = cfg;
  return UMX_OK;
}

umx_err BuildRawCfgDynamic(uint32_t payload_size, uint32_t payload_align,
                           uint32_t depth, uint32_t flags, uint32_t type_hash,
                           umx::detail::RawChannelConfig *out_cfg) noexcept {
  if (!out_cfg) return UMX_ERR_INVALID;
  umx::detail::RawChannelConfig cfg{};
  cfg.payload_kind = umx::PayloadKind::kFixed;
  cfg.encoding = umx::Encoding::kRawPod;
  cfg.payload_size = payload_size;
  cfg.payload_align = payload_align != 0u ? payload_align : 1u;
  cfg.depth = depth;
  cfg.type_hash = type_hash;
  cfg.flags = flags;
  cfg.static_meta = nullptr;
  cfg.object_ops = nullptr;
  cfg.init_fn = nullptr;
  cfg.engine_ops = SelectCAbiFixedEngineOps(
      cfg.payload_size, cfg.payload_align, cfg.depth, cfg.flags);
  *out_cfg = cfg;
  return UMX_OK;
}

umx_err OpenTopicPubHelper(umx_node_t *node, const char *path,
                           const umx::detail::RawChannelConfig &cfg,
                           umx_topic_pub_t **out_pub) noexcept {
  umx::Node *n = ResolveNode(node);
  if (!n || !path || !out_pub) return UMX_ERR_INVALID;
  *out_pub = nullptr;
  auto *handle = umx::pal::New<umx_topic_pub_s>();
  if (!handle) return UMX_ERR_NO_MEM;
  const umx_err rc =
      umx::detail::NodeAccess::OpenPublisher(*n, path, cfg, &handle->impl);
  if (rc != UMX_OK) {
    umx::pal::Delete(handle);
    return rc;
  }
  *out_pub = handle;
  return UMX_OK;
}

umx_err OpenTopicSubHelper(umx_node_t *node, const char *path,
                           const umx::detail::RawChannelConfig &cfg,
                           const umx_sub_options_t *opts,
                           umx_topic_sub_t **out_sub) noexcept {
  umx::Node *n = ResolveNode(node);
  if (!n || !path || !out_sub) return UMX_ERR_INVALID;
  *out_sub = nullptr;
  auto *handle = umx::pal::New<umx_topic_sub_s>();
  if (!handle) return UMX_ERR_NO_MEM;
  const umx_err rc = umx::detail::NodeAccess::OpenSubscriber(
      *n, path, cfg, MakeSubOptions(opts), &handle->impl);
  if (rc != UMX_OK) {
    umx::pal::Delete(handle);
    return rc;
  }
  *out_sub = handle;
  return UMX_OK;
}

umx_err FinishFixedRecv(umx_err rc, const umx::SampleMeta &m,
                        umx_sample_meta_t *meta_out) noexcept {
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

umx_err WrapBytesPub(umx::Node *n, const umx::BytesTopic &bt,
                     umx_bytes_pub_t **out_pub) noexcept {
  umx::BytesPublisher p = n->Advertise(bt);
  if (!p) return p.error();
  auto *handle =
      umx::pal::New<umx_bytes_pub_s>(static_cast<umx::BytesPublisher &&>(p));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_pub = handle;
  return UMX_OK;
}

umx_err WrapBytesSub(umx::Node *n, const umx::BytesTopic &bt,
                     const umx_sub_options_t *opts,
                     umx_bytes_sub_t **out_sub) noexcept {
  umx::BytesSubscriber s = n->Subscribe(bt, MakeSubOptions(opts));
  if (!s) return s.error();
  auto *handle =
      umx::pal::New<umx_bytes_sub_s>(static_cast<umx::BytesSubscriber &&>(s));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_sub = handle;
  return UMX_OK;
}

umx_err WrapBytesView(umx_err rc, umx::BytesView &&view,
                      umx_sample_view_t **out_view) noexcept {
  if (rc != UMX_OK) return rc;
  auto *handle =
      umx::pal::New<umx_sample_view_s>(static_cast<umx::BytesView &&>(view));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_view = handle;
  return UMX_OK;
}

umx_err AttachSubBaseWaker(const umx::detail::SubscriberBase *sub,
                           const umx_waker_t *waker,
                           umx_waker_handle_t **out_handle) noexcept {
  if (!sub || !waker || !out_handle) return UMX_ERR_INVALID;
  *out_handle = nullptr;
  auto *h = umx::pal::New<umx_waker_handle_s>();
  if (!h) return UMX_ERR_NO_MEM;
  const umx_err rc =
      umx::detail::NodeAccess::RegisterWaker(h->reg, *sub, *waker);
  if (rc != UMX_OK) {
    umx::pal::Delete(h);
    return rc;
  }
  *out_handle = h;
  return UMX_OK;
}

}  // namespace

extern "C" {

// ============================================================================
// TypeHash
// ============================================================================

uint32_t umx_type_hash(const char *type_name, uint32_t size, uint32_t align,
                       uint32_t schema_version) {
  uint32_t h = 2166136261u;
  h = umx::detail::Fnv1aMixU32(h, size);
  h = umx::detail::Fnv1aMixU32(h, align);
  h = umx::detail::Fnv1aMixU32(h, schema_version);
  if (type_name && type_name[0] != '\0') {
    h = umx::detail::Fnv1aMixCStr(h, type_name);
  }
  return h == 0u ? 1u : h;
}

// ============================================================================
// Defaults
// ============================================================================

void umx_dispatcher_options_default(umx_dispatcher_options_t *opts) {
  if (!opts) return;
  ::memset(opts, 0, sizeof(*opts));
  opts->stack_bytes = 0u;
  opts->stack_buf = nullptr;
  opts->priority = UMX_DISPATCHER_PRIORITY_DEFAULT;
  opts->has_priority = true;
  opts->name = nullptr;
}

void umx_node_options_default(umx_node_options_t *opts) {
  if (!opts) return;
  ::memset(opts, 0, sizeof(*opts));
  opts->dispatcher_mode = UMX_DISPATCHER_LAZY;
  umx_dispatcher_options_default(&opts->dispatcher);
}

void umx_sub_options_default(umx_sub_options_t *opts) {
  if (!opts) return;
  ::memset(opts, 0, sizeof(*opts));
  opts->backpressure = false;
  opts->history = UMX_HISTORY_DEFAULT;
}

// ============================================================================
// Node & Dispatcher Control
// ============================================================================

umx_node_t *umx_node_default(void) {
  if (UMX_LIKELY(
          g_default_c_node.init_state.load(std::memory_order_acquire) == 2u)) {
    return reinterpret_cast<umx_node_s *>(g_default_c_node.raw);
  }
  uint32_t expected = 0u;
  if (g_default_c_node.init_state.compare_exchange_strong(
          expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
    auto *w = ::new (static_cast<void *>(g_default_c_node.raw)) umx_node_s();
    w->owned = false;
    w->impl_ptr = &umx::DefaultNode();
    g_default_c_node.init_state.store(2u, std::memory_order_release);
    return w;
  }
  while (g_default_c_node.init_state.load(std::memory_order_acquire) == 1u) {
    umx::pal::PauseOrYield();
  }
  return reinterpret_cast<umx_node_s *>(g_default_c_node.raw);
}

umx_err umx_node_create(const umx_node_options_t *opts, umx_node_t **out_node) {
  if (!out_node) return UMX_ERR_INVALID;
  *out_node = nullptr;

  umx::NodeOptions cpp_opts{};
  if (opts) {
    cpp_opts.domain = opts->domain;
    cpp_opts.dispatcher_mode =
        static_cast<umx::DispatcherMode>(opts->dispatcher_mode);
    ToCppDispatcherOpts(opts->dispatcher, &cpp_opts.dispatcher);
  }

  auto *n = umx::pal::New<umx_node_s>(cpp_opts);
  if (!n) return UMX_ERR_NO_MEM;
  if (!n->impl_ptr || !n->impl_ptr->valid()) {
    const umx_err err = n->impl_ptr ? n->impl_ptr->error() : UMX_ERR_NO_MEM;
    umx::pal::Delete(n);
    return err;
  }
  *out_node = n;
  return UMX_OK;
}

void umx_node_destroy(umx_node_t *node) {
  if (node && node->owned) {
    umx::pal::Delete(node);
  }
}

const char *umx_node_domain(const umx_node_t *node) {
  const umx::Node *n = ResolveConstNode(node);
  return n ? n->domain() : "";
}

umx_err umx_node_list_topics(const umx_node_t *node, const char *prefix,
                             umx_topic_list_cb cb, void *ctx) {
  const umx::Node *n = ResolveConstNode(node);
  if (!n || !cb) return UMX_ERR_INVALID;
  TopicListBridgeCtx bridge{cb, ctx};
  return n->ListTopics(prefix, &TopicListBridge, &bridge);
}

umx_err umx_node_start_dispatcher(umx_node_t *node,
                                  const umx_dispatcher_options_t *opts) {
  umx::Node *n = ResolveNode(node);
  if (!n) return UMX_ERR_INVALID;
  if (!opts) {
    return n->StartDispatcher();
  }
  umx::DispatcherOptions cpp_opts{};
  ToCppDispatcherOpts(*opts, &cpp_opts);
  return n->StartDispatcher(cpp_opts);
}

void umx_node_stop_dispatcher(umx_node_t *node) {
  umx::Node *n = ResolveNode(node);
  if (n) {
    n->StopDispatcher();
  }
}

umx_err umx_node_drain_dispatcher(umx_node_t *node) {
  umx::Node *n = ResolveNode(node);
  if (!n) return UMX_ERR_INVALID;
  return n->DrainDispatcher();
}

bool umx_node_dispatcher_running(const umx_node_t *node) {
  const umx::Node *n = ResolveConstNode(node);
  return n ? n->dispatcher_running() : false;
}

umx_err umx_node_dispatcher_stats(const umx_node_t *node,
                                  umx_notify_stats_t *out_stats) {
  const umx::Node *n = ResolveConstNode(node);
  if (!n || !out_stats) return UMX_ERR_INVALID;
  const umx::NotifyStats st = n->notify_stats();
  out_stats->dispatched_events = st.dispatched_events;
  out_stats->rescan_all_count = st.rescan_all_count;
  out_stats->event_overflow_count = st.event_overflow_count;
  return UMX_OK;
}

// ============================================================================
// Unified Fixed-Size Topic API (umx_topic_*)
// ============================================================================

umx_err umx_topic_get(umx_node_t *node, const umx_topic_meta_t *meta,
                      void *out_buf, size_t buf_size) {
  umx::Node *n = ResolveNode(node);
  if (!n || !meta || !out_buf) return UMX_ERR_INVALID;
  umx::detail::RawChannelConfig cfg{};
  const umx_err mrc = BuildRawCfgFromMeta(meta, &cfg);
  if (mrc != UMX_OK) return mrc;
  if (buf_size < meta->payload_size) return UMX_ERR_INVALID;
  return umx::detail::NodeAccess::GetTopic(*n, meta->name, cfg, out_buf);
}

umx_err umx_topic_pub_create(umx_node_t *node, const umx_topic_meta_t *meta,
                             umx_topic_pub_t **out_pub) {
  if (!meta) return UMX_ERR_INVALID;
  umx::detail::RawChannelConfig cfg{};
  const umx_err mrc = BuildRawCfgFromMeta(meta, &cfg);
  if (mrc != UMX_OK) {
    if (out_pub) *out_pub = nullptr;
    return mrc;
  }
  return OpenTopicPubHelper(node, meta->name, cfg, out_pub);
}

umx_err umx_topic_pub_create_dynamic(umx_node_t *node, const char *topic,
                                     uint32_t payload_size,
                                     uint32_t payload_align, uint32_t depth,
                                     uint32_t flags, uint32_t type_hash,
                                     umx_topic_pub_t **out_pub) {
  umx::detail::RawChannelConfig cfg{};
  const umx_err crc = BuildRawCfgDynamic(payload_size, payload_align, depth,
                                         flags, type_hash, &cfg);
  if (crc != UMX_OK) {
    if (out_pub) *out_pub = nullptr;
    return crc;
  }
  return OpenTopicPubHelper(node, topic, cfg, out_pub);
}

umx_err umx_topic_pub_publish(umx_topic_pub_t *pub, const void *data,
                              uint32_t len) {
  if (!pub) return UMX_ERR_INVALID;
  return pub->impl.PublishFixed(data, len);
}

void umx_topic_pub_destroy(umx_topic_pub_t *pub) {
  if (pub) umx::pal::Delete(pub);
}

umx_err umx_topic_sub_create(umx_node_t *node, const umx_topic_meta_t *meta,
                             const umx_sub_options_t *opts,
                             umx_topic_sub_t **out_sub) {
  if (!meta) return UMX_ERR_INVALID;
  umx::detail::RawChannelConfig cfg{};
  const umx_err mrc = BuildRawCfgFromMeta(meta, &cfg);
  if (mrc != UMX_OK) {
    if (out_sub) *out_sub = nullptr;
    return mrc;
  }
  return OpenTopicSubHelper(node, meta->name, cfg, opts, out_sub);
}

umx_err umx_topic_sub_create_dynamic(umx_node_t *node, const char *topic,
                                     uint32_t payload_size,
                                     uint32_t payload_align, uint32_t depth,
                                     uint32_t flags, uint32_t type_hash,
                                     const umx_sub_options_t *opts,
                                     umx_topic_sub_t **out_sub) {
  umx::detail::RawChannelConfig cfg{};
  const umx_err crc = BuildRawCfgDynamic(payload_size, payload_align, depth,
                                         flags, type_hash, &cfg);
  if (crc != UMX_OK) {
    if (out_sub) *out_sub = nullptr;
    return crc;
  }
  return OpenTopicSubHelper(node, topic, cfg, opts, out_sub);
}

umx_err umx_topic_sub_try_recv(umx_topic_sub_t *sub, void *dst, uint32_t dst_cap,
                               umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  return FinishFixedRecv(
      sub->impl.TryRecvFixed(dst, dst_cap, meta_out ? &m : nullptr), m,
      meta_out);
}

umx_err umx_topic_sub_try_recv_latest(umx_topic_sub_t *sub, void *dst,
                                      uint32_t dst_cap,
                                      umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  return FinishFixedRecv(
      sub->impl.TryRecvLatestFixed(dst, dst_cap, meta_out ? &m : nullptr), m,
      meta_out);
}

umx_err umx_topic_sub_recv(umx_topic_sub_t *sub, void *dst, uint32_t dst_cap,
                           int64_t timeout_ns, umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  return FinishFixedRecv(
      sub->impl.RecvFixed(dst, dst_cap, timeout_ns, meta_out ? &m : nullptr),
      m, meta_out);
}

umx_err umx_topic_sub_wait(const umx_topic_sub_t *sub, int64_t timeout_ns) {
  if (!sub) return UMX_ERR_INVALID;
  return sub->impl.WaitForData(timeout_ns);
}

bool umx_topic_sub_has_data(const umx_topic_sub_t *sub) {
  return sub ? sub->impl.HasData() : false;
}

uint32_t umx_topic_sub_dropped_count(const umx_topic_sub_t *sub) {
  return sub ? sub->impl.dropped_count() : 0u;
}

umx_err umx_topic_sub_attach_waker(umx_topic_sub_t *sub,
                                   const umx_waker_t *waker,
                                   umx_waker_handle_t **out_handle) {
  return AttachSubBaseWaker(sub ? &sub->impl : nullptr, waker, out_handle);
}

void umx_topic_sub_destroy(umx_topic_sub_t *sub) {
  if (sub) umx::pal::Delete(sub);
}

// ============================================================================
// Variable-Length / Zero-Copy Bytes Pub/Sub
// ============================================================================

umx_err umx_bytes_pub_create(umx_node_t *node, const umx_topic_meta_t *meta,
                             umx_bytes_pub_t **out_pub) {
  umx::Node *n = ResolveNode(node);
  if (!n || !meta || !meta->name || !out_pub) return UMX_ERR_INVALID;
  *out_pub = nullptr;
  if (meta->payload_kind != UMX_PAYLOAD_BYTES) return UMX_ERR_MODE_MISMATCH;
  return WrapBytesPub(n, umx::detail::TopicAccess::MakeBytesTopic(meta),
                      out_pub);
}

umx_err umx_bytes_pub_create_dynamic(umx_node_t *node, const char *topic,
                                     size_t arena_bytes, uint32_t flags,
                                     uint32_t align, uint32_t type_hash,
                                     umx_bytes_pub_t **out_pub) {
  umx::Node *n = ResolveNode(node);
  if (!n || !topic || !out_pub) return UMX_ERR_INVALID;
  *out_pub = nullptr;
  const uint32_t eff_align = (align == 0u) ? 8u : align;
  umx::BytesTopicConfig cfg{arena_bytes, flags, eff_align};
  return WrapBytesPub(n, umx::BytesTopic(topic, cfg, type_hash), out_pub);
}

void umx_bytes_pub_destroy(umx_bytes_pub_t *pub) {
  if (pub) umx::pal::Delete(pub);
}

umx_err umx_bytes_pub_publish(umx_bytes_pub_t *pub, const void *data,
                              uint32_t len) {
  if (!pub) return UMX_ERR_INVALID;
  return pub->impl.Publish(data, len);
}

umx_err umx_bytes_pub_loan(umx_bytes_pub_t *pub, uint32_t size,
                           umx_bytes_loan_t **out_loan) {
  if (!pub || !out_loan) return UMX_ERR_INVALID;
  *out_loan = nullptr;
  umx::BytesLoan loan = pub->impl.Loan(size);
  if (!loan) return loan.error();
  auto *handle =
      umx::pal::New<umx_bytes_loan_s>(static_cast<umx::BytesLoan &&>(loan));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_loan = handle;
  return UMX_OK;
}

void *umx_bytes_loan_data(umx_bytes_loan_t *loan) {
  return loan ? loan->impl.data() : nullptr;
}

uint32_t umx_bytes_loan_capacity(const umx_bytes_loan_t *loan) {
  return loan ? loan->impl.capacity() : 0u;
}

umx_err umx_bytes_loan_send(umx_bytes_loan_t *loan, uint32_t actual_len) {
  if (!loan) return UMX_ERR_INVALID;
  const umx_err rc = loan->impl.Send(actual_len);
  umx::pal::Delete(loan);
  return rc;
}

void umx_bytes_loan_discard(umx_bytes_loan_t *loan) {
  if (loan) {
    loan->impl.Discard();
    umx::pal::Delete(loan);
  }
}

umx_err umx_bytes_sub_create(umx_node_t *node, const umx_topic_meta_t *meta,
                             const umx_sub_options_t *opts,
                             umx_bytes_sub_t **out_sub) {
  umx::Node *n = ResolveNode(node);
  if (!n || !meta || !meta->name || !out_sub) return UMX_ERR_INVALID;
  *out_sub = nullptr;
  if (meta->payload_kind != UMX_PAYLOAD_BYTES) return UMX_ERR_MODE_MISMATCH;
  return WrapBytesSub(n, umx::detail::TopicAccess::MakeBytesTopic(meta), opts,
                      out_sub);
}

umx_err umx_bytes_sub_create_dynamic(umx_node_t *node, const char *topic,
                                     size_t arena_bytes, uint32_t flags,
                                     uint32_t align, uint32_t type_hash,
                                     const umx_sub_options_t *opts,
                                     umx_bytes_sub_t **out_sub) {
  umx::Node *n = ResolveNode(node);
  if (!n || !topic || !out_sub) return UMX_ERR_INVALID;
  *out_sub = nullptr;
  const uint32_t eff_align = (align == 0u) ? 8u : align;
  umx::BytesTopicConfig cfg{arena_bytes, flags, eff_align};
  return WrapBytesSub(n, umx::BytesTopic(topic, cfg, type_hash), opts, out_sub);
}

void umx_bytes_sub_destroy(umx_bytes_sub_t *sub) {
  if (sub) umx::pal::Delete(sub);
}

bool umx_bytes_sub_has_data(const umx_bytes_sub_t *sub) {
  return sub ? sub->impl.HasData() : false;
}

umx_err umx_bytes_sub_wait(const umx_bytes_sub_t *sub, int64_t timeout_ns) {
  if (!sub) return UMX_ERR_INVALID;
  return sub->impl.WaitForData(timeout_ns);
}

umx_err umx_bytes_sub_try_recv(umx_bytes_sub_t *sub,
                               umx_sample_view_t **out_view) {
  if (!sub || !out_view) return UMX_ERR_INVALID;
  *out_view = nullptr;
  umx::BytesView view;
  const umx_err rc = sub->impl.TryRecv(&view);
  return WrapBytesView(rc, static_cast<umx::BytesView &&>(view), out_view);
}

umx_err umx_bytes_sub_try_recv_latest(umx_bytes_sub_t *sub,
                                      umx_sample_view_t **out_view) {
  if (!sub || !out_view) return UMX_ERR_INVALID;
  *out_view = nullptr;
  umx::BytesView view;
  const umx_err rc = sub->impl.TryRecvLatest(&view);
  return WrapBytesView(rc, static_cast<umx::BytesView &&>(view), out_view);
}

umx_err umx_bytes_sub_recv(umx_bytes_sub_t *sub, int64_t timeout_ns,
                           umx_sample_view_t **out_view) {
  if (!sub || !out_view) return UMX_ERR_INVALID;
  *out_view = nullptr;
  umx::BytesView view;
  const umx_err rc = sub->impl.Recv(&view, timeout_ns);
  return WrapBytesView(rc, static_cast<umx::BytesView &&>(view), out_view);
}

const void *umx_sample_view_data(const umx_sample_view_t *view) {
  return view ? view->impl.data() : nullptr;
}

uint32_t umx_sample_view_size(const umx_sample_view_t *view) {
  return view ? view->impl.size() : 0u;
}

void umx_sample_view_meta(const umx_sample_view_t *view,
                          umx_sample_meta_t *meta_out) {
  if (view && meta_out) {
    CopyMetaToC(view->impl.meta(), meta_out);
  }
}

void umx_sample_view_release(umx_sample_view_t *view) {
  if (view) {
    view->impl.Release();
    umx::pal::Delete(view);
  }
}

uint32_t umx_bytes_sub_dropped_count(const umx_bytes_sub_t *sub) {
  return sub ? sub->impl.dropped_count() : 0u;
}

umx_err umx_bytes_sub_attach_waker(umx_bytes_sub_t *sub,
                                   const umx_waker_t *waker,
                                   umx_waker_handle_t **out_handle) {
  const umx::detail::SubscriberBase *base =
      sub ? umx::detail::NodeAccess::SubBase(umx::WaitItem(sub->impl))
          : nullptr;
  return AttachSubBaseWaker(base, waker, out_handle);
}

// ============================================================================
// Type-Erased Raw Subscriber
// ============================================================================

umx_err umx_raw_sub_open(umx_node_t *node, const char *topic,
                         const umx_sub_options_t *opts,
                         umx_raw_sub_t **out_sub) {
  umx::Node *n = ResolveNode(node);
  if (!n || !topic || !out_sub) return UMX_ERR_INVALID;
  *out_sub = nullptr;
  umx::RawSubscriber s = n->SubscribeRaw(topic, MakeSubOptions(opts));
  if (!s) return s.error();
  auto *handle =
      umx::pal::New<umx_raw_sub_s>(static_cast<umx::RawSubscriber &&>(s));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_sub = handle;
  return UMX_OK;
}

void umx_raw_sub_destroy(umx_raw_sub_t *sub) {
  if (sub) umx::pal::Delete(sub);
}

void umx_raw_sub_info(const umx_raw_sub_t *sub, umx_topic_info_t *info_out) {
  if (!sub || !info_out) return;
  CopyTopicInfoToC(sub->impl.Info(), info_out);
}

bool umx_raw_sub_has_data(const umx_raw_sub_t *sub) {
  return sub ? sub->impl.HasData() : false;
}

umx_err umx_raw_sub_wait(const umx_raw_sub_t *sub, int64_t timeout_ns) {
  if (!sub) return UMX_ERR_INVALID;
  return sub->impl.WaitForData(timeout_ns);
}

umx_err umx_raw_sub_try_recv(umx_raw_sub_t *sub, void *dst, uint32_t dst_cap,
                             umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  return FinishFixedRecv(
      sub->impl.TryRecv(dst, dst_cap, meta_out ? &m : nullptr), m, meta_out);
}

umx_err umx_raw_sub_try_recv_latest(umx_raw_sub_t *sub, void *dst,
                                    uint32_t dst_cap,
                                    umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  return FinishFixedRecv(
      sub->impl.TryRecvLatest(dst, dst_cap, meta_out ? &m : nullptr), m,
      meta_out);
}

umx_err umx_raw_sub_recv(umx_raw_sub_t *sub, void *dst, uint32_t dst_cap,
                         int64_t timeout_ns, umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  return FinishFixedRecv(
      sub->impl.Recv(dst, dst_cap, timeout_ns, meta_out ? &m : nullptr), m,
      meta_out);
}

umx_err umx_raw_sub_attach_waker(umx_raw_sub_t *sub, const umx_waker_t *waker,
                                 umx_waker_handle_t **out_handle) {
  const umx::detail::SubscriberBase *base =
      sub ? umx::detail::NodeAccess::SubBase(umx::WaitItem(sub->impl))
          : nullptr;
  return AttachSubBaseWaker(base, waker, out_handle);
}

void umx_waker_detach(umx_waker_handle_t *handle) {
  if (handle) {
    handle->reg.Unregister();
    umx::pal::Delete(handle);
  }
}

}  // extern "C"
