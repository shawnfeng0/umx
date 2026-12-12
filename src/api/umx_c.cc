#include <umx/umx_c.h>

#include <atomic>
#include <new>
#include <string.h>

#include <umx/node.h>
#include <umx_pal/pal.h>

struct umx_node_s {
  umx::Node *impl_ptr{nullptr};
  bool owned{false};
  alignas(umx::Node) uint8_t storage[sizeof(umx::Node)]{};

  umx_node_s() noexcept = default;
  explicit umx_node_s(const umx::NodeOptions &o) noexcept : owned(true) {
    impl_ptr = ::new (static_cast<void *>(storage)) umx::Node(o);
  }
  ~umx_node_s() noexcept {
    if (owned && impl_ptr) {
      impl_ptr->~Node();
      impl_ptr = nullptr;
    }
  }
};

struct umx_waker_handle_s {
  umx::WakerRegistration reg{};
};

struct umx_pub_s {
  umx::RawPublisher impl;
  explicit umx_pub_s(umx::RawPublisher &&p) noexcept
      : impl(static_cast<umx::RawPublisher &&>(p)) {}
};

struct umx_sub_s {
  umx::RawSubscriber impl;
  explicit umx_sub_s(umx::RawSubscriber &&s) noexcept
      : impl(static_cast<umx::RawSubscriber &&>(s)) {}
};

struct umx_bytes_pub_s {
  umx::BytesPublisher impl;
  explicit umx_bytes_pub_s(umx::BytesPublisher &&p) noexcept
      : impl(static_cast<umx::BytesPublisher &&>(p)) {}
};

struct umx_bytes_sub_s {
  umx::BytesSubscriber impl;
  explicit umx_bytes_sub_s(umx::BytesSubscriber &&s) noexcept
      : impl(static_cast<umx::BytesSubscriber &&>(s)) {}
};

struct umx_bytes_loan_s {
  umx::BytesLoan impl;
  explicit umx_bytes_loan_s(umx::BytesLoan &&l) noexcept
      : impl(static_cast<umx::BytesLoan &&>(l)) {}
};

struct umx_sample_view_s {
  umx::BytesView impl;
  explicit umx_sample_view_s(umx::BytesView &&v) noexcept
      : impl(static_cast<umx::BytesView &&>(v)) {}
};

struct umx_raw_sub_s {
  umx::RawSubscriber impl;
  explicit umx_raw_sub_s(umx::RawSubscriber &&s) noexcept
      : impl(static_cast<umx::RawSubscriber &&>(s)) {}
};

namespace {

struct DefaultCNodeStorage {
  std::atomic<uint32_t> init_state{0u};
  alignas(umx_node_s) uint8_t raw[sizeof(umx_node_s)]{};
};

DefaultCNodeStorage g_default_c_node;

void ToCppDispatcherOpts(const umx_dispatcher_options_t &src,
                         umx::DispatcherOptions *dst) noexcept {
  dst->stack_bytes = src.stack_bytes;
  dst->stack_buf = src.stack_buf;
  dst->priority =
      src.has_priority ? src.priority : UMX_DISPATCHER_PRIORITY_DEFAULT;
  dst->name = src.name;
}

void CopyMetaToC(const umx::SampleMeta &src, umx_sample_meta_t *dst) noexcept {
  if (!dst) return;
  dst->published_ns = src.published_ns;
  dst->stamp_ns = src.stamp_ns;
  dst->source_id = src.source_id;
  dst->payload_len = src.payload_len;
  dst->flags = src.flags;
}

void CopyTopicInfoToC(const umx::TopicInfo &src,
                      umx_topic_info_t *dst) noexcept {
  if (!dst) return;
  ::memset(dst, 0, sizeof(umx_topic_info_t));
  ::memcpy(dst->topic, src.topic, sizeof(dst->topic));
  dst->payload_kind = static_cast<umx_payload_kind_t>(src.payload_kind);
  dst->mode = static_cast<umx_topic_mode_t>(src.mode);
  dst->history = static_cast<umx_history_t>(src.history);
  dst->scope = static_cast<umx_scope_t>(src.scope);
  dst->encoding = static_cast<umx_encoding_t>(src.encoding);
  dst->type_hash = src.type_hash;
  dst->payload_size = src.payload_size;
  dst->queue_depth = src.queue_depth;
  dst->active_pubs = src.active_pubs;
  dst->active_subs = src.active_subs;
  dst->enable_meta = src.enable_meta;
}

umx::RawChannelConfig MakeFixedRawCfg(const umx_topic_config_t *tcfg) noexcept {
  umx::RawChannelConfig cfg{};
  cfg.payload_kind = umx::PayloadKind::kFixed;
  cfg.type_hash = tcfg->type_hash;
  cfg.payload_size = tcfg->payload_size;
  cfg.payload_align = (tcfg->payload_align != 0u) ? tcfg->payload_align : 8u;
  cfg.queue_depth = (tcfg->queue_depth != 0u) ? tcfg->queue_depth : 8u;
  cfg.mode = static_cast<umx::TopicMode>(tcfg->mode);
  cfg.history = static_cast<umx::History>(tcfg->history);
  cfg.scope = static_cast<umx::Scope>(tcfg->scope);
  cfg.encoding = umx::Encoding::kRawPod;
  cfg.enable_meta = tcfg->enable_meta;
  return cfg;
}

umx::BytesTopicConfig MakeBytesConfig(const umx_bytes_config_t *bcfg) noexcept {
  umx::BytesTopicConfig out{};
  if (!bcfg) return out;
  out.arena_bytes = (bcfg->arena_bytes != 0u) ? bcfg->arena_bytes : 65536u;
  out.payload_align = (bcfg->payload_align != 0u) ? bcfg->payload_align : 64u;
  out.max_payload_size = bcfg->max_payload_size;
  out.mode = static_cast<umx::TopicMode>(bcfg->mode);
  out.history = static_cast<umx::History>(bcfg->history);
  out.scope = static_cast<umx::Scope>(bcfg->scope);
  out.enable_meta = bcfg->enable_meta;
  return out;
}

umx::SubscribeOptions MakeSubOptions(const umx_sub_options_t *opts) noexcept {
  umx::SubscribeOptions out{};
  if (!opts) return out;
  out.overflow = static_cast<umx::OverflowMode>(opts->overflow);
  out.history = static_cast<umx::History>(opts->history);
  out.group_id = opts->group_id;
  return out;
}

struct TopicListBridgeCtx {
  umx_topic_list_cb cb;
  void *user_ctx;
};

bool TopicListBridge(const umx::TopicInfo *info, void *raw_ctx) {
  auto *b = static_cast<TopicListBridgeCtx *>(raw_ctx);
  umx_topic_info_t cinfo{};
  CopyTopicInfoToC(*info, &cinfo);
  return b->cb(&cinfo, b->user_ctx);
}

}  // namespace

extern "C" {

uint32_t umx_type_hash(const char *type_name, uint32_t payload_size,
                       uint32_t payload_align, uint32_t schema_version) {
  uint32_t h = 2166136261u;
  h = umx::detail::Fnv1aMixU32(h, payload_size);
  h = umx::detail::Fnv1aMixU32(h, payload_align);
  h = umx::detail::Fnv1aMixU32(h, schema_version);
  h = umx::detail::Fnv1aMixCStr(h, type_name ? type_name : "");
  return h == 0u ? 1u : h;
}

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
  opts->event_ring_capacity = 0u;
}

void umx_topic_config_default(umx_topic_config_t *cfg) {
  if (!cfg) return;
  ::memset(cfg, 0, sizeof(*cfg));
  cfg->payload_align = 8u;
  cfg->queue_depth = 8u;
  cfg->mode = UMX_TOPIC_BROADCAST;
  cfg->history = UMX_HISTORY_DEFAULT;
  cfg->scope = UMX_SCOPE_PROCESS;
  cfg->enable_meta = false;
}

void umx_bytes_config_default(umx_bytes_config_t *cfg) {
  if (!cfg) return;
  ::memset(cfg, 0, sizeof(*cfg));
  cfg->arena_bytes = 65536u;
  cfg->payload_align = 64u;
  cfg->mode = UMX_TOPIC_BROADCAST;
  cfg->history = UMX_HISTORY_DEFAULT;
  cfg->scope = UMX_SCOPE_PROCESS;
  cfg->enable_meta = false;
}

void umx_sub_options_default(umx_sub_options_t *opts) {
  if (!opts) return;
  ::memset(opts, 0, sizeof(*opts));
  opts->overflow = UMX_OVERFLOW_OVERWRITE;
  opts->history = UMX_HISTORY_DEFAULT;
  opts->group_id = 0u;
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
    cpp_opts.source_id = opts->source_id;
    cpp_opts.dispatcher_mode =
        static_cast<umx::DispatcherMode>(opts->dispatcher_mode);
    ToCppDispatcherOpts(opts->dispatcher, &cpp_opts.dispatcher);
    cpp_opts.event_ring_capacity = opts->event_ring_capacity;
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
  return (node && node->impl_ptr) ? node->impl_ptr->domain() : "";
}

umx_err umx_node_list_topics(const umx_node_t *node, const char *prefix,
                             umx_topic_list_cb cb, void *ctx) {
  if (!node || !node->impl_ptr || !cb) return UMX_ERR_INVALID;
  TopicListBridgeCtx bridge{cb, ctx};
  return node->impl_ptr->ListTopics(prefix, &TopicListBridge, &bridge);
}

umx_err umx_node_start_dispatcher(umx_node_t *node,
                                  const umx_dispatcher_options_t *opts) {
  if (!node || !node->impl_ptr) return UMX_ERR_INVALID;
  if (!opts) {
    return node->impl_ptr->StartDispatcher();
  }
  umx::DispatcherOptions cpp_opts{};
  ToCppDispatcherOpts(*opts, &cpp_opts);
  return node->impl_ptr->StartDispatcher(cpp_opts);
}

void umx_node_stop_dispatcher(umx_node_t *node) {
  if (node && node->impl_ptr) {
    node->impl_ptr->StopDispatcher();
  }
}

umx_err umx_node_drain_dispatcher(umx_node_t *node) {
  if (!node || !node->impl_ptr) return UMX_ERR_INVALID;
  return node->impl_ptr->DrainDispatcher();
}

bool umx_node_dispatcher_running(const umx_node_t *node) {
  return (node && node->impl_ptr) ? node->impl_ptr->dispatcher_running()
                                    : false;
}

umx_err umx_node_dispatcher_stats(const umx_node_t *node,
                                  umx_notify_stats_t *out_stats) {
  if (!node || !node->impl_ptr || !out_stats) return UMX_ERR_INVALID;
  const umx::NotifyStats st = node->impl_ptr->dispatcher_stats();
  out_stats->dispatched_events = st.dispatched_events;
  out_stats->rescan_all_count = st.rescan_all_count;
  out_stats->event_overflow_count = st.event_overflow_count;
  return UMX_OK;
}

// ============================================================================
// Fixed-Size Pub/Sub
// ============================================================================

umx_err umx_pub_create(umx_node_t *node, const char *topic,
                       const umx_topic_config_t *cfg, umx_pub_t **out_pub) {
  if (!node || !node->impl_ptr || !topic || !cfg || !out_pub)
    return UMX_ERR_INVALID;
  *out_pub = nullptr;
  umx::RawPublisher p =
      node->impl_ptr->AdvertiseRaw(topic, MakeFixedRawCfg(cfg));
  if (!p) return p.error();
  auto *handle = umx::pal::New<umx_pub_s>(static_cast<umx::RawPublisher &&>(p));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_pub = handle;
  return UMX_OK;
}

void umx_pub_destroy(umx_pub_t *pub) {
  if (pub) umx::pal::Delete(pub);
}

umx_err umx_pub_publish(umx_pub_t *pub, const void *data, uint32_t len,
                        uint64_t stamp_ns, uint16_t flags) {
  if (!pub) return UMX_ERR_INVALID;
  return pub->impl.Publish(data, len, stamp_ns, flags);
}

uint32_t umx_pub_subscriber_count(const umx_pub_t *pub) {
  return pub ? pub->impl.SubscriberCount() : 0u;
}

umx_err umx_sub_create(umx_node_t *node, const char *topic,
                       const umx_topic_config_t *cfg,
                       const umx_sub_options_t *opts, umx_sub_t **out_sub) {
  if (!node || !node->impl_ptr || !topic || !cfg || !out_sub)
    return UMX_ERR_INVALID;
  *out_sub = nullptr;
  umx::RawSubscriber s = node->impl_ptr->SubscribeRaw(
      topic, MakeFixedRawCfg(cfg), MakeSubOptions(opts));
  if (!s) return s.error();
  auto *handle =
      umx::pal::New<umx_sub_s>(static_cast<umx::RawSubscriber &&>(s));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_sub = handle;
  return UMX_OK;
}

void umx_sub_destroy(umx_sub_t *sub) {
  if (sub) umx::pal::Delete(sub);
}

bool umx_sub_has_data(const umx_sub_t *sub) {
  return sub ? sub->impl.HasData() : false;
}

umx_err umx_sub_wait(const umx_sub_t *sub, int64_t timeout_ns) {
  if (!sub) return UMX_ERR_INVALID;
  return sub->impl.WaitForData(timeout_ns);
}

umx_err umx_sub_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                         umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  const umx_err rc = sub->impl.TryRecv(dst, dst_cap, meta_out ? &m : nullptr);
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

umx_err umx_sub_try_recv_latest(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                                umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  const umx_err rc =
      sub->impl.TryRecvLatest(dst, dst_cap, meta_out ? &m : nullptr);
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

umx_err umx_sub_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                     int64_t timeout_ns, umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  const umx_err rc =
      sub->impl.Recv(dst, dst_cap, timeout_ns, meta_out ? &m : nullptr);
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

uint64_t umx_sub_dropped_count(const umx_sub_t *sub) {
  return sub ? sub->impl.dropped_count() : 0u;
}

bool umx_sub_has_backpressure(const umx_sub_t *sub) {
  return sub ? sub->impl.has_backpressure() : false;
}

void umx_sub_set_max_age_ns(umx_sub_t *sub, uint64_t max_age_ns) {
  if (sub) sub->impl.SetMaxAgeNs(max_age_ns);
}

uint64_t umx_sub_expired_count(const umx_sub_t *sub) {
  return sub ? sub->impl.expired_count() : 0u;
}

// ============================================================================
// Variable-Length / Zero-Copy Bytes Pub/Sub
// ============================================================================

umx_err umx_bytes_pub_create(umx_node_t *node, const char *topic,
                             const umx_bytes_config_t *cfg,
                             umx_bytes_pub_t **out_pub) {
  if (!node || !node->impl_ptr || !topic || !out_pub) return UMX_ERR_INVALID;
  *out_pub = nullptr;
  const uint32_t th = cfg ? cfg->type_hash : 0u;
  umx::BytesPublisher p =
      node->impl_ptr->AdvertiseBytes(topic, MakeBytesConfig(cfg), th);
  if (!p) return p.error();
  auto *handle =
      umx::pal::New<umx_bytes_pub_s>(static_cast<umx::BytesPublisher &&>(p));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_pub = handle;
  return UMX_OK;
}

void umx_bytes_pub_destroy(umx_bytes_pub_t *pub) {
  if (pub) umx::pal::Delete(pub);
}

umx_err umx_bytes_pub_publish(umx_bytes_pub_t *pub, const void *data,
                              uint32_t len, uint64_t stamp_ns, uint16_t flags) {
  if (!pub) return UMX_ERR_INVALID;
  return pub->impl.Publish(data, len, stamp_ns, flags);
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

umx_err umx_bytes_loan_send(umx_bytes_loan_t *loan, uint32_t actual_len,
                            uint64_t stamp_ns, uint16_t flags) {
  if (!loan) return UMX_ERR_INVALID;
  const umx_err rc = loan->impl.Send(actual_len, stamp_ns, flags);
  umx::pal::Delete(loan);
  return rc;
}

void umx_bytes_loan_discard(umx_bytes_loan_t *loan) {
  if (loan) {
    loan->impl.Discard();
    umx::pal::Delete(loan);
  }
}

umx_err umx_bytes_sub_create(umx_node_t *node, const char *topic,
                             const umx_bytes_config_t *cfg,
                             const umx_sub_options_t *opts,
                             umx_bytes_sub_t **out_sub) {
  if (!node || !node->impl_ptr || !topic || !out_sub) return UMX_ERR_INVALID;
  *out_sub = nullptr;
  const uint32_t th = cfg ? cfg->type_hash : 0u;
  umx::BytesSubscriber s = node->impl_ptr->SubscribeBytes(
      topic, MakeBytesConfig(cfg), th, MakeSubOptions(opts));
  if (!s) return s.error();
  auto *handle =
      umx::pal::New<umx_bytes_sub_s>(static_cast<umx::BytesSubscriber &&>(s));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_sub = handle;
  return UMX_OK;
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
  if (rc != UMX_OK) return rc;
  auto *handle =
      umx::pal::New<umx_sample_view_s>(static_cast<umx::BytesView &&>(view));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_view = handle;
  return UMX_OK;
}

umx_err umx_bytes_sub_try_recv_latest(umx_bytes_sub_t *sub,
                                      umx_sample_view_t **out_view) {
  if (!sub || !out_view) return UMX_ERR_INVALID;
  *out_view = nullptr;
  umx::BytesView view;
  const umx_err rc = sub->impl.TryRecvLatest(&view);
  if (rc != UMX_OK) return rc;
  auto *handle =
      umx::pal::New<umx_sample_view_s>(static_cast<umx::BytesView &&>(view));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_view = handle;
  return UMX_OK;
}

umx_err umx_bytes_sub_recv(umx_bytes_sub_t *sub, int64_t timeout_ns,
                           umx_sample_view_t **out_view) {
  if (!sub || !out_view) return UMX_ERR_INVALID;
  *out_view = nullptr;
  umx::BytesView view;
  const umx_err rc = sub->impl.Recv(&view, timeout_ns);
  if (rc != UMX_OK) return rc;
  auto *handle =
      umx::pal::New<umx_sample_view_s>(static_cast<umx::BytesView &&>(view));
  if (!handle) return UMX_ERR_NO_MEM;
  *out_view = handle;
  return UMX_OK;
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

uint64_t umx_bytes_sub_dropped_count(const umx_bytes_sub_t *sub) {
  return sub ? sub->impl.dropped_count() : 0u;
}

bool umx_bytes_sub_has_backpressure(const umx_bytes_sub_t *sub) {
  return sub ? sub->impl.has_backpressure() : false;
}

void umx_bytes_sub_set_max_age_ns(umx_bytes_sub_t *sub, uint64_t max_age_ns) {
  if (sub) sub->impl.SetMaxAgeNs(max_age_ns);
}

uint64_t umx_bytes_sub_expired_count(const umx_bytes_sub_t *sub) {
  return sub ? sub->impl.expired_count() : 0u;
}

// ============================================================================
// Type-Erased Raw Subscriber
// ============================================================================

umx_err umx_raw_sub_open(umx_node_t *node, const char *topic,
                         const umx_sub_options_t *opts,
                         umx_raw_sub_t **out_sub) {
  if (!node || !node->impl_ptr || !topic || !out_sub) return UMX_ERR_INVALID;
  *out_sub = nullptr;
  umx::RawSubscriber s =
      node->impl_ptr->SubscribeRaw(topic, MakeSubOptions(opts));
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
  const umx_err rc = sub->impl.TryRecv(dst, dst_cap, meta_out ? &m : nullptr);
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

umx_err umx_raw_sub_try_recv_latest(umx_raw_sub_t *sub, void *dst,
                                    uint32_t dst_cap,
                                    umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  const umx_err rc =
      sub->impl.TryRecvLatest(dst, dst_cap, meta_out ? &m : nullptr);
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

umx_err umx_raw_sub_recv(umx_raw_sub_t *sub, void *dst, uint32_t dst_cap,
                         int64_t timeout_ns, umx_sample_meta_t *meta_out) {
  if (!sub) return UMX_ERR_INVALID;
  umx::SampleMeta m{};
  const umx_err rc =
      sub->impl.Recv(dst, dst_cap, timeout_ns, meta_out ? &m : nullptr);
  if (meta_out && (rc == UMX_OK || rc == UMX_ERR_NO_MEM)) {
    CopyMetaToC(m, meta_out);
  }
  return rc;
}

void umx_raw_sub_set_max_age_ns(umx_raw_sub_t *sub, uint64_t max_age_ns) {
  if (sub) sub->impl.SetMaxAgeNs(max_age_ns);
}

uint64_t umx_raw_sub_expired_count(const umx_raw_sub_t *sub) {
  return sub ? sub->impl.expired_count() : 0u;
}

// ============================================================================
// Subscriber Notification Waker Registration
// ============================================================================

umx_err umx_sub_attach_waker(umx_sub_t *sub, const umx_waker_t *waker,
                             umx_waker_handle_t **out_handle) {
  if (!sub || !waker || !out_handle) return UMX_ERR_INVALID;
  *out_handle = nullptr;
  auto *h = umx::pal::New<umx_waker_handle_s>();
  if (!h) return UMX_ERR_NO_MEM;
  const umx_err rc = h->reg.Register(sub->impl, *waker);
  if (rc != UMX_OK) {
    umx::pal::Delete(h);
    return rc;
  }
  *out_handle = h;
  return UMX_OK;
}

umx_err umx_bytes_sub_attach_waker(umx_bytes_sub_t *sub,
                                   const umx_waker_t *waker,
                                   umx_waker_handle_t **out_handle) {
  if (!sub || !waker || !out_handle) return UMX_ERR_INVALID;
  *out_handle = nullptr;
  auto *h = umx::pal::New<umx_waker_handle_s>();
  if (!h) return UMX_ERR_NO_MEM;
  const umx_err rc = h->reg.Register(sub->impl, *waker);
  if (rc != UMX_OK) {
    umx::pal::Delete(h);
    return rc;
  }
  *out_handle = h;
  return UMX_OK;
}

umx_err umx_raw_sub_attach_waker(umx_raw_sub_t *sub, const umx_waker_t *waker,
                                 umx_waker_handle_t **out_handle) {
  if (!sub || !waker || !out_handle) return UMX_ERR_INVALID;
  *out_handle = nullptr;
  auto *h = umx::pal::New<umx_waker_handle_s>();
  if (!h) return UMX_ERR_NO_MEM;
  const umx_err rc = h->reg.Register(sub->impl, *waker);
  if (rc != UMX_OK) {
    umx::pal::Delete(h);
    return rc;
  }
  *out_handle = h;
  return UMX_OK;
}

void umx_waker_detach(umx_waker_handle_t *handle) {
  if (handle) {
    handle->reg.Unregister();
    umx::pal::Delete(handle);
  }
}

}  // extern "C"
