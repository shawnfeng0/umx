/**
 * @file easy.h
 * L3+ Lazy One-Line Convenience Facade for UMX:
 *   - umx::Publish(topic, msg)
 *   - umx::TryRecv(topic, &msg) / umx::TryRecvLatest(topic, &msg)
 *   - umx::Recv(topic, &msg, timeout_ns)
 *   - auto guard = umx::Subscribe(topic, callback)  (RAII SubscriptionGuard)
 *
 * Zero globals and zero background threads if unused:
 *   - `Publish` / `TryRecv` / `TryRecvLatest` lazily initialize only a default `Node` (0 threads).
 *   - `Subscribe` lazily starts a single shared `AsyncDispatcher` worker thread.
 *   - Destroying `SubscriptionGuard` synchronously unregisters the callback
 *     before returning, making captured local references 100% lifetime-safe.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <type_traits>
#include <utility>

#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/topic.h>
#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {

class SubscriptionGuard;

namespace detail {
using EasyDestroySubFn = void (*)(void *);
SubscriptionGuard MakeSubscriptionGuard(EventHandle h, void *sub,
                                        EasyDestroySubFn dtor) noexcept;
}  // namespace detail

class SubscriptionGuard {
 public:
  SubscriptionGuard() noexcept = default;
  explicit SubscriptionGuard(umx_err err) noexcept : err_(err) {}
  ~SubscriptionGuard() noexcept { Unsubscribe(); }

  SubscriptionGuard(const SubscriptionGuard &) = delete;
  SubscriptionGuard &operator=(const SubscriptionGuard &) = delete;

  SubscriptionGuard(SubscriptionGuard &&other) noexcept
      : handle_(other.handle_),
        owned_sub_(other.owned_sub_),
        destroy_sub_(other.destroy_sub_),
        err_(other.err_) {
    other.handle_ = EventHandle{};
    other.owned_sub_ = nullptr;
    other.destroy_sub_ = nullptr;
    other.err_ = UMX_ERR_INVALID;
  }

  SubscriptionGuard &operator=(SubscriptionGuard &&other) noexcept {
    if (this != &other) {
      Unsubscribe();
      handle_ = other.handle_;
      owned_sub_ = other.owned_sub_;
      destroy_sub_ = other.destroy_sub_;
      err_ = other.err_;
      other.handle_ = EventHandle{};
      other.owned_sub_ = nullptr;
      other.destroy_sub_ = nullptr;
      other.err_ = UMX_ERR_INVALID;
    }
    return *this;
  }

  bool valid() const noexcept { return err_ == UMX_OK && handle_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return err_; }

  void Unsubscribe() noexcept;

 private:
  SubscriptionGuard(EventHandle h, void *sub,
                    detail::EasyDestroySubFn dtor) noexcept
      : handle_(h), owned_sub_(sub), destroy_sub_(dtor), err_(UMX_OK) {}

  friend SubscriptionGuard detail::MakeSubscriptionGuard(
      EventHandle h, void *sub, detail::EasyDestroySubFn dtor) noexcept;

  EventHandle handle_{};
  void *owned_sub_{nullptr};
  detail::EasyDestroySubFn destroy_sub_{nullptr};
  umx_err err_{UMX_ERR_INVALID};
};

namespace detail {
inline SubscriptionGuard MakeSubscriptionGuard(
    EventHandle h, void *sub, EasyDestroySubFn dtor) noexcept {
  return SubscriptionGuard(h, sub, dtor);
}
}  // namespace detail

namespace easy {

/// Optionally configure the lazy default Node before first use (or after Shutdown()).
umx_err Configure(const NodeOptions &opts) noexcept;

/// Stop the lazy AsyncDispatcher (if started) and release all cached endpoints.
void Shutdown() noexcept;

}  // namespace easy

namespace detail {

umx_err EasyPublishFixed(const char *path, const RawChannelConfig &cfg,
                         const void *data, uint32_t len, uint64_t stamp_ns,
                         uint16_t flags) noexcept;

umx_err EasyTryRecvFixed(const char *path, const RawChannelConfig &cfg,
                         void *out_data, uint32_t len, SampleMeta *meta_out,
                         bool latest) noexcept;

umx_err EasyRecvFixed(const char *path, const RawChannelConfig &cfg,
                      void *out_data, uint32_t len, int64_t timeout_ns,
                      SampleMeta *meta_out) noexcept;

umx_err EasyEnsureNodeAndDispatcher(Node **out_node,
                                    AsyncDispatcher **out_disp) noexcept;

void EasyRemoveEventHandle(EventHandle handle) noexcept;

template <typename SubType>
void EasyDestroySub(void *p) {
  pal::Delete(static_cast<SubType *>(p));
}

template <typename T>
RawChannelConfig MakeEasyFixedCfg(const TopicConfig &tcfg,
                                  uint32_t type_hash) noexcept {
  RawChannelConfig cfg{};
  cfg.payload_kind = PayloadKind::kFixed;
  cfg.type_hash = type_hash;
  cfg.payload_size = static_cast<uint32_t>(sizeof(T));
  cfg.payload_align = static_cast<uint32_t>(alignof(T));
  cfg.queue_depth = tcfg.queue_depth;
  cfg.mode = tcfg.mode;
  cfg.history = tcfg.history;
  cfg.scope = tcfg.scope;
  cfg.encoding = Encoding::kRawPod;
  cfg.enable_meta = tcfg.enable_meta;
  return cfg;
}

}  // namespace detail

// ============================================================================
// One-Line Publish (Zero Background Threads; BoundTopic<T> converts via Topic<T>)
// ============================================================================

template <typename T>
umx_err Publish(const Topic<T> &topic, const T &msg, uint64_t stamp_ns = 0u,
                uint16_t flags = 0u) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::Publish requires wire-safe POD struct T");
  return detail::EasyPublishFixed(
      topic.path, detail::MakeEasyFixedCfg<T>(topic.config, topic.type_hash),
      &msg, static_cast<uint32_t>(sizeof(T)), stamp_ns, flags);
}

template <typename T>
umx_err Publish(const char *path, const T &msg,
                TopicConfig cfg = TopicConfig{}, uint64_t stamp_ns = 0u,
                uint16_t flags = 0u) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::Publish requires wire-safe POD struct T");
  return detail::EasyPublishFixed(
      path, detail::MakeEasyFixedCfg<T>(cfg, TypeHash<T>()), &msg,
      static_cast<uint32_t>(sizeof(T)), stamp_ns, flags);
}

// ============================================================================
// One-Line TryRecv, TryRecvLatest & Recv (Zero Background Threads)
// ============================================================================

template <typename T>
umx_err TryRecv(const Topic<T> &topic, T *out,
                SampleMeta *meta_out = nullptr) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::TryRecv requires wire-safe POD struct T");
  return detail::EasyTryRecvFixed(
      topic.path, detail::MakeEasyFixedCfg<T>(topic.config, topic.type_hash),
      out, static_cast<uint32_t>(sizeof(T)), meta_out, /*latest=*/false);
}

template <typename T>
umx_err TryRecv(const char *path, T *out, TopicConfig cfg = TopicConfig{},
                SampleMeta *meta_out = nullptr) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::TryRecv requires wire-safe POD struct T");
  return detail::EasyTryRecvFixed(
      path, detail::MakeEasyFixedCfg<T>(cfg, TypeHash<T>()), out,
      static_cast<uint32_t>(sizeof(T)), meta_out, /*latest=*/false);
}

template <typename T>
umx_err TryRecvLatest(const Topic<T> &topic, T *out,
                      SampleMeta *meta_out = nullptr) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::TryRecvLatest requires wire-safe POD struct T");
  return detail::EasyTryRecvFixed(
      topic.path, detail::MakeEasyFixedCfg<T>(topic.config, topic.type_hash),
      out, static_cast<uint32_t>(sizeof(T)), meta_out, /*latest=*/true);
}

template <typename T>
umx_err TryRecvLatest(const char *path, T *out,
                      TopicConfig cfg = TopicConfig{},
                      SampleMeta *meta_out = nullptr) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::TryRecvLatest requires wire-safe POD struct T");
  return detail::EasyTryRecvFixed(
      path, detail::MakeEasyFixedCfg<T>(cfg, TypeHash<T>()), out,
      static_cast<uint32_t>(sizeof(T)), meta_out, /*latest=*/true);
}

template <typename T>
umx_err Recv(const Topic<T> &topic, T *out, int64_t timeout_ns = -1,
             SampleMeta *meta_out = nullptr) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::Recv requires wire-safe POD struct T");
  return detail::EasyRecvFixed(
      topic.path, detail::MakeEasyFixedCfg<T>(topic.config, topic.type_hash),
      out, static_cast<uint32_t>(sizeof(T)), timeout_ns, meta_out);
}

template <typename T>
umx_err Recv(const char *path, T *out, int64_t timeout_ns = -1,
             TopicConfig cfg = TopicConfig{},
             SampleMeta *meta_out = nullptr) noexcept {
  static_assert(IsWireSafePod<T>::value,
                "umx::Recv requires wire-safe POD struct T");
  return detail::EasyRecvFixed(
      path, detail::MakeEasyFixedCfg<T>(cfg, TypeHash<T>()), out,
      static_cast<uint32_t>(sizeof(T)), timeout_ns, meta_out);
}

// ============================================================================
// One-Line Subscribe (Lazily Starts Single AsyncDispatcher, Returns RAII Guard)
// ============================================================================

template <typename T, typename Fn>
SubscriptionGuard Subscribe(
    const Topic<T> &topic, Fn &&cb,
    const SubscribeOptions &opts = SubscribeOptions{},
    bool latest_only = false) noexcept {
  Node *node = nullptr;
  AsyncDispatcher *disp = nullptr;
  const umx_err rc = detail::EasyEnsureNodeAndDispatcher(&node, &disp);
  if (rc != UMX_OK) return SubscriptionGuard(rc);

  Subscriber<T> sub = node->Subscribe(topic, opts);
  if (!sub) return SubscriptionGuard(sub.error());

  auto *owned = pal::New<Subscriber<T>>(static_cast<Subscriber<T> &&>(sub));
  if (!owned) return SubscriptionGuard(UMX_ERR_NO_MEM);

  const EventHandle h =
      disp->OnData(*owned, std::forward<Fn>(cb), latest_only);
  if (!h.valid()) {
    pal::Delete(owned);
    return SubscriptionGuard(UMX_ERR_FULL);
  }
  return detail::MakeSubscriptionGuard(
      h, owned, &detail::EasyDestroySub<Subscriber<T>>);
}

template <typename T, typename Fn>
SubscriptionGuard Subscribe(
    const char *path, Fn &&cb, TopicConfig cfg = TopicConfig{},
    const SubscribeOptions &opts = SubscribeOptions{},
    bool latest_only = false) noexcept {
  const Topic<T> tmp(path, cfg, TypeHash<T>());
  return Subscribe(tmp, std::forward<Fn>(cb), opts, latest_only);
}

template <typename Fn>
SubscriptionGuard SubscribeBytes(
    const BytesTopic &topic, Fn &&cb,
    const SubscribeOptions &opts = SubscribeOptions{},
    bool latest_only = false) noexcept {
  Node *node = nullptr;
  AsyncDispatcher *disp = nullptr;
  const umx_err rc = detail::EasyEnsureNodeAndDispatcher(&node, &disp);
  if (rc != UMX_OK) return SubscriptionGuard(rc);

  BytesSubscriber sub = node->SubscribeBytes(topic, opts);
  if (!sub) return SubscriptionGuard(sub.error());

  auto *owned =
      pal::New<BytesSubscriber>(static_cast<BytesSubscriber &&>(sub));
  if (!owned) return SubscriptionGuard(UMX_ERR_NO_MEM);

  const EventHandle h =
      disp->OnData(*owned, std::forward<Fn>(cb), latest_only);
  if (!h.valid()) {
    pal::Delete(owned);
    return SubscriptionGuard(UMX_ERR_FULL);
  }
  return detail::MakeSubscriptionGuard(
      h, owned, &detail::EasyDestroySub<BytesSubscriber>);
}

}  // namespace umx
