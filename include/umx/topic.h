/**
 * @file topic.h
 * Unified Topic / BytesTopic / TopicConfig definitions and
 * bounded FormatTopicPath helpers for UMX (zero heap, zero RTTI, C++17).
 */

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <type_traits>

#include <umx/detail/object_ops.h>
#include <umx/topic_macros.h>
#include <umx/type_traits.h>
#include <umx/types.h>

namespace umx {

// ============================================================================
// Minimal Orthogonal Topic Configuration Aggregates
// ============================================================================

struct TopicConfig {
  uint32_t depth{0u};
  uint32_t flags{0u}; /**< 0 = overwrite broadcast, UMX_BACKPRESSURE, or UMX_LOSSLESS */

  constexpr bool valid() const noexcept {
    return depth >= 1u &&
           (flags == 0u || flags == UMX_BACKPRESSURE || flags == UMX_LOSSLESS);
  }
};

struct BytesTopicConfig {
  size_t arena_bytes{0u};
  uint32_t flags{0u}; /**< 0 = overwrite broadcast, UMX_BACKPRESSURE, or UMX_LOSSLESS */
  uint32_t align{8u}; /**< Default payload alignment (8 B; power of 2 in [1, 4096]) */

  constexpr bool is_pow2_align() const noexcept {
    return align >= 1u && align <= 4096u && (align & (align - 1u)) == 0u;
  }

  constexpr bool valid() const noexcept {
    return arena_bytes > 0u && arena_bytes <= (1u << 29u) &&
           (flags == 0u || flags == UMX_BACKPRESSURE || flags == UMX_LOSSLESS) &&
           is_pow2_align();
  }
};

// ============================================================================
// Bounded Topic Path Helpers (Zero Heap)
// ============================================================================

struct TopicPath {
  char buf[kMaxTopicLength + 1u]{};

  const char *c_str() const noexcept { return buf; }
  operator const char *() const noexcept { return buf; }
  bool empty() const noexcept { return buf[0] == '\0'; }
  bool valid() const noexcept { return ValidateTopicName(buf); }
};

inline TopicPath FormatTopicPath(const char *prefix,
                                 const char *suffix) noexcept {
  TopicPath out{};
  if (!prefix || !suffix || prefix[0] != '/' || suffix[0] == '\0') {
    return out;
  }
  const size_t plen = ::strlen(prefix);
  const size_t slen = ::strlen(suffix);
  const bool need_sep = !(plen == 1u && prefix[0] == '/');
  const size_t total = plen + (need_sep ? 1u : 0u) + slen;
  if (total > kMaxTopicLength) {
    return out;
  }
  for (size_t i = 0u; i < slen; ++i) {
    if (suffix[i] == '/') {
      return out;
    }
  }
  ::memcpy(out.buf, prefix, plen);
  size_t pos = plen;
  if (need_sep) {
    out.buf[pos++] = '/';
  }
  ::memcpy(out.buf + pos, suffix, slen);
  out.buf[total] = '\0';
  if (!ValidateTopicName(out.buf)) {
    out.buf[0] = '\0';
  }
  return out;
}

namespace detail {
inline TopicPath FormatTopicPathU32(const char *prefix,
                                    uint32_t index) noexcept {
  char digits[16]{};
  size_t n = 0u;
  uint32_t v = index;
  do {
    digits[n++] = static_cast<char>('0' + (v % 10u));
    v /= 10u;
  } while (v != 0u);

  char rev[16]{};
  for (size_t i = 0u; i < n; ++i) {
    rev[i] = digits[n - 1u - i];
  }
  rev[n] = '\0';
  return ::umx::FormatTopicPath(prefix, rev);
}
}  // namespace detail

template <typename Int,
          typename std::enable_if<std::is_integral<Int>::value &&
                                      !std::is_same<Int, bool>::value &&
                                      !std::is_same<Int, char>::value,
                                  int>::type = 0>
inline TopicPath FormatTopicPath(const char *prefix, Int index) noexcept {
  uint32_t v = 0u;
  if constexpr (std::is_signed<Int>::value) {
    v = index < 0 ? 0u : static_cast<uint32_t>(index);
  } else {
    v = static_cast<uint32_t>(index);
  }
  return detail::FormatTopicPathU32(prefix, v);
}

// ============================================================================
// Unified Typed Topic<T> & Variable-Length BytesTopic
// ============================================================================

namespace detail {
struct TopicAccess;
}  // namespace detail

template <typename T>
struct Topic {
  static_assert(std::is_destructible<T>::value,
                "umx::Topic<T> requires destructible T");

 public:
  using MessageType = T;

  static constexpr bool kIsWirePod = IsWireSafePod<T>::value;
  static constexpr PayloadKind kPayloadKind =
      kIsWirePod ? PayloadKind::kFixed : PayloadKind::kObject;
  static constexpr size_t kPayloadSize = sizeof(T);
  static constexpr size_t kPayloadAlign = alignof(T);
  static constexpr uint32_t kDefaultTypeHash = TypeHash<T>();

  constexpr Topic(const char *p, TopicConfig cfg,
                  uint32_t hash = kDefaultTypeHash) noexcept
      : static_meta_(nullptr),
        engine_ops_(detail::SelectEngineOps<T>(cfg.depth, cfg.flags)),
        path_(p),
        config_(cfg),
        type_hash_(hash) {}

  const char *name() const noexcept {
    return static_meta_ ? static_meta_->name : path_;
  }

  TopicConfig effective_config() const noexcept {
    if (static_meta_) {
      return TopicConfig{
          static_meta_->depth,
          static_cast<uint32_t>(static_meta_->flags) &
              ~static_cast<uint32_t>(detail::kTopicMetaStaticFlag)};
    }
    return config_;
  }

  uint32_t effective_type_hash() const noexcept {
    return static_meta_ ? static_meta_->type_hash : type_hash_;
  }

  constexpr Topic<T> WithTypeHash(uint32_t custom_hash) const noexcept {
    return static_meta_ ? Topic<T>(static_meta_, engine_ops_)
                        : Topic<T>(path_, config_, custom_hash);
  }

 private:
  friend struct detail::TopicAccess;
  friend struct detail::StaticTopicSelector<T>;

  constexpr explicit Topic(const umx_topic_meta_t *meta,
                           const struct umx_engine_ops_s *ops) noexcept
      : static_meta_(meta),
        engine_ops_(ops),
        path_(nullptr),
        config_{},
        type_hash_(kDefaultTypeHash) {}

  umx_init_fn_t init_fn() const noexcept {
    return static_meta_ ? static_meta_->init_fn : nullptr;
  }

  const umx_topic_meta_t *static_meta_{nullptr};
  const struct umx_engine_ops_s *engine_ops_{nullptr};
  const char *path_{nullptr};
  TopicConfig config_{};
  uint32_t type_hash_{kDefaultTypeHash};
};

struct BytesTopic {
 public:
  constexpr BytesTopic(const char *p, BytesTopicConfig cfg,
                       uint32_t hash = 0u) noexcept
      : static_meta_(nullptr),
        engine_ops_(detail::SelectBytesEngineOps(cfg.flags)),
        path_(p),
        config_(cfg),
        type_hash_(hash) {}

  const char *name() const noexcept {
    return static_meta_ ? static_meta_->name : path_;
  }

  BytesTopicConfig effective_config() const noexcept {
    if (static_meta_) {
      return BytesTopicConfig{
          static_meta_->depth,
          static_cast<uint32_t>(static_meta_->flags) &
              ~static_cast<uint32_t>(detail::kTopicMetaStaticFlag),
          static_meta_->payload_align != 0u ? static_meta_->payload_align : 8u};
    }
    return config_;
  }

  uint32_t effective_type_hash() const noexcept {
    return static_meta_ ? static_meta_->type_hash : type_hash_;
  }

  constexpr BytesTopic WithTypeHash(uint32_t custom_hash) const noexcept {
    return static_meta_ ? BytesTopic(static_meta_, engine_ops_)
                        : BytesTopic(path_, config_, custom_hash);
  }

 private:
  friend struct detail::TopicAccess;
  friend struct detail::StaticTopicSelector<detail::BytesTopicTag>;

  constexpr explicit BytesTopic(const umx_topic_meta_t *meta,
                                const struct umx_engine_ops_s *ops) noexcept
      : static_meta_(meta),
        engine_ops_(ops),
        path_(nullptr),
        config_{},
        type_hash_(0u) {}

  const umx_topic_meta_t *static_meta_{nullptr};
  const struct umx_engine_ops_s *engine_ops_{nullptr};
  const char *path_{nullptr};
  BytesTopicConfig config_{};
  uint32_t type_hash_{0u};
};

// ============================================================================
// Static Macro Type Selector Bindings (Matches topic_macros.h)
// ============================================================================

namespace detail {

struct TopicAccess {
  template <typename T>
  static constexpr const umx_topic_meta_t *StaticMeta(
      const Topic<T> &t) noexcept {
    return t.static_meta_;
  }

  static constexpr const umx_topic_meta_t *StaticMeta(
      const BytesTopic &t) noexcept {
    return t.static_meta_;
  }

  template <typename T>
  static constexpr const struct umx_engine_ops_s *EngineOps(
      const Topic<T> &t) noexcept {
    return t.engine_ops_;
  }

  static constexpr const struct umx_engine_ops_s *EngineOps(
      const BytesTopic &t) noexcept {
    return t.engine_ops_;
  }

  template <typename T>
  static umx_init_fn_t InitFn(const Topic<T> &t) noexcept {
    return t.init_fn();
  }

  static inline BytesTopic MakeBytesTopic(const umx_topic_meta_t *m) noexcept {
    if (!m) return BytesTopic(nullptr, nullptr);
    const uint32_t pub_flags =
        static_cast<uint32_t>(m->flags) &
        ~static_cast<uint32_t>(kTopicMetaStaticFlag);
    if ((m->flags & kTopicMetaStaticFlag) != 0u) {
      return BytesTopic(m, SelectBytesEngineOps(pub_flags));
    }
    const uint32_t eff_align =
        (m->payload_align != 0u) ? m->payload_align : 8u;
    return BytesTopic(m->name, BytesTopicConfig{m->depth, pub_flags, eff_align},
                      m->type_hash);
  }
};

template <typename T>
constexpr Topic<T> StaticTopicSelector<T>::Make(
    const umx_topic_meta_t *m, const struct umx_engine_ops_s *ops) noexcept {
  return Topic<T>(m, ops);
}

inline constexpr BytesTopic StaticTopicSelector<BytesTopicTag>::Make(
    const umx_topic_meta_t *m, const struct umx_engine_ops_s *ops) noexcept {
  return BytesTopic(m, ops);
}

}  // namespace detail

}  // namespace umx
