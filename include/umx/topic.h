/**
 * @file topic.h
 * Compile-time Topic<T>, TopicGroup<T>, BytesTopic, TopicConfig, BytesTopicConfig,
 * TypeHash<T>, and pluggable Codec<T> declarations for UMX (zero heap, zero RTTI).
 */

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <type_traits>

#include <umx/type_traits.h>
#include <umx/types.h>

namespace umx {

// ============================================================================
// Compile-Time Deterministic TypeHash<T> (GCC & Clang Normalized + SFINAE)
// ============================================================================

namespace detail {

constexpr uint32_t Fnv1aMixByte(uint32_t h, uint8_t b) noexcept {
  return (h ^ static_cast<uint32_t>(b)) * 16777619u;
}

constexpr uint32_t Fnv1aMixU32(uint32_t h, uint32_t v) noexcept {
  h = Fnv1aMixByte(h, static_cast<uint8_t>(v & 0xFFu));
  h = Fnv1aMixByte(h, static_cast<uint8_t>((v >> 8u) & 0xFFu));
  h = Fnv1aMixByte(h, static_cast<uint8_t>((v >> 16u) & 0xFFu));
  h = Fnv1aMixByte(h, static_cast<uint8_t>((v >> 24u) & 0xFFu));
  return h;
}

constexpr uint32_t Fnv1aMixStr(uint32_t h, const char *s, size_t len) noexcept {
  for (size_t i = 0; i < len; ++i) {
    h = Fnv1aMixByte(h, static_cast<uint8_t>(s[i]));
  }
  return h;
}

constexpr uint32_t Fnv1aMixCStr(uint32_t h, const char *s) noexcept {
  if (!s) return h;
  while (*s != '\0') {
    h = Fnv1aMixByte(h, static_cast<uint8_t>(*s));
    ++s;
  }
  return h;
}

template <typename T>
constexpr const char *RawPrettyTypeName() noexcept {
#if defined(__clang__) || defined(__GNUC__)
  return __PRETTY_FUNCTION__;
#else
  return "";
#endif
}

constexpr bool StartsWithAt(const char *s, size_t pos, size_t end,
                            const char *prefix, size_t plen) noexcept {
  if (pos + plen > end) return false;
  for (size_t i = 0; i < plen; ++i) {
    if (s[pos + i] != prefix[i]) return false;
  }
  return true;
}

constexpr uint32_t HashNormalizedPrettyName(uint32_t h,
                                            const char *pretty) noexcept {
  size_t len = 0u;
  while (pretty[len] != '\0') {
    ++len;
  }
  // Locate "T = " (common to both GCC "[with T = ...]" and Clang "[T = ...]").
  size_t start = 0u;
  bool found = false;
  for (size_t i = 0; i + 4u <= len; ++i) {
    if (pretty[i] == 'T' && pretty[i + 1] == ' ' && pretty[i + 2] == '=' &&
        pretty[i + 3] == ' ') {
      start = i + 4u;
      found = true;
      break;
    }
  }
  if (!found) {
    return Fnv1aMixStr(h, pretty, len);
  }
  size_t end = start;
  while (end < len && pretty[end] != ']' && pretty[end] != ';') {
    ++end;
  }
  while (start < end && pretty[start] == ' ') {
    ++start;
  }
  while (end > start && pretty[end - 1] == ' ') {
    --end;
  }
  if (StartsWithAt(pretty, start, end, "struct ", 7u)) {
    start += 7u;
  } else if (StartsWithAt(pretty, start, end, "class ", 6u)) {
    start += 6u;
  } else if (StartsWithAt(pretty, start, end, "enum ", 5u)) {
    start += 5u;
  }
  return Fnv1aMixStr(h, pretty + start, end - start);
}

template <typename...>
struct VoidT {
  using type = void;
};

template <typename T, typename = void>
struct SchemaVersionTraits {
  static constexpr uint32_t value = 0u;
};

template <typename T>
struct SchemaVersionTraits<
    T, typename VoidT<decltype(T::kSchemaVersion)>::type> {
  static constexpr uint32_t value = static_cast<uint32_t>(T::kSchemaVersion);
};

template <typename T, typename = void>
struct CustomTypeNameTraits {
  static constexpr uint32_t MixName(uint32_t h) noexcept {
    return HashNormalizedPrettyName(h, RawPrettyTypeName<T>());
  }
};

template <typename T>
struct CustomTypeNameTraits<T, typename VoidT<decltype(T::kTypeName)>::type> {
  static constexpr uint32_t MixName(uint32_t h) noexcept {
    return Fnv1aMixCStr(h, T::kTypeName);
  }
};

template <typename T>
struct TypeHashEval {
  static constexpr uint32_t Compute() noexcept {
    uint32_t h = 2166136261u;
    h = Fnv1aMixU32(h, static_cast<uint32_t>(sizeof(T)));
    h = Fnv1aMixU32(h, static_cast<uint32_t>(alignof(T)));
    h = Fnv1aMixU32(h, SchemaVersionTraits<T>::value);
    h = CustomTypeNameTraits<T>::MixName(h);
    return h == 0u ? 1u : h;
  }
  enum : uint32_t { kValue = Compute() };
};

}  // namespace detail

/// Compute deterministic non-zero 32-bit wire type hash for POD struct `T`.
/// Mixes sizeof(T), alignof(T), optional `T::kSchemaVersion`, and canonicalized
/// type name (or optional `T::kTypeName`). Always evaluated at compile time.
template <typename T>
constexpr uint32_t TypeHash() noexcept {
  return detail::TypeHashEval<T>::kValue;
}

// ============================================================================
// TopicConfig & BytesTopicConfig (De-DDS-ified Channel Configurations)
// ============================================================================

struct TopicConfig {
  uint32_t queue_depth{8u};
  TopicMode mode{TopicMode::kBroadcast};
  History history{History::kDefault};
  Scope scope{Scope::kProcess};
  bool enable_meta{false};

  /// 2-slot double-buffered latest-value channel (Rust `tokio::sync::watch` style).
  static constexpr TopicConfig Watch() noexcept {
    return TopicConfig{2u, TopicMode::kBroadcast, History::kLatest,
                       Scope::kProcess, false};
  }

  /// Lock-free 0-spin overwrite broadcast ring (`SlotPubSubRingCore`).
  static constexpr TopicConfig Broadcast(
      uint32_t depth = 8u, History hist = History::kLatest) noexcept {
    return TopicConfig{depth, TopicMode::kBroadcast, hist,
                       Scope::kProcess, false};
  }

  /// Multi-cursor stream supporting mixed `kOverwrite`/`kBackpressure` & groups.
  static constexpr TopicConfig Stream(
      uint32_t depth = 8u, History hist = History::kLatest) noexcept {
    return TopicConfig{depth, TopicMode::kStream, hist,
                       Scope::kProcess, false};
  }

  /// Strict lossless bounded queue with 0-subscriber retention & backpressure.
  static constexpr TopicConfig Queue(uint32_t depth = 8u) noexcept {
    return TopicConfig{depth, TopicMode::kQueue, History::kAll,
                       Scope::kProcess, false};
  }
};

struct BytesTopicConfig {
  size_t arena_bytes{65536u};
  uint32_t payload_align{64u};
  uint32_t max_payload_size{0u};
  TopicMode mode{TopicMode::kBroadcast};
  History history{History::kDefault};
  Scope scope{Scope::kProcess};
  bool enable_meta{false};

  static constexpr BytesTopicConfig Broadcast(
      size_t arena = 65536u, uint32_t align = 64u,
      History hist = History::kLatest) noexcept {
    return BytesTopicConfig{arena, align, 0u, TopicMode::kBroadcast, hist,
                            Scope::kProcess, false};
  }

  static constexpr BytesTopicConfig Stream(
      size_t arena = 65536u, uint32_t align = 64u,
      History hist = History::kLatest) noexcept {
    return BytesTopicConfig{arena, align, 0u, TopicMode::kStream, hist,
                            Scope::kProcess, false};
  }

  static constexpr BytesTopicConfig Queue(
      size_t arena = 65536u, uint32_t align = 64u) noexcept {
    return BytesTopicConfig{arena, align, 0u, TopicMode::kQueue,
                            History::kAll, Scope::kProcess, false};
  }
};

// ============================================================================
// Stack-Allocated TopicPath (Zero Heap Allocation for TopicGroup::operator[])
// ============================================================================

struct TopicPath {
  char buf[kMaxTopicLength + 1u]{};
  bool ok{false};

  const char *c_str() const noexcept { return buf; }
  bool valid() const noexcept { return ok; }

  static TopicPath MakeFromIndex(const char *prefix, uint32_t index) noexcept {
    TopicPath out{};
    if (!prefix) return out;
    size_t plen = ::strlen(prefix);
    while (plen > 1u && prefix[plen - 1u] == '/') {
      --plen;
    }
    char num_rev[16];
    size_t nlen = 0u;
    uint32_t v = index;
    do {
      num_rev[nlen++] = static_cast<char>('0' + (v % 10u));
      v /= 10u;
    } while (v != 0u);

    const size_t total = plen + 1u + nlen;
    if (total > kMaxTopicLength) {
      return out;
    }
    ::memcpy(out.buf, prefix, plen);
    out.buf[plen] = '/';
    for (size_t i = 0; i < nlen; ++i) {
      out.buf[plen + 1u + i] = num_rev[nlen - 1u - i];
    }
    out.buf[total] = '\0';
    out.ok = ValidateTopicName(out.buf);
    return out;
  }

  static TopicPath MakeFromKey(const char *prefix, const char *key) noexcept {
    TopicPath out{};
    if (!prefix || !key || key[0] == '\0') return out;
    size_t plen = ::strlen(prefix);
    while (plen > 1u && prefix[plen - 1u] == '/') {
      --plen;
    }
    const size_t klen = ::strlen(key);
    const size_t total = plen + 1u + klen;
    if (total > kMaxTopicLength) {
      return out;
    }
    ::memcpy(out.buf, prefix, plen);
    out.buf[plen] = '/';
    ::memcpy(out.buf + plen + 1u, key, klen);
    out.buf[total] = '\0';
    out.ok = ValidateTopicName(out.buf);
    return out;
  }
};

// ============================================================================
// Typed Fixed-Size Topic<T> & TopicGroup<T>
// ============================================================================

template <typename T>
struct Topic {
  static_assert(
      IsWireSafePod<T>::value,
      "umx::Topic<T> requires wire-safe POD struct T without pointers or "
      "function pointers (use <umx/codec_stl.h> for serializable non-trivial "
      "types, or <umx/local_channel.h> for process-local non-serializable "
      "objects)");

  using MessageType = T;

  const char *path;
  TopicConfig config;
  uint32_t type_hash;

  constexpr explicit Topic(const char *p, TopicConfig cfg = TopicConfig{},
                           uint32_t hash = TypeHash<T>()) noexcept
      : path(p), config(cfg), type_hash(hash) {}
};

/// Stack-bound concrete sub-topic produced by `TopicGroup<T>::operator[]`.
/// Inherits from `Topic<T>` so all `const Topic<T>&` APIs accept `group[i]`
/// directly via standard C++ template deduction with zero overload duplication.
template <typename T>
struct BoundTopic : Topic<T> {
  TopicPath path_buf;

  BoundTopic(const TopicPath &p, const TopicConfig &cfg,
             uint32_t hash) noexcept
      : Topic<T>(nullptr, cfg, hash), path_buf(p) {
    this->path = path_buf.valid() ? path_buf.c_str() : nullptr;
  }

  BoundTopic(const BoundTopic &other) noexcept
      : Topic<T>(nullptr, other.config, other.type_hash),
        path_buf(other.path_buf) {
    this->path = path_buf.valid() ? path_buf.c_str() : nullptr;
  }

  BoundTopic &operator=(const BoundTopic &other) noexcept {
    if (this != &other) {
      this->config = other.config;
      this->type_hash = other.type_hash;
      path_buf = other.path_buf;
      this->path = path_buf.valid() ? path_buf.c_str() : nullptr;
    }
    return *this;
  }

  const char *c_str() const noexcept { return path_buf.c_str(); }
  bool valid() const noexcept { return path_buf.valid(); }
};

namespace detail {

template <typename Int,
          typename std::enable_if<std::is_signed<Int>::value, int>::type = 0>
inline bool ToTopicIndex(Int v, uint32_t *out) noexcept {
  if (v < 0) return false;
  const uint64_t uv = static_cast<uint64_t>(v);
  if (uv > UINT32_MAX) return false;
  *out = static_cast<uint32_t>(uv);
  return true;
}

template <typename Int,
          typename std::enable_if<!std::is_signed<Int>::value, int>::type = 0>
inline bool ToTopicIndex(Int v, uint32_t *out) noexcept {
  const uint64_t uv = static_cast<uint64_t>(v);
  if (uv > UINT32_MAX) return false;
  *out = static_cast<uint32_t>(uv);
  return true;
}

}  // namespace detail

template <typename T>
struct TopicGroup {
  static_assert(
      IsWireSafePod<T>::value,
      "umx::TopicGroup<T> requires wire-safe POD struct T without pointers or "
      "function pointers");

  using MessageType = T;

  const char *prefix;
  TopicConfig config;
  uint32_t type_hash;

  constexpr explicit TopicGroup(const char *pfx,
                                TopicConfig cfg = TopicConfig{},
                                uint32_t hash = TypeHash<T>()) noexcept
      : prefix(pfx), config(cfg), type_hash(hash) {}

  template <typename Int,
            typename std::enable_if<std::is_integral<Int>::value &&
                                        !std::is_same<Int, bool>::value,
                                    int>::type = 0>
  BoundTopic<T> operator[](Int index) const noexcept {
    uint32_t idx = 0u;
    if (!detail::ToTopicIndex(index, &idx)) {
      return BoundTopic<T>(TopicPath{}, config, type_hash);
    }
    return BoundTopic<T>(TopicPath::MakeFromIndex(prefix, idx), config,
                         type_hash);
  }

  BoundTopic<T> operator[](const char *key) const noexcept {
    return BoundTopic<T>(TopicPath::MakeFromKey(prefix, key), config,
                         type_hash);
  }
};

// ============================================================================
// Variable-Length / Zero-Copy BytesTopic & BytesTopicGroup
// ============================================================================

struct BytesTopic {
  const char *path;
  BytesTopicConfig config;
  uint32_t type_hash;

  constexpr explicit BytesTopic(
      const char *p, BytesTopicConfig cfg = BytesTopicConfig{},
      uint32_t hash = 0u) noexcept
      : path(p), config(cfg), type_hash(hash) {}
};

struct BoundBytesTopic : BytesTopic {
  TopicPath path_buf;

  BoundBytesTopic(const TopicPath &p, const BytesTopicConfig &cfg,
                  uint32_t hash) noexcept
      : BytesTopic(nullptr, cfg, hash), path_buf(p) {
    this->path = path_buf.valid() ? path_buf.c_str() : nullptr;
  }

  BoundBytesTopic(const BoundBytesTopic &other) noexcept
      : BytesTopic(nullptr, other.config, other.type_hash),
        path_buf(other.path_buf) {
    this->path = path_buf.valid() ? path_buf.c_str() : nullptr;
  }

  BoundBytesTopic &operator=(const BoundBytesTopic &other) noexcept {
    if (this != &other) {
      this->config = other.config;
      this->type_hash = other.type_hash;
      path_buf = other.path_buf;
      this->path = path_buf.valid() ? path_buf.c_str() : nullptr;
    }
    return *this;
  }

  const char *c_str() const noexcept { return path_buf.c_str(); }
  bool valid() const noexcept { return path_buf.valid(); }
};

struct BytesTopicGroup {
  const char *prefix;
  BytesTopicConfig config;
  uint32_t type_hash;

  constexpr explicit BytesTopicGroup(
      const char *pfx, BytesTopicConfig cfg = BytesTopicConfig{},
      uint32_t hash = 0u) noexcept
      : prefix(pfx), config(cfg), type_hash(hash) {}

  template <typename Int,
            typename std::enable_if<std::is_integral<Int>::value &&
                                        !std::is_same<Int, bool>::value,
                                    int>::type = 0>
  BoundBytesTopic operator[](Int index) const noexcept {
    uint32_t idx = 0u;
    if (!detail::ToTopicIndex(index, &idx)) {
      return BoundBytesTopic(TopicPath{}, config, type_hash);
    }
    return BoundBytesTopic(TopicPath::MakeFromIndex(prefix, idx), config,
                           type_hash);
  }

  BoundBytesTopic operator[](const char *key) const noexcept {
    return BoundBytesTopic(TopicPath::MakeFromKey(prefix, key), config,
                           type_hash);
  }
};

// ============================================================================
// Pluggable Codec<T> Trait (Protobuf / Nanopb / FlatBuffers / MessagePack)
// ============================================================================

/// Specialize `umx::Codec<MyType>` for zero-extra-copy in-place encoding over
/// `BytesPublisher::PublishEncoded<MyType>` and `BytesSubscriber::TryRecvDecoded<MyType>`.
/// Required static members in user specialization:
///   - static constexpr Encoding kEncoding = ...;
///   - static constexpr uint32_t kTypeHash = ...;
///   - static size_t MaxEncodedSize(const MyType &msg) noexcept;
///   - static bool Encode(const MyType &msg, void *dst, size_t cap, uint32_t *out_len) noexcept;
///   - static bool Decode(const void *src, size_t len, MyType *out_msg) noexcept;
template <typename T, typename Enable>
struct Codec;

}  // namespace umx
