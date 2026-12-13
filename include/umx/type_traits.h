/**
 * @file type_traits.h
 * Compile-time type classification & TypeHash generation for UMX.
 *
 * Strictly zero STL containers, zero heap, zero RTTI, zero exceptions, and
 * ZERO user-facing field-declaration macros.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <type_traits>
#include <utility>

namespace umx {

// Forward declaration of pluggable Codec<T> trait (defined in <umx/topic.h>).
template <typename T, typename Enable = void>
struct Codec;

namespace detail {

template <typename...>
struct TraitsVoid {
  using type = void;
};

template <typename T>
using RemoveCvRefT = typename std::remove_cv<
    typename std::remove_reference<T>::type>::type;

/// True if `Codec<T>` has been specialized with `Encode`/`Decode`.
template <typename T, typename = void>
struct HasCodec : std::false_type {};

template <typename T>
struct HasCodec<
    T, typename TraitsVoid<decltype(&Codec<RemoveCvRefT<T>>::Encode),
                           decltype(&Codec<RemoveCvRefT<T>>::Decode)>::type>
    : std::true_type {};

}  // namespace detail

// ============================================================================
// Public Compile-Time Type Safety Classification
// ============================================================================

/// True iff `T` is a wire-safe POD suitable for zero-copy inline/SHM channels.
/// Non-trivial C++ objects (`!std::is_trivially_copyable` or non-standard-layout)
/// return false and route automatically to the zero-boilerplate Object engine.
template <typename T>
struct IsWireSafePod {
  using U = detail::RemoveCvRefT<T>;

  static constexpr bool Eval() noexcept {
    if constexpr (std::is_reference<T>::value || std::is_void<U>::value) {
      return false;
    } else if constexpr (std::is_array<U>::value) {
      return IsWireSafePod<typename std::remove_all_extents<U>::type>::value;
    } else {
      return std::is_trivially_copyable<U>::value &&
             std::is_standard_layout<U>::value &&
             !std::is_pointer<U>::value &&
             !std::is_member_pointer<U>::value &&
             !std::is_function<U>::value &&
             !std::is_null_pointer<U>::value;
    }
  }

  static constexpr bool value = Eval();
};

/// Customization point true iff `T` is a wire-safe POD or has a `Codec<T>`.
template <typename T, typename Enable = void>
struct IsSerializable {
  using U = detail::RemoveCvRefT<T>;
  static constexpr bool value =
      IsWireSafePod<U>::value || detail::HasCodec<U>::value;
};

#if __cplusplus >= 201703L
template <typename T>
inline constexpr bool kIsWireSafePod = IsWireSafePod<T>::value;

template <typename T>
inline constexpr bool kIsSerializable = IsSerializable<T>::value;
#endif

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

template <typename T, typename = void>
struct SchemaVersionTraits {
  static constexpr uint32_t value = 0u;
};

template <typename T>
struct SchemaVersionTraits<
    T, typename TraitsVoid<decltype(T::kSchemaVersion)>::type> {
  static constexpr uint32_t value = static_cast<uint32_t>(T::kSchemaVersion);
};

template <typename T, typename = void>
struct CustomTypeNameTraits {
  static constexpr uint32_t MixName(uint32_t h) noexcept {
    return HashNormalizedPrettyName(h, RawPrettyTypeName<T>());
  }
};

template <typename T>
struct CustomTypeNameTraits<T, typename TraitsVoid<decltype(T::kTypeName)>::type> {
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

/// Compute deterministic non-zero 32-bit type hash for type `T`.
/// Mixes sizeof(T), alignof(T), optional `T::kSchemaVersion`, and canonicalized
/// type name (or optional `T::kTypeName`). Always evaluated at compile time.
template <typename T>
constexpr uint32_t TypeHash() noexcept {
  return detail::TypeHashEval<T>::kValue;
}

}  // namespace umx
