/**
 * @file topic_macros.h
 * Unified uORB-style topic declaration/definition macros shared between pure C11
 * (<umx/umx_c.h>) and C++17 (<umx/topic.h>), with lazy UMX_INIT(...) callbacks.
 *
 * Strict ISO C11 & C++17 compliant (zero GNU extensions, zero -Wshadow /
 * -Wmissing-variable-declarations warnings under -Werror -pedantic-errors).
 *
 * Place UMX_DECLARE_* and UMX_DEFINE_* at global scope for seamless C11/C++17
 * cross-TU symbol sharing:
 *   UMX_DECLARE_TOPIC(pid_param, PidParam);
 *   UMX_DEFINE_TOPIC(pid_param, PidParam, 1, UMX_INIT({1.0f, 0.1f, 0.0f}));
 *   UMX_DEFINE_TOPIC(telemetry, TelemetryFrame, 32, UMX_BACKPRESSURE);
 *   UMX_DECLARE_BYTES_TOPIC(cam_frame);
 *   UMX_DEFINE_BYTES_TOPIC(cam_frame, 256 * 1024, UMX_BACKPRESSURE);
 *   auto pub = umx::Advertise(UMX_ID(pid_param)); // C++17
 *   umx_topic_get(NULL, UMX_ID(pid_param), &p, sizeof(p)); // C11
 */

#pragma once

#include <umx/types.h>

#ifdef __cplusplus
#include <umx/detail/object_ops.h>
#include <umx/type_traits.h>
#else
#include <string.h>
#endif

/* ============================================================================
 * Strict ISO C11 / C++17 Preprocessor Dispatch Helpers
 * ========================================================================= */

#define UMX_PP_CAT_(a, b) a##b
#define UMX_PP_CAT(a, b) UMX_PP_CAT_(a, b)

#define UMX_PP_SECOND_(a, b, ...) b
#define UMX_PP_SECOND(...) UMX_PP_SECOND_(__VA_ARGS__, 0, 0)
#define UMX_PP_IS_PROBE(...) UMX_PP_SECOND(__VA_ARGS__, 0)
#define UMX_PP_PROBE() ~, 1

/* Wrap initial value (or lazy C/C++ callable) for optional UMX_INIT(...) slot. */
#define UMX_INIT(...) UMX_INIT_TAG_(__VA_ARGS__)

#define UMX_PP_CHECK_INIT_UMX_INIT_TAG_(...) UMX_PP_PROBE()
#define UMX_PP_IS_INIT(x) UMX_PP_IS_PROBE(UMX_PP_CAT(UMX_PP_CHECK_INIT_, x))
#define UMX_PP_STRIP_INIT_UMX_INIT_TAG_(...) __VA_ARGS__
#define UMX_PP_STRIP_INIT(x) UMX_PP_CAT(UMX_PP_STRIP_INIT_, x)

#define UMX_PP_NARG_(_1, _2, _3, _4, _5, N, ...) N
#define UMX_PP_NARG(...) UMX_PP_NARG_(__VA_ARGS__, 5, 4, 3, 2, 1)

#ifdef __cplusplus

namespace umx {

struct TopicConfig;
struct BytesTopicConfig;
template <typename T>
struct Topic;
struct BytesTopic;

namespace detail {

struct BytesTopicTag {};

template <typename T>
inline constexpr const struct umx_engine_ops_s *SelectEngineOps(
    uint32_t depth, uint32_t flags) noexcept {
  if constexpr (!IsWireSafePod<T>::value) {
    return (depth == 1u && flags == 0u) ? &umx_engine_snap_obj_ops
                                        : &umx_engine_mpmc_ring_ops;
  } else {
    if (depth == 1u && flags == 0u) {
      if constexpr (sizeof(T) <= 4u && alignof(T) <= 4u) {
        return &umx_engine_snap_u32_ops;
      } else {
        return &umx_engine_snap_pod_ops;
      }
    }
    return (flags == 0u) ? &umx_engine_slot_fixed_ops
                         : &umx_engine_mpmc_ring_ops;
  }
}

inline constexpr const struct umx_engine_ops_s *SelectBytesEngineOps(
    uint32_t flags) noexcept {
  return (flags == 0u) ? &umx_engine_slot_bytes_ops
                       : &umx_engine_mpmc_ring_ops;
}

template <typename T>
struct StaticTopicSelector {
  static constexpr ::umx::Topic<T> Make(
      const umx_topic_meta_t *m,
      const struct umx_engine_ops_s *ops) noexcept;
};

template <>
struct StaticTopicSelector<BytesTopicTag> {
  static constexpr ::umx::BytesTopic Make(
      const umx_topic_meta_t *m,
      const struct umx_engine_ops_s *ops) noexcept;
};

}  // namespace detail
}  // namespace umx

#define UMX_DECLARE_TOPIC(name, Type)                                         \
  extern const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name);                 \
  extern const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name); \
  using UMX_PP_CAT(umx_type_, name) = Type

#define UMX_DECLARE_BYTES_TOPIC(name)                                         \
  extern const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name);                 \
  extern const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name); \
  using UMX_PP_CAT(umx_type_, name) = ::umx::detail::BytesTopicTag

#define UMX_DETAIL_MAKE_THUNK(name, Type, ...)                     \
  static void UMX_PP_CAT(umx_init_thunk_, name)(void *dst) {       \
    ::umx::detail::InitConstruct<Type>(dst, __VA_ARGS__);          \
  }

#define UMX_DETAIL_DEFINE_TOPIC_RAW(name, Type, depth_, flags_, init_fn_)      \
  static_assert(::std::is_destructible<Type>::value,                           \
                "UMX topic Type must be destructible");                        \
  static_assert((depth_) >= 1u, "UMX topic depth must be >= 1");               \
  static_assert((depth_) > 1u ||                                               \
                    ((flags_) & (UMX_BACKPRESSURE | UMX_LOSSLESS)) != 0u ||    \
                    ::std::is_copy_constructible<Type>::value,                 \
                "UMX depth==1 snapshot requires copy-constructible Type");     \
  static_assert(((flags_) == 0u || (flags_) == UMX_BACKPRESSURE ||             \
                 (flags_) == UMX_LOSSLESS),                                    \
                "UMX topic flags must be 0, UMX_BACKPRESSURE, or UMX_LOSSLESS"); \
  static_assert(alignof(Type) <= 4096u,                                        \
                "UMX topic Type alignment must be <= 4096");                   \
  UMX_DECLARE_TOPIC(name, Type);                                               \
  const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name) = {                      \
      "/" #name,                                                               \
      ::umx::TypeHash<Type>(),                                                 \
      static_cast<uint32_t>(sizeof(Type)),                                     \
      static_cast<uint32_t>(depth_),                                           \
      static_cast<uint16_t>(alignof(Type)),                                    \
      static_cast<uint8_t>(::umx::IsWireSafePod<Type>::value                   \
                               ? UMX_PAYLOAD_FIXED                             \
                               : UMX_PAYLOAD_OBJECT),                          \
      static_cast<uint8_t>((flags_) | UMX_DETAIL_META_STATIC_FLAG),            \
      (init_fn_)};                                                             \
  const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name) =         \
      ::umx::detail::SelectEngineOps<Type>(static_cast<uint32_t>(depth_),      \
                                           static_cast<uint32_t>(flags_))

#define UMX_DETAIL_DEFINE_BYTES_2(name, arena_) \
  UMX_DETAIL_DEFINE_BYTES_3(name, arena_, 0u)

#define UMX_DETAIL_DEFINE_BYTES_3(name, arena_, flags_)                       \
  static_assert((arena_) > 0u && (arena_) <= (1u << 29u),                     \
                "UMX bytes arena_bytes must be in (0, 512 MiB]");              \
  static_assert(((flags_) == 0u || (flags_) == UMX_BACKPRESSURE ||            \
                 (flags_) == UMX_LOSSLESS),                                   \
                "UMX bytes topic flags must be 0, UMX_BACKPRESSURE, or UMX_LOSSLESS"); \
  UMX_DECLARE_BYTES_TOPIC(name);                                              \
  const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name) = {                     \
      "/" #name,                                                              \
      0u,                                                                     \
      0u,                                                                     \
      static_cast<uint32_t>(arena_),                                          \
      8u,                                                                     \
      static_cast<uint8_t>(UMX_PAYLOAD_BYTES),                                \
      static_cast<uint8_t>((flags_) | UMX_DETAIL_META_STATIC_FLAG),           \
      nullptr};                                                               \
  const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name) =        \
      ::umx::detail::SelectBytesEngineOps(static_cast<uint32_t>(flags_))

#define UMX_ID(name)                                                       \
  (::umx::detail::StaticTopicSelector<UMX_PP_CAT(umx_type_, name)>::Make(  \
      &UMX_PP_CAT(umx_topic_, name), UMX_PP_CAT(umx_engine_, name)))

#else /* Pure C11 */

#define UMX_DECLARE_TOPIC(name, Type)                                         \
  extern const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name);                 \
  extern const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name)

#define UMX_DECLARE_BYTES_TOPIC(name)                                         \
  extern const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name);                 \
  extern const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name)

#define UMX_DETAIL_MAKE_THUNK(name, Type, ...) \
  static void UMX_PP_CAT(umx_init_thunk_, name)(void *dst) { \
    Type umx_init_val_ = __VA_ARGS__;                        \
    memcpy(dst, &umx_init_val_, sizeof(umx_init_val_));      \
  }

#define UMX_DETAIL_DEFINE_TOPIC_RAW(name, Type, depth_, flags_, init_fn_)      \
  _Static_assert((depth_) >= 1u, "UMX topic depth must be >= 1");              \
  _Static_assert(((flags_) == 0u || (flags_) == UMX_BACKPRESSURE ||            \
                  (flags_) == UMX_LOSSLESS),                                   \
                 "UMX topic flags must be 0, UMX_BACKPRESSURE, or UMX_LOSSLESS"); \
  _Static_assert(_Alignof(Type) <= 4096u,                                      \
                 "UMX topic Type alignment must be <= 4096");                  \
  UMX_DECLARE_TOPIC(name, Type);                                               \
  const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name) = {                      \
      "/" #name,                                                               \
      0u,                                                                      \
      (uint32_t)sizeof(Type),                                                  \
      (uint32_t)(depth_),                                                      \
      (uint16_t)_Alignof(Type),                                                \
      (uint8_t)UMX_PAYLOAD_FIXED,                                              \
      (uint8_t)((flags_) | UMX_DETAIL_META_STATIC_FLAG),                       \
      (init_fn_)};                                                             \
  const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name) =         \
      ((uint32_t)(depth_) == 1u && (uint32_t)(flags_) == 0u)                   \
          ? ((sizeof(Type) <= 4u && _Alignof(Type) <= 4u)                      \
                 ? &umx_engine_snap_u32_ops                                    \
                 : &umx_engine_snap_pod_ops)                                   \
          : (((uint32_t)(flags_) == 0u) ? &umx_engine_slot_fixed_ops           \
                                        : &umx_engine_mpmc_ring_ops)

#define UMX_DETAIL_DEFINE_BYTES_2(name, arena_) \
  UMX_DETAIL_DEFINE_BYTES_3(name, arena_, 0u)

#define UMX_DETAIL_DEFINE_BYTES_3(name, arena_, flags_)                     \
  _Static_assert((arena_) > 0u && (arena_) <= (1u << 29u),                  \
                 "UMX bytes arena_bytes must be in (0, 512 MiB]");           \
  _Static_assert(((flags_) == 0u || (flags_) == UMX_BACKPRESSURE ||         \
                  (flags_) == UMX_LOSSLESS),                                \
                 "UMX bytes topic flags must be 0, UMX_BACKPRESSURE, or UMX_LOSSLESS"); \
  UMX_DECLARE_BYTES_TOPIC(name);                                            \
  const umx_topic_meta_t UMX_PP_CAT(umx_topic_, name) = {                   \
      "/" #name,                                                            \
      0u,                                                                   \
      0u,                                                                   \
      (uint32_t)(arena_),                                                   \
      8u,                                                                   \
      (uint8_t)UMX_PAYLOAD_BYTES,                                           \
      (uint8_t)((flags_) | UMX_DETAIL_META_STATIC_FLAG),                    \
      NULL};                                                                \
  const struct umx_engine_ops_s *const UMX_PP_CAT(umx_engine_, name) =      \
      ((uint32_t)(flags_) == 0u) ? &umx_engine_slot_bytes_ops               \
                                 : &umx_engine_mpmc_ring_ops

#define UMX_ID(name) (&UMX_PP_CAT(umx_topic_, name))

#endif /* __cplusplus */

#define UMX_DETAIL_DEF_3(name, Type, depth_) \
  UMX_DETAIL_DEFINE_TOPIC_RAW(name, Type, depth_, 0u, NULL)

#define UMX_DETAIL_DEF_4_0(name, Type, depth_, flags_) \
  UMX_DETAIL_DEFINE_TOPIC_RAW(name, Type, depth_, flags_, NULL)

#define UMX_DETAIL_DEF_4_1(name, Type, depth_, init_wrapped) \
  UMX_DETAIL_MAKE_THUNK(name, Type, UMX_PP_STRIP_INIT(init_wrapped)) \
  UMX_DETAIL_DEFINE_TOPIC_RAW(name, Type, depth_, 0u, UMX_PP_CAT(umx_init_thunk_, name))

#define UMX_DETAIL_DEF_4(name, Type, depth_, arg4) \
  UMX_PP_CAT(UMX_DETAIL_DEF_4_, UMX_PP_IS_INIT(arg4))(name, Type, depth_, arg4)

#define UMX_DETAIL_DEF_5(name, Type, depth_, flags_, init_wrapped) \
  UMX_DETAIL_MAKE_THUNK(name, Type, UMX_PP_STRIP_INIT(init_wrapped)) \
  UMX_DETAIL_DEFINE_TOPIC_RAW(name, Type, depth_, flags_, UMX_PP_CAT(umx_init_thunk_, name))

#define UMX_DEFINE_TOPIC(...) \
  UMX_PP_CAT(UMX_DETAIL_DEF_, UMX_PP_NARG(__VA_ARGS__))(__VA_ARGS__)

#define UMX_DEFINE_BYTES_TOPIC(...) \
  UMX_PP_CAT(UMX_DETAIL_DEFINE_BYTES_, UMX_PP_NARG(__VA_ARGS__))(__VA_ARGS__)
