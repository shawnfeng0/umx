#ifndef UMX_UMX_H
#define UMX_UMX_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/** Semantic version macros matching the CMake project version. */
#define UMX_VERSION_MAJOR  0
#define UMX_VERSION_MINOR  1
#define UMX_VERSION_PATCH  0
#define UMX_VERSION_NUMBER ((UMX_VERSION_MAJOR * 10000) + (UMX_VERSION_MINOR * 100) + UMX_VERSION_PATCH)

#ifdef __cplusplus
#include <atomic>
#include <cstddef>
#include <type_traits>
#define UMX_EXTERN_C       extern "C"
#define UMX_EXTERN_C_DEF   extern "C"
#define UMX_ATOMIC_U32     ::std::atomic<uint32_t>
#define UMX_ATOMIC_POS     ::std::atomic<umx_pos_t>
#define UMX_ATOMIC_UPTR    ::std::atomic<uintptr_t>
#define UMX_ATOMIC_INIT(v) { (v) }
#define UMX_ALIGNAS(a)     alignas(a)
#define UMX_ALIGNOF(T)     alignof(T)
#define UMX_STATIC_ASSERT(c, m) static_assert((c), m)
typedef ::std::max_align_t umx_max_align_t;
#else
#include <stdatomic.h>
#include <stdalign.h>
#define UMX_EXTERN_C       extern
#define UMX_EXTERN_C_DEF
#define UMX_ATOMIC_U32     _Atomic(uint32_t)
#define UMX_ATOMIC_POS     _Atomic(umx_pos_t)
#define UMX_ATOMIC_UPTR    _Atomic(uintptr_t)
#define UMX_ATOMIC_INIT(v) (v)
#define UMX_ALIGNAS(a)     _Alignas(a)
#define UMX_ALIGNOF(T)     _Alignof(T)
#define UMX_STATIC_ASSERT(c, m) _Static_assert((c), m)
typedef max_align_t        umx_max_align_t;
#endif

typedef uintptr_t umx_pos_t;

/** Status codes returned by UMX C11 functions (thread-context only; zero heap). */
typedef enum umx_err {
  UMX_OK          = 0,  /* Operation succeeded. */
  UMX_ERR_EMPTY   = -1, /* No unread message currently available. */
  UMX_ERR_FULL    = -2, /* Lossless/competing queue full; new write rejected without overwrite. */
  UMX_ERR_BUSY    = -3, /* Contention or pinned state blocks operation (State write race, pinned sub/view). */
  UMX_ERR_TIMEOUT = -4, /* Blocking wait/recv expired before data became ready. */
  UMX_ERR_INVALID = -5, /* NULL pointer, out-of-range arg, or unsupported mode operation (e.g. Loan on State/OVERWRITE). */
  UMX_ERR_SIZE    = -6  /* Payload length exceeds capacity/elem_size or dst_cap too small (out_len updated). */
} umx_err_t;

/** Initial read cursor position when opening a subscriber. */
typedef enum umx_start {
  UMX_START_OLDEST = 0, /* Replay oldest retained samples; required by UMX_COMPETING. */
  UMX_START_TAIL   = 1  /* Skip existing samples and read only future publishes (disallowed in UMX_COMPETING). */
} umx_start_t;

/** Queue behavior for depth > 1 or UMX_DEFINE_BYTES topics. */
typedef enum umx_mode {
  UMX_OVERWRITE = 0, /* Overwrite oldest frames when full; readers never block writers; Loan/View/non-POD disabled. */
  UMX_LOSSLESS  = 1, /* Retain with 0 subs (g0); return UMX_ERR_FULL when full; Loan/View & 1->0 floor advance enabled. */
  UMX_COMPETING = 2  /* Worker-pool competing CAS on g0; each message consumed once; supports move-only non-POD. */
} umx_mode_t;

typedef enum umx_topic_flags {
  UMX_FLAG_STATE_PP        = 1u << 0,
  UMX_FLAG_STATE_OBJ       = 1u << 1,
  UMX_FLAG_QUEUE_OVERWRITE = 1u << 2,
  UMX_FLAG_QUEUE_LOSSLESS  = 1u << 3,
  UMX_FLAG_QUEUE_COMPETING = 1u << 4,
  UMX_FLAG_BYTES           = 1u << 5,
  UMX_FLAG_NON_POD         = 1u << 6
} umx_topic_flags_t;

/** Timeout values (in milliseconds) accepted by umx_recv() and umx_wait(). */
#define UMX_NO_WAIT                0
#define UMX_WAIT_FOREVER           (-1)
#define UMX_MS(n)                  ((int32_t)(n))

#define UMX_PP_ACTIVE_MASK         0x00000001u
#define UMX_PP_WRITING_BIT         0x00000002u
#define UMX_PP_GEN_SHIFT           2u
#define UMX_PP_GEN_MASK            0x3FFFFFFFu

#define UMX_OBJ_ACTIVE_MASK        0x00000003u
#define UMX_OBJ_WRITING_BIT        0x00000004u
#define UMX_OBJ_CONSTRUCTED_SHIFT  3u
#define UMX_OBJ_CONSTRUCTED_MASK   0x00000007u
#define UMX_OBJ_GEN_SHIFT          6u
#define UMX_OBJ_GEN_MASK           0x03FFFFFFu

typedef struct umx_topic umx_topic_t;
typedef struct umx_sub umx_sub_t;
typedef struct umx_waker_reg umx_waker_reg_t;
typedef void (*umx_wake_fn_t)(void *ctx);

struct umx_topic {
  void      *ram;
  uint8_t   *buf;
  umx_pos_t  cap_bytes;
  umx_pos_t  pos_mod;
  uint32_t   elem_size;
  uint16_t   elem_align;
  uint16_t   payload_offset;
  uint16_t   flags;
  uint16_t   reserved;
  void     (*dtor)(void *);
};

typedef struct umx_state_pp_ram {
  UMX_ATOMIC_U32  ctrl;
  UMX_ATOMIC_UPTR waiters_head;
} umx_state_pp_ram_t;

typedef struct umx_state_obj_ram {
  UMX_ATOMIC_U32  ctrl;
  UMX_ATOMIC_U32  slot_refs[3];
  UMX_ATOMIC_UPTR waiters_head;
} umx_state_obj_ram_t;

typedef struct umx_queue_ram {
  UMX_ATOMIC_POS  write_pos;
  UMX_ATOMIC_POS  release_pos;
  UMX_ATOMIC_POS  evict_probe_pos;
  UMX_ATOMIC_POS  g0;
  umx_sub_t      *subs_head;
  UMX_ATOMIC_UPTR waiters_head;
} umx_queue_ram_t;

typedef struct umx_queue_ovw_ram {
  umx_queue_ram_t base;
  UMX_ATOMIC_POS  evict_pos;
} umx_queue_ovw_ram_t;

typedef struct umx_pub {
  const umx_topic_t *topic;
} umx_pub_t;

struct umx_sub {
  const umx_topic_t *topic;
  UMX_ATOMIC_POS     cons_pos;
  UMX_ATOMIC_UPTR    pin;
  UMX_ATOMIC_U32     dropped_bytes;
  umx_sub_t         *prev;
  umx_sub_t         *next;
};

typedef struct umx_loan_s {
  const umx_topic_t *topic;
  umx_pos_t          pos;
  uint32_t           reserved;
  void              *payload;
} umx_loan_t;

typedef struct umx_view {
  umx_sub_t   *sub;
  umx_pos_t    pos;
  uint32_t     len;
  const void  *payload;
} umx_view_t;

struct umx_waker_reg {
  const umx_topic_t *topic;
  umx_wake_fn_t      on_signal;
  void              *ctx;
  umx_waker_reg_t   *prev;
  umx_waker_reg_t   *next;
  uint8_t            signaled;
  uint8_t            attached;
  uint8_t            reserved[2];
};

/* Zero/safe initializers for caller-owned handles; close/cancel/release/detach are idempotent. */
#define UMX_PUB_INIT       { NULL }
#define UMX_SUB_INIT       { NULL, UMX_ATOMIC_INIT(0u), UMX_ATOMIC_INIT(0u), UMX_ATOMIC_INIT(0u), NULL, NULL }
#define UMX_LOAN_INIT      { NULL, 0u, 0u, NULL }
#define UMX_VIEW_INIT      { NULL, 0u, 0u, NULL }
#define UMX_WAKER_REG_INIT { NULL, NULL, NULL, NULL, NULL, 0u, 0u, { 0u, 0u } }

#ifdef __cplusplus
extern "C" {
#endif

/* Open/close publisher and subscriber handles against caller-owned storage (zero heap). */
umx_err_t umx_open_pub(const umx_topic_t *topic, umx_pub_t *out_pub);
umx_err_t umx_close_pub(umx_pub_t *pub);
umx_err_t umx_open_sub(const umx_topic_t *topic, umx_start_t start, umx_sub_t *out_sub);
umx_err_t umx_close_sub(umx_sub_t *sub);

/* Copy-based publish, non-blocking/blocking recv, and non-blocking State snapshot get (readers never block State writers; UMX_ERR_BUSY on write race). */
umx_err_t umx_publish(umx_pub_t *pub, const void *data, uint32_t len);
umx_err_t umx_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len);
umx_err_t umx_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len, int32_t timeout_ms);
umx_err_t umx_state_get(const umx_topic_t *topic, void *dst, uint32_t dst_cap);

/* Zero-copy loan/view (forbidden on State and UMX_OVERWRITE; <=1 active view per sub, release before next recv/close). */
umx_err_t umx_loan(umx_pub_t *pub, uint32_t max_len, umx_loan_t *out_loan);
umx_err_t umx_loan_send(umx_loan_t *loan, uint32_t actual_len);
umx_err_t umx_loan_cancel(umx_loan_t *loan);
umx_err_t umx_try_recv_view(umx_sub_t *sub, umx_view_t *out_view);
umx_err_t umx_view_release(umx_view_t *view);

/* Thread-context wait & edge-triggered waker hooks (detach reg before leaving scope; on_signal must not re-enter UMX). */
umx_err_t umx_wait(const umx_sub_t *sub, int32_t timeout_ms);
bool      umx_sub_has_data(const umx_sub_t *sub);
umx_err_t umx_attach_waker(const umx_sub_t *sub, umx_wake_fn_t on_signal, void *ctx, umx_waker_reg_t *reg);
umx_err_t umx_detach_waker(umx_waker_reg_t *reg);
umx_err_t umx_rearm_waker(umx_waker_reg_t *reg);

/* Cumulative overwritten ring bytes skipped past this UMX_OVERWRITE subscriber. */
uint32_t  umx_sub_dropped_bytes(const umx_sub_t *sub);

typedef void (*umx_ctor_fn_t)(void *dst, void *arg);
typedef void (*umx_copy_fn_t)(void *dst, void *src);

const umx_topic_t *umx_topic_init_internal(
    umx_topic_t *desc, void *ram, uint8_t *buf, size_t buf_bytes,
    uint32_t elem_size, uint16_t elem_align, size_t depth, uint16_t mode);
umx_err_t umx_sub_relocate_internal(umx_sub_t *dst, umx_sub_t *src);
umx_err_t umx_publish_ctor_internal(umx_pub_t *pub, umx_ctor_fn_t ctor, void *arg);
umx_err_t umx_try_recv_copy_internal(umx_sub_t *sub, void *dst, umx_copy_fn_t copy_fn);
umx_err_t umx_recv_copy_internal(umx_sub_t *sub, void *dst, umx_copy_fn_t copy_fn, int32_t timeout_ms);
umx_err_t umx_state_get_copy_internal(const umx_topic_t *topic, void *dst, umx_copy_fn_t copy_fn);
void      umx_topic_destroy_nonpod_internal(const umx_topic_t *topic);

#ifdef __cplusplus
}
#endif

#ifdef __cplusplus
namespace umx {
template <typename T>
struct TopicTag {
  using ValueType = T;
  const umx_topic_t *ptr;
  constexpr operator const umx_topic_t *() const noexcept { return ptr; }
};
struct BytesTag {
  const umx_topic_t *ptr;
  constexpr operator const umx_topic_t *() const noexcept { return ptr; }
};
namespace detail {
template <typename T>
void DestroyObj(void *p) noexcept { static_cast<T *>(p)->~T(); }
template <const umx_topic_t *TopicPtr, bool IsNonPod>
struct NonPodDtorGuard {};
template <const umx_topic_t *TopicPtr>
struct NonPodDtorGuard<TopicPtr, true> {
  constexpr NonPodDtorGuard() noexcept = default;
  ~NonPodDtorGuard() noexcept { umx_topic_destroy_nonpod_internal(TopicPtr); }
};
}  // namespace detail
}  // namespace umx
#endif

#define UMX_CAT_(a, b) a##b
#define UMX_CAT(a, b)  UMX_CAT_(a, b)
#define UMX_UNPACK_(...) __VA_ARGS__
#define UMX_UNPACK(x)    UMX_UNPACK_ x
#define UMX_ALIGN_UP(n, a) (((size_t)(n) + ((size_t)(a) - 1u)) & ~((size_t)(a) - 1u))
#define UMX_PAYLOAD_OFF(T) ((UMX_ALIGNOF(T) > 4u) ? UMX_ALIGNOF(T) : 4u)
#define UMX_STATE_STRIDE(T) UMX_ALIGN_UP(sizeof(T), UMX_PAYLOAD_OFF(T))
#define UMX_FRAME_STRIDE(T) UMX_ALIGN_UP(UMX_PAYLOAD_OFF(T) + sizeof(T), UMX_PAYLOAD_OFF(T))
#define UMX_POS_MOD(cap)    ((umx_pos_t)((UINTPTR_MAX / (umx_pos_t)(cap)) * (umx_pos_t)(cap)))
#define UMX_TOPIC_BUF_BYTES(T, d) \
  (((size_t)(d) == 1u) ? (2u * UMX_STATE_STRIDE(T)) : ((size_t)(d) * UMX_FRAME_STRIDE(T)))

#define UMX_IS_ONE_PROBE_1 ~, 1
#define UMX_SECOND_(a, b, ...) b
#define UMX_IS_ONE_CHECK_(...) UMX_SECOND_(__VA_ARGS__, 0, ~)
#define UMX_IS_ONE_EXPAND_(x)  UMX_IS_ONE_CHECK_(x)
#define UMX_IS_ONE(d)          UMX_IS_ONE_EXPAND_(UMX_CAT(UMX_IS_ONE_PROBE_, d))

#define UMX_NARG_(_1, _2, _3, _4, _5, _6, N, ...) N
#define UMX_NARG(...) UMX_NARG_(__VA_ARGS__, 6, 5, 4, 3, 2, 1, 0)

#define UMX_Q_RAM_0             umx_queue_ovw_ram_t
#define UMX_Q_RAM_1             umx_queue_ram_t
#define UMX_Q_RAM_2             umx_queue_ram_t
#define UMX_Q_RAM_UMX_OVERWRITE umx_queue_ovw_ram_t
#define UMX_Q_RAM_UMX_LOSSLESS  umx_queue_ram_t
#define UMX_Q_RAM_UMX_COMPETING umx_queue_ram_t
#define UMX_Q_FLAG_EX(m) \
  (((m) == UMX_OVERWRITE) ? UMX_FLAG_QUEUE_OVERWRITE : \
   (((m) == UMX_LOSSLESS) ? UMX_FLAG_QUEUE_LOSSLESS : UMX_FLAG_QUEUE_COMPETING))

#ifdef __cplusplus
#define UMX_DECL_TAG_TOPIC(name, Type) \
  typedef Type umx_type_##name; \
  typedef ::umx::TopicTag<Type> umx_tag_##name
#define UMX_DECL_TAG_BYTES(name) \
  typedef ::umx::BytesTag umx_tag_##name
#define UMX_ID(name) (umx_tag_##name{&umx_topic_##name})
#define UMX_GUARD_DECL(name, Type) \
  ; [[maybe_unused]] static const ::umx::detail::NonPodDtorGuard< \
      &umx_topic_##name, !::std::is_trivially_copyable<Type>::value> umx_dtor_##name{}
#else
#define UMX_DECL_TAG_TOPIC(name, Type) typedef Type umx_type_##name
#define UMX_DECL_TAG_BYTES(name)       typedef uint8_t umx_bytes_tag_stub_##name
#define UMX_ID(name)                   (&umx_topic_##name)
#define UMX_GUARD_DECL(name, Type)
#endif

/* Cross-TU topic contracts: UMX_DECLARE_TOPIC/BYTES in headers, UMX_DEFINE_TOPIC(name, T, d [,mode|UMX_INIT]) in 1 TU; pass UMX_ID(name) to APIs. */
#define UMX_DECLARE_TOPIC(name, Type) \
  UMX_DECL_TAG_TOPIC(name, Type); \
  UMX_EXTERN_C const umx_topic_t umx_topic_##name

#define UMX_DECLARE_BYTES(name) \
  UMX_DECL_TAG_BYTES(name); \
  UMX_EXTERN_C const umx_topic_t umx_topic_##name

/* Compile-time initial payload for POD State (depth == 1) topics only. */
#define UMX_INIT(...) UMX_INIT_TAG_, (__VA_ARGS__)

#define UMX_DEF_5(name, Type, depth, tag_, init_paren) \
  UMX_DECLARE_TOPIC(name, Type); \
  UMX_STATIC_ASSERT((depth) == 1u, "UMX_INIT is only valid for State (depth == 1)"); \
  UMX_DEF_STATE_INIT(name, Type, init_paren) \
  UMX_GUARD_DECL(name, Type)

#ifdef __cplusplus
#define UMX_DEF_STATE_INIT(name, Type, init_paren) \
  static_assert(::std::is_trivially_copyable<Type>::value, "UMX_INIT requires POD T"); \
  typedef struct { UMX_ALIGNAS(UMX_PAYLOAD_OFF(Type)) Type val; } umx_slot_##name##_t; \
  static umx_slot_##name##_t umx_buf_##name[2] = { { UMX_UNPACK(init_paren) } }; \
  static umx_state_pp_ram_t umx_ram_##name = { UMX_ATOMIC_INIT(1u << UMX_PP_GEN_SHIFT), UMX_ATOMIC_INIT(0u) }; \
  UMX_EXTERN_C const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, (uint8_t *)&umx_buf_##name[0], (umx_pos_t)UMX_STATE_STRIDE(Type), 0u, \
      (uint32_t)sizeof(Type), (uint16_t)UMX_ALIGNOF(Type), (uint16_t)UMX_PAYLOAD_OFF(Type), \
      (uint16_t)UMX_FLAG_STATE_PP, 0u, NULL }

#define UMX_DEF_3_1(name, Type, depth) \
  UMX_DECLARE_TOPIC(name, Type); \
  static_assert(::std::is_trivially_copyable<Type>::value || \
      (::std::is_copy_constructible<Type>::value && ::std::is_copy_assignable<Type>::value), \
      "State requires trivially copyable or copy-constructible/assignable T"); \
  typedef typename ::std::conditional< \
      ::std::is_trivially_copyable<Type>::value, umx_state_pp_ram_t, umx_state_obj_ram_t>::type umx_ram_t_##name; \
  static umx_ram_t_##name umx_ram_##name; \
  UMX_ALIGNAS(UMX_PAYLOAD_OFF(Type)) static uint8_t umx_buf_##name[ \
      (::std::is_trivially_copyable<Type>::value ? 2u : 3u) * UMX_STATE_STRIDE(Type)]; \
  UMX_EXTERN_C const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, umx_buf_##name, (umx_pos_t)UMX_STATE_STRIDE(Type), 0u, \
      (uint32_t)sizeof(Type), (uint16_t)UMX_ALIGNOF(Type), (uint16_t)UMX_PAYLOAD_OFF(Type), \
      (uint16_t)(::std::is_trivially_copyable<Type>::value ? UMX_FLAG_STATE_PP : (UMX_FLAG_STATE_OBJ | UMX_FLAG_NON_POD)), \
      0u, ::std::is_trivially_copyable<Type>::value ? NULL : &::umx::detail::DestroyObj<Type> } \
  UMX_GUARD_DECL(name, Type)

#define UMX_DEF_QUEUE_EX(name, Type, depth, m) \
  UMX_DECLARE_TOPIC(name, Type); \
  static_assert((depth) > 1u, "Queue depth must be > 1"); \
  static_assert(((m) == UMX_OVERWRITE) || ((m) == UMX_LOSSLESS) || ((m) == UMX_COMPETING), "Invalid queue mode"); \
  static_assert(::std::is_trivially_copyable<Type>::value || ((m) != UMX_OVERWRITE), "Non-POD forbidden in UMX_OVERWRITE"); \
  static_assert(::std::is_trivially_copyable<Type>::value || ((m) != UMX_LOSSLESS) || \
      (::std::is_copy_constructible<Type>::value && ::std::is_copy_assignable<Type>::value), \
      "UMX_LOSSLESS non-POD requires copyable T"); \
  static_assert(::std::is_trivially_copyable<Type>::value || ((m) != UMX_COMPETING) || \
      (::std::is_move_constructible<Type>::value && ::std::is_move_assignable<Type>::value), \
      "UMX_COMPETING non-POD requires movable T"); \
  static_assert(((size_t)(depth) * UMX_FRAME_STRIDE(Type)) <= (UINTPTR_MAX / 4u), "cap_bytes exceeds UINTPTR_MAX / 4"); \
  typedef typename ::std::conditional<(m) == UMX_OVERWRITE, umx_queue_ovw_ram_t, umx_queue_ram_t>::type umx_ram_t_##name; \
  static umx_ram_t_##name umx_ram_##name; \
  UMX_ALIGNAS(UMX_PAYLOAD_OFF(Type)) static uint8_t umx_buf_##name[(size_t)(depth) * UMX_FRAME_STRIDE(Type)]; \
  UMX_EXTERN_C const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, umx_buf_##name, (umx_pos_t)((size_t)(depth) * UMX_FRAME_STRIDE(Type)), \
      UMX_POS_MOD((size_t)(depth) * UMX_FRAME_STRIDE(Type)), \
      (uint32_t)sizeof(Type), (uint16_t)UMX_ALIGNOF(Type), (uint16_t)UMX_PAYLOAD_OFF(Type), \
      (uint16_t)(UMX_Q_FLAG_EX(m) | (::std::is_trivially_copyable<Type>::value ? 0u : (uint32_t)UMX_FLAG_NON_POD)), \
      0u, ::std::is_trivially_copyable<Type>::value ? NULL : &::umx::detail::DestroyObj<Type> } \
  UMX_GUARD_DECL(name, Type)

#define UMX_BYTES_RAM_T(bytes_name, m) \
  typename ::std::conditional<(m) == UMX_OVERWRITE, umx_queue_ovw_ram_t, umx_queue_ram_t>::type
#else
#define UMX_DEF_STATE_INIT(name, Type, init_paren) \
  typedef struct { UMX_ALIGNAS(UMX_PAYLOAD_OFF(Type)) Type val; } umx_slot_##name##_t; \
  static umx_slot_##name##_t umx_buf_##name[2] = { { UMX_UNPACK(init_paren) } }; \
  static umx_state_pp_ram_t umx_ram_##name = { UMX_ATOMIC_INIT(1u << UMX_PP_GEN_SHIFT), UMX_ATOMIC_INIT(0u) }; \
  const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, (uint8_t *)&umx_buf_##name[0], (umx_pos_t)UMX_STATE_STRIDE(Type), 0u, \
      (uint32_t)sizeof(Type), (uint16_t)UMX_ALIGNOF(Type), (uint16_t)UMX_PAYLOAD_OFF(Type), \
      (uint16_t)UMX_FLAG_STATE_PP, 0u, NULL }

#define UMX_DEF_3_1(name, Type, depth) \
  UMX_DECLARE_TOPIC(name, Type); \
  static umx_state_pp_ram_t umx_ram_##name; \
  UMX_ALIGNAS(UMX_PAYLOAD_OFF(Type)) static uint8_t umx_buf_##name[2u * UMX_STATE_STRIDE(Type)]; \
  const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, umx_buf_##name, (umx_pos_t)UMX_STATE_STRIDE(Type), 0u, \
      (uint32_t)sizeof(Type), (uint16_t)UMX_ALIGNOF(Type), (uint16_t)UMX_PAYLOAD_OFF(Type), \
      (uint16_t)UMX_FLAG_STATE_PP, 0u, NULL }

#define UMX_DEF_QUEUE_EX(name, Type, depth, m) \
  UMX_DECLARE_TOPIC(name, Type); \
  UMX_STATIC_ASSERT((depth) > 1u, "Queue depth must be > 1"); \
  UMX_STATIC_ASSERT(((size_t)(depth) * UMX_FRAME_STRIDE(Type)) <= (UINTPTR_MAX / 4u), "cap_bytes exceeds UINTPTR_MAX / 4"); \
  static UMX_CAT(UMX_Q_RAM_, m) umx_ram_##name; \
  UMX_ALIGNAS(UMX_PAYLOAD_OFF(Type)) static uint8_t umx_buf_##name[(size_t)(depth) * UMX_FRAME_STRIDE(Type)]; \
  const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, umx_buf_##name, (umx_pos_t)((size_t)(depth) * UMX_FRAME_STRIDE(Type)), \
      UMX_POS_MOD((size_t)(depth) * UMX_FRAME_STRIDE(Type)), \
      (uint32_t)sizeof(Type), (uint16_t)UMX_ALIGNOF(Type), (uint16_t)UMX_PAYLOAD_OFF(Type), \
      (uint16_t)UMX_Q_FLAG_EX(m), 0u, NULL }

#define UMX_BYTES_RAM_T(bytes_name, m) UMX_CAT(UMX_Q_RAM_, m)
#endif

#define UMX_DEF_3_0(name, Type, depth)       UMX_DEF_QUEUE_EX(name, Type, depth, UMX_OVERWRITE)
#define UMX_DEF_3(name, Type, depth)         UMX_CAT(UMX_DEF_3_, UMX_IS_ONE(depth))(name, Type, depth)
#define UMX_DEF_4(name, Type, depth, m)      UMX_DEF_QUEUE_EX(name, Type, depth, m)
#define UMX_DEFINE_TOPIC_(N, ...)            UMX_CAT(UMX_DEF_, N)(__VA_ARGS__)
#define UMX_DEFINE_TOPIC(...)                UMX_DEFINE_TOPIC_(UMX_NARG(__VA_ARGS__), __VA_ARGS__)

#define UMX_BYTES_3(name, bytes, m) \
  UMX_DECLARE_BYTES(name); \
  UMX_STATIC_ASSERT((size_t)(bytes) >= 8u, "Bytes capacity must be >= 8"); \
  UMX_STATIC_ASSERT(((m) == UMX_OVERWRITE) || ((m) == UMX_LOSSLESS) || ((m) == UMX_COMPETING), "Invalid bytes mode"); \
  UMX_STATIC_ASSERT(UMX_ALIGN_UP(bytes, 4u) <= (UINTPTR_MAX / 4u), "Bytes cap_bytes exceeds UINTPTR_MAX / 4"); \
  static UMX_BYTES_RAM_T(name, m) umx_ram_##name; \
  UMX_ALIGNAS(4) static uint8_t umx_buf_##name[UMX_ALIGN_UP(bytes, 4u)]; \
  UMX_EXTERN_C_DEF const umx_topic_t umx_topic_##name = { \
      &umx_ram_##name, umx_buf_##name, (umx_pos_t)UMX_ALIGN_UP(bytes, 4u), \
      UMX_POS_MOD(UMX_ALIGN_UP(bytes, 4u)), 0u, 4u, 4u, \
      (uint16_t)(UMX_Q_FLAG_EX(m) | UMX_FLAG_BYTES), 0u, NULL }

#define UMX_BYTES_2(name, bytes)             UMX_BYTES_3(name, bytes, UMX_OVERWRITE)
#define UMX_DEFINE_BYTES_(N, ...)            UMX_CAT(UMX_BYTES_, N)(__VA_ARGS__)
/* Variable-length byte ring topic definition: UMX_DEFINE_BYTES(name, bytes [, mode]). */
#define UMX_DEFINE_BYTES(...)                UMX_DEFINE_BYTES_(UMX_NARG(__VA_ARGS__), __VA_ARGS__)

/* Caller/struct-embedded zero-heap storage blocks; initialize once via UMX_TOPIC_INIT / UMX_BYTES_INIT before open. */
#define UMX_RAM_STORAGE_SIZE \
  ((sizeof(umx_state_pp_ram_t) > sizeof(umx_queue_ovw_ram_t)) \
       ? sizeof(umx_state_pp_ram_t) : sizeof(umx_queue_ovw_ram_t))
#define UMX_RAM_STORAGE_ALIGN \
  ((UMX_ALIGNOF(umx_state_pp_ram_t) > UMX_ALIGNOF(umx_queue_ovw_ram_t)) \
       ? UMX_ALIGNOF(umx_state_pp_ram_t) : UMX_ALIGNOF(umx_queue_ovw_ram_t))

#define UMX_TOPIC_STORAGE(Type, depth) \
  struct { \
    umx_topic_t _desc; \
    UMX_ALIGNAS(UMX_RAM_STORAGE_ALIGN) uint8_t _ram[UMX_RAM_STORAGE_SIZE]; \
    union { \
      uint32_t _align4; \
      Type _elem; \
      uint8_t _align_tag[UMX_ALIGNOF(Type)]; \
      uint8_t _depth_tag[((size_t)(depth) >= 1u) ? (size_t)(depth) : (size_t)-1]; \
      uint8_t _cap_chk[(UMX_TOPIC_BUF_BYTES(Type, depth) <= (UINTPTR_MAX / 4u)) ? 1u : (size_t)-1]; \
      uint8_t _buf[UMX_TOPIC_BUF_BYTES(Type, depth)]; \
    } _u; \
  }

#define UMX_BYTES_STORAGE(bytes) \
  struct { \
    umx_topic_t _desc; \
    UMX_ALIGNAS(UMX_ALIGNOF(umx_queue_ovw_ram_t)) uint8_t _ram[sizeof(umx_queue_ovw_ram_t)]; \
    union { \
      uint32_t _align4; \
      uint8_t _min_chk[((size_t)(bytes) >= 8u) ? 1u : (size_t)-1]; \
      uint8_t _cap_chk[(UMX_ALIGN_UP(bytes, 4u) <= (UINTPTR_MAX / 4u)) ? 1u : (size_t)-1]; \
      uint8_t _buf[UMX_ALIGN_UP(bytes, 4u)]; \
    } _u; \
  }

/* Returns const umx_topic_t* on success or NULL on invalid args (State requires UMX_OVERWRITE). */
#define UMX_TOPIC_INIT(st_ptr, mode) \
  ((st_ptr) == NULL ? NULL : umx_topic_init_internal( \
      &(st_ptr)->_desc, &(st_ptr)->_ram, (st_ptr)->_u._buf, sizeof((st_ptr)->_u._buf), \
      (uint32_t)sizeof((st_ptr)->_u._elem), (uint16_t)sizeof((st_ptr)->_u._align_tag), \
      sizeof((st_ptr)->_u._depth_tag), (uint16_t)(mode)))

#define UMX_BYTES_INIT(st_ptr, mode) \
  ((st_ptr) == NULL ? NULL : umx_topic_init_internal( \
      &(st_ptr)->_desc, &(st_ptr)->_ram, (st_ptr)->_u._buf, sizeof((st_ptr)->_u._buf), \
      0u, 4u, 0u, (uint16_t)(mode)))

#endif
