/**
 * @file object_ops.h
 * Internal type-erased C++ object lifecycle table and lazy UMX_INIT
 * placement-new constructor helpers (zero STL containers, zero RTTI,
 * zero exceptions, zero Flash bloat).
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <new>
#include <type_traits>
#include <utility>

#include <umx/type_traits.h>

namespace umx {
namespace detail {

struct ObjectTypeOps {
  void (*copy_construct)(void *dst, const void *src) noexcept;
  void (*move_construct)(void *dst, void *src) noexcept;
  void (*copy_assign)(void *dst, const void *src) noexcept;
  void (*move_assign)(void *dst, void *src) noexcept;
  void (*destroy)(void *obj) noexcept;
  void (*destroy_range)(void *raw, size_t count) noexcept;
  bool is_copyable;
  bool is_movable;
};

template <typename T>
void CopyConstructObjFn(void *dst, const void *src) noexcept {
  ::new (dst) T(*static_cast<const T *>(src));
}

template <typename T>
void MoveConstructObjFn(void *dst, void *src) noexcept {
  ::new (dst) T(std::move(*static_cast<T *>(src)));
}

template <typename T>
void CopyAssignObjFn(void *dst, const void *src) noexcept {
  if constexpr (std::is_copy_assignable<T>::value) {
    *static_cast<T *>(dst) = *static_cast<const T *>(src);
  } else {
    static_cast<T *>(dst)->~T();
    ::new (dst) T(*static_cast<const T *>(src));
  }
}

template <typename T>
void MoveAssignObjFn(void *dst, void *src) noexcept {
  if constexpr (std::is_move_assignable<T>::value) {
    *static_cast<T *>(dst) = std::move(*static_cast<T *>(src));
  } else {
    static_cast<T *>(dst)->~T();
    ::new (dst) T(std::move(*static_cast<T *>(src)));
  }
}

template <typename T>
void DestroyObjFn(void *obj) noexcept {
  static_cast<T *>(obj)->~T();
}

template <typename T>
void DestroyRangeObjFn(void *raw, size_t count) noexcept {
  auto *arr = static_cast<T *>(raw);
  for (size_t i = 0u; i < count; ++i) {
    arr[i].~T();
  }
}

template <typename T>
constexpr ObjectTypeOps MakeObjectTypeOpsImpl() noexcept {
  constexpr bool kCopyCtor = std::is_copy_constructible<T>::value;
  constexpr bool kMoveCtor = std::is_move_constructible<T>::value;
  constexpr bool kCopyAssign = std::is_copy_assignable<T>::value || kCopyCtor;
  constexpr bool kMoveAssign = std::is_move_assignable<T>::value || kMoveCtor;
  constexpr bool kTrivialDtor = std::is_trivially_destructible<T>::value;

  ObjectTypeOps ops{};
  if constexpr (kCopyCtor) {
    ops.copy_construct = &CopyConstructObjFn<T>;
  }
  if constexpr (kMoveCtor) {
    ops.move_construct = &MoveConstructObjFn<T>;
  }
  if constexpr (kCopyAssign) {
    ops.copy_assign = &CopyAssignObjFn<T>;
  }
  if constexpr (kMoveAssign) {
    ops.move_assign = &MoveAssignObjFn<T>;
  }
  if constexpr (!kTrivialDtor) {
    ops.destroy = &DestroyObjFn<T>;
    ops.destroy_range = &DestroyRangeObjFn<T>;
  }
  ops.is_copyable = kCopyCtor;
  ops.is_movable = kMoveCtor;
  return ops;
}

template <typename T>
struct ObjectTypeOpsStorage {
  static constexpr ObjectTypeOps kOps = MakeObjectTypeOpsImpl<T>();
};

template <typename T>
constexpr ObjectTypeOps ObjectTypeOpsStorage<T>::kOps;

/// Returns nullptr for wire-safe POD types (no type-erased ctors/dtors needed)
/// and a static .rodata vtable pointer for non-trivial / local-only types.
template <typename T>
constexpr const ObjectTypeOps *GetObjectTypeOps() noexcept {
  if constexpr (IsWireSafePod<T>::value) {
    return nullptr;
  } else {
    return &ObjectTypeOpsStorage<T>::kOps;
  }
}

// ============================================================================
// UMX_INIT(...) Placement-New Helpers (C++17)
// ============================================================================

template <typename T,
          typename std::enable_if<std::is_copy_constructible<T>::value,
                                  int>::type = 0>
inline void InitConstruct(void *dst, const T &val) noexcept {
  ::new (dst) T(val);
}

template <typename T,
          typename std::enable_if<std::is_move_constructible<T>::value,
                                  int>::type = 0>
inline void InitConstruct(void *dst, T &&val) noexcept {
  ::new (dst) T(std::move(val));
}

template <typename T, typename Expr,
          typename std::enable_if<
              !std::is_same<typename std::decay<Expr>::type, T>::value,
              int>::type = 0>
inline void InitConstruct(void *dst, Expr &&expr) noexcept {
  if constexpr (std::is_invocable_r<T, Expr>::value) {
    ::new (dst) T(std::forward<Expr>(expr)());
  } else if constexpr (std::is_invocable<Expr, T *>::value &&
                       std::is_default_constructible<T>::value) {
    T *obj = ::new (dst) T{};
    std::forward<Expr>(expr)(obj);
  } else {
    ::new (dst) T(std::forward<Expr>(expr));
  }
}

}  // namespace detail
}  // namespace umx
