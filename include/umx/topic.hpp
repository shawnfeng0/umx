#ifndef UMX_TOPIC_HPP
#define UMX_TOPIC_HPP

#include <umx/umx.h>

#include <new>
#include <type_traits>
#include <utility>

namespace umx {

/** C++ status codes matching umx_err_t. */
enum class Err : int {
  kOk      = UMX_OK,
  kEmpty   = UMX_ERR_EMPTY,
  kFull    = UMX_ERR_FULL,
  kBusy    = UMX_ERR_BUSY,
  kTimeout = UMX_ERR_TIMEOUT,
  kInvalid = UMX_ERR_INVALID,
  kSize    = UMX_ERR_SIZE
};

/** Queue mode matching umx_mode_t (for Depth > 1 or BytesTopic). */
enum class Mode : uint16_t {
  kOverwrite = UMX_OVERWRITE,
  kLossless  = UMX_LOSSLESS,
  kCompeting = UMX_COMPETING
};

/** Initial read cursor position matching umx_start_t. */
enum class Start : int {
  kOldest = UMX_START_OLDEST,
  kTail   = UMX_START_TAIL
};

namespace detail {

inline constexpr Err ToErr(umx_err_t e) noexcept { return static_cast<Err>(e); }

template <typename T>
void CtorMove(void *dst, void *arg) noexcept {
  new (dst) T(std::move(*static_cast<T *>(arg)));
}

template <typename T>
void CtorCopy(void *dst, void *arg) noexcept {
  new (dst) T(*static_cast<const T *>(arg));
}

template <typename T>
void AssignMove(void *dst, void *src) noexcept {
  *static_cast<T *>(dst) = std::move(*static_cast<T *>(src));
}

template <typename T>
void AssignCopy(void *dst, void *src) noexcept {
  *static_cast<T *>(dst) = *static_cast<const T *>(src);
}

}  // namespace detail

/** Stack/member-embeddable typed channel supporting POD and non-POD/move-only C++ objects (zero heap). */
template <typename T, size_t Depth, Mode M = Mode::kOverwrite>
class Topic {
  static_assert(Depth >= 1u, "Depth must be >= 1");
  static_assert(Depth > 1u || M == Mode::kOverwrite, "State (Depth == 1) takes no queue mode");
  static constexpr bool kIsTrivial = std::is_trivially_copyable<T>::value;
  static_assert(Depth == 1u || kIsTrivial || M != Mode::kOverwrite,
                "Non-POD types are forbidden in Mode::kOverwrite");
  static_assert(kIsTrivial || M == Mode::kCompeting ||
                    (std::is_copy_constructible<T>::value && std::is_copy_assignable<T>::value),
                "State/Lossless non-POD requires copy-constructible and copy-assignable T");
  static_assert(kIsTrivial || M != Mode::kCompeting ||
                    (std::is_move_constructible<T>::value && std::is_move_assignable<T>::value),
                "Competing non-POD requires move-constructible and move-assignable T");

  static constexpr size_t kAlign  = (alignof(T) > 4u) ? alignof(T) : 4u;
  static constexpr size_t kStride = (Depth == 1u)
      ? UMX_ALIGN_UP(sizeof(T), kAlign)
      : UMX_ALIGN_UP(kAlign + sizeof(T), kAlign);
  static constexpr size_t kSlots  = (Depth == 1u) ? (kIsTrivial ? 2u : 3u) : Depth;
  static constexpr size_t kCap    = (Depth == 1u) ? kStride : (Depth * kStride);
  static_assert(Depth == 1u || kCap <= (UINTPTR_MAX / 4u), "cap_bytes exceeds UINTPTR_MAX / 4");

 public:
  using ValueType = T;

  Topic() noexcept {
    const uint16_t mflag = (Depth == 1u)
        ? (kIsTrivial ? UMX_FLAG_STATE_PP : UMX_FLAG_STATE_OBJ)
        : UMX_Q_FLAG_EX(static_cast<uint16_t>(M));
    desc_.ram            = &ram_;
    desc_.buf            = buf_;
    desc_.cap_bytes      = static_cast<umx_pos_t>(kCap);
    desc_.pos_mod        = (Depth == 1u) ? 0u : UMX_POS_MOD(kCap);
    desc_.elem_size      = static_cast<uint32_t>(sizeof(T));
    desc_.elem_align     = static_cast<uint16_t>(alignof(T));
    desc_.payload_offset = static_cast<uint16_t>(kAlign);
    desc_.flags          = static_cast<uint16_t>(mflag | (kIsTrivial ? 0u : static_cast<uint32_t>(UMX_FLAG_NON_POD)));
    desc_.reserved       = 0u;
    desc_.dtor           = kIsTrivial ? nullptr : &detail::DestroyObj<T>;
  }

  ~Topic() noexcept {
    if (!kIsTrivial) {
      umx_topic_destroy_nonpod_internal(&desc_);
    }
  }

  Topic(const Topic &)            = delete;
  Topic &operator=(const Topic &) = delete;
  Topic(Topic &&)                 = delete;
  Topic &operator=(Topic &&)      = delete;

  constexpr TopicTag<T> tag() const noexcept { return TopicTag<T>{&desc_}; }
  const umx_topic_t *raw() const noexcept { return &desc_; }
  operator const umx_topic_t *() const noexcept { return &desc_; }

 private:
  using RamType = std::conditional_t<
      Depth == 1u,
      std::conditional_t<kIsTrivial, umx_state_pp_ram_t, umx_state_obj_ram_t>,
      std::conditional_t<M == Mode::kOverwrite, umx_queue_ovw_ram_t, umx_queue_ram_t>>;

  umx_topic_t desc_{};
  RamType ram_{};
  alignas(kAlign) uint8_t buf_[kSlots * kStride]{};
};

/** Stack/member-embeddable variable-length byte ring channel (Bytes >= 8, 4 B aligned). */
template <size_t Bytes, Mode M = Mode::kOverwrite>
class BytesTopic {
  static_assert(Bytes >= 8u, "Bytes capacity must be >= 8");
  static constexpr size_t kCap = UMX_ALIGN_UP(Bytes, 4u);
  static_assert(kCap <= (UINTPTR_MAX / 4u), "cap_bytes exceeds UINTPTR_MAX / 4");

 public:
  BytesTopic() noexcept {
    desc_.ram            = &ram_;
    desc_.buf            = buf_;
    desc_.cap_bytes      = static_cast<umx_pos_t>(kCap);
    desc_.pos_mod        = UMX_POS_MOD(kCap);
    desc_.elem_size      = 0u;
    desc_.elem_align     = 4u;
    desc_.payload_offset = 4u;
    desc_.flags          = static_cast<uint16_t>(UMX_Q_FLAG_EX(static_cast<uint16_t>(M)) | UMX_FLAG_BYTES);
    desc_.reserved       = 0u;
    desc_.dtor           = nullptr;
  }

  BytesTopic(const BytesTopic &)            = delete;
  BytesTopic &operator=(const BytesTopic &) = delete;
  BytesTopic(BytesTopic &&)                 = delete;
  BytesTopic &operator=(BytesTopic &&)      = delete;

  constexpr BytesTag tag() const noexcept { return BytesTag{&desc_}; }
  const umx_topic_t *raw() const noexcept { return &desc_; }
  operator const umx_topic_t *() const noexcept { return &desc_; }

 private:
  using RamType = std::conditional_t<M == Mode::kOverwrite, umx_queue_ovw_ram_t, umx_queue_ram_t>;

  umx_topic_t desc_{};
  RamType ram_{};
  alignas(4) uint8_t buf_[kCap]{};
};

/** RAII zero-copy typed write reservation; auto-cancels (SKIP) on destruction if not sent. */
template <typename T>
class Loan {
 public:
  Loan() noexcept = default;
  ~Loan() noexcept { Cancel(); }

  Loan(const Loan &)            = delete;
  Loan &operator=(const Loan &) = delete;
  Loan(Loan &&other) noexcept : raw_(other.raw_) { other.raw_ = UMX_LOAN_INIT; }
  Loan &operator=(Loan &&other) noexcept {
    if (this != &other) {
      Cancel();
      raw_       = other.raw_;
      other.raw_ = UMX_LOAN_INIT;
    }
    return *this;
  }

  T *data() noexcept { return static_cast<T *>(raw_.payload); }
  T &operator*() noexcept { return *data(); }
  T *operator->() noexcept { return data(); }
  Err Send() noexcept { return detail::ToErr(umx_loan_send(&raw_, static_cast<uint32_t>(sizeof(T)))); }
  void Cancel() noexcept { (void)umx_loan_cancel(&raw_); }
  bool valid() const noexcept { return raw_.topic != nullptr && raw_.payload != nullptr; }

 private:
  template <typename U>
  friend class Publisher;
  umx_loan_t raw_ = UMX_LOAN_INIT;
};

/** RAII zero-copy variable-length write reservation; Send(actual_len) shrinks unused tail. */
class BytesLoan {
 public:
  BytesLoan() noexcept = default;
  ~BytesLoan() noexcept { Cancel(); }

  BytesLoan(const BytesLoan &)            = delete;
  BytesLoan &operator=(const BytesLoan &) = delete;
  BytesLoan(BytesLoan &&other) noexcept : raw_(other.raw_) { other.raw_ = UMX_LOAN_INIT; }
  BytesLoan &operator=(BytesLoan &&other) noexcept {
    if (this != &other) {
      Cancel();
      raw_       = other.raw_;
      other.raw_ = UMX_LOAN_INIT;
    }
    return *this;
  }

  uint8_t *data() noexcept { return static_cast<uint8_t *>(raw_.payload); }
  uint32_t capacity() const noexcept { return raw_.reserved; }
  Err Send(uint32_t actual_len) noexcept { return detail::ToErr(umx_loan_send(&raw_, actual_len)); }
  void Cancel() noexcept { (void)umx_loan_cancel(&raw_); }
  bool valid() const noexcept { return raw_.topic != nullptr && raw_.payload != nullptr; }

 private:
  friend class BytesPublisher;
  umx_loan_t raw_ = UMX_LOAN_INIT;
};

/** RAII pinned zero-copy read view (max 1 active per Subscriber; release before next recv/close/move). */
template <typename T>
class View {
 public:
  View() noexcept = default;
  ~View() noexcept { Release(); }

  View(const View &)            = delete;
  View &operator=(const View &) = delete;
  View(View &&other) noexcept : raw_(other.raw_) { other.raw_ = UMX_VIEW_INIT; }
  View &operator=(View &&other) noexcept {
    if (this != &other) {
      Release();
      raw_       = other.raw_;
      other.raw_ = UMX_VIEW_INIT;
    }
    return *this;
  }

  const T *data() const noexcept { return static_cast<const T *>(raw_.payload); }
  const T &operator*() const noexcept { return *data(); }
  const T *operator->() const noexcept { return data(); }
  void Release() noexcept { (void)umx_view_release(&raw_); }
  bool valid() const noexcept { return raw_.sub != nullptr && raw_.payload != nullptr; }

 private:
  template <typename U>
  friend class Subscriber;
  umx_view_t raw_ = UMX_VIEW_INIT;
};

/** RAII pinned zero-copy variable-length read view (auto-releases on destruction). */
class BytesView {
 public:
  BytesView() noexcept = default;
  ~BytesView() noexcept { Release(); }

  BytesView(const BytesView &)            = delete;
  BytesView &operator=(const BytesView &) = delete;
  BytesView(BytesView &&other) noexcept : raw_(other.raw_) { other.raw_ = UMX_VIEW_INIT; }
  BytesView &operator=(BytesView &&other) noexcept {
    if (this != &other) {
      Release();
      raw_       = other.raw_;
      other.raw_ = UMX_VIEW_INIT;
    }
    return *this;
  }

  const uint8_t *data() const noexcept { return static_cast<const uint8_t *>(raw_.payload); }
  uint32_t size() const noexcept { return raw_.len; }
  void Release() noexcept { (void)umx_view_release(&raw_); }
  bool valid() const noexcept { return raw_.sub != nullptr && raw_.payload != nullptr; }

 private:
  friend class BytesSubscriber;
  umx_view_t raw_ = UMX_VIEW_INIT;
};

/** RAII typed publisher; Emplace builds non-POD objects in-place without stack intermediates. */
template <typename T>
class Publisher {
 public:
  Publisher() noexcept = default;
  explicit Publisher(TopicTag<T> tag) noexcept { (void)umx_open_pub(tag.ptr, &raw_); }
  ~Publisher() noexcept { (void)Close(); }

  Publisher(const Publisher &)            = delete;
  Publisher &operator=(const Publisher &) = delete;
  Publisher(Publisher &&other) noexcept : raw_(other.raw_) { other.raw_ = UMX_PUB_INIT; }
  Publisher &operator=(Publisher &&other) noexcept {
    if (this != &other) {
      (void)Close();
      raw_       = other.raw_;
      other.raw_ = UMX_PUB_INIT;
    }
    return *this;
  }

  Err Publish(const T &msg) noexcept {
    if constexpr (std::is_trivially_copyable<T>::value) {
      return detail::ToErr(umx_publish(&raw_, &msg, static_cast<uint32_t>(sizeof(T))));
    } else {
      static_assert(std::is_copy_constructible<T>::value, "Publish(const T&) requires copy-constructible T");
      return detail::ToErr(umx_publish_ctor_internal(&raw_, &detail::CtorCopy<T>, const_cast<T *>(&msg)));
    }
  }

  Err Publish(T &&msg) noexcept {
    if constexpr (std::is_trivially_copyable<T>::value) {
      return detail::ToErr(umx_publish(&raw_, &msg, static_cast<uint32_t>(sizeof(T))));
    } else {
      static_assert(std::is_move_constructible<T>::value, "Publish(T&&) requires move-constructible T");
      return detail::ToErr(umx_publish_ctor_internal(&raw_, &detail::CtorMove<T>, &msg));
    }
  }

  template <typename... Args>
  Err Emplace(Args &&...args) noexcept {
    if constexpr (std::is_trivially_copyable<T>::value) {
      T tmp(std::forward<Args>(args)...);
      return detail::ToErr(umx_publish(&raw_, &tmp, static_cast<uint32_t>(sizeof(T))));
    } else {
      return EmplaceImpl(std::forward<Args>(args)...);
    }
  }

  Err Loan(Loan<T> *out) noexcept {
    static_assert(std::is_trivially_copyable<T>::value, "Loan requires POD/trivially copyable T; use Emplace for non-POD");
    if (!out) return Err::kInvalid;
    return detail::ToErr(umx_loan(&raw_, static_cast<uint32_t>(sizeof(T)), &out->raw_));
  }

  bool valid() const noexcept { return raw_.topic != nullptr; }
  Err Close() noexcept { return detail::ToErr(umx_close_pub(&raw_)); }
  umx_pub_t *native_handle() noexcept { return &raw_; }

 private:
  template <typename... Args>
  Err EmplaceImpl(Args &&...args) noexcept {
    auto thunk = [&](void *dst) noexcept { new (dst) T(std::forward<Args>(args)...); };
    using Thunk = decltype(thunk);
    umx_ctor_fn_t cb = [](void *dst, void *arg) { (*static_cast<Thunk *>(arg))(dst); };
    return detail::ToErr(umx_publish_ctor_internal(&raw_, cb, &thunk));
  }

  umx_pub_t raw_ = UMX_PUB_INIT;
};

/** RAII variable-length byte publisher supporting Loan(max_len) + shrink-on-Send. */
class BytesPublisher {
 public:
  BytesPublisher() noexcept = default;
  explicit BytesPublisher(BytesTag tag) noexcept { (void)umx_open_pub(tag.ptr, &raw_); }
  ~BytesPublisher() noexcept { (void)Close(); }

  BytesPublisher(const BytesPublisher &)            = delete;
  BytesPublisher &operator=(const BytesPublisher &) = delete;
  BytesPublisher(BytesPublisher &&other) noexcept : raw_(other.raw_) { other.raw_ = UMX_PUB_INIT; }
  BytesPublisher &operator=(BytesPublisher &&other) noexcept {
    if (this != &other) {
      (void)Close();
      raw_       = other.raw_;
      other.raw_ = UMX_PUB_INIT;
    }
    return *this;
  }

  Err Publish(const void *data, uint32_t len) noexcept { return detail::ToErr(umx_publish(&raw_, data, len)); }
  Err Loan(uint32_t max_len, BytesLoan *out) noexcept {
    if (!out) return Err::kInvalid;
    return detail::ToErr(umx_loan(&raw_, max_len, &out->raw_));
  }
  bool valid() const noexcept { return raw_.topic != nullptr; }
  Err Close() noexcept { return detail::ToErr(umx_close_pub(&raw_)); }
  umx_pub_t *native_handle() noexcept { return &raw_; }

 private:
  umx_pub_t raw_ = UMX_PUB_INIT;
};

/** RAII movable typed subscriber; move fails/leaves raw_ pinned if View<T> is still active. Use native_handle() with umx_poll. */
template <typename T>
class Subscriber {
 public:
  Subscriber() noexcept = default;
  Subscriber(TopicTag<T> tag, Start s = Start::kOldest) noexcept {
    (void)umx_open_sub(tag.ptr, static_cast<umx_start_t>(s), &raw_);
  }
  ~Subscriber() noexcept { (void)Close(); }

  Subscriber(const Subscriber &)            = delete;
  Subscriber &operator=(const Subscriber &) = delete;
  Subscriber(Subscriber &&other) noexcept { (void)umx_sub_relocate_internal(&raw_, &other.raw_); }
  Subscriber &operator=(Subscriber &&other) noexcept {
    if (this != &other) {
      if (Close() == Err::kOk) {
        (void)umx_sub_relocate_internal(&raw_, &other.raw_);
      }
    }
    return *this;
  }

  Err TryRecv(T *dst) noexcept {
    if constexpr (std::is_trivially_copyable<T>::value) {
      return detail::ToErr(umx_try_recv(&raw_, dst, static_cast<uint32_t>(sizeof(T)), nullptr));
    } else {
      return detail::ToErr(umx_try_recv_copy_internal(&raw_, dst, CopyFn()));
    }
  }

  Err Recv(T *dst, int32_t timeout_ms) noexcept {
    if constexpr (std::is_trivially_copyable<T>::value) {
      return detail::ToErr(umx_recv(&raw_, dst, static_cast<uint32_t>(sizeof(T)), nullptr, timeout_ms));
    } else {
      return detail::ToErr(umx_recv_copy_internal(&raw_, dst, CopyFn(), timeout_ms));
    }
  }

  Err TryRecvView(View<T> *out) noexcept {
    if (!out) return Err::kInvalid;
    return detail::ToErr(umx_try_recv_view(&raw_, &out->raw_));
  }

  Err Wait(int32_t timeout_ms) const noexcept { return detail::ToErr(umx_wait(&raw_, timeout_ms)); }
  bool HasData() const noexcept { return umx_sub_has_data(&raw_); }
  uint32_t DroppedBytes() const noexcept { return umx_sub_dropped_bytes(&raw_); }
  bool valid() const noexcept { return raw_.topic != nullptr; }
  Err Close() noexcept { return detail::ToErr(umx_close_sub(&raw_)); }
  const umx_sub_t *native_handle() const noexcept { return &raw_; }

 private:
  umx_copy_fn_t CopyFn() const noexcept {
    if (raw_.topic != nullptr && (raw_.topic->flags & UMX_FLAG_QUEUE_COMPETING) != 0u) {
      if constexpr (std::is_move_assignable<T>::value) {
        return &detail::AssignMove<T>;
      }
      return nullptr;
    }
    if constexpr (std::is_copy_assignable<T>::value) {
      return &detail::AssignCopy<T>;
    }
    return nullptr;
  }

  umx_sub_t raw_ = UMX_SUB_INIT;
};

/** RAII movable variable-length byte subscriber; release BytesView before next recv, Close(), or move. */
class BytesSubscriber {
 public:
  BytesSubscriber() noexcept = default;
  BytesSubscriber(BytesTag tag, Start s = Start::kOldest) noexcept {
    (void)umx_open_sub(tag.ptr, static_cast<umx_start_t>(s), &raw_);
  }
  ~BytesSubscriber() noexcept { (void)Close(); }

  BytesSubscriber(const BytesSubscriber &)            = delete;
  BytesSubscriber &operator=(const BytesSubscriber &) = delete;
  BytesSubscriber(BytesSubscriber &&other) noexcept { (void)umx_sub_relocate_internal(&raw_, &other.raw_); }
  BytesSubscriber &operator=(BytesSubscriber &&other) noexcept {
    if (this != &other) {
      if (Close() == Err::kOk) {
        (void)umx_sub_relocate_internal(&raw_, &other.raw_);
      }
    }
    return *this;
  }

  Err TryRecv(void *dst, uint32_t dst_cap, uint32_t *out_len = nullptr) noexcept {
    return detail::ToErr(umx_try_recv(&raw_, dst, dst_cap, out_len));
  }
  Err Recv(void *dst, uint32_t dst_cap, uint32_t *out_len, int32_t timeout_ms) noexcept {
    return detail::ToErr(umx_recv(&raw_, dst, dst_cap, out_len, timeout_ms));
  }
  Err TryRecvView(BytesView *out) noexcept {
    if (!out) return Err::kInvalid;
    return detail::ToErr(umx_try_recv_view(&raw_, &out->raw_));
  }

  Err Wait(int32_t timeout_ms) const noexcept { return detail::ToErr(umx_wait(&raw_, timeout_ms)); }
  bool HasData() const noexcept { return umx_sub_has_data(&raw_); }
  uint32_t DroppedBytes() const noexcept { return umx_sub_dropped_bytes(&raw_); }
  bool valid() const noexcept { return raw_.topic != nullptr; }
  Err Close() noexcept { return detail::ToErr(umx_close_sub(&raw_)); }
  const umx_sub_t *native_handle() const noexcept { return &raw_; }

 private:
  umx_sub_t raw_ = UMX_SUB_INIT;
};

/** Open a Publisher against UMX_ID(name) or a local Topic/BytesTopic instance. */
template <typename T>
inline Publisher<T> Advertise(TopicTag<T> tag) noexcept { return Publisher<T>(tag); }
template <typename T, size_t Depth, Mode M>
inline Publisher<T> Advertise(const Topic<T, Depth, M> &t) noexcept { return Publisher<T>(t.tag()); }
inline BytesPublisher Advertise(BytesTag tag) noexcept { return BytesPublisher(tag); }
template <size_t Bytes, Mode M>
inline BytesPublisher Advertise(const BytesTopic<Bytes, M> &t) noexcept { return BytesPublisher(t.tag()); }

/** Open a Subscriber against UMX_ID(name) or a local Topic/BytesTopic instance. */
template <typename T>
inline Subscriber<T> Subscribe(TopicTag<T> tag, Start s = Start::kOldest) noexcept { return Subscriber<T>(tag, s); }
template <typename T, size_t Depth, Mode M>
inline Subscriber<T> Subscribe(const Topic<T, Depth, M> &t, Start s = Start::kOldest) noexcept { return Subscriber<T>(t.tag(), s); }
inline BytesSubscriber Subscribe(BytesTag tag, Start s = Start::kOldest) noexcept { return BytesSubscriber(tag, s); }
template <size_t Bytes, Mode M>
inline BytesSubscriber Subscribe(const BytesTopic<Bytes, M> &t, Start s = Start::kOldest) noexcept { return BytesSubscriber(t.tag(), s); }

/** Read the latest Depth == 1 State snapshot without opening a Subscriber (POD and copyable non-POD). */
template <typename T>
inline Err StateGet(TopicTag<T> tag, T *dst) noexcept {
  if constexpr (std::is_trivially_copyable<T>::value) {
    return detail::ToErr(umx_state_get(tag.ptr, dst, static_cast<uint32_t>(sizeof(T))));
  } else {
    static_assert(std::is_copy_assignable<T>::value, "StateGet non-POD requires copy-assignable T");
    return detail::ToErr(umx_state_get_copy_internal(tag.ptr, dst, &detail::AssignCopy<T>));
  }
}

template <typename T, size_t Depth, Mode M>
inline Err StateGet(const Topic<T, Depth, M> &t, T *dst) noexcept { return StateGet(t.tag(), dst); }

}  // namespace umx

#endif
