/**
 * @file node.h
 * Unified Node / Publisher<T> / Subscriber<T> / Loan<T> / Bytes / Raw APIs
 * for UMX (zero heap dynamic-bypass option, zero RTTI, C++17).
 */

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <atomic>
#include <new>
#include <type_traits>
#include <utility>

#include <umx/detail/object_ops.h>
#include <umx/topic.h>
#include <umx/type_traits.h>
#include <umx/types.h>
#include <umx/waker.h>

namespace umx {

constexpr const char *kDefaultDomainName = "default";

namespace detail {
struct ChannelBacking;
struct DomainContext;
class NotifyHub;
struct RawChannelConfig;
struct EngineAccess;
class LoanBase;
class PublisherBase;
class SubscriberBase;
struct NodeAccess;
struct SubOps;
}  // namespace detail

class Node;
class WaitItem;
class WakerRegistration;
template <typename T>
class Publisher;
template <typename T>
class Subscriber;
template <typename T>
class Loan;
class BytesLoan;
class BytesPublisher;
class BytesSubscriber;
class RawSubscriber;

// ============================================================================
// Node Options & Discovery Metadata
// ============================================================================

struct NodeOptions {
  const char *domain{kDefaultDomainName};
  DispatcherMode dispatcher_mode{DispatcherMode::kLazy};
  DispatcherOptions dispatcher{};
};

struct TopicInfo {
  const char *topic{nullptr};
  uint32_t type_hash{0u};
  uint32_t payload_size{0u};
  uint32_t payload_align{1u};
  uint32_t queue_depth{0u};
  PayloadKind payload_kind{PayloadKind::kFixed};
  Encoding encoding{Encoding::kRawPod};
  uint8_t flags{0u};
  uint16_t active_pubs{0u};
  uint16_t active_subs{0u};
};

// ============================================================================
// Zero-Copy Pinned BytesView
// ============================================================================

class BytesView {
 public:
  BytesView() noexcept = default;
  ~BytesView() noexcept { Reset(); }

  BytesView(const BytesView &) = delete;
  BytesView &operator=(const BytesView &) = delete;

  BytesView(BytesView &&other) noexcept { MoveFrom(other); }
  BytesView &operator=(BytesView &&other) noexcept {
    if (this != &other) {
      Reset();
      MoveFrom(other);
    }
    return *this;
  }

  bool valid() const noexcept { return data_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }

  const uint8_t *data() const noexcept { return data_; }
  const uint8_t *bytes() const noexcept { return data_; }
  uint32_t size() const noexcept { return size_; }
  const SampleMeta &meta() const noexcept { return meta_; }

  void Reset() noexcept;
  void Release() noexcept { Reset(); }

 private:
  friend class detail::SubscriberBase;
  friend struct detail::SubOps;
  friend struct detail::EngineAccess;
  friend class RawSubscriber;
  friend class BytesSubscriber;
  void MoveFrom(BytesView &other) noexcept;

  detail::ChannelBacking *backing_{nullptr};
  void *heap_buf_{nullptr};
  const uint8_t *data_{nullptr};
  void *mpmc_pin_{nullptr};
  uint32_t size_{0u};
  SampleMeta meta_{};
};

// ============================================================================
// Waitable Subscription Handle & Waker Registration Guard
// ============================================================================

class WaitItem {
 public:
  WaitItem() noexcept = default;
  template <typename T>
  explicit WaitItem(const Subscriber<T> &sub) noexcept;
  explicit WaitItem(const BytesSubscriber &sub) noexcept;
  explicit WaitItem(const RawSubscriber &sub) noexcept;

  bool valid() const noexcept;
  explicit operator bool() const noexcept { return valid(); }

 private:
  friend struct detail::NodeAccess;
  const detail::SubscriberBase *sub_{nullptr};
};

class WakerRegistration {
 public:
  WakerRegistration() noexcept;
  ~WakerRegistration() noexcept;

  WakerRegistration(const WakerRegistration &) = delete;
  WakerRegistration &operator=(const WakerRegistration &) = delete;
  WakerRegistration(WakerRegistration &&) = delete;
  WakerRegistration &operator=(WakerRegistration &&) = delete;

  template <typename T>
  umx_err Register(const Subscriber<T> &sub,
                   const umx_waker_t &waker,
                   bool wake_on_add = false) noexcept;

  inline umx_err Register(const BytesSubscriber &sub,
                          const umx_waker_t &waker,
                          bool wake_on_add = false) noexcept;
  inline umx_err Register(const RawSubscriber &sub,
                          const umx_waker_t &waker,
                          bool wake_on_add = false) noexcept;

  void Unregister() noexcept;

  bool active() const noexcept;
  bool valid() const noexcept { return active(); }

 private:
  friend struct detail::NodeAccess;
  friend struct detail::EngineAccess;
  friend class detail::SubscriberBase;
  umx_err RegisterBase(const detail::SubscriberBase &sub,
                       const umx_waker_t &waker,
                       bool wake_on_add = false) noexcept;

  static constexpr size_t kNodeStorageBytes =
      (sizeof(void *) == 4u) ? 48u : 80u;
  alignas(void *) uint8_t storage_[kNodeStorageBytes]{};
  detail::ChannelBacking *backing_{nullptr};
};

namespace detail {

// ============================================================================
// Internal Raw Channel Contract & Non-Template Endpoint Bases
// ============================================================================

struct RawChannelConfig {
  PayloadKind payload_kind{PayloadKind::kFixed};
  Encoding encoding{Encoding::kRawPod};
  uint32_t payload_size{0u};
  uint32_t payload_align{1u};
  uint32_t depth{0u}; /**< Queue depth (fixed/object) or arena_bytes (bytes) */
  uint32_t type_hash{0u};
  uint32_t flags{0u}; /**< 0, UMX_BACKPRESSURE, or UMX_LOSSLESS */
  const umx_topic_meta_t *static_meta{nullptr};
  const ObjectTypeOps *object_ops{nullptr};
  umx_init_fn_t init_fn{nullptr};
  const struct umx_engine_ops_s *engine_ops{nullptr};
};

class LoanBase {
 public:
  static constexpr size_t kSboBytes = 64u;

  LoanBase() noexcept = default;
  ~LoanBase() noexcept { Discard(); }

  LoanBase(const LoanBase &) = delete;
  LoanBase &operator=(const LoanBase &) = delete;
  LoanBase(LoanBase &&other) noexcept { MoveFrom(other); }
  LoanBase &operator=(LoanBase &&other) noexcept {
    if (this != &other) {
      Discard();
      MoveFrom(other);
    }
    return *this;
  }

  bool valid() const noexcept { return backing_ != nullptr && user_ptr_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return err_; }

  void *data() noexcept { return user_ptr_; }
  const void *data() const noexcept { return user_ptr_; }
  uint8_t *bytes() noexcept { return static_cast<uint8_t *>(user_ptr_); }
  uint32_t capacity() const noexcept { return capacity_; }

  void MarkConstructed(bool constructed) noexcept { constructed_ = constructed; }

  umx_err SendFixed() noexcept;
  umx_err SendVar(uint32_t actual_len) noexcept;
  umx_err SendObject() noexcept;
  void Discard() noexcept;

 private:
  enum Kind : uint8_t {
    kNone = 0u,
    kSnapU32 = 1u,
    kSnapPodDirect = 2u,
    kSnapPodStaged = 3u,
    kSnapObj = 4u,
    kSlotFixed = 5u,
    kSlotVar = 6u,
    kMpmcFixed = 7u,
    kMpmcVar = 8u,
    kObjRing = 9u,
  };

  friend struct EngineAccess;
  friend class PublisherBase;
  template <typename T>
  friend class umx::Loan;
  template <typename T>
  friend class umx::Publisher;
  friend class umx::BytesLoan;
  friend class umx::BytesPublisher;

  void MoveFrom(LoanBase &other) noexcept;
  void FinishSend(umx_err rc) noexcept;

  ChannelBacking *backing_{nullptr};
  void *user_ptr_{nullptr};
  void *heap_buf_{nullptr};
  uint32_t capacity_{0u};
  uint32_t frame_pos_{0u};
  uint32_t reserved_fb_{0u};
  uint32_t slot_idx_{0u};
  uint32_t slot_ver_{0u};
  umx_err err_{UMX_ERR_INVALID};
  uint8_t kind_{kNone};
  bool uses_sbo_{false};
  bool constructed_{false};
  alignas(16) uint8_t sbo_[kSboBytes]{};
};

class PublisherBase {
 public:
  PublisherBase() noexcept = default;
  ~PublisherBase() noexcept { Close(); }

  PublisherBase(const PublisherBase &) = delete;
  PublisherBase &operator=(const PublisherBase &) = delete;

  PublisherBase(PublisherBase &&other) noexcept
      : backing_(other.backing_), err_(other.err_) {
    other.backing_ = nullptr;
    other.err_ = UMX_ERR_INVALID;
  }
  PublisherBase &operator=(PublisherBase &&other) noexcept {
    if (this != &other) {
      Close();
      backing_ = other.backing_;
      err_ = other.err_;
      other.backing_ = nullptr;
      other.err_ = UMX_ERR_INVALID;
    }
    return *this;
  }

  bool valid() const noexcept { return backing_ != nullptr && err_ == UMX_OK; }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return err_; }
  void Close() noexcept;

  TopicInfo Info() const noexcept;
  PayloadKind payload_kind() const noexcept;
  uint32_t SubscriberCount() const noexcept { return Info().active_subs; }

  umx_err LoanFixed(LoanBase *out) noexcept;
  umx_err LoanObject(LoanBase *out) noexcept;
  umx_err LoanVar(uint32_t size, LoanBase *out) noexcept;

  umx_err PublishFixed(const void *data, size_t size) noexcept;
  umx_err PublishObject(void *src, bool is_move) noexcept;
  umx_err PublishObjectCopy(const void *src) noexcept {
    return PublishObject(const_cast<void *>(src), false);
  }
  umx_err PublishObjectMove(void *src) noexcept {
    return PublishObject(src, true);
  }
  umx_err PublishVar(const void *data, size_t size) noexcept;

 private:
  friend struct EngineAccess;
  friend class umx::Node;
  template <typename T>
  friend class umx::Publisher;
  friend class umx::BytesPublisher;

  ChannelBacking *backing_{nullptr};
  umx_err err_{UMX_ERR_INVALID};
};

class SubscriberBase {
 public:
  static constexpr size_t kMpmcGroupSlotBytes =
      (sizeof(void *) == 4u) ? 28u : 40u;

  SubscriberBase() noexcept = default;
  ~SubscriberBase() noexcept { Close(); }

  SubscriberBase(const SubscriberBase &) = delete;
  SubscriberBase &operator=(const SubscriberBase &) = delete;

  SubscriberBase(SubscriberBase &&other) noexcept { MoveFrom(other); }
  SubscriberBase &operator=(SubscriberBase &&other) noexcept {
    if (this != &other) {
      Close();
      MoveFrom(other);
    }
    return *this;
  }

  bool valid() const noexcept { return backing_ != nullptr && err_code_ == 0; }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return static_cast<umx_err>(err_code_); }
  void Close() noexcept;

  TopicInfo Info() const noexcept;
  PayloadKind payload_kind() const noexcept;

  bool HasData() const noexcept;
  uint32_t dropped_count() const noexcept;
  bool has_backpressure() const noexcept;

  umx_err WaitForData(int64_t timeout_ns = -1,
                      const std::atomic<bool> *cancel = nullptr) const noexcept;
  umx_err AttachWaker(const umx_waker_t &waker,
                      WakerRegistration *out_reg) const noexcept;

  umx_err TryRecvFixed(void *out, size_t size,
                       SampleMeta *meta_out = nullptr) noexcept;
  umx_err TryRecvLatestFixed(void *out, size_t size,
                             SampleMeta *meta_out = nullptr) noexcept;
  umx_err RecvFixed(void *out, size_t size, int64_t timeout_ns = -1,
                    SampleMeta *meta_out = nullptr,
                    const std::atomic<bool> *cancel = nullptr) noexcept;

  umx_err TryRecvObject(void *out, SampleMeta *meta_out = nullptr) noexcept;
  umx_err TryRecvLatestObject(void *out,
                              SampleMeta *meta_out = nullptr) noexcept;
  umx_err RecvObject(void *out, int64_t timeout_ns = -1,
                     SampleMeta *meta_out = nullptr,
                     const std::atomic<bool> *cancel = nullptr) noexcept;

  umx_err TryRecvConstructRaw(void *uninit_dst, SampleMeta *meta_out = nullptr,
                              bool latest_only = false) noexcept;

  umx_err TryRecvVarCopy(void *out, size_t buf_cap, uint32_t *out_len,
                         SampleMeta *meta_out = nullptr) noexcept;
  umx_err TryRecvLatestVarCopy(void *out, size_t buf_cap, uint32_t *out_len,
                               SampleMeta *meta_out = nullptr) noexcept;

  umx_err RecvVarCopy(void *out, size_t buf_cap, uint32_t *out_len,
                      int64_t timeout_ns = -1, SampleMeta *meta_out = nullptr,
                      const std::atomic<bool> *cancel = nullptr) noexcept;

  umx_err TryRecvVarView(BytesView *out) noexcept;
  umx_err TryRecvLatestVarView(BytesView *out) noexcept;
  umx_err RecvVarView(BytesView *out, int64_t timeout_ns = -1,
                      const std::atomic<bool> *cancel = nullptr) noexcept;

 private:
  friend class umx::Node;
  template <typename T>
  friend class umx::Subscriber;
  friend class umx::BytesSubscriber;
  friend class umx::RawSubscriber;
  friend class umx::WakerRegistration;
  friend struct NodeAccess;
  friend struct EngineAccess;
  friend struct SubOps;

  void MoveFrom(SubscriberBase &other) noexcept;
  void SetError(umx_err err) noexcept { err_code_ = static_cast<int16_t>(err); }

  ChannelBacking *backing_{nullptr};
  union State {
    struct {
      uint32_t next_seq;
      uint32_t dropped;
    } slot;
    struct {
      void *primary_pin;
      alignas(void *) uint8_t group_storage[kMpmcGroupSlotBytes];
    } mpmc;
  } state_{};
  int16_t err_code_{static_cast<int16_t>(UMX_ERR_INVALID)};
  uint8_t sub_flags_{0u};
};

}  // namespace detail

// ============================================================================
// Typed Zero-Copy Loan<T>, Publisher<T>, Subscriber<T>
// ============================================================================

template <typename T>
class Loan {
  static_assert(std::is_destructible<T>::value,
                "umx::Loan<T> requires destructible T");

 public:
  Loan() noexcept = default;
  ~Loan() noexcept = default;

  Loan(const Loan &) = delete;
  Loan &operator=(const Loan &) = delete;
  Loan(Loan &&) noexcept = default;
  Loan &operator=(Loan &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  T *get() noexcept { return static_cast<T *>(base_.data()); }
  const T *get() const noexcept { return static_cast<const T *>(base_.data()); }
  T *operator->() noexcept { return get(); }
  const T *operator->() const noexcept { return get(); }
  T &operator*() noexcept { return *get(); }
  const T &operator*() const noexcept { return *get(); }

  umx_err Send() noexcept {
    if constexpr (IsWireSafePod<T>::value) {
      return base_.SendFixed();
    } else {
      return base_.SendObject();
    }
  }

  void Discard() noexcept { base_.Discard(); }

 private:
  friend class Publisher<T>;
  detail::LoanBase base_{};
};

template <typename T>
class Publisher {
  static_assert(std::is_destructible<T>::value,
                "umx::Publisher<T> requires destructible T");

 public:
  Publisher() noexcept = default;
  ~Publisher() noexcept = default;

  Publisher(const Publisher &) = delete;
  Publisher &operator=(const Publisher &) = delete;
  Publisher(Publisher &&) noexcept = default;
  Publisher &operator=(Publisher &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }
  void Close() noexcept { base_.Close(); }
  TopicInfo Info() const noexcept { return base_.Info(); }
  uint32_t SubscriberCount() const noexcept { return base_.SubscriberCount(); }

  template <bool Copyable = std::is_copy_constructible<T>::value,
            typename std::enable_if<Copyable, int>::type = 0>
  umx_err Publish(const T &msg) noexcept {
    if constexpr (IsWireSafePod<T>::value) {
      return base_.PublishFixed(&msg, sizeof(T));
    } else {
      return base_.PublishObjectCopy(&msg);
    }
  }

  template <bool NonPodMovable = !IsWireSafePod<T>::value &&
                                 std::is_move_constructible<T>::value,
            typename std::enable_if<NonPodMovable, int>::type = 0>
  umx_err Publish(T &&msg) noexcept {
    return base_.PublishObjectMove(&msg);
  }

  template <typename... Args>
  umx_err Emplace(Args &&...args) noexcept {
    detail::LoanBase lb;
    if constexpr (IsWireSafePod<T>::value) {
      const umx_err rc = base_.LoanFixed(&lb);
      if (rc != UMX_OK) return rc;
      ::new (lb.data()) T(std::forward<Args>(args)...);
      return lb.SendFixed();
    } else {
      const umx_err rc = base_.LoanObject(&lb);
      if (rc != UMX_OK) return rc;
      ::new (lb.data()) T(std::forward<Args>(args)...);
      lb.MarkConstructed(true);
      return lb.SendObject();
    }
  }

  ::umx::Loan<T> Loan() noexcept {
    ::umx::Loan<T> out;
    if constexpr (IsWireSafePod<T>::value) {
      const umx_err rc = base_.LoanFixed(&out.base_);
      if (rc != UMX_OK) out.base_.err_ = rc;
    } else {
      static_assert(std::is_default_constructible<T>::value,
                    "Loan() on non-POD requires default-constructible T (use Emplace)");
      const umx_err rc = base_.LoanObject(&out.base_);
      if (rc != UMX_OK) {
        out.base_.err_ = rc;
      } else {
        ::new (out.base_.data()) T{};
        out.base_.MarkConstructed(true);
      }
    }
    return out;
  }

 private:
  friend class Node;
  detail::PublisherBase base_{};
};

template <typename T>
class Subscriber {
  static_assert(std::is_destructible<T>::value,
                "umx::Subscriber<T> requires destructible T");

 public:
  Subscriber() noexcept = default;
  ~Subscriber() noexcept = default;

  Subscriber(const Subscriber &) = delete;
  Subscriber &operator=(const Subscriber &) = delete;
  Subscriber(Subscriber &&) noexcept = default;
  Subscriber &operator=(Subscriber &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }
  void Close() noexcept { base_.Close(); }
  TopicInfo Info() const noexcept { return base_.Info(); }

  bool HasData() const noexcept { return base_.HasData(); }
  uint32_t dropped_count() const noexcept { return base_.dropped_count(); }
  bool has_backpressure() const noexcept { return base_.has_backpressure(); }

  umx_err WaitForData(int64_t timeout_ns = -1,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    return base_.WaitForData(timeout_ns, cancel);
  }
  umx_err AttachWaker(const umx_waker_t &waker,
                      WakerRegistration *out_reg) const noexcept {
    return base_.AttachWaker(waker, out_reg);
  }

  umx_err TryRecv(T *out, SampleMeta *meta_out = nullptr) noexcept {
    if constexpr (IsWireSafePod<T>::value) {
      return base_.TryRecvFixed(out, sizeof(T), meta_out);
    } else {
      return base_.TryRecvObject(out, meta_out);
    }
  }

  umx_err TryRecvLatest(T *out, SampleMeta *meta_out = nullptr) noexcept {
    if constexpr (IsWireSafePod<T>::value) {
      return base_.TryRecvLatestFixed(out, sizeof(T), meta_out);
    } else {
      return base_.TryRecvLatestObject(out, meta_out);
    }
  }

  umx_err Recv(T *out, int64_t timeout_ns = -1, SampleMeta *meta_out = nullptr,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    if constexpr (IsWireSafePod<T>::value) {
      return base_.RecvFixed(out, sizeof(T), timeout_ns, meta_out, cancel);
    } else {
      return base_.RecvObject(out, timeout_ns, meta_out, cancel);
    }
  }

 private:
  friend class Node;
  friend class WaitItem;
  friend class WakerRegistration;
  friend struct detail::NodeAccess;
  detail::SubscriberBase base_{};
};

// ============================================================================
// Variable-Length Zero-Copy Bytes & Dynamic Raw Handles
// ============================================================================

class BytesLoan {
 public:
  BytesLoan() noexcept = default;
  ~BytesLoan() noexcept = default;

  BytesLoan(const BytesLoan &) = delete;
  BytesLoan &operator=(const BytesLoan &) = delete;
  BytesLoan(BytesLoan &&) noexcept = default;
  BytesLoan &operator=(BytesLoan &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void *data() noexcept { return base_.data(); }
  const void *data() const noexcept { return base_.data(); }
  uint8_t *bytes() noexcept { return base_.bytes(); }
  uint32_t capacity() const noexcept { return base_.capacity(); }

  umx_err Send(size_t actual_len) noexcept {
    if (actual_len > static_cast<size_t>(UINT32_MAX)) {
      base_.Discard();
      return UMX_ERR_INVALID;
    }
    return base_.SendVar(static_cast<uint32_t>(actual_len));
  }

  void Discard() noexcept { base_.Discard(); }

 private:
  friend class BytesPublisher;
  detail::LoanBase base_{};
};

class BytesPublisher {
 public:
  BytesPublisher() noexcept = default;
  ~BytesPublisher() noexcept = default;

  BytesPublisher(const BytesPublisher &) = delete;
  BytesPublisher &operator=(const BytesPublisher &) = delete;
  BytesPublisher(BytesPublisher &&) noexcept = default;
  BytesPublisher &operator=(BytesPublisher &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }
  void Close() noexcept { base_.Close(); }
  TopicInfo Info() const noexcept { return base_.Info(); }
  uint32_t SubscriberCount() const noexcept { return base_.SubscriberCount(); }

  BytesLoan Loan(size_t size) noexcept {
    BytesLoan out;
    if (size > static_cast<size_t>(UINT32_MAX)) {
      out.base_.err_ = UMX_ERR_INVALID;
      return out;
    }
    const umx_err rc = base_.LoanVar(static_cast<uint32_t>(size), &out.base_);
    if (rc != UMX_OK) out.base_.err_ = rc;
    return out;
  }

  umx_err Publish(const void *data, size_t size) noexcept {
    return base_.PublishVar(data, size);
  }

  template <typename T>
  umx_err PublishEncoded(const T &msg) noexcept {
    static_assert(detail::HasCodec<T>::value,
                  "PublishEncoded<T> requires umx::Codec<T> specialization");
    const size_t max_sz = Codec<T>::MaxEncodedSize(msg);
    BytesLoan loan = Loan(max_sz);
    if (!loan.valid()) return loan.error();
    uint32_t actual_len = 0u;
    if (!Codec<T>::Encode(msg, loan.data(), loan.capacity(), &actual_len) ||
        actual_len > loan.capacity()) {
      loan.Discard();
      return UMX_ERR_INVALID;
    }
    return loan.Send(actual_len);
  }

 private:
  friend class Node;
  detail::PublisherBase base_{};
};

class BytesSubscriber {
 public:
  BytesSubscriber() noexcept = default;
  ~BytesSubscriber() noexcept = default;

  BytesSubscriber(const BytesSubscriber &) = delete;
  BytesSubscriber &operator=(const BytesSubscriber &) = delete;
  BytesSubscriber(BytesSubscriber &&) noexcept = default;
  BytesSubscriber &operator=(BytesSubscriber &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }
  void Close() noexcept { base_.Close(); }
  TopicInfo Info() const noexcept { return base_.Info(); }

  bool HasData() const noexcept { return base_.HasData(); }
  uint32_t dropped_count() const noexcept { return base_.dropped_count(); }
  bool has_backpressure() const noexcept { return base_.has_backpressure(); }

  umx_err WaitForData(int64_t timeout_ns = -1,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    return base_.WaitForData(timeout_ns, cancel);
  }
  umx_err AttachWaker(const umx_waker_t &waker,
                      WakerRegistration *out_reg) const noexcept {
    return base_.AttachWaker(waker, out_reg);
  }

  umx_err TryRecv(BytesView *out) noexcept { return base_.TryRecvVarView(out); }
  umx_err TryRecvLatest(BytesView *out) noexcept {
    return base_.TryRecvLatestVarView(out);
  }
  umx_err Recv(BytesView *out, int64_t timeout_ns = -1,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    return base_.RecvVarView(out, timeout_ns, cancel);
  }

  template <typename T>
  umx_err TryRecvDecoded(T *out_msg, SampleMeta *meta_out = nullptr) noexcept {
    static_assert(detail::HasCodec<T>::value,
                  "TryRecvDecoded<T> requires umx::Codec<T> specialization");
    if (!out_msg) return UMX_ERR_INVALID;
    BytesView view;
    const umx_err rc = TryRecv(&view);
    if (rc != UMX_OK) return rc;
    if (!Codec<T>::Decode(view.data(), view.size(), out_msg)) {
      return UMX_ERR_CORRUPTED;
    }
    if (meta_out) *meta_out = view.meta();
    return UMX_OK;
  }

  template <typename T>
  umx_err TryRecvLatestDecoded(T *out_msg,
                               SampleMeta *meta_out = nullptr) noexcept {
    static_assert(
        detail::HasCodec<T>::value,
        "TryRecvLatestDecoded<T> requires umx::Codec<T> specialization");
    if (!out_msg) return UMX_ERR_INVALID;
    BytesView view;
    const umx_err rc = TryRecvLatest(&view);
    if (rc != UMX_OK) return rc;
    if (!Codec<T>::Decode(view.data(), view.size(), out_msg)) {
      return UMX_ERR_CORRUPTED;
    }
    if (meta_out) *meta_out = view.meta();
    return UMX_OK;
  }

 private:
  friend class Node;
  friend class WaitItem;
  friend class WakerRegistration;
  friend struct detail::NodeAccess;
  detail::SubscriberBase base_{};
};

class RawSubscriber {
 public:
  RawSubscriber() noexcept = default;
  ~RawSubscriber() noexcept = default;

  RawSubscriber(const RawSubscriber &) = delete;
  RawSubscriber &operator=(const RawSubscriber &) = delete;
  RawSubscriber(RawSubscriber &&) noexcept = default;
  RawSubscriber &operator=(RawSubscriber &&) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }
  void Close() noexcept { base_.Close(); }

  TopicInfo Info() const noexcept { return base_.Info(); }
  PayloadKind payload_kind() const noexcept { return base_.payload_kind(); }
  bool HasData() const noexcept { return base_.HasData(); }
  uint32_t dropped_count() const noexcept { return base_.dropped_count(); }
  bool has_backpressure() const noexcept { return base_.has_backpressure(); }

  umx_err WaitForData(int64_t timeout_ns = -1,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    return base_.WaitForData(timeout_ns, cancel);
  }
  umx_err AttachWaker(const umx_waker_t &waker,
                      WakerRegistration *out_reg) const noexcept {
    return base_.AttachWaker(waker, out_reg);
  }

  umx_err TryRecv(void *out_buf, size_t buf_cap,
                  SampleMeta *meta_out = nullptr) noexcept {
    const PayloadKind k = base_.payload_kind();
    if (k == PayloadKind::kBytes) {
      return base_.TryRecvVarCopy(out_buf, buf_cap, nullptr, meta_out);
    }
    if (k == PayloadKind::kFixed) {
      return base_.TryRecvFixed(out_buf, buf_cap, meta_out);
    }
    return UMX_ERR_UNSUPPORTED;
  }

  umx_err TryRecv(void *out_buf, size_t buf_cap, uint32_t *out_len,
                  SampleMeta *meta_out = nullptr) noexcept {
    SampleMeta local_meta{};
    const umx_err rc = TryRecv(out_buf, buf_cap, &local_meta);
    if (rc == UMX_OK) {
      if (out_len) *out_len = local_meta.payload_len;
      if (meta_out) *meta_out = local_meta;
    }
    return rc;
  }

  umx_err TryRecvLatest(void *out_buf, size_t buf_cap,
                        SampleMeta *meta_out = nullptr) noexcept {
    const PayloadKind k = base_.payload_kind();
    if (k == PayloadKind::kBytes) {
      return base_.TryRecvLatestVarCopy(out_buf, buf_cap, nullptr, meta_out);
    }
    if (k == PayloadKind::kFixed) {
      return base_.TryRecvLatestFixed(out_buf, buf_cap, meta_out);
    }
    return UMX_ERR_UNSUPPORTED;
  }

  umx_err TryRecvLatest(void *out_buf, size_t buf_cap, uint32_t *out_len,
                        SampleMeta *meta_out = nullptr) noexcept {
    SampleMeta local_meta{};
    const umx_err rc = TryRecvLatest(out_buf, buf_cap, &local_meta);
    if (rc == UMX_OK) {
      if (out_len) *out_len = local_meta.payload_len;
      if (meta_out) *meta_out = local_meta;
    }
    return rc;
  }

  umx_err TryRecvView(BytesView *out) noexcept {
    return base_.TryRecvVarView(out);
  }
  umx_err TryRecvLatestView(BytesView *out) noexcept {
    return base_.TryRecvLatestVarView(out);
  }
  umx_err Recv(void *out_buf, size_t buf_cap, int64_t timeout_ns = -1,
               SampleMeta *meta_out = nullptr,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    const PayloadKind k = base_.payload_kind();
    if (k == PayloadKind::kBytes) {
      return base_.RecvVarCopy(out_buf, buf_cap, nullptr, timeout_ns, meta_out,
                               cancel);
    }
    if (k == PayloadKind::kFixed) {
      return base_.RecvFixed(out_buf, buf_cap, timeout_ns, meta_out, cancel);
    }
    return UMX_ERR_UNSUPPORTED;
  }

 private:
  friend class Node;
  friend class WaitItem;
  friend class WakerRegistration;
  friend struct detail::NodeAccess;
  detail::SubscriberBase base_{};
};

template <typename T>
inline WaitItem::WaitItem(const Subscriber<T> &sub) noexcept
    : sub_(&sub.base_) {}

inline WaitItem::WaitItem(const BytesSubscriber &sub) noexcept
    : sub_(&sub.base_) {}

inline WaitItem::WaitItem(const RawSubscriber &sub) noexcept
    : sub_(&sub.base_) {}

template <typename T>
inline umx_err WakerRegistration::Register(const Subscriber<T> &sub,
                                           const umx_waker_t &waker,
                                           bool wake_on_add) noexcept {
  return RegisterBase(sub.base_, waker, wake_on_add);
}

inline umx_err WakerRegistration::Register(const BytesSubscriber &sub,
                                           const umx_waker_t &waker,
                                           bool wake_on_add) noexcept {
  return RegisterBase(sub.base_, waker, wake_on_add);
}

inline umx_err WakerRegistration::Register(const RawSubscriber &sub,
                                           const umx_waker_t &waker,
                                           bool wake_on_add) noexcept {
  return RegisterBase(sub.base_, waker, wake_on_add);
}

// ============================================================================
// Node (Scoped Domain Coordinator & Factory)
// ============================================================================

class Node {
 public:
  using TopicListCallback = bool (*)(const TopicInfo *info, void *user_ctx);

  explicit Node(const NodeOptions &opts = NodeOptions{}) noexcept;
  ~Node() noexcept;

  Node(const Node &) = delete;
  Node &operator=(const Node &) = delete;
  Node(Node &&other) noexcept;
  Node &operator=(Node &&other) noexcept;

  bool valid() const noexcept { return domain_ != nullptr && err_ == UMX_OK; }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return err_; }
  const char *domain() const noexcept;
  DispatcherMode dispatcher_mode() const noexcept { return dispatcher_mode_; }
  void Close() noexcept;

  umx_err StartDispatcher(
      const DispatcherOptions &opts = DispatcherOptions{}) noexcept;
  void StopDispatcher() noexcept;
  umx_err DrainDispatcher() noexcept;
  bool dispatcher_running() const noexcept;
  NotifyStats notify_stats() const noexcept;

  // ---- Typed Topic<T> / BoundTopic<T> Advertise / Subscribe / Get ----

  template <typename T>
  Publisher<T> Advertise(const Topic<T> &topic) noexcept {
    Publisher<T> pub;
    const umx_err rc =
        OpenPublisherRaw(topic.name(), MakeTopicRawConfig(topic), &pub.base_);
    if (rc != UMX_OK) pub.base_.err_ = rc;
    return pub;
  }

  template <typename T>
  Publisher<T> Advertise(const BoundTopic<T> &bt) noexcept {
    return Advertise(static_cast<Topic<T>>(bt));
  }

  template <typename T>
  Publisher<T> Advertise(const char *path, TopicConfig cfg,
                         uint32_t type_hash = Topic<T>::kDefaultTypeHash) noexcept {
    return Advertise(Topic<T>(path, cfg, type_hash));
  }

  template <typename T>
  Subscriber<T> Subscribe(
      const Topic<T> &topic,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    Subscriber<T> sub;
    const umx_err rc = OpenSubscriberRaw(topic.name(), MakeTopicRawConfig(topic),
                                         opts, &sub.base_);
    if (rc != UMX_OK) sub.base_.SetError(rc);
    return sub;
  }

  template <typename T>
  Subscriber<T> Subscribe(
      const BoundTopic<T> &bt,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    return Subscribe(static_cast<Topic<T>>(bt), opts);
  }

  template <typename T>
  Subscriber<T> Subscribe(
      const char *path, TopicConfig cfg,
      const SubscribeOptions &opts = SubscribeOptions{},
      uint32_t type_hash = Topic<T>::kDefaultTypeHash) noexcept {
    return Subscribe(Topic<T>(path, cfg, type_hash), opts);
  }

  template <typename T>
  umx_err Get(const Topic<T> &topic, T *out) noexcept {
    static_assert(std::is_copy_constructible<T>::value,
                  "umx::Get requires copy-constructible T");
    if (!out) return UMX_ERR_INVALID;
    return GetTopicRaw(topic.name(), MakeTopicRawConfig(topic), out);
  }

  template <typename T>
  umx_err Get(const BoundTopic<T> &bt, T *out) noexcept {
    return Get(static_cast<Topic<T>>(bt), out);
  }

  // ---- Variable-Length Zero-Copy BytesTopic Advertise / Subscribe ----

  BytesPublisher Advertise(const BytesTopic &topic,
                           Encoding enc = Encoding::kRawBytes) noexcept {
    BytesPublisher pub;
    const umx_err rc = OpenPublisherRaw(
        topic.name(), MakeBytesRawConfig(topic, enc), &pub.base_);
    if (rc != UMX_OK) pub.base_.err_ = rc;
    return pub;
  }

  BytesPublisher Advertise(const BoundBytesTopic &bt,
                           Encoding enc = Encoding::kRawBytes) noexcept {
    return Advertise(static_cast<BytesTopic>(bt), enc);
  }

  BytesPublisher Advertise(const char *path, BytesTopicConfig cfg,
                           Encoding enc = Encoding::kRawBytes,
                           uint32_t type_hash = 0u) noexcept {
    return Advertise(BytesTopic(path, cfg, type_hash), enc);
  }

  BytesSubscriber Subscribe(
      const BytesTopic &topic,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    BytesSubscriber sub;
    const umx_err rc = OpenSubscriberRaw(
        topic.name(), MakeBytesRawConfig(topic, Encoding::kRawBytes), opts,
        &sub.base_);
    if (rc != UMX_OK) sub.base_.SetError(rc);
    return sub;
  }

  BytesSubscriber Subscribe(
      const BoundBytesTopic &bt,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    return Subscribe(static_cast<BytesTopic>(bt), opts);
  }

  BytesSubscriber Subscribe(
      const char *path, BytesTopicConfig cfg,
      const SubscribeOptions &opts = SubscribeOptions{},
      uint32_t type_hash = 0u) noexcept {
    return Subscribe(BytesTopic(path, cfg, type_hash), opts);
  }

  RawSubscriber SubscribeRaw(
      const char *path,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    RawSubscriber sub;
    const umx_err rc = OpenDynamicSubscriberRaw(path, opts, &sub.base_);
    if (rc != UMX_OK) sub.base_.SetError(rc);
    return sub;
  }

  // ---- Discovery ----

  umx_err ListTopics(const char *prefix, TopicListCallback cb,
                     void *user_ctx) const noexcept;

  // ---- Static Zero-Heap Registration ----

  template <typename T>
  static size_t RequiredStaticBytes(TopicConfig cfg) noexcept {
    detail::RawChannelConfig raw{};
    raw.payload_kind = Topic<T>::kPayloadKind;
    raw.encoding =
        Topic<T>::kIsWirePod ? Encoding::kRawPod : Encoding::kRawBytes;
    raw.payload_size = static_cast<uint32_t>(sizeof(T));
    raw.payload_align = static_cast<uint32_t>(alignof(T));
    raw.depth = cfg.depth;
    raw.flags = cfg.flags;
    raw.object_ops = detail::GetObjectTypeOps<T>();
    raw.engine_ops = detail::SelectEngineOps<T>(cfg.depth, cfg.flags);
    return RequiredStaticBytesRaw(raw, nullptr);
  }

  template <typename T>
  static size_t RequiredStaticBytes(const Topic<T> &topic) noexcept {
    return RequiredStaticBytesRaw(MakeTopicRawConfig(topic), topic.name());
  }

  template <typename T>
  static size_t RequiredStaticBytes(const BoundTopic<T> &bt) noexcept {
    return RequiredStaticBytes(static_cast<Topic<T>>(bt));
  }

  static size_t RequiredStaticBytes(const BytesTopicConfig &cfg) noexcept {
    detail::RawChannelConfig raw{};
    raw.payload_kind = PayloadKind::kBytes;
    raw.encoding = Encoding::kRawBytes;
    raw.payload_size = 0u;
    raw.payload_align = cfg.align;
    raw.depth = static_cast<uint32_t>(cfg.arena_bytes);
    raw.flags = cfg.flags;
    raw.engine_ops = detail::SelectBytesEngineOps(cfg.flags);
    return RequiredStaticBytesRaw(raw, nullptr);
  }

  static size_t RequiredStaticBytes(const BytesTopic &topic) noexcept {
    return RequiredStaticBytesRaw(
        MakeBytesRawConfig(topic, Encoding::kRawBytes), topic.name());
  }

  static size_t RequiredStaticBytes(const BoundBytesTopic &bt) noexcept {
    return RequiredStaticBytes(static_cast<BytesTopic>(bt));
  }

  template <typename T>
  umx_err RegisterStatic(const Topic<T> &topic, void *static_buf,
                         size_t static_bytes) noexcept {
    return RegisterStaticRaw(topic.name(), MakeTopicRawConfig(topic),
                             static_buf, static_bytes);
  }

  template <typename T>
  umx_err RegisterStatic(const BoundTopic<T> &bt, void *static_buf,
                         size_t static_bytes) noexcept {
    return RegisterStatic(static_cast<Topic<T>>(bt), static_buf, static_bytes);
  }

  template <typename T>
  umx_err RegisterStatic(const char *path, void *static_buf, size_t static_bytes,
                         TopicConfig cfg,
                         uint32_t hash = Topic<T>::kDefaultTypeHash) noexcept {
    return RegisterStatic(Topic<T>(path, cfg, hash), static_buf, static_bytes);
  }

  umx_err RegisterStatic(const BytesTopic &topic, void *static_buf,
                         size_t static_bytes,
                         Encoding enc = Encoding::kRawBytes) noexcept {
    return RegisterStaticRaw(topic.name(), MakeBytesRawConfig(topic, enc),
                             static_buf, static_bytes);
  }

  umx_err RegisterStatic(const BoundBytesTopic &bt, void *static_buf,
                         size_t static_bytes,
                         Encoding enc = Encoding::kRawBytes) noexcept {
    return RegisterStatic(static_cast<BytesTopic>(bt), static_buf, static_bytes,
                          enc);
  }

  umx_err RegisterStatic(const char *path, void *static_buf,
                         size_t static_bytes, BytesTopicConfig cfg,
                         Encoding enc = Encoding::kRawBytes,
                         uint32_t hash = 0u) noexcept {
    return RegisterStatic(BytesTopic(path, cfg, hash), static_buf, static_bytes,
                          enc);
  }

 private:
  friend struct detail::NodeAccess;
  friend struct detail::EngineAccess;

  static size_t RequiredStaticBytesRaw(
      const detail::RawChannelConfig &cfg,
      const char *exact_path = nullptr) noexcept;
  umx_err RegisterStaticRaw(const char *path,
                            const detail::RawChannelConfig &cfg,
                            void *static_buf, size_t static_bytes) noexcept;
  umx_err OpenPublisherRaw(const char *path,
                           const detail::RawChannelConfig &cfg,
                           detail::PublisherBase *out) noexcept;
  umx_err OpenSubscriberRaw(const char *path,
                            const detail::RawChannelConfig &cfg,
                            const SubscribeOptions &opts,
                            detail::SubscriberBase *out) noexcept;
  umx_err OpenDynamicSubscriberRaw(const char *path,
                                   const SubscribeOptions &opts,
                                   detail::SubscriberBase *out) noexcept;
  umx_err GetTopicRaw(const char *path, const detail::RawChannelConfig &cfg,
                      void *out_buf) noexcept;

  template <typename T>
  static detail::RawChannelConfig MakeTopicRawConfig(
      const Topic<T> &topic) noexcept {
    detail::RawChannelConfig raw{};
    const TopicConfig cfg = topic.effective_config();
    raw.payload_kind = Topic<T>::kPayloadKind;
    raw.encoding = Encoding::kRawPod;
    raw.payload_size = static_cast<uint32_t>(sizeof(T));
    raw.payload_align = static_cast<uint32_t>(alignof(T));
    raw.depth = cfg.depth;
    raw.type_hash = topic.effective_type_hash();
    raw.flags = cfg.flags;
    raw.static_meta = detail::TopicAccess::StaticMeta(topic);
    raw.object_ops = detail::GetObjectTypeOps<T>();
    raw.init_fn = detail::TopicAccess::InitFn(topic);
    raw.engine_ops = detail::TopicAccess::EngineOps(topic);
    return raw;
  }

  static detail::RawChannelConfig MakeBytesRawConfig(const BytesTopic &topic,
                                                     Encoding enc) noexcept {
    detail::RawChannelConfig raw{};
    const BytesTopicConfig cfg = topic.effective_config();
    raw.payload_kind = PayloadKind::kBytes;
    raw.encoding = enc;
    raw.payload_size = 0u;
    raw.payload_align = cfg.align;
    raw.depth = static_cast<uint32_t>(cfg.arena_bytes);
    raw.type_hash = topic.effective_type_hash();
    raw.flags = cfg.flags;
    raw.static_meta = detail::TopicAccess::StaticMeta(topic);
    raw.object_ops = nullptr;
    raw.init_fn = nullptr;
    raw.engine_ops = detail::TopicAccess::EngineOps(topic);
    return raw;
  }

  static umx_err AttachSubscriberToBacking(detail::ChannelBacking *b,
                                           const SubscribeOptions &opts,
                                           detail::SubscriberBase *out) noexcept;

  detail::DomainContext *domain_{nullptr};
  DispatcherMode dispatcher_mode_{DispatcherMode::kLazy};
  umx_err err_{UMX_ERR_INVALID};
};

namespace detail {

struct NodeAccess {
  static const SubscriberBase *SubBase(const WaitItem &w) noexcept {
    return w.sub_;
  }
  static detail::ChannelBacking *SubBacking(const SubscriberBase &s) noexcept {
    return s.backing_;
  }
  static bool SubValid(const SubscriberBase &s) noexcept { return s.valid(); }

  template <typename T>
  static umx_err TryRecvConstruct(Subscriber<T> &sub, void *uninit_dst,
                                  SampleMeta *meta_out,
                                  bool latest_only) noexcept {
    return sub.base_.TryRecvConstructRaw(uninit_dst, meta_out, latest_only);
  }

  static umx_err RegisterWaker(WakerRegistration &reg,
                               const SubscriberBase &sub,
                               const umx_waker_t &waker,
                               bool wake_on_add = false) noexcept {
    return reg.RegisterBase(sub, waker, wake_on_add);
  }

  static size_t RequiredStaticBytes(const RawChannelConfig &cfg,
                                    const char *exact_path = nullptr) noexcept {
    return Node::RequiredStaticBytesRaw(cfg, exact_path);
  }
  static umx_err RegisterStatic(Node &node, const char *path,
                                const RawChannelConfig &cfg, void *static_buf,
                                size_t static_bytes) noexcept {
    return node.RegisterStaticRaw(path, cfg, static_buf, static_bytes);
  }
  static umx_err OpenPublisher(Node &node, const char *path,
                               const RawChannelConfig &cfg,
                               PublisherBase *out) noexcept {
    return node.OpenPublisherRaw(path, cfg, out);
  }
  static umx_err OpenSubscriber(Node &node, const char *path,
                                const RawChannelConfig &cfg,
                                const SubscribeOptions &opts,
                                SubscriberBase *out) noexcept {
    return node.OpenSubscriberRaw(path, cfg, opts, out);
  }
  static umx_err OpenDynamicSubscriber(Node &node, const char *path,
                                       const SubscribeOptions &opts,
                                       SubscriberBase *out) noexcept {
    return node.OpenDynamicSubscriberRaw(path, opts, out);
  }
  static umx_err GetTopic(Node &node, const char *path,
                          const RawChannelConfig &cfg, void *out_buf) noexcept {
    return node.GetTopicRaw(path, cfg, out_buf);
  }
};

}  // namespace detail

// ============================================================================
// Process-Wide DefaultNode & Unified Zero-Boilerplate Free Functions
// ============================================================================

Node &DefaultNode() noexcept;

template <typename T>
inline Publisher<T> Advertise(const Topic<T> &topic) noexcept {
  return DefaultNode().Advertise(topic);
}

template <typename T>
inline Publisher<T> Advertise(const BoundTopic<T> &bt) noexcept {
  return DefaultNode().Advertise(bt);
}

inline BytesPublisher Advertise(const BytesTopic &topic,
                                Encoding enc = Encoding::kRawBytes) noexcept {
  return DefaultNode().Advertise(topic, enc);
}

inline BytesPublisher Advertise(const BoundBytesTopic &bt,
                                Encoding enc = Encoding::kRawBytes) noexcept {
  return DefaultNode().Advertise(bt, enc);
}

template <typename T>
inline Subscriber<T> Subscribe(
    const Topic<T> &topic,
    const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
  return DefaultNode().Subscribe(topic, opts);
}

template <typename T>
inline Subscriber<T> Subscribe(
    const BoundTopic<T> &bt,
    const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
  return DefaultNode().Subscribe(bt, opts);
}

inline BytesSubscriber Subscribe(
    const BytesTopic &topic,
    const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
  return DefaultNode().Subscribe(topic, opts);
}

inline BytesSubscriber Subscribe(
    const BoundBytesTopic &bt,
    const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
  return DefaultNode().Subscribe(bt, opts);
}

template <typename T>
inline umx_err Get(const Topic<T> &topic, T *out) noexcept {
  return DefaultNode().Get(topic, out);
}

template <typename T>
inline umx_err Get(const BoundTopic<T> &bt, T *out) noexcept {
  return DefaultNode().Get(bt, out);
}

umx_err WaitAny(const WaitItem *items, size_t count, int64_t timeout_ns,
                size_t *out_ready_index = nullptr,
                const std::atomic<bool> *cancel = nullptr) noexcept;

}  // namespace umx
