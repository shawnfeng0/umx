/**
 * @file node.h
 * L3 Communication Facade: Node, Publisher<T>, Subscriber<T>, Loan<T>,
 * BytesPublisher, BytesSubscriber, BytesLoan, BytesView, RawPublisher,
 * RawSubscriber, and Topic discovery.
 *
 * Thin typed shells over non-template type-erased core endpoints backed by
 * zeroring's dual-engine cores (SlotPubSubRingCore & MpmcRingCore), keeping
 * public headers free of zeroring internals, STL containers, exceptions, and RTTI.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <type_traits>

#include <umx/detail/channel_header.h>
#include <umx/detail/dispatcher.h>
#include <umx/detail/wake.h>
#include <umx/topic.h>
#include <umx/types.h>
#include <umx/waker.h>

namespace umx {

class Node;
class WakerRegistration;
class BytesLoan;
class BytesView;
class BytesPublisher;
class BytesSubscriber;
class RawPublisher;
class RawSubscriber;

template <typename T>
class Loan;
template <typename T>
class Publisher;
template <typename T>
class Subscriber;

struct NodeOptions {
  const char *domain{nullptr};  // nullptr => "default"
  uint32_t source_id{0u};       // Default source_id stamped when enable_meta is active
  DispatcherMode dispatcher_mode{DispatcherMode::kLazy};
  DispatcherOptions dispatcher{};
  uint32_t event_ring_capacity{0u};  // 0 => default (32 MCU / 256 desktop)
};

struct TopicInfo {
  char topic[kMaxTopicLength + 1u]{};
  PayloadKind payload_kind{PayloadKind::kFixed};
  TopicMode mode{TopicMode::kBroadcast};
  History history{History::kLatest};
  Scope scope{Scope::kProcess};
  Encoding encoding{Encoding::kRawPod};
  uint32_t type_hash{0u};
  uint32_t payload_size{0u};
  uint32_t queue_depth{0u};
  uint32_t active_pubs{0u};
  uint32_t active_subs{0u};
  bool enable_meta{false};
};

using TopicListCallback = bool (*)(const TopicInfo *info, void *ctx);

struct RawChannelConfig {
  PayloadKind payload_kind{PayloadKind::kFixed};
  uint32_t type_hash{0u};
  uint32_t payload_size{0u};   // Fixed size for kFixed; optional max for kBytes
  uint32_t payload_align{8u};
  uint32_t queue_depth{8u};    // Used when payload_kind == PayloadKind::kFixed
  size_t arena_bytes{65536u};  // Used when payload_kind == PayloadKind::kBytes
  TopicMode mode{TopicMode::kBroadcast};
  History history{History::kDefault};
  Scope scope{Scope::kProcess};
  Encoding encoding{Encoding::kRawBytes};
  bool enable_meta{false};
};

// ============================================================================
// Non-Template Type-Erased Endpoint Bases (Zero Template Code Bloat)
// ============================================================================

namespace detail {

struct ChannelBacking;
struct DomainContext;
struct MpmcReaderState;

void RetainBacking(ChannelBacking *b) noexcept;
void ReleaseBacking(ChannelBacking *b) noexcept;
PayloadKind BackingPayloadKind(const ChannelBacking *b) noexcept;
const ChannelContractHeader *BackingContract(const ChannelBacking *b) noexcept;

class LoanBase {
 public:
  static constexpr size_t kSboBytes = 64u;

  LoanBase() noexcept = default;
  explicit LoanBase(umx_err err) noexcept : err_(err) {}
  ~LoanBase() noexcept { Discard(); }

  LoanBase(const LoanBase &) = delete;
  LoanBase &operator=(const LoanBase &) = delete;

  LoanBase(LoanBase &&other) noexcept;
  LoanBase &operator=(LoanBase &&other) noexcept;

  bool valid() const noexcept { return err_ == UMX_OK && backing_ != nullptr; }
  umx_err error() const noexcept { return err_; }

  void *data() noexcept { return user_ptr_; }
  const void *data() const noexcept { return user_ptr_; }
  uint8_t *bytes() noexcept { return static_cast<uint8_t *>(user_ptr_); }
  uint32_t capacity() const noexcept { return capacity_; }
  uint32_t seq() const noexcept { return frame_pos_; }

  umx_err SendFixed(uint64_t stamp_ns, uint16_t flags) noexcept;
  umx_err SendVar(uint32_t actual_len, uint64_t stamp_ns, uint16_t flags) noexcept;
  void Discard() noexcept;

 private:
  friend class PublisherBase;

  void MoveFrom(LoanBase &other) noexcept;

  alignas(16) uint8_t sbo_[kSboBytes]{};
  ChannelBacking *backing_{nullptr};
  void *user_ptr_{nullptr};
  void *heap_buf_{nullptr};
  uint32_t capacity_{0u};
  uint32_t frame_pos_{0u};
  uint32_t reserved_fb_{0u};
  uint32_t source_id_{0u};
  umx_err err_{UMX_ERR_INVALID};
  bool is_mpmc_{false};
  bool uses_sbo_{false};
};

class PublisherBase {
 public:
  PublisherBase() noexcept = default;
  explicit PublisherBase(umx_err err) noexcept : err_(err) {}
  ~PublisherBase() noexcept { Close(); }

  PublisherBase(const PublisherBase &) = delete;
  PublisherBase &operator=(const PublisherBase &) = delete;

  PublisherBase(PublisherBase &&other) noexcept;
  PublisherBase &operator=(PublisherBase &&other) noexcept;

  bool valid() const noexcept { return err_ == UMX_OK && backing_ != nullptr; }
  umx_err error() const noexcept { return err_; }

  umx_err Bind(ChannelBacking *b, uint32_t source_id) noexcept;
  void Close() noexcept;

  PayloadKind payload_kind() const noexcept;
  const ChannelContractHeader *contract() const noexcept;
  uint32_t SubscriberCount() const noexcept;

  umx_err PublishFixed(const void *data, uint64_t stamp_ns, uint16_t flags) noexcept;
  umx_err PublishVar(const void *data, uint32_t size, uint64_t stamp_ns,
                     uint16_t flags) noexcept;
  umx_err PublishRaw(const void *data, uint32_t len, uint64_t stamp_ns,
                     uint16_t flags) noexcept;

  umx_err LoanFixed(LoanBase *out) noexcept;
  umx_err LoanVar(uint32_t size, LoanBase *out) noexcept;

 private:
  ChannelBacking *backing_{nullptr};
  uint32_t source_id_{0u};
  umx_err err_{UMX_ERR_INVALID};
};

class SubscriberBase {
 public:
  SubscriberBase() noexcept = default;
  explicit SubscriberBase(umx_err err) noexcept : err_(err) {}
  ~SubscriberBase() noexcept { Close(); }

  SubscriberBase(const SubscriberBase &) = delete;
  SubscriberBase &operator=(const SubscriberBase &) = delete;

  SubscriberBase(SubscriberBase &&other) noexcept;
  SubscriberBase &operator=(SubscriberBase &&other) noexcept;

  bool valid() const noexcept { return err_ == UMX_OK && backing_ != nullptr; }
  umx_err error() const noexcept { return err_; }

  umx_err Bind(ChannelBacking *b, const SubscribeOptions &opts) noexcept;
  void Close() noexcept;

  void SetMaxAgeNs(uint64_t max_age_ns) noexcept { max_age_ns_ = max_age_ns; }
  uint64_t max_age_ns() const noexcept { return max_age_ns_; }
  uint64_t expired_count() const noexcept { return expired_count_; }

  PayloadKind payload_kind() const noexcept;
  const ChannelContractHeader *contract() const noexcept;
  TopicInfo Info() const noexcept;

  bool HasData() const noexcept;
  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept;

  umx_err TryRecvFixed(void *dst, SampleMeta *meta_out, bool latest) noexcept;
  umx_err RecvFixed(void *dst, int64_t timeout_ns, SampleMeta *meta_out,
                    const std::atomic<bool> *cancel) noexcept;

  umx_err TryRecvView(BytesView *out_view, bool latest) noexcept;
  umx_err RecvView(BytesView *out_view, int64_t timeout_ns,
                   const std::atomic<bool> *cancel) noexcept;

  umx_err TryRecvRaw(void *dst, uint32_t max_len, SampleMeta *meta_out,
                     bool latest) noexcept;
  umx_err RecvRaw(void *dst, uint32_t max_len, int64_t timeout_ns,
                  SampleMeta *meta_out,
                  const std::atomic<bool> *cancel) noexcept;

  uint64_t dropped_count() const noexcept;
  uint32_t group_id() const noexcept;
  bool has_backpressure() const noexcept;
  WaitChannelItem MakeWaitItem() const noexcept;
  ChannelBacking *backing() const noexcept { return backing_; }

 private:
  static bool HasDataPred(void *ctx) noexcept;
  bool IsExpired(const SampleMeta &m) const noexcept;

  ChannelBacking *backing_{nullptr};
  MpmcReaderState *mpmc_reader_{nullptr};
  uint64_t max_age_ns_{0u};
  uint64_t expired_count_{0u};
  uint32_t slot_next_seq_{0u};
  uint32_t slot_dropped_{0u};
  umx_err err_{UMX_ERR_INVALID};
};

}  // namespace detail

// ============================================================================
// Typed Loan<T>, Publisher<T>, Subscriber<T> (Thin Zero-Bloat Shells)
// ============================================================================

template <typename T>
class Loan {
 public:
  Loan() noexcept = default;
  explicit Loan(umx_err err) noexcept : base_(err) {}
  ~Loan() noexcept = default;

  Loan(const Loan &) = delete;
  Loan &operator=(const Loan &) = delete;

  Loan(Loan &&other) noexcept = default;
  Loan &operator=(Loan &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  T *get() noexcept { return static_cast<T *>(base_.data()); }
  const T *get() const noexcept { return static_cast<const T *>(base_.data()); }
  T *operator->() noexcept { return get(); }
  const T *operator->() const noexcept { return get(); }
  T &operator*() noexcept { return *get(); }
  const T &operator*() const noexcept { return *get(); }

  umx_err Send(uint64_t stamp_ns = 0u, uint16_t flags = 0u) noexcept {
    return base_.SendFixed(stamp_ns, flags);
  }

  void Discard() noexcept { base_.Discard(); }

 private:
  template <typename U>
  friend class Publisher;

  explicit Loan(detail::LoanBase &&b) noexcept
      : base_(static_cast<detail::LoanBase &&>(b)) {}

  detail::LoanBase base_{};
};

template <typename T>
class Publisher {
 public:
  static_assert(
      IsWireSafePod<T>::value,
      "umx::Publisher<T> requires wire-safe POD struct T without pointers or "
      "function pointers (use EncodedPublisher<T> or ObjectRing<T>)");

  Publisher() noexcept = default;
  explicit Publisher(umx_err err) noexcept : base_(err) {}
  ~Publisher() noexcept = default;

  Publisher(const Publisher &) = delete;
  Publisher &operator=(const Publisher &) = delete;

  Publisher(Publisher &&other) noexcept = default;
  Publisher &operator=(Publisher &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void Close() noexcept { base_.Close(); }

  umx_err Publish(const T &msg, uint64_t stamp_ns = 0u,
                  uint16_t flags = 0u) noexcept {
    return base_.PublishFixed(&msg, stamp_ns, flags);
  }

  umx::Loan<T> Loan() noexcept {
    detail::LoanBase raw;
    const umx_err rc = base_.LoanFixed(&raw);
    if (rc != UMX_OK) return umx::Loan<T>(rc);
    return umx::Loan<T>(static_cast<detail::LoanBase &&>(raw));
  }

  uint32_t SubscriberCount() const noexcept { return base_.SubscriberCount(); }

 private:
  friend class Node;

  explicit Publisher(detail::PublisherBase &&b) noexcept
      : base_(static_cast<detail::PublisherBase &&>(b)) {}

  detail::PublisherBase base_{};
};

template <typename T>
class Subscriber {
 public:
  static_assert(
      IsWireSafePod<T>::value,
      "umx::Subscriber<T> requires wire-safe POD struct T without pointers or "
      "function pointers (use EncodedSubscriber<T> or ObjectRing<T>)");

  Subscriber() noexcept = default;
  explicit Subscriber(umx_err err) noexcept : base_(err) {}
  ~Subscriber() noexcept = default;

  Subscriber(const Subscriber &) = delete;
  Subscriber &operator=(const Subscriber &) = delete;

  Subscriber(Subscriber &&other) noexcept = default;
  Subscriber &operator=(Subscriber &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void Close() noexcept { base_.Close(); }

  void SetMaxAgeNs(uint64_t max_age_ns) noexcept {
    base_.SetMaxAgeNs(max_age_ns);
  }
  uint64_t max_age_ns() const noexcept { return base_.max_age_ns(); }
  uint64_t expired_count() const noexcept { return base_.expired_count(); }

  bool HasData() const noexcept { return base_.HasData(); }

  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    return base_.WaitForData(timeout_ns, cancel);
  }

  /// Receive next unread sample in FIFO cursor order (non-blocking).
  umx_err TryRecv(T *out, SampleMeta *meta_out = nullptr) noexcept {
    return base_.TryRecvFixed(out, meta_out, /*latest=*/false);
  }

  /// Skip older unread backlog and receive the most recently committed sample.
  umx_err TryRecvLatest(T *out, SampleMeta *meta_out = nullptr) noexcept {
    return base_.TryRecvFixed(out, meta_out, /*latest=*/true);
  }

  /// Receive next sample, blocking up to `timeout_ns` (< 0 waits indefinitely).
  umx_err Recv(T *out, int64_t timeout_ns = -1, SampleMeta *meta_out = nullptr,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    return base_.RecvFixed(out, timeout_ns, meta_out, cancel);
  }

  uint64_t dropped_count() const noexcept { return base_.dropped_count(); }
  uint32_t group_id() const noexcept { return base_.group_id(); }
  bool has_backpressure() const noexcept { return base_.has_backpressure(); }
  detail::WaitChannelItem MakeWaitItem() const noexcept {
    return base_.MakeWaitItem();
  }

 private:
  friend class Node;
  friend class WakerRegistration;

  explicit Subscriber(detail::SubscriberBase &&b) noexcept
      : base_(static_cast<detail::SubscriberBase &&>(b)) {}

  detail::SubscriberBase base_{};
};

// ============================================================================
// Variable-Length / Zero-Copy BytesLoan, BytesView, BytesPublisher, BytesSubscriber
// ============================================================================

class BytesLoan {
 public:
  BytesLoan() noexcept = default;
  explicit BytesLoan(umx_err err) noexcept : base_(err) {}
  ~BytesLoan() noexcept = default;

  BytesLoan(const BytesLoan &) = delete;
  BytesLoan &operator=(const BytesLoan &) = delete;

  BytesLoan(BytesLoan &&other) noexcept = default;
  BytesLoan &operator=(BytesLoan &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void *data() noexcept { return base_.data(); }
  const void *data() const noexcept { return base_.data(); }
  uint8_t *bytes() noexcept { return base_.bytes(); }
  uint32_t capacity() const noexcept { return base_.capacity(); }
  uint32_t seq() const noexcept { return base_.seq(); }

  umx_err Send(uint32_t actual_len, uint64_t stamp_ns = 0u,
               uint16_t flags = 0u) noexcept {
    return base_.SendVar(actual_len, stamp_ns, flags);
  }

  void Discard() noexcept { base_.Discard(); }

 private:
  friend class BytesPublisher;

  explicit BytesLoan(detail::LoanBase &&b) noexcept
      : base_(static_cast<detail::LoanBase &&>(b)) {}

  detail::LoanBase base_{};
};

class BytesView {
 public:
  BytesView() noexcept = default;
  ~BytesView() noexcept { Release(); }

  BytesView(const BytesView &) = delete;
  BytesView &operator=(const BytesView &) = delete;

  BytesView(BytesView &&other) noexcept;
  BytesView &operator=(BytesView &&other) noexcept;

  bool valid() const noexcept { return valid_; }
  explicit operator bool() const noexcept { return valid_; }

  const void *data() const noexcept { return data_; }
  const uint8_t *bytes() const noexcept {
    return static_cast<const uint8_t *>(data_);
  }
  uint32_t size() const noexcept { return size_; }
  const SampleMeta &meta() const noexcept { return meta_; }

  void Release() noexcept;

 private:
  friend class detail::SubscriberBase;

  detail::ChannelBacking *backing_{nullptr};
  const void *data_{nullptr};
  void *pin_slot_{nullptr};
  void *owned_buf_{nullptr};
  SampleMeta meta_{};
  uint32_t size_{0u};
  bool valid_{false};
};

class BytesPublisher {
 public:
  BytesPublisher() noexcept = default;
  explicit BytesPublisher(umx_err err) noexcept : base_(err) {}
  ~BytesPublisher() noexcept = default;

  BytesPublisher(const BytesPublisher &) = delete;
  BytesPublisher &operator=(const BytesPublisher &) = delete;

  BytesPublisher(BytesPublisher &&other) noexcept = default;
  BytesPublisher &operator=(BytesPublisher &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void Close() noexcept { base_.Close(); }

  BytesLoan Loan(uint32_t size) noexcept {
    detail::LoanBase raw;
    const umx_err rc = base_.LoanVar(size, &raw);
    if (rc != UMX_OK) return BytesLoan(rc);
    return BytesLoan(static_cast<detail::LoanBase &&>(raw));
  }

  umx_err Publish(const void *data, uint32_t size, uint64_t stamp_ns = 0u,
                  uint16_t flags = 0u) noexcept {
    return base_.PublishVar(data, size, stamp_ns, flags);
  }

  /// Zero-extra-copy in-place Codec<T> encode with automatic Shrink-on-Send.
  template <typename T>
  umx_err PublishEncoded(const T &msg, uint64_t stamp_ns = 0u,
                         uint16_t flags = 0u) noexcept {
    if (!valid()) return error() != UMX_OK ? error() : UMX_ERR_INVALID;
    const size_t max_sz = Codec<T>::MaxEncodedSize(msg);
    if (max_sz > UINT32_MAX) return UMX_ERR_INVALID;
    BytesLoan loan = Loan(static_cast<uint32_t>(max_sz));
    if (!loan) return loan.error();
    uint32_t actual_len = 0u;
    if (!Codec<T>::Encode(msg, loan.data(), loan.capacity(), &actual_len) ||
        actual_len > loan.capacity()) {
      loan.Discard();
      return UMX_ERR_INVALID;
    }
    return loan.Send(actual_len, stamp_ns, flags);
  }

  uint32_t SubscriberCount() const noexcept { return base_.SubscriberCount(); }

 private:
  friend class Node;

  explicit BytesPublisher(detail::PublisherBase &&b) noexcept
      : base_(static_cast<detail::PublisherBase &&>(b)) {}

  detail::PublisherBase base_{};
};

class BytesSubscriber {
 public:
  BytesSubscriber() noexcept = default;
  explicit BytesSubscriber(umx_err err) noexcept : base_(err) {}
  ~BytesSubscriber() noexcept = default;

  BytesSubscriber(const BytesSubscriber &) = delete;
  BytesSubscriber &operator=(const BytesSubscriber &) = delete;

  BytesSubscriber(BytesSubscriber &&other) noexcept = default;
  BytesSubscriber &operator=(BytesSubscriber &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void Close() noexcept { base_.Close(); }

  void SetMaxAgeNs(uint64_t max_age_ns) noexcept {
    base_.SetMaxAgeNs(max_age_ns);
  }
  uint64_t max_age_ns() const noexcept { return base_.max_age_ns(); }
  uint64_t expired_count() const noexcept { return base_.expired_count(); }

  bool HasData() const noexcept { return base_.HasData(); }
  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    return base_.WaitForData(timeout_ns, cancel);
  }

  /// Receive next unread byte frame view in FIFO cursor order (non-blocking).
  umx_err TryRecv(BytesView *out_view) noexcept {
    return base_.TryRecvView(out_view, /*latest=*/false);
  }

  /// Skip older unread backlog and receive the latest committed byte frame view.
  umx_err TryRecvLatest(BytesView *out_view) noexcept {
    return base_.TryRecvView(out_view, /*latest=*/true);
  }

  /// Receive next byte frame view, blocking up to `timeout_ns` (< 0 infinite).
  umx_err Recv(BytesView *out_view, int64_t timeout_ns = -1,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    return base_.RecvView(out_view, timeout_ns, cancel);
  }

  template <typename T>
  umx_err TryRecvDecoded(T *out_msg, SampleMeta *meta_out = nullptr) noexcept {
    if (!out_msg) return UMX_ERR_INVALID;
    BytesView view;
    const umx_err rc = TryRecv(&view);
    if (rc != UMX_OK) return rc;
    if (!Codec<T>::Decode(view.data(), view.size(), out_msg)) {
      return UMX_ERR_CORRUPTED;
    }
    if (meta_out) {
      *meta_out = view.meta();
    }
    return UMX_OK;
  }

  template <typename T>
  umx_err TryRecvLatestDecoded(T *out_msg,
                               SampleMeta *meta_out = nullptr) noexcept {
    if (!out_msg) return UMX_ERR_INVALID;
    BytesView view;
    const umx_err rc = TryRecvLatest(&view);
    if (rc != UMX_OK) return rc;
    if (!Codec<T>::Decode(view.data(), view.size(), out_msg)) {
      return UMX_ERR_CORRUPTED;
    }
    if (meta_out) {
      *meta_out = view.meta();
    }
    return UMX_OK;
  }

  uint64_t dropped_count() const noexcept { return base_.dropped_count(); }
  uint32_t group_id() const noexcept { return base_.group_id(); }
  bool has_backpressure() const noexcept { return base_.has_backpressure(); }
  detail::WaitChannelItem MakeWaitItem() const noexcept {
    return base_.MakeWaitItem();
  }

 private:
  friend class Node;
  friend class WakerRegistration;

  explicit BytesSubscriber(detail::SubscriberBase &&b) noexcept
      : base_(static_cast<detail::SubscriberBase &&>(b)) {}

  detail::SubscriberBase base_{};
};

// ============================================================================
// Type-Erased RawPublisher / RawSubscriber (For Bridges, Recorders, & C ABI)
// ============================================================================

class RawPublisher {
 public:
  RawPublisher() noexcept = default;
  explicit RawPublisher(umx_err err) noexcept : base_(err) {}
  ~RawPublisher() noexcept = default;

  RawPublisher(const RawPublisher &) = delete;
  RawPublisher &operator=(const RawPublisher &) = delete;

  RawPublisher(RawPublisher &&other) noexcept = default;
  RawPublisher &operator=(RawPublisher &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void Close() noexcept { base_.Close(); }

  PayloadKind payload_kind() const noexcept { return base_.payload_kind(); }
  const detail::ChannelContractHeader *contract() const noexcept {
    return base_.contract();
  }
  umx_err Publish(const void *data, uint32_t len, uint64_t stamp_ns = 0u,
                  uint16_t flags = 0u) noexcept {
    return base_.PublishRaw(data, len, stamp_ns, flags);
  }
  uint32_t SubscriberCount() const noexcept { return base_.SubscriberCount(); }

 private:
  friend class Node;

  explicit RawPublisher(detail::PublisherBase &&b) noexcept
      : base_(static_cast<detail::PublisherBase &&>(b)) {}

  detail::PublisherBase base_{};
};

class RawSubscriber {
 public:
  RawSubscriber() noexcept = default;
  explicit RawSubscriber(umx_err err) noexcept : base_(err) {}
  ~RawSubscriber() noexcept = default;

  RawSubscriber(const RawSubscriber &) = delete;
  RawSubscriber &operator=(const RawSubscriber &) = delete;

  RawSubscriber(RawSubscriber &&other) noexcept = default;
  RawSubscriber &operator=(RawSubscriber &&other) noexcept = default;

  bool valid() const noexcept { return base_.valid(); }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return base_.error(); }

  void Close() noexcept { base_.Close(); }

  void SetMaxAgeNs(uint64_t max_age_ns) noexcept {
    base_.SetMaxAgeNs(max_age_ns);
  }
  uint64_t max_age_ns() const noexcept { return base_.max_age_ns(); }
  uint64_t expired_count() const noexcept { return base_.expired_count(); }

  PayloadKind payload_kind() const noexcept { return base_.payload_kind(); }
  const detail::ChannelContractHeader *contract() const noexcept {
    return base_.contract();
  }
  TopicInfo Info() const noexcept { return base_.Info(); }

  bool HasData() const noexcept { return base_.HasData(); }
  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept {
    return base_.WaitForData(timeout_ns, cancel);
  }

  umx_err TryRecv(void *dst, uint32_t max_len,
                  SampleMeta *meta_out = nullptr) noexcept {
    return base_.TryRecvRaw(dst, max_len, meta_out, /*latest=*/false);
  }

  umx_err TryRecvLatest(void *dst, uint32_t max_len,
                        SampleMeta *meta_out = nullptr) noexcept {
    return base_.TryRecvRaw(dst, max_len, meta_out, /*latest=*/true);
  }

  umx_err Recv(void *dst, uint32_t max_len, int64_t timeout_ns = -1,
               SampleMeta *meta_out = nullptr,
               const std::atomic<bool> *cancel = nullptr) noexcept {
    return base_.RecvRaw(dst, max_len, timeout_ns, meta_out, cancel);
  }

  umx_err TryRecvView(BytesView *out_view) noexcept {
    return base_.TryRecvView(out_view, /*latest=*/false);
  }

  umx_err TryRecvLatestView(BytesView *out_view) noexcept {
    return base_.TryRecvView(out_view, /*latest=*/true);
  }

  uint64_t dropped_count() const noexcept { return base_.dropped_count(); }
  bool has_backpressure() const noexcept { return base_.has_backpressure(); }
  detail::WaitChannelItem MakeWaitItem() const noexcept {
    return base_.MakeWaitItem();
  }

 private:
  friend class Node;
  friend class WakerRegistration;

  explicit RawSubscriber(detail::SubscriberBase &&b) noexcept
      : base_(static_cast<detail::SubscriberBase &&>(b)) {}

  detail::SubscriberBase base_{};
};

// ============================================================================
// Node (Domain Manager, Topic Discovery & Endpoint Factory)
// ============================================================================

class Node {
 public:
  explicit Node(const NodeOptions &opts = NodeOptions{}) noexcept;
  ~Node() noexcept;

  Node(const Node &) = delete;
  Node &operator=(const Node &) = delete;

  Node(Node &&other) noexcept;
  Node &operator=(Node &&other) noexcept;

  bool valid() const noexcept { return err_ == UMX_OK; }
  explicit operator bool() const noexcept { return valid(); }
  umx_err error() const noexcept { return err_; }

  const char *domain() const noexcept { return domain_; }
  uint32_t source_id() const noexcept { return source_id_; }

  // ---- Typed Fixed-Size Pub/Sub (`BoundTopic<T>` converts via `Topic<T>`) ----

  template <typename T>
  Publisher<T> Advertise(const Topic<T> &topic) noexcept {
    return Publisher<T>(AdvertiseTypedRaw(topic.path, sizeof(T), alignof(T),
                                          topic.config, topic.type_hash));
  }

  template <typename T>
  Publisher<T> Advertise(const char *path,
                         TopicConfig cfg = TopicConfig{}) noexcept {
    return Publisher<T>(AdvertiseTypedRaw(path, sizeof(T), alignof(T), cfg,
                                          TypeHash<T>()));
  }

  template <typename T>
  Subscriber<T> Subscribe(
      const Topic<T> &topic,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    return Subscriber<T>(SubscribeTypedRaw(topic.path, sizeof(T), alignof(T),
                                           topic.config, topic.type_hash, opts));
  }

  template <typename T>
  Subscriber<T> Subscribe(
      const char *path, TopicConfig cfg = TopicConfig{},
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    return Subscriber<T>(SubscribeTypedRaw(path, sizeof(T), alignof(T), cfg,
                                           TypeHash<T>(), opts));
  }

  // ---- Variable-Length / Zero-Copy Bytes Pub/Sub ----

  BytesPublisher AdvertiseBytes(const BytesTopic &topic) noexcept {
    return AdvertiseBytes(topic.path, topic.config, topic.type_hash);
  }

  BytesPublisher AdvertiseBytes(const char *path,
                                BytesTopicConfig cfg = BytesTopicConfig{},
                                uint32_t type_hash = 0u) noexcept {
    return AdvertiseBytesImpl(path, cfg, Encoding::kRawBytes, type_hash);
  }

  BytesPublisher AdvertiseBytesWithEncoding(const char *path,
                                            const BytesTopicConfig &cfg,
                                            Encoding encoding,
                                            uint32_t type_hash) noexcept {
    return AdvertiseBytesImpl(path, cfg, encoding, type_hash);
  }

  BytesSubscriber SubscribeBytes(
      const BytesTopic &topic,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept {
    return SubscribeBytes(topic.path, topic.config, topic.type_hash, opts);
  }

  BytesSubscriber SubscribeBytes(
      const char *path, BytesTopicConfig cfg = BytesTopicConfig{},
      uint32_t type_hash = 0u,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept;

  // ---- Type-Erased Raw Pub/Sub (For Bridges & Tools) ----

  RawPublisher AdvertiseRaw(const char *path) noexcept;
  RawPublisher AdvertiseRaw(const char *path,
                            const RawChannelConfig &cfg) noexcept;

  RawSubscriber SubscribeRaw(
      const char *path,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept;

  RawSubscriber SubscribeRaw(
      const char *path, const RawChannelConfig &cfg,
      const SubscribeOptions &opts = SubscribeOptions{}) noexcept;

  // ---- Static Zero-Heap Buffer Sizing & Registration (MCU / RTOS Mode) ----

  static size_t RequiredStaticBytes(const RawChannelConfig &cfg) noexcept;
  static size_t RequiredStaticBytes(
      uint32_t payload_size, uint32_t payload_align,
      const TopicConfig &cfg = TopicConfig{}) noexcept;
  static size_t RequiredStaticBytes(const BytesTopicConfig &cfg) noexcept;
  static size_t RequiredStaticBytes(const BytesTopic &topic) noexcept {
    return RequiredStaticBytes(topic.config);
  }

  template <typename T>
  static size_t RequiredStaticBytes(
      const TopicConfig &cfg = TopicConfig{}) noexcept {
    return RequiredStaticBytes(static_cast<uint32_t>(sizeof(T)),
                               static_cast<uint32_t>(alignof(T)), cfg);
  }

  template <typename T>
  static size_t RequiredStaticBytes(const Topic<T> &topic) noexcept {
    return RequiredStaticBytes<T>(topic.config);
  }

  umx_err RegisterStaticRaw(const char *path, void *buffer, size_t size,
                            const RawChannelConfig &cfg) noexcept;

  template <typename T>
  umx_err RegisterStatic(const Topic<T> &topic, void *buffer,
                         size_t size) noexcept {
    return RegisterStaticTypedRaw(topic.path, buffer, size, sizeof(T),
                                  alignof(T), topic.config, topic.type_hash);
  }

  template <typename T>
  umx_err RegisterStatic(const char *path, void *buffer, size_t size,
                         const TopicConfig &cfg = TopicConfig{}) noexcept {
    return RegisterStaticTypedRaw(path, buffer, size, sizeof(T), alignof(T),
                                  cfg, TypeHash<T>());
  }

  umx_err RegisterStaticBytes(const BytesTopic &topic, void *buffer,
                              size_t size) noexcept {
    return RegisterStaticBytes(topic.path, buffer, size, topic.config,
                               topic.type_hash);
  }

  umx_err RegisterStaticBytes(
      const char *path, void *buffer, size_t size,
      const BytesTopicConfig &cfg = BytesTopicConfig{},
      uint32_t type_hash = 0u) noexcept;

  // ---- Topic Discovery ----

  umx_err ListTopics(const char *prefix, TopicListCallback cb,
                     void *ctx) const noexcept;

  // ---- Dispatcher Control ----

  umx_err StartDispatcher() noexcept;
  umx_err StartDispatcher(const DispatcherOptions &opts) noexcept;
  void StopDispatcher() noexcept;
  umx_err DrainDispatcher() noexcept;
  bool dispatcher_running() const noexcept;
  NotifyStats dispatcher_stats() const noexcept;

 private:
  BytesPublisher AdvertiseBytesImpl(const char *path,
                                    const BytesTopicConfig &cfg,
                                    Encoding encoding,
                                    uint32_t type_hash) noexcept;
  detail::PublisherBase AdvertiseTypedRaw(const char *path, size_t payload_size,
                                          size_t payload_align,
                                          const TopicConfig &cfg,
                                          uint32_t type_hash) noexcept;
  detail::SubscriberBase SubscribeTypedRaw(
      const char *path, size_t payload_size, size_t payload_align,
      const TopicConfig &cfg, uint32_t type_hash,
      const SubscribeOptions &opts) noexcept;
  umx_err RegisterStaticTypedRaw(const char *path, void *buffer, size_t size,
                                 size_t payload_size, size_t payload_align,
                                 const TopicConfig &cfg,
                                 uint32_t type_hash) noexcept;
  umx_err OpenOrCreateBacking(const char *path, const RawChannelConfig &cfg,
                              bool is_subscribe,
                              detail::ChannelBacking **out) noexcept;
  umx_err OpenExistingBacking(const char *path,
                              detail::ChannelBacking **out) noexcept;
  void TrackPinnedBacking(detail::ChannelBacking *b) noexcept;

  struct PinnedListNode;

  char domain_[kMaxDomainLength + 1u]{};
  uint32_t source_id_{0u};
  PinnedListNode *pinned_head_{nullptr};
  detail::DomainContext *domain_ctx_{nullptr};
  umx_err err_{UMX_OK};
};

/// Process-wide default Node bound to the `"default"` domain (lazy-initialized
/// with zero __cxa_atexit on MCU; cleaned up on exit on POSIX).
Node &DefaultNode() noexcept;

/// Zero-heap RAII registration tying a subscription to a custom `umx_waker_t`.
class WakerRegistration {
 public:
  WakerRegistration() noexcept = default;
  ~WakerRegistration() noexcept { Unregister(); }

  WakerRegistration(const WakerRegistration &) = delete;
  WakerRegistration &operator=(const WakerRegistration &) = delete;
  WakerRegistration(WakerRegistration &&) = delete;
  WakerRegistration &operator=(WakerRegistration &&) = delete;

  template <typename T>
  umx_err Register(const Subscriber<T> &sub, const umx_waker_t &waker,
                   bool wake_on_add = false) noexcept {
    if (!sub.valid()) {
      return UMX_ERR_INVALID;
    }
    return RegisterBacking(sub.MakeWaitItem().hot, sub.base_.backing(), waker,
                           wake_on_add);
  }

  umx_err Register(const BytesSubscriber &sub, const umx_waker_t &waker,
                   bool wake_on_add = false) noexcept {
    if (!sub.valid()) {
      return UMX_ERR_INVALID;
    }
    return RegisterBacking(sub.MakeWaitItem().hot, sub.base_.backing(), waker,
                           wake_on_add);
  }

  umx_err Register(const RawSubscriber &sub, const umx_waker_t &waker,
                   bool wake_on_add = false) noexcept {
    if (!sub.valid()) {
      return UMX_ERR_INVALID;
    }
    return RegisterBacking(sub.MakeWaitItem().hot, sub.base_.backing(), waker,
                           wake_on_add);
  }

  template <typename SubType>
  umx_err Register(const SubType &sub, const umx_waker_t &waker,
                   bool wake_on_add = false) noexcept {
    if (!sub.valid()) {
      return UMX_ERR_INVALID;
    }
    return RegisterBacking(sub.MakeWaitItem().hot, nullptr, waker, wake_on_add);
  }

  umx_err RegisterHot(detail::ChannelHotHeader *hot, const umx_waker_t &waker,
                      bool wake_on_add = false) noexcept {
    return RegisterBacking(hot, nullptr, waker, wake_on_add);
  }

  void Unregister() noexcept;
  bool active() const noexcept { return watcher_.registered; }

 private:
  umx_err RegisterBacking(detail::ChannelHotHeader *hot,
                          detail::ChannelBacking *backing,
                          const umx_waker_t &waker,
                          bool wake_on_add) noexcept;

  detail::WatcherNode watcher_{};
  detail::ChannelBacking *backing_{nullptr};
};

}  // namespace umx
