/**
 * @file zero_copy_ring.h
 * Zero-hole variable-length & large-payload zero-copy channel operating over
 * any contiguous RegionView (StaticRegion, HeapRegion, or ShmRegion), backed
 * by `zeroring::ShmMpmcVarRing`.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <umx/channel_header.h>
#include <umx/region.h>
#include <umx/types.h>
#include <umx/wake.h>

#include <zeroring/shm_mpmc_var_ring.h>

namespace umx {

constexpr size_t kMaxZeroCopySubscribers = 16u;
constexpr size_t kMaxHeldViewsPerSubscriber = 8u;

struct ZeroCopyRingConfig {
  uint32_t type_hash{0};
  uint32_t max_payload_size{0};     // 0 => up to arena_bytes / 2
  uint32_t payload_align{64};       // Power of 2 in [4, 128]; 64B for SIMD/DMA
  uint32_t queue_depth{8};          // Logical descriptor depth, pow2 in [2, 2048]
  size_t arena_bytes{65536};        // Contiguous byte pool size, pow2 in [64, 512MiB]
  uint32_t max_subscribers{8};      // HeldTable endpoint slots in [1, 16]
  OverflowPolicy overflow{OverflowPolicy::kOverwriteOldest};
  Durability durability{Durability::kTransientLocal};
  Scope scope{Scope::kMachine};
  Encoding encoding{Encoding::kRawBytes};
  RetentionPolicy retention{RetentionPolicy::kDefault};
  uint32_t max_tracked_consumers{0};  // 0 => default (16 SHM / 8 MCU), max 16
};

class ZeroCopyWriter;
class ZeroCopyReader;
class ZeroCopyLoan;
class SampleView;

/// Validated view over a formatted ZeroCopyRing memory region.
class ZeroCopyRing {
 public:
  ZeroCopyRing() noexcept = default;

  /// Compute exact byte size required for a region hosting `cfg` (0 if invalid).
  static size_t RequiredBytes(const ZeroCopyRingConfig &cfg) noexcept;

  /// Initialize a fresh region (or recover an abandoned SHM region when
  /// `was_abandoned == true`, incrementing `epoch`).
  umx_err Init(RegionView region, const ZeroCopyRingConfig &cfg,
               bool was_abandoned = false) noexcept;

  /// Attach to an existing region with zero-trust contract & geometry validation.
  umx_err Attach(RegionView region, const ZeroCopyRingConfig &expected_cfg) noexcept;

  bool valid() const noexcept { return contract_ != nullptr && hot_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }

  const ChannelContractHeader *contract() const noexcept { return contract_; }
  ChannelHotHeader *hot() const noexcept { return hot_; }
  uint8_t *base() const noexcept { return base_; }
  size_t size() const noexcept { return size_; }

  size_t ArenaCapacity() const noexcept;
  uint32_t GranuleBytes() const noexcept;
  size_t FreeArenaBytes() const noexcept;

  uint32_t SubscriberCount() const noexcept;
  uint32_t PublisherCount() const noexcept;
  uint32_t Epoch() const noexcept;

  /// Scan HeldTable & ConsumerTable for dead OS processes (`ESRCH`) and reclaim
  /// leaked SampleViews and strict subscriber cursors.
  uint32_t ReclaimStaleEndpoints() noexcept;

  /// Explicitly reclaim all resources held by `dead_owner_id` (non-zero PID/owner tag).
  uint32_t ReclaimOwner(uint32_t dead_owner_id) noexcept;

 private:
  friend class ZeroCopyWriter;
  friend class ZeroCopyReader;
  friend class ZeroCopyLoan;
  friend class SampleView;

  uint8_t *base_{nullptr};
  size_t size_{0};
  const ChannelContractHeader *contract_{nullptr};
  ChannelHotHeader *hot_{nullptr};
};

/// Move-only RAII writer handle for zero-copy in-place variable-length construction.
/// Automatically discards the loan and reclaims arena bytes on scope exit if not sent.
class ZeroCopyLoan {
 public:
  ZeroCopyLoan() noexcept = default;
  ~ZeroCopyLoan() noexcept { Discard(); }

  ZeroCopyLoan(const ZeroCopyLoan &) = delete;
  ZeroCopyLoan &operator=(const ZeroCopyLoan &) = delete;

  ZeroCopyLoan(ZeroCopyLoan &&other) noexcept;
  ZeroCopyLoan &operator=(ZeroCopyLoan &&other) noexcept;

  bool valid() const noexcept { return res_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  void *data() noexcept { return res_.data(); }
  const void *data() const noexcept { return res_.data(); }
  uint8_t *bytes() noexcept { return reinterpret_cast<uint8_t *>(res_.data()); }
  uint32_t capacity() const noexcept { return res_.capacity(); }
  uint32_t seq() const noexcept { return res_.seq(); }

  /// Commit `actual_len` (<= capacity()) bytes and shrink unused trailing granules
  /// back into the arena when no concurrent writer has allocated behind this loan.
  umx_err Send(uint32_t actual_len, uint64_t stamp_ns = 0,
               uint16_t flags = 0) noexcept;

  void Discard() noexcept;

 private:
  friend class ZeroCopyWriter;
  using ZrRing = zeroring::ShmMpmcVarRing<detail::UmxZrMeta>;

  ZeroCopyRing ring_{};
  ZrRing::Reservation res_{};
  uint32_t source_id_{0};
};

/// Move-only RAII zero-copy read lease pointing directly into the shared Byte Arena.
/// Decrements descriptor refcount and triggers FIFO arena reclamation on destruction.
class SampleView {
 public:
  SampleView() noexcept = default;
  ~SampleView() noexcept { Release(); }

  SampleView(const SampleView &) = delete;
  SampleView &operator=(const SampleView &) = delete;

  SampleView(SampleView &&other) noexcept;
  SampleView &operator=(SampleView &&other) noexcept;

  bool valid() const noexcept { return view_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  const void *data() const noexcept { return view_.data(); }
  const uint8_t *bytes() const noexcept {
    return static_cast<const uint8_t *>(view_.data());
  }
  uint32_t size() const noexcept { return meta_.payload_len; }
  const SampleMeta &meta() const noexcept { return meta_; }

  void Release() noexcept;

 private:
  friend class ZeroCopyReader;
  using ZrRing = zeroring::ShmMpmcVarRing<detail::UmxZrMeta>;

  ZrRing::View view_{};
  SampleMeta meta_{};
};

/// Publisher endpoint attached to a ZeroCopyRing.
class ZeroCopyWriter {
 public:
  ZeroCopyWriter() noexcept = default;
  ~ZeroCopyWriter() noexcept { Close(); }

  ZeroCopyWriter(const ZeroCopyWriter &) = delete;
  ZeroCopyWriter &operator=(const ZeroCopyWriter &) = delete;

  ZeroCopyWriter(ZeroCopyWriter &&other) noexcept;
  ZeroCopyWriter &operator=(ZeroCopyWriter &&other) noexcept;

  umx_err Bind(const ZeroCopyRing &ring, uint32_t source_id = 0) noexcept;
  void Close() noexcept;

  bool valid() const noexcept { return ring_.valid() && writer_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  /// Reserve `size` contiguous bytes in the arena for zero-copy in-place writing.
  umx_err LoanBytes(uint32_t size, ZeroCopyLoan *out_loan) noexcept;

  /// Convenience helper: LoanBytes(size) + memcpy + Send(size).
  umx_err Publish(const void *data, uint32_t size, uint64_t stamp_ns = 0,
                  uint16_t flags = 0) noexcept;

  uint32_t SubscriberCount() const noexcept { return ring_.SubscriberCount(); }

 private:
  using ZrRing = zeroring::ShmMpmcVarRing<detail::UmxZrMeta>;

  ZeroCopyRing ring_{};
  ZrRing::Writer writer_{};
  uint32_t max_payload_bytes_{0};
  uint32_t source_id_{0};
};

/// Subscriber endpoint attached to a ZeroCopyRing (1-writer N-reader zero-copy).
class ZeroCopyReader {
 public:
  ZeroCopyReader() noexcept = default;
  ~ZeroCopyReader() noexcept { Close(); }

  ZeroCopyReader(const ZeroCopyReader &) = delete;
  ZeroCopyReader &operator=(const ZeroCopyReader &) = delete;

  ZeroCopyReader(ZeroCopyReader &&other) noexcept;
  ZeroCopyReader &operator=(ZeroCopyReader &&other) noexcept;

  /// Bind to `ring`. When `owner_id == 0` on POSIX SHM builds, defaults to OS PID
  /// for automatic SIGKILL HeldTable crash reclamation.
  umx_err Bind(const ZeroCopyRing &ring,
               ConsumePolicy policy = ConsumePolicy::kSequential,
               uint32_t owner_id = 0) noexcept {
    SubscribeOptions opts{};
    opts.consume = policy;
    opts.owner_id = owner_id;
    return Bind(ring, opts);
  }
  umx_err Bind(const ZeroCopyRing &ring, const SubscribeOptions &opts) noexcept;
  void Close() noexcept;

  bool valid() const noexcept { return ring_.valid() && reader_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  bool HasData() const noexcept;

  /// Block until unread data arrives, `timeout_ns` expires, or interrupted by
  /// signal (`EINTR`) / `*cancel == true` (`timeout_ns < 0` waits indefinitely).
  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept;

  /// Build a WaitChannelItem for multi-channel single-thread WaitAnyChannel().
  WaitChannelItem MakeWaitItem() const noexcept;

  /// Acquire a zero-copy read-only SampleView without copying payload bytes.
  umx_err TryTakeView(SampleView *out_view) noexcept;

  uint64_t dropped_count() const noexcept { return reader_.dropped_frames(); }
  uint32_t next_seq() const noexcept { return reader_.next_seq(); }
  uint32_t group_id() const noexcept { return group_id_; }
  bool is_strict() const noexcept { return is_strict_; }

 private:
  using ZrRing = zeroring::ShmMpmcVarRing<detail::UmxZrMeta>;

  ZeroCopyRing ring_{};
  ZrRing::Reader reader_{};
  uint32_t group_id_{0};
  bool is_strict_{false};
};

}  // namespace umx
