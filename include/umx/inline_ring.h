/**
 * @file inline_ring.h
 * Fixed-size lock-free channel ring operating over any contiguous RegionView
 * (StaticRegion, HeapRegion, or cross-process ShmRegion), backed by
 * `zeroring::ShmMpmcSlotRing`.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <umx/channel_header.h>
#include <umx/region.h>
#include <umx/types.h>
#include <umx/wake.h>

#include <zeroring/shm_mpmc_slot_ring.h>

namespace umx {

struct InlineRingConfig {
  uint32_t type_hash{0};
  uint32_t payload_size{0};
  uint32_t payload_align{8};
  uint32_t queue_depth{4};  // Rounded up to power of 2 in [1, 65536]
  OverflowPolicy overflow{OverflowPolicy::kOverwriteOldest};
  Durability durability{Durability::kTransientLocal};
  Scope scope{Scope::kMachine};
  Encoding encoding{Encoding::kRawPod};
  RetentionPolicy retention{RetentionPolicy::kDefault};
  uint32_t max_tracked_consumers{0};  // 0 => default (16 SHM / 8 MCU), max 16
};

class InlineWriter;
class InlineReader;

/// Validated view over a formatted InlineRing memory region.
class InlineRing {
 public:
  InlineRing() noexcept = default;

  /// Compute exact byte size required for a region hosting `cfg` (0 if invalid).
  static size_t RequiredBytes(const InlineRingConfig &cfg) noexcept;

  /// Initialize a fresh region (or recover an abandoned SHM region when
  /// `was_abandoned == true`, incrementing `epoch` while preserving matching contract).
  umx_err Init(RegionView region, const InlineRingConfig &cfg,
               bool was_abandoned = false) noexcept;

  /// Attach to an already-initialized region with zero-trust contract & bounds verification.
  umx_err Attach(RegionView region, const InlineRingConfig &expected_cfg) noexcept;

  bool valid() const noexcept { return contract_ != nullptr && hot_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }

  const ChannelContractHeader *contract() const noexcept { return contract_; }
  ChannelHotHeader *hot() const noexcept { return hot_; }
  uint8_t *base() const noexcept { return base_; }
  size_t size() const noexcept { return size_; }

  uint32_t SubscriberCount() const noexcept;
  uint32_t PublisherCount() const noexcept;
  uint32_t Epoch() const noexcept;

  /// Scan ConsumerTable & writing slots for dead OS processes (`ESRCH`) and release
  /// their strict backpressure slots. Returns number of reclaimed entries.
  uint32_t ReclaimStaleConsumers() noexcept;

  /// Explicitly reclaim all slots owned by `dead_owner_id`.
  uint32_t ReclaimOwner(uint32_t dead_owner_id) noexcept;

 private:
  friend class InlineWriter;
  friend class InlineReader;
  friend class InlineLoan;

  uint8_t *base_{nullptr};
  size_t size_{0};
  const ChannelContractHeader *contract_{nullptr};
  ChannelHotHeader *hot_{nullptr};
};

/// RAII handle for in-place zero-copy slot construction on an InlineWriter.
/// Automatically discards the claimed slot on scope exit if Send() was not called.
class InlineLoan {
 public:
  InlineLoan() noexcept = default;
  ~InlineLoan() noexcept { Discard(); }

  InlineLoan(const InlineLoan &) = delete;
  InlineLoan &operator=(const InlineLoan &) = delete;

  InlineLoan(InlineLoan &&other) noexcept;
  InlineLoan &operator=(InlineLoan &&other) noexcept;

  bool valid() const noexcept { return res_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  void *data() noexcept { return res_.data(); }
  const void *data() const noexcept { return res_.data(); }
  uint32_t capacity() const noexcept { return res_.capacity(); }
  uint32_t seq() const noexcept { return res_.seq(); }

  umx_err Send(uint64_t stamp_ns = 0, uint16_t flags = 0) noexcept;
  void Discard() noexcept;

 private:
  friend class InlineWriter;
  using ZrRing = zeroring::ShmMpmcSlotRing<detail::UmxZrMeta>;

  InlineRing ring_{};
  ZrRing::Reservation res_{};
  uint32_t source_id_{0};
};

/// Publisher endpoint attached to an InlineRing.
class InlineWriter {
 public:
  InlineWriter() noexcept = default;
  ~InlineWriter() noexcept { Close(); }

  InlineWriter(const InlineWriter &) = delete;
  InlineWriter &operator=(const InlineWriter &) = delete;

  InlineWriter(InlineWriter &&other) noexcept;
  InlineWriter &operator=(InlineWriter &&other) noexcept;

  umx_err Bind(const InlineRing &ring, uint32_t source_id = 0) noexcept;
  void Close() noexcept;

  bool valid() const noexcept { return ring_.valid() && writer_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  /// Copy `data` (of length `contract()->payload_size`) into the next ring slot.
  umx_err Publish(const void *data, uint64_t stamp_ns = 0,
                  uint16_t flags = 0) noexcept;

  /// Claim a slot for zero-copy in-place construction.
  umx_err Loan(InlineLoan *out_loan) noexcept;

  uint32_t SubscriberCount() const noexcept { return ring_.SubscriberCount(); }

 private:
  using ZrRing = zeroring::ShmMpmcSlotRing<detail::UmxZrMeta>;

  InlineRing ring_{};
  ZrRing::Writer writer_{};
  uint32_t source_id_{0};
};

/// Subscriber endpoint attached to an InlineRing (100% lock-free read path).
class InlineReader {
 public:
  InlineReader() noexcept = default;
  ~InlineReader() noexcept { Close(); }

  InlineReader(const InlineReader &) = delete;
  InlineReader &operator=(const InlineReader &) = delete;

  InlineReader(InlineReader &&other) noexcept;
  InlineReader &operator=(InlineReader &&other) noexcept;

  umx_err Bind(const InlineRing &ring,
               ConsumePolicy policy = ConsumePolicy::kSequential) noexcept {
    SubscribeOptions opts{};
    opts.consume = policy;
    return Bind(ring, opts);
  }
  umx_err Bind(const InlineRing &ring, const SubscribeOptions &opts) noexcept;
  void Close() noexcept;

  bool valid() const noexcept { return ring_.valid() && reader_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  /// Non-blocking check whether at least one unread committed sample is ready.
  bool HasData() const noexcept;

  /// Block until unread data arrives, `timeout_ns` expires, or interrupted by
  /// signal (`EINTR`) / `*cancel == true` (`timeout_ns < 0` waits indefinitely).
  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept;

  /// Build a WaitChannelItem for multi-channel single-thread WaitAnyChannel().
  WaitChannelItem MakeWaitItem() const noexcept;

  /// Non-blocking lock-free read into `dst` (must hold `contract()->payload_size` bytes).
  /// Returns UMX_OK on success, UMX_ERR_EMPTY if no new sample is ready.
  umx_err TryTake(void *dst, SampleMeta *meta_out = nullptr) noexcept;

  uint64_t dropped_count() const noexcept { return reader_.dropped_frames(); }
  uint32_t next_seq() const noexcept { return reader_.next_seq(); }
  uint32_t group_id() const noexcept { return group_id_; }
  bool is_strict() const noexcept { return is_strict_; }

 private:
  using ZrRing = zeroring::ShmMpmcSlotRing<detail::UmxZrMeta>;

  InlineRing ring_{};
  ZrRing::Reader reader_{};
  uint32_t group_id_{0};
  bool is_strict_{false};
};

}  // namespace umx
