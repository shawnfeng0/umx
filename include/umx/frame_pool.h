/**
 * @file frame_pool.h
 * Mode C: Fixed-size large-frame zero-copy non-blocking channel (FramePool /
 * SnapshotPool) operating over any contiguous RegionView (StaticRegion,
 * HeapRegion, or cross-process ShmRegion), backed by `zeroring::ShmFramePool`.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <umx/channel_header.h>
#include <umx/region.h>
#include <umx/types.h>
#include <umx/wake.h>

#include <zeroring/shm_frame_pool.h>

namespace umx {

constexpr size_t kMaxFramePoolSubscribers = 16u;
constexpr size_t kMaxHeldFramesPerSubscriber = 8u;
constexpr uint32_t kMaxFramePoolSlots = 256u;

struct FramePoolConfig {
  uint32_t type_hash{0u};
  uint32_t frame_bytes{0u};          // Fixed max byte size per frame (required > 0)
  uint32_t slot_count{4u};           // Number of frame slots in [2, 256]; >= MaxPinned + 2
  uint32_t payload_align{64u};       // Power of 2 in [8, 128]; default 64B for SIMD/DMA
  uint32_t max_subscribers{8u};      // HeldTable slots in [1, 16]
  Durability durability{Durability::kTransientLocal};
  Scope scope{Scope::kMachine};
  Encoding encoding{Encoding::kRawBytes};
};

class FramePoolWriter;
class FramePoolReader;
class FramePoolLoan;
class FramePoolView;

/// Validated view over a formatted FramePool memory region.
class FramePool {
 public:
  FramePool() noexcept = default;

  static size_t RequiredBytes(const FramePoolConfig &cfg) noexcept;

  umx_err Init(RegionView region, const FramePoolConfig &cfg,
               bool was_abandoned = false) noexcept;

  umx_err Attach(RegionView region, const FramePoolConfig &expected_cfg) noexcept;

  bool valid() const noexcept { return contract_ != nullptr && hot_ != nullptr; }
  explicit operator bool() const noexcept { return valid(); }

  const ChannelContractHeader *contract() const noexcept { return contract_; }
  ChannelHotHeader *hot() const noexcept { return hot_; }
  uint8_t *base() const noexcept { return base_; }
  size_t size() const noexcept { return size_; }

  uint32_t FrameBytes() const noexcept {
    return contract_ ? contract_->payload_size : 0u;
  }
  uint32_t SlotCount() const noexcept {
    return contract_ ? contract_->physical_slots : 0u;
  }
  uint32_t SubscriberCount() const noexcept;
  uint32_t PublisherCount() const noexcept;
  uint32_t Epoch() const noexcept;

  /// Reclaim leaked frame views owned by dead remote OS processes (`ESRCH`).
  uint32_t ReclaimStaleEndpoints() noexcept;

  /// Explicitly reclaim all frame views owned by `dead_owner_id`.
  uint32_t ReclaimOwner(uint32_t dead_owner_id) noexcept;

 private:
  friend class FramePoolWriter;
  friend class FramePoolReader;
  friend class FramePoolLoan;
  friend class FramePoolView;

  uint8_t *base_{nullptr};
  size_t size_{0};
  const ChannelContractHeader *contract_{nullptr};
  ChannelHotHeader *hot_{nullptr};
};

/// Move-only RAII writer loan pointing directly into a 64B-aligned frame buffer.
/// Automatically returns the slot to Free on destruction if Send() was not called.
class FramePoolLoan {
 public:
  FramePoolLoan() noexcept = default;
  ~FramePoolLoan() noexcept { Discard(); }

  FramePoolLoan(const FramePoolLoan &) = delete;
  FramePoolLoan &operator=(const FramePoolLoan &) = delete;

  FramePoolLoan(FramePoolLoan &&other) noexcept;
  FramePoolLoan &operator=(FramePoolLoan &&other) noexcept;

  bool valid() const noexcept { return res_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  void *data() noexcept { return res_.data(); }
  const void *data() const noexcept { return res_.data(); }
  uint8_t *bytes() noexcept { return reinterpret_cast<uint8_t *>(res_.data()); }
  uint32_t capacity() const noexcept { return res_.capacity(); }
  uint32_t slot_index() const noexcept { return res_.slot_index(); }

  /// Publish `actual_len` bytes (<= capacity()).
  umx_err Send(uint32_t actual_len, uint64_t stamp_ns = 0u,
               uint16_t flags = 0u) noexcept;

  /// Convenience: publish the full `capacity()` frame bytes.
  umx_err SendFull(uint64_t stamp_ns = 0u, uint16_t flags = 0u) noexcept {
    return Send(capacity(), stamp_ns, flags);
  }

  void Discard() noexcept;

 private:
  friend class FramePoolWriter;
  using ZrPool = zeroring::ShmFramePool<detail::UmxZrMeta>;

  FramePool pool_{};
  ZrPool::Reservation res_{};
  uint32_t source_id_{0u};
};

/// Move-only RAII zero-copy read lease pointing directly into the shared frame slot.
/// Safe to outlive FramePoolReader; releases slot pin immediately on destruction.
class FramePoolView {
 public:
  FramePoolView() noexcept = default;
  ~FramePoolView() noexcept { Release(); }

  FramePoolView(const FramePoolView &) = delete;
  FramePoolView &operator=(const FramePoolView &) = delete;

  FramePoolView(FramePoolView &&other) noexcept;
  FramePoolView &operator=(FramePoolView &&other) noexcept;

  bool valid() const noexcept { return view_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  const void *data() const noexcept { return view_.data(); }
  const uint8_t *bytes() const noexcept {
    return static_cast<const uint8_t *>(view_.data());
  }
  uint32_t size() const noexcept { return meta_.payload_len; }
  uint32_t slot_index() const noexcept { return view_.slot_index(); }
  const SampleMeta &meta() const noexcept { return meta_; }

  void Release() noexcept;

 private:
  friend class FramePoolReader;
  using ZrPool = zeroring::ShmFramePool<detail::UmxZrMeta>;

  ZrPool::View view_{};
  SampleMeta meta_{};
};

/// Publisher endpoint attached to a FramePool.
class FramePoolWriter {
 public:
  FramePoolWriter() noexcept = default;
  ~FramePoolWriter() noexcept { Close(); }

  FramePoolWriter(const FramePoolWriter &) = delete;
  FramePoolWriter &operator=(const FramePoolWriter &) = delete;

  FramePoolWriter(FramePoolWriter &&other) noexcept;
  FramePoolWriter &operator=(FramePoolWriter &&other) noexcept;

  umx_err Bind(const FramePool &pool, uint32_t source_id = 0u) noexcept;
  void Close() noexcept;

  bool valid() const noexcept { return pool_.valid() && writer_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  /// Claim an unpinned frame buffer for zero-copy in-place writing (wait-free
  /// skip of reader-pinned slots). Returns UMX_ERR_BUSY only if all slots are
  /// simultaneously pinned by live readers or concurrent writers.
  umx_err LoanFrame(FramePoolLoan *out_loan) noexcept;

  /// Convenience: LoanFrame + memcpy + Send(len).
  umx_err Publish(const void *data, uint32_t len, uint64_t stamp_ns = 0u,
                  uint16_t flags = 0u) noexcept;

  uint32_t SubscriberCount() const noexcept { return pool_.SubscriberCount(); }

 private:
  using ZrPool = zeroring::ShmFramePool<detail::UmxZrMeta>;

  FramePool pool_{};
  ZrPool::Writer writer_{};
  uint32_t source_id_{0u};
};

/// Subscriber endpoint attached to a FramePool (1-writer N-reader zero-copy).
class FramePoolReader {
 public:
  FramePoolReader() noexcept = default;
  ~FramePoolReader() noexcept { Close(); }

  FramePoolReader(const FramePoolReader &) = delete;
  FramePoolReader &operator=(const FramePoolReader &) = delete;

  FramePoolReader(FramePoolReader &&other) noexcept;
  FramePoolReader &operator=(FramePoolReader &&other) noexcept;

  umx_err Bind(const FramePool &pool,
               ConsumePolicy policy = ConsumePolicy::kSequential,
               uint32_t owner_id = 0u) noexcept;
  void Close() noexcept;

  bool valid() const noexcept { return pool_.valid() && reader_.valid(); }
  explicit operator bool() const noexcept { return valid(); }

  bool HasData() const noexcept;

  umx_err WaitForData(int64_t timeout_ns,
                      const std::atomic<bool> *cancel = nullptr) const noexcept;

  WaitChannelItem MakeWaitItem() const noexcept;

  /// Acquire a zero-copy FramePoolView pinned against overwrite until released.
  umx_err TryTakeView(FramePoolView *out_view) noexcept;

  uint64_t dropped_count() const noexcept { return reader_.dropped_frames(); }

 private:
  using ZrPool = zeroring::ShmFramePool<detail::UmxZrMeta>;

  FramePool pool_{};
  ZrPool::Reader reader_{};
};

}  // namespace umx
