/**
 * @file region.h
 * Contiguous memory region abstractions for UMX channels:
 *   - RegionView:   non-owning (uint8_t*, size_t) slice passed to RingChannel
 *   - StaticRegion: caller-provided static buffer (MCU zero-heap mode)
 *   - HeapRegion:   128-byte aligned heap buffer via umx::pal::AllocAligned
 *   - ShmRegion:    lock-free-ready POSIX file-backed mmap region with
 *                   flock-serialized init, physical preallocation (anti-SIGBUS),
 *                   and lock-downgrade liveness tracking (Linux & macOS).
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {

constexpr size_t kMaxTopicLength = 120;
constexpr size_t kMaxDomainLength = 48;
constexpr size_t kMaxShmPathLength = 256;

/// Validate a canonical UMX topic name:
///   - Must start with '/' and not end with '/'
///   - Length in [2, kMaxTopicLength]
///   - Allowed chars: [A-Za-z0-9_./@-] (no '~', spaces, or control chars)
///   - No empty segments ("//") or dot segments ("/." or "/..")
bool ValidateTopicName(const char *topic) noexcept;

/// Validate a domain identifier ([A-Za-z0-9_-], length in [1, kMaxDomainLength]).
bool ValidateDomainName(const char *domain) noexcept;

/// Reversible 1-to-1 encoding between topic path ("/sensor/imu/0") and flat
/// filename ("sensor~imu~0.shm") with zero collision and zero path traversal.
bool EncodeTopicFilename(const char *topic, char *out_buf, size_t out_cap) noexcept;
bool DecodeTopicFilename(const char *filename, char *out_topic, size_t out_cap) noexcept;

// ============================================================================
// RegionView (Uniform non-owning memory slice consumed by L2 Ring/Pool)
// ============================================================================

struct RegionView {
  uint8_t *data{nullptr};
  size_t size{0};

  bool valid() const noexcept { return data != nullptr && size > 0; }
  explicit operator bool() const noexcept { return valid(); }
};

// ============================================================================
// StaticRegion (Wraps caller-supplied static array — zero dynamic allocation)
// ============================================================================

class StaticRegion {
 public:
  StaticRegion() noexcept = default;

  /// Attach an external buffer; verifies `alignment` (power of two, default 64B).
  /// Optionally zero-initializes the buffer when `zero_init` is true.
  umx_err Attach(void *buffer, size_t size, size_t required_alignment = 64,
                 bool zero_init = true) noexcept;

  void Reset() noexcept {
    data_ = nullptr;
    size_ = 0;
  }

  uint8_t *data() const noexcept { return data_; }
  size_t size() const noexcept { return size_; }
  bool valid() const noexcept { return data_ != nullptr && size_ > 0; }
  RegionView view() const noexcept { return RegionView{data_, size_}; }

 private:
  uint8_t *data_{nullptr};
  size_t size_{0};
};

// ============================================================================
// HeapRegion (128-byte aligned intra-process buffer via umx::pal)
// ============================================================================

class HeapRegion {
 public:
  HeapRegion() noexcept = default;
  ~HeapRegion() noexcept { Close(); }

  HeapRegion(const HeapRegion &) = delete;
  HeapRegion &operator=(const HeapRegion &) = delete;

  HeapRegion(HeapRegion &&other) noexcept
      : data_(other.data_), size_(other.size_) {
    other.data_ = nullptr;
    other.size_ = 0;
  }

  HeapRegion &operator=(HeapRegion &&other) noexcept {
    if (this != &other) {
      Close();
      data_ = other.data_;
      size_ = other.size_;
      other.data_ = nullptr;
      other.size_ = 0;
    }
    return *this;
  }

  umx_err Allocate(size_t size,
                   size_t alignment = pal::kShmCacheLineSize) noexcept;
  void Close() noexcept;

  uint8_t *data() const noexcept { return data_; }
  size_t size() const noexcept { return size_; }
  bool valid() const noexcept { return data_ != nullptr && size_ > 0; }
  RegionView view() const noexcept { return RegionView{data_, size_}; }

 private:
  uint8_t *data_{nullptr};
  size_t size_{0};
};

}  // namespace umx
