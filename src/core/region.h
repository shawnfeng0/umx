/**
 * @file region.h
 * Internal contiguous memory region abstractions for UMX channels:
 *   - RegionView:   non-owning (uint8_t*, size_t) slice
 *   - StaticRegion: caller-provided static buffer (MCU zero-heap mode)
 *   - HeapRegion:   aligned heap buffer via umx::pal::AllocAligned
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {

struct RegionView {
  uint8_t *data{nullptr};
  size_t size{0};

  bool valid() const noexcept { return data != nullptr && size > 0; }
  explicit operator bool() const noexcept { return valid(); }
};

class StaticRegion {
 public:
  StaticRegion() noexcept = default;

  /// Attach an external buffer; verifies `required_alignment` (power of two).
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

  /// Allocate and zero-initialize `size` bytes aligned to `alignment` (default 64B).
  umx_err Allocate(size_t size, size_t alignment = 64) noexcept;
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
