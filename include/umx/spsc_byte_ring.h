/**
 * @file spsc_byte_ring.h
 * Zero-synchronization-primitive lock-free SPSC contiguous BipBuffer byte ring
 * backed directly by `zeroring::detail::SpscCore<uint8_t>`
 * (32-bit atomics only, Cortex-M3 / ARMv7-M safe, zero heap, zero OS headers).
 *
 * Designed for UART/SPI DMA buffers, `umx_link` framing/transport pipelines,
 * and deterministic fault-injection queues.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <new>

#include <umx_pal/pal.h>
#include <zeroring/core/spsc_core.h>

namespace umx {

struct ByteWriteSpan {
  uint8_t *data{nullptr};
  uint32_t capacity{0u};
  uint32_t start_index{0u};
  bool wrapped{false};

  bool valid() const noexcept { return data != nullptr && capacity > 0u; }
  explicit operator bool() const noexcept { return valid(); }
};

struct ByteReadSpan {
  const uint8_t *data{nullptr};
  uint32_t size{0u};
  uint32_t base_out{0u};

  bool valid() const noexcept { return data != nullptr && size > 0u; }
  explicit operator bool() const noexcept { return valid(); }
};

class SpscByteRing {
 public:
  static constexpr uint32_t kMaxCapacity = uint32_t{1u} << 30u;

  SpscByteRing() noexcept = default;
  SpscByteRing(uint8_t *storage, uint32_t capacity) noexcept {
    (void)Init(storage, capacity);
  }

  ~SpscByteRing() noexcept = default;

  SpscByteRing(const SpscByteRing &) = delete;
  SpscByteRing &operator=(const SpscByteRing &) = delete;

  /// Attach to caller-provided buffer. `capacity` must be a power of 2 in [2, 2^30].
  bool Init(uint8_t *storage, uint32_t capacity) noexcept {
    initialized_ = false;
    if (!storage || capacity < 2u || capacity > kMaxCapacity ||
        (capacity & (capacity - 1u)) != 0u) {
      storage_ = nullptr;
      capacity_ = 0u;
      return false;
    }
    storage_ = storage;
    capacity_ = capacity;
    ::new (core_raw_) CoreType(capacity, storage);
    initialized_ = true;
    cached_out_ = 0u;
    cached_in_ = 0u;
    cached_last_ = 0u;
    return true;
  }

  /// Reset indices (caller must ensure producer and consumer are quiescent).
  void Reset() noexcept {
    if (!initialized_) return;
    core()->~CoreType();
    ::new (core_raw_) CoreType(capacity_, storage_);
    cached_out_ = 0u;
    cached_in_ = 0u;
    cached_last_ = 0u;
  }

  bool valid() const noexcept {
    return initialized_ && storage_ != nullptr && capacity_ >= 2u;
  }
  explicit operator bool() const noexcept { return valid(); }
  uint32_t capacity() const noexcept { return capacity_; }

  bool Empty() const noexcept { return !valid() || core()->empty(); }

  /// Approximate total unread bytes currently buffered (safe from either side).
  uint32_t ReadableBytes() const noexcept {
    return valid() ? core()->readable() : 0u;
  }

  /// Producer-only: reserve a contiguous writable slice of `need` bytes
  /// (`1 <= need <= capacity()`). Returns invalid span if insufficient room.
  ByteWriteSpan Reserve(uint32_t need) noexcept {
    ByteWriteSpan span{};
    if (!valid() || need == 0u || need > capacity_) {
      return span;
    }
    CoreType::ReservePlan plan{};
    if (!core()->plan_reserve(need, cached_out_, plan)) {
      return ByteWriteSpan{};
    }
    span.data = storage_ + plan.data_offset;
    span.capacity = need;
    span.start_index = plan.start_index;
    span.wrapped = plan.wrapped;
    return span;
  }

  /// Producer-only: publish `actual_len` (<= span.capacity) bytes from a
  /// previous Reserve() call (supports Shrink-on-Commit; actual_len == 0 aborts).
  void Commit(const ByteWriteSpan &span, uint32_t actual_len) noexcept {
    if (!valid() || !span.valid() || actual_len == 0u ||
        actual_len > span.capacity) {
      return;
    }
    core()->publish_commit(span.start_index, actual_len, span.wrapped);
  }

  /// Producer-only convenience: write all `len` bytes contiguously or fail.
  bool WriteAll(const void *src, uint32_t len) noexcept {
    if (len == 0u) return valid();
    if (!src) return false;
    ByteWriteSpan span = Reserve(len);
    if (!span) return false;
    ::memcpy(span.data, src, len);
    Commit(span, len);
    return true;
  }

  /// Producer-only stream write: writes as many bytes as currently fit (may
  /// split across buffer wrap) and returns total bytes written.
  uint32_t WriteStream(const void *src, uint32_t len) noexcept {
    if (!valid() || !src || len == 0u) return 0u;
    return static_cast<uint32_t>(core()->try_push_stream(
        static_cast<const uint8_t *>(src), static_cast<size_t>(len),
        cached_out_, [](size_t) noexcept {}));
  }

  /// Consumer-only: inspect next contiguous readable slice without copying.
  ByteReadSpan Peek() noexcept {
    ByteReadSpan span{};
    if (!valid()) return span;
    const uint32_t cur = core()->load_out_acquire();
    CoreType::ReadPlan plan{};
    if (!core()->plan_read(cached_in_, cached_last_, plan) ||
        plan.c0_size == 0u) {
      return span;
    }
    span.data = plan.c0_ptr;
    span.size = plan.c0_size;
    const uint32_t mask = capacity_ - 1u;
    span.base_out = (plan.c0_ptr == storage_ + (cur & mask))
                        ? cur
                        : core()->next_buffer(cur);
    return span;
  }

  /// Consumer-only: release `len` (<= span.size) bytes from a previous Peek().
  void Consume(const ByteReadSpan &span, uint32_t len) noexcept {
    if (!valid() || !span.valid() || len == 0u || len > span.size) {
      return;
    }
    core()->publish_release(span.base_out + len);
  }

  /// Consumer-only convenience: copy up to `max_len` bytes into `dst` (crossing
  /// wrap boundary if needed) and return total bytes read.
  uint32_t Read(void *dst, uint32_t max_len) noexcept {
    if (!valid() || !dst || max_len == 0u) return 0u;
    auto *out_bytes = static_cast<uint8_t *>(dst);
    uint32_t total = 0u;
    for (int pass = 0; pass < 2 && total < max_len; ++pass) {
      ByteReadSpan span = Peek();
      if (!span) break;
      const uint32_t take =
          (max_len - total) < span.size ? (max_len - total) : span.size;
      ::memcpy(out_bytes + total, span.data, take);
      Consume(span, take);
      total += take;
    }
    return total;
  }

 private:
  using CoreType = zeroring::detail::SpscCore<uint8_t>;

  CoreType *core() noexcept { return reinterpret_cast<CoreType *>(core_raw_); }
  const CoreType *core() const noexcept {
    return reinterpret_cast<const CoreType *>(core_raw_);
  }

  alignas(CoreType) uint8_t core_raw_[sizeof(CoreType)]{};
  uint8_t *storage_{nullptr};
  uint32_t capacity_{0u};
  uint32_t cached_out_{0u};
  uint32_t cached_in_{0u};
  uint32_t cached_last_{0u};
  bool initialized_{false};
};

static_assert(std::is_trivially_destructible_v<SpscByteRing>,
              "SpscByteRing must remain trivially destructible for zero-atexit RTOS statics");

/// Fixed-capacity inline-storage wrapper around SpscByteRing (zero heap).
template <uint32_t kCapacity>
class StaticSpscByteRing : public SpscByteRing {
  static_assert(kCapacity >= 2u && kCapacity <= SpscByteRing::kMaxCapacity &&
                    (kCapacity & (kCapacity - 1u)) == 0u,
                "StaticSpscByteRing capacity must be a power of 2 in [2, 2^30]");

 public:
  StaticSpscByteRing() noexcept : SpscByteRing(buf_, kCapacity) {}

 private:
  alignas(8) uint8_t buf_[kCapacity]{};
};

}  // namespace umx
