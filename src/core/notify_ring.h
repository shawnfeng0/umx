/**
 * @file notify_ring.h
 * Fixed-capacity lock-free MPSC notification event ring (ISR / signal-handler
 * safe, 32-bit atomics only, zero heap allocation for default capacity).
 *
 * When the ring is full or CAS contention exceeds its bounded retry budget,
 * `TryPush()` never spins or blocks: it sets `rescan_all_` and increments
 * `overflow_count_` so the dispatcher still delivers every dirty topic.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <new>

#include <umx_pal/pal.h>

namespace umx {
namespace detail {

class MpscEventRing {
 public:
#ifndef UMX_NOTIFY_EVENT_RING_CAP
#if UMX_SINGLE_CORE_MCU
#define UMX_NOTIFY_EVENT_RING_CAP 16u
#else
#define UMX_NOTIFY_EVENT_RING_CAP 256u
#endif
#endif
  static constexpr uint32_t kDefaultCapacity =
      static_cast<uint32_t>(UMX_NOTIFY_EVENT_RING_CAP);
  static constexpr uint32_t kMaxCapacity = 65536u;
  static_assert(kDefaultCapacity >= 4u &&
                    (kDefaultCapacity & (kDefaultCapacity - 1u)) == 0u &&
                    kDefaultCapacity <= kMaxCapacity,
                "UMX_NOTIFY_EVENT_RING_CAP must be a power of 2 in [4, 65536]");
  static constexpr uint32_t kMaxPushTries = 8u;

  MpscEventRing() noexcept { Init(kDefaultCapacity); }

  ~MpscEventRing() noexcept { ReleaseExternal(); }

  MpscEventRing(const MpscEventRing &) = delete;
  MpscEventRing &operator=(const MpscEventRing &) = delete;

  bool Init(uint32_t requested_cap) noexcept {
    uint32_t cap = (requested_cap == 0u) ? kDefaultCapacity : requested_cap;
    if (cap < 4u) {
      cap = 4u;
    }
    if (cap > kMaxCapacity) {
      cap = kMaxCapacity;
    }
    cap = RoundUpPow2U32(cap);

    ReleaseExternal();

    if (cap <= kDefaultCapacity) {
      slots_ = inline_slots_;
      external_ = false;
    } else {
      void *mem = pal::AllocAligned(static_cast<size_t>(cap) * sizeof(Slot),
                                    alignof(Slot));
      if (!mem) {
        slots_ = inline_slots_;
        cap_ = kDefaultCapacity;
        mask_ = kDefaultCapacity - 1u;
        ResetStateLocked();
        return false;
      }
      slots_ = static_cast<Slot *>(mem);
      for (uint32_t i = 0u; i < cap; ++i) {
        ::new (&slots_[i]) Slot{};
      }
      external_ = true;
    }

    cap_ = cap;
    mask_ = cap - 1u;
    ResetStateLocked();
    return true;
  }

  /// Lock-free, bounded-retry MPSC push (ISR & async-signal safe).
  /// Never spins indefinitely: on full ring or contention exhaustion, sets
  /// `rescan_all_` and returns false so no dirty topic is ever lost.
  bool TryPush(uint32_t topic_id) noexcept {
    uint32_t pos = tail_.load(std::memory_order_relaxed);
    for (uint32_t tries = 0u; tries < kMaxPushTries; ++tries) {
      Slot &s = slots_[pos & mask_];
      const uint32_t seq = s.seq.load(std::memory_order_acquire);
      const uint32_t udiff = seq - pos;
      if (udiff == 0u) {
        if (tail_.compare_exchange_weak(pos, pos + 1u,
                                        std::memory_order_relaxed,
                                        std::memory_order_relaxed)) {
          s.topic_id = topic_id;
          s.seq.store(pos + 1u, std::memory_order_release);
          return true;
        }
      } else if ((udiff & 0x80000000u) != 0u) {
        // Ring is full (`seq < pos` in modular 32-bit order).
        rescan_all_.store(1u, std::memory_order_release);
        overflow_count_.fetch_add(1u, std::memory_order_relaxed);
        return false;
      } else {
        pos = tail_.load(std::memory_order_relaxed);
      }
    }
    rescan_all_.store(1u, std::memory_order_release);
    overflow_count_.fetch_add(1u, std::memory_order_relaxed);
    return false;
  }

  /// Single-consumer pop. Call strictly from the single dispatcher context.
  bool TryPop(uint32_t *out_topic_id) noexcept {
    if (!out_topic_id) {
      return false;
    }
    Slot &s = slots_[head_ & mask_];
    const uint32_t seq = s.seq.load(std::memory_order_acquire);
    if (seq != head_ + 1u) {
      return false;
    }
    *out_topic_id = s.topic_id;
    s.seq.store(head_ + cap_, std::memory_order_release);
    ++head_;
    return true;
  }

  bool ConsumeRescanAll() noexcept {
    return rescan_all_.exchange(0u, std::memory_order_seq_cst) != 0u;
  }

  void RequestRescanAll() noexcept {
    rescan_all_.store(1u, std::memory_order_release);
  }

  uint32_t overflow_count() const noexcept {
    return overflow_count_.load(std::memory_order_acquire);
  }

  uint32_t capacity() const noexcept { return cap_; }

 private:
  struct Slot {
    std::atomic<uint32_t> seq{0u};
    uint32_t topic_id{0u};
  };

  static constexpr uint32_t RoundUpPow2U32(uint32_t v) noexcept {
    if (v <= 1u) return 1u;
    uint32_t p = 1u;
    while (p < v) {
      p <<= 1u;
    }
    return p;
  }

  void ReleaseExternal() noexcept {
    if (external_ && slots_ != nullptr) {
      pal::FreeAligned(slots_);
    }
    slots_ = inline_slots_;
    external_ = false;
  }

  void ResetStateLocked() noexcept {
    for (uint32_t i = 0u; i < cap_; ++i) {
      slots_[i].seq.store(i, std::memory_order_relaxed);
      slots_[i].topic_id = 0u;
    }
    tail_.store(0u, std::memory_order_relaxed);
    head_ = 0u;
    rescan_all_.store(0u, std::memory_order_relaxed);
    overflow_count_.store(0u, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);
  }

  Slot inline_slots_[kDefaultCapacity]{};
  Slot *slots_{inline_slots_};
  uint32_t cap_{kDefaultCapacity};
  uint32_t mask_{kDefaultCapacity - 1u};
  bool external_{false};

  alignas(pal::kCacheLineSize) std::atomic<uint32_t> tail_{0u};
  alignas(pal::kCacheLineSize) uint32_t head_{0u};
  std::atomic<uint32_t> rescan_all_{0u};
  std::atomic<uint32_t> overflow_count_{0u};
};

}  // namespace detail
}  // namespace umx
