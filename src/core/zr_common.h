/**
 * @file zr_common.h
 * Internal shared translation & lifecycle helpers bridging UMX L2 channels
 * (`InlineRing`, `ZeroCopyRing`, `FramePool`) onto `zeroring` 32-bit lock-free
 * SHM engines (`ShmMpmcSlotRing`, `ShmMpmcVarRing`, `ShmFramePool`).
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include <umx/channel_header.h>
#include <umx/types.h>
#include <umx/wake.h>
#include <umx_pal/pal.h>

#include <zeroring/shm_frame_pool.h>
#include <zeroring/shm_mpmc_slot_ring.h>
#include <zeroring/shm_mpmc_var_ring.h>

#if UMX_ENABLE_SHM
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#endif

namespace umx {
namespace detail {

constexpr size_t kUmxEnvelopeBytes =
    sizeof(ChannelContractHeader) + sizeof(ChannelHotHeader);
static_assert(kUmxEnvelopeBytes == 256u,
              "UMX channel envelope must be 256 bytes (64B/128B aligned)");

using ZrSlotRing = zeroring::ShmMpmcSlotRing<UmxZrMeta>;
using ZrVarRing = zeroring::ShmMpmcVarRing<UmxZrMeta>;
using ZrFramePool = zeroring::ShmFramePool<UmxZrMeta>;

constexpr bool IsPow2(uint64_t x) noexcept { return x != 0u && (x & (x - 1u)) == 0u; }

inline uint32_t CurrentOsPid() noexcept {
#if UMX_ENABLE_SHM
  return static_cast<uint32_t>(::getpid());
#else
  return 0u;
#endif
}

inline bool IsOsProcessDead(uint32_t pid_u32) noexcept {
#if UMX_ENABLE_SHM
  if (pid_u32 == 0u) return false;
  const pid_t pid = static_cast<pid_t>(pid_u32);
  if (pid <= 0) return false;
  return ::kill(pid, 0) == -1 && errno == ESRCH;
#else
  (void)pid_u32;
  return false;
#endif
}

struct OsProcessDeadPred {
  bool operator()(uint32_t owner_id) const noexcept {
    return IsOsProcessDead(owner_id);
  }
};

struct ScopedDeadPred {
  bool cross_process{false};
  bool operator()(uint32_t owner_id) const noexcept {
    return cross_process && IsOsProcessDead(owner_id);
  }
};

inline ScopedDeadPred DeadPredFor(const ChannelContractHeader *c) noexcept {
  return ScopedDeadPred{c != nullptr &&
                        c->scope != static_cast<uint8_t>(Scope::kProcess)};
}

inline constexpr zeroring::OverflowPolicy ToZrOverflow(OverflowPolicy p) noexcept {
  return (p == OverflowPolicy::kRejectNew)
             ? zeroring::OverflowPolicy::kWaitAllReaders
             : zeroring::OverflowPolicy::kDropOldest;
}

inline constexpr zeroring::RetentionPolicy ToZrRetention(RetentionPolicy r) noexcept {
  return (r == RetentionPolicy::kAtLeastOneConsumed)
             ? zeroring::RetentionPolicy::kAtLeastOneConsumed
             : zeroring::RetentionPolicy::kDefault;
}

inline constexpr zeroring::DeliveryMode ToZrDelivery(DeliveryMode d) noexcept {
  switch (d) {
    case DeliveryMode::kStrict:
      return zeroring::DeliveryMode::kStrict;
    case DeliveryMode::kBestEffort:
      return zeroring::DeliveryMode::kBestEffort;
    case DeliveryMode::kAuto:
    default:
      return zeroring::DeliveryMode::kAuto;
  }
}

inline constexpr zeroring::ConsumePolicy ToZrConsume(ConsumePolicy c) noexcept {
  return (c == ConsumePolicy::kLatest) ? zeroring::ConsumePolicy::kLatest
                                       : zeroring::ConsumePolicy::kSequential;
}

inline bool ResolveEffectiveStrict(const ChannelContractHeader *contract,
                                   DeliveryMode delivery) noexcept {
  if (delivery == DeliveryMode::kStrict) return true;
  if (delivery == DeliveryMode::kBestEffort) return false;
  return contract->overflow_policy ==
         static_cast<uint8_t>(OverflowPolicy::kRejectNew);
}

inline umx_err MapZrTakeStatus(zeroring::ShmTakeStatus st) noexcept {
  switch (st) {
    case zeroring::ShmTakeStatus::kOk:
      return UMX_OK;
    case zeroring::ShmTakeStatus::kEmpty:
      return UMX_ERR_EMPTY;
    case zeroring::ShmTakeStatus::kBusy:
      return UMX_ERR_BUSY;
    case zeroring::ShmTakeStatus::kCorrupted:
      return UMX_ERR_CORRUPTED;
    case zeroring::ShmTakeStatus::kInvalid:
    default:
      return UMX_ERR_INVALID;
  }
}

/// Resolve `zeroring::SubscribeStart` from UMX contract QoS + subscriber `StartPosition`
/// + live ring snapshot (`published_count`, `write_seq`, `consumed_seq`, `floor_seq`,
/// `strict_consumer_groups`, `queue_depth`).
inline zeroring::SubscribeStart ResolveZrStart(
    const ChannelContractHeader *contract, StartPosition start_pos,
    uint32_t published_count, uint32_t write_seq, uint32_t consumed_seq,
    uint32_t floor_seq, uint32_t strict_groups, uint32_t queue_depth) noexcept {
  if (start_pos == StartPosition::kFromCurrent) {
    return zeroring::SubscribeStart::kTail;
  }
  if (start_pos == StartPosition::kFromLatest) {
    return zeroring::SubscribeStart::kLatestSample;
  }
  if (start_pos == StartPosition::kFromEarliest) {
    return zeroring::SubscribeStart::kOldestAvailable;
  }

  const bool is_tl = contract->durability ==
                     static_cast<uint8_t>(Durability::kTransientLocal);
  const bool is_at_least_one =
      contract->retention_policy ==
      static_cast<uint8_t>(RetentionPolicy::kAtLeastOneConsumed);

  if (is_at_least_one) {
    if (published_count == 0u) {
      return zeroring::SubscribeStart::kOldestAvailable;
    }
    const uint32_t unconsumed = SeqDiff(write_seq, consumed_seq);
    if (unconsumed > 0u && unconsumed <= queue_depth) {
      return (unconsumed == 1u) ? zeroring::SubscribeStart::kLatestSample
                                : zeroring::SubscribeStart::kOldestAvailable;
    }
    return is_tl ? zeroring::SubscribeStart::kLatestSample
                 : zeroring::SubscribeStart::kTail;
  }

  if (is_tl) {
    if (contract->overflow_policy ==
        static_cast<uint8_t>(OverflowPolicy::kRejectNew)) {
      if (published_count == 0u) {
        return zeroring::SubscribeStart::kOldestAvailable;
      }
      if (strict_groups == 0u) {
        const uint32_t unconsumed = SeqDiff(write_seq, floor_seq);
        if (unconsumed > 0u && unconsumed <= queue_depth) {
          return (unconsumed == 1u) ? zeroring::SubscribeStart::kLatestSample
                                    : zeroring::SubscribeStart::kOldestAvailable;
        }
      }
      return zeroring::SubscribeStart::kLatestSample;
    }
    return zeroring::SubscribeStart::kLatestSample;
  }

  return zeroring::SubscribeStart::kTail;
}

inline void InitHotEnvelope(ChannelHotHeader *hot, uint32_t epoch) noexcept {
  ::new (hot) ChannelHotHeader{};
  hot->ready_flag.store(0u, std::memory_order_relaxed);
  hot->epoch.store(epoch, std::memory_order_relaxed);
  hot->write_seq.store(0u, std::memory_order_relaxed);
  hot->latest_seq.store(0u, std::memory_order_relaxed);
  hot->published_count.store(0u, std::memory_order_relaxed);
  hot->bell.store(0u, std::memory_order_relaxed);
  hot->waiters.store(0u, std::memory_order_relaxed);
  hot->active_pubs.store(0u, std::memory_order_relaxed);
  hot->active_subs.store(0u, std::memory_order_relaxed);
  hot->floor_seq.store(0u, std::memory_order_relaxed);
  hot->strict_mask.store(0u, std::memory_order_relaxed);
  hot->consumed_seq.store(0u, std::memory_order_relaxed);
  hot->consumer_table_lock.store(0u, std::memory_order_relaxed);
}

inline void NotifyAfterPublish(const ChannelContractHeader *contract,
                               ChannelHotHeader *hot) noexcept {
  const bool shared =
      contract->scope != static_cast<uint8_t>(Scope::kProcess);
  NotifyChannel(hot, shared);
}

inline void FillSampleMeta(uint32_t seq, uint32_t epoch, uint32_t payload_len,
                           const UmxZrMeta &zm, SampleMeta *out) noexcept {
  if (!out) return;
  out->seq = seq;
  out->epoch = epoch;
  out->published_ns = zm.published_ns;
  out->stamp_ns = zm.stamp_ns;
  out->source_id = zm.source_id;
  out->payload_len = payload_len;
  out->flags = zm.flags;
}

}  // namespace detail
}  // namespace umx
