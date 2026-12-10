/**
 * @file channel_header.h
 * Compact binary contract, wakeup hot header, and optional on-demand metadata
 * envelope for UMX channels.
 *
 * Strict embedded & 32-bit MCU guarantees:
 *   - All fields use fixed-width integers (no size_t, long, or bool)
 *   - ChannelContractHeader is 24 bytes; ChannelHotHeader is 16 bytes
 *   - All hot atomic fields are 32-bit std::atomic<uint32_t> so ARMv7-M
 *     (Cortex-M3/M4) and 32-bit RISC-V execute lock-free single instructions
 *   - CompactMetaHeader (24B) is stored ONLY when TopicQos::enable_meta == true
 *     or Scope::kExportable; default topics store 0 bytes of metadata.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {

enum class ChannelMode : uint8_t {
  kInline = 0,
  kZeroCopy = 1,
};

enum class ConsumePolicy : uint8_t {
  kSequential = 0, /**< In-order consumption; counts overrun drops */
  kLatest = 1,     /**< Always jump to most recently committed sample */
};

/// Subscriber-side delivery, start-offset, and Kafka-style consumer-group config.
struct SubscribeOptions {
  ConsumePolicy consume{ConsumePolicy::kSequential};
  DeliveryMode delivery{DeliveryMode::kAuto};
  StartPosition start_pos{StartPosition::kAuto};
  uint32_t group_id{0u};  /**< 0 = independent broadcast; != 0 = competing group */
  uint32_t owner_id{0u};  /**< Reserved for future multi-process SHM recovery */
};

/// Metadata envelope delivered alongside every sample.
/// When a topic uses the default 0B bare payload (`enable_meta == false`),
/// `payload_len` is populated and timestamp/source/flag fields read as 0.
struct SampleMeta {
  uint32_t seq{0};
  uint32_t epoch{0};
  uint64_t published_ns{0};
  uint64_t stamp_ns{0};
  uint32_t source_id{0};
  uint32_t payload_len{0};
  uint16_t flags{0};
};

/// Optional 24-byte on-demand wire metadata header prepended to payloads ONLY
/// when `enable_meta == true` or `Scope::kExportable`.
struct alignas(8) CompactMetaHeader {
  uint64_t published_ns;  // +0:  monotonic publish timestamp (used by Lifespan)
  uint64_t stamp_ns;      // +8:  application / sensor timestamp
  uint32_t source_id;     // +16: publisher Node source_id
  uint16_t flags;         // +20: UMX_FLAG_* bitmask (KEYFRAME, EOS, REMOTE, ...)
  uint16_t reserved;      // +22: explicit zero padding
};

static_assert(sizeof(CompactMetaHeader) == 24,
              "CompactMetaHeader must be exactly 24 bytes");

// ============================================================================
// Compact Immutable Contract Header (24 bytes)
// ============================================================================

struct alignas(4) ChannelContractHeader {
  uint32_t type_hash;         // +0:  wire type FNV-1a hash
  uint32_t payload_size;      // +4:  fixed payload size (or max_payload_size for kZeroCopy)
  uint32_t payload_align;     // +8:  required payload alignment (power of 2)
  uint32_t queue_depth;       // +12: logical queue depth (power of 2)
  uint8_t channel_mode;       // +16: ChannelMode (kInline / kZeroCopy)
  uint8_t queue_policy;       // +17: resolved QueuePolicy (kBestEffort / kReliable)
  uint8_t encoding;           // +18: umx_encoding_t
  uint8_t scope;              // +19: umx_scope_t
  uint8_t overflow_policy;    // +20: umx_overflow_policy_t
  uint8_t durability;         // +21: umx_durability_t
  uint8_t retention_policy;   // +22: umx_retention_policy_t
  uint8_t enable_meta;        // +23: 1 if CompactMetaHeader prepended, 0 if bare payload
};

static_assert(sizeof(ChannelContractHeader) == 24,
              "ChannelContractHeader must be exactly 24 bytes");

// ============================================================================
// Compact Wakeup & Endpoint Hot Header (16 bytes, all 32-bit atomics)
// ============================================================================

struct alignas(4) ChannelHotHeader {
  std::atomic<uint32_t> published_count{0u};   // +0:  total committed publications (wraps)
  std::atomic<uint32_t> bell{0u};              // +4:  Eventcount notification counter
  std::atomic<uint32_t> waiters{0u};           // +8:  parked waiter count (0 => 0-RMW fast path)
  std::atomic<uint32_t> active_endpoints{0u};  // +12: low 16b = active_pubs, high 16b = active_subs

  static constexpr uint32_t kPubStep = 1u;
  static constexpr uint32_t kSubStep = 1u << 16u;

  uint32_t active_pubs() const noexcept {
    return active_endpoints.load(std::memory_order_acquire) & 0xFFFFu;
  }
  uint32_t active_subs() const noexcept {
    return active_endpoints.load(std::memory_order_acquire) >> 16u;
  }
};

static_assert(sizeof(ChannelHotHeader) == 16,
              "ChannelHotHeader must be exactly 16 bytes");
static_assert(sizeof(std::atomic<uint32_t>) == 4,
              "std::atomic<uint32_t> must be 4 bytes for 32-bit MCU ABI");

}  // namespace umx
