/**
 * @file channel_header.h
 * Internal compact binary contract, wakeup hot header, and optional on-demand
 * 24-byte metadata envelope for UMX channels.
 *
 * Strict embedded & 32-bit MCU guarantees:
 *   - All fields use fixed-width integers (no size_t, long, or bool)
 *   - ChannelContractHeader is 24 bytes; ChannelHotHeader is 16 bytes
 *   - All hot atomic fields are 32-bit std::atomic<uint32_t> so ARMv7-M
 *     (Cortex-M3/M4) and 32-bit RISC-V execute lock-free single instructions
 *   - CompactMetaHeader (24B) is stored ONLY when enable_meta == true or
 *     Scope::kExportable; default topics store 0 bytes of metadata.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {
namespace detail {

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
  uint32_t type_hash;       // +0:  wire type FNV-1a hash
  uint32_t payload_size;    // +4:  fixed payload size (or max_payload_size for kBytes)
  uint32_t payload_align;   // +8:  required payload alignment (power of 2)
  uint32_t queue_depth;     // +12: logical queue depth (power of 2)
  uint8_t payload_kind;     // +16: PayloadKind (kFixed / kBytes)
  uint8_t topic_mode;       // +17: TopicMode (kBroadcast / kStream / kQueue)
  uint8_t history;          // +18: resolved History (kNone / kLatest / kAll)
  uint8_t scope;            // +19: Scope (kProcess / kExportable)
  uint8_t encoding;         // +20: Encoding (used by umx_link wire framing)
  uint8_t enable_meta;      // +21: 1 if CompactMetaHeader prepended, 0 if bare payload
  uint16_t reserved;        // +22: explicit zero padding
};

static_assert(sizeof(ChannelContractHeader) == 24,
              "ChannelContractHeader must be exactly 24 bytes");

// ============================================================================
// Compact Wakeup & Endpoint Hot Header (16 bytes, all 32-bit atomics)
// ============================================================================

struct alignas(4) ChannelHotHeader {
  static constexpr uint32_t kFlagHasWatchers = (1u << 0);
  static constexpr uint32_t kFlagDirty = (1u << 1);
  static constexpr uint32_t kFlagHasDirect = (1u << 2);
  static constexpr uint32_t kFlagAnyActive = kFlagHasWatchers | kFlagHasDirect;

  static constexpr uint32_t kTopicIdMask = 0x000FFFFFu;
  static constexpr uint32_t kHubIdShift = 20u;

  std::atomic<uint32_t> published_count{0u};   // +0:  total committed publications (wraps)
  std::atomic<uint32_t> notify_flags{0u};      // +4:  kFlagHasWatchers | kFlagDirty | kFlagHasDirect
  std::atomic<uint32_t> notify_topic_id{0u};   // +8:  bits 20..31 = hub_id, bits 0..19 = 1-based topic_id (0=unbound)
  std::atomic<uint32_t> active_endpoints{0u};  // +12: low 16b = active_pubs, high 16b = active_subs

  static constexpr uint32_t kPubStep = 1u;
  static constexpr uint32_t kSubStep = 1u << 16u;

  static constexpr uint32_t PackNotifyId(uint32_t hub_id,
                                         uint32_t topic_id) noexcept {
    return ((hub_id & 0xFFFu) << kHubIdShift) | (topic_id & kTopicIdMask);
  }
  static constexpr uint32_t UnpackHubId(uint32_t packed) noexcept {
    return packed >> kHubIdShift;
  }
  static constexpr uint32_t UnpackTopicId(uint32_t packed) noexcept {
    return packed & kTopicIdMask;
  }

  bool has_watchers() const noexcept {
    return (notify_flags.load(std::memory_order_acquire) & kFlagAnyActive) != 0u;
  }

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

}  // namespace detail
}  // namespace umx
