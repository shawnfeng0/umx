/**
 * @file channel_header.h
 * Internal compact 16-byte wakeup hot header for UMX channels.
 *
 * Strict embedded & 32-bit MCU guarantees:
 *   - ChannelHotHeader is exactly 16 bytes
 *   - All hot atomic fields are 32-bit std::atomic<uint32_t> so ARMv7-M
 *     (Cortex-M3/M4) and 32-bit RISC-V execute lock-free single instructions
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include <umx/types.h>
#include <umx_pal/pal.h>

namespace umx {
namespace detail {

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
