/**
 * @file wake.h
 * Internal zero-RMW channel wakeup primitives built on
 * detail::ChannelHotHeader::{bell, waiters}.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include <umx/detail/channel_header.h>
#include <umx/types.h>

namespace umx {
namespace detail {

constexpr size_t kMaxWaitAnyChannels = 128u;

struct WakeOptions {
  uint32_t spin_iters{32u};
  bool shared{false};
};

struct WaitChannelItem {
  ChannelHotHeader *hot{nullptr};
  bool (*pred)(void *ctx){nullptr};
  void *ctx{nullptr};
  bool shared{false};
};

/// Vyukov Eventcount fast-path notification.
/// When `hot->waiters == 0`, performs ZERO atomic RMWs, ZERO cache-line writes,
/// and ZERO syscalls. Otherwise increments `hot->bell` and wakes parked waiters.
void NotifyChannel(ChannelHotHeader *hot, bool shared = false) noexcept;

/// Wait until `pred(ctx)` returns true, `timeout_ns` expires, or interrupted by
/// signal (`EINTR`) / `*cancel == true`.
umx_err WaitChannelBell(ChannelHotHeader *hot, bool (*pred)(void *ctx),
                        void *ctx, int64_t timeout_ns,
                        const WakeOptions &opts = WakeOptions{},
                        const std::atomic<bool> *cancel = nullptr) noexcept;

/// Wait on up to `kMaxWaitAnyChannels` channels simultaneously on a single thread.
umx_err WaitAnyChannel(const WaitChannelItem *items, size_t count,
                       int64_t timeout_ns, size_t *out_ready_idx = nullptr,
                       const std::atomic<bool> *cancel = nullptr) noexcept;

bool WakeSupportsNativeWaitv() noexcept;

}  // namespace detail
}  // namespace umx
