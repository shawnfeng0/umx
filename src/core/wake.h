/**
 * @file wake.h
 * Internal zero-RMW channel wakeup primitives built on
 * detail::ChannelHotHeader::{published_count, notify_flags}.
 */

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <atomic>

#include "core/channel_header.h"
#include <umx/types.h>

namespace umx {

class WaitItem;

namespace detail {

struct ChannelBacking;
struct DomainContext;
class SubscriberBase;

constexpr size_t kMaxWaitAnyChannels = 128u;

struct WaitChannelItem {
  ChannelHotHeader *hot{nullptr};
  DomainContext *domain{nullptr};
  bool (*pred)(void *ctx){nullptr};
  void *ctx{nullptr};
};

WaitChannelItem MakeWaitChannelItem(const SubscriberBase &sub) noexcept;
WaitChannelItem MakeWaitChannelItem(const WaitItem &item) noexcept;
ChannelHotHeader *GetHotHeader(const WaitItem &item) noexcept;
void RetainChannelBacking(ChannelBacking *b) noexcept;
ChannelBacking *RetainChannelBackingForWaitItem(const WaitItem &item) noexcept;
void ReleaseChannelBacking(ChannelBacking *b) noexcept;

/// Notification fast-path: zero atomic RMWs when no watchers or DirectSlot exist.
void NotifyChannel(ChannelHotHeader *hot) noexcept;

/// Domain-aware wait bell (resolves or lazily initializes domain's NotifyHub).
umx_err WaitChannelBellForDomain(DomainContext *domain, ChannelHotHeader *hot,
                                 bool (*pred)(void *ctx), void *ctx,
                                 int64_t timeout_ns,
                                 const std::atomic<bool> *cancel = nullptr) noexcept;

/// Wait until `pred(ctx)` returns true, `timeout_ns` expires, or interrupted by
/// signal (`EINTR`) / `*cancel == true`.
umx_err WaitChannelBell(ChannelHotHeader *hot, bool (*pred)(void *ctx),
                        void *ctx, int64_t timeout_ns,
                        const std::atomic<bool> *cancel = nullptr) noexcept;

/// Wait on up to `kMaxWaitAnyChannels` channels simultaneously on a single thread.
umx_err WaitAnyChannel(const WaitChannelItem *items, size_t count,
                       int64_t timeout_ns, size_t *out_ready_idx = nullptr,
                       const std::atomic<bool> *cancel = nullptr) noexcept;

bool WakeSupportsNativeWaitv() noexcept;

}  // namespace detail
}  // namespace umx
