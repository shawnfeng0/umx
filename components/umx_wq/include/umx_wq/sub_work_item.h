/**
 * @file sub_work_item.h
 * Thin header-only adapter binding UMX subscriptions onto a shared `WorkQueue`
 * (REQ-API-16).
 *
 * Callbacks ALWAYS execute on the target `WorkQueue` priority thread — NEVER on
 * the publisher's stack — and automatically coalesce bursts while capping
 * per-turn drain to preserve fairness across shared modules.
 *
 * When `auto_attach = true` (or `AttachWaker()` is called), `WakerRegistration`
 * automatically triggers `Notify()` whenever new data arrives on the channel.
 */

#pragma once

#include <stdint.h>

#include <umx/node.h>
#include <umx/waker.h>
#include <umx_wq/work_queue.h>

namespace umx {
namespace wq {

/// Zero-heap WorkItem adapter draining a typed `umx::Subscriber<T>` on a WorkQueue.
template <typename T, uint32_t kMaxBurst = 8u>
class TypedSubWorkItem {
 public:
  using CallbackFn = void (*)(const T &msg, const SampleMeta &meta, void *ctx);

  TypedSubWorkItem() noexcept = default;
  ~TypedSubWorkItem() noexcept { CancelAndWait(); }

  TypedSubWorkItem(const TypedSubWorkItem &) = delete;
  TypedSubWorkItem &operator=(const TypedSubWorkItem &) = delete;

  bool Init(WorkQueue &queue, Subscriber<T> &sub, CallbackFn cb,
            void *ctx = nullptr, bool auto_attach = false) noexcept {
    CancelAndWait();
    if (!cb || !sub.valid()) return false;
    sub_ = &sub;
    cb_ = cb;
    ctx_ = ctx;
    item_.SetCallback(&TypedSubWorkItem::RunTrampoline, this);
    if (!item_.Bind(queue)) {
      sub_ = nullptr;
      cb_ = nullptr;
      ctx_ = nullptr;
      return false;
    }
    if (auto_attach && !AttachWaker()) {
      CancelAndWait();
      sub_ = nullptr;
      cb_ = nullptr;
      ctx_ = nullptr;
      return false;
    }
    return true;
  }

  /// Register an edge-triggered `WakerRegistration` on `sub` that invokes `Notify()`.
  bool AttachWaker(bool wake_on_add = false) noexcept {
    if (!sub_ || !sub_->valid() || !cb_) return false;
    if (waker_reg_.Register(
            *sub_, MakeCallbackWaker(&TypedSubWorkItem::OnWakerReady, this),
            wake_on_add) != UMX_OK) {
      return false;
    }
    if (sub_->HasData()) {
      (void)Notify();
    }
    return true;
  }

  void DetachWaker() noexcept { waker_reg_.Unregister(); }
  bool waker_attached() const noexcept { return waker_reg_.active(); }

  /// O(1) coalesced wakeup trigger (call after Publish or from an EventLoop/ISR).
  bool Notify() noexcept { return item_.ScheduleNow(); }

  bool Cancel() noexcept { return item_.Cancel(); }
  void CancelAndWait() noexcept {
    waker_reg_.Unregister();
    item_.CancelAndWait();
  }

  WorkItem &work_item() noexcept { return item_; }

 private:
  static void OnWakerReady(void *raw, void *) noexcept {
    static_cast<TypedSubWorkItem *>(raw)->Notify();
  }

  static void RunTrampoline(void *raw) noexcept {
    auto *self = static_cast<TypedSubWorkItem *>(raw);
    if (!self || !self->sub_ || !self->cb_) return;
    SampleMeta meta{};
    for (uint32_t i = 0u; i < kMaxBurst; ++i) {
      alignas(T) uint8_t storage[sizeof(T)];
      T *ptr = reinterpret_cast<T *>(storage);
      if (detail::NodeAccess::TryRecvConstruct(*self->sub_, ptr, &meta,
                                               false) != UMX_OK) {
        return;
      }
      struct Guard {
        T *p;
        ~Guard() noexcept { p->~T(); }
      } guard{ptr};
      self->cb_(*ptr, meta, self->ctx_);
    }
    if (self->sub_->HasData()) {
      (void)self->item_.ScheduleNow();
    }
  }

  Subscriber<T> *sub_{nullptr};
  CallbackFn cb_{nullptr};
  void *ctx_{nullptr};
  WorkItem item_{};
  WakerRegistration waker_reg_{};
};

/// Zero-heap WorkItem adapter draining a `umx::BytesSubscriber` (zero-copy view).
template <uint32_t kMaxBurst = 8u>
class BytesSubWorkItem {
 public:
  using CallbackFn = void (*)(BytesView &view, void *ctx);

  BytesSubWorkItem() noexcept = default;
  ~BytesSubWorkItem() noexcept { CancelAndWait(); }

  BytesSubWorkItem(const BytesSubWorkItem &) = delete;
  BytesSubWorkItem &operator=(const BytesSubWorkItem &) = delete;

  bool Init(WorkQueue &queue, BytesSubscriber &sub, CallbackFn cb,
            void *ctx = nullptr, bool auto_attach = false) noexcept {
    CancelAndWait();
    if (!cb || !sub.valid()) return false;
    sub_ = &sub;
    cb_ = cb;
    ctx_ = ctx;
    item_.SetCallback(&BytesSubWorkItem::RunTrampoline, this);
    if (!item_.Bind(queue)) {
      sub_ = nullptr;
      cb_ = nullptr;
      ctx_ = nullptr;
      return false;
    }
    if (auto_attach && !AttachWaker()) {
      CancelAndWait();
      sub_ = nullptr;
      cb_ = nullptr;
      ctx_ = nullptr;
      return false;
    }
    return true;
  }

  /// Register an edge-triggered `WakerRegistration` on `sub` that invokes `Notify()`.
  bool AttachWaker(bool wake_on_add = false) noexcept {
    if (!sub_ || !sub_->valid() || !cb_) return false;
    if (waker_reg_.Register(
            *sub_, MakeCallbackWaker(&BytesSubWorkItem::OnWakerReady, this),
            wake_on_add) != UMX_OK) {
      return false;
    }
    if (sub_->HasData()) {
      (void)Notify();
    }
    return true;
  }

  void DetachWaker() noexcept { waker_reg_.Unregister(); }
  bool waker_attached() const noexcept { return waker_reg_.active(); }

  bool Notify() noexcept { return item_.ScheduleNow(); }
  bool Cancel() noexcept { return item_.Cancel(); }
  void CancelAndWait() noexcept {
    waker_reg_.Unregister();
    item_.CancelAndWait();
  }

  WorkItem &work_item() noexcept { return item_; }

 private:
  static void OnWakerReady(void *raw, void *) noexcept {
    static_cast<BytesSubWorkItem *>(raw)->Notify();
  }

  static void RunTrampoline(void *raw) noexcept {
    auto *self = static_cast<BytesSubWorkItem *>(raw);
    if (!self || !self->sub_ || !self->cb_) return;
    for (uint32_t i = 0u; i < kMaxBurst; ++i) {
      BytesView view;
      if (self->sub_->TryRecv(&view) != UMX_OK) {
        return;
      }
      self->cb_(view, self->ctx_);
    }
    if (self->sub_->HasData()) {
      (void)self->item_.ScheduleNow();
    }
  }

  BytesSubscriber *sub_{nullptr};
  CallbackFn cb_{nullptr};
  void *ctx_{nullptr};
  WorkItem item_{};
  WakerRegistration waker_reg_{};
};

}  // namespace wq
}  // namespace umx
