// umx_pal on Keil RTX5 (CMSIS-RTOS2) - Cortex-M3 QEMU (mps2-an385) smoke suite.
// Covers the PAL primitives and, crucially, WakeEvent::Signal() from a REAL
// NVIC interrupt (IRQ0 triggered via STIR) waking a blocked thread.
#include <stdint.h>
#include <cstdio>

#include <atomic>

#include "cmsis_os2.h"
#include <umx_pal/pal.h>

bool UmxPalRtx5SmokeRun();

using namespace umx::pal;

namespace {

int g_fail = 0;
#define CHECK(cond)                                                    \
  do {                                                                 \
    if (!(cond)) {                                                     \
      std::printf("[FAIL] line %d: %s\n", __LINE__, #cond);            \
      ++g_fail;                                                        \
      return;                                                          \
    }                                                                  \
  } while (0)

void (*volatile g_irq0_cb)() = nullptr;

inline void TriggerIrq0() {
  *reinterpret_cast<volatile uint32_t *>(0xE000EF00u) = 0u;  // NVIC STIR
  __asm__ __volatile__("dsb\n isb" ::: "memory");
}

extern "C" void IRQ0_Handler(void) {
  void (*cb)() = g_irq0_cb;
  if (cb != nullptr) cb();
}

uint64_t NowMs() { return MonotonicTimeNs() / kNsPerMs; }

void TestClockAndThread() {
  const uint64_t t0 = NowMs();
  osDelay(30);
  const uint64_t dt = NowMs() - t0;
  CHECK(dt >= 28u && dt < 200u);

  struct Ctx { std::atomic<uint32_t> v{0u}; uint64_t id{0u}; } c;
  Thread t;
  CHECK(t.Start([](void *p) {
    auto *x = static_cast<Ctx *>(p);
    x->id = CurrentThreadId();
    x->v.store(42u);
  }, &c));
  t.Join();
  CHECK(c.v.load() == 42u);
  CHECK(c.id != 0u && c.id != CurrentThreadId());
  std::printf("[PASS] 1/6 umx_pal RTX5 clock + Thread start/join (dt=%ums)\n",
              static_cast<unsigned>(dt));
}

void TestMutexCondVar() {
  struct Ctx {
    Mutex mu; CondVar cv; bool ready{false}; uint32_t got{0u};
  };
  static Ctx c;
  c.ready = false;
  c.got = 0u;
  Thread t;
  CHECK(t.Start([](void *) {
    LockGuard<Mutex> lk(c.mu);
    c.cv.Wait(c.mu, [] { return c.ready; });
    c.got = 7u;
  }, nullptr));
  osDelay(20);
  {
    LockGuard<Mutex> lk(c.mu);
    c.ready = true;
    c.cv.NotifyOne();
  }
  t.Join();
  CHECK(c.got == 7u);
  CHECK(c.mu.TryLock());
  c.mu.Unlock();

  uint64_t t0 = NowMs();
  bool ok;
  {
    LockGuard<Mutex> lk(c.mu);
    ok = c.cv.WaitForNs(c.mu, 30ULL * kNsPerMs);
  }
  CHECK(!ok);
  CHECK(NowMs() - t0 >= 28u);
  std::printf("[PASS] 2/6 umx_pal RTX5 Mutex + CondVar notify & timeout\n");
}

void TestWakeEventBasic() {
  static WakeEvent ev;
  CHECK(!ev.TryWait());
  for (int i = 0; i < 1000; ++i) ev.Signal();
  CHECK(ev.TryWait());
  CHECK(!ev.TryWait());
  const uint64_t t0 = NowMs();
  CHECK(!ev.WaitForNs(30ULL * kNsPerMs));
  CHECK(NowMs() - t0 >= 28u);
  ev.Signal();
  CHECK(ev.WaitForNs(1000ULL * kNsPerMs));
  std::printf("[PASS] 3/6 umx_pal RTX5 WakeEvent coalesce / timeout\n");
}

void TestWakeEventCrossThread() {
  struct Ctx { WakeEvent ev; std::atomic<bool> woke{false}; };
  static Ctx c;
  c.woke.store(false);
  ThreadOptions o;
  o.priority = 1;  // above main so it preempts on wake
  Thread t;
  CHECK(t.Start([](void *) { c.ev.Wait(); c.woke.store(true); }, nullptr, o));
  osDelay(20);
  CHECK(!c.woke.load());
  c.ev.Signal();
  t.Join();
  CHECK(c.woke.load());
  std::printf("[PASS] 4/6 umx_pal RTX5 WakeEvent cross-thread wake\n");
}

// Real interrupt -> WakeEvent::Signal() -> blocked high-priority thread.
void TestWakeEventFromIsr() {
  struct Ctx {
    WakeEvent ev;
    std::atomic<uint32_t> produced{0u};
    std::atomic<uint32_t> isr_hits{0u};
    uint32_t seen{0u};
  };
  static Ctx c;
  constexpr uint32_t kTotal = 300u;
  c.produced.store(0u);
  c.isr_hits.store(0u);
  c.seen = 0u;
  *reinterpret_cast<volatile uint32_t *>(0xE000E100u) = 1u;  // NVIC_ISER0: enable IRQ0
  g_irq0_cb = []() {
    c.isr_hits.fetch_add(1u);
    c.produced.fetch_add(1u);
    c.ev.Signal();  // no ISR/thread distinction at the call site
  };
  ThreadOptions o;
  o.priority = 1;
  Thread consumer;
  CHECK(consumer.Start([](void *) {
    while (c.seen < kTotal) {
      if (!c.ev.WaitForNs(2000ULL * kNsPerMs)) break;  // timeout => lost wakeup
      c.seen = c.produced.load();
    }
  }, nullptr, o));
  // Back-to-back STIR writes may merge in the NVIC pending bit, so trigger
  // until the ISR itself has run kTotal times.
  uint32_t n = 0;
  while (c.isr_hits.load() < kTotal) {
    TriggerIrq0();
    if ((++n & 7u) == 0u) osThreadYield();
  }
  consumer.Join();
  g_irq0_cb = nullptr;
  CHECK(c.isr_hits.load() == kTotal);
  CHECK(c.seen == kTotal);
  std::printf("[PASS] 5/6 umx_pal RTX5 WakeEvent::Signal from real NVIC ISR "
              "(%u irqs, no lost wake)\n", static_cast<unsigned>(kTotal));
}

void TestAllocAligned() {
  void *p = AllocAligned(100, 64);
  CHECK(p != nullptr && (reinterpret_cast<uintptr_t>(p) & 63u) == 0u);
  FreeAligned(p);
  std::printf("[PASS] 6/6 umx_pal RTX5 AllocAligned\n");
}

}  // namespace

void UmxRtx5SetIrq0Callback(void (*cb)()) {
  *reinterpret_cast<volatile uint32_t *>(0xE000E100u) = 1u;  // NVIC_ISER0: enable IRQ0
  g_irq0_cb = cb;
}

void UmxRtx5TriggerIrq0() { TriggerIrq0(); }

// Entry used by umx_rtos_smoke.cc (RTX5 build). Returns true when all PAL cases pass.
bool UmxPalRtx5SmokeRun() {
  std::printf("=== umx_pal Keil RTX5 Cortex-M3 Smoke Suite ===\n");
  TestClockAndThread();
  TestMutexCondVar();
  TestWakeEventBasic();
  TestWakeEventCrossThread();
  TestWakeEventFromIsr();
  TestAllocAligned();
  if (g_fail == 0) {
    std::printf("UMX_PAL_RTX5_ALL_PASS\n");
  } else {
    std::printf("UMX_PAL_RTX5_FAILED (%d)\n", g_fail);
  }
  return g_fail == 0;
}
