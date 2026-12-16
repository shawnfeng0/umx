#include <umx/topic.hpp>
#include <umx_poll/poll.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wshadow"
#include <pthread.h>
#include <sched.h>
#include <time.h>
#pragma GCC diagnostic pop

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>

struct McuImuPod {
  uint32_t seq_val;
  int32_t  gyro_xyz[3];
};

static_assert(sizeof(umx_topic_t) == 32u, "Cortex-M3 umx_topic_t must be 32 B");
static_assert(sizeof(umx_state_pp_ram_t) == 8u, "Cortex-M3 umx_state_pp_ram_t must be 8 B");
static_assert(sizeof(umx_state_obj_ram_t) == 20u, "Cortex-M3 umx_state_obj_ram_t must be 20 B");
static_assert(sizeof(umx_queue_ram_t) == 24u, "Cortex-M3 umx_queue_ram_t must be 24 B");
static_assert(sizeof(umx_queue_ovw_ram_t) == 28u, "Cortex-M3 umx_queue_ovw_ram_t must be 28 B");
static_assert(sizeof(umx_sub_t) == 24u, "Cortex-M3 umx_sub_t must be 24 B");

UMX_DEFINE_TOPIC(mcu_snap_pod, McuImuPod, 1, UMX_INIT({7u, {1, 2, 3}}));
UMX_DEFINE_BYTES(mcu_bytes, 96, UMX_LOSSLESS);

namespace {

void QemuExit(int code) {
  (void)code;
  /* ARMv7-M AIRCR SYSRESETREQ cleanly terminates QEMU when invoked with -no-reboot. */
  *reinterpret_cast<volatile uint32_t *>(0xE000ED0Cu) = 0x05FA0004u;
  for (;;) {
  }
}

#define UMX_RTOS_CHECK(cond)                                            \
  do {                                                                  \
    if (!(cond)) {                                                      \
      std::printf("[FAIL] %s:%d: %s\n", __FILE__, __LINE__, #cond);     \
      std::fflush(stdout);                                              \
      QemuExit(1);                                                      \
    }                                                                   \
  } while (0)

void SleepMs(uint32_t ms) {
  struct timespec ts;
  ts.tv_sec  = static_cast<time_t>(ms / 1000u);
  ts.tv_nsec = static_cast<long>(ms % 1000u) * 1000000L;
  (void)nanosleep(&ts, nullptr);
}

bool SpawnWorker(pthread_t *tid, void *(*fn)(void *), void *arg) {
  pthread_attr_t attr;
  if (pthread_attr_init(&attr) != 0) return false;
  (void)pthread_attr_setstacksize(&attr, 1536u);
  int rc = pthread_create(tid, &attr, fn, arg);
  (void)pthread_attr_destroy(&attr);
  return rc == 0;
}

/* 1/8: STATE_PP + UMX_INIT + multi-writer BUSY + Cortex-M3 struct sizes */
void TestStatePpInitAndBusy() {
  McuImuPod s{};
  UMX_RTOS_CHECK(umx::StateGet(UMX_ID(mcu_snap_pod), &s) == umx::Err::kOk);
  UMX_RTOS_CHECK(s.seq_val == 7u && s.gyro_xyz[0] == 1 && s.gyro_xyz[2] == 3);

  auto sub = umx::Subscribe(UMX_ID(mcu_snap_pod), umx::Start::kOldest);
  UMX_RTOS_CHECK(sub.TryRecv(&s) == umx::Err::kOk && s.seq_val == 7u);

  auto pub = umx::Advertise(UMX_ID(mcu_snap_pod));
  auto *ram = static_cast<umx_state_pp_ram_t *>(UMX_ID(mcu_snap_pod).ptr->ram);
  uint32_t saved = ram->ctrl.fetch_or(UMX_PP_WRITING_BIT, std::memory_order_acq_rel);
  UMX_RTOS_CHECK(pub.Publish(McuImuPod{8u, {4, 5, 6}}) == umx::Err::kBusy);
  UMX_RTOS_CHECK(umx::StateGet(UMX_ID(mcu_snap_pod), &s) == umx::Err::kOk && s.seq_val == 7u);
  ram->ctrl.store(saved, std::memory_order_release);

  UMX_RTOS_CHECK(pub.Publish(McuImuPod{9u, {4, 5, 6}}) == umx::Err::kOk);
  UMX_RTOS_CHECK(sub.TryRecv(&s) == umx::Err::kOk && s.seq_val == 9u);
}

/* 2/8: STATE_OBJ non-POD 3-slot zero-heap */
struct McuObj {
  static std::atomic<int> ctors;
  static std::atomic<int> dtors;
  static std::atomic<int> live;

  uint32_t id = 0u;
  char     tag[12]{};

  McuObj() noexcept {
    ctors.fetch_add(1, std::memory_order_relaxed);
    live.fetch_add(1, std::memory_order_relaxed);
  }
  McuObj(uint32_t i, const char *name) noexcept : id(i) {
    ctors.fetch_add(1, std::memory_order_relaxed);
    live.fetch_add(1, std::memory_order_relaxed);
    std::strncpy(tag, name, sizeof(tag) - 1u);
    tag[sizeof(tag) - 1u] = '\0';
  }
  McuObj(const McuObj &o) noexcept : id(o.id) {
    ctors.fetch_add(1, std::memory_order_relaxed);
    live.fetch_add(1, std::memory_order_relaxed);
    std::memcpy(tag, o.tag, sizeof(tag));
  }
  McuObj(McuObj &&o) noexcept : id(o.id) {
    ctors.fetch_add(1, std::memory_order_relaxed);
    live.fetch_add(1, std::memory_order_relaxed);
    std::memcpy(tag, o.tag, sizeof(tag));
  }
  McuObj &operator=(const McuObj &o) noexcept {
    id = o.id;
    std::memcpy(tag, o.tag, sizeof(tag));
    return *this;
  }
  McuObj &operator=(McuObj &&o) noexcept {
    id = o.id;
    std::memcpy(tag, o.tag, sizeof(tag));
    return *this;
  }
  ~McuObj() noexcept {
    dtors.fetch_add(1, std::memory_order_relaxed);
    live.fetch_sub(1, std::memory_order_relaxed);
  }
};

std::atomic<int> McuObj::ctors{0};
std::atomic<int> McuObj::dtors{0};
std::atomic<int> McuObj::live{0};

void TestStateObjNonPod() {
  McuObj::ctors.store(0, std::memory_order_relaxed);
  McuObj::dtors.store(0, std::memory_order_relaxed);
  McuObj::live.store(0, std::memory_order_relaxed);
  {
    umx::Topic<McuObj, 1> obj_st;
    auto pub = umx::Advertise(obj_st);
    auto sub = umx::Subscribe(obj_st);
    UMX_RTOS_CHECK(pub.Emplace(1u, "alpha") == umx::Err::kOk);
    UMX_RTOS_CHECK(pub.Emplace(2u, "beta") == umx::Err::kOk);
    McuObj got;
    UMX_RTOS_CHECK(umx::StateGet(obj_st, &got) == umx::Err::kOk && got.id == 2u);
    UMX_RTOS_CHECK(sub.TryRecv(&got) == umx::Err::kOk && std::strcmp(got.tag, "beta") == 0);
  }
  UMX_RTOS_CHECK(McuObj::ctors.load() == McuObj::dtors.load());
  UMX_RTOS_CHECK(McuObj::live.load() == 0);
}

/* 3/8: UMX_OVERWRITE slow reader DroppedBytes */
void TestOverwriteDrops() {
  umx::Topic<McuImuPod, 4, umx::Mode::kOverwrite> sens;
  auto pub = umx::Advertise(sens);
  auto sub = umx::Subscribe(sens);
  for (uint32_t i = 1u; i <= 10u; ++i) {
    UMX_RTOS_CHECK(pub.Publish(McuImuPod{i, {0, 0, static_cast<int32_t>(i)}}) == umx::Err::kOk);
  }
  UMX_RTOS_CHECK(sub.DroppedBytes() > 0u);
  McuImuPod s{};
  uint32_t last = 0u;
  while (sub.TryRecv(&s) == umx::Err::kOk) last = s.seq_val;
  UMX_RTOS_CHECK(last == 10u);
}

/* 4/8: UMX_LOSSLESS 0-sub retention + kFull + 1->0 g0 advance */
void TestLosslessRetentionAndHandoff() {
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> lq;
  auto pub = umx::Advertise(lq);
  for (uint32_t i = 1u; i <= 4u; ++i) UMX_RTOS_CHECK(pub.Publish(i) == umx::Err::kOk);
  UMX_RTOS_CHECK(pub.Publish(5u) == umx::Err::kFull);

  {
    auto s1 = umx::Subscribe(lq, umx::Start::kOldest);
    uint32_t v = 0u;
    UMX_RTOS_CHECK(s1.TryRecv(&v) == umx::Err::kOk && v == 1u);
    UMX_RTOS_CHECK(s1.TryRecv(&v) == umx::Err::kOk && v == 2u);
  }
  auto s2 = umx::Subscribe(lq, umx::Start::kOldest);
  uint32_t v3 = 0u, v4 = 0u;
  UMX_RTOS_CHECK(s2.TryRecv(&v3) == umx::Err::kOk && v3 == 3u);
  UMX_RTOS_CHECK(s2.TryRecv(&v4) == umx::Err::kOk && v4 == 4u);
}

/* 5/8: UMX_COMPETING dual-thread Recv + sentinel shutdown */
struct CompeteCtx {
  umx::Topic<uint32_t, 8, umx::Mode::kCompeting> *q;
  std::atomic<uint32_t> cnt{0u};
  std::atomic<uint32_t> sum{0u};
};

void *CompeteWorker(void *arg) {
  auto *ctx = static_cast<CompeteCtx *>(arg);
  auto sub = umx::Subscribe(*ctx->q, umx::Start::kOldest);
  for (;;) {
    uint32_t v = 0u;
    UMX_RTOS_CHECK(sub.Recv(&v, UMX_MS(2000)) == umx::Err::kOk);
    if (v == 0u) break;
    ctx->sum.fetch_add(v, std::memory_order_relaxed);
    ctx->cnt.fetch_add(1u, std::memory_order_acq_rel);
  }
  return nullptr;
}

void TestCompetingWorkers() {
  umx::Topic<uint32_t, 8, umx::Mode::kCompeting> q;
  CompeteCtx ctx{&q};
  pthread_t t1{}, t2{};
  UMX_RTOS_CHECK(SpawnWorker(&t1, CompeteWorker, &ctx));
  UMX_RTOS_CHECK(SpawnWorker(&t2, CompeteWorker, &ctx));

  auto pub = umx::Advertise(q);
  for (uint32_t i = 1u; i <= 24u; ++i) {
    while (pub.Publish(i) == umx::Err::kFull) sched_yield();
  }
  for (int s = 0; s < 2; ++s) {
    while (pub.Publish(0u) == umx::Err::kFull) sched_yield();
  }
  UMX_RTOS_CHECK(pthread_join(t1, nullptr) == 0);
  UMX_RTOS_CHECK(pthread_join(t2, nullptr) == 0);
  UMX_RTOS_CHECK(ctx.cnt.load() == 24u && ctx.sum.load() == 300u);
}

/* 6/8: UMX_DEFINE_BYTES Loan shrink/cancel + BytesView */
void TestBytesLoanAndView() {
  auto pub = umx::Advertise(UMX_ID(mcu_bytes));
  auto sub = umx::Subscribe(UMX_ID(mcu_bytes));

  umx::BytesLoan l1;
  UMX_RTOS_CHECK(pub.Loan(32u, &l1) == umx::Err::kOk);
  std::memcpy(l1.data(), "RTOS_BYTES", 10u);
  UMX_RTOS_CHECK(l1.Send(10u) == umx::Err::kOk);

  umx::BytesLoan l2;
  UMX_RTOS_CHECK(pub.Loan(16u, &l2) == umx::Err::kOk);
  l2.Cancel();

  umx::BytesView bv;
  UMX_RTOS_CHECK(sub.TryRecvView(&bv) == umx::Err::kOk);
  UMX_RTOS_CHECK(bv.size() == 10u && std::memcmp(bv.data(), "RTOS_BYTES", 10u) == 0);
  bv.Release();
  UMX_RTOS_CHECK(!sub.HasData());
}

/* 7/8: umx_wait + waker hooks */
struct DelayPubCtx {
  umx_pub_t pub;
  uint32_t  val;
};

void *DelayPubWorker(void *arg) {
  auto *c = static_cast<DelayPubCtx *>(arg);
  SleepMs(20u);
  UMX_RTOS_CHECK(umx_publish(&c->pub, &c->val, sizeof(c->val)) == UMX_OK);
  return nullptr;
}

void WakerCountCb(void *ctx) {
  static_cast<std::atomic<uint32_t> *>(ctx)->fetch_add(1u, std::memory_order_acq_rel);
}

void TestWaitAndWakers() {
  UMX_TOPIC_STORAGE(uint32_t, 4) st;
  const umx_topic_t *t = UMX_TOPIC_INIT(&st, UMX_LOSSLESS);
  UMX_RTOS_CHECK(t != nullptr);

  umx_pub_t pub = UMX_PUB_INIT;
  umx_sub_t sub = UMX_SUB_INIT;
  UMX_RTOS_CHECK(umx_open_pub(t, &pub) == UMX_OK);
  UMX_RTOS_CHECK(umx_open_sub(t, UMX_START_OLDEST, &sub) == UMX_OK);

  DelayPubCtx dctx{pub, 555u};
  pthread_t tid{};
  UMX_RTOS_CHECK(SpawnWorker(&tid, DelayPubWorker, &dctx));
  UMX_RTOS_CHECK(umx_wait(&sub, UMX_MS(2000)) == UMX_OK);
  uint32_t got = 0u;
  UMX_RTOS_CHECK(umx_try_recv(&sub, &got, sizeof(got), nullptr) == UMX_OK && got == 555u);
  UMX_RTOS_CHECK(pthread_join(tid, nullptr) == 0);

  std::atomic<uint32_t> hits{0u};
  umx_waker_reg_t reg = UMX_WAKER_REG_INIT;
  UMX_RTOS_CHECK(umx_attach_waker(&sub, WakerCountCb, &hits, &reg) == UMX_OK);
  uint32_t v = 666u;
  UMX_RTOS_CHECK(umx_publish(&pub, &v, sizeof(v)) == UMX_OK);
  UMX_RTOS_CHECK(hits.load(std::memory_order_acquire) == 1u);
  UMX_RTOS_CHECK(umx_try_recv(&sub, &got, sizeof(got), nullptr) == UMX_OK && got == 666u);
  UMX_RTOS_CHECK(umx_rearm_waker(&reg) == UMX_OK);
  UMX_RTOS_CHECK(umx_detach_waker(&reg) == UMX_OK);
  UMX_RTOS_CHECK(umx_close_sub(&sub) == UMX_OK);
  UMX_RTOS_CHECK(umx_close_pub(&pub) == UMX_OK);
}

/* 8/8: umx_wait_any + local UMX_TOPIC_STORAGE / UMX_TOPIC_INIT */
void TestWaitAnyLocalTopics() {
  UMX_TOPIC_STORAGE(uint32_t, 4) st1;
  UMX_TOPIC_STORAGE(uint32_t, 4) st2;
  const umx_topic_t *t1 = UMX_TOPIC_INIT(&st1, UMX_LOSSLESS);
  const umx_topic_t *t2 = UMX_TOPIC_INIT(&st2, UMX_LOSSLESS);
  UMX_RTOS_CHECK(t1 != nullptr && t2 != nullptr);

  umx_pub_t p2 = UMX_PUB_INIT;
  umx_sub_t s1 = UMX_SUB_INIT;
  umx_sub_t s2 = UMX_SUB_INIT;
  UMX_RTOS_CHECK(umx_open_pub(t2, &p2) == UMX_OK);
  UMX_RTOS_CHECK(umx_open_sub(t1, UMX_START_OLDEST, &s1) == UMX_OK);
  UMX_RTOS_CHECK(umx_open_sub(t2, UMX_START_OLDEST, &s2) == UMX_OK);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  UMX_RTOS_CHECK(umx_waitset_init(&ws) == UMX_OK);

  umx_poll_item_t items[2] = { UMX_POLL_ITEM(&s1), UMX_POLL_ITEM(&s2) };
  size_t ready = 0u;
  UMX_RTOS_CHECK(umx_wait_any(&ws, items, 2u, UMX_NO_WAIT, &ready) == UMX_ERR_TIMEOUT);

  DelayPubCtx dctx{p2, 888u};
  pthread_t tid{};
  UMX_RTOS_CHECK(SpawnWorker(&tid, DelayPubWorker, &dctx));
  UMX_RTOS_CHECK(umx_wait_any(&ws, items, 2u, UMX_MS(2000), &ready) == UMX_OK);
  UMX_RTOS_CHECK(ready == 1u && !items[0].ready && items[1].ready);
  UMX_RTOS_CHECK(pthread_join(tid, nullptr) == 0);

  uint32_t out = 0u;
  UMX_RTOS_CHECK(umx_try_recv(&s2, &out, sizeof(out), nullptr) == UMX_OK && out == 888u);
  UMX_RTOS_CHECK(umx_waitset_destroy(&ws) == UMX_OK);
  UMX_RTOS_CHECK(umx_close_sub(&s1) == UMX_OK);
  UMX_RTOS_CHECK(umx_close_sub(&s2) == UMX_OK);
  UMX_RTOS_CHECK(umx_close_pub(&p2) == UMX_OK);
}

int RunAllSmokeTests(const char *platform_banner) {
  std::printf("=== UMX Self-Contained Core %s Cortex-M3 POSIX Smoke Suite ===\n", platform_banner);
  TestStatePpInitAndBusy();
  std::printf("[PASS] 1/8 STATE_PP + UMX_INIT + BUSY\n");
  TestStateObjNonPod();
  std::printf("[PASS] 2/8 STATE_OBJ non-POD 3-slot zero-heap\n");
  TestOverwriteDrops();
  std::printf("[PASS] 3/8 UMX_OVERWRITE DroppedBytes\n");
  TestLosslessRetentionAndHandoff();
  std::printf("[PASS] 4/8 UMX_LOSSLESS retention + 1->0 g0 handoff\n");
  TestCompetingWorkers();
  std::printf("[PASS] 5/8 UMX_COMPETING dual-thread Recv\n");
  TestBytesLoanAndView();
  std::printf("[PASS] 6/8 UMX_DEFINE_BYTES Loan shrink/cancel + BytesView\n");
  TestWaitAndWakers();
  std::printf("[PASS] 7/8 umx_wait + waker hooks\n");
  TestWaitAnyLocalTopics();
  std::printf("[PASS] 8/8 umx_wait_any + UMX_TOPIC_STORAGE\n");
  std::printf("UMX_RTOS_ALL_PASS (%s)\n", platform_banner);
  std::fflush(stdout);
  QemuExit(0);
  return 0;
}

}  // namespace

#if defined(UMX_RTOS_NUTTX)
extern "C" int umx_smoke_main(int argc, char *argv[]) {
  (void)argc;
  (void)argv;
  return RunAllSmokeTests("Apache NuttX");
}
#else
int main() { return RunAllSmokeTests("Zephyr"); }
#endif
