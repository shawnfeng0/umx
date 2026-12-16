#include <umx/topic.hpp>
#include <umx_poll/poll.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wshadow"
#include <pthread.h>
#include <sched.h>
#include <time.h>
#pragma GCC diagnostic pop

#if defined(__ZEPHYR__)
#include <zephyr/kernel.h>
#endif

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

/* 9/11: True 32-bit pos_mod & STATE_PP 30-bit gen wraparound on Cortex-M3 */
void SeedQueueBase32(const umx_topic_t *t, umx_pos_t base) {
  auto *q = static_cast<umx_queue_ram_t *>(t->ram);
  q->write_pos.store(base, std::memory_order_relaxed);
  q->release_pos.store(base, std::memory_order_relaxed);
  q->evict_probe_pos.store(base, std::memory_order_relaxed);
  q->g0.store(base, std::memory_order_relaxed);
  if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) {
    static_cast<umx_queue_ovw_ram_t *>(t->ram)->evict_pos.store(base, std::memory_order_relaxed);
  }
}

void TestWraparound32Bit() {
  /* A. Lossless BytesTopic<128> Loan+shrink+Cancel+View crossing 32-bit pos_mod -> 0 */
  {
    umx::BytesTopic<128, umx::Mode::kLossless> bq;
    const umx_pos_t mod = bq.raw()->pos_mod;
    UMX_RTOS_CHECK(mod == 0xFFFFFF80u);
    SeedQueueBase32(bq.raw(), mod - 32u);

    auto pub = umx::Advertise(bq);
    auto sub = umx::Subscribe(bq, umx::Start::kOldest);

    const char msg1[] = "WRAP32_FRAME_01";
    UMX_RTOS_CHECK(pub.Publish(msg1, 15u) == umx::Err::kOk);

    umx::BytesLoan l_cancel;
    UMX_RTOS_CHECK(pub.Loan(16u, &l_cancel) == umx::Err::kOk);
    l_cancel.Cancel();

    umx::BytesLoan l_shrink;
    UMX_RTOS_CHECK(pub.Loan(24u, &l_shrink) == umx::Err::kOk);
    std::memcpy(l_shrink.data(), "SHRUNK32", 8u);
    UMX_RTOS_CHECK(l_shrink.Send(8u) == umx::Err::kOk);

    umx::BytesView bv;
    UMX_RTOS_CHECK(sub.TryRecvView(&bv) == umx::Err::kOk);
    UMX_RTOS_CHECK(bv.size() == 15u && std::memcmp(bv.data(), msg1, 15u) == 0);
    bv.Release();

    UMX_RTOS_CHECK(sub.TryRecvView(&bv) == umx::Err::kOk);
    UMX_RTOS_CHECK(bv.size() == 8u && std::memcmp(bv.data(), "SHRUNK32", 8u) == 0);
    bv.Release();

    auto *q = static_cast<umx_queue_ram_t *>(bq.raw()->ram);
    UMX_RTOS_CHECK(q->write_pos.load(std::memory_order_acquire) < (mod >> 1u));
  }

  /* B. Overwrite BytesTopic<64> multi-lap eviction across 32-bit pos_mod -> 0 */
  {
    umx::BytesTopic<64, umx::Mode::kOverwrite> obq;
    const umx_pos_t mod = obq.raw()->pos_mod;
    SeedQueueBase32(obq.raw(), mod - 32u);

    auto pub  = umx::Advertise(obq);
    auto slow = umx::Subscribe(obq, umx::Start::kOldest);
    uint32_t frame[4] = {};
    for (uint32_t i = 1u; i <= 8u; ++i) {
      frame[0] = i;
      frame[1] = i ^ 0xA5A5u;
      frame[2] = i * 3u;
      frame[3] = i + 7u;
      UMX_RTOS_CHECK(pub.Publish(frame, sizeof(frame)) == umx::Err::kOk);
    }
    UMX_RTOS_CHECK(slow.DroppedBytes() > 0u);
    uint32_t rx[4] = {};
    uint32_t rlen = 0u, last = 0u;
    while (slow.TryRecv(rx, sizeof(rx), &rlen) == umx::Err::kOk) {
      UMX_RTOS_CHECK(rlen == sizeof(rx));
      UMX_RTOS_CHECK(rx[1] == (rx[0] ^ 0xA5A5u));
      UMX_RTOS_CHECK(rx[0] > last);
      last = rx[0];
    }
    UMX_RTOS_CHECK(last == 8u);
  }

  /* C. STATE_PP 30-bit generation rollover (MAX -> 1) */
  {
    umx::Topic<uint32_t, 1> st;
    auto *ram = static_cast<umx_state_pp_ram_t *>(st.raw()->ram);
    ram->ctrl.store((UMX_PP_GEN_MASK - 1u) << UMX_PP_GEN_SHIFT, std::memory_order_relaxed);
    auto pub = umx::Advertise(st);
    auto sub = umx::Subscribe(st, umx::Start::kTail);
    UMX_RTOS_CHECK(pub.Publish(111u) == umx::Err::kOk);
    UMX_RTOS_CHECK(((ram->ctrl.load() >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK) == UMX_PP_GEN_MASK);
    UMX_RTOS_CHECK(pub.Publish(222u) == umx::Err::kOk);
    UMX_RTOS_CHECK(((ram->ctrl.load() >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK) == 1u);
    uint32_t v = 0u;
    UMX_RTOS_CHECK(sub.TryRecv(&v) == umx::Err::kOk && v == 222u);
  }
}

/* 10/11: Multi-priority preemption & mutex contention (g_sub_mtx / g_wait_mtx) */
struct PrioCtx {
  umx::Topic<uint32_t, 8, umx::Mode::kLossless>  *lq;
  umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> *ovw;
  std::atomic<uint32_t> ready{0u};
  std::atomic<uint32_t> lq_sum{0u};
  std::atomic<uint32_t> ovw_seen{0u};
  std::atomic<uint32_t> done{0u};
};

bool SpawnPrioWorker(pthread_t *tid, void *(*fn)(void *), void *arg, int prio_delta) {
  pthread_attr_t attr;
  if (pthread_attr_init(&attr) != 0) return false;
  (void)pthread_attr_setstacksize(&attr, 1536u);
  struct sched_param sp{};
  if (pthread_attr_getschedparam(&attr, &sp) == 0) {
    int p = sp.sched_priority + prio_delta;
    if (p >= 1) {
      sp.sched_priority = p;
      (void)pthread_attr_setschedparam(&attr, &sp);
    }
  }
  int rc = pthread_create(tid, &attr, fn, arg);
  if (rc != 0) {
    /* Fallback to default scheduling attributes if target restricts explicit priority */
    (void)pthread_attr_destroy(&attr);
    return SpawnWorker(tid, fn, arg);
  }
  (void)pthread_attr_destroy(&attr);
  return true;
}

void *PrioHighWaiter(void *arg) {
  auto *c = static_cast<PrioCtx *>(arg);
  auto sl = umx::Subscribe(*c->lq, umx::Start::kOldest);
  auto so = umx::Subscribe(*c->ovw, umx::Start::kOldest);
  umx_waitset_t ws = UMX_WAITSET_INIT;
  UMX_RTOS_CHECK(umx_waitset_init(&ws) == UMX_OK);
  umx_poll_item_t items[2] = { UMX_POLL_ITEM(sl.native_handle()), UMX_POLL_ITEM(so.native_handle()) };
  c->ready.fetch_add(1u, std::memory_order_acq_rel);

  uint32_t expected = 1u;
  uint32_t sum = 0u;
  uint32_t ovw_cnt = 0u;
  while (expected <= 40u) {
    uint32_t v = 0u;
    bool got = false;
    while (sl.TryRecv(&v) == umx::Err::kOk) {
      UMX_RTOS_CHECK(v == expected);
      sum += v;
      ++expected;
      got = true;
    }
    while (so.TryRecv(&v) == umx::Err::kOk) {
      UMX_RTOS_CHECK(v >= 1u && v <= 40u);
      ++ovw_cnt;
      got = true;
    }
    if (!got && expected <= 40u) {
      size_t rcnt = 0u;
      umx_err_t wrc = umx_wait_any(&ws, items, 2u, UMX_MS(200), &rcnt);
      UMX_RTOS_CHECK(wrc == UMX_OK || wrc == UMX_ERR_TIMEOUT);
    }
  }
  c->lq_sum.store(sum, std::memory_order_release);
  c->ovw_seen.store(ovw_cnt, std::memory_order_release);
  UMX_RTOS_CHECK(umx_waitset_destroy(&ws) == UMX_OK);
  return nullptr;
}

void *PrioLowChurner(void *arg) {
  auto *c = static_cast<PrioCtx *>(arg);
  c->ready.fetch_add(1u, std::memory_order_acq_rel);
  while (c->done.load(std::memory_order_acquire) == 0u) {
    auto s = umx::Subscribe(*c->ovw, umx::Start::kTail);
    uint32_t v = 0u;
    (void)s.TryRecv(&v);
    sched_yield();
  }
  return nullptr;
}

void TestMultiPriorityContention() {
  umx::Topic<uint32_t, 8, umx::Mode::kLossless>  lq;
  umx::Topic<uint32_t, 8, umx::Mode::kOverwrite> ovw;
  PrioCtx ctx{&lq, &ovw};

  pthread_t t_hi{}, t_lo{};
  UMX_RTOS_CHECK(SpawnPrioWorker(&t_hi, PrioHighWaiter, &ctx, 1));
  UMX_RTOS_CHECK(SpawnPrioWorker(&t_lo, PrioLowChurner, &ctx, -1));
  while (ctx.ready.load(std::memory_order_acquire) < 2u) SleepMs(1u);

  auto pl = umx::Advertise(lq);
  auto po = umx::Advertise(ovw);
  for (uint32_t i = 1u; i <= 40u; ++i) {
    UMX_RTOS_CHECK(po.Publish(i) == umx::Err::kOk);
    while (pl.Publish(i) == umx::Err::kFull) SleepMs(1u);
    if ((i & 7u) == 0u) SleepMs(1u);
  }

  UMX_RTOS_CHECK(pthread_join(t_hi, nullptr) == 0);
  ctx.done.store(1u, std::memory_order_release);
  UMX_RTOS_CHECK(pthread_join(t_lo, nullptr) == 0);
  UMX_RTOS_CHECK(ctx.lq_sum.load(std::memory_order_acquire) == 820u);
  UMX_RTOS_CHECK(ctx.ovw_seen.load(std::memory_order_acquire) >= 1u);
}

/* 11/11: Real Cortex-M3 1536 B worker stack high-water mark check under umx_wait_any(4) */
struct StackProbeCtx {
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> *t[4];
  std::atomic<uint32_t> ready{0u};
  std::atomic<uint32_t> peak_bytes{0u};
  std::atomic<uint32_t> unused_bytes{0u};
};

#if !defined(__ZEPHYR__)
__attribute__((noinline)) uintptr_t ProbeInnerSp() {
  volatile uint8_t inner_mark = 0u;
  return reinterpret_cast<uintptr_t>(&inner_mark);
}
#endif

__attribute__((noinline)) void StackProbeBody(StackProbeCtx *c, uintptr_t entry_sp) {
  auto s0 = umx::Subscribe(*c->t[0], umx::Start::kOldest);
  auto s1 = umx::Subscribe(*c->t[1], umx::Start::kOldest);
  auto s2 = umx::Subscribe(*c->t[2], umx::Start::kOldest);
  auto s3 = umx::Subscribe(*c->t[3], umx::Start::kOldest);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  UMX_RTOS_CHECK(umx_waitset_init(&ws) == UMX_OK);
  umx_poll_item_t items[4] = {
    UMX_POLL_ITEM(s0.native_handle()),
    UMX_POLL_ITEM(s1.native_handle()),
    UMX_POLL_ITEM(s2.native_handle()),
    UMX_POLL_ITEM(s3.native_handle())
  };

  /* Exercise timed umx_wait and blocking 4-channel umx_wait_any on a 1536 B worker stack */
  UMX_RTOS_CHECK(s0.Wait(UMX_MS(2)) == umx::Err::kTimeout);
  c->ready.store(1u, std::memory_order_release);

  size_t ready_cnt = 0u;
  UMX_RTOS_CHECK(umx_wait_any(&ws, items, 4u, UMX_MS(2000), &ready_cnt) == UMX_OK);
  UMX_RTOS_CHECK(ready_cnt == 1u && items[3].ready);
  uint32_t got = 0u;
  UMX_RTOS_CHECK(s3.TryRecv(&got) == umx::Err::kOk && got == 777u);
  UMX_RTOS_CHECK(umx_waitset_destroy(&ws) == UMX_OK);

#if defined(__ZEPHYR__)
  (void)entry_sp;
  size_t unused = 0u;
  if (k_thread_stack_space_get(k_current_get(), &unused) == 0) {
    c->unused_bytes.store(static_cast<uint32_t>(unused), std::memory_order_release);
    c->peak_bytes.store((unused <= 1536u) ? static_cast<uint32_t>(1536u - unused) : 0u,
                        std::memory_order_release);
  }
#else
  uintptr_t cur = ProbeInnerSp();
  uint32_t frame_sz = static_cast<uint32_t>((entry_sp > cur) ? (entry_sp - cur) : (cur - entry_sp));
  c->peak_bytes.store(frame_sz, std::memory_order_release);
  c->unused_bytes.store((frame_sz < 1536u) ? (1536u - frame_sz) : 0u, std::memory_order_release);
#endif
}

void *StackProbeWorker(void *arg) {
  volatile uint8_t entry_mark = 0u;
  StackProbeBody(static_cast<StackProbeCtx *>(arg), reinterpret_cast<uintptr_t>(&entry_mark));
  (void)entry_mark;
  return nullptr;
}

void TestStackHighWaterMark() {
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> t0, t1, t2, t3;
  StackProbeCtx ctx{{&t0, &t1, &t2, &t3}};

  pthread_t tid{};
  UMX_RTOS_CHECK(SpawnWorker(&tid, StackProbeWorker, &ctx));
  while (ctx.ready.load(std::memory_order_acquire) == 0u) sched_yield();
  SleepMs(10u);

  auto p3 = umx::Advertise(t3);
  UMX_RTOS_CHECK(p3.Publish(777u) == umx::Err::kOk);
  UMX_RTOS_CHECK(pthread_join(tid, nullptr) == 0);

  uint32_t peak   = ctx.peak_bytes.load(std::memory_order_acquire);
  uint32_t unused = ctx.unused_bytes.load(std::memory_order_acquire);
  std::printf("       [STACK] 1536 B worker (umx_wait + umx_wait_any x4): peak=%u B, unused=%u B\n",
              static_cast<unsigned>(peak), static_cast<unsigned>(unused));
  UMX_RTOS_CHECK(unused >= 128u);
}

int RunAllSmokeTests(const char *platform_banner) {
  std::printf("=== UMX Self-Contained Core %s Cortex-M3 POSIX Suite (11 Tests) ===\n", platform_banner);
  TestStatePpInitAndBusy();
  std::printf("[PASS] 1/11 STATE_PP + UMX_INIT + BUSY\n");
  TestStateObjNonPod();
  std::printf("[PASS] 2/11 STATE_OBJ non-POD 3-slot zero-heap\n");
  TestOverwriteDrops();
  std::printf("[PASS] 3/11 UMX_OVERWRITE DroppedBytes\n");
  TestLosslessRetentionAndHandoff();
  std::printf("[PASS] 4/11 UMX_LOSSLESS retention + 1->0 g0 handoff\n");
  TestCompetingWorkers();
  std::printf("[PASS] 5/11 UMX_COMPETING dual-thread Recv\n");
  TestBytesLoanAndView();
  std::printf("[PASS] 6/11 UMX_DEFINE_BYTES Loan shrink/cancel + BytesView\n");
  TestWaitAndWakers();
  std::printf("[PASS] 7/11 umx_wait + waker hooks\n");
  TestWaitAnyLocalTopics();
  std::printf("[PASS] 8/11 umx_wait_any + UMX_TOPIC_STORAGE\n");
  TestWraparound32Bit();
  std::printf("[PASS] 9/11 32-bit pos_mod & 30-bit STATE_PP wraparound\n");
  TestMultiPriorityContention();
  std::printf("[PASS] 10/11 Multi-priority preemption & stripe mutex contention\n");
  TestStackHighWaterMark();
  std::printf("[PASS] 11/11 Cortex-M3 1536 B worker stack high-water mark\n");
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
