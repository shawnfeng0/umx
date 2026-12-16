#include <umx/topic.hpp>
#include <umx_poll/poll.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

#if defined(__APPLE__) && !defined(__SANITIZE_THREAD__) && !defined(__SANITIZE_ADDRESS__)
#include <malloc/malloc.h>
#define UMX_ZERO_HEAP_APPLE_ZONE 1
#else
#define UMX_ZERO_HEAP_APPLE_ZONE 0
#endif

static std::atomic<bool>   g_zh_armed{false};
static std::atomic<size_t> g_zh_allocs{0};

#if defined(UMX_ZERO_HEAP_USE_WRAP)
extern "C" {
void *__real_malloc(size_t size);
void *__real_calloc(size_t nmemb, size_t size);
void *__real_realloc(void *ptr, size_t size);
void  __real_free(void *ptr);

void *__wrap_malloc(size_t size) {
  if (g_zh_armed.load(std::memory_order_acquire)) {
    g_zh_allocs.fetch_add(1u, std::memory_order_relaxed);
  }
  return __real_malloc(size);
}

void *__wrap_calloc(size_t nmemb, size_t size) {
  if (g_zh_armed.load(std::memory_order_acquire)) {
    g_zh_allocs.fetch_add(1u, std::memory_order_relaxed);
  }
  return __real_calloc(nmemb, size);
}

void *__wrap_realloc(void *ptr, size_t size) {
  if (g_zh_armed.load(std::memory_order_acquire)) {
    g_zh_allocs.fetch_add(1u, std::memory_order_relaxed);
  }
  return __real_realloc(ptr, size);
}

void __wrap_free(void *ptr) {
  if (g_zh_armed.load(std::memory_order_acquire)) {
    g_zh_allocs.fetch_add(1u, std::memory_order_relaxed);
  }
  __real_free(ptr);
}
}
#endif

#define UMX_ZH_CHECK(cond)                                                          \
  do {                                                                              \
    if (!(cond)) {                                                                  \
      g_zh_armed.store(false, std::memory_order_release);                           \
      std::fprintf(stderr, "[ZERO_HEAP_FAIL] %s:%d: %s\n", __FILE__, __LINE__, #cond); \
      return 1;                                                                     \
    }                                                                               \
  } while (0)

static void dummy_waker_cb(void *ctx) {
  auto *flag = static_cast<std::atomic<uint32_t> *>(ctx);
  flag->fetch_add(1u, std::memory_order_release);
}

struct ZeroHeapNonPod {
  uint32_t id = 0u;
  char     name[16]{};

  ZeroHeapNonPod() noexcept = default;
  ZeroHeapNonPod(uint32_t i, const char *s) noexcept : id(i) {
    if (s) {
      std::strncpy(name, s, sizeof(name) - 1u);
      name[sizeof(name) - 1u] = '\0';
    }
  }
  ZeroHeapNonPod(const ZeroHeapNonPod &o) noexcept : id(o.id) {
    std::memcpy(name, o.name, sizeof(name));
  }
  ZeroHeapNonPod(ZeroHeapNonPod &&o) noexcept : id(o.id) {
    std::memcpy(name, o.name, sizeof(name));
    o.id = 0u;
  }
  ZeroHeapNonPod &operator=(const ZeroHeapNonPod &o) noexcept {
    id = o.id;
    std::memcpy(name, o.name, sizeof(name));
    return *this;
  }
  ZeroHeapNonPod &operator=(ZeroHeapNonPod &&o) noexcept {
    id = o.id;
    std::memcpy(name, o.name, sizeof(name));
    o.id = 0u;
    return *this;
  }
  ~ZeroHeapNonPod() noexcept { id = 0u; }
};

int main() {
  struct Sample {
    uint32_t a;
    uint32_t b;
  };

#if UMX_ZERO_HEAP_APPLE_ZONE
  malloc_statistics_t st_before{};
  malloc_zone_statistics(nullptr, &st_before);
#endif

  g_zh_allocs.store(0u, std::memory_order_relaxed);
  g_zh_armed.store(true, std::memory_order_release);

  /* 1. Local stack topics via UMX_TOPIC_STORAGE / UMX_BYTES_STORAGE */
  UMX_TOPIC_STORAGE(Sample, 1) state_st;
  const umx_topic_t *t_state = UMX_TOPIC_INIT(&state_st, UMX_OVERWRITE);
  UMX_ZH_CHECK(t_state != nullptr);

  UMX_TOPIC_STORAGE(Sample, 4) q_st;
  const umx_topic_t *t_queue = UMX_TOPIC_INIT(&q_st, UMX_LOSSLESS);
  UMX_ZH_CHECK(t_queue != nullptr);

  UMX_BYTES_STORAGE(64) b_st;
  const umx_topic_t *t_bytes = UMX_BYTES_INIT(&b_st, UMX_COMPETING);
  UMX_ZH_CHECK(t_bytes != nullptr);

  /* 2. State pub / get / sub / recv / wait */
  umx_pub_t p_st = UMX_PUB_INIT;
  umx_sub_t s_st = UMX_SUB_INIT;
  UMX_ZH_CHECK(umx_open_pub(t_state, &p_st) == UMX_OK);
  UMX_ZH_CHECK(umx_open_sub(t_state, UMX_START_OLDEST, &s_st) == UMX_OK);
  Sample val{11u, 22u}, out{};
  UMX_ZH_CHECK(umx_publish(&p_st, &val, sizeof(val)) == UMX_OK);
  UMX_ZH_CHECK(umx_state_get(t_state, &out, sizeof(out)) == UMX_OK);
  UMX_ZH_CHECK(out.a == 11u && out.b == 22u);
  UMX_ZH_CHECK(umx_sub_has_data(&s_st));
  UMX_ZH_CHECK(umx_recv(&s_st, &out, sizeof(out), nullptr, UMX_MS(5)) == UMX_OK);
  UMX_ZH_CHECK(out.a == 11u && out.b == 22u);
  UMX_ZH_CHECK(umx_wait(&s_st, UMX_NO_WAIT) == UMX_ERR_TIMEOUT);
  UMX_ZH_CHECK(umx_wait(&s_st, UMX_MS(2)) == UMX_ERR_TIMEOUT);

  /* 3. Queue Loan / Send / Cancel / View / Release / dropped_bytes */
  umx_pub_t p_q = UMX_PUB_INIT;
  umx_sub_t s_q = UMX_SUB_INIT;
  UMX_ZH_CHECK(umx_open_pub(t_queue, &p_q) == UMX_OK);
  UMX_ZH_CHECK(umx_open_sub(t_queue, UMX_START_OLDEST, &s_q) == UMX_OK);

  umx_loan_t loan = UMX_LOAN_INIT;
  UMX_ZH_CHECK(umx_loan(&p_q, sizeof(Sample), &loan) == UMX_OK);
  *static_cast<Sample *>(loan.payload) = Sample{33u, 44u};
  UMX_ZH_CHECK(umx_loan_send(&loan, sizeof(Sample)) == UMX_OK);

  UMX_ZH_CHECK(umx_loan(&p_q, sizeof(Sample), &loan) == UMX_OK);
  UMX_ZH_CHECK(umx_loan_cancel(&loan) == UMX_OK);

  umx_view_t view = UMX_VIEW_INIT;
  UMX_ZH_CHECK(umx_try_recv_view(&s_q, &view) == UMX_OK);
  UMX_ZH_CHECK(static_cast<const Sample *>(view.payload)->a == 33u);
  UMX_ZH_CHECK(umx_view_release(&view) == UMX_OK);
  UMX_ZH_CHECK(umx_sub_dropped_bytes(&s_q) == 0u);

  /* 4. Bytes Loan shrink, NULL/len=0 publish, and TryRecv */
  umx_pub_t p_b = UMX_PUB_INIT;
  umx_sub_t s_b = UMX_SUB_INIT;
  UMX_ZH_CHECK(umx_open_pub(t_bytes, &p_b) == UMX_OK);
  UMX_ZH_CHECK(umx_open_sub(t_bytes, UMX_START_OLDEST, &s_b) == UMX_OK);

  UMX_ZH_CHECK(umx_publish(&p_b, nullptr, 0u) == UMX_OK);
  uint8_t rbuf[16] = {};
  uint32_t rlen = 99u;
  UMX_ZH_CHECK(umx_try_recv(&s_b, rbuf, sizeof(rbuf), &rlen) == UMX_OK);
  UMX_ZH_CHECK(rlen == 0u);

  UMX_ZH_CHECK(umx_loan(&p_b, 20u, &loan) == UMX_OK);
  std::memcpy(loan.payload, "hello", 5u);
  UMX_ZH_CHECK(umx_loan_send(&loan, 5u) == UMX_OK);
  UMX_ZH_CHECK(umx_try_recv_view(&s_b, &view) == UMX_OK);
  UMX_ZH_CHECK(view.len == 5u && std::memcmp(view.payload, "hello", 5u) == 0);
  UMX_ZH_CHECK(umx_view_release(&view) == UMX_OK);

  /* 5. Waker hooks (attach / rearm / detach) + wait_any (waitset and ws == NULL) */
  std::atomic<uint32_t> wakes{0u};
  umx_waker_reg_t reg = UMX_WAKER_REG_INIT;
  UMX_ZH_CHECK(umx_attach_waker(&s_st, dummy_waker_cb, &wakes, &reg) == UMX_OK);
  UMX_ZH_CHECK(umx_publish(&p_st, &val, sizeof(val)) == UMX_OK);
  UMX_ZH_CHECK(wakes.load(std::memory_order_acquire) == 1u);
  UMX_ZH_CHECK(umx_try_recv(&s_st, &out, sizeof(out), nullptr) == UMX_OK);
  UMX_ZH_CHECK(umx_rearm_waker(&reg) == UMX_OK);
  UMX_ZH_CHECK(umx_detach_waker(&reg) == UMX_OK);

  umx_waitset_t ws = UMX_WAITSET_INIT;
  UMX_ZH_CHECK(umx_waitset_init(&ws) == UMX_OK);
  umx_poll_item_t items[2] = { UMX_POLL_ITEM(&s_st), UMX_POLL_ITEM(&s_b) };
  size_t ready = 0u;
  UMX_ZH_CHECK(umx_wait_any(&ws, items, 2u, UMX_NO_WAIT, &ready) == UMX_ERR_TIMEOUT);
  UMX_ZH_CHECK(umx_wait_any(&ws, items, 2u, UMX_MS(2), &ready) == UMX_ERR_TIMEOUT);
  UMX_ZH_CHECK(umx_wait_any(nullptr, items, 2u, UMX_MS(2), &ready) == UMX_ERR_TIMEOUT);
  UMX_ZH_CHECK(umx_publish(&p_st, &val, sizeof(val)) == UMX_OK);
  UMX_ZH_CHECK(umx_wait_any(nullptr, items, 2u, UMX_NO_WAIT, &ready) == UMX_OK);
  UMX_ZH_CHECK(ready == 1u && items[0].ready && !items[1].ready);
  UMX_ZH_CHECK(umx_try_recv(&s_st, &out, sizeof(out), nullptr) == UMX_OK);
  UMX_ZH_CHECK(umx_waitset_destroy(&ws) == UMX_OK);

  /* 6. Close all C handles cleanly */
  UMX_ZH_CHECK(umx_close_sub(&s_st) == UMX_OK);
  UMX_ZH_CHECK(umx_close_pub(&p_st) == UMX_OK);
  UMX_ZH_CHECK(umx_close_sub(&s_q) == UMX_OK);
  UMX_ZH_CHECK(umx_close_pub(&p_q) == UMX_OK);
  UMX_ZH_CHECK(umx_close_sub(&s_b) == UMX_OK);
  UMX_ZH_CHECK(umx_close_pub(&p_b) == UMX_OK);

  /* 7. C++17 wrapper layer (POD + zero-heap Non-POD + BytesTopic) zero-heap guard */
  {
    umx::Topic<Sample, 1> cpp_pp;
    auto pp_p = umx::Advertise(cpp_pp);
    auto pp_s = umx::Subscribe(cpp_pp);
    UMX_ZH_CHECK(pp_p.Publish(Sample{1u, 2u}) == umx::Err::kOk);
    Sample cpp_out{};
    UMX_ZH_CHECK(umx::StateGet(cpp_pp, &cpp_out) == umx::Err::kOk && cpp_out.a == 1u);
    UMX_ZH_CHECK(pp_s.TryRecv(&cpp_out) == umx::Err::kOk && cpp_out.b == 2u);

    umx::Topic<ZeroHeapNonPod, 1> cpp_obj_st;
    auto ost_p = umx::Advertise(cpp_obj_st);
    auto ost_s = umx::Subscribe(cpp_obj_st);
    UMX_ZH_CHECK(ost_p.Emplace(7u, "zh_state") == umx::Err::kOk);
    ZeroHeapNonPod zout;
    UMX_ZH_CHECK(umx::StateGet(cpp_obj_st, &zout) == umx::Err::kOk && zout.id == 7u);
    UMX_ZH_CHECK(ost_s.TryRecv(&zout) == umx::Err::kOk && std::strcmp(zout.name, "zh_state") == 0);

    umx::Topic<ZeroHeapNonPod, 4, umx::Mode::kLossless> cpp_obj_lq;
    auto olq_p = umx::Advertise(cpp_obj_lq);
    auto olq_s = umx::Subscribe(cpp_obj_lq, umx::Start::kOldest);
    UMX_ZH_CHECK(olq_p.Emplace(8u, "zh_loss") == umx::Err::kOk);
    {
      umx::View<ZeroHeapNonPod> ov;
      UMX_ZH_CHECK(olq_s.TryRecvView(&ov) == umx::Err::kOk && ov->id == 8u);
    }
    UMX_ZH_CHECK(olq_p.Emplace(9u, "zh_leftover") == umx::Err::kOk);

    umx::Topic<ZeroHeapNonPod, 4, umx::Mode::kCompeting> cpp_obj_cq;
    auto ocq_p = umx::Advertise(cpp_obj_cq);
    auto ocq_s = umx::Subscribe(cpp_obj_cq, umx::Start::kOldest);
    UMX_ZH_CHECK(ocq_p.Emplace(10u, "zh_comp") == umx::Err::kOk);
    UMX_ZH_CHECK(ocq_s.Recv(&zout, UMX_MS(5)) == umx::Err::kOk && zout.id == 10u);
    UMX_ZH_CHECK(ocq_s.Wait(UMX_MS(2)) == umx::Err::kTimeout);

    umx::Topic<Sample, 4, umx::Mode::kLossless> cpp_pod_lq;
    auto plq_p = umx::Advertise(cpp_pod_lq);
    auto plq_s = umx::Subscribe(cpp_pod_lq, umx::Start::kOldest);
    umx::Loan<Sample> cpp_loan;
    UMX_ZH_CHECK(plq_p.Loan(&cpp_loan) == umx::Err::kOk);
    *cpp_loan = Sample{55u, 66u};
    UMX_ZH_CHECK(cpp_loan.Send() == umx::Err::kOk);
    {
      umx::View<Sample> pv;
      UMX_ZH_CHECK(plq_s.TryRecvView(&pv) == umx::Err::kOk && pv->a == 55u);
    }

    umx::BytesTopic<64, umx::Mode::kLossless> cpp_bq;
    auto bp = umx::Advertise(cpp_bq);
    auto bs = umx::Subscribe(cpp_bq, umx::Start::kOldest);
    umx::BytesLoan bl;
    UMX_ZH_CHECK(bp.Loan(20u, &bl) == umx::Err::kOk);
    std::memcpy(bl.data(), "cppzh", 5u);
    UMX_ZH_CHECK(bl.Send(5u) == umx::Err::kOk);
    {
      umx::BytesView bv;
      UMX_ZH_CHECK(bs.TryRecvView(&bv) == umx::Err::kOk && bv.size() == 5u);
    }

    umx_waitset_t cpp_ws = UMX_WAITSET_INIT;
    UMX_ZH_CHECK(umx_waitset_init(&cpp_ws) == UMX_OK);
    umx_poll_item_t cpp_items[2] = { UMX_POLL_ITEM(pp_s.native_handle()), UMX_POLL_ITEM(bs.native_handle()) };
    size_t cpp_ready = 0u;
    UMX_ZH_CHECK(umx_wait_any(&cpp_ws, cpp_items, 2u, UMX_MS(2), &cpp_ready) == UMX_ERR_TIMEOUT);
    UMX_ZH_CHECK(umx_waitset_destroy(&cpp_ws) == UMX_OK);
  }

  g_zh_armed.store(false, std::memory_order_release);

#if defined(UMX_ZERO_HEAP_USE_WRAP)
  if (g_zh_allocs.load(std::memory_order_acquire) != 0u) {
    std::fprintf(stderr, "[ZERO_HEAP_FAIL] Detected %zu heap allocations!\n",
                 g_zh_allocs.load(std::memory_order_acquire));
    return 1;
  }
#elif UMX_ZERO_HEAP_APPLE_ZONE
  malloc_statistics_t st_after{};
  malloc_zone_statistics(nullptr, &st_after);
  if (st_after.blocks_in_use > st_before.blocks_in_use ||
      st_after.size_allocated > st_before.size_allocated) {
    std::fprintf(stderr, "[ZERO_HEAP_FAIL] macOS zone delta non-zero!\n");
    return 1;
  }
#endif

  /* Bonus multi-threaded wait/notify verification outside alloc-hook (thread ctor allocates) */
  UMX_ZH_CHECK(umx_open_pub(t_queue, &p_q) == UMX_OK);
  UMX_ZH_CHECK(umx_open_sub(t_queue, UMX_START_OLDEST, &s_q) == UMX_OK);
  std::atomic<bool> mt_ok{false};
  std::thread mt_pub([&]() {
    Sample m{99u, 100u};
    mt_ok.store(umx_publish(&p_q, &m, sizeof(m)) == UMX_OK, std::memory_order_release);
  });
  UMX_ZH_CHECK(umx_recv(&s_q, &out, sizeof(out), nullptr, UMX_MS(1000)) == UMX_OK);
  UMX_ZH_CHECK(out.a == 99u);
  mt_pub.join();
  UMX_ZH_CHECK(mt_ok.load(std::memory_order_acquire));
  UMX_ZH_CHECK(umx_close_sub(&s_q) == UMX_OK);
  UMX_ZH_CHECK(umx_close_pub(&p_q) == UMX_OK);

  return 0;
}
