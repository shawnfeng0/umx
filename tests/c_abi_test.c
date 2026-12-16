#include <umx/umx.h>

#include <stdio.h>
#include <stdint.h>
#include <string.h>

typedef struct abi_pod {
  uint32_t seq;
  uint64_t payload;
} abi_pod_t;

UMX_DECLARE_TOPIC(abi_state_init, abi_pod_t);
UMX_DECLARE_TOPIC(abi_ovw_q, abi_pod_t);
UMX_DECLARE_TOPIC(abi_loss_q, abi_pod_t);
UMX_DECLARE_TOPIC(abi_comp_q, abi_pod_t);
UMX_DECLARE_BYTES(abi_bytes);

UMX_DEFINE_TOPIC(abi_state_init, abi_pod_t, 1, UMX_INIT({10u, 1000ull}));
UMX_DEFINE_TOPIC(abi_ovw_q, abi_pod_t, 4, UMX_OVERWRITE);
UMX_DEFINE_TOPIC(abi_loss_q, abi_pod_t, 4, UMX_LOSSLESS);
UMX_DEFINE_TOPIC(abi_comp_q, abi_pod_t, 4, UMX_COMPETING);
UMX_DEFINE_BYTES(abi_bytes, 64, UMX_LOSSLESS);

#define CHECK(cond)                                                          \
  do {                                                                       \
    if (!(cond)) {                                                           \
      fprintf(stderr, "[c_abi_test] FAIL line %d: %s\n", __LINE__, #cond); \
      return 1;                                                              \
    }                                                                        \
  } while (0)

static int g_wake_hits = 0;
static void on_abi_wake(void *ctx) {
  int *p = (int *)ctx;
  if (p) *p += 1;
}

int main(void) {
  /* 1. Verify all 7 error codes and zero-init cleanup idempotency */
  CHECK(UMX_OK == 0);
  CHECK(UMX_ERR_EMPTY != UMX_OK && UMX_ERR_FULL != UMX_OK && UMX_ERR_BUSY != UMX_OK);
  CHECK(UMX_ERR_TIMEOUT != UMX_OK && UMX_ERR_INVALID != UMX_OK && UMX_ERR_SIZE != UMX_OK);

  umx_pub_t z_pub = UMX_PUB_INIT;
  umx_sub_t z_sub = UMX_SUB_INIT;
  umx_loan_t z_loan = UMX_LOAN_INIT;
  umx_view_t z_view = UMX_VIEW_INIT;
  umx_waker_reg_t z_reg = UMX_WAKER_REG_INIT;

  CHECK(umx_close_pub(NULL) == UMX_OK);
  CHECK(umx_close_pub(&z_pub) == UMX_OK);
  CHECK(umx_close_sub(NULL) == UMX_OK);
  CHECK(umx_close_sub(&z_sub) == UMX_OK);
  CHECK(umx_loan_cancel(NULL) == UMX_OK);
  CHECK(umx_loan_cancel(&z_loan) == UMX_OK);
  CHECK(umx_view_release(NULL) == UMX_OK);
  CHECK(umx_view_release(&z_view) == UMX_OK);
  CHECK(umx_detach_waker(NULL) == UMX_OK);
  CHECK(umx_detach_waker(&z_reg) == UMX_OK);
  CHECK(umx_rearm_waker(NULL) == UMX_ERR_INVALID);
  CHECK(umx_rearm_waker(&z_reg) == UMX_ERR_INVALID);
  CHECK(umx_sub_has_data(NULL) == false);
  CHECK(umx_sub_has_data(&z_sub) == false);
  CHECK(umx_sub_dropped_bytes(NULL) == 0u);
  CHECK(umx_sub_dropped_bytes(&z_sub) == 0u);

  /* 2. State POD + UMX_INIT + wrong calls rejection */
  abi_pod_t s_out = { 0u, 0ull };
  CHECK(umx_state_get(UMX_ID(abi_state_init), &s_out, sizeof(s_out)) == UMX_OK);
  CHECK(s_out.seq == 10u && s_out.payload == 1000ull);
  CHECK(umx_state_get(UMX_ID(abi_ovw_q), &s_out, sizeof(s_out)) == UMX_ERR_INVALID);
  CHECK(umx_state_get(UMX_ID(abi_state_init), &s_out, 4u) == UMX_ERR_SIZE);

  umx_pub_t p_st = UMX_PUB_INIT;
  umx_sub_t s_st = UMX_SUB_INIT;
  CHECK(umx_open_pub(UMX_ID(abi_state_init), &p_st) == UMX_OK);
  CHECK(umx_open_sub(UMX_ID(abi_state_init), UMX_START_OLDEST, &s_st) == UMX_OK);
  CHECK(umx_loan(&p_st, sizeof(abi_pod_t), &z_loan) == UMX_ERR_INVALID);
  CHECK(umx_try_recv_view(&s_st, &z_view) == UMX_ERR_INVALID);
  CHECK(umx_publish(&p_st, &s_out, 4u) == UMX_ERR_SIZE);
  CHECK(umx_recv(&s_st, &s_out, sizeof(s_out), NULL, -2) == UMX_ERR_INVALID);

  CHECK(umx_try_recv(&s_st, &s_out, sizeof(s_out), NULL) == UMX_OK);
  CHECK(s_out.seq == 10u);
  CHECK(umx_try_recv(&s_st, &s_out, sizeof(s_out), NULL) == UMX_ERR_EMPTY);
  CHECK(umx_wait(&s_st, UMX_NO_WAIT) == UMX_ERR_TIMEOUT);
  CHECK(umx_wait(&s_st, -2) == UMX_ERR_INVALID);

  /* Waker hooks test */
  CHECK(umx_attach_waker(&s_st, on_abi_wake, &g_wake_hits, &z_reg) == UMX_OK);
  abi_pod_t nxt = { 11u, 2000ull };
  CHECK(umx_publish(&p_st, &nxt, sizeof(nxt)) == UMX_OK);
  CHECK(g_wake_hits == 1);
  CHECK(umx_rearm_waker(&z_reg) == UMX_OK);
  CHECK(umx_recv(&s_st, &s_out, sizeof(s_out), NULL, UMX_MS(10)) == UMX_OK);
  CHECK(s_out.seq == 11u);
  CHECK(umx_detach_waker(&z_reg) == UMX_OK);
  CHECK(umx_detach_waker(&z_reg) == UMX_OK);
  CHECK(umx_close_sub(&s_st) == UMX_OK);
  CHECK(umx_close_pub(&p_st) == UMX_OK);

  /* 3. Queue Overwrite rejects Loan & View, tracks dropped_bytes */
  umx_pub_t p_ovw = UMX_PUB_INIT;
  umx_sub_t s_ovw = UMX_SUB_INIT;
  CHECK(umx_open_pub(UMX_ID(abi_ovw_q), &p_ovw) == UMX_OK);
  CHECK(umx_open_sub(UMX_ID(abi_ovw_q), UMX_START_OLDEST, &s_ovw) == UMX_OK);
  CHECK(umx_loan(&p_ovw, sizeof(abi_pod_t), &z_loan) == UMX_ERR_INVALID);
  CHECK(umx_try_recv_view(&s_ovw, &z_view) == UMX_ERR_INVALID);
  for (uint32_t i = 1u; i <= 6u; ++i) {
    abi_pod_t m = { i, (uint64_t)i * 10ull };
    CHECK(umx_publish(&p_ovw, &m, sizeof(m)) == UMX_OK);
  }
  CHECK(umx_sub_dropped_bytes(&s_ovw) > 0u);
  CHECK(umx_try_recv(&s_ovw, &s_out, sizeof(s_out), NULL) == UMX_OK);
  CHECK(umx_close_sub(&s_ovw) == UMX_OK);
  CHECK(umx_close_pub(&p_ovw) == UMX_OK);

  /* 4. Fixed Queue Loan exact size & View pin BUSY guard */
  umx_pub_t p_lq = UMX_PUB_INIT;
  umx_sub_t s_lq = UMX_SUB_INIT;
  CHECK(umx_open_pub(UMX_ID(abi_loss_q), &p_lq) == UMX_OK);
  CHECK(umx_open_sub(UMX_ID(abi_loss_q), UMX_START_OLDEST, &s_lq) == UMX_OK);
  CHECK(umx_loan(&p_lq, 4u, &z_loan) == UMX_ERR_SIZE);
  CHECK(umx_loan(&p_lq, sizeof(abi_pod_t), &z_loan) == UMX_OK);
  ((abi_pod_t *)z_loan.payload)->seq = 55u;
  ((abi_pod_t *)z_loan.payload)->payload = 555ull;
  CHECK(umx_loan_send(&z_loan, 4u) == UMX_ERR_SIZE);
  CHECK(umx_loan_send(&z_loan, sizeof(abi_pod_t)) == UMX_OK);

  CHECK(umx_try_recv_view(&s_lq, &z_view) == UMX_OK);
  CHECK(((const abi_pod_t *)z_view.payload)->seq == 55u);
  CHECK(umx_try_recv(&s_lq, &s_out, sizeof(s_out), NULL) == UMX_ERR_BUSY);
  CHECK(umx_try_recv_view(&s_lq, &z_view) == UMX_ERR_BUSY);
  CHECK(umx_close_sub(&s_lq) == UMX_ERR_BUSY);
  CHECK(umx_view_release(&z_view) == UMX_OK);
  CHECK(umx_close_sub(&s_lq) == UMX_OK);
  CHECK(umx_close_pub(&p_lq) == UMX_OK);

  /* 5. Competing queue START_TAIL rejection */
  umx_sub_t s_comp = UMX_SUB_INIT;
  CHECK(umx_open_sub(UMX_ID(abi_comp_q), UMX_START_TAIL, &s_comp) == UMX_ERR_INVALID);
  CHECK(umx_open_sub(UMX_ID(abi_comp_q), (umx_start_t)7, &s_comp) == UMX_ERR_INVALID);

  /* 6. Bytes queue: len=0 data=NULL, undersize out_len without cursor advance */
  umx_pub_t p_by = UMX_PUB_INIT;
  umx_sub_t s_by = UMX_SUB_INIT;
  CHECK(umx_open_pub(UMX_ID(abi_bytes), &p_by) == UMX_OK);
  CHECK(umx_open_sub(UMX_ID(abi_bytes), UMX_START_OLDEST, &s_by) == UMX_OK);
  CHECK(umx_publish(&p_by, NULL, 0u) == UMX_OK);
  uint32_t out_len = 99u;
  uint8_t buf[16];
  CHECK(umx_try_recv(&s_by, buf, sizeof(buf), &out_len) == UMX_OK);
  CHECK(out_len == 0u);

  const char *txt = "abcdef";
  CHECK(umx_publish(&p_by, txt, 6u) == UMX_OK);
  CHECK(umx_try_recv(&s_by, buf, 3u, &out_len) == UMX_ERR_SIZE);
  CHECK(out_len == 6u);
  CHECK(umx_sub_has_data(&s_by));
  CHECK(umx_try_recv(&s_by, buf, sizeof(buf), &out_len) == UMX_OK);
  CHECK(out_len == 6u && memcmp(buf, "abcdef", 6u) == 0);
  CHECK(umx_close_sub(&s_by) == UMX_OK);
  CHECK(umx_close_pub(&p_by) == UMX_OK);

  /* 7. Local storage macros + invalid runtime init rejection */
  UMX_TOPIC_STORAGE(abi_pod_t, 1) bad_st;
  CHECK(UMX_TOPIC_INIT((UMX_TOPIC_STORAGE(abi_pod_t, 1) *)NULL, UMX_OVERWRITE) == NULL);
  CHECK(UMX_TOPIC_INIT(&bad_st, UMX_LOSSLESS) == NULL);
  const umx_topic_t *good_st = UMX_TOPIC_INIT(&bad_st, UMX_OVERWRITE);
  CHECK(good_st != NULL && umx_open_pub(good_st, &p_st) == UMX_OK);
  CHECK(umx_close_pub(&p_st) == UMX_OK);

  UMX_BYTES_STORAGE(32) local_bs;
  const umx_topic_t *tb = UMX_BYTES_INIT(&local_bs, UMX_COMPETING);
  CHECK(tb != NULL);
  CHECK(UMX_BYTES_INIT(&local_bs, 99u) == NULL);

  return 0;
}
