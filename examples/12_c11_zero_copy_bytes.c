#include <umx/umx.h>

#include <stdio.h>
#include <stdint.h>
#include <string.h>

UMX_DEFINE_BYTES(c11_zc_stream, 256, UMX_LOSSLESS);

#define C_CHECK(cond)                                                          \
  do {                                                                         \
    if (!(cond)) {                                                             \
      fprintf(stderr, "[12_c11_zero_copy_bytes] FAIL %d: %s\n", __LINE__, #cond); \
      rc = 1;                                                                  \
      goto cleanup;                                                            \
    }                                                                          \
  } while (0)

int main(void) {
  int rc = 0;
  umx_pub_t  pub  = UMX_PUB_INIT;
  umx_sub_t  sub  = UMX_SUB_INIT;
  umx_loan_t loan = UMX_LOAN_INIT;
  umx_view_t view = UMX_VIEW_INIT;

  umx_pub_t  lpub = UMX_PUB_INIT;
  umx_sub_t  lsub = UMX_SUB_INIT;
  umx_loan_t ll   = UMX_LOAN_INIT;
  umx_view_t lv   = UMX_VIEW_INIT;

  /* 1. Global macro topic: Loan shrink-on-send, Cancel SKIP, View & pinned UMX_ERR_BUSY */
  C_CHECK(umx_open_pub(UMX_ID(c11_zc_stream), &pub) == UMX_OK);
  C_CHECK(umx_open_sub(UMX_ID(c11_zc_stream), UMX_START_OLDEST, &sub) == UMX_OK);

  C_CHECK(umx_loan(&pub, 64u, &loan) == UMX_OK);
  memcpy(loan.payload, "c11_frame_01", 12u);
  C_CHECK(umx_loan_send(&loan, 12u) == UMX_OK);

  C_CHECK(umx_loan(&pub, 48u, &loan) == UMX_OK);
  C_CHECK(umx_loan_cancel(&loan) == UMX_OK);

  C_CHECK(umx_loan(&pub, 32u, &loan) == UMX_OK);
  memcpy(loan.payload, "c11_frame_02_20bytes", 20u);
  C_CHECK(umx_loan_send(&loan, 20u) == UMX_OK);

  C_CHECK(umx_try_recv_view(&sub, &view) == UMX_OK);
  C_CHECK(view.len == 12u && memcmp(view.payload, "c11_frame_01", 12u) == 0);

  /* Cannot acquire a second view or close sub while view is pinned */
  umx_view_t second = UMX_VIEW_INIT;
  C_CHECK(umx_try_recv_view(&sub, &second) == UMX_ERR_BUSY);
  C_CHECK(umx_view_release(&view) == UMX_OK);

  C_CHECK(umx_try_recv_view(&sub, &view) == UMX_OK);
  C_CHECK(view.len == 20u && memcmp(view.payload, "c11_frame_02_20bytes", 20u) == 0);
  C_CHECK(umx_view_release(&view) == UMX_OK);

  /* 2. Stack-local UMX_BYTES_STORAGE zero-copy round-trip */
  UMX_BYTES_STORAGE(128) local_bs;
  const umx_topic_t *t_local = UMX_BYTES_INIT(&local_bs, UMX_LOSSLESS);
  C_CHECK(t_local != NULL);
  C_CHECK(umx_open_pub(t_local, &lpub) == UMX_OK);
  C_CHECK(umx_open_sub(t_local, UMX_START_OLDEST, &lsub) == UMX_OK);

  C_CHECK(umx_loan(&lpub, 32u, &ll) == UMX_OK);
  memcpy(ll.payload, "stack_zc", 8u);
  C_CHECK(umx_loan_send(&ll, 8u) == UMX_OK);
  C_CHECK(umx_try_recv_view(&lsub, &lv) == UMX_OK);
  C_CHECK(lv.len == 8u && memcmp(lv.payload, "stack_zc", 8u) == 0);
  C_CHECK(umx_view_release(&lv) == UMX_OK);

  printf("12_c11_zero_copy_bytes PASS\n");

cleanup:
  (void)umx_view_release(&lv);
  (void)umx_loan_cancel(&ll);
  (void)umx_close_sub(&lsub);
  (void)umx_close_pub(&lpub);
  (void)umx_view_release(&view);
  (void)umx_loan_cancel(&loan);
  (void)umx_close_sub(&sub);
  (void)umx_close_pub(&pub);
  return rc;
}
