#include "shared_topics.h"

#include <string.h>

UMX_DEFINE_TOPIC(shared_motor_cmd, motor_cmd_t, 8, UMX_LOSSLESS);
UMX_DEFINE_BYTES(shared_diag_stream, 256, UMX_LOSSLESS);

int c_producer_send_batch(uint32_t count) {
  int rc = 0;
  umx_pub_t cmd_pub  = UMX_PUB_INIT;
  umx_pub_t diag_pub = UMX_PUB_INIT;
  umx_loan_t loan    = UMX_LOAN_INIT;

  if (umx_open_pub(UMX_ID(shared_motor_cmd), &cmd_pub) != UMX_OK ||
      umx_open_pub(UMX_ID(shared_diag_stream), &diag_pub) != UMX_OK) {
    rc = -1;
    goto cleanup;
  }

  for (uint32_t i = 1u; i <= count; ++i) {
    motor_cmd_t cmd = { i, (int32_t)(i * 100u) };
    if (umx_publish(&cmd_pub, &cmd, (uint32_t)sizeof(cmd)) != UMX_OK) {
      rc = -1;
      goto cleanup;
    }
  }

  {
    const char *diag = "motor_ok";
    const uint32_t diag_len = (uint32_t)strlen(diag);
    if (umx_loan(&diag_pub, 32u, &loan) != UMX_OK) {
      rc = -1;
      goto cleanup;
    }
    memcpy(loan.payload, diag, diag_len);
    if (umx_loan_send(&loan, diag_len) != UMX_OK) {
      rc = -1;
      goto cleanup;
    }
  }

cleanup:
  (void)umx_loan_cancel(&loan);
  (void)umx_close_pub(&diag_pub);
  (void)umx_close_pub(&cmd_pub);
  return rc;
}
