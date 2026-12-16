#include <umx/umx.h>
#include <umx_poll/poll.h>

#include <stdio.h>
#include <stdint.h>

typedef struct c_sample {
  uint32_t id;
  int32_t  reading;
} c_sample_t;

#define C_CHECK(cond)                                                          \
  do {                                                                         \
    if (!(cond)) {                                                             \
      fprintf(stderr, "[08_pure_c11_and_wait_any] FAIL %d: %s\n", __LINE__, #cond); \
      rc = 1;                                                                  \
      goto cleanup;                                                            \
    }                                                                          \
  } while (0)

int main(void) {
  int rc = 0;
  UMX_TOPIC_STORAGE(c_sample_t, 1) st_storage;
  UMX_TOPIC_STORAGE(c_sample_t, 4) q_storage;
  const umx_topic_t *t_st = UMX_TOPIC_INIT(&st_storage, UMX_OVERWRITE);
  const umx_topic_t *t_q  = UMX_TOPIC_INIT(&q_storage, UMX_LOSSLESS);

  umx_pub_t pub_st = UMX_PUB_INIT;
  umx_pub_t pub_q  = UMX_PUB_INIT;
  umx_sub_t sub_st = UMX_SUB_INIT;
  umx_sub_t sub_q  = UMX_SUB_INIT;
  umx_waitset_t ws = UMX_WAITSET_INIT;

  C_CHECK(t_st != NULL && t_q != NULL);
  C_CHECK(umx_open_pub(t_st, &pub_st) == UMX_OK);
  C_CHECK(umx_open_pub(t_q, &pub_q) == UMX_OK);
  C_CHECK(umx_open_sub(t_st, UMX_START_OLDEST, &sub_st) == UMX_OK);
  C_CHECK(umx_open_sub(t_q, UMX_START_OLDEST, &sub_q) == UMX_OK);
  C_CHECK(umx_waitset_init(&ws) == UMX_OK);

  c_sample_t s1 = { 10u, -5 };
  c_sample_t s2 = { 20u, 99 };
  C_CHECK(umx_publish(&pub_st, &s1, sizeof(s1)) == UMX_OK);
  C_CHECK(umx_publish(&pub_q, &s2, sizeof(s2)) == UMX_OK);

  umx_poll_item_t items[2] = { UMX_POLL_ITEM(&sub_st), UMX_POLL_ITEM(&sub_q) };
  size_t ready = 0u;
  C_CHECK(umx_wait_any(&ws, items, 2u, UMX_MS(50), &ready) == UMX_OK);
  C_CHECK(ready == 2u);
  C_CHECK(items[0].ready && items[1].ready);

  c_sample_t out = { 0u, 0 };
  C_CHECK(umx_try_recv(&sub_st, &out, sizeof(out), NULL) == UMX_OK);
  C_CHECK(out.id == 10u && out.reading == -5);
  C_CHECK(umx_try_recv(&sub_q, &out, sizeof(out), NULL) == UMX_OK);
  C_CHECK(out.id == 20u && out.reading == 99);

  /* Queue empty now -> non-blocking wait_any returns TIMEOUT */
  C_CHECK(umx_wait_any(&ws, items, 2u, UMX_NO_WAIT, &ready) == UMX_ERR_TIMEOUT);
  C_CHECK(ready == 0u);

  printf("08_pure_c11_and_wait_any PASS\n");

cleanup:
  (void)umx_waitset_destroy(&ws);
  (void)umx_close_sub(&sub_q);
  (void)umx_close_sub(&sub_st);
  (void)umx_close_pub(&pub_q);
  (void)umx_close_pub(&pub_st);
  return rc;
}
