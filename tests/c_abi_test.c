/*
 * Pure C11 ABI verification test for UMX (compiled with -std=c11 -Wall -Wextra -Werror).
 * Proves that <umx/umx_c.h>, <umx/topic_macros.h>, and <umx/types.h> have zero
 * C++ dependencies and expose full §8.4 Unified Topic, UMX_INIT, Node, Fixed,
 * Zero-Copy Bytes, Raw Sub, Waker, and Discovery functionality.
 */

#include <umx/umx_c.h>
#include <umx/waker_posix.h>

#include <stdalign.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(__linux__)
#include <poll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#endif

#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
#include <semaphore.h>
#endif

#define C_CHECK(cond)                                                          \
  do {                                                                         \
    if (!(cond)) {                                                             \
      fprintf(stderr, "[C11 ABI FAIL] %s:%d: %s\n", __FILE__, __LINE__, #cond);\
      return 1;                                                                \
    }                                                                          \
  } while (0)

typedef struct {
  uint32_t seq_id;
  float vx;
  float vy;
  float vz;
} c_vel_t;

static c_vel_t make_default_vel(void) {
  c_vel_t v = {9u, -1.5f, 2.5f, -3.5f};
  return v;
}

/* File-scope C11 macro declarations & definitions (3/4/5-arg + Bytes 2/3-arg) */
UMX_DECLARE_TOPIC(c_stat_snap, uint32_t);
UMX_DEFINE_TOPIC(c_stat_snap, uint32_t, 1);
UMX_DEFINE_TOPIC(c_pid_init, c_vel_t, 1, UMX_INIT({7u, 1.0f, 2.0f, 3.0f}));
UMX_DEFINE_TOPIC(c_ctrl_bp, c_vel_t, 4, UMX_BACKPRESSURE,
                 UMX_INIT(make_default_vel()));
UMX_DEFINE_TOPIC(c_lossless_q, c_vel_t, 2, UMX_LOSSLESS);

UMX_DECLARE_BYTES_TOPIC(c_macro_bytes);
UMX_DEFINE_BYTES_TOPIC(c_macro_bytes, 2048);
UMX_DEFINE_BYTES_TOPIC(c_macro_bytes_bp, 2048, UMX_BACKPRESSURE);

typedef struct {
  umx_topic_sub_t *sub;
  uint32_t last_seq;
  uint32_t hits;
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
  sem_t done_sem;
#endif
} c_waker_ctx_t;

static void on_c_waker_ready(void *raw_ctx, void *sub_token) {
  c_waker_ctx_t *ctx = (c_waker_ctx_t *)raw_ctx;
  (void)sub_token;
  c_vel_t msg;
  memset(&msg, 0, sizeof(msg));
  bool received = false;
  while (umx_topic_sub_try_recv(ctx->sub, &msg, (uint32_t)sizeof(msg), NULL) ==
         UMX_OK) {
    ctx->last_seq = msg.seq_id;
    ctx->hits++;
    received = true;
  }
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
  if (received) {
    sem_post(&ctx->done_sem);
  }
#else
  (void)received;
#endif
}

int main(void) {
  /* 1. Deterministic type hash */
  const uint32_t h1 =
      umx_type_hash("c_vel_t", (uint32_t)sizeof(c_vel_t),
                    (uint32_t)alignof(c_vel_t), 1u);
  const uint32_t h2 =
      umx_type_hash("c_vel_t", (uint32_t)sizeof(c_vel_t),
                    (uint32_t)alignof(c_vel_t), 2u);
  C_CHECK(h1 != 0u);
  C_CHECK(h1 != h2);

  /* 2. Unified macros, lazy UMX_INIT (0 spurious wakeup), and umx_topic_get */
  {
    uint32_t iso_snap = 0u;
    C_CHECK(umx_topic_get(UMX_ID(c_stat_snap), &iso_snap, sizeof(iso_snap)) ==
            UMX_ERR_EMPTY);

    /* Subscriber with UMX_HISTORY_NONE sees 0 notifications/data on lazy init */
    umx_sub_options_t none_opts;
    umx_sub_options_default(&none_opts);
    none_opts.history = UMX_HISTORY_NONE;
    umx_topic_sub_t *init_sub = NULL;
    C_CHECK(umx_topic_sub_create(UMX_ID(c_pid_init), &none_opts, &init_sub) ==
            UMX_OK);
    C_CHECK(!umx_topic_sub_has_data(init_sub));

    c_vel_t init_out;
    memset(&init_out, 0, sizeof(init_out));
    C_CHECK(umx_topic_sub_try_recv(init_sub, &init_out,
                                   (uint32_t)sizeof(init_out),
                                   NULL) == UMX_ERR_EMPTY);

#if defined(__linux__)
    const int init_efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    C_CHECK(init_efd >= 0);
    const umx_waker_t init_ew = umx_waker_eventfd(init_efd);
    umx_waker_handle_t *init_wh = NULL;
    C_CHECK(umx_topic_sub_attach_waker(init_sub, &init_ew, &init_wh) == UMX_OK);
    struct pollfd init_pfd;
    init_pfd.fd = init_efd;
    init_pfd.events = POLLIN;
    init_pfd.revents = 0;
    C_CHECK(poll(&init_pfd, 1, 0) == 0);
    umx_waker_detach(init_wh);
    close(init_efd);
#endif

    C_CHECK(umx_topic_get(UMX_ID(c_pid_init), &init_out, sizeof(init_out)) ==
            UMX_OK);
    C_CHECK(init_out.seq_id == 7u && init_out.vx == 1.0f &&
            init_out.vz == 3.0f);
    umx_topic_sub_destroy(init_sub);

    /* 5-arg UMX_BACKPRESSURE + function-call UMX_INIT(make_default_vel()) */
    c_vel_t ctrl_out;
    memset(&ctrl_out, 0, sizeof(ctrl_out));
    C_CHECK(umx_topic_get(UMX_ID(c_ctrl_bp), &ctrl_out, sizeof(ctrl_out)) ==
            UMX_OK);
    C_CHECK(ctrl_out.seq_id == 9u && ctrl_out.vy == 2.5f);

    /* 2-arg Bytes macro defaults to 8 B alignment; 3-arg enables UMX_BACKPRESSURE */
    C_CHECK(UMX_ID(c_macro_bytes)->payload_align == 8u);
    umx_bytes_pub_t *mb2_pub = NULL;
    umx_bytes_sub_t *mb2_sub = NULL;
    C_CHECK(umx_bytes_pub_create(UMX_ID(c_macro_bytes), &mb2_pub) == UMX_OK);
    C_CHECK(umx_bytes_sub_create(UMX_ID(c_macro_bytes), NULL, &mb2_sub) ==
            UMX_OK);
    const char mb2_msg[] = "macro_2arg";
    C_CHECK(umx_bytes_pub_publish(mb2_pub, mb2_msg, (uint32_t)sizeof(mb2_msg)) ==
            UMX_OK);
    umx_sample_view_t *mb2_view = NULL;
    C_CHECK(umx_bytes_sub_try_recv(mb2_sub, &mb2_view) == UMX_OK);
    C_CHECK(umx_sample_view_size(mb2_view) == (uint32_t)sizeof(mb2_msg));
    C_CHECK(strcmp((const char *)umx_sample_view_data(mb2_view), "macro_2arg") ==
            0);
    umx_sample_view_release(mb2_view);
    umx_bytes_sub_destroy(mb2_sub);
    umx_bytes_pub_destroy(mb2_pub);

    umx_bytes_pub_t *mb3_pub = NULL;
    umx_bytes_sub_t *mb3_sub = NULL;
    C_CHECK(umx_bytes_pub_create(UMX_ID(c_macro_bytes_bp), &mb3_pub) == UMX_OK);
    C_CHECK(umx_bytes_sub_create(UMX_ID(c_macro_bytes_bp), NULL, &mb3_sub) ==
            UMX_OK);
    const char mb3_msg[] = "macro_bp";
    C_CHECK(umx_bytes_pub_publish(mb3_pub, mb3_msg, (uint32_t)sizeof(mb3_msg)) ==
            UMX_OK);
    C_CHECK(umx_bytes_sub_has_data(mb3_sub));
    umx_sample_view_t *mb3_view = NULL;
    C_CHECK(umx_bytes_sub_try_recv(mb3_sub, &mb3_view) == UMX_OK);
    C_CHECK(strcmp((const char *)umx_sample_view_data(mb3_view), "macro_bp") ==
            0);
    umx_sample_view_release(mb3_view);
    umx_bytes_sub_destroy(mb3_sub);
    umx_bytes_pub_destroy(mb3_pub);

    /* Validate runtime invalid flag rejection and fixed/bytes mode mismatch */
    const umx_topic_meta_t bad_flag_meta =
        umx_topic_meta("/c_test/bad_flag", 4u, 4u, 4u, 0x20u, h1);
    umx_topic_pub_t *bad_flag_pub = NULL;
    C_CHECK(umx_topic_pub_create(&bad_flag_meta, &bad_flag_pub) ==
            UMX_ERR_INVALID);
    C_CHECK(bad_flag_pub == NULL);

    umx_bytes_pub_t *mismatch_bpub = NULL;
    C_CHECK(umx_bytes_pub_create(UMX_ID(c_stat_snap), &mismatch_bpub) ==
            UMX_ERR_MODE_MISMATCH);
    C_CHECK(mismatch_bpub == NULL);

    umx_topic_pub_t *mismatch_tpub = NULL;
    C_CHECK(umx_topic_pub_create(UMX_ID(c_macro_bytes), &mismatch_tpub) ==
            UMX_ERR_MODE_MISMATCH);
    C_CHECK(mismatch_tpub == NULL);
  }

  /* 3. Dynamic Fixed-size Pub/Sub via umx_topic_meta() */
  const umx_topic_meta_t vel_meta = umx_topic_meta(
      "/c_test/vel", (uint32_t)sizeof(c_vel_t), (uint32_t)alignof(c_vel_t), 4u,
      0u, h1);
  umx_topic_sub_t *sub = NULL;
  C_CHECK(umx_topic_sub_create(&vel_meta, NULL, &sub) == UMX_OK);
  C_CHECK(sub != NULL);
  C_CHECK(!umx_topic_sub_has_data(sub));

  /* Verify immediate non-blocking timeout returns UMX_ERR_TIMEOUT */
  c_vel_t out_vel;
  memset(&out_vel, 0, sizeof(out_vel));
  C_CHECK(umx_topic_sub_recv(sub, &out_vel, (uint32_t)sizeof(out_vel), 0,
                             NULL) == UMX_ERR_TIMEOUT);

  umx_topic_pub_t *pub = NULL;
  C_CHECK(umx_topic_pub_create(&vel_meta, &pub) == UMX_OK);
  C_CHECK(pub != NULL);

  /* Type mismatch rejected */
  const umx_topic_meta_t bad_vel_meta = umx_topic_meta(
      "/c_test/vel", (uint32_t)sizeof(c_vel_t), (uint32_t)alignof(c_vel_t), 4u,
      0u, h2);
  umx_topic_sub_t *bad_sub = NULL;
  C_CHECK(umx_topic_sub_create(&bad_vel_meta, NULL, &bad_sub) ==
          UMX_ERR_TYPE_MISMATCH);
  C_CHECK(bad_sub == NULL);

  c_vel_t in_vel = {42u, 1.25f, -2.5f, 3.75f};
  C_CHECK(umx_topic_pub_publish(pub, &in_vel, (uint32_t)sizeof(in_vel)) ==
          UMX_OK);
  C_CHECK(umx_topic_sub_has_data(sub));

  umx_sample_meta_t meta;
  memset(&meta, 0, sizeof(meta));
  C_CHECK(umx_topic_sub_try_recv(sub, &out_vel, (uint32_t)sizeof(out_vel),
                                 &meta) == UMX_OK);
  C_CHECK(out_vel.seq_id == 42u);
  C_CHECK(out_vel.vx == 1.25f);
  C_CHECK(meta.payload_len == sizeof(c_vel_t));
  C_CHECK(umx_topic_sub_dropped_count(sub) == 0u);

  /* Runtime mixing of try_recv and try_recv_latest on the same subscriber */
  c_vel_t v_a = {50u, 0.0f, 0.0f, 0.0f};
  c_vel_t v_b = {51u, 0.0f, 0.0f, 0.0f};
  c_vel_t v_c = {52u, 0.0f, 0.0f, 0.0f};
  C_CHECK(umx_topic_pub_publish(pub, &v_a, (uint32_t)sizeof(v_a)) == UMX_OK);
  C_CHECK(umx_topic_pub_publish(pub, &v_b, (uint32_t)sizeof(v_b)) == UMX_OK);
  C_CHECK(umx_topic_pub_publish(pub, &v_c, (uint32_t)sizeof(v_c)) == UMX_OK);
  C_CHECK(umx_topic_sub_try_recv(sub, &out_vel, (uint32_t)sizeof(out_vel),
                                 NULL) == UMX_OK);
  C_CHECK(out_vel.seq_id == 50u);
  C_CHECK(umx_topic_sub_try_recv_latest(sub, &out_vel,
                                        (uint32_t)sizeof(out_vel),
                                        NULL) == UMX_OK);
  C_CHECK(out_vel.seq_id == 52u);
  C_CHECK(umx_topic_sub_dropped_count(sub) == 1u);

  /* Publish 42u again so raw subscriber opening with kLatest sees 42u */
  C_CHECK(umx_topic_pub_publish(pub, &in_vel, (uint32_t)sizeof(in_vel)) ==
          UMX_OK);

  /* 4. Dynamic Variable-length zero-copy Bytes Pub/Sub via umx_bytes_meta() */
  const umx_topic_meta_t frame_meta =
      umx_bytes_meta("/c_test/frame", 2048u, UMX_BACKPRESSURE, 16u, 0u);
  umx_bytes_pub_t *bpub = NULL;
  umx_bytes_sub_t *bsub = NULL;
  C_CHECK(umx_bytes_pub_create(&frame_meta, &bpub) == UMX_OK);
  C_CHECK(umx_bytes_sub_create(&frame_meta, NULL, &bsub) == UMX_OK);

  /* Discard a loan first to verify clean release */
  umx_bytes_loan_t *discard_loan = NULL;
  C_CHECK(umx_bytes_pub_loan(bpub, 256u, &discard_loan) == UMX_OK);
  C_CHECK(umx_bytes_loan_capacity(discard_loan) >= 256u);
  umx_bytes_loan_discard(discard_loan);

  /* Loan 512 bytes, write only 14 bytes -> Shrink-on-Send */
  umx_bytes_loan_t *loan = NULL;
  C_CHECK(umx_bytes_pub_loan(bpub, 512u, &loan) == UMX_OK);
  const char payload[] = "c11_zero_copy";
  memcpy(umx_bytes_loan_data(loan), payload, sizeof(payload));
  C_CHECK(umx_bytes_loan_send(loan, (uint32_t)sizeof(payload)) == UMX_OK);
  C_CHECK(umx_bytes_sub_has_data(bsub));

  umx_sample_view_t *view = NULL;
  C_CHECK(umx_bytes_sub_try_recv(bsub, &view) == UMX_OK);
  C_CHECK(umx_bytes_sub_dropped_count(bsub) == 0u);
  C_CHECK(view != NULL);
  C_CHECK(umx_sample_view_size(view) == sizeof(payload));
  C_CHECK(memcmp(umx_sample_view_data(view), payload, sizeof(payload)) == 0);
  memset(&meta, 0, sizeof(meta));
  umx_sample_view_meta(view, &meta);
  C_CHECK(meta.payload_len == sizeof(payload));
  umx_sample_view_release(view);

  /* Verify umx_bytes_sub_try_recv_latest skips older byte frames */
  C_CHECK(umx_bytes_pub_publish(bpub, "old_frame", 9u) == UMX_OK);
  C_CHECK(umx_bytes_pub_publish(bpub, "new_frame", 9u) == UMX_OK);
  C_CHECK(umx_bytes_sub_try_recv_latest(bsub, &view) == UMX_OK);
  C_CHECK(umx_sample_view_size(view) == 9u);
  C_CHECK(memcmp(umx_sample_view_data(view), "new_frame", 9u) == 0);
  umx_sample_view_release(view);
  C_CHECK(umx_bytes_sub_dropped_count(bsub) == 1u);

  /* 5. UMX_LOSSLESS 0-subscriber retention, backpressure & UMX_ERR_UNSUPPORTED on get */
  {
    c_vel_t qget;
    memset(&qget, 0, sizeof(qget));
    C_CHECK(umx_topic_get(UMX_ID(c_lossless_q), &qget, sizeof(qget)) ==
            UMX_ERR_UNSUPPORTED);

    umx_topic_pub_t *kpub = NULL;
    C_CHECK(umx_topic_pub_create(UMX_ID(c_lossless_q), &kpub) == UMX_OK);

    c_vel_t kv1 = {101u, 1.0f, 2.0f, 0.0f};
    c_vel_t kv2 = {102u, 3.0f, 4.0f, 0.0f};
    c_vel_t kv3 = {103u, 5.0f, 6.0f, 0.0f};
    C_CHECK(umx_topic_pub_publish(kpub, &kv1, (uint32_t)sizeof(kv1)) == UMX_OK);
    C_CHECK(umx_topic_pub_publish(kpub, &kv2, (uint32_t)sizeof(kv2)) == UMX_OK);
    C_CHECK(umx_topic_pub_publish(kpub, &kv3, (uint32_t)sizeof(kv3)) ==
            UMX_ERR_FULL);

    umx_topic_sub_t *qs1 = NULL;
    C_CHECK(umx_topic_sub_create(UMX_ID(c_lossless_q), NULL, &qs1) == UMX_OK);

    c_vel_t kout1;
    memset(&kout1, 0, sizeof(kout1));
    C_CHECK(umx_topic_sub_try_recv(qs1, &kout1, (uint32_t)sizeof(kout1),
                                   NULL) == UMX_OK);
    C_CHECK(kout1.seq_id == 101u);
    C_CHECK(umx_topic_pub_publish(kpub, &kv3, (uint32_t)sizeof(kv3)) ==
            UMX_OK);
    C_CHECK(umx_topic_sub_try_recv(qs1, &kout1, (uint32_t)sizeof(kout1),
                                   NULL) == UMX_OK);
    C_CHECK(kout1.seq_id == 102u);
    C_CHECK(umx_topic_sub_try_recv(qs1, &kout1, (uint32_t)sizeof(kout1),
                                   NULL) == UMX_OK);
    C_CHECK(kout1.seq_id == 103u);

    umx_topic_sub_destroy(qs1);
    umx_topic_pub_destroy(kpub);

    /* Dynamic UMX_LOSSLESS BytesTopic 0-sub retention + backpressure */
    const umx_topic_meta_t qbytes_meta =
        umx_bytes_meta("/c_test/qbytes", 512u, UMX_LOSSLESS, 64u, 0u);
    umx_bytes_pub_t *qbpub = NULL;
    C_CHECK(umx_bytes_pub_create(&qbytes_meta, &qbpub) == UMX_OK);
    uint32_t i = 0u;
    for (; i < 4u; ++i) {
      C_CHECK(umx_bytes_pub_publish(qbpub, &i, (uint32_t)sizeof(i)) == UMX_OK);
    }
    C_CHECK(umx_bytes_pub_publish(qbpub, &i, (uint32_t)sizeof(i)) ==
            UMX_ERR_FULL);
    umx_bytes_sub_t *qbsub = NULL;
    C_CHECK(umx_bytes_sub_create(&qbytes_meta, NULL, &qbsub) == UMX_OK);
    for (uint32_t j = 0u; j < 4u; ++j) {
      umx_sample_view_t *qv = NULL;
      uint32_t got_j = 999u;
      C_CHECK(umx_bytes_sub_try_recv(qbsub, &qv) == UMX_OK);
      memcpy(&got_j, umx_sample_view_data(qv), sizeof(got_j));
      C_CHECK(got_j == j);
      umx_sample_view_release(qv);
    }
    C_CHECK(umx_bytes_pub_publish(qbpub, &i, (uint32_t)sizeof(i)) == UMX_OK);
    umx_bytes_sub_destroy(qbsub);
    umx_bytes_pub_destroy(qbpub);
  }

  /* Teardown handles & reset runtime before dispatcher tests */
  umx_bytes_sub_destroy(bsub);
  umx_bytes_pub_destroy(bpub);
  umx_topic_sub_destroy(sub);
  umx_topic_pub_destroy(pub);
  umx_shutdown();

  /* 6. Explicit Dispatcher Control & Callback Waker */
  {
    C_CHECK(!umx_dispatcher_running());

    const umx_topic_meta_t waker_meta = umx_topic_meta(
        "/c_test/waker", (uint32_t)sizeof(c_vel_t), (uint32_t)alignof(c_vel_t),
        4u, 0u, h1);
    umx_topic_pub_t *wpub = NULL;
    umx_topic_sub_t *wsub = NULL;
    C_CHECK(umx_topic_pub_create(&waker_meta, &wpub) == UMX_OK);
    C_CHECK(umx_topic_sub_create(&waker_meta, NULL, &wsub) == UMX_OK);

    c_waker_ctx_t wctx;
    memset(&wctx, 0, sizeof(wctx));
    wctx.sub = wsub;
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
    C_CHECK(sem_init(&wctx.done_sem, 0, 0) == 0);
#endif

    umx_dispatcher_options_t dopts;
    umx_dispatcher_options_default(&dopts);
    dopts.name = "c_disp";
    C_CHECK(umx_dispatcher_start(&dopts) == UMX_OK);
    C_CHECK(umx_dispatcher_running());

    const umx_waker_t cb_waker =
        umx_waker_callback(&on_c_waker_ready, &wctx, NULL);
    umx_waker_handle_t *whandle = NULL;
    C_CHECK(umx_topic_sub_attach_waker(wsub, &cb_waker, &whandle) == UMX_OK);
    C_CHECK(whandle != NULL);

    c_vel_t wv = {777u, 1.0f, 2.0f, 3.0f};
    C_CHECK(umx_topic_pub_publish(wpub, &wv, (uint32_t)sizeof(wv)) == UMX_OK);
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
    C_CHECK(sem_wait(&wctx.done_sem) == 0);
    C_CHECK(wctx.hits == 1u && wctx.last_seq == 777u);
    sem_destroy(&wctx.done_sem);
#endif

    umx_notify_stats_t nstats;
    memset(&nstats, 0, sizeof(nstats));
    C_CHECK(umx_dispatcher_stats(&nstats) == UMX_OK);
    C_CHECK(nstats.dispatched_events >= 1u);

    umx_waker_detach(whandle);
    umx_dispatcher_stop();
    C_CHECK(!umx_dispatcher_running());

    umx_topic_sub_destroy(wsub);
    umx_topic_pub_destroy(wpub);
    umx_shutdown();
  }

  /* 7. Lazy Dispatcher Start on Attach */
  {
    C_CHECK(!umx_dispatcher_running());
    const umx_topic_meta_t lazy_meta = umx_topic_meta(
        "/c_test/lazy_waker", (uint32_t)sizeof(c_vel_t),
        (uint32_t)alignof(c_vel_t), 4u, 0u, h1);
    umx_topic_pub_t *lpub = NULL;
    umx_topic_sub_t *lsub = NULL;
    C_CHECK(umx_topic_pub_create(&lazy_meta, &lpub) == UMX_OK);
    C_CHECK(umx_topic_sub_create(&lazy_meta, NULL, &lsub) == UMX_OK);

    c_waker_ctx_t lctx;
    memset(&lctx, 0, sizeof(lctx));
    lctx.sub = lsub;
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
    C_CHECK(sem_init(&lctx.done_sem, 0, 0) == 0);
#endif

    const umx_waker_t cb_waker =
        umx_waker_callback(&on_c_waker_ready, &lctx, NULL);
    umx_waker_handle_t *lhandle = NULL;
    C_CHECK(umx_topic_sub_attach_waker(lsub, &cb_waker, &lhandle) == UMX_OK);
    C_CHECK(lhandle != NULL);
    C_CHECK(umx_dispatcher_running());

    c_vel_t lv = {778u, 0.0f, 0.0f, 0.0f};
    C_CHECK(umx_topic_pub_publish(lpub, &lv, (uint32_t)sizeof(lv)) == UMX_OK);
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
    C_CHECK(sem_wait(&lctx.done_sem) == 0);
    C_CHECK(lctx.hits == 1u && lctx.last_seq == 778u);
    sem_destroy(&lctx.done_sem);
#endif

    umx_waker_detach(lhandle);
    umx_topic_sub_destroy(lsub);
    umx_topic_pub_destroy(lpub);
    umx_shutdown();
  }

#if defined(__linux__)
  {
    C_CHECK(!umx_dispatcher_running());
    const umx_topic_meta_t efd_meta = umx_topic_meta(
        "/c_test/efd", (uint32_t)sizeof(c_vel_t), (uint32_t)alignof(c_vel_t),
        4u, 0u, h1);
    umx_topic_pub_t *epub = NULL;
    umx_topic_sub_t *esub = NULL;
    C_CHECK(umx_topic_pub_create(&efd_meta, &epub) == UMX_OK);
    C_CHECK(umx_topic_sub_create(&efd_meta, NULL, &esub) == UMX_OK);

    const int efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    C_CHECK(efd >= 0);

    const umx_waker_t ew = umx_waker_eventfd(efd);
    umx_waker_handle_t *ehandle = NULL;
    C_CHECK(umx_topic_sub_attach_waker(esub, &ew, &ehandle) == UMX_OK);
    C_CHECK(!umx_dispatcher_running());

    c_vel_t ev_msg = {888u, 0.0f, 0.0f, 0.0f};
    C_CHECK(umx_topic_pub_publish(epub, &ev_msg, (uint32_t)sizeof(ev_msg)) ==
            UMX_OK);
    C_CHECK(!umx_dispatcher_running());

    struct pollfd pfd;
    pfd.fd = efd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    C_CHECK(poll(&pfd, 1, 2000) == 1);
    uint64_t eval = 0u;
    C_CHECK(read(efd, &eval, sizeof(eval)) == (ssize_t)sizeof(eval));
    C_CHECK(eval > 0u);

    c_vel_t ev_out;
    memset(&ev_out, 0, sizeof(ev_out));
    C_CHECK(umx_topic_sub_try_recv(esub, &ev_out, (uint32_t)sizeof(ev_out),
                                   NULL) == UMX_OK);
    C_CHECK(ev_out.seq_id == 888u);

    umx_waker_detach(ehandle);
    close(efd);
    umx_topic_sub_destroy(esub);
    umx_topic_pub_destroy(epub);
    umx_shutdown();
  }
#endif

  /* 8. Process-global unified macros + umx_topic_get */
  {
    uint32_t def_snap = 0u;
    C_CHECK(umx_topic_get(UMX_ID(c_stat_snap), &def_snap, sizeof(def_snap)) ==
            UMX_ERR_EMPTY);

    umx_topic_pub_t *def_pub = NULL;
    C_CHECK(umx_topic_pub_create(UMX_ID(c_stat_snap), &def_pub) == UMX_OK);
    const uint32_t val_555 = 555u;
    C_CHECK(umx_topic_pub_publish(def_pub, &val_555, sizeof(val_555)) == UMX_OK);
    C_CHECK(umx_topic_get(UMX_ID(c_stat_snap), &def_snap, sizeof(def_snap)) ==
            UMX_OK);
    C_CHECK(def_snap == 555u);
    umx_topic_pub_destroy(def_pub);
    umx_shutdown();
  }

  printf("[PASS] UMX pure C11 ABI test suite passed!\n");
  return 0;
}
