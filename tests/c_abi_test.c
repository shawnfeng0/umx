/*
 * Pure C11 ABI verification test for UMX (compiled with -std=c11 -Wall -Wextra -Werror).
 * Proves that <umx/umx_c.h> and <umx/types.h> have zero C++ dependencies and expose
 * full Node, Fixed Pub/Sub, Zero-Copy Bytes Pub/Sub, Raw Sub, and Discovery functionality.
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

typedef struct {
  int count;
  bool saw_vel;
  bool saw_frame;
} list_ctx_t;

static bool on_topic(const umx_topic_info_t *info, void *raw_ctx) {
  list_ctx_t *ctx = (list_ctx_t *)raw_ctx;
  ctx->count++;
  if (strcmp(info->topic, "/c_test/vel") == 0) {
    ctx->saw_vel = (info->payload_kind == UMX_PAYLOAD_FIXED &&
                    info->payload_size == sizeof(c_vel_t));
  } else if (strcmp(info->topic, "/c_test/frame") == 0) {
    ctx->saw_frame = (info->payload_kind == UMX_PAYLOAD_BYTES);
  }
  return true;
}

typedef struct {
  umx_sub_t *sub;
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
  while (umx_sub_try_recv(ctx->sub, &msg, (uint32_t)sizeof(msg), NULL) ==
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

  /* 2. Node creation */
  umx_node_options_t nopts;
  umx_node_options_default(&nopts);
  nopts.domain = "c11_abi_test_dom";
  nopts.source_id = 77u;

  umx_node_t *node = NULL;
  C_CHECK(umx_node_create(&nopts, &node) == UMX_OK);
  C_CHECK(node != NULL);
  C_CHECK(strcmp(umx_node_domain(node), "c11_abi_test_dom") == 0);

  /* 3. Fixed-size Pub/Sub with subscriber-first startup */
  umx_topic_config_t tcfg;
  umx_topic_config_default(&tcfg);
  tcfg.type_hash = h1;
  tcfg.payload_size = (uint32_t)sizeof(c_vel_t);
  tcfg.payload_align = (uint32_t)alignof(c_vel_t);
  tcfg.queue_depth = 4u;
  tcfg.scope = UMX_SCOPE_PROCESS;
  tcfg.enable_meta = true;

  umx_sub_t *sub = NULL;
  C_CHECK(umx_sub_create(node, "/c_test/vel", &tcfg, NULL, &sub) == UMX_OK);
  C_CHECK(sub != NULL);
  C_CHECK(!umx_sub_has_data(sub));

  /* Verify immediate non-blocking timeout returns UMX_ERR_TIMEOUT */
  c_vel_t out_vel;
  memset(&out_vel, 0, sizeof(out_vel));
  C_CHECK(umx_sub_recv(sub, &out_vel, (uint32_t)sizeof(out_vel), 0, NULL) ==
          UMX_ERR_TIMEOUT);

  umx_pub_t *pub = NULL;
  C_CHECK(umx_pub_create(node, "/c_test/vel", &tcfg, &pub) == UMX_OK);
  C_CHECK(pub != NULL);
  C_CHECK(umx_pub_subscriber_count(pub) == 1u);

  /* Type mismatch rejected */
  umx_topic_config_t bad_cfg = tcfg;
  bad_cfg.type_hash = h2;
  umx_sub_t *bad_sub = NULL;
  C_CHECK(umx_sub_create(node, "/c_test/vel", &bad_cfg, NULL, &bad_sub) ==
          UMX_ERR_TYPE_MISMATCH);
  C_CHECK(bad_sub == NULL);

  c_vel_t in_vel = {42u, 1.25f, -2.5f, 3.75f};
  C_CHECK(umx_pub_publish(pub, &in_vel, (uint32_t)sizeof(in_vel), 9001ULL,
                          UMX_FLAG_KEYFRAME) == UMX_OK);
  C_CHECK(umx_sub_has_data(sub));

  umx_sample_meta_t meta;
  memset(&meta, 0, sizeof(meta));
  C_CHECK(umx_sub_try_recv(sub, &out_vel, (uint32_t)sizeof(out_vel), &meta) ==
          UMX_OK);
  C_CHECK(out_vel.seq_id == 42u);
  C_CHECK(out_vel.vx == 1.25f);
  C_CHECK(meta.stamp_ns == 9001ULL);
  C_CHECK(meta.source_id == 77u);
  C_CHECK(meta.flags == UMX_FLAG_KEYFRAME);
  C_CHECK(meta.payload_len == sizeof(c_vel_t));
  C_CHECK(umx_sub_dropped_count(sub) == 0u);
  C_CHECK(umx_sub_expired_count(sub) == 0u);

  /* Runtime mixing of try_recv and try_recv_latest on the same subscriber */
  c_vel_t v_a = {50u, 0, 0, 0};
  c_vel_t v_b = {51u, 0, 0, 0};
  c_vel_t v_c = {52u, 0, 0, 0};
  C_CHECK(umx_pub_publish(pub, &v_a, sizeof(v_a), 0u, 0u) == UMX_OK);
  C_CHECK(umx_pub_publish(pub, &v_b, sizeof(v_b), 0u, 0u) == UMX_OK);
  C_CHECK(umx_pub_publish(pub, &v_c, sizeof(v_c), 0u, 0u) == UMX_OK);
  C_CHECK(umx_sub_try_recv(sub, &out_vel, sizeof(out_vel), NULL) == UMX_OK);
  C_CHECK(out_vel.seq_id == 50u);
  C_CHECK(umx_sub_try_recv_latest(sub, &out_vel, sizeof(out_vel), NULL) ==
          UMX_OK);
  C_CHECK(out_vel.seq_id == 52u);
  C_CHECK(umx_sub_dropped_count(sub) == 1u);

  /* Lifespan (max_age_ns) check via C11 ABI: 1 ns max_age expires old sample */
  umx_sub_set_max_age_ns(sub, 1ULL);
  C_CHECK(umx_pub_publish(pub, &in_vel, (uint32_t)sizeof(in_vel), 9002ULL,
                          UMX_FLAG_NONE) == UMX_OK);
  for (volatile int spin = 0; spin < 20000; ++spin) {
  }
  C_CHECK(umx_sub_try_recv(sub, &out_vel, (uint32_t)sizeof(out_vel), NULL) ==
          UMX_ERR_EMPTY);
  C_CHECK(umx_sub_expired_count(sub) == 1u);
  umx_sub_set_max_age_ns(sub, 0ULL);
  /* Publish 42u again so raw subscriber opening with kLatest sees 42u */
  C_CHECK(umx_pub_publish(pub, &in_vel, (uint32_t)sizeof(in_vel), 9003ULL,
                          UMX_FLAG_NONE) == UMX_OK);

  /* 4. Variable-length zero-copy Bytes Pub/Sub with Loan + Shrink-on-Send */
  umx_bytes_config_t bcfg;
  umx_bytes_config_default(&bcfg);
  bcfg.arena_bytes = 2048u;
  bcfg.payload_align = 16u;
  bcfg.mode = UMX_TOPIC_STREAM;
  bcfg.scope = UMX_SCOPE_PROCESS;
  bcfg.enable_meta = true;

  umx_bytes_pub_t *bpub = NULL;
  umx_bytes_sub_t *bsub = NULL;
  C_CHECK(umx_bytes_pub_create(node, "/c_test/frame", &bcfg, &bpub) == UMX_OK);
  C_CHECK(umx_bytes_sub_create(node, "/c_test/frame", &bcfg, NULL, &bsub) ==
          UMX_OK);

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
  C_CHECK(umx_bytes_loan_send(loan, (uint32_t)sizeof(payload), 7777ULL,
                              UMX_FLAG_REMOTE) == UMX_OK);
  C_CHECK(umx_bytes_sub_has_data(bsub));

  umx_sample_view_t *view = NULL;
  C_CHECK(umx_bytes_sub_try_recv(bsub, &view) == UMX_OK);
  C_CHECK(umx_bytes_sub_dropped_count(bsub) == 0u);
  C_CHECK(view != NULL);
  C_CHECK(umx_sample_view_size(view) == sizeof(payload));
  C_CHECK(memcmp(umx_sample_view_data(view), payload, sizeof(payload)) == 0);
  memset(&meta, 0, sizeof(meta));
  umx_sample_view_meta(view, &meta);
  C_CHECK(meta.stamp_ns == 7777ULL);
  C_CHECK(meta.flags == UMX_FLAG_REMOTE);
  umx_sample_view_release(view);

  /* Verify umx_bytes_sub_try_recv_latest skips older byte frames */
  C_CHECK(umx_bytes_pub_publish(bpub, "old_frame", 9u, 0u, 0u) == UMX_OK);
  C_CHECK(umx_bytes_pub_publish(bpub, "new_frame", 9u, 0u, 0u) == UMX_OK);
  C_CHECK(umx_bytes_sub_try_recv_latest(bsub, &view) == UMX_OK);
  C_CHECK(umx_sample_view_size(view) == 9u);
  C_CHECK(memcmp(umx_sample_view_data(view), "new_frame", 9u) == 0);
  umx_sample_view_release(view);
  C_CHECK(umx_bytes_sub_dropped_count(bsub) == 1u);

  /* 5. Type-erased Raw Subscriber auto-detects both channels */
  umx_raw_sub_t *rsub_vel = NULL;
  C_CHECK(umx_raw_sub_open(node, "/c_test/vel", NULL, &rsub_vel) == UMX_OK);
  umx_topic_info_t info;
  umx_raw_sub_info(rsub_vel, &info);
  C_CHECK(strcmp(info.topic, "/c_test/vel") == 0);
  C_CHECK(info.payload_kind == UMX_PAYLOAD_FIXED);
  C_CHECK(info.type_hash == h1);

  /* Buffer too small -> UMX_ERR_NO_MEM + payload_len populated */
  uint8_t small_buf[4];
  C_CHECK(umx_raw_sub_try_recv(rsub_vel, small_buf, (uint32_t)sizeof(small_buf),
                               &meta) == UMX_ERR_NO_MEM);
  C_CHECK(meta.payload_len == sizeof(c_vel_t));

  c_vel_t raw_vel;
  memset(&raw_vel, 0, sizeof(raw_vel));
  C_CHECK(umx_raw_sub_try_recv(rsub_vel, &raw_vel, (uint32_t)sizeof(raw_vel),
                               &meta) == UMX_OK);
  C_CHECK(raw_vel.seq_id == 42u);

  /* 6. Topic Discovery via umx_node_list_topics */
  list_ctx_t lctx = {0, false, false};
  C_CHECK(umx_node_list_topics(node, "/c_test", &on_topic, &lctx) == UMX_OK);
  C_CHECK(lctx.count == 2);
  C_CHECK(lctx.saw_vel);
  C_CHECK(lctx.saw_frame);

  /* 7. UMX_TOPIC_QUEUE 0-subscriber retention, backpressure & consumer groups */
  umx_topic_config_t qcfg;
  umx_topic_config_default(&qcfg);
  qcfg.type_hash = h1;
  qcfg.payload_size = sizeof(c_vel_t);
  qcfg.payload_align = 4u;
  qcfg.queue_depth = 2u;
  qcfg.mode = UMX_TOPIC_QUEUE;
  qcfg.scope = UMX_SCOPE_PROCESS;

  umx_pub_t *kpub = NULL;
  C_CHECK(umx_pub_create(node, "/c_test/queue", &qcfg, &kpub) == UMX_OK);

  c_vel_t kv1 = {101u, 1.0f, 2.0f, 0.0f};
  c_vel_t kv2 = {102u, 3.0f, 4.0f, 0.0f};
  c_vel_t kv3 = {103u, 5.0f, 6.0f, 0.0f};
  C_CHECK(umx_pub_publish(kpub, &kv1, sizeof(kv1), 0u, 0u) == UMX_OK);
  C_CHECK(umx_pub_publish(kpub, &kv2, sizeof(kv2), 0u, 0u) == UMX_OK);
  C_CHECK(umx_pub_publish(kpub, &kv3, sizeof(kv3), 0u, 0u) == UMX_ERR_FULL);

  umx_sub_options_t gopts;
  umx_sub_options_default(&gopts);
  gopts.group_id = 55u;

  umx_sub_t *gw1 = NULL;
  umx_sub_t *gw2 = NULL;
  C_CHECK(umx_sub_create(node, "/c_test/queue", &qcfg, &gopts, &gw1) == UMX_OK);
  C_CHECK(umx_sub_create(node, "/c_test/queue", &qcfg, &gopts, &gw2) == UMX_OK);
  C_CHECK(umx_sub_has_backpressure(gw1));
  C_CHECK(umx_sub_has_backpressure(gw2));

  c_vel_t kout1, kout2;
  memset(&kout1, 0, sizeof(kout1));
  memset(&kout2, 0, sizeof(kout2));
  C_CHECK(umx_sub_try_recv(gw1, &kout1, sizeof(kout1), NULL) == UMX_OK);
  C_CHECK(umx_sub_try_recv(gw2, &kout2, sizeof(kout2), NULL) == UMX_OK);
  C_CHECK(kout1.seq_id == 101u && kout2.seq_id == 102u);
  C_CHECK(umx_pub_publish(kpub, &kv3, sizeof(kv3), 0u, 0u) == UMX_OK);

  umx_sub_destroy(gw2);
  umx_sub_destroy(gw1);
  umx_pub_destroy(kpub);

  /* 8. DefaultNode, Dispatcher Control, Callback Waker & Eventfd Direct Waker */
  {
    umx_topic_config_t wcfg;
    umx_topic_config_default(&wcfg);
    wcfg.type_hash = h1;
    wcfg.payload_size = sizeof(c_vel_t);
    wcfg.payload_align = 4u;
    wcfg.queue_depth = 4u;
    wcfg.mode = UMX_TOPIC_BROADCAST;
    wcfg.scope = UMX_SCOPE_PROCESS;

    umx_node_t *def_node = umx_node_default();
    C_CHECK(def_node != NULL);
    C_CHECK(def_node == umx_node_default());
    C_CHECK(strcmp(umx_node_domain(def_node), "default") == 0);

    umx_node_options_t w_nopts;
    umx_node_options_default(&w_nopts);
    w_nopts.domain = "c_test_waker_dom";
    w_nopts.dispatcher_mode = UMX_DISPATCHER_EXPLICIT_ONLY;
    umx_node_t *w_node = NULL;
    C_CHECK(umx_node_create(&w_nopts, &w_node) == UMX_OK);
    C_CHECK(!umx_node_dispatcher_running(w_node));

    umx_pub_t *wpub = NULL;
    umx_sub_t *wsub = NULL;
    C_CHECK(umx_pub_create(w_node, "/c_test/waker", &wcfg, &wpub) == UMX_OK);
    C_CHECK(umx_sub_create(w_node, "/c_test/waker", &wcfg, NULL, &wsub) == UMX_OK);

    c_waker_ctx_t wctx;
    memset(&wctx, 0, sizeof(wctx));
    wctx.sub = wsub;
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
    C_CHECK(sem_init(&wctx.done_sem, 0, 0) == 0);
#endif

    const umx_waker_t cb_waker =
        umx_waker_callback(&on_c_waker_ready, &wctx, NULL);
    umx_waker_handle_t *whandle = NULL;
    C_CHECK(umx_sub_attach_waker(wsub, &cb_waker, &whandle) == UMX_ERR_STATE);
    C_CHECK(whandle == NULL);

    umx_dispatcher_options_t dopts;
    umx_dispatcher_options_default(&dopts);
    dopts.name = "c_disp";
    C_CHECK(umx_node_start_dispatcher(w_node, &dopts) == UMX_OK);
    C_CHECK(umx_node_dispatcher_running(w_node));

    C_CHECK(umx_sub_attach_waker(wsub, &cb_waker, &whandle) == UMX_OK);
    C_CHECK(whandle != NULL);

    c_vel_t wv = {777u, 1.0f, 2.0f, 3.0f};
    C_CHECK(umx_pub_publish(wpub, &wv, sizeof(wv), 0u, 0u) == UMX_OK);
#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
    C_CHECK(sem_wait(&wctx.done_sem) == 0);
    C_CHECK(wctx.hits == 1u && wctx.last_seq == 777u);
    sem_destroy(&wctx.done_sem);
#endif

    umx_notify_stats_t nstats;
    memset(&nstats, 0, sizeof(nstats));
    C_CHECK(umx_node_dispatcher_stats(w_node, &nstats) == UMX_OK);
    C_CHECK(nstats.dispatched_events >= 1u);

    umx_waker_detach(whandle);
    umx_node_stop_dispatcher(w_node);
    C_CHECK(!umx_node_dispatcher_running(w_node));

    umx_sub_destroy(wsub);
    umx_pub_destroy(wpub);
    umx_node_destroy(w_node);
  }

#if defined(__linux__)
  {
    umx_topic_config_t ecfg;
    umx_topic_config_default(&ecfg);
    ecfg.type_hash = h1;
    ecfg.payload_size = sizeof(c_vel_t);
    ecfg.payload_align = 4u;
    ecfg.queue_depth = 4u;
    ecfg.mode = UMX_TOPIC_BROADCAST;
    ecfg.scope = UMX_SCOPE_PROCESS;

    umx_node_options_t e_nopts;
    umx_node_options_default(&e_nopts);
    e_nopts.domain = "c_test_eventfd_dom";
    e_nopts.dispatcher_mode = UMX_DISPATCHER_EXPLICIT_ONLY;
    umx_node_t *e_node = NULL;
    C_CHECK(umx_node_create(&e_nopts, &e_node) == UMX_OK);

    umx_pub_t *epub = NULL;
    umx_sub_t *esub = NULL;
    C_CHECK(umx_pub_create(e_node, "/c_test/efd", &ecfg, &epub) == UMX_OK);
    C_CHECK(umx_sub_create(e_node, "/c_test/efd", &ecfg, NULL, &esub) == UMX_OK);

    const int efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    C_CHECK(efd >= 0);

    const umx_waker_t ew = umx_waker_eventfd(efd);
    umx_waker_handle_t *ehandle = NULL;
    C_CHECK(umx_sub_attach_waker(esub, &ew, &ehandle) == UMX_OK);
    C_CHECK(!umx_node_dispatcher_running(e_node));

    c_vel_t ev_msg = {888u, 0.0f, 0.0f, 0.0f};
    C_CHECK(umx_pub_publish(epub, &ev_msg, sizeof(ev_msg), 0u, 0u) == UMX_OK);
    C_CHECK(!umx_node_dispatcher_running(e_node));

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
    C_CHECK(umx_sub_try_recv(esub, &ev_out, sizeof(ev_out), NULL) == UMX_OK);
    C_CHECK(ev_out.seq_id == 888u);

    umx_waker_detach(ehandle);
    close(efd);
    umx_sub_destroy(esub);
    umx_pub_destroy(epub);
    umx_node_destroy(e_node);
  }
#endif

  /* Teardown */
  umx_raw_sub_destroy(rsub_vel);
  umx_bytes_sub_destroy(bsub);
  umx_bytes_pub_destroy(bpub);
  umx_sub_destroy(sub);
  umx_pub_destroy(pub);
  umx_node_destroy(node);

  printf("[PASS] UMX pure C11 ABI test suite passed!\n");
  return 0;
}
