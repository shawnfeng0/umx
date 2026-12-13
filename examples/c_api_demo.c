/*
 * Pure C11 demo showing <umx/umx_c.h> fixed-size, UMX_INIT state + get,
 * and zero-copy bytes pub/sub.
 */

#include <umx/umx_c.h>

#include <stdalign.h>
#include <stdio.h>
#include <string.h>

typedef struct {
  uint32_t tick;
  float temp_c;
} temp_sample_t;

typedef struct {
  float kp;
  float ki;
} pid_gain_t;

UMX_DEFINE_TOPIC(sensor_temp, temp_sample_t, 8u);
UMX_DEFINE_TOPIC(pid_gain, pid_gain_t, 1u, UMX_INIT({1.5f, 0.2f}));
UMX_DEFINE_BYTES_TOPIC(frame_bus, 4096u);

int main(void) {
  umx_node_options_t nopts;
  umx_node_options_default(&nopts);
  nopts.domain = "example_c11";

  umx_node_t *node = NULL;
  if (umx_node_create(&nopts, &node) != UMX_OK) {
    return 1;
  }

  pid_gain_t gain = {0.0f, 0.0f};
  if (umx_topic_get(node, UMX_ID(pid_gain), &gain, sizeof(gain)) != UMX_OK) {
    umx_node_destroy(node);
    return 1;
  }

  umx_topic_pub_t *pub = NULL;
  umx_topic_sub_t *sub = NULL;
  if (umx_topic_pub_create(node, UMX_ID(sensor_temp), &pub) != UMX_OK ||
      umx_topic_sub_create(node, UMX_ID(sensor_temp), NULL, &sub) != UMX_OK) {
    umx_node_destroy(node);
    return 1;
  }

  temp_sample_t s = {1u, 36.5f};
  if (umx_topic_pub_publish(pub, &s, (uint32_t)sizeof(s)) != UMX_OK) {
    return 1;
  }

  temp_sample_t out;
  umx_sample_meta_t meta;
  if (umx_topic_sub_try_recv(sub, &out, (uint32_t)sizeof(out), &meta) !=
      UMX_OK) {
    return 1;
  }

  umx_bytes_pub_t *bpub = NULL;
  umx_bytes_sub_t *bsub = NULL;
  if (umx_bytes_pub_create(node, UMX_ID(frame_bus), &bpub) != UMX_OK ||
      umx_bytes_sub_create(node, UMX_ID(frame_bus), NULL, &bsub) != UMX_OK) {
    return 1;
  }

  umx_bytes_loan_t *loan = NULL;
  if (umx_bytes_pub_loan(bpub, 32u, &loan) != UMX_OK) {
    return 1;
  }
  const char payload[] = "c11-zero-copy";
  memcpy(umx_bytes_loan_data(loan), payload, sizeof(payload));
  if (umx_bytes_loan_send(loan, (uint32_t)sizeof(payload)) != UMX_OK) {
    return 1;
  }

  umx_sample_view_t *view = NULL;
  if (umx_bytes_sub_try_recv(bsub, &view) != UMX_OK) {
    return 1;
  }
  printf("[C11] gain=(%.1f, %.1f) tick=%u temp=%.1f C (len=%u) bytes='%s'\n",
         (double)gain.kp, (double)gain.ki, out.tick, (double)out.temp_c,
         meta.payload_len, (const char *)umx_sample_view_data(view));

  umx_sample_view_release(view);
  umx_bytes_sub_destroy(bsub);
  umx_bytes_pub_destroy(bpub);
  umx_topic_sub_destroy(sub);
  umx_topic_pub_destroy(pub);
  umx_node_destroy(node);
  return 0;
}
