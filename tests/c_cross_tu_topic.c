#include <umx/umx.h>

typedef struct umx_cross_msg {
  uint32_t seq;
  uint32_t magic;
} umx_cross_msg_t;

UMX_DECLARE_TOPIC(cross_tu_state, umx_cross_msg_t);
UMX_DECLARE_TOPIC(cross_tu_queue, umx_cross_msg_t);
UMX_DECLARE_BYTES(cross_tu_bytes);

UMX_DEFINE_TOPIC(cross_tu_state, umx_cross_msg_t, 1, UMX_INIT({77u, 0x1234u}));
UMX_DEFINE_TOPIC(cross_tu_queue, umx_cross_msg_t, 4, UMX_LOSSLESS);
UMX_DEFINE_BYTES(cross_tu_bytes, 64, UMX_OVERWRITE);

int c_cross_tu_publish_queue(uint32_t seq, uint32_t magic) {
  umx_pub_t pub = UMX_PUB_INIT;
  if (umx_open_pub(UMX_ID(cross_tu_queue), &pub) != UMX_OK) return -1;
  umx_cross_msg_t msg = { seq, magic };
  umx_err_t rc = umx_publish(&pub, &msg, (uint32_t)sizeof(msg));
  (void)umx_close_pub(&pub);
  return (int)rc;
}

int c_cross_tu_publish_state(uint32_t seq, uint32_t magic) {
  umx_pub_t pub = UMX_PUB_INIT;
  if (umx_open_pub(UMX_ID(cross_tu_state), &pub) != UMX_OK) return -1;
  umx_cross_msg_t msg = { seq, magic };
  umx_err_t rc = umx_publish(&pub, &msg, (uint32_t)sizeof(msg));
  (void)umx_close_pub(&pub);
  return (int)rc;
}

int c_cross_tu_publish_bytes(const void *data, uint32_t len) {
  umx_pub_t pub = UMX_PUB_INIT;
  if (umx_open_pub(UMX_ID(cross_tu_bytes), &pub) != UMX_OK) return -1;
  umx_err_t rc = umx_publish(&pub, data, len);
  (void)umx_close_pub(&pub);
  return (int)rc;
}
