#ifndef EXAMPLES_10_SHARED_TOPICS_H
#define EXAMPLES_10_SHARED_TOPICS_H

#include <umx/umx.h>

typedef struct motor_cmd {
  uint32_t seq;
  int32_t  target_rpm;
} motor_cmd_t;

UMX_DECLARE_TOPIC(shared_motor_cmd, motor_cmd_t);
UMX_DECLARE_BYTES(shared_diag_stream);

#ifdef __cplusplus
extern "C" {
#endif

int c_producer_send_batch(uint32_t count);

#ifdef __cplusplus
}
#endif

#endif
