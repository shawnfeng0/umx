/**
 * @file zero_copy_bytes.cc
 * Demonstrates UMX PayloadKind::kBytes contiguous zero-hole ByteArena:
 *   - In-place Loan(max_cap) encoding with Shrink-on-Send
 *   - 1-writer 2-reader true zero-copy BytesView sharing the exact same address
 */

#include <umx/node.h>
#include <umx/topic.h>

#include <cstdio>
#include <cstring>

struct PointBatch {
  uint32_t frame_id;
  uint32_t count;
  float xyz[16][3];
};

static bool EncodePointBatch(const PointBatch &b, void *dst, size_t cap,
                             uint32_t *out_len) noexcept {
  if (b.count > 16u) return false;
  const uint32_t bytes =
      static_cast<uint32_t>(8u + b.count * 3u * sizeof(float));
  if (cap < bytes) return false;
  auto *p = static_cast<uint8_t *>(dst);
  ::memcpy(p, &b.frame_id, 4u);
  ::memcpy(p + 4u, &b.count, 4u);
  if (b.count > 0u) {
    ::memcpy(p + 8u, b.xyz, b.count * 3u * sizeof(float));
  }
  *out_len = bytes;
  return true;
}

static bool DecodePointBatch(const void *src, size_t len,
                             PointBatch *out) noexcept {
  if (!src || !out || len < 8u) return false;
  const auto *p = static_cast<const uint8_t *>(src);
  ::memcpy(&out->frame_id, p, 4u);
  ::memcpy(&out->count, p + 4u, 4u);
  if (out->count > 16u || len != 8u + out->count * 3u * sizeof(float)) {
    return false;
  }
  if (out->count > 0u) {
    ::memcpy(out->xyz, p + 8u, out->count * 3u * sizeof(float));
  }
  return true;
}

int main() {
  umx::BytesTopicConfig cfg{8192u, UMX_BACKPRESSURE, 64u};

  const umx::BytesTopic kLidar("/lidar/points", cfg, 0x10203040u);
  auto pub = umx::Advertise(kLidar);
  auto sub1 = umx::Subscribe(kLidar);
  auto sub2 = umx::Subscribe(kLidar);
  if (!pub || !sub1 || !sub2) return 1;

  PointBatch batch{};
  batch.frame_id = 7u;
  batch.count = 2u;
  batch.xyz[0][0] = 1.5f;
  batch.xyz[1][2] = 4.25f;

  auto loan = pub.Loan(1024u);
  if (!loan) return 1;
  uint32_t encoded_len = 0u;
  if (!EncodePointBatch(batch, loan.data(), loan.capacity(), &encoded_len)) {
    return 1;
  }
  if (loan.Send(encoded_len) != UMX_OK) {
    return 1;
  }

  umx::BytesView v1, v2;
  if (sub1.TryRecv(&v1) != UMX_OK || sub2.TryRecv(&v2) != UMX_OK) {
    return 1;
  }

  PointBatch decoded{};
  if (!DecodePointBatch(v1.data(), v1.size(), &decoded)) {
    return 1;
  }

  std::printf("Zero-copy shared pointer: %s (size=%u B, frame=%u, pt1.z=%.2f)\n",
              (v1.data() == v2.data()) ? "YES" : "NO", v1.size(),
              decoded.frame_id, static_cast<double>(decoded.xyz[1][2]));
  return 0;
}
