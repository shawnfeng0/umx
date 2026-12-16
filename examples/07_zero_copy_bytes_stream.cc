#include <umx/topic.hpp>

#include <cstdio>
#include <cstdint>
#include <cstring>

UMX_DEFINE_BYTES(ex_video_stream, 200, UMX_LOSSLESS);

#define EX_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "[07_zero_copy_bytes_stream] FAIL %d: %s\n", __LINE__, #cond); \
      return 1;                                                                 \
    }                                                                           \
  } while (0)

int main() {
  auto pub = umx::Advertise(UMX_ID(ex_video_stream));
  auto sub = umx::Subscribe(UMX_ID(ex_video_stream), umx::Start::kOldest);

  /* 1. Reserve max 64 B, write 14 B, and shrink on Send */
  umx::BytesLoan l1;
  EX_CHECK(pub.Loan(64u, &l1) == umx::Err::kOk);
  EX_CHECK(l1.capacity() >= 64u);
  const char *msg1 = "NAL_KEYFRAME_1";
  std::memcpy(l1.data(), msg1, 14u);
  EX_CHECK(l1.Send(14u) == umx::Err::kOk);

  /* 2. Loan and Cancel (aborted packet must not stall queue HOL) */
  {
    umx::BytesLoan l_abort;
    EX_CHECK(pub.Loan(32u, &l_abort) == umx::Err::kOk);
    /* RAII destructor or explicit Cancel writes SKIP cleanly */
    l_abort.Cancel();
  }

  /* 3. Chain two loans to test shrink-with-SKIP when write_pos has moved ahead */
  umx::BytesLoan l2, l3;
  EX_CHECK(pub.Loan(48u, &l2) == umx::Err::kOk);
  EX_CHECK(pub.Loan(24u, &l3) == umx::Err::kOk);
  std::memcpy(l2.data(), "DELTA", 5u);
  std::memcpy(l3.data(), "END", 3u);
  EX_CHECK(l2.Send(5u) == umx::Err::kOk);
  EX_CHECK(l3.Send(3u) == umx::Err::kOk);

  /* 4. Zero-copy BytesView consumer */
  umx::BytesView v1;
  EX_CHECK(sub.TryRecvView(&v1) == umx::Err::kOk);
  EX_CHECK(v1.size() == 14u && std::memcmp(v1.data(), "NAL_KEYFRAME_1", 14u) == 0);
  v1.Release();

  umx::BytesView v2;
  EX_CHECK(sub.TryRecvView(&v2) == umx::Err::kOk);
  EX_CHECK(v2.size() == 5u && std::memcmp(v2.data(), "DELTA", 5u) == 0);
  v2.Release();

  umx::BytesView v3;
  EX_CHECK(sub.TryRecvView(&v3) == umx::Err::kOk);
  EX_CHECK(v3.size() == 3u && std::memcmp(v3.data(), "END", 3u) == 0);
  v3.Release();

  EX_CHECK(!sub.HasData());
  std::printf("07_zero_copy_bytes_stream PASS\n");
  return 0;
}
