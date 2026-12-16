#!/usr/bin/env bash
# Verifies compile-time static_assert contracts in include/umx/{umx.h,topic.hpp}.
# Usage: run_compile_fail_tests.sh <CC> <CXX> <UMX_SOURCE_DIR>
set -euo pipefail

CC="${1:-cc}"
CXX="${2:-c++}"
SRC_DIR="${3:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
INC_FLAGS=(-I"${SRC_DIR}/include" -I"${SRC_DIR}/components/umx_poll/include")

PASS_CNT=0
FAIL_CNT=0

expect_compile_ok() {
  local name="$1"
  local lang="$2"
  local code="$3"
  local out=""
  if [[ "${lang}" == "c" ]]; then
    if out="$("${CC}" -x c -std=c11 -Wall -Wextra -Werror "${INC_FLAGS[@]}" -fsyntax-only - <<< "${code}" 2>&1)"; then
      echo "[PASS] positive (${name})"
      PASS_CNT=$((PASS_CNT + 1))
    else
      echo "[FAIL] positive (${name}) unexpectedly failed to compile:"
      echo "${out}"
      FAIL_CNT=$((FAIL_CNT + 1))
    fi
  else
    if out="$("${CXX}" -x c++ -std=c++17 -Wall -Wextra -Werror "${INC_FLAGS[@]}" -fsyntax-only - <<< "${code}" 2>&1)"; then
      echo "[PASS] positive (${name})"
      PASS_CNT=$((PASS_CNT + 1))
    else
      echo "[FAIL] positive (${name}) unexpectedly failed to compile:"
      echo "${out}"
      FAIL_CNT=$((FAIL_CNT + 1))
    fi
  fi
}

expect_compile_fail() {
  local name="$1"
  local lang="$2"
  local pattern="$3"
  local code="$4"
  local out=""
  local rc=0
  if [[ "${lang}" == "c" ]]; then
    out="$("${CC}" -x c -std=c11 "${INC_FLAGS[@]}" -fsyntax-only - <<< "${code}" 2>&1)" || rc=$?
  else
    out="$("${CXX}" -x c++ -std=c++17 "${INC_FLAGS[@]}" -fsyntax-only - <<< "${code}" 2>&1)" || rc=$?
  fi
  if [[ "${rc}" -eq 0 ]]; then
    echo "[FAIL] negative (${name}) unexpectedly compiled!"
    FAIL_CNT=$((FAIL_CNT + 1))
    return
  fi
  if echo "${out}" | grep -Eq "${pattern}"; then
    echo "[PASS] negative (${name})"
    PASS_CNT=$((PASS_CNT + 1))
  else
    echo "[FAIL] negative (${name}) failed with unexpected diagnostic (expected /${pattern}/):"
    echo "${out}"
    FAIL_CNT=$((FAIL_CNT + 1))
  fi
}

# Positive controls (confirm compiler flags & include paths are valid)
expect_compile_ok "c11_valid_topics" "c" '
#include <umx/umx.h>
UMX_DEFINE_TOPIC(ok_st, uint32_t, 1, UMX_INIT(1u));
UMX_DEFINE_TOPIC(ok_q, uint32_t, 4, UMX_LOSSLESS);
UMX_DEFINE_BYTES(ok_b, 16, UMX_COMPETING);
int main(void) { return 0; }
'

expect_compile_ok "cpp17_valid_topics" "cxx" '
#include <umx/topic.hpp>
#include <memory>
#include <string>
UMX_DEFINE_TOPIC(ok_st_cpp, std::string, 1);
UMX_DEFINE_TOPIC(ok_lq_cpp, std::string, 4, UMX_LOSSLESS);
UMX_DEFINE_TOPIC(ok_cq_cpp, std::unique_ptr<int>, 4, UMX_COMPETING);
int main() {
  umx::Topic<int, 1> t1;
  umx::Topic<std::string, 4, umx::Mode::kLossless> t2;
  umx::Topic<std::unique_ptr<int>, 4, umx::Mode::kCompeting> t3;
  umx::BytesTopic<16, umx::Mode::kOverwrite> tb;
  (void)t1; (void)t2; (void)t3; (void)tb;
  return 0;
}
'

# 15 negative compile-fail contracts
expect_compile_fail "cpp_nonpod_overwrite_topic" "cxx" "Non-POD.*Overwrite|OVERWRITE" '
#include <umx/topic.hpp>
#include <string>
int main() { umx::Topic<std::string, 4, umx::Mode::kOverwrite> t; (void)t; }
'

expect_compile_fail "cpp_nonpod_overwrite_macro" "cxx" "Non-POD.*OVERWRITE" '
#include <umx/topic.hpp>
#include <string>
UMX_DEFINE_TOPIC(bad_np_ovw, std::string, 4, UMX_OVERWRITE);
'

expect_compile_fail "cpp_moveonly_lossless_topic" "cxx" "copy-constructible|copyable" '
#include <umx/topic.hpp>
#include <memory>
int main() { umx::Topic<std::unique_ptr<int>, 4, umx::Mode::kLossless> t; (void)t; }
'

expect_compile_fail "cpp_moveonly_state_topic" "cxx" "copy-constructible|copyable" '
#include <umx/topic.hpp>
#include <memory>
int main() { umx::Topic<std::unique_ptr<int>, 1> t; (void)t; }
'

expect_compile_fail "cpp_moveonly_lossless_macro" "cxx" "copy-constructible|copyable" '
#include <umx/topic.hpp>
#include <memory>
UMX_DEFINE_TOPIC(bad_mo_lq, std::unique_ptr<int>, 4, UMX_LOSSLESS);
'

expect_compile_fail "cpp_moveonly_state_macro" "cxx" "copy-constructible|copyable" '
#include <umx/topic.hpp>
#include <memory>
UMX_DEFINE_TOPIC(bad_mo_st, std::unique_ptr<int>, 1);
'

expect_compile_fail "cpp_depth_zero_topic" "cxx" "Depth must be >= 1" '
#include <umx/topic.hpp>
int main() { umx::Topic<int, 0> t; (void)t; }
'

expect_compile_fail "cpp_depth_one_with_queue_mode" "cxx" "State \(Depth == 1\) takes no queue mode" '
#include <umx/topic.hpp>
int main() { umx::Topic<int, 1, umx::Mode::kLossless> t; (void)t; }
'

expect_compile_fail "cpp_bytes_too_small_topic" "cxx" "Bytes capacity must be >= 8" '
#include <umx/topic.hpp>
int main() { umx::BytesTopic<4> t; (void)t; }
'

expect_compile_fail "cpp_bytes_too_small_macro" "cxx" "Bytes capacity must be >= 8" '
#include <umx/topic.hpp>
UMX_DEFINE_BYTES(bad_b4, 4, UMX_LOSSLESS);
'

expect_compile_fail "cpp_init_nonpod_macro" "cxx" "UMX_INIT requires POD" '
#include <umx/topic.hpp>
#include <string>
UMX_DEFINE_TOPIC(bad_init_np, std::string, 1, UMX_INIT("abc"));
'

expect_compile_fail "cpp_init_depth_gt_one" "cxx" "UMX_INIT is only valid for State" '
#include <umx/topic.hpp>
UMX_DEFINE_TOPIC(bad_init_d4, uint32_t, 4, UMX_INIT(1u));
'

expect_compile_fail "cpp_loan_nonpod" "cxx" "Loan requires POD" '
#include <umx/topic.hpp>
#include <string>
int main() {
  umx::Topic<std::string, 4, umx::Mode::kLossless> t;
  auto p = umx::Advertise(t);
  umx::Loan<std::string> l;
  (void)p.Loan(&l);
}
'

expect_compile_fail "cpp_copy_publish_moveonly" "cxx" "copy-constructible" '
#include <umx/topic.hpp>
#include <memory>
int main() {
  umx::Topic<std::unique_ptr<int>, 4, umx::Mode::kCompeting> t;
  auto p = umx::Advertise(t);
  std::unique_ptr<int> ptr;
  (void)p.Publish(ptr);
}
'

expect_compile_fail "c11_depth_one_queue_mode" "c" "Queue depth must be > 1" '
#include <umx/umx.h>
UMX_DEFINE_TOPIC(bad_c_d1q, uint32_t, 1, UMX_LOSSLESS);
'

expect_compile_fail "c11_bytes_too_small" "c" "Bytes capacity must be >= 8" '
#include <umx/umx.h>
UMX_DEFINE_BYTES(bad_c_b4, 4, UMX_LOSSLESS);
'

echo "=== Compile-fail contract summary: ${PASS_CNT} passed, ${FAIL_CNT} failed ==="
test "${FAIL_CNT}" -eq 0
