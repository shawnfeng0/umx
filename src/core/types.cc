#include <umx/types.h>

#include <atomic>

namespace {

struct LogState {
  std::atomic<umx_log_fn> fn{nullptr};
  std::atomic<void *> ctx{nullptr};
};

LogState g_log_state;

bool IsAllowedTopicSegmentChar(char c) noexcept {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
         (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' || c == '@';
}

bool IsAllowedDomainChar(char c) noexcept {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
         (c >= '0' && c <= '9') || c == '_' || c == '-';
}

}  // namespace

extern "C" const char *umx_strerror(umx_err err) {
  switch (err) {
    case UMX_OK:
      return "OK";
    case UMX_ERR_EMPTY:
      return "No sample available";
    case UMX_ERR_FULL:
      return "Channel or queue full under backpressure";
    case UMX_ERR_TIMEOUT:
      return "Operation timed out";
    case UMX_ERR_BUSY:
      return "Resource busy";
    case UMX_ERR_CANCELED:
      return "Operation canceled";
    case UMX_ERR_INVALID:
      return "Invalid argument";
    case UMX_ERR_NO_MEM:
      return "Out of memory or buffer space";
    case UMX_ERR_NOT_FOUND:
      return "Resource not found";
    case UMX_ERR_EXIST:
      return "Incompatible resource already exists";
    case UMX_ERR_PERMISSION:
      return "Permission denied";
    case UMX_ERR_TYPE_MISMATCH:
      return "Topic payload type or size mismatch";
    case UMX_ERR_MODE_MISMATCH:
      return "Incompatible topic mode or backpressure requirement";
    case UMX_ERR_VERSION_MISMATCH:
      return "Incompatible UMX protocol version";
    case UMX_ERR_CORRUPTED:
      return "Corrupted payload or header state detected";
    case UMX_ERR_UNSUPPORTED:
      return "Operation unsupported for this topic";
    case UMX_ERR_IO:
      return "Underlying transport or I/O error";
    case UMX_ERR_STATE:
      return "Invalid lifecycle state";
    default:
      return "Unknown UMX error";
  }
}

extern "C" void umx_set_log_hook(umx_log_fn fn, void *user_ctx) {
  g_log_state.ctx.store(user_ctx, std::memory_order_relaxed);
  g_log_state.fn.store(fn, std::memory_order_release);
}

namespace umx {

bool ValidateTopicName(const char *topic) noexcept {
  if (!topic || topic[0] != '/') {
    return false;
  }
  size_t len = 0;
  size_t seg_len = 0;
  size_t seg_dots = 0;

  for (size_t i = 1; topic[i] != '\0'; ++i) {
    ++len;
    if (len >= kMaxTopicLength) {
      return false;
    }
    const char c = topic[i];
    if (c == '/') {
      // Reject empty segment ("//") and "." or ".." segments.
      if (seg_len == 0 || (seg_dots == seg_len && seg_len <= 2)) {
        return false;
      }
      seg_len = 0;
      seg_dots = 0;
      continue;
    }
    if (!IsAllowedTopicSegmentChar(c)) {
      return false;
    }
    ++seg_len;
    if (c == '.') {
      ++seg_dots;
    }
  }

  // Must have at least 1 non-empty trailing segment and not end with "." or "..".
  if (seg_len == 0 || (seg_dots == seg_len && seg_len <= 2)) {
    return false;
  }
  return true;
}

bool ValidateDomainName(const char *domain) noexcept {
  if (!domain || domain[0] == '\0') {
    return false;
  }
  size_t len = 0;
  for (size_t i = 0; domain[i] != '\0'; ++i) {
    if (!IsAllowedDomainChar(domain[i])) {
      return false;
    }
    ++len;
    if (len > kMaxDomainLength) {
      return false;
    }
  }
  return true;
}

namespace detail {

void Log(umx_log_level_t level, const char *msg) noexcept {
  const umx_log_fn fn = g_log_state.fn.load(std::memory_order_acquire);
  if (fn && msg) {
    fn(level, msg, g_log_state.ctx.load(std::memory_order_relaxed));
  }
}

}  // namespace detail
}  // namespace umx
