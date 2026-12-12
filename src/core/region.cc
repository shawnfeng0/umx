#include "core/region.h"

#include <string.h>

namespace umx {

namespace {

bool IsAllowedTopicSegmentChar(char c) noexcept {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
         (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' || c == '@';
}

bool IsAllowedDomainChar(char c) noexcept {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
         (c >= '0' && c <= '9') || c == '_' || c == '-';
}

}  // namespace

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

// ============================================================================
// StaticRegion
// ============================================================================

umx_err StaticRegion::Attach(void *buffer, size_t size,
                             size_t required_alignment,
                             bool zero_init) noexcept {
  if (!buffer || size == 0 || required_alignment == 0 ||
      (required_alignment & (required_alignment - 1)) != 0) {
    return UMX_ERR_INVALID;
  }
  if ((reinterpret_cast<uintptr_t>(buffer) & (required_alignment - 1)) != 0) {
    return UMX_ERR_INVALID;
  }
  if (zero_init) {
    ::memset(buffer, 0, size);
  }
  data_ = static_cast<uint8_t *>(buffer);
  size_ = size;
  return UMX_OK;
}

// ============================================================================
// HeapRegion
// ============================================================================

umx_err HeapRegion::Allocate(size_t size, size_t alignment) noexcept {
  if (size == 0 || alignment == 0 || (alignment & (alignment - 1)) != 0) {
    return UMX_ERR_INVALID;
  }
  Close();
  void *mem = pal::AllocAligned(size, alignment);
  if (!mem) {
    return UMX_ERR_NO_MEM;
  }
  ::memset(mem, 0, size);
  data_ = static_cast<uint8_t *>(mem);
  size_ = size;
  return UMX_OK;
}

void HeapRegion::Close() noexcept {
  if (data_) {
    pal::FreeAligned(data_);
    data_ = nullptr;
    size_ = 0;
  }
}

}  // namespace umx
