/**
 * @file types.h
 * Core error codes, de-DDS-ified channel/subscriber enums, metadata structs,
 * wire-POD helpers, and diagnostic log hook for UMX.
 *
 * Compatible with both C11 and C++17 (-fno-exceptions -fno-rtti).
 */

#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
#include <type_traits>
extern "C" {
#endif

enum {
  UMX_MAX_TOPIC_LENGTH = 120,
  UMX_MAX_DOMAIN_LENGTH = 48,
};

// ============================================================================
// Error Model (Negative codes; 0 is success)
// ============================================================================

typedef enum {
  UMX_OK = 0,

  // Recoverable runtime states (-1 .. -9)
  UMX_ERR_EMPTY = -1,    /**< No new sample available */
  UMX_ERR_FULL = -2,     /**< Ring/queue full under backpressure */
  UMX_ERR_TIMEOUT = -3,  /**< Operation timed out */
  UMX_ERR_BUSY = -4,     /**< Resource temporarily busy / overloaded */
  UMX_ERR_CANCELED = -5, /**< Wait interrupted or canceled */

  // Hard contract / argument / system errors (-10 .. -29)
  UMX_ERR_INVALID = -10,          /**< Invalid argument or path */
  UMX_ERR_NO_MEM = -11,           /**< Out of memory or buffer space */
  UMX_ERR_NOT_FOUND = -12,        /**< Topic/resource does not exist */
  UMX_ERR_EXIST = -13,            /**< Incompatible resource already exists */
  UMX_ERR_PERMISSION = -14,       /**< Permission denied */
  UMX_ERR_TYPE_MISMATCH = -15,    /**< Payload size/alignment/type_hash mismatch */
  UMX_ERR_MODE_MISMATCH = -16,    /**< Incompatible topic mode or backpressure requirement */
  UMX_ERR_VERSION_MISMATCH = -17, /**< Incompatible protocol version */
  UMX_ERR_CORRUPTED = -18,        /**< Payload/header bounds check failed */
  UMX_ERR_UNSUPPORTED = -19,      /**< Operation unsupported for this payload/mode */
  UMX_ERR_IO = -20,               /**< Underlying transport or I/O failure */
  UMX_ERR_STATE = -21,            /**< Invalid lifecycle state */
} umx_err;

/// Convert a umx_err code to a static human-readable string (never NULL).
const char *umx_strerror(umx_err err);

// ============================================================================
// Topic Mode, Subscriber Overflow & History Enumerations (1-byte ABI width)
// ============================================================================

typedef enum {
  UMX_SCOPE_PROCESS = 0,    /**< Local intra-process / RTOS only (default) */
  UMX_SCOPE_EXPORTABLE = 1, /**< Eligible for export across physical links (umx_link) */
} umx_scope_t;

typedef enum {
  UMX_TOPIC_BROADCAST = 0, /**< Lock-free 0-spin overwrite broadcast ring (SlotPubSubRingCore) */
  UMX_TOPIC_STREAM = 1,    /**< Multi-cursor stream (mixed overwrite/backpressure, groups, zero-copy pin) */
  UMX_TOPIC_QUEUE = 2,     /**< Strict lossless bounded queue (0-subscriber retention + backpressure) */
} umx_topic_mode_t;

typedef enum {
  UMX_OVERFLOW_OVERWRITE = 0,    /**< Allow overwriting unread samples when slow; never backpressures */
  UMX_OVERFLOW_BACKPRESSURE = 1, /**< Protect unread cursor; publisher gets UMX_ERR_FULL when full */
} umx_overflow_mode_t;

typedef enum {
  UMX_HISTORY_DEFAULT = 0, /**< Inherit topic default (kLatest for Broadcast/Stream, kAll for Queue) */
  UMX_HISTORY_NONE = 1,    /**< 0 historical samples; receive only newly published samples */
  UMX_HISTORY_LATEST = 2,  /**< Latest 1 committed sample (if any) */
  UMX_HISTORY_ALL = 3,     /**< All historical samples currently retained in ring */
} umx_history_t;

typedef enum {
  UMX_PAYLOAD_FIXED = 0, /**< Fixed-size typed POD topic (Topic<T>) */
  UMX_PAYLOAD_BYTES = 1, /**< Variable-length / zero-copy bytes topic (BytesTopic) */
} umx_payload_kind_t;

typedef enum {
  UMX_ENCODING_RAW_POD = 0,     /**< Native trivially-copyable struct */
  UMX_ENCODING_RAW_BYTES = 1,   /**< Opaque byte buffer / media frame */
  UMX_ENCODING_FLATBUFFERS = 2, /**< FlatBuffers zero-copy payload */
  UMX_ENCODING_PROTOBUF = 3,    /**< Protobuf / Nanopb encoded payload */
  UMX_ENCODING_UMX_POD = 4,     /**< Built-in lightweight binary/TLV codec */
} umx_encoding_t;

enum {
  UMX_FLAG_NONE = 0u,
  UMX_FLAG_KEYFRAME = (1u << 0),   /**< Keyframe / IDR frame for media streams */
  UMX_FLAG_EOS = (1u << 1),        /**< End-of-stream marker */
  UMX_FLAG_REMOTE = (1u << 2),     /**< Injected by cross-link bridge (anti-echo) */
  UMX_FLAG_BIG_ENDIAN = (1u << 3), /**< Payload uses big-endian byte order */
};

// ============================================================================
// Pluggable Silent-by-Default Diagnostic Log Hook (Zero printf in library)
// ============================================================================

typedef enum {
  UMX_LOG_ERROR = 0,
  UMX_LOG_WARN = 1,
  UMX_LOG_INFO = 2,
  UMX_LOG_DEBUG = 3,
} umx_log_level_t;

typedef void (*umx_log_fn)(umx_log_level_t level, const char *msg, void *user_ctx);

/// Install an optional diagnostic log callback (pass NULL to silence).
void umx_set_log_hook(umx_log_fn fn, void *user_ctx);

#ifdef __cplusplus
}  // extern "C"

namespace umx {

constexpr size_t kMaxTopicLength = UMX_MAX_TOPIC_LENGTH;
constexpr size_t kMaxDomainLength = UMX_MAX_DOMAIN_LENGTH;

/// Validate a canonical UMX topic name:
///   - Must start with '/' and not end with '/'
///   - Length in [2, kMaxTopicLength]
///   - Allowed chars: [A-Za-z0-9_./@-] (no '~', spaces, or control chars)
///   - No empty segments ("//") or dot segments ("/." or "/..")
bool ValidateTopicName(const char *topic) noexcept;

/// Validate a domain identifier ([A-Za-z0-9_-], length in [1, kMaxDomainLength]).
bool ValidateDomainName(const char *domain) noexcept;

enum class Scope : uint8_t {
  kProcess = UMX_SCOPE_PROCESS,
  kExportable = UMX_SCOPE_EXPORTABLE,
};

enum class TopicMode : uint8_t {
  kBroadcast = UMX_TOPIC_BROADCAST,
  kStream = UMX_TOPIC_STREAM,
  kQueue = UMX_TOPIC_QUEUE,
};

enum class OverflowMode : uint8_t {
  kOverwrite = UMX_OVERFLOW_OVERWRITE,
  kBackpressure = UMX_OVERFLOW_BACKPRESSURE,
};

enum class History : uint8_t {
  kDefault = UMX_HISTORY_DEFAULT,
  kNone = UMX_HISTORY_NONE,
  kLatest = UMX_HISTORY_LATEST,
  kAll = UMX_HISTORY_ALL,
};

enum class PayloadKind : uint8_t {
  kFixed = UMX_PAYLOAD_FIXED,
  kBytes = UMX_PAYLOAD_BYTES,
};

enum class Encoding : uint8_t {
  kRawPod = UMX_ENCODING_RAW_POD,
  kRawBytes = UMX_ENCODING_RAW_BYTES,
  kFlatBuffers = UMX_ENCODING_FLATBUFFERS,
  kProtobuf = UMX_ENCODING_PROTOBUF,
  kUmxPod = UMX_ENCODING_UMX_POD,
};

inline constexpr History ResolveTopicHistory(TopicMode mode,
                                             History hist) noexcept {
  return (hist != History::kDefault)
             ? hist
             : ((mode == TopicMode::kQueue) ? History::kAll : History::kLatest);
}

/// Subscriber-side slow-reader overflow policy, initial history, and competing group config.
struct SubscribeOptions {
  OverflowMode overflow{OverflowMode::kOverwrite};
  History history{History::kDefault};
  uint32_t group_id{0u}; /**< 0 = independent subscriber; != 0 = competing group */
};

/// Metadata envelope delivered alongside samples.
/// When a topic uses the default 0B bare payload (`enable_meta == false`),
/// `payload_len` is populated and timestamp/source/flag fields read as 0.
struct SampleMeta {
  uint64_t published_ns{0};
  uint64_t stamp_ns{0};
  uint32_t source_id{0};
  uint32_t payload_len{0};
  uint16_t flags{0};
};

/// Compile-time guard verifying a cross-system POD struct has standard layout,
/// trivial copyability, and exact expected wire size (zero unexpected padding).
#define UMX_ASSERT_WIRE_POD(Type, ExpectedBytes)                               \
  static_assert(std::is_trivially_copyable<Type>::value,                       \
                #Type " must be trivially copyable");                          \
  static_assert(std::is_standard_layout<Type>::value,                          \
                #Type " must have standard layout");                           \
  static_assert(sizeof(Type) == (ExpectedBytes),                               \
                #Type " wire size mismatch (check implicit struct padding)")

namespace detail {
void Log(umx_log_level_t level, const char *msg) noexcept;
}  // namespace detail

}  // namespace umx
#endif  // __cplusplus
