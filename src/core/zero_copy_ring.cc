#include <umx/zero_copy_ring.h>

#include <string.h>
#include <new>
#include <utility>

#include "core/zr_common.h"

namespace umx {

namespace {

using detail::ZrVarRing;
using detail::kUmxEnvelopeBytes;

bool BuildZrVarOptions(const ZeroCopyRingConfig &cfg,
                       zeroring::ShmMpmcVarOptions *out) noexcept {
  if (!detail::IsPow2(cfg.payload_align) || cfg.payload_align < 4u ||
      cfg.payload_align > 128u) {
    return false;
  }
  if (cfg.queue_depth == 0u || cfg.queue_depth > ZrVarRing::kMaxQueueDepth) {
    return false;
  }
  if (!detail::IsPow2(cfg.arena_bytes) ||
      cfg.arena_bytes < ZrVarRing::kMinArenaBytes ||
      cfg.arena_bytes > ZrVarRing::kMaxArenaBytes) {
    return false;
  }
  if (cfg.max_payload_size > cfg.arena_bytes / 2u) {
    return false;
  }
  if (cfg.max_subscribers == 0u ||
      cfg.max_subscribers > kMaxZeroCopySubscribers) {
    return false;
  }
  const uint32_t cslots = (cfg.max_tracked_consumers == 0u)
                              ? static_cast<uint32_t>(kDefaultTrackedConsumers)
                              : cfg.max_tracked_consumers;
  if (cslots == 0u || cslots > kMaxTrackedConsumers) {
    return false;
  }
  if (static_cast<uint8_t>(cfg.retention) >
      static_cast<uint8_t>(RetentionPolicy::kAtLeastOneConsumed)) {
    return false;
  }

  uint32_t qd = zeroring::core::RoundUpPowOfTwo(cfg.queue_depth);
  if (qd < ZrVarRing::kMinQueueDepth) {
    qd = ZrVarRing::kMinQueueDepth;
  }
  out->max_payload_bytes = cfg.max_payload_size;
  out->payload_align = cfg.payload_align;
  out->queue_depth = qd;
  out->arena_bytes = static_cast<uint32_t>(cfg.arena_bytes);
  out->max_readers = cfg.max_subscribers;
  out->max_tracked_consumers = cslots;
  out->overflow_policy = detail::ToZrOverflow(cfg.overflow);
  out->retention_policy = detail::ToZrRetention(cfg.retention);
  out->drop_when_no_readers = (cfg.overflow != OverflowPolicy::kRejectNew);
  return true;
}

ZrVarRing AttachVarEngine(const ZeroCopyRing &ring) noexcept {
  if (!ring.valid() || ring.size() <= kUmxEnvelopeBytes) {
    return {};
  }
  return ZrVarRing::AttachExisting(ring.base() + kUmxEnvelopeBytes,
                                   ring.size() - kUmxEnvelopeBytes);
}

bool ZeroCopyReaderHasDataThunk(void *ctx) noexcept {
  return static_cast<const ZeroCopyReader *>(ctx)->HasData();
}

}  // namespace

// ============================================================================
// ZeroCopyRing
// ============================================================================

size_t ZeroCopyRing::RequiredBytes(const ZeroCopyRingConfig &cfg) noexcept {
  zeroring::ShmMpmcVarOptions zopt{};
  if (!BuildZrVarOptions(cfg, &zopt)) {
    return 0u;
  }
  const size_t eng = ZrVarRing::RequiredBufferBytes(zopt);
  if (eng == 0u) return 0u;
  return kUmxEnvelopeBytes + eng;
}

umx_err ZeroCopyRing::Init(RegionView region, const ZeroCopyRingConfig &cfg,
                           bool was_abandoned) noexcept {
  const size_t req_align = cfg.payload_align > 64u ? cfg.payload_align : 64u;
  if (!region.valid() ||
      (reinterpret_cast<uintptr_t>(region.data) & (req_align - 1u)) != 0u) {
    return UMX_ERR_INVALID;
  }

  zeroring::ShmMpmcVarOptions zopt{};
  if (!BuildZrVarOptions(cfg, &zopt)) {
    return UMX_ERR_INVALID;
  }
  const size_t eng_req = ZrVarRing::RequiredBufferBytes(zopt);
  const size_t total_req = kUmxEnvelopeBytes + eng_req;
  if (eng_req == 0u) {
    return UMX_ERR_INVALID;
  }
  if (region.size < total_req) {
    return UMX_ERR_NO_MEM;
  }

  auto *contract = reinterpret_cast<ChannelContractHeader *>(region.data);
  auto *hot = reinterpret_cast<ChannelHotHeader *>(
      region.data + sizeof(ChannelContractHeader));

  const bool bump_epoch =
      was_abandoned && contract->magic == kChannelMagic &&
      contract->protocol_version == kChannelProtocolVersion &&
      hot->ready_flag.load(std::memory_order_acquire) == 1u;

  auto zr = ZrVarRing::CreateInPlace(region.data + kUmxEnvelopeBytes,
                                     region.size - kUmxEnvelopeBytes, zopt,
                                     bump_epoch);
  if (!zr.valid()) {
    return UMX_ERR_INVALID;
  }

  const auto *zhdr = reinterpret_cast<const zeroring::detail::ShmHeader *>(
      region.data + kUmxEnvelopeBytes);
  const auto st = zr.inspect();

  ::memset(contract, 0, sizeof(ChannelContractHeader));
  contract->magic = kChannelMagic;
  contract->protocol_version = kChannelProtocolVersion;
  contract->capability_flags = 0u;
  contract->channel_mode = static_cast<uint8_t>(ChannelMode::kZeroCopy);
  contract->encoding = static_cast<uint8_t>(cfg.encoding);
  contract->scope = static_cast<uint8_t>(cfg.scope);
  contract->overflow_policy = static_cast<uint8_t>(cfg.overflow);
  contract->durability = static_cast<uint8_t>(cfg.durability);
  contract->retention_policy = static_cast<uint8_t>(cfg.retention);
  contract->type_hash = cfg.type_hash;
  contract->payload_size = cfg.max_payload_size;
  contract->payload_align = cfg.payload_align;
  contract->queue_depth = st.queue_depth;
  contract->physical_slots = st.physical_slots;
  contract->slot_stride = 0u;
  contract->slot_payload_off = 0u;
  contract->ring_offset =
      static_cast<uint32_t>(kUmxEnvelopeBytes + zhdr->aux_offset);
  contract->pool_offset =
      static_cast<uint64_t>(kUmxEnvelopeBytes + zhdr->data_offset);
  contract->total_bytes = static_cast<uint64_t>(total_req);
  contract->consumer_table_offset = 0u;
  contract->consumer_table_slots = zopt.max_tracked_consumers;

  detail::InitHotEnvelope(hot, st.epoch);
  hot->ready_flag.store(1u, std::memory_order_release);

  base_ = region.data;
  size_ = region.size;
  contract_ = contract;
  hot_ = hot;
  return UMX_OK;
}

umx_err ZeroCopyRing::Attach(RegionView region,
                             const ZeroCopyRingConfig &expected_cfg) noexcept {
  if (!region.valid() || region.size <= kUmxEnvelopeBytes ||
      (reinterpret_cast<uintptr_t>(region.data) & 63u) != 0u) {
    return UMX_ERR_INVALID;
  }

  const auto *contract =
      reinterpret_cast<const ChannelContractHeader *>(region.data);
  auto *hot = reinterpret_cast<ChannelHotHeader *>(
      region.data + sizeof(ChannelContractHeader));

  if (hot->ready_flag.load(std::memory_order_acquire) != 1u ||
      contract->magic != kChannelMagic) {
    return UMX_ERR_CORRUPTED;
  }
  if (contract->protocol_version != kChannelProtocolVersion) {
    return UMX_ERR_VERSION_MISMATCH;
  }
  if (contract->channel_mode != static_cast<uint8_t>(ChannelMode::kZeroCopy)) {
    return UMX_ERR_QOS_MISMATCH;
  }

  if (!detail::IsPow2(contract->queue_depth) ||
      contract->queue_depth < ZrVarRing::kMinQueueDepth ||
      contract->queue_depth > ZrVarRing::kMaxQueueDepth ||
      !detail::IsPow2(contract->physical_slots) ||
      contract->physical_slots != contract->queue_depth * 2u ||
      contract->consumer_table_slots == 0u ||
      contract->consumer_table_slots > kMaxTrackedConsumers ||
      contract->retention_policy >
          static_cast<uint8_t>(RetentionPolicy::kAtLeastOneConsumed) ||
      region.size < contract->total_bytes) {
    return UMX_ERR_CORRUPTED;
  }

  auto zr = ZrVarRing::AttachExisting(region.data + kUmxEnvelopeBytes,
                                      region.size - kUmxEnvelopeBytes);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }

  const auto *zhdr = reinterpret_cast<const zeroring::detail::ShmHeader *>(
      region.data + kUmxEnvelopeBytes);
  const auto st = zr.inspect();
  if (contract->queue_depth != st.queue_depth ||
      contract->physical_slots != st.physical_slots ||
      contract->ring_offset != kUmxEnvelopeBytes + zhdr->aux_offset ||
      contract->pool_offset != kUmxEnvelopeBytes + zhdr->data_offset ||
      contract->total_bytes != kUmxEnvelopeBytes + zhdr->total_bytes) {
    return UMX_ERR_CORRUPTED;
  }

  if ((expected_cfg.type_hash != 0u &&
       contract->type_hash != expected_cfg.type_hash) ||
      (expected_cfg.max_payload_size != 0u && contract->payload_size != 0u &&
       contract->payload_size != expected_cfg.max_payload_size)) {
    return UMX_ERR_TYPE_MISMATCH;
  }

  if (expected_cfg.queue_depth != 0u) {
    uint32_t exp_qd = zeroring::core::RoundUpPowOfTwo(expected_cfg.queue_depth);
    if (exp_qd < ZrVarRing::kMinQueueDepth) {
      exp_qd = ZrVarRing::kMinQueueDepth;
    }
    if (contract->queue_depth != exp_qd ||
        contract->overflow_policy !=
            static_cast<uint8_t>(expected_cfg.overflow) ||
        contract->durability !=
            static_cast<uint8_t>(expected_cfg.durability) ||
        contract->retention_policy !=
            static_cast<uint8_t>(expected_cfg.retention)) {
      return UMX_ERR_QOS_MISMATCH;
    }
  }

  base_ = region.data;
  size_ = region.size;
  contract_ = contract;
  hot_ = hot;
  return UMX_OK;
}

size_t ZeroCopyRing::ArenaCapacity() const noexcept {
  auto zr = AttachVarEngine(*this);
  return zr.valid() ? static_cast<size_t>(zr.inspect().arena_bytes) : 0u;
}

uint32_t ZeroCopyRing::GranuleBytes() const noexcept {
  auto zr = AttachVarEngine(*this);
  return zr.valid() ? zr.inspect().granule_bytes : 0u;
}

size_t ZeroCopyRing::FreeArenaBytes() const noexcept {
  auto zr = AttachVarEngine(*this);
  return zr.valid() ? zr.free_arena_bytes() : 0u;
}

uint32_t ZeroCopyRing::SubscriberCount() const noexcept {
  auto zr = AttachVarEngine(*this);
  return zr.valid() ? zr.active_readers() : 0u;
}

uint32_t ZeroCopyRing::PublisherCount() const noexcept {
  auto zr = AttachVarEngine(*this);
  return zr.valid() ? zr.active_writers() : 0u;
}

uint32_t ZeroCopyRing::Epoch() const noexcept {
  auto zr = AttachVarEngine(*this);
  return zr.valid() ? zr.epoch() : 0u;
}

uint32_t ZeroCopyRing::ReclaimStaleEndpoints() noexcept {
  auto zr = AttachVarEngine(*this);
  if (!zr.valid()) return 0u;
  return zr.reclaim_stale_owners(detail::OsProcessDeadPred{});
}

uint32_t ZeroCopyRing::ReclaimOwner(uint32_t dead_owner_id) noexcept {
  auto zr = AttachVarEngine(*this);
  if (!zr.valid()) return 0u;
  return zr.reclaim_owner(dead_owner_id);
}

// ============================================================================
// ZeroCopyLoan
// ============================================================================

ZeroCopyLoan::ZeroCopyLoan(ZeroCopyLoan &&other) noexcept
    : ring_(other.ring_),
      res_(std::move(other.res_)),
      source_id_(other.source_id_) {
  other.ring_ = ZeroCopyRing{};
  other.source_id_ = 0u;
}

ZeroCopyLoan &ZeroCopyLoan::operator=(ZeroCopyLoan &&other) noexcept {
  if (this != &other) {
    Discard();
    ring_ = other.ring_;
    res_ = std::move(other.res_);
    source_id_ = other.source_id_;
    other.ring_ = ZeroCopyRing{};
    other.source_id_ = 0u;
  }
  return *this;
}

umx_err ZeroCopyLoan::Send(uint32_t actual_len, uint64_t stamp_ns,
                           uint16_t flags) noexcept {
  if (!res_.valid() || !ring_.valid() || actual_len > res_.capacity()) {
    return UMX_ERR_INVALID;
  }
  const uint64_t now_ns = pal::MonotonicTimeNs();
  detail::UmxZrMeta meta{};
  meta.published_ns = now_ns;
  meta.stamp_ns = (stamp_ns != 0u) ? stamp_ns : now_ns;
  meta.source_id = source_id_;
  meta.flags = flags;

  const ChannelContractHeader *contract = ring_.contract();
  ChannelHotHeader *hot = ring_.hot();
  const bool ok = res_.commit(actual_len, meta);
  ring_ = ZeroCopyRing{};
  if (!ok) {
    return UMX_ERR_CORRUPTED;
  }
  detail::NotifyAfterPublish(contract, hot);
  return UMX_OK;
}

void ZeroCopyLoan::Discard() noexcept {
  if (res_.valid()) {
    res_.cancel();
  }
  ring_ = ZeroCopyRing{};
}

// ============================================================================
// SampleView
// ============================================================================

SampleView::SampleView(SampleView &&other) noexcept
    : view_(std::move(other.view_)), meta_(other.meta_) {
  other.meta_ = SampleMeta{};
}

SampleView &SampleView::operator=(SampleView &&other) noexcept {
  if (this != &other) {
    Release();
    view_ = std::move(other.view_);
    meta_ = other.meta_;
    other.meta_ = SampleMeta{};
  }
  return *this;
}

void SampleView::Release() noexcept {
  if (view_.valid()) {
    view_.release();
  }
  meta_ = SampleMeta{};
}

// ============================================================================
// ZeroCopyWriter
// ============================================================================

ZeroCopyWriter::ZeroCopyWriter(ZeroCopyWriter &&other) noexcept
    : ring_(other.ring_),
      writer_(std::move(other.writer_)),
      max_payload_bytes_(other.max_payload_bytes_),
      source_id_(other.source_id_) {
  other.ring_ = ZeroCopyRing{};
  other.max_payload_bytes_ = 0u;
  other.source_id_ = 0u;
}

ZeroCopyWriter &ZeroCopyWriter::operator=(ZeroCopyWriter &&other) noexcept {
  if (this != &other) {
    Close();
    ring_ = other.ring_;
    writer_ = std::move(other.writer_);
    max_payload_bytes_ = other.max_payload_bytes_;
    source_id_ = other.source_id_;
    other.ring_ = ZeroCopyRing{};
    other.max_payload_bytes_ = 0u;
    other.source_id_ = 0u;
  }
  return *this;
}

umx_err ZeroCopyWriter::Bind(const ZeroCopyRing &ring,
                             uint32_t source_id) noexcept {
  Close();
  if (!ring.valid()) {
    return UMX_ERR_INVALID;
  }
  auto zr = AttachVarEngine(ring);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }
  const uint32_t max_bytes = zr.inspect().max_payload_bytes;
  if (!writer_.bind(zr, detail::CurrentOsPid())) {
    return UMX_ERR_INVALID;
  }
  ring_ = ring;
  max_payload_bytes_ = max_bytes;
  source_id_ = source_id;
  return UMX_OK;
}

void ZeroCopyWriter::Close() noexcept {
  writer_.close();
  ring_ = ZeroCopyRing{};
  max_payload_bytes_ = 0u;
  source_id_ = 0u;
}

umx_err ZeroCopyWriter::LoanBytes(uint32_t size,
                                  ZeroCopyLoan *out_loan) noexcept {
  if (!valid() || !out_loan || size > max_payload_bytes_) {
    return UMX_ERR_INVALID;
  }
  out_loan->Discard();
  auto res = writer_.try_reserve_with_reclaim(
      size, detail::DeadPredFor(ring_.contract()));
  if (!res.valid()) {
    const ChannelContractHeader *c = ring_.contract();
    bool has_backpressure =
        (c->overflow_policy == static_cast<uint8_t>(OverflowPolicy::kRejectNew)) ||
        (c->retention_policy ==
         static_cast<uint8_t>(RetentionPolicy::kAtLeastOneConsumed));
    if (!has_backpressure) {
      auto zr = AttachVarEngine(ring_);
      if (zr.valid() && zr.inspect().strict_consumer_groups > 0u) {
        has_backpressure = true;
      }
    }
    return has_backpressure ? UMX_ERR_FULL : UMX_ERR_BUSY;
  }
  out_loan->ring_ = ring_;
  out_loan->res_ = std::move(res);
  out_loan->source_id_ = source_id_;
  return UMX_OK;
}

umx_err ZeroCopyWriter::Publish(const void *data, uint32_t size,
                                uint64_t stamp_ns, uint16_t flags) noexcept {
  if (!data && size > 0u) {
    return UMX_ERR_INVALID;
  }
  ZeroCopyLoan loan;
  const umx_err lrc = LoanBytes(size, &loan);
  if (lrc != UMX_OK) {
    return lrc;
  }
  if (size > 0u) {
    ::memcpy(loan.data(), data, size);
  }
  return loan.Send(size, stamp_ns, flags);
}

// ============================================================================
// ZeroCopyReader
// ============================================================================

ZeroCopyReader::ZeroCopyReader(ZeroCopyReader &&other) noexcept
    : ring_(other.ring_),
      reader_(std::move(other.reader_)),
      group_id_(other.group_id_),
      is_strict_(other.is_strict_) {
  other.ring_ = ZeroCopyRing{};
  other.group_id_ = 0u;
  other.is_strict_ = false;
}

ZeroCopyReader &ZeroCopyReader::operator=(ZeroCopyReader &&other) noexcept {
  if (this != &other) {
    Close();
    ring_ = other.ring_;
    reader_ = std::move(other.reader_);
    group_id_ = other.group_id_;
    is_strict_ = other.is_strict_;
    other.ring_ = ZeroCopyRing{};
    other.group_id_ = 0u;
    other.is_strict_ = false;
  }
  return *this;
}

umx_err ZeroCopyReader::Bind(const ZeroCopyRing &ring,
                             const SubscribeOptions &opts) noexcept {
  if (!ring.valid()) {
    return UMX_ERR_INVALID;
  }
  const bool eff_strict =
      detail::ResolveEffectiveStrict(ring.contract(), opts.delivery);
  if (eff_strict && opts.consume == ConsumePolicy::kLatest) {
    return UMX_ERR_INVALID;
  }

  Close();
  auto zr = AttachVarEngine(ring);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }

  const auto st = zr.inspect();
  zeroring::ShmMpmcReaderOptions ropts{};
  ropts.group_id = opts.group_id;
  ropts.start = detail::ResolveZrStart(
      ring.contract(), opts.start_pos, st.published_count, st.write_seq,
      st.consumed_seq, st.floor_seq, st.strict_consumer_groups, st.queue_depth);
  ropts.delivery = detail::ToZrDelivery(opts.delivery);
  ropts.consume = detail::ToZrConsume(opts.consume);
  ropts.owner_id =
      (opts.owner_id != 0u) ? opts.owner_id : detail::CurrentOsPid();

  if (!reader_.bind_with_reclaim(zr, ropts,
                                 detail::DeadPredFor(ring.contract()))) {
    return zr.has_group_delivery_conflict(opts.group_id, ropts.delivery)
               ? UMX_ERR_QOS_MISMATCH
               : UMX_ERR_BUSY;
  }

  ring_ = ring;
  group_id_ = opts.group_id;
  is_strict_ = eff_strict;
  return UMX_OK;
}

void ZeroCopyReader::Close() noexcept {
  reader_.close();
  ring_ = ZeroCopyRing{};
  group_id_ = 0u;
  is_strict_ = false;
}

bool ZeroCopyReader::HasData() const noexcept {
  return valid() && reader_.has_data();
}

WaitChannelItem ZeroCopyReader::MakeWaitItem() const noexcept {
  WaitChannelItem item{};
  if (valid()) {
    item.hot = ring_.hot();
    item.pred = &ZeroCopyReaderHasDataThunk;
    item.ctx = const_cast<ZeroCopyReader *>(this);
    item.shared =
        ring_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
  }
  return item;
}

umx_err ZeroCopyReader::WaitForData(
    int64_t timeout_ns, const std::atomic<bool> *cancel) const noexcept {
  if (!valid()) {
    return UMX_ERR_INVALID;
  }
  WakeOptions wopts{};
  wopts.shared =
      ring_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
  return WaitChannelBell(ring_.hot(), &ZeroCopyReaderHasDataThunk,
                         const_cast<ZeroCopyReader *>(this), timeout_ns, wopts,
                         cancel);
}

umx_err ZeroCopyReader::TryTakeView(SampleView *out_view) noexcept {
  if (!valid() || !out_view) {
    return UMX_ERR_INVALID;
  }
  out_view->Release();

  zeroring::ShmTakeStatus st = zeroring::ShmTakeStatus::kEmpty;
  auto zv =
      reader_.try_take_with_reclaim(detail::DeadPredFor(ring_.contract()), &st);
  if (!zv.valid()) {
    return detail::MapZrTakeStatus(st);
  }

  detail::FillSampleMeta(zv.seq(), zv.epoch(), zv.size(), zv.meta(),
                         &out_view->meta_);
  out_view->view_ = std::move(zv);
  return UMX_OK;
}

}  // namespace umx
