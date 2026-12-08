#include <umx/inline_ring.h>

#include <string.h>
#include <new>
#include <utility>

#include "core/zr_common.h"

namespace umx {

namespace {

using detail::ZrFramePool;
using detail::ZrSlotRing;
using detail::ZrVarRing;
using detail::kUmxEnvelopeBytes;

bool BuildZrSlotOptions(const InlineRingConfig &cfg,
                        zeroring::ShmMpmcSlotOptions *out) noexcept {
  if (cfg.payload_size == 0u || cfg.payload_size > ZrSlotRing::kMaxPayloadBytes) {
    return false;
  }
  if (!detail::IsPow2(cfg.payload_align) || cfg.payload_align > 128u) {
    return false;
  }
  if (cfg.queue_depth == 0u || cfg.queue_depth > ZrSlotRing::kMaxQueueDepth) {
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

  out->payload_size = cfg.payload_size;
  out->payload_align = (cfg.payload_align < 4u) ? 4u : cfg.payload_align;
  out->queue_depth = zeroring::core::RoundUpPowOfTwo(cfg.queue_depth);
  out->max_tracked_consumers = cslots;
  out->overflow_policy = detail::ToZrOverflow(cfg.overflow);
  out->retention_policy = detail::ToZrRetention(cfg.retention);
  out->drop_when_no_readers = (cfg.overflow != OverflowPolicy::kRejectNew);
  return true;
}

ZrSlotRing AttachEngine(const InlineRing &ring) noexcept {
  if (!ring.valid() || ring.size() <= kUmxEnvelopeBytes) {
    return {};
  }
  return ZrSlotRing::AttachExisting(ring.base() + kUmxEnvelopeBytes,
                                    ring.size() - kUmxEnvelopeBytes);
}

bool InlineReaderHasDataThunk(void *ctx) noexcept {
  return static_cast<const InlineReader *>(ctx)->HasData();
}

}  // namespace

// ============================================================================
// Cross-Engine Live Counter Inspection (`Node::ListTopics` & `umx-cli info`)
// ============================================================================

bool ReadChannelLiveCounters(const void *region_data, size_t region_size,
                             ChannelLiveCounters *out) noexcept {
  if (!region_data || !out || region_size <= kUmxEnvelopeBytes) {
    return false;
  }
  uint8_t *base =
      const_cast<uint8_t *>(static_cast<const uint8_t *>(region_data));
  const auto *c = reinterpret_cast<const ChannelContractHeader *>(base);
  const auto *h = reinterpret_cast<const ChannelHotHeader *>(
      base + sizeof(ChannelContractHeader));
  if (c->magic != kChannelMagic ||
      c->protocol_version != kChannelProtocolVersion ||
      h->ready_flag.load(std::memory_order_acquire) != 1u) {
    return false;
  }

  void *eng_ptr = base + kUmxEnvelopeBytes;
  const size_t eng_bytes = region_size - kUmxEnvelopeBytes;

  *out = ChannelLiveCounters{};
  out->waiters = h->waiters.load(std::memory_order_acquire);

  const auto mode = static_cast<ChannelMode>(c->channel_mode);
  if (mode == ChannelMode::kInline) {
    auto zr = ZrSlotRing::AttachExisting(eng_ptr, eng_bytes);
    if (!zr.valid()) return false;
    out->epoch = zr.epoch();
    out->active_pubs = zr.active_writers();
    out->active_subs = zr.active_readers();
    out->published_count = zr.published_count();
    return true;
  }
  if (mode == ChannelMode::kZeroCopy) {
    auto zr = ZrVarRing::AttachExisting(eng_ptr, eng_bytes);
    if (!zr.valid()) return false;
    out->epoch = zr.epoch();
    out->active_pubs = zr.active_writers();
    out->active_subs = zr.active_readers();
    out->published_count = zr.published_count();
    return true;
  }
  if (mode == ChannelMode::kFramePool) {
    auto zr = ZrFramePool::AttachExisting(eng_ptr, eng_bytes);
    if (!zr.valid()) return false;
    const auto snap = zr.inspect();
    out->epoch = snap.epoch;
    out->active_pubs = snap.active_writers;
    out->active_subs = snap.active_readers;
    out->published_count = snap.published_count;
    return true;
  }
  return false;
}

// ============================================================================
// InlineRing
// ============================================================================

size_t InlineRing::RequiredBytes(const InlineRingConfig &cfg) noexcept {
  zeroring::ShmMpmcSlotOptions zopt{};
  if (!BuildZrSlotOptions(cfg, &zopt)) {
    return 0u;
  }
  const size_t eng = ZrSlotRing::RequiredBufferBytes(zopt);
  if (eng == 0u) return 0u;
  return kUmxEnvelopeBytes + eng;
}

umx_err InlineRing::Init(RegionView region, const InlineRingConfig &cfg,
                         bool was_abandoned) noexcept {
  const size_t req_align = cfg.payload_align > 64u ? cfg.payload_align : 64u;
  if (!region.valid() ||
      (reinterpret_cast<uintptr_t>(region.data) & (req_align - 1u)) != 0u) {
    return UMX_ERR_INVALID;
  }
  zeroring::ShmMpmcSlotOptions zopt{};
  if (!BuildZrSlotOptions(cfg, &zopt)) {
    return UMX_ERR_INVALID;
  }
  const size_t eng_req = ZrSlotRing::RequiredBufferBytes(zopt);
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

  auto zr = ZrSlotRing::CreateInPlace(region.data + kUmxEnvelopeBytes,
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
  contract->channel_mode = static_cast<uint8_t>(ChannelMode::kInline);
  contract->encoding = static_cast<uint8_t>(cfg.encoding);
  contract->scope = static_cast<uint8_t>(cfg.scope);
  contract->overflow_policy = static_cast<uint8_t>(cfg.overflow);
  contract->durability = static_cast<uint8_t>(cfg.durability);
  contract->retention_policy = static_cast<uint8_t>(cfg.retention);
  contract->type_hash = cfg.type_hash;
  contract->payload_size = cfg.payload_size;
  contract->payload_align = cfg.payload_align;
  contract->queue_depth = st.queue_depth;
  contract->physical_slots = st.physical_slots;
  contract->slot_stride =
      static_cast<uint32_t>((eng_req - zhdr->data_offset) / st.physical_slots);
  contract->slot_payload_off = 0u;
  contract->ring_offset =
      static_cast<uint32_t>(kUmxEnvelopeBytes + zhdr->data_offset);
  contract->pool_offset = 0u;
  contract->total_bytes = static_cast<uint64_t>(total_req);
  contract->consumer_table_offset =
      static_cast<uint32_t>(kUmxEnvelopeBytes + zhdr->aux_offset);
  contract->consumer_table_slots = zhdr->aux_count;

  detail::InitHotEnvelope(hot, st.epoch);
  hot->ready_flag.store(1u, std::memory_order_release);

  base_ = region.data;
  size_ = region.size;
  contract_ = contract;
  hot_ = hot;
  return UMX_OK;
}

umx_err InlineRing::Attach(RegionView region,
                           const InlineRingConfig &expected_cfg) noexcept {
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
  if (contract->channel_mode != static_cast<uint8_t>(ChannelMode::kInline)) {
    return UMX_ERR_QOS_MISMATCH;
  }

  if (!detail::IsPow2(contract->queue_depth) ||
      contract->queue_depth > ZrSlotRing::kMaxQueueDepth ||
      !detail::IsPow2(contract->physical_slots) ||
      contract->physical_slots != contract->queue_depth * 2u ||
      contract->consumer_table_slots == 0u ||
      contract->consumer_table_slots > kMaxTrackedConsumers ||
      contract->retention_policy >
          static_cast<uint8_t>(RetentionPolicy::kAtLeastOneConsumed) ||
      contract->payload_size == 0u ||
      !detail::IsPow2(contract->payload_align) ||
      contract->payload_align > 128u ||
      region.size < contract->total_bytes) {
    return UMX_ERR_CORRUPTED;
  }

  auto zr = ZrSlotRing::AttachExisting(region.data + kUmxEnvelopeBytes,
                                       region.size - kUmxEnvelopeBytes);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }

  const auto *zhdr = reinterpret_cast<const zeroring::detail::ShmHeader *>(
      region.data + kUmxEnvelopeBytes);
  const auto st = zr.inspect();
  const uint32_t exp_stride = static_cast<uint32_t>(
      (zhdr->total_bytes - zhdr->data_offset) / st.physical_slots);
  if (contract->queue_depth != st.queue_depth ||
      contract->physical_slots != st.physical_slots ||
      contract->slot_stride != exp_stride ||
      contract->ring_offset != kUmxEnvelopeBytes + zhdr->data_offset ||
      contract->consumer_table_offset != kUmxEnvelopeBytes + zhdr->aux_offset ||
      contract->consumer_table_slots != zhdr->aux_count ||
      contract->total_bytes != kUmxEnvelopeBytes + zhdr->total_bytes) {
    return UMX_ERR_CORRUPTED;
  }

  if (contract->payload_size != expected_cfg.payload_size ||
      contract->payload_align != expected_cfg.payload_align ||
      (expected_cfg.type_hash != 0u &&
       contract->type_hash != expected_cfg.type_hash)) {
    return UMX_ERR_TYPE_MISMATCH;
  }

  if (expected_cfg.queue_depth != 0u) {
    const uint32_t exp_qd =
        zeroring::core::RoundUpPowOfTwo(expected_cfg.queue_depth);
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

uint32_t InlineRing::SubscriberCount() const noexcept {
  auto zr = AttachEngine(*this);
  return zr.valid() ? zr.active_readers() : 0u;
}

uint32_t InlineRing::PublisherCount() const noexcept {
  auto zr = AttachEngine(*this);
  return zr.valid() ? zr.active_writers() : 0u;
}

uint32_t InlineRing::Epoch() const noexcept {
  auto zr = AttachEngine(*this);
  return zr.valid() ? zr.epoch() : 0u;
}

uint32_t InlineRing::ReclaimStaleConsumers() noexcept {
  auto zr = AttachEngine(*this);
  if (!zr.valid()) return 0u;
  return zr.reclaim_stale_owners(detail::OsProcessDeadPred{});
}

uint32_t InlineRing::ReclaimOwner(uint32_t dead_owner_id) noexcept {
  auto zr = AttachEngine(*this);
  if (!zr.valid()) return 0u;
  return zr.reclaim_owner(dead_owner_id);
}

// ============================================================================
// InlineLoan
// ============================================================================

InlineLoan::InlineLoan(InlineLoan &&other) noexcept
    : ring_(other.ring_),
      res_(std::move(other.res_)),
      source_id_(other.source_id_) {
  other.ring_ = InlineRing{};
  other.source_id_ = 0u;
}

InlineLoan &InlineLoan::operator=(InlineLoan &&other) noexcept {
  if (this != &other) {
    Discard();
    ring_ = other.ring_;
    res_ = std::move(other.res_);
    source_id_ = other.source_id_;
    other.ring_ = InlineRing{};
    other.source_id_ = 0u;
  }
  return *this;
}

umx_err InlineLoan::Send(uint64_t stamp_ns, uint16_t flags) noexcept {
  if (!res_.valid() || !ring_.valid()) {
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
  const bool ok = res_.commit(meta);
  ring_ = InlineRing{};
  if (!ok) {
    return UMX_ERR_CORRUPTED;
  }
  detail::NotifyAfterPublish(contract, hot);
  return UMX_OK;
}

void InlineLoan::Discard() noexcept {
  if (res_.valid()) {
    res_.cancel();
  }
  ring_ = InlineRing{};
}

// ============================================================================
// InlineWriter
// ============================================================================

InlineWriter::InlineWriter(InlineWriter &&other) noexcept
    : ring_(other.ring_),
      writer_(std::move(other.writer_)),
      source_id_(other.source_id_) {
  other.ring_ = InlineRing{};
  other.source_id_ = 0u;
}

InlineWriter &InlineWriter::operator=(InlineWriter &&other) noexcept {
  if (this != &other) {
    Close();
    ring_ = other.ring_;
    writer_ = std::move(other.writer_);
    source_id_ = other.source_id_;
    other.ring_ = InlineRing{};
    other.source_id_ = 0u;
  }
  return *this;
}

umx_err InlineWriter::Bind(const InlineRing &ring, uint32_t source_id) noexcept {
  Close();
  if (!ring.valid()) {
    return UMX_ERR_INVALID;
  }
  auto zr = AttachEngine(ring);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }
  if (!writer_.bind(zr, detail::CurrentOsPid())) {
    return UMX_ERR_INVALID;
  }
  ring_ = ring;
  source_id_ = source_id;
  return UMX_OK;
}

void InlineWriter::Close() noexcept {
  writer_.close();
  ring_ = InlineRing{};
  source_id_ = 0u;
}

umx_err InlineWriter::Publish(const void *data, uint64_t stamp_ns,
                              uint16_t flags) noexcept {
  if (!valid() || !data) {
    return UMX_ERR_INVALID;
  }
  const uint64_t now_ns = pal::MonotonicTimeNs();
  detail::UmxZrMeta meta{};
  meta.published_ns = now_ns;
  meta.stamp_ns = (stamp_ns != 0u) ? stamp_ns : now_ns;
  meta.source_id = source_id_;
  meta.flags = flags;

  if (!writer_.try_publish_with_reclaim(
          data, detail::DeadPredFor(ring_.contract()), meta)) {
    return UMX_ERR_FULL;
  }
  detail::NotifyAfterPublish(ring_.contract(), ring_.hot());
  return UMX_OK;
}

umx_err InlineWriter::Loan(InlineLoan *out_loan) noexcept {
  if (!valid() || !out_loan) {
    return UMX_ERR_INVALID;
  }
  out_loan->Discard();
  auto res =
      writer_.try_reserve_with_reclaim(detail::DeadPredFor(ring_.contract()));
  if (!res.valid()) {
    return UMX_ERR_FULL;
  }
  out_loan->ring_ = ring_;
  out_loan->res_ = std::move(res);
  out_loan->source_id_ = source_id_;
  return UMX_OK;
}

// ============================================================================
// InlineReader
// ============================================================================

InlineReader::InlineReader(InlineReader &&other) noexcept
    : ring_(other.ring_),
      reader_(std::move(other.reader_)),
      group_id_(other.group_id_),
      is_strict_(other.is_strict_) {
  other.ring_ = InlineRing{};
  other.group_id_ = 0u;
  other.is_strict_ = false;
}

InlineReader &InlineReader::operator=(InlineReader &&other) noexcept {
  if (this != &other) {
    Close();
    ring_ = other.ring_;
    reader_ = std::move(other.reader_);
    group_id_ = other.group_id_;
    is_strict_ = other.is_strict_;
    other.ring_ = InlineRing{};
    other.group_id_ = 0u;
    other.is_strict_ = false;
  }
  return *this;
}

umx_err InlineReader::Bind(const InlineRing &ring,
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
  auto zr = AttachEngine(ring);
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

void InlineReader::Close() noexcept {
  reader_.close();
  ring_ = InlineRing{};
  group_id_ = 0u;
  is_strict_ = false;
}

bool InlineReader::HasData() const noexcept {
  return valid() && reader_.has_data();
}

WaitChannelItem InlineReader::MakeWaitItem() const noexcept {
  WaitChannelItem item{};
  if (valid()) {
    item.hot = ring_.hot();
    item.pred = &InlineReaderHasDataThunk;
    item.ctx = const_cast<InlineReader *>(this);
    item.shared =
        ring_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
  }
  return item;
}

umx_err InlineReader::WaitForData(int64_t timeout_ns,
                                  const std::atomic<bool> *cancel) const noexcept {
  if (!valid()) {
    return UMX_ERR_INVALID;
  }
  WakeOptions wopts{};
  wopts.shared =
      ring_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
  return WaitChannelBell(ring_.hot(), &InlineReaderHasDataThunk,
                         const_cast<InlineReader *>(this), timeout_ns, wopts,
                         cancel);
}

umx_err InlineReader::TryTake(void *dst, SampleMeta *meta_out) noexcept {
  if (!valid() || !dst) {
    return UMX_ERR_INVALID;
  }
  ZrSlotRing::SampleInfo info{};
  zeroring::ShmTakeStatus st = zeroring::ShmTakeStatus::kEmpty;
  if (!reader_.try_take_with_reclaim(
          dst, detail::DeadPredFor(ring_.contract()), &info, &st)) {
    return (st == zeroring::ShmTakeStatus::kBusy) ? UMX_ERR_EMPTY
                                                  : detail::MapZrTakeStatus(st);
  }
  detail::FillSampleMeta(info.seq, info.epoch, ring_.contract()->payload_size,
                         info.meta, meta_out);
  return UMX_OK;
}

}  // namespace umx
