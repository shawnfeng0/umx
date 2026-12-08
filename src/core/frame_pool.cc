#include <umx/frame_pool.h>

#include <string.h>
#include <new>
#include <utility>

#include "core/zr_common.h"

namespace umx {

namespace {

using detail::ZrFramePool;
using detail::kUmxEnvelopeBytes;

bool BuildZrFrameOptions(const FramePoolConfig &cfg,
                         zeroring::ShmFramePoolOptions *out) noexcept {
  if (cfg.frame_bytes == 0u || cfg.frame_bytes > ZrFramePool::kMaxFrameBytes) {
    return false;
  }
  if (cfg.slot_count < ZrFramePool::kMinSlots ||
      cfg.slot_count > kMaxFramePoolSlots) {
    return false;
  }
  if (!detail::IsPow2(cfg.payload_align) || cfg.payload_align < 8u ||
      cfg.payload_align > 128u) {
    return false;
  }
  if (cfg.max_subscribers == 0u ||
      cfg.max_subscribers > kMaxFramePoolSubscribers) {
    return false;
  }

  out->frame_bytes = cfg.frame_bytes;
  out->slot_count = cfg.slot_count;
  out->payload_align = cfg.payload_align;
  out->max_readers = cfg.max_subscribers;
  return true;
}

ZrFramePool AttachPoolEngine(const FramePool &pool) noexcept {
  if (!pool.valid() || pool.size() <= kUmxEnvelopeBytes) {
    return {};
  }
  return ZrFramePool::AttachExisting(pool.base() + kUmxEnvelopeBytes,
                                     pool.size() - kUmxEnvelopeBytes);
}

bool FramePoolReaderHasDataThunk(void *ctx) noexcept {
  return static_cast<const FramePoolReader *>(ctx)->HasData();
}

}  // namespace

// ============================================================================
// FramePool
// ============================================================================

size_t FramePool::RequiredBytes(const FramePoolConfig &cfg) noexcept {
  zeroring::ShmFramePoolOptions zopt{};
  if (!BuildZrFrameOptions(cfg, &zopt)) {
    return 0u;
  }
  const size_t eng = ZrFramePool::RequiredBufferBytes(zopt);
  if (eng == 0u) return 0u;
  return kUmxEnvelopeBytes + eng;
}

umx_err FramePool::Init(RegionView region, const FramePoolConfig &cfg,
                        bool was_abandoned) noexcept {
  const size_t req_align = cfg.payload_align > 64u ? cfg.payload_align : 64u;
  if (!region.valid() ||
      (reinterpret_cast<uintptr_t>(region.data) & (req_align - 1u)) != 0u) {
    return UMX_ERR_INVALID;
  }

  zeroring::ShmFramePoolOptions zopt{};
  if (!BuildZrFrameOptions(cfg, &zopt)) {
    return UMX_ERR_INVALID;
  }
  const size_t eng_req = ZrFramePool::RequiredBufferBytes(zopt);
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

  auto zr = ZrFramePool::CreateInPlace(region.data + kUmxEnvelopeBytes,
                                       region.size - kUmxEnvelopeBytes, zopt,
                                       bump_epoch);
  if (!zr.valid()) {
    return UMX_ERR_INVALID;
  }

  const auto *zhdr = reinterpret_cast<const zeroring::detail::ShmHeader *>(
      region.data + kUmxEnvelopeBytes);
  const auto snap = zr.inspect();

  ::memset(contract, 0, sizeof(ChannelContractHeader));
  contract->magic = kChannelMagic;
  contract->protocol_version = kChannelProtocolVersion;
  contract->capability_flags = 0u;
  contract->channel_mode = static_cast<uint8_t>(ChannelMode::kFramePool);
  contract->encoding = static_cast<uint8_t>(cfg.encoding);
  contract->scope = static_cast<uint8_t>(cfg.scope);
  contract->overflow_policy =
      static_cast<uint8_t>(OverflowPolicy::kOverwriteOldest);
  contract->durability = static_cast<uint8_t>(cfg.durability);
  contract->retention_policy = static_cast<uint8_t>(RetentionPolicy::kDefault);
  contract->type_hash = cfg.type_hash;
  contract->payload_size = cfg.frame_bytes;
  contract->payload_align = cfg.payload_align;
  contract->queue_depth = cfg.slot_count;
  contract->physical_slots = cfg.slot_count;
  contract->slot_stride = 0u;
  contract->slot_payload_off = 0u;
  contract->ring_offset = 0u;
  contract->pool_offset =
      static_cast<uint64_t>(kUmxEnvelopeBytes + zhdr->data_offset);
  contract->total_bytes = static_cast<uint64_t>(total_req);
  contract->consumer_table_offset = 0u;
  contract->consumer_table_slots = 0u;

  detail::InitHotEnvelope(hot, snap.epoch);
  hot->ready_flag.store(1u, std::memory_order_release);

  base_ = region.data;
  size_ = region.size;
  contract_ = contract;
  hot_ = hot;
  return UMX_OK;
}

umx_err FramePool::Attach(RegionView region,
                          const FramePoolConfig &expected_cfg) noexcept {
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
  if (contract->channel_mode != static_cast<uint8_t>(ChannelMode::kFramePool)) {
    return UMX_ERR_QOS_MISMATCH;
  }
  if (region.size < contract->total_bytes) {
    return UMX_ERR_CORRUPTED;
  }

  auto zr = ZrFramePool::AttachExisting(region.data + kUmxEnvelopeBytes,
                                        region.size - kUmxEnvelopeBytes);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }

  const auto *zhdr = reinterpret_cast<const zeroring::detail::ShmHeader *>(
      region.data + kUmxEnvelopeBytes);
  const auto snap = zr.inspect();
  if (contract->payload_size != snap.frame_bytes ||
      contract->physical_slots != snap.slot_count ||
      contract->pool_offset != kUmxEnvelopeBytes + zhdr->data_offset ||
      contract->total_bytes != kUmxEnvelopeBytes + zhdr->total_bytes) {
    return UMX_ERR_CORRUPTED;
  }

  if ((expected_cfg.type_hash != 0u &&
       contract->type_hash != expected_cfg.type_hash) ||
      (expected_cfg.frame_bytes != 0u &&
       contract->payload_size != expected_cfg.frame_bytes)) {
    return UMX_ERR_TYPE_MISMATCH;
  }

  if (expected_cfg.slot_count != 0u) {
    if (contract->physical_slots != expected_cfg.slot_count ||
        contract->durability !=
            static_cast<uint8_t>(expected_cfg.durability)) {
      return UMX_ERR_QOS_MISMATCH;
    }
  }

  base_ = region.data;
  size_ = region.size;
  contract_ = contract;
  hot_ = hot;
  return UMX_OK;
}

uint32_t FramePool::SubscriberCount() const noexcept {
  auto zr = AttachPoolEngine(*this);
  return zr.valid() ? zr.inspect().active_readers : 0u;
}

uint32_t FramePool::PublisherCount() const noexcept {
  auto zr = AttachPoolEngine(*this);
  return zr.valid() ? zr.inspect().active_writers : 0u;
}

uint32_t FramePool::Epoch() const noexcept {
  auto zr = AttachPoolEngine(*this);
  return zr.valid() ? zr.inspect().epoch : 0u;
}

uint32_t FramePool::ReclaimStaleEndpoints() noexcept {
  auto zr = AttachPoolEngine(*this);
  if (!zr.valid()) return 0u;
  return zr.reclaim_stale_owners(detail::OsProcessDeadPred{});
}

uint32_t FramePool::ReclaimOwner(uint32_t dead_owner_id) noexcept {
  auto zr = AttachPoolEngine(*this);
  if (!zr.valid()) return 0u;
  return zr.reclaim_owner(dead_owner_id);
}

// ============================================================================
// FramePoolLoan
// ============================================================================

FramePoolLoan::FramePoolLoan(FramePoolLoan &&other) noexcept
    : pool_(other.pool_),
      res_(std::move(other.res_)),
      source_id_(other.source_id_) {
  other.pool_ = FramePool{};
  other.source_id_ = 0u;
}

FramePoolLoan &FramePoolLoan::operator=(FramePoolLoan &&other) noexcept {
  if (this != &other) {
    Discard();
    pool_ = other.pool_;
    res_ = std::move(other.res_);
    source_id_ = other.source_id_;
    other.pool_ = FramePool{};
    other.source_id_ = 0u;
  }
  return *this;
}

umx_err FramePoolLoan::Send(uint32_t actual_len, uint64_t stamp_ns,
                            uint16_t flags) noexcept {
  if (!res_.valid() || !pool_.valid() || actual_len == 0u ||
      actual_len > res_.capacity()) {
    return UMX_ERR_INVALID;
  }
  const uint64_t now_ns = pal::MonotonicTimeNs();
  detail::UmxZrMeta meta{};
  meta.published_ns = now_ns;
  meta.stamp_ns = (stamp_ns != 0u) ? stamp_ns : now_ns;
  meta.source_id = source_id_;
  meta.flags = flags;

  const ChannelContractHeader *contract = pool_.contract();
  ChannelHotHeader *hot = pool_.hot();
  const bool ok = res_.commit(actual_len, meta);
  pool_ = FramePool{};
  if (!ok) {
    return UMX_ERR_CORRUPTED;
  }
  detail::NotifyAfterPublish(contract, hot);
  return UMX_OK;
}

void FramePoolLoan::Discard() noexcept {
  if (res_.valid()) {
    res_.cancel();
  }
  pool_ = FramePool{};
}

// ============================================================================
// FramePoolView
// ============================================================================

FramePoolView::FramePoolView(FramePoolView &&other) noexcept
    : view_(std::move(other.view_)), meta_(other.meta_) {
  other.meta_ = SampleMeta{};
}

FramePoolView &FramePoolView::operator=(FramePoolView &&other) noexcept {
  if (this != &other) {
    Release();
    view_ = std::move(other.view_);
    meta_ = other.meta_;
    other.meta_ = SampleMeta{};
  }
  return *this;
}

void FramePoolView::Release() noexcept {
  if (view_.valid()) {
    view_.release();
  }
  meta_ = SampleMeta{};
}

// ============================================================================
// FramePoolWriter
// ============================================================================

FramePoolWriter::FramePoolWriter(FramePoolWriter &&other) noexcept
    : pool_(other.pool_),
      writer_(std::move(other.writer_)),
      source_id_(other.source_id_) {
  other.pool_ = FramePool{};
  other.source_id_ = 0u;
}

FramePoolWriter &FramePoolWriter::operator=(FramePoolWriter &&other) noexcept {
  if (this != &other) {
    Close();
    pool_ = other.pool_;
    writer_ = std::move(other.writer_);
    source_id_ = other.source_id_;
    other.pool_ = FramePool{};
    other.source_id_ = 0u;
  }
  return *this;
}

umx_err FramePoolWriter::Bind(const FramePool &pool,
                              uint32_t source_id) noexcept {
  Close();
  if (!pool.valid()) {
    return UMX_ERR_INVALID;
  }
  auto zr = AttachPoolEngine(pool);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }
  if (!writer_.bind(zr, detail::CurrentOsPid())) {
    return UMX_ERR_INVALID;
  }
  pool_ = pool;
  source_id_ = source_id;
  return UMX_OK;
}

void FramePoolWriter::Close() noexcept {
  writer_.close();
  pool_ = FramePool{};
  source_id_ = 0u;
}

umx_err FramePoolWriter::LoanFrame(FramePoolLoan *out_loan) noexcept {
  if (!valid() || !out_loan) {
    return UMX_ERR_INVALID;
  }
  out_loan->Discard();
  auto res = writer_.try_reserve();
  if (!res.valid()) {
    const bool cross_proc =
        pool_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
    if (cross_proc && pool_.ReclaimStaleEndpoints() > 0u) {
      res = writer_.try_reserve();
    }
    if (!res.valid()) {
      return UMX_ERR_BUSY;
    }
  }
  out_loan->pool_ = pool_;
  out_loan->res_ = std::move(res);
  out_loan->source_id_ = source_id_;
  return UMX_OK;
}

umx_err FramePoolWriter::Publish(const void *data, uint32_t len,
                                 uint64_t stamp_ns, uint16_t flags) noexcept {
  if (!valid() || !data || len == 0u || len > pool_.FrameBytes()) {
    return UMX_ERR_INVALID;
  }
  FramePoolLoan loan;
  const umx_err lrc = LoanFrame(&loan);
  if (lrc != UMX_OK) {
    return lrc;
  }
  ::memcpy(loan.data(), data, len);
  return loan.Send(len, stamp_ns, flags);
}

// ============================================================================
// FramePoolReader
// ============================================================================

FramePoolReader::FramePoolReader(FramePoolReader &&other) noexcept
    : pool_(other.pool_), reader_(std::move(other.reader_)) {
  other.pool_ = FramePool{};
}

FramePoolReader &FramePoolReader::operator=(FramePoolReader &&other) noexcept {
  if (this != &other) {
    Close();
    pool_ = other.pool_;
    reader_ = std::move(other.reader_);
    other.pool_ = FramePool{};
  }
  return *this;
}

umx_err FramePoolReader::Bind(const FramePool &pool, ConsumePolicy policy,
                              uint32_t owner_id) noexcept {
  Close();
  if (!pool.valid()) {
    return UMX_ERR_INVALID;
  }
  auto zr = AttachPoolEngine(pool);
  if (!zr.valid()) {
    return UMX_ERR_CORRUPTED;
  }

  const bool is_tl = pool.contract()->durability ==
                     static_cast<uint8_t>(Durability::kTransientLocal);
  const auto zstart = is_tl ? zeroring::SubscribeStart::kLatestSample
                            : zeroring::SubscribeStart::kTail;
  const auto zpol = detail::ToZrConsume(policy);
  const uint32_t eff_owner =
      (owner_id != 0u) ? owner_id : detail::CurrentOsPid();

  if (!reader_.bind(zr, zstart, zpol, eff_owner)) {
    if (zr.reclaim_stale_owners(detail::DeadPredFor(pool.contract())) == 0u ||
        !reader_.bind(zr, zstart, zpol, eff_owner)) {
      return UMX_ERR_BUSY;
    }
  }

  pool_ = pool;
  return UMX_OK;
}

void FramePoolReader::Close() noexcept {
  reader_.close();
  pool_ = FramePool{};
}

bool FramePoolReader::HasData() const noexcept {
  return valid() && reader_.has_data();
}

WaitChannelItem FramePoolReader::MakeWaitItem() const noexcept {
  WaitChannelItem item{};
  if (valid()) {
    item.hot = pool_.hot();
    item.pred = &FramePoolReaderHasDataThunk;
    item.ctx = const_cast<FramePoolReader *>(this);
    item.shared =
        pool_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
  }
  return item;
}

umx_err FramePoolReader::WaitForData(
    int64_t timeout_ns, const std::atomic<bool> *cancel) const noexcept {
  if (!valid()) {
    return UMX_ERR_INVALID;
  }
  WakeOptions wopts{};
  wopts.shared =
      pool_.contract()->scope != static_cast<uint8_t>(Scope::kProcess);
  return WaitChannelBell(pool_.hot(), &FramePoolReaderHasDataThunk,
                         const_cast<FramePoolReader *>(this), timeout_ns, wopts,
                         cancel);
}

umx_err FramePoolReader::TryTakeView(FramePoolView *out_view) noexcept {
  if (!valid() || !out_view) {
    return UMX_ERR_INVALID;
  }
  out_view->Release();

  zeroring::ShmTakeStatus st = zeroring::ShmTakeStatus::kEmpty;
  auto zv = reader_.try_take(&st);
  if (!zv.valid()) {
    return detail::MapZrTakeStatus(st);
  }

  detail::FillSampleMeta(zv.seq(), zv.epoch(), zv.size(), zv.meta(),
                         &out_view->meta_);
  out_view->view_ = std::move(zv);
  return UMX_OK;
}

}  // namespace umx
