#include <gtest/gtest.h>

#include <umx/node.h>
#include <umx/topic.h>
#include <umx/umx_c.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <vector>


namespace {

struct ImuV1 {
  static constexpr uint32_t kSchemaVersion = 1u;
  uint32_t seq_id;
  float accel[3];
};
UMX_ASSERT_WIRE_POD(ImuV1, 16);

struct ImuV2 {
  static constexpr uint32_t kSchemaVersion = 2u;
  uint32_t seq_id;
  float accel[3];
};
UMX_ASSERT_WIRE_POD(ImuV2, 16);

struct ImuNamed {
  static constexpr uint32_t kSchemaVersion = 3u;
  static constexpr const char *kTypeName = "umx.test.ImuNamed";
  uint64_t stamp_ticks;
  int32_t gyro_xyz[3];
  uint32_t flags;
};
UMX_ASSERT_WIRE_POD(ImuNamed, 24);

struct VarTelemetry {
  uint32_t device_id;
  uint32_t sample_count;
  int32_t samples[16];
};

}  // namespace

namespace umx {

template <>
struct Codec<VarTelemetry> {
  static constexpr Encoding kEncoding = Encoding::kUmxPod;
  static constexpr uint32_t kTypeHash = 0x77AA5511u;

  static size_t MaxEncodedSize(const VarTelemetry & /*msg*/) noexcept {
    // Deliberately generous upper bound (512 B) to exercise Shrink-on-Send!
    return 512u;
  }

  static bool Encode(const VarTelemetry &msg, void *dst, size_t cap,
                     uint32_t *out_len) noexcept {
    if (msg.sample_count > 16u) return false;
    const uint32_t needed =
        static_cast<uint32_t>(8u + msg.sample_count * sizeof(int32_t));
    if (cap < needed) return false;
    auto *p = static_cast<uint8_t *>(dst);
    ::memcpy(p, &msg.device_id, 4u);
    ::memcpy(p + 4u, &msg.sample_count, 4u);
    if (msg.sample_count > 0u) {
      ::memcpy(p + 8u, msg.samples, msg.sample_count * sizeof(int32_t));
    }
    *out_len = needed;
    return true;
  }

  static bool Decode(const void *src, size_t len,
                     VarTelemetry *out_msg) noexcept {
    if (!src || !out_msg || len < 8u) return false;
    const auto *p = static_cast<const uint8_t *>(src);
    uint32_t dev = 0u;
    uint32_t cnt = 0u;
    ::memcpy(&dev, p, 4u);
    ::memcpy(&cnt, p + 4u, 4u);
    if (cnt > 16u || len != 8u + cnt * sizeof(int32_t)) return false;
    out_msg->device_id = dev;
    out_msg->sample_count = cnt;
    if (cnt > 0u) {
      ::memcpy(out_msg->samples, p + 8u, cnt * sizeof(int32_t));
    }
    return true;
  }
};

}  // namespace umx

namespace {

std::string MakeUniqueDomain(const char *tag) {
  static std::atomic<uint32_t> counter{1u};
  char buf[64];
  std::snprintf(buf, sizeof(buf), "nt_%s_%u", tag,
                counter.fetch_add(1u, std::memory_order_relaxed));
  return std::string(buf);
}


// ============================================================================
// 1. TypeHash<T> compile-time determinism, C ABI parity, and mismatch detection
// ============================================================================

TEST(UmxNodeTest, TypeHashAndMismatchProtection) {
  constexpr uint32_t h1 = umx::TypeHash<ImuV1>();
  constexpr uint32_t h2 = umx::TypeHash<ImuV2>();
  constexpr uint32_t h_named = umx::TypeHash<ImuNamed>();

  ASSERT_NE(h1, 0u);
  ASSERT_NE(h2, 0u);
  ASSERT_NE(h1, h2);
  ASSERT_EQ(h_named, umx_type_hash("umx.test.ImuNamed", sizeof(ImuNamed),
                                   alignof(ImuNamed), 3u));

  const std::string dom = MakeUniqueDomain("type");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  const auto cfg = umx::TopicConfig::Broadcast(4u);
  const umx::Topic<ImuV1> kImuV1("/sensor/type_check", cfg);
  const umx::Topic<ImuV2> kImuV2("/sensor/type_check", cfg);

  auto pub = node.Advertise(kImuV1);
  ASSERT_TRUE(pub.valid());

  // Different schema version on same path must fail with UMX_ERR_TYPE_MISMATCH.
  auto bad_sub = node.Subscribe(kImuV2);
  ASSERT_FALSE(bad_sub.valid());
  ASSERT_EQ(bad_sub.error(), UMX_ERR_TYPE_MISMATCH);

  // Opening as BytesTopic on a fixed-size Topic<T> path -> UMX_ERR_MODE_MISMATCH.
  auto bad_bsub = node.SubscribeBytes("/sensor/type_check");
  ASSERT_FALSE(bad_bsub.valid());
  ASSERT_EQ(bad_bsub.error(), UMX_ERR_MODE_MISMATCH);

  // Matching type attaches cleanly.
  auto good_sub = node.Subscribe(kImuV1);
  ASSERT_TRUE(good_sub.valid());
}

// ============================================================================
// 2. Intra-process Pub/Sub, Loan<T>, History::kLatest, Domain Isolation & TSan
// ============================================================================

TEST(UmxNodeTest, IntraProcessPubSubLoanAndDomainIsolation) {
  const std::string dom_a = MakeUniqueDomain("domA");
  const std::string dom_b = MakeUniqueDomain("domB");

  umx::NodeOptions opts_a{};
  opts_a.domain = dom_a.c_str();
  opts_a.source_id = 42u;
  umx::Node node_a1(opts_a);
  umx::Node node_a2(opts_a);

  umx::NodeOptions opts_b{};
  opts_b.domain = dom_b.c_str();
  umx::Node node_b(opts_b);

  ASSERT_TRUE(node_a1 && node_a2 && node_b);

  umx::TopicConfig cfg = umx::TopicConfig::Broadcast(4u, umx::History::kLatest);
  cfg.enable_meta = true;
  const umx::Topic<ImuV1> kTopic("/imu/main", cfg);

  // Publish + Loan(Discard + Send) on node_a1, then close publisher before sub joins.
  {
    auto pub = node_a1.Advertise(kTopic);
    ASSERT_TRUE(pub);

    ImuV1 s0{10u, {1.0f, 2.0f, 3.0f}};
    ASSERT_EQ(pub.Publish(s0, 1000u, UMX_FLAG_KEYFRAME), UMX_OK);

    // Discarded loan must NOT be visible to subscribers.
    {
      auto discarded = pub.Loan();
      ASSERT_TRUE(discarded);
      discarded->seq_id = 999u;
      discarded.Discard();
    }

    // Committed loan becomes the latest History::kLatest sample.
    auto loan = pub.Loan();
    ASSERT_TRUE(loan);
    loan->seq_id = 20u;
    loan->accel[0] = 4.5f;
    loan->accel[1] = 5.5f;
    loan->accel[2] = 6.5f;
    ASSERT_EQ(loan.Send(2000u, 0u), UMX_OK);
  }

  // Late-joining subscriber on node_a2 sees the latest sample (seq_id=20)!
  auto sub_a = node_a2.Subscribe(kTopic);
  ASSERT_TRUE(sub_a);
  ASSERT_TRUE(sub_a.HasData());
  ImuV1 out{};
  umx::SampleMeta meta{};
  ASSERT_EQ(sub_a.TryRecv(&out, &meta), UMX_OK);
  ASSERT_EQ(out.seq_id, 20u);
  ASSERT_FLOAT_EQ(out.accel[0], 4.5f);
  ASSERT_EQ(meta.stamp_ns, 2000u);
  ASSERT_EQ(meta.source_id, 42u);

  // Domain B is strictly isolated: sees nothing on the same topic name.
  auto sub_b = node_b.Subscribe(kTopic);
  ASSERT_TRUE(sub_b);
  ASSERT_FALSE(sub_b.HasData());
  ASSERT_EQ(sub_b.TryRecv(&out), UMX_ERR_EMPTY);

  // Cross-thread blocking Recv() + concurrent Node::Advertise on same Node (TSan test).
  std::thread producer([&]() {
    auto p = node_a1.Advertise(kTopic);
    ASSERT_TRUE(p);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ImuV1 s{30u, {7.0f, 8.0f, 9.0f}};
    ASSERT_EQ(p.Publish(s, 3000u), UMX_OK);
  });
  std::thread concurrent_opener([&]() {
    auto p2 = node_a1.Advertise<ImuV1>("/imu/concurrent_tsan", cfg);
    ASSERT_TRUE(p2);
  });

  ASSERT_EQ(sub_a.Recv(&out, 500LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                       &meta),
            UMX_OK);
  ASSERT_EQ(out.seq_id, 30u);
  ASSERT_EQ(meta.stamp_ns, 3000u);

  producer.join();
  concurrent_opener.join();
}

// ============================================================================
// 3. TopicGroup<T> & Node::ListTopics prefix boundary + deadlock-free callback
// ============================================================================

TEST(UmxNodeTest, TopicGroupAndListTopicsPrefixBoundary) {
  const std::string dom = MakeUniqueDomain("grp");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node);

  const auto cfg = umx::TopicConfig::Broadcast(4u);
  const umx::TopicGroup<ImuV1> kImu("/sensor/imu", cfg);
  auto p0 = node.Advertise(kImu[0]);
  auto p1 = node.Advertise(kImu[1]);
  auto p_aux = node.Advertise(kImu["aux"]);
  // Decoy sibling sharing string prefix without path-segment boundary!
  auto p_decoy = node.Advertise<ImuV1>("/sensor/imu_raw", cfg);
  ASSERT_TRUE(p0 && p1 && p_aux && p_decoy);

  ASSERT_EQ(p0.Publish(ImuV1{100u, {1, 0, 0}}), UMX_OK);
  ASSERT_EQ(p1.Publish(ImuV1{101u, {0, 1, 0}}), UMX_OK);
  ASSERT_EQ(p_aux.Publish(ImuV1{102u, {0, 0, 1}}), UMX_OK);

  struct ListCtx {
    umx::Node *node;
    std::vector<std::string> found;
    int raw_sub_ok{0};
  } ctx{&node, {}, 0};

  const umx_err rc = node.ListTopics(
      "/sensor/imu",
      [](const umx::TopicInfo *info, void *raw) -> bool {
        auto *c = static_cast<ListCtx *>(raw);
        c->found.emplace_back(info->topic);
        // Verify calling SubscribeRaw inside ListTopics callback does NOT deadlock!
        auto rsub = c->node->SubscribeRaw(info->topic);
        if (rsub.valid() && rsub.HasData()) {
          ++c->raw_sub_ok;
        }
        return true;
      },
      &ctx);
  ASSERT_EQ(rc, UMX_OK);
  ASSERT_EQ(ctx.found.size(), 3u);
  ASSERT_EQ(ctx.raw_sub_ok, 3);

  bool saw_0 = false, saw_1 = false, saw_aux = false, saw_decoy = false;
  for (const auto &t : ctx.found) {
    if (t == "/sensor/imu/0") saw_0 = true;
    if (t == "/sensor/imu/1") saw_1 = true;
    if (t == "/sensor/imu/aux") saw_aux = true;
    if (t == "/sensor/imu_raw") saw_decoy = true;
  }
  ASSERT_TRUE(saw_0);
  ASSERT_TRUE(saw_1);
  ASSERT_TRUE(saw_aux);
  ASSERT_FALSE(saw_decoy);

  // Verify early stop when callback returns false.
  int early_count = 0;
  ASSERT_EQ(node.ListTopics(
                "/",
                [](const umx::TopicInfo * /*info*/, void *raw) -> bool {
                  ++(*static_cast<int *>(raw));
                  return false;
                },
                &early_count),
            UMX_OK);
  ASSERT_EQ(early_count, 1);
}

// ============================================================================
// 4. Static Zero-Heap Buffer Registration (MCU / RTOS Pattern)
// ============================================================================

TEST(UmxNodeTest, StaticBufferRegistration) {
  const std::string dom = MakeUniqueDomain("static");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node);

  // 1) Static kBroadcast Fixed-Size Topic<T> (SlotPubSubRingCore, 0 heap!)
  alignas(64) static uint8_t s_inline_buf[512];
  const umx::Topic<ImuV1> kMcuImu("/mcu/imu", umx::TopicConfig::Broadcast(4u));
  const size_t req_be = umx::Node::RequiredStaticBytes(kMcuImu);
  ASSERT_GT(req_be, 0u);
  ASSERT_LE(req_be, sizeof(s_inline_buf));

  ASSERT_EQ(node.RegisterStatic(kMcuImu, s_inline_buf, sizeof(s_inline_buf)),
            UMX_OK);
  ASSERT_EQ(node.RegisterStatic(kMcuImu, s_inline_buf, sizeof(s_inline_buf)),
            UMX_ERR_EXIST);

  auto pub = node.Advertise(kMcuImu);
  auto sub = node.Subscribe(kMcuImu);
  ASSERT_TRUE(pub && sub);
  ASSERT_EQ(pub.Publish(ImuV1{77u, {1.5f, 2.5f, 3.5f}}), UMX_OK);
  ImuV1 out{};
  ASSERT_EQ(sub.TryRecv(&out), UMX_OK);
  ASSERT_EQ(out.seq_id, 77u);

  // 2) Static kStream Variable-Length BytesTopic (MpmcRingCore + static reader pool)
  alignas(64) static uint8_t s_zc_buf[4096];
  const auto bcfg = umx::BytesTopicConfig::Stream(1024u, 16u);
  const size_t req_zc = umx::Node::RequiredStaticBytes(bcfg);
  ASSERT_GT(req_zc, 0u);
  ASSERT_LE(req_zc, sizeof(s_zc_buf));

  ASSERT_EQ(node.RegisterStaticBytes("/mcu/blob", s_zc_buf, sizeof(s_zc_buf),
                                     bcfg),
            UMX_OK);
  auto bpub = node.AdvertiseBytes("/mcu/blob", bcfg);
  auto bsub = node.SubscribeBytes("/mcu/blob", bcfg);
  ASSERT_TRUE(bpub && bsub);
  const char msg[] = "static_zc_ok";
  ASSERT_EQ(bpub.Publish(msg, sizeof(msg)), UMX_OK);
  umx::BytesView view;
  ASSERT_EQ(bsub.TryRecv(&view), UMX_OK);
  ASSERT_EQ(view.size(), sizeof(msg));
  ASSERT_EQ(::memcmp(view.data(), msg, sizeof(msg)), 0);
}

// ============================================================================
// 5. BytesPub/Sub + Codec<T> Zero-Extra-Copy + BytesView Outlives Node (ASan!)
// ============================================================================

TEST(UmxNodeTest, BytesCodecZeroExtraCopyAndViewOutlivesNode) {
  const std::string dom = MakeUniqueDomain("bytes");
  umx::BytesView surviving_view;

  {
    umx::NodeOptions opts{};
    opts.domain = dom.c_str();
    opts.source_id = 88u;
    umx::Node node(opts);
    ASSERT_TRUE(node);

    umx::BytesTopicConfig cfg = umx::BytesTopicConfig::Stream(2048u, 8u);
    cfg.enable_meta = true;
    const umx::BytesTopic kTel("/diag/telemetry", cfg,
                               umx::Codec<VarTelemetry>::kTypeHash);

    auto pub = node.AdvertiseBytesWithEncoding(
        kTel.path, kTel.config, umx::Codec<VarTelemetry>::kEncoding,
        kTel.type_hash);
    auto sub = node.SubscribeBytes(kTel);
    ASSERT_TRUE(pub && sub);

    // Publish 8 messages: MaxEncodedSize is 512 B (8*512=4096 > 2048 arena!),
    // so all 8 fitting simultaneously proves Shrink-on-Send works end-to-end!
    for (uint32_t i = 0; i < 8u; ++i) {
      VarTelemetry t{};
      t.device_id = 1000u + i;
      t.sample_count = 3u;
      t.samples[0] = static_cast<int32_t>(i);
      t.samples[1] = static_cast<int32_t>(i * 2);
      t.samples[2] = static_cast<int32_t>(i * 3);
      ASSERT_EQ(pub.PublishEncoded(t, 5000u + i), UMX_OK);
    }

    for (uint32_t i = 0; i < 7u; ++i) {
      VarTelemetry dec{};
      umx::SampleMeta meta{};
      ASSERT_EQ(sub.TryRecvDecoded(&dec, &meta), UMX_OK);
      ASSERT_EQ(dec.device_id, 1000u + i);
      ASSERT_EQ(dec.sample_count, 3u);
      ASSERT_EQ(dec.samples[2], static_cast<int32_t>(i * 3));
      ASSERT_EQ(meta.stamp_ns, 5000u + i);
      ASSERT_EQ(meta.source_id, 88u);
    }

    // Hold the 8th message as a raw BytesView while Node, pub, and sub are destroyed!
    ASSERT_EQ(sub.TryRecv(&surviving_view), UMX_OK);
    ASSERT_TRUE(surviving_view.valid());
  }

  // Node, publisher, and subscriber are all destroyed — BytesView MUST remain valid!
  VarTelemetry last{};
  ASSERT_TRUE(umx::Codec<VarTelemetry>::Decode(
      surviving_view.data(), surviving_view.size(), &last));
  ASSERT_EQ(last.device_id, 1007u);
  ASSERT_EQ(last.sample_count, 3u);
  ASSERT_EQ(last.samples[2], 21);
  surviving_view.Release();
  ASSERT_FALSE(surviving_view.valid());
}

// ============================================================================
// 6. Type-Erased RawPublisher / RawSubscriber Auto-Detection (Bridge Pattern)
// ============================================================================

TEST(UmxNodeTest, RawPubSubAutoDetectsFixedAndBytes) {
  const std::string dom = MakeUniqueDomain("raw");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node);

  // Fixed-size topic with custom flags
  umx::TopicConfig icfg = umx::TopicConfig::Broadcast(4u);
  icfg.enable_meta = true;
  auto ipub = node.Advertise<ImuV1>("/bridge/imu", icfg);
  ASSERT_TRUE(ipub);

  // Variable-length Bytes topic
  umx::BytesTopicConfig bcfg = umx::BytesTopicConfig::Stream(2048u);
  bcfg.enable_meta = true;
  auto bpub = node.AdvertiseBytesWithEncoding(
      "/bridge/image", bcfg, umx::Encoding::kProtobuf, 0xABCD1234u);
  ASSERT_TRUE(bpub);

  // RawSubscriber opens both WITHOUT knowing their types or payload kinds.
  auto rsub_inline = node.SubscribeRaw("/bridge/imu");
  auto rsub_zc = node.SubscribeRaw("/bridge/image");
  ASSERT_TRUE(rsub_inline && rsub_zc);

  ASSERT_EQ(rsub_inline.payload_kind(), umx::PayloadKind::kFixed);
  ASSERT_EQ(rsub_zc.payload_kind(), umx::PayloadKind::kBytes);

  const umx::TopicInfo info_i = rsub_inline.Info();
  ASSERT_STREQ(info_i.topic, "/bridge/imu");
  ASSERT_EQ(info_i.payload_kind, umx::PayloadKind::kFixed);
  ASSERT_EQ(info_i.type_hash, umx::TypeHash<ImuV1>());
  ASSERT_EQ(info_i.payload_size, sizeof(ImuV1));
  ASSERT_EQ(info_i.active_pubs, 1u);
  ASSERT_EQ(info_i.active_subs, 1u);

  const umx::TopicInfo info_z = rsub_zc.Info();
  ASSERT_STREQ(info_z.topic, "/bridge/image");
  ASSERT_EQ(info_z.payload_kind, umx::PayloadKind::kBytes);
  ASSERT_EQ(info_z.encoding, umx::Encoding::kProtobuf);
  ASSERT_EQ(info_z.type_hash, 0xABCD1234u);

  // Publish on fixed-size channel with UMX_FLAG_REMOTE.
  const ImuV1 sample{555u, {1.0f, -2.0f, 3.0f}};
  ASSERT_EQ(ipub.Publish(sample, 12345u, UMX_FLAG_REMOTE), UMX_OK);

  // Buffer too small -> UMX_ERR_NO_MEM + exact payload_len reported, sample preserved!
  uint8_t tiny[4]{};
  umx::SampleMeta meta{};
  ASSERT_EQ(rsub_inline.TryRecv(tiny, sizeof(tiny), &meta), UMX_ERR_NO_MEM);
  ASSERT_EQ(meta.payload_len, sizeof(ImuV1));

  // TryRecvView on PayloadKind::kFixed returns UMX_ERR_UNSUPPORTED.
  umx::BytesView bv;
  ASSERT_EQ(rsub_inline.TryRecvView(&bv), UMX_ERR_UNSUPPORTED);

  // Retry with full buffer succeeds and preserves UMX_FLAG_REMOTE.
  ImuV1 raw_out{};
  ASSERT_EQ(rsub_inline.TryRecv(&raw_out, sizeof(raw_out), &meta), UMX_OK);
  ASSERT_EQ(raw_out.seq_id, 555u);
  ASSERT_EQ(meta.flags, UMX_FLAG_REMOTE);
  ASSERT_EQ(meta.stamp_ns, 12345u);

  // Publish variable-length frames on BytesTopic and read both via TryRecvView and TryRecv.
  const char frame1[] = "zero_copy_bridge_frame_1";
  const char frame2[] = "copy_bridge_frame_2";
  ASSERT_EQ(bpub.Publish(frame1, sizeof(frame1), 7001u, UMX_FLAG_KEYFRAME),
            UMX_OK);
  ASSERT_EQ(bpub.Publish(frame2, sizeof(frame2), 7002u, 0u), UMX_OK);

  ASSERT_EQ(rsub_zc.TryRecvView(&bv), UMX_OK);
  ASSERT_EQ(bv.size(), sizeof(frame1));
  ASSERT_EQ(::memcmp(bv.data(), frame1, sizeof(frame1)), 0);
  ASSERT_EQ(bv.meta().flags, UMX_FLAG_KEYFRAME);
  bv.Release();

  char copy_buf[64]{};
  ASSERT_EQ(rsub_zc.TryRecv(copy_buf, sizeof(copy_buf), &meta), UMX_OK);
  ASSERT_EQ(meta.payload_len, sizeof(frame2));
  ASSERT_STREQ(copy_buf, frame2);

  // Non-existent topic returns UMX_ERR_NOT_FOUND.
  auto missing = node.SubscribeRaw("/bridge/does_not_exist");
  ASSERT_FALSE(missing.valid());
  ASSERT_EQ(missing.error(), UMX_ERR_NOT_FOUND);
}

// ============================================================================
// 7. Default 0-Byte Bare Payload & Multi-Slot Variable-Length kBroadcast
// ============================================================================

TEST(UmxNodeTest, DefaultZeroMetadataBarePayloadAndMultiSlotVarLenBroadcast) {
  const std::string dom = MakeUniqueDomain("bare_var");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  opts.source_id = 99u;
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  // 1) Default TopicConfig has enable_meta == false -> strictly smaller static RAM
  const umx::TopicConfig bare_cfg = umx::TopicConfig::Broadcast(8u);
  umx::TopicConfig meta_cfg = bare_cfg;
  meta_cfg.enable_meta = true;

  const size_t bare_bytes = umx::Node::RequiredStaticBytes<ImuV1>(bare_cfg);
  const size_t meta_bytes = umx::Node::RequiredStaticBytes<ImuV1>(meta_cfg);
  ASSERT_LT(bare_bytes, meta_bytes);
  // 8 slots * 16B payload + 8 * 4B version + 64B header = 224B!
  ASSERT_LE(bare_bytes, 256u);

  auto pub = node.Advertise<ImuV1>("/bare/imu", bare_cfg);
  auto sub = node.Subscribe<ImuV1>("/bare/imu", bare_cfg);
  ASSERT_TRUE(pub.valid() && sub.valid());
  ASSERT_EQ(pub.Publish(ImuV1{123u, {1.0f, 2.0f, 3.0f}}, 9999ULL,
                        UMX_FLAG_KEYFRAME),
            UMX_OK);
  ImuV1 out{};
  umx::SampleMeta meta{};
  ASSERT_EQ(sub.TryRecv(&out, &meta), UMX_OK);
  ASSERT_EQ(out.seq_id, 123u);
  ASSERT_EQ(meta.payload_len, sizeof(ImuV1));
  ASSERT_EQ(meta.stamp_ns, 0u);
  ASSERT_EQ(meta.source_id, 0u);
  ASSERT_EQ(meta.flags, 0u);

  // 2) kBroadcast BytesTopic (SlotPubSubRingCore VarLen): packs many small frames
  //    densely AND supports occasional multi-slot large bursts in the same arena!
  const umx::BytesTopic kVar("/bare/varlen",
                             umx::BytesTopicConfig::Broadcast(1024u, 8u));

  auto vpub = node.AdvertiseBytes(kVar);
  auto vsub = node.SubscribeBytes(kVar);
  ASSERT_TRUE(vpub.valid() && vsub.valid());

  // Pack 12 small 10-byte frames (1 granule each -> 12/32 granules) + 1 large
  // 300-byte multi-slot frame (10 granules -> 22/32 granules), zero drops!
  for (uint32_t i = 0; i < 12u; ++i) {
    char small_msg[10]{};
    std::snprintf(small_msg, sizeof(small_msg), "sm_%02u", i);
    ASSERT_EQ(vpub.Publish(small_msg, sizeof(small_msg)), UMX_OK);
  }
  uint8_t large_msg[300];
  for (size_t i = 0; i < sizeof(large_msg); ++i) {
    large_msg[i] = static_cast<uint8_t>((i * 7u + 3u) & 0xFFu);
  }
  {
    // Max VarLen frame in 32*32B=1024B SlotPubSubRingCore is (32/2)*32 - 4 = 508B.
    ASSERT_FALSE(vpub.Loan(512u).valid());
    auto loan = vpub.Loan(480u);  // Exercise Loan + Shrink-on-Send!
    ASSERT_TRUE(loan.valid());
    std::memcpy(loan.bytes(), large_msg, sizeof(large_msg));
    ASSERT_EQ(loan.Send(sizeof(large_msg)), UMX_OK);
  }

  for (uint32_t i = 0; i < 12u; ++i) {
    umx::BytesView v;
    ASSERT_EQ(vsub.TryRecv(&v), UMX_OK);
    ASSERT_EQ(v.size(), 10u);
    char expected[10]{};
    std::snprintf(expected, sizeof(expected), "sm_%02u", i);
    ASSERT_EQ(std::memcmp(v.data(), expected, 10u), 0);
  }
  {
    umx::BytesView v;
    ASSERT_EQ(vsub.TryRecv(&v), UMX_OK);
    ASSERT_EQ(v.size(), sizeof(large_msg));
    ASSERT_EQ(std::memcmp(v.data(), large_msg, sizeof(large_msg)), 0);
  }
  ASSERT_EQ(vsub.dropped_count(), 0u);
}

// ============================================================================
// 8. TopicMode Contract & iceoryx2-Style Relaxed Minimum-Capability Matching
// ============================================================================

TEST(UmxNodeTest, TopicModeContractAndRelaxedSubscriberMatching) {
  const std::string dom = MakeUniqueDomain("mode_match");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  const auto bc_cfg = umx::TopicConfig::Broadcast(4u);
  auto pub = node.Advertise<ImuV1>("/mode/bc_topic", bc_cfg);
  ASSERT_TRUE(pub.valid());

  // 2nd Publisher with mismatched TopicMode -> UMX_ERR_MODE_MISMATCH
  auto bad_pub1 =
      node.Advertise<ImuV1>("/mode/bc_topic", umx::TopicConfig::Stream(4u));
  ASSERT_FALSE(bad_pub1.valid());
  ASSERT_EQ(bad_pub1.error(), UMX_ERR_MODE_MISMATCH);

  // 2nd Publisher demanding enable_meta on a bare channel -> UMX_ERR_MODE_MISMATCH
  umx::TopicConfig meta_cfg = bc_cfg;
  meta_cfg.enable_meta = true;
  auto bad_pub2 = node.Advertise<ImuV1>("/mode/bc_topic", meta_cfg);
  ASSERT_FALSE(bad_pub2.valid());
  ASSERT_EQ(bad_pub2.error(), UMX_ERR_MODE_MISMATCH);

  // Subscriber demanding TopicMode::kQueue on an existing kBroadcast channel -> MODE_MISMATCH
  auto bad_sub1 =
      node.Subscribe<ImuV1>("/mode/bc_topic", umx::TopicConfig::Queue(4u));
  ASSERT_FALSE(bad_sub1.valid());
  ASSERT_EQ(bad_sub1.error(), UMX_ERR_MODE_MISMATCH);

  // Requesting OverflowMode::kBackpressure or group_id != 0 on kBroadcast -> MODE_MISMATCH
  umx::SubscribeOptions bp_opts{};
  bp_opts.overflow = umx::OverflowMode::kBackpressure;
  auto bad_sub2 = node.Subscribe<ImuV1>("/mode/bc_topic", bc_cfg, bp_opts);
  ASSERT_FALSE(bad_sub2.valid());
  ASSERT_EQ(bad_sub2.error(), UMX_ERR_MODE_MISMATCH);

  umx::SubscribeOptions grp_opts{};
  grp_opts.group_id = 10u;
  auto bad_sub3 = node.Subscribe<ImuV1>("/mode/bc_topic", bc_cfg, grp_opts);
  ASSERT_FALSE(bad_sub3.valid());
  ASSERT_EQ(bad_sub3.error(), UMX_ERR_MODE_MISMATCH);

  // iceoryx2-style relaxed subscriber attach: bare node.Subscribe<ImuV1>("/path")
  // (default kBroadcast, depth=8, enable_meta=false) attaches cleanly to an
  // existing kStream / kQueue topic with depth=32, enable_meta=true, Exportable!
  umx::TopicConfig rich_stream = umx::TopicConfig::Stream(32u);
  rich_stream.enable_meta = true;
  rich_stream.scope = umx::Scope::kExportable;
  auto spub = node.Advertise<ImuV1>("/mode/rich_stream", rich_stream);
  ASSERT_TRUE(spub.valid());

  auto bare_sub = node.Subscribe<ImuV1>("/mode/rich_stream");
  ASSERT_TRUE(bare_sub.valid());
  ASSERT_EQ(spub.Publish(ImuV1{88u, {1, 2, 3}}, 4321u), UMX_OK);
  ImuV1 got{};
  umx::SampleMeta got_meta{};
  ASSERT_EQ(bare_sub.TryRecv(&got, &got_meta), UMX_OK);
  ASSERT_EQ(got.seq_id, 88u);
  ASSERT_EQ(got_meta.stamp_ns, 4321u);
}

// ============================================================================
// 9. TopicConfig::Watch() Preset & Runtime Mixing of TryRecv + TryRecvLatest
// ============================================================================

TEST(UmxNodeTest, WatchPresetAndRuntimeTryRecvTryRecvLatestMixing) {
  const std::string dom = MakeUniqueDomain("watch_mix");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  // 1) TopicConfig::Watch() 2-slot double-buffered state preset
  const umx::Topic<ImuV1> kWatch("/state/pose", umx::TopicConfig::Watch());
  auto wpub = node.Advertise(kWatch);
  auto wsub = node.Subscribe(kWatch);
  ASSERT_TRUE(wpub && wsub);
  for (uint32_t i = 1u; i <= 50u; ++i) {
    ASSERT_EQ(wpub.Publish(ImuV1{i, {0.5f * i, 0.0f, 0.0f}}), UMX_OK);
  }
  ImuV1 wout{};
  ASSERT_EQ(wsub.TryRecvLatest(&wout), UMX_OK);
  ASSERT_EQ(wout.seq_id, 50u);
  ASSERT_EQ(wsub.TryRecv(&wout), UMX_ERR_EMPTY);

  // 2) Runtime mixing of TryRecv and TryRecvLatest on the SAME subscriber
  //    across both TopicMode::kBroadcast and TopicMode::kStream!
  for (int m = 0; m < 2; ++m) {
    const umx::TopicMode mode =
        (m == 0) ? umx::TopicMode::kBroadcast : umx::TopicMode::kStream;
    const std::string tpath =
        (m == 0) ? "/mix/fixed_bc" : "/mix/fixed_stream";
    umx::TopicConfig fcfg{8u, mode, umx::History::kNone, umx::Scope::kProcess,
                          false};
    auto fpub = node.Advertise<ImuV1>(tpath.c_str(), fcfg);
    auto fsub = node.Subscribe<ImuV1>(tpath.c_str(), fcfg);
    auto rsub = node.SubscribeRaw(tpath.c_str());
    ASSERT_TRUE(fpub && fsub && rsub);

    for (uint32_t i = 1u; i <= 5u; ++i) {
      ASSERT_EQ(fpub.Publish(ImuV1{i, {0, 0, 0}}), UMX_OK);
    }
    // FIFO TryRecv gets 1, then TryRecvLatest jumps to 5 (skipping 2,3,4 -> 3 drops),
    // then next publish 6 is read sequentially via TryRecv!
    ImuV1 v{};
    ASSERT_EQ(fsub.TryRecv(&v), UMX_OK);
    ASSERT_EQ(v.seq_id, 1u);
    ASSERT_EQ(fsub.TryRecvLatest(&v), UMX_OK);
    ASSERT_EQ(v.seq_id, 5u);
    ASSERT_EQ(fsub.dropped_count(), 3u);
    ASSERT_EQ(fsub.TryRecv(&v), UMX_ERR_EMPTY);

    ASSERT_EQ(rsub.TryRecvLatest(&v, sizeof(v)), UMX_OK);
    ASSERT_EQ(v.seq_id, 5u);

    ASSERT_EQ(fpub.Publish(ImuV1{6u, {0, 0, 0}}), UMX_OK);
    ASSERT_EQ(fsub.TryRecv(&v), UMX_OK);
    ASSERT_EQ(v.seq_id, 6u);

    // BytesSubscriber runtime mixing of TryRecv & TryRecvLatest
    const std::string bpath =
        (m == 0) ? "/mix/bytes_bc" : "/mix/bytes_stream";
    umx::BytesTopicConfig bcfg{4096u, 32u, 0u, mode, umx::History::kNone,
                               umx::Scope::kProcess, false};
    auto bpub = node.AdvertiseBytes(bpath.c_str(), bcfg);
    auto bsub = node.SubscribeBytes(bpath.c_str(), bcfg);
    ASSERT_TRUE(bpub && bsub);

    for (uint32_t i = 10u; i <= 13u; ++i) {
      ASSERT_EQ(bpub.Publish(&i, sizeof(i)), UMX_OK);
    }
    umx::BytesView bv;
    ASSERT_EQ(bsub.TryRecv(&bv), UMX_OK);
    uint32_t got_u = 0u;
    std::memcpy(&got_u, bv.data(), sizeof(got_u));
    ASSERT_EQ(got_u, 10u);
    bv.Release();

    ASSERT_EQ(bsub.TryRecvLatest(&bv), UMX_OK);
    std::memcpy(&got_u, bv.data(), sizeof(got_u));
    ASSERT_EQ(got_u, 13u);
    bv.Release();
    ASSERT_EQ(bsub.dropped_count(), 2u);
  }
}

}  // namespace
