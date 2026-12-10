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

  EXPECT_NE(h1, 0u);
  EXPECT_NE(h2, 0u);
  EXPECT_NE(h1, h2);
  EXPECT_EQ(h_named, umx_type_hash("umx.test.ImuNamed", sizeof(ImuNamed),
                                   alignof(ImuNamed), 3u));

  const std::string dom = MakeUniqueDomain("type");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  umx::TopicQos qos{};
  qos.scope = umx::Scope::kProcess;
  qos.queue_depth = 4u;

  const umx::Topic<ImuV1> kImuV1("/sensor/type_check", qos);
  const umx::Topic<ImuV2> kImuV2("/sensor/type_check", qos);

  auto pub = node.Advertise(kImuV1);
  ASSERT_TRUE(pub.valid());

  // Different schema version on same path must fail with UMX_ERR_TYPE_MISMATCH.
  auto bad_sub = node.Subscribe(kImuV2);
  EXPECT_FALSE(bad_sub.valid());
  EXPECT_EQ(bad_sub.error(), UMX_ERR_TYPE_MISMATCH);

  // Opening as BytesTopic (ZeroCopyRing) on an InlineRing path -> QOS_MISMATCH.
  umx::BytesTopicQos bqos{};
  bqos.scope = umx::Scope::kProcess;
  auto bad_bsub = node.SubscribeBytes("/sensor/type_check", bqos);
  EXPECT_FALSE(bad_bsub.valid());
  EXPECT_EQ(bad_bsub.error(), UMX_ERR_QOS_MISMATCH);

  // Matching type attaches cleanly.
  auto good_sub = node.Subscribe(kImuV1);
  EXPECT_TRUE(good_sub.valid());
}

// ============================================================================
// 2. Intra-process Pub/Sub, Loan<T>, TransientLocal, Domain Isolation & TSan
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

  umx::TopicQos qos{};
  qos.scope = umx::Scope::kProcess;
  qos.queue_depth = 4u;
  qos.durability = umx::Durability::kTransientLocal;
  qos.enable_meta = true;
  const umx::Topic<ImuV1> kTopic("/imu/main", qos);

  // Publish + Loan(Discard + Send) on node_a1, then close publisher before sub joins.
  {
    auto pub = node_a1.Advertise(kTopic);
    ASSERT_TRUE(pub);

    ImuV1 s0{10u, {1.0f, 2.0f, 3.0f}};
    ASSERT_EQ(pub.Publish(s0, 1000u, UMX_FLAG_KEYFRAME), UMX_OK);

    // Discarded loan must NOT be visible to subscribers.
    {
      auto discarded = pub.LoanSample();
      ASSERT_TRUE(discarded);
      discarded->seq_id = 999u;
      discarded.Discard();
    }

    // Committed loan becomes the latest TransientLocal sample.
    auto loan = pub.LoanSample();
    ASSERT_TRUE(loan);
    loan->seq_id = 20u;
    loan->accel[0] = 4.5f;
    loan->accel[1] = 5.5f;
    loan->accel[2] = 6.5f;
    ASSERT_EQ(loan.Send(2000u, 0u), UMX_OK);
  }

  // Late-joining subscriber on node_a2 sees the TransientLocal sample (seq_id=20)!
  auto sub_a = node_a2.Subscribe(kTopic);
  ASSERT_TRUE(sub_a);
  EXPECT_TRUE(sub_a.HasData());
  ImuV1 out{};
  umx::SampleMeta meta{};
  ASSERT_EQ(sub_a.TryTake(&out, &meta), UMX_OK);
  EXPECT_EQ(out.seq_id, 20u);
  EXPECT_FLOAT_EQ(out.accel[0], 4.5f);
  EXPECT_EQ(meta.stamp_ns, 2000u);
  EXPECT_EQ(meta.source_id, 42u);

  // Domain B is strictly isolated: sees nothing on the same topic name.
  auto sub_b = node_b.Subscribe(kTopic);
  ASSERT_TRUE(sub_b);
  EXPECT_FALSE(sub_b.HasData());
  EXPECT_EQ(sub_b.TryTake(&out), UMX_ERR_EMPTY);

  // Cross-thread blocking Take() + concurrent Node::Advertise on same Node (TSan test).
  std::thread producer([&]() {
    auto p = node_a1.Advertise(kTopic);
    ASSERT_TRUE(p);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ImuV1 s{30u, {7.0f, 8.0f, 9.0f}};
    ASSERT_EQ(p.Publish(s, 3000u), UMX_OK);
  });
  std::thread concurrent_opener([&]() {
    auto p2 = node_a1.Advertise<ImuV1>("/imu/concurrent_tsan", qos);
    EXPECT_TRUE(p2);
  });

  ASSERT_EQ(sub_a.Take(&out, 500LL * static_cast<int64_t>(umx::pal::kNsPerMs),
                       &meta),
            UMX_OK);
  EXPECT_EQ(out.seq_id, 30u);
  EXPECT_EQ(meta.stamp_ns, 3000u);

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

  umx::TopicQos qos{};
  qos.scope = umx::Scope::kProcess;
  qos.queue_depth = 4u;

  const umx::TopicGroup<ImuV1> kImu("/sensor/imu", qos);
  auto p0 = node.Advertise(kImu[0]);
  auto p1 = node.Advertise(kImu[1]);
  auto p_aux = node.Advertise(kImu["aux"]);
  // Decoy sibling sharing string prefix without path-segment boundary!
  auto p_decoy = node.Advertise<ImuV1>("/sensor/imu_raw", qos);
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
  EXPECT_EQ(ctx.found.size(), 3u);
  EXPECT_EQ(ctx.raw_sub_ok, 3);

  bool saw_0 = false, saw_1 = false, saw_aux = false, saw_decoy = false;
  for (const auto &t : ctx.found) {
    if (t == "/sensor/imu/0") saw_0 = true;
    if (t == "/sensor/imu/1") saw_1 = true;
    if (t == "/sensor/imu/aux") saw_aux = true;
    if (t == "/sensor/imu_raw") saw_decoy = true;
  }
  EXPECT_TRUE(saw_0);
  EXPECT_TRUE(saw_1);
  EXPECT_TRUE(saw_aux);
  EXPECT_FALSE(saw_decoy);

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
  EXPECT_EQ(early_count, 1);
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

  // 1) Static kBestEffort Fixed-Size Topic<T> (SlotPubSubRingCore, 0 heap!)
  alignas(64) static uint8_t s_inline_buf[512];
  umx::TopicQos tqos{};
  tqos.queue_depth = 4u;
  tqos.scope = umx::Scope::kProcess;
  const umx::Topic<ImuV1> kMcuImu("/mcu/imu", tqos);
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
  ASSERT_EQ(sub.TryTake(&out), UMX_OK);
  ASSERT_EQ(out.seq_id, 77u);

  // 2) Static kReliable Variable-Length BytesTopic (MpmcRingCore + static reader pool)
  alignas(64) static uint8_t s_zc_buf[4096];
  umx::BytesTopicQos bqos{};
  bqos.queue_depth = 8u;
  bqos.arena_bytes = 1024u;
  bqos.payload_align = 16u;
  bqos.policy = umx::QueuePolicy::kReliable;
  bqos.scope = umx::Scope::kProcess;
  const size_t req_zc = umx::Node::RequiredStaticBytes(bqos);
  ASSERT_GT(req_zc, 0u);
  ASSERT_LE(req_zc, sizeof(s_zc_buf));

  ASSERT_EQ(node.RegisterStaticBytes("/mcu/blob", s_zc_buf, sizeof(s_zc_buf),
                                     bqos),
            UMX_OK);
  auto bpub = node.AdvertiseBytes("/mcu/blob", bqos);
  auto bsub = node.SubscribeBytes("/mcu/blob", bqos);
  ASSERT_TRUE(bpub && bsub);
  const char msg[] = "static_zc_ok";
  ASSERT_EQ(bpub.Publish(msg, sizeof(msg)), UMX_OK);
  umx::BytesView view;
  ASSERT_EQ(bsub.TryTakeView(&view), UMX_OK);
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

    umx::BytesTopicQos qos{};
    qos.scope = umx::Scope::kProcess;
    qos.queue_depth = 8u;
    qos.arena_bytes = 2048u;
    qos.payload_align = 8u;
    qos.policy = umx::QueuePolicy::kReliable;
    qos.encoding = umx::Codec<VarTelemetry>::kEncoding;
    qos.enable_meta = true;
    const umx::BytesTopic kTel("/diag/telemetry", qos,
                               umx::Codec<VarTelemetry>::kTypeHash);

    auto pub = node.AdvertiseBytes(kTel);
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
      ASSERT_EQ(sub.TryTakeDecoded(&dec, &meta), UMX_OK);
      ASSERT_EQ(dec.device_id, 1000u + i);
      ASSERT_EQ(dec.sample_count, 3u);
      ASSERT_EQ(dec.samples[2], static_cast<int32_t>(i * 3));
      ASSERT_EQ(meta.stamp_ns, 5000u + i);
      ASSERT_EQ(meta.source_id, 88u);
    }

    // Hold the 8th message as a raw BytesView while Node, pub, and sub are destroyed!
    ASSERT_EQ(sub.TryTakeView(&surviving_view), UMX_OK);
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

TEST(UmxNodeTest, RawPubSubAutoDetectsInlineAndZeroCopy) {
  const std::string dom = MakeUniqueDomain("raw");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node);

  // Inline topic with Scope::kProcess + custom flags
  umx::TopicQos iqos{};
  iqos.scope = umx::Scope::kProcess;
  iqos.queue_depth = 4u;
  iqos.enable_meta = true;
  auto ipub = node.Advertise<ImuV1>("/bridge/imu", iqos);
  ASSERT_TRUE(ipub);

  // ZeroCopy topic
  umx::BytesTopicQos bqos{};
  bqos.scope = umx::Scope::kProcess;
  bqos.queue_depth = 4u;
  bqos.arena_bytes = 2048u;
  bqos.encoding = umx::Encoding::kProtobuf;
  bqos.enable_meta = true;
  auto bpub = node.AdvertiseBytes("/bridge/image", bqos, 0xABCD1234u);
  ASSERT_TRUE(bpub);

  // RawSubscriber opens both WITHOUT knowing their types or channel modes.
  auto rsub_inline = node.SubscribeRaw("/bridge/imu");
  auto rsub_zc = node.SubscribeRaw("/bridge/image");
  ASSERT_TRUE(rsub_inline && rsub_zc);

  ASSERT_EQ(rsub_inline.mode(), umx::ChannelMode::kInline);
  ASSERT_EQ(rsub_zc.mode(), umx::ChannelMode::kZeroCopy);

  const umx::TopicInfo info_i = rsub_inline.Info();
  ASSERT_STREQ(info_i.topic, "/bridge/imu");
  ASSERT_EQ(info_i.mode, umx::ChannelMode::kInline);
  ASSERT_EQ(info_i.type_hash, umx::TypeHash<ImuV1>());
  ASSERT_EQ(info_i.payload_size, sizeof(ImuV1));
  ASSERT_EQ(info_i.active_pubs, 1u);
  ASSERT_EQ(info_i.active_subs, 1u);

  const umx::TopicInfo info_z = rsub_zc.Info();
  ASSERT_STREQ(info_z.topic, "/bridge/image");
  ASSERT_EQ(info_z.mode, umx::ChannelMode::kZeroCopy);
  ASSERT_EQ(info_z.encoding, umx::Encoding::kProtobuf);
  ASSERT_EQ(info_z.type_hash, 0xABCD1234u);

  // Publish on fixed-size channel with UMX_FLAG_REMOTE.
  const ImuV1 sample{555u, {1.0f, -2.0f, 3.0f}};
  ASSERT_EQ(ipub.Publish(sample, 12345u, UMX_FLAG_REMOTE), UMX_OK);

  // Buffer too small -> UMX_ERR_NO_MEM + exact payload_len reported, sample preserved!
  uint8_t tiny[4]{};
  umx::SampleMeta meta{};
  ASSERT_EQ(rsub_inline.TryTake(tiny, sizeof(tiny), &meta), UMX_ERR_NO_MEM);
  ASSERT_EQ(meta.payload_len, sizeof(ImuV1));

  // TryTakeView on Inline mode returns UMX_ERR_UNSUPPORTED.
  umx::BytesView bv;
  ASSERT_EQ(rsub_inline.TryTakeView(&bv), UMX_ERR_UNSUPPORTED);

  // Retry with full buffer succeeds and preserves UMX_FLAG_REMOTE.
  ImuV1 raw_out{};
  ASSERT_EQ(rsub_inline.TryTake(&raw_out, sizeof(raw_out), &meta), UMX_OK);
  ASSERT_EQ(raw_out.seq_id, 555u);
  ASSERT_EQ(meta.flags, UMX_FLAG_REMOTE);
  ASSERT_EQ(meta.stamp_ns, 12345u);

  // Publish variable-length frames on BytesTopic and read both via TryTakeView and TryTake.
  const char frame1[] = "zero_copy_bridge_frame_1";
  const char frame2[] = "copy_bridge_frame_2";
  ASSERT_EQ(bpub.Publish(frame1, sizeof(frame1), 7001u, UMX_FLAG_KEYFRAME),
            UMX_OK);
  ASSERT_EQ(bpub.Publish(frame2, sizeof(frame2), 7002u, 0u), UMX_OK);

  ASSERT_EQ(rsub_zc.TryTakeView(&bv), UMX_OK);
  ASSERT_EQ(bv.size(), sizeof(frame1));
  ASSERT_EQ(::memcmp(bv.data(), frame1, sizeof(frame1)), 0);
  ASSERT_EQ(bv.meta().flags, UMX_FLAG_KEYFRAME);
  bv.Release();

  char copy_buf[64]{};
  ASSERT_EQ(rsub_zc.TryTake(copy_buf, sizeof(copy_buf), &meta), UMX_OK);
  ASSERT_EQ(meta.payload_len, sizeof(frame2));
  ASSERT_STREQ(copy_buf, frame2);

  // Non-existent topic returns UMX_ERR_NOT_FOUND.
  auto missing = node.SubscribeRaw("/bridge/does_not_exist");
  ASSERT_FALSE(missing.valid());
  ASSERT_EQ(missing.error(), UMX_ERR_NOT_FOUND);
}

// ============================================================================
// 7. Default 0-Byte Bare Payload & Multi-Slot Variable-Length kBestEffort
// ============================================================================

TEST(UmxNodeTest, DefaultZeroMetadataBarePayloadAndMultiSlotVarLenBestEffort) {
  const std::string dom = MakeUniqueDomain("bare_var");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  opts.source_id = 99u;
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  // 1) Default TopicQos has enable_meta == false -> strictly smaller static RAM
  umx::TopicQos bare_qos{};
  bare_qos.scope = umx::Scope::kProcess;
  bare_qos.queue_depth = 8u;
  umx::TopicQos meta_qos = bare_qos;
  meta_qos.enable_meta = true;

  const size_t bare_bytes = umx::Node::RequiredStaticBytes<ImuV1>(bare_qos);
  const size_t meta_bytes = umx::Node::RequiredStaticBytes<ImuV1>(meta_qos);
  ASSERT_LT(bare_bytes, meta_bytes);
  // 8 slots * 16B payload + 8 * 4B version + 64B header = 224B!
  ASSERT_LE(bare_bytes, 256u);

  auto pub = node.Advertise<ImuV1>("/bare/imu", bare_qos);
  auto sub = node.Subscribe<ImuV1>("/bare/imu", bare_qos);
  ASSERT_TRUE(pub.valid() && sub.valid());
  ASSERT_EQ(pub.Publish(ImuV1{123u, {1.0f, 2.0f, 3.0f}}, 9999ULL,
                        UMX_FLAG_KEYFRAME),
            UMX_OK);
  ImuV1 out{};
  umx::SampleMeta meta{};
  ASSERT_EQ(sub.TryTake(&out, &meta), UMX_OK);
  ASSERT_EQ(out.seq_id, 123u);
  ASSERT_EQ(meta.payload_len, sizeof(ImuV1));
  ASSERT_EQ(meta.stamp_ns, 0u);
  ASSERT_EQ(meta.source_id, 0u);
  ASSERT_EQ(meta.flags, 0u);

  // 2) kBestEffort BytesTopic (SlotPubSubRingCore VarLen): packs many small frames
  //    densely AND supports occasional multi-slot large bursts in the same arena!
  umx::BytesTopicQos vqos{};
  vqos.scope = umx::Scope::kProcess;
  vqos.queue_depth = 4u;
  vqos.arena_bytes = 1024u;  // 32 slots * 32B granule
  vqos.payload_align = 8u;
  const umx::BytesTopic kVar("/bare/varlen", vqos);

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
    ASSERT_FALSE(vpub.LoanBytes(512u).valid());
    auto loan = vpub.LoanBytes(480u);  // Exercise LoanBytes + Shrink-on-Send!
    ASSERT_TRUE(loan.valid());
    std::memcpy(loan.bytes(), large_msg, sizeof(large_msg));
    ASSERT_EQ(loan.Send(sizeof(large_msg)), UMX_OK);
  }

  for (uint32_t i = 0; i < 12u; ++i) {
    umx::BytesView v;
    ASSERT_EQ(vsub.TryTakeView(&v), UMX_OK);
    ASSERT_EQ(v.size(), 10u);
    char expected[10]{};
    std::snprintf(expected, sizeof(expected), "sm_%02u", i);
    ASSERT_EQ(std::memcmp(v.data(), expected, 10u), 0);
  }
  {
    umx::BytesView v;
    ASSERT_EQ(vsub.TryTakeView(&v), UMX_OK);
    ASSERT_EQ(v.size(), sizeof(large_msg));
    ASSERT_EQ(std::memcmp(v.data(), large_msg, sizeof(large_msg)), 0);
  }
  ASSERT_EQ(vsub.dropped_count(), 0u);
}

// ============================================================================
// 8. Topic-Level Fixed QoS Contract Enforcement
// ============================================================================

TEST(UmxNodeTest, TopicLevelFixedQosEnforcement) {
  const std::string dom = MakeUniqueDomain("fixed_qos");
  umx::NodeOptions opts{};
  opts.domain = dom.c_str();
  umx::Node node(opts);
  ASSERT_TRUE(node.valid());

  umx::TopicQos be_qos{};
  be_qos.scope = umx::Scope::kProcess;
  be_qos.queue_depth = 4u;
  auto pub = node.Advertise<ImuV1>("/qos/be_topic", be_qos);
  ASSERT_TRUE(pub.valid());

  // Mismatched QueuePolicy -> UMX_ERR_QOS_MISMATCH
  umx::TopicQos rel_qos = be_qos;
  rel_qos.policy = umx::QueuePolicy::kReliable;
  auto bad_pub1 = node.Advertise<ImuV1>("/qos/be_topic", rel_qos);
  ASSERT_FALSE(bad_pub1.valid());
  ASSERT_EQ(bad_pub1.error(), UMX_ERR_QOS_MISMATCH);

  // Mismatched enable_meta -> UMX_ERR_QOS_MISMATCH
  umx::TopicQos meta_qos = be_qos;
  meta_qos.enable_meta = true;
  auto bad_sub1 = node.Subscribe<ImuV1>("/qos/be_topic", meta_qos);
  ASSERT_FALSE(bad_sub1.valid());
  ASSERT_EQ(bad_sub1.error(), UMX_ERR_QOS_MISMATCH);

  // Requesting DeliveryMode::kStrict or group_id != 0 on a kBestEffort topic -> QOS_MISMATCH
  umx::SubscribeOptions strict_opts{};
  strict_opts.delivery = umx::DeliveryMode::kStrict;
  auto bad_sub2 = node.Subscribe<ImuV1>("/qos/be_topic", be_qos, strict_opts);
  ASSERT_FALSE(bad_sub2.valid());
  ASSERT_EQ(bad_sub2.error(), UMX_ERR_QOS_MISMATCH);

  umx::SubscribeOptions grp_opts{};
  grp_opts.group_id = 10u;
  auto bad_sub3 = node.Subscribe<ImuV1>("/qos/be_topic", be_qos, grp_opts);
  ASSERT_FALSE(bad_sub3.valid());
  ASSERT_EQ(bad_sub3.error(), UMX_ERR_QOS_MISMATCH);
}

}  // namespace
