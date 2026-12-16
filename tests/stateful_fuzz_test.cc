#include <umx/topic.hpp>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

struct SplitMix64 {
  uint64_t state;
  explicit SplitMix64(uint64_t seed) noexcept : state(seed) {}
  uint64_t Next() noexcept {
    uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31u);
  }
  uint32_t Range(uint32_t lo, uint32_t hi) noexcept {
    return lo + static_cast<uint32_t>(Next() % static_cast<uint64_t>(hi - lo + 1u));
  }
};

uint64_t GetFuzzSeed() noexcept {
  const char *env = std::getenv("UMX_FUZZ_SEED");
  if (env != nullptr && env[0] != '\0') {
    return static_cast<uint64_t>(std::strtoull(env, nullptr, 0));
  }
  return 0x554D5846555A5A01ULL;
}

uint32_t GetFuzzScale() noexcept {
  const char *env = std::getenv("UMX_FUZZ_SCALE");
  if (env != nullptr && env[0] != '\0') {
    unsigned long v = std::strtoul(env, nullptr, 10);
    if (v >= 1ul && v <= 100ul) return static_cast<uint32_t>(v);
  }
  return 1u;
}

uint32_t FuzzFnv1a(const uint8_t *data, size_t len) noexcept {
  uint32_t h = 2166136261u;
  for (size_t i = 0u; i < len; ++i) {
    h ^= static_cast<uint32_t>(data[i]);
    h *= 16777619u;
  }
  return h;
}

void MakeFuzzFrame(uint8_t *buf, uint32_t pid, uint32_t seq, uint32_t len, uint32_t salt) noexcept {
  ASSERT_GE(len, 12u);
  ASSERT_LE(len, 96u);
  std::memcpy(buf, &pid, sizeof(pid));
  std::memcpy(buf + 4u, &seq, sizeof(seq));
  for (uint32_t i = 8u; i < len - 4u; ++i) {
    buf[i] = static_cast<uint8_t>((pid * 37u + seq * 17u + salt + i) & 0xFFu);
  }
  uint32_t crc = FuzzFnv1a(buf, len - 4u);
  std::memcpy(buf + (len - 4u), &crc, sizeof(crc));
}

void CheckFuzzFrame(const uint8_t *buf, uint32_t len, uint32_t *out_pid, uint32_t *out_seq) {
  ASSERT_GE(len, 12u);
  ASSERT_LE(len, 96u);
  uint32_t pid = 0u, seq = 0u, got_crc = 0u;
  std::memcpy(&pid, buf, sizeof(pid));
  std::memcpy(&seq, buf + 4u, sizeof(seq));
  std::memcpy(&got_crc, buf + (len - 4u), sizeof(got_crc));
  ASSERT_EQ(got_crc, FuzzFnv1a(buf, len - 4u));
  *out_pid = pid;
  *out_seq = seq;
}

TEST(StatefulFuzzTest, LosslessBytesRandomStateMachineAndDynamicChurn) {
  const uint64_t seed  = GetFuzzSeed();
  const uint32_t scale = GetFuzzScale();
  static constexpr uint32_t kProds = 3u;
  const uint32_t kOpsPerProd = 120u * scale;

  umx::BytesTopic<256, umx::Mode::kLossless> topic;
  auto perm0 = umx::Subscribe(topic, umx::Start::kOldest);
  auto perm1 = umx::Subscribe(topic, umx::Start::kOldest);

  std::atomic<uint32_t> committed_empty{0u};
  std::atomic<uint32_t> committed_non_empty[kProds];
  for (uint32_t p = 0u; p < kProds; ++p) committed_non_empty[p].store(0u, std::memory_order_relaxed);
  std::atomic<bool> producers_done{false};

  std::vector<std::thread> producers;
  for (uint32_t p = 0u; p < kProds; ++p) {
    producers.emplace_back([&, p]() {
      SplitMix64 rng(seed ^ (0x1111ULL * (p + 1u)));
      auto pub = umx::Advertise(topic);
      uint8_t frame[96] = {};
      uint32_t seq = 0u;
      uint32_t my_empty = 0u;

      for (uint32_t op = 0u; op < kOpsPerProd; ++op) {
        uint32_t action = rng.Range(0u, 99u);
        if (action < 25u) {
          /* Publish non-empty variable length 12..96 B */
          ++seq;
          uint32_t len = rng.Range(12u, 96u);
          MakeFuzzFrame(frame, p, seq, len, op);
          while (pub.Publish(frame, len) == umx::Err::kFull) std::this_thread::yield();
        } else if (action < 35u) {
          /* Publish 0 B empty frame */
          while (pub.Publish(nullptr, 0u) == umx::Err::kFull) std::this_thread::yield();
          ++my_empty;
        } else if (action < 65u) {
          /* Loan(cap_req) + random shrink Send(actual) */
          uint32_t cap_req = rng.Range(12u, 96u);
          uint32_t actual  = rng.Range(12u, cap_req);
          umx::BytesLoan loan;
          while (pub.Loan(cap_req, &loan) == umx::Err::kFull) std::this_thread::yield();
          ++seq;
          MakeFuzzFrame(loan.data(), p, seq, actual, op);
          ASSERT_EQ(loan.Send(actual), umx::Err::kOk);
        } else if (action < 75u) {
          /* Loan(cap_req) + shrink to 0 */
          uint32_t cap_req = rng.Range(1u, 96u);
          umx::BytesLoan loan;
          while (pub.Loan(cap_req, &loan) == umx::Err::kFull) std::this_thread::yield();
          ASSERT_EQ(loan.Send(0u), umx::Err::kOk);
          ++my_empty;
        } else {
          /* Loan(cap_req) + Cancel (exercises SKIP frames without advancing seq) */
          uint32_t cap_req = rng.Range(1u, 96u);
          umx::BytesLoan loan;
          while (pub.Loan(cap_req, &loan) == umx::Err::kFull) std::this_thread::yield();
          if ((op & 3u) == 0u) std::this_thread::yield();
          loan.Cancel();
        }
      }
      committed_non_empty[p].store(seq, std::memory_order_release);
      committed_empty.fetch_add(my_empty, std::memory_order_acq_rel);
    });
  }

  auto run_perm_sub = [&](umx::BytesSubscriber &sub, uint64_t sub_seed) {
    SplitMix64 rng(sub_seed);
    uint32_t expected[kProds] = {1u, 1u, 1u};
    uint32_t empty_seen = 0u;
    uint8_t  rx[128] = {};

    auto all_done = [&]() -> bool {
      if (!producers_done.load(std::memory_order_acquire)) return false;
      if (empty_seen < committed_empty.load(std::memory_order_acquire)) return false;
      for (uint32_t p = 0u; p < kProds; ++p) {
        if (expected[p] <= committed_non_empty[p].load(std::memory_order_acquire)) return false;
      }
      return true;
    };

    while (!all_done()) {
      uint32_t choice = rng.Range(0u, 99u);
      if (choice < 45u) {
        uint32_t rlen = 0u;
        umx::Err rc = sub.TryRecv(rx, sizeof(rx), &rlen);
        if (rc == umx::Err::kOk) {
          if (rlen == 0u) {
            ++empty_seen;
          } else {
            uint32_t pid = 0u, seq = 0u;
            CheckFuzzFrame(rx, rlen, &pid, &seq);
            ASSERT_LT(pid, kProds);
            ASSERT_EQ(seq, expected[pid]);
            ++expected[pid];
          }
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          if (rng.Range(0u, 3u) == 0u) (void)sub.Wait(1);
          else std::this_thread::yield();
        }
      } else if (choice < 90u) {
        umx::BytesView bv;
        umx::Err rc = sub.TryRecvView(&bv);
        if (rc == umx::Err::kOk) {
          ASSERT_TRUE(bv.valid());
          if (bv.size() == 0u) {
            ++empty_seen;
          } else {
            uint32_t pid = 0u, seq = 0u;
            CheckFuzzFrame(bv.data(), bv.size(), &pid, &seq);
            ASSERT_LT(pid, kProds);
            ASSERT_EQ(seq, expected[pid]);
            ++expected[pid];
          }
          if (rng.Range(0u, 7u) == 0u) std::this_thread::yield();
          bv.Release();
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      } else {
        (void)sub.HasData();
        std::this_thread::yield();
      }
    }
    ASSERT_EQ(empty_seen, committed_empty.load(std::memory_order_acquire));
    for (uint32_t p = 0u; p < kProds; ++p) {
      ASSERT_EQ(expected[p], committed_non_empty[p].load(std::memory_order_acquire) + 1u);
    }
    ASSERT_FALSE(sub.HasData());
  };

  /* Dynamic subscriber churner (open kOldest/kTail, move-relocate, read/view, close) */
  std::thread churner([&]() {
    SplitMix64 rng(seed ^ 0x4444ULL);
    uint8_t rx[128] = {};
    while (!producers_done.load(std::memory_order_acquire)) {
      umx::Start start = (rng.Range(0u, 1u) == 0u) ? umx::Start::kOldest : umx::Start::kTail;
      auto sub = umx::Subscribe(topic, start);
      umx::BytesSubscriber moved;
      if (rng.Range(0u, 1u) == 0u) {
        moved = std::move(sub);
      } else {
        umx::BytesSubscriber tmp(std::move(sub));
        moved = std::move(tmp);
      }
      uint32_t last_seq[kProds] = {};
      uint32_t steps = rng.Range(0u, 4u);
      for (uint32_t s = 0u; s < steps; ++s) {
        if (rng.Range(0u, 1u) == 0u) {
          uint32_t rlen = 0u;
          if (moved.TryRecv(rx, sizeof(rx), &rlen) == umx::Err::kOk && rlen > 0u) {
            uint32_t pid = 0u, seq = 0u;
            CheckFuzzFrame(rx, rlen, &pid, &seq);
            ASSERT_LT(pid, kProds);
            ASSERT_GT(seq, last_seq[pid]);
            last_seq[pid] = seq;
          }
        } else {
          umx::BytesView bv;
          if (moved.TryRecvView(&bv) == umx::Err::kOk) {
            if (bv.size() > 0u) {
              uint32_t pid = 0u, seq = 0u;
              CheckFuzzFrame(bv.data(), bv.size(), &pid, &seq);
              ASSERT_LT(pid, kProds);
              ASSERT_GT(seq, last_seq[pid]);
              last_seq[pid] = seq;
            }
            bv.Release();
          }
        }
      }
      ASSERT_EQ(moved.Close(), umx::Err::kOk);
    }
  });

  /* External umx_wait_any poller */
  std::thread poller([&]() {
    auto sub = umx::Subscribe(topic, umx::Start::kTail);
    umx_waitset_t ws = UMX_WAITSET_INIT;
    ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
    umx_poll_item_t items[1] = { UMX_POLL_ITEM(sub.native_handle()) };
    uint32_t last_seq[kProds] = {};
    uint8_t rx[128] = {};
    while (!producers_done.load(std::memory_order_acquire)) {
      size_t ready = 0u;
      umx_err_t wrc = umx_wait_any(&ws, items, 1u, UMX_MS(5), &ready);
      ASSERT_TRUE(wrc == UMX_OK || wrc == UMX_ERR_TIMEOUT);
      uint32_t rlen = 0u;
      while (sub.TryRecv(rx, sizeof(rx), &rlen) == umx::Err::kOk) {
        if (rlen > 0u) {
          uint32_t pid = 0u, seq = 0u;
          CheckFuzzFrame(rx, rlen, &pid, &seq);
          ASSERT_LT(pid, kProds);
          ASSERT_GT(seq, last_seq[pid]);
          last_seq[pid] = seq;
        }
      }
    }
    ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  });

  std::thread t_perm0(run_perm_sub, std::ref(perm0), seed ^ 0x2222ULL);
  std::thread t_perm1(run_perm_sub, std::ref(perm1), seed ^ 0x3333ULL);

  for (auto &pt : producers) pt.join();
  producers_done.store(true, std::memory_order_release);
  t_perm0.join();
  t_perm1.join();
  churner.join();
  poller.join();

  auto *q = static_cast<umx_queue_ram_t *>(topic.raw()->ram);
  umx_pos_t wp = q->write_pos.load(std::memory_order_acquire);
  umx_pos_t rp = q->release_pos.load(std::memory_order_acquire);
  umx_pos_t mod = topic.raw()->pos_mod;
  umx_pos_t used = (wp >= rp) ? (wp - rp) : ((mod - rp) + wp);
  ASSERT_LE(used, topic.raw()->cap_bytes);
}

TEST(StatefulFuzzTest, OverwriteBytesRandomStateMachineAndUndersizeProbes) {
  const uint64_t seed  = GetFuzzSeed() ^ 0xA0A0ULL;
  const uint32_t scale = GetFuzzScale();
  static constexpr uint32_t kProds = 3u;
  const uint32_t kOpsPerProd = 180u * scale;

  umx::BytesTopic<256, umx::Mode::kOverwrite> topic;
  std::atomic<int>      readers_ready{0};
  std::atomic<bool>     producers_done{false};
  std::atomic<uint64_t> total_rx{0u};

  std::vector<std::thread> readers;
  for (int r = 0; r < 3; ++r) {
    readers.emplace_back([&, r]() {
      SplitMix64 rng(seed ^ (0x5000ULL + static_cast<uint64_t>(r)));
      auto sub = umx::Subscribe(topic, umx::Start::kOldest);
      uint32_t last_seq[kProds] = {};
      uint32_t last_dropped = 0u;
      uint8_t  rx[128] = {};
      uint8_t  tiny[8] = {};
      readers_ready.fetch_add(1, std::memory_order_acq_rel);

      while (!producers_done.load(std::memory_order_acquire) || sub.HasData()) {
        uint32_t dropped = sub.DroppedBytes();
        ASSERT_GE(dropped, last_dropped);
        last_dropped = dropped;

        uint32_t action = rng.Range(0u, 99u);
        if (action < 12u) {
          /* Undersize probe must either get kSize (>= 12), kOk (0 B), or kEmpty */
          uint32_t needed = 0u;
          umx::Err rc = sub.TryRecv(tiny, sizeof(tiny), &needed);
          ASSERT_TRUE(rc == umx::Err::kSize || rc == umx::Err::kOk || rc == umx::Err::kEmpty);
          if (rc == umx::Err::kSize) {
            ASSERT_GE(needed, 12u);
            ASSERT_LE(needed, 96u);
          } else if (rc == umx::Err::kOk) {
            ASSERT_EQ(needed, 0u);
            total_rx.fetch_add(1u, std::memory_order_relaxed);
          }
        } else if (r == 2 && action < 20u) {
          /* Dynamic relocate on reader 2 */
          auto moved = std::move(sub);
          sub = std::move(moved);
        } else {
          uint32_t rlen = 0u;
          umx::Err rc = sub.TryRecv(rx, sizeof(rx), &rlen);
          if (rc == umx::Err::kOk) {
            if (rlen > 0u) {
              uint32_t pid = 0u, seq = 0u;
              CheckFuzzFrame(rx, rlen, &pid, &seq);
              ASSERT_LT(pid, kProds);
              ASSERT_GT(seq, last_seq[pid]);
              last_seq[pid] = seq;
            }
            total_rx.fetch_add(1u, std::memory_order_relaxed);
            if (r == 1 && rng.Range(0u, 15u) == 0u) {
              std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
          } else {
            ASSERT_EQ(rc, umx::Err::kEmpty);
            std::this_thread::yield();
          }
        }
      }
    });
  }

  while (readers_ready.load(std::memory_order_acquire) < 3) std::this_thread::yield();

  std::vector<std::thread> producers;
  for (uint32_t p = 0u; p < kProds; ++p) {
    producers.emplace_back([&, p]() {
      SplitMix64 rng(seed ^ (0x6000ULL + p));
      auto pub = umx::Advertise(topic);
      uint8_t frame[96] = {};
      uint32_t seq = 0u;
      for (uint32_t op = 0u; op < kOpsPerProd; ++op) {
        umx::Err rc;
        if (rng.Range(0u, 9u) == 0u) {
          do {
            rc = pub.Publish(nullptr, 0u);
            ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kBusy);
            if (rc == umx::Err::kBusy) std::this_thread::yield();
          } while (rc != umx::Err::kOk);
        } else {
          ++seq;
          uint32_t len = rng.Range(12u, 96u);
          MakeFuzzFrame(frame, p, seq, len, op);
          do {
            rc = pub.Publish(frame, len);
            ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kBusy);
            if (rc == umx::Err::kBusy) std::this_thread::yield();
          } while (rc != umx::Err::kOk);
        }
      }
    });
  }

  for (auto &pt : producers) pt.join();
  producers_done.store(true, std::memory_order_release);
  for (auto &rt : readers) rt.join();
  ASSERT_GT(total_rx.load(std::memory_order_acquire), 0u);
}

TEST(StatefulFuzzTest, CompetingNonPodAndBytesExactOnceRandomStateMachine) {
  const uint64_t seed  = GetFuzzSeed() ^ 0xB0B0ULL;
  const uint32_t scale = GetFuzzScale();

  /* Part A: Non-POD Competing exact-once randomized state machine */
  static std::atomic<int> fo_live{0};
  static std::atomic<int> fo_ctors{0};
  static std::atomic<int> fo_dtors{0};
  fo_live.store(0, std::memory_order_relaxed);
  fo_ctors.store(0, std::memory_order_relaxed);
  fo_dtors.store(0, std::memory_order_relaxed);

  struct FuzzObj {
    uint32_t    id = 0u;
    std::string tag;

    FuzzObj() noexcept {
      fo_live.fetch_add(1, std::memory_order_relaxed);
      fo_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    FuzzObj(uint32_t i, std::string t) noexcept : id(i), tag(std::move(t)) {
      fo_live.fetch_add(1, std::memory_order_relaxed);
      fo_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    FuzzObj(const FuzzObj &o) noexcept : id(o.id), tag(o.tag) {
      fo_live.fetch_add(1, std::memory_order_relaxed);
      fo_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    FuzzObj(FuzzObj &&o) noexcept : id(o.id), tag(std::move(o.tag)) {
      fo_live.fetch_add(1, std::memory_order_relaxed);
      fo_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    FuzzObj &operator=(const FuzzObj &o) noexcept = default;
    FuzzObj &operator=(FuzzObj &&o) noexcept = default;
    ~FuzzObj() noexcept {
      fo_live.fetch_sub(1, std::memory_order_relaxed);
      fo_dtors.fetch_add(1, std::memory_order_relaxed);
    }
  };

  {
    static constexpr uint32_t kProds = 3u;
    const uint32_t kPerProd = 80u * scale;
    const uint32_t kTotal   = kProds * kPerProd;
    std::vector<std::atomic<uint32_t>> seen(kTotal);
    for (uint32_t i = 0u; i < kTotal; ++i) seen[i].store(0u, std::memory_order_relaxed);
    std::atomic<uint32_t> consumed{0u};

    umx::Topic<FuzzObj, 16, umx::Mode::kCompeting> cq;

    std::vector<std::thread> consumers;
    for (int c = 0; c < 3; ++c) {
      consumers.emplace_back([&, c]() {
        SplitMix64 rng(seed ^ (0x7000ULL + static_cast<uint64_t>(c)));
        auto sub = umx::Subscribe(cq, umx::Start::kOldest);
        umx_waitset_t ws = UMX_WAITSET_INIT;
        ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
        umx_poll_item_t items[1] = { UMX_POLL_ITEM(sub.native_handle()) };
        FuzzObj out;

        while (consumed.load(std::memory_order_acquire) < kTotal) {
          uint32_t mode = rng.Range(0u, 3u);
          if (mode == 0u) {
            umx::View<FuzzObj> v;
            if (sub.TryRecvView(&v) == umx::Err::kOk) {
              ASSERT_LT(v->id, kTotal);
              ASSERT_EQ(v->tag, "fo_" + std::to_string(v->id));
              ASSERT_EQ(seen[v->id].fetch_add(1u, std::memory_order_relaxed), 0u);
              v.Release();
              consumed.fetch_add(1u, std::memory_order_acq_rel);
            } else {
              std::this_thread::yield();
            }
          } else if (mode == 1u) {
            umx::Err rc = sub.Recv(&out, 2);
            if (rc == umx::Err::kOk) {
              ASSERT_LT(out.id, kTotal);
              ASSERT_EQ(out.tag, "fo_" + std::to_string(out.id));
              ASSERT_EQ(seen[out.id].fetch_add(1u, std::memory_order_relaxed), 0u);
              consumed.fetch_add(1u, std::memory_order_acq_rel);
            } else {
              ASSERT_TRUE(rc == umx::Err::kTimeout || rc == umx::Err::kEmpty);
            }
          } else {
            if (mode == 2u) {
              size_t ready = 0u;
              (void)umx_wait_any(&ws, items, 1u, UMX_MS(2), &ready);
            }
            if (sub.TryRecv(&out) == umx::Err::kOk) {
              ASSERT_LT(out.id, kTotal);
              ASSERT_EQ(out.tag, "fo_" + std::to_string(out.id));
              ASSERT_EQ(seen[out.id].fetch_add(1u, std::memory_order_relaxed), 0u);
              consumed.fetch_add(1u, std::memory_order_acq_rel);
            } else {
              std::this_thread::yield();
            }
          }
        }
        ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
      });
    }

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        SplitMix64 rng(seed ^ (0x7100ULL + p));
        auto pub = umx::Advertise(cq);
        for (uint32_t i = 0u; i < kPerProd; ++i) {
          uint32_t id = p * kPerProd + i;
          uint32_t kind = rng.Range(0u, 2u);
          if (kind == 0u) {
            while (pub.Emplace(id, "fo_" + std::to_string(id)) == umx::Err::kFull) {
              std::this_thread::yield();
            }
          } else if (kind == 1u) {
            FuzzObj obj(id, "fo_" + std::to_string(id));
            while (pub.Publish(obj) == umx::Err::kFull) std::this_thread::yield();
          } else {
            FuzzObj obj(id, "fo_" + std::to_string(id));
            while (pub.Publish(std::move(obj)) == umx::Err::kFull) std::this_thread::yield();
          }
        }
      });
    }

    for (auto &pt : producers) pt.join();
    for (auto &ct : consumers) ct.join();
    ASSERT_EQ(consumed.load(std::memory_order_acquire), kTotal);
    for (uint32_t i = 0u; i < kTotal; ++i) ASSERT_EQ(seen[i].load(std::memory_order_acquire), 1u);
  }
  ASSERT_EQ(fo_ctors.load(std::memory_order_acquire), fo_dtors.load(std::memory_order_acquire));
  ASSERT_EQ(fo_live.load(std::memory_order_acquire), 0);

  /* Part B: BytesTopic<256, kCompeting> randomized Loan+shrink/Cancel/Publish + View/Recv */
  {
    static constexpr uint32_t kProds = 3u;
    const uint32_t kOpsPerProd = 100u * scale;
    const uint32_t kMaxNonEmpty = kProds * kOpsPerProd;
    std::vector<std::atomic<uint32_t>> seen(kMaxNonEmpty);
    for (uint32_t i = 0u; i < kMaxNonEmpty; ++i) seen[i].store(0u, std::memory_order_relaxed);

    umx::BytesTopic<256, umx::Mode::kCompeting> bq;
    std::atomic<uint32_t> expected_empty{0u};
    std::atomic<uint32_t> expected_non_empty[kProds];
    for (uint32_t p = 0u; p < kProds; ++p) expected_non_empty[p].store(0u, std::memory_order_relaxed);
    std::atomic<uint32_t> got_empty{0u};
    std::atomic<uint32_t> got_non_empty{0u};
    std::atomic<bool>     producers_done{false};

    std::vector<std::thread> consumers;
    for (int c = 0; c < 3; ++c) {
      consumers.emplace_back([&, c]() {
        SplitMix64 rng(seed ^ (0x8000ULL + static_cast<uint64_t>(c)));
        auto sub = umx::Subscribe(bq, umx::Start::kOldest);
        uint8_t rx[128] = {};
        auto is_done = [&]() -> bool {
          if (!producers_done.load(std::memory_order_acquire)) return false;
          uint32_t tot_ne = 0u;
          for (uint32_t p = 0u; p < kProds; ++p) {
            tot_ne += expected_non_empty[p].load(std::memory_order_acquire);
          }
          return got_empty.load(std::memory_order_acquire) >= expected_empty.load(std::memory_order_acquire) &&
                 got_non_empty.load(std::memory_order_acquire) >= tot_ne;
        };
        while (!is_done()) {
          if (rng.Range(0u, 1u) == 0u) {
            umx::BytesView bv;
            if (sub.TryRecvView(&bv) == umx::Err::kOk) {
              if (bv.size() == 0u) {
                got_empty.fetch_add(1u, std::memory_order_acq_rel);
              } else {
                uint32_t pid = 0u, seq = 0u;
                CheckFuzzFrame(bv.data(), bv.size(), &pid, &seq);
                ASSERT_LT(pid, kProds);
                ASSERT_GE(seq, 1u);
                ASSERT_LE(seq, kOpsPerProd);
                ASSERT_EQ(seen[pid * kOpsPerProd + (seq - 1u)].fetch_add(1u, std::memory_order_relaxed), 0u);
                got_non_empty.fetch_add(1u, std::memory_order_acq_rel);
              }
              bv.Release();
              continue;
            }
          } else {
            uint32_t rlen = 0u;
            umx::Err rc = sub.Recv(rx, sizeof(rx), &rlen, 2);
            if (rc == umx::Err::kOk) {
              if (rlen == 0u) {
                got_empty.fetch_add(1u, std::memory_order_acq_rel);
              } else {
                uint32_t pid = 0u, seq = 0u;
                CheckFuzzFrame(rx, rlen, &pid, &seq);
                ASSERT_LT(pid, kProds);
                ASSERT_GE(seq, 1u);
                ASSERT_LE(seq, kOpsPerProd);
                ASSERT_EQ(seen[pid * kOpsPerProd + (seq - 1u)].fetch_add(1u, std::memory_order_relaxed), 0u);
                got_non_empty.fetch_add(1u, std::memory_order_acq_rel);
              }
              continue;
            }
            ASSERT_TRUE(rc == umx::Err::kTimeout || rc == umx::Err::kEmpty);
          }
          std::this_thread::yield();
        }
      });
    }

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        SplitMix64 rng(seed ^ (0x8100ULL + p));
        auto pub = umx::Advertise(bq);
        uint8_t frame[96] = {};
        uint32_t seq = 0u, empties = 0u;
        for (uint32_t op = 0u; op < kOpsPerProd; ++op) {
          uint32_t act = rng.Range(0u, 99u);
          if (act < 35u) {
            ++seq;
            uint32_t len = rng.Range(12u, 96u);
            MakeFuzzFrame(frame, p, seq, len, op);
            while (pub.Publish(frame, len) == umx::Err::kFull) std::this_thread::yield();
          } else if (act < 70u) {
            uint32_t req = rng.Range(12u, 96u);
            uint32_t actual = rng.Range(12u, req);
            umx::BytesLoan l;
            while (pub.Loan(req, &l) == umx::Err::kFull) std::this_thread::yield();
            ++seq;
            MakeFuzzFrame(l.data(), p, seq, actual, op);
            ASSERT_EQ(l.Send(actual), umx::Err::kOk);
          } else if (act < 85u) {
            while (pub.Publish(nullptr, 0u) == umx::Err::kFull) std::this_thread::yield();
            ++empties;
          } else {
            uint32_t req = rng.Range(4u, 96u);
            umx::BytesLoan l;
            while (pub.Loan(req, &l) == umx::Err::kFull) std::this_thread::yield();
            l.Cancel();
          }
        }
        expected_non_empty[p].store(seq, std::memory_order_release);
        expected_empty.fetch_add(empties, std::memory_order_acq_rel);
      });
    }

    for (auto &pt : producers) pt.join();
    producers_done.store(true, std::memory_order_release);
    for (auto &ct : consumers) ct.join();

    ASSERT_EQ(got_empty.load(std::memory_order_acquire), expected_empty.load(std::memory_order_acquire));
    uint32_t tot_ne = 0u;
    for (uint32_t p = 0u; p < kProds; ++p) {
      uint32_t cnt = expected_non_empty[p].load(std::memory_order_acquire);
      tot_ne += cnt;
      for (uint32_t s = 0u; s < cnt; ++s) {
        ASSERT_EQ(seen[p * kOpsPerProd + s].load(std::memory_order_acquire), 1u);
      }
    }
    ASSERT_EQ(got_non_empty.load(std::memory_order_acquire), tot_ne);
  }
}

TEST(StatefulFuzzTest, StatePpAndStateObjRandomStateMachine) {
  const uint64_t seed  = GetFuzzSeed() ^ 0xC0C0ULL;
  const uint32_t scale = GetFuzzScale();
  const uint32_t kWritesPerWriter = 180u * scale;

  /* Part A: STATE_PP */
  {
    struct StPod { uint64_t a; uint64_t b; uint64_t crc; };
    umx::Topic<StPod, 1> st;
    {
      auto p0 = umx::Advertise(st);
      ASSERT_EQ(p0.Publish(StPod{1u, 2u, 1u ^ 2u ^ 0xF00DU}), umx::Err::kOk);
    }

    std::atomic<int>  ready{0};
    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0u};

    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
      readers.emplace_back([&, r]() {
        SplitMix64 rng(seed ^ (0x9000ULL + static_cast<uint64_t>(r)));
        auto sub = umx::Subscribe(st, umx::Start::kOldest);
        umx_waitset_t ws = UMX_WAITSET_INIT;
        ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
        ready.fetch_add(1, std::memory_order_acq_rel);
        StPod out{};
        while (!done.load(std::memory_order_acquire)) {
          uint32_t op = rng.Range(0u, 99u);
          if (op < 40u) {
            umx::Err rc = sub.TryRecv(&out);
            ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
            if (rc == umx::Err::kOk) {
              ASSERT_EQ(out.crc, out.a ^ out.b ^ 0xF00DU);
              reads.fetch_add(1u, std::memory_order_relaxed);
            }
          } else if (op < 80u) {
            umx::Err rc = umx::StateGet(st, &out);
            ASSERT_EQ(rc, umx::Err::kOk);
            ASSERT_EQ(out.crc, out.a ^ out.b ^ 0xF00DU);
            reads.fetch_add(1u, std::memory_order_relaxed);
          } else if (op < 90u) {
            auto moved = std::move(sub);
            sub = std::move(moved);
          } else {
            umx_poll_item_t items[1] = { UMX_POLL_ITEM(sub.native_handle()) };
            size_t rcnt = 0u;
            (void)umx_wait_any(&ws, items, 1u, UMX_MS(1), &rcnt);
          }
        }
        ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
      });
    }
    while (ready.load(std::memory_order_acquire) < 3) std::this_thread::yield();

    std::vector<std::thread> writers;
    for (uint64_t w = 0u; w < 2u; ++w) {
      writers.emplace_back([&, w]() {
        auto pub = umx::Advertise(st);
        for (uint64_t i = 1u; i <= kWritesPerWriter; ++i) {
          uint64_t a = (w + 1u) * 100000ULL + i;
          uint64_t b = a * 3ULL + 7ULL;
          umx::Err rc = pub.Publish(StPod{a, b, a ^ b ^ 0xF00DU});
          ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kBusy);
        }
      });
    }
    for (auto &wt : writers) wt.join();
    done.store(true, std::memory_order_release);
    for (auto &rt : readers) rt.join();
    ASSERT_GT(reads.load(std::memory_order_acquire), 0u);
  }

  /* Part B: STATE_OBJ */
  static std::atomic<int> so_live{0};
  static std::atomic<int> so_ctors{0};
  static std::atomic<int> so_dtors{0};
  so_live.store(0, std::memory_order_relaxed);
  so_ctors.store(0, std::memory_order_relaxed);
  so_dtors.store(0, std::memory_order_relaxed);

  struct StObj {
    uint64_t    seq = 0u;
    std::string text;
    uint64_t    crc = 0u;

    StObj() noexcept {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StObj(uint64_t s, std::string t, uint64_t c) noexcept : seq(s), text(std::move(t)), crc(c) {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StObj(const StObj &o) noexcept : seq(o.seq), text(o.text), crc(o.crc) {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StObj(StObj &&o) noexcept : seq(o.seq), text(std::move(o.text)), crc(o.crc) {
      so_live.fetch_add(1, std::memory_order_relaxed);
      so_ctors.fetch_add(1, std::memory_order_relaxed);
    }
    StObj &operator=(const StObj &o) noexcept = default;
    StObj &operator=(StObj &&o) noexcept = default;
    ~StObj() noexcept {
      so_live.fetch_sub(1, std::memory_order_relaxed);
      so_dtors.fetch_add(1, std::memory_order_relaxed);
    }
  };

  {
    umx::Topic<StObj, 1> st;
    {
      auto p0 = umx::Advertise(st);
      ASSERT_EQ(p0.Emplace(1ULL, std::string("st_1"), 1ULL ^ 0xBEEFULL), umx::Err::kOk);
    }

    std::atomic<int>  ready{0};
    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0u};

    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
      readers.emplace_back([&, r]() {
        SplitMix64 rng(seed ^ (0xA000ULL + static_cast<uint64_t>(r)));
        auto sub = umx::Subscribe(st, umx::Start::kOldest);
        ready.fetch_add(1, std::memory_order_acq_rel);
        StObj out;
        while (!done.load(std::memory_order_acquire)) {
          uint32_t op = rng.Range(0u, 99u);
          if (op < 45u) {
            umx::Err rc = sub.TryRecv(&out);
            ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kEmpty);
            if (rc == umx::Err::kOk) {
              ASSERT_EQ(out.crc, out.seq ^ 0xBEEFULL);
              ASSERT_EQ(out.text, "st_" + std::to_string(out.seq));
              reads.fetch_add(1u, std::memory_order_relaxed);
            }
          } else if (op < 90u) {
            ASSERT_EQ(umx::StateGet(st, &out), umx::Err::kOk);
            ASSERT_EQ(out.crc, out.seq ^ 0xBEEFULL);
            ASSERT_EQ(out.text, "st_" + std::to_string(out.seq));
            reads.fetch_add(1u, std::memory_order_relaxed);
          } else {
            auto moved = std::move(sub);
            sub = std::move(moved);
          }
        }
      });
    }
    while (ready.load(std::memory_order_acquire) < 3) std::this_thread::yield();

    std::vector<std::thread> writers;
    for (uint64_t w = 0u; w < 2u; ++w) {
      writers.emplace_back([&, w]() {
        auto pub = umx::Advertise(st);
        for (uint64_t i = 1u; i <= kWritesPerWriter; ++i) {
          uint64_t seq = (w + 1u) * 100000ULL + i;
          umx::Err rc = pub.Emplace(seq, "st_" + std::to_string(seq), seq ^ 0xBEEFULL);
          ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kBusy);
        }
      });
    }
    for (auto &wt : writers) wt.join();
    done.store(true, std::memory_order_release);
    for (auto &rt : readers) rt.join();
    ASSERT_GT(reads.load(std::memory_order_acquire), 0u);
  }
  ASSERT_EQ(so_ctors.load(std::memory_order_acquire), so_dtors.load(std::memory_order_acquire));
  ASSERT_EQ(so_live.load(std::memory_order_acquire), 0);
}

}  // namespace
