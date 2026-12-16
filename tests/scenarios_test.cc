#include <umx/topic.hpp>
#include <umx_poll/poll.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace {

TEST(ScenariosTest, SensorOverwriteBootLogAndLosslessCommandHandoff) {
  /* Sensor State_PP init + UMX_OVERWRITE drop counting */
  struct Sample { uint32_t seq; float v; };
  umx::Topic<Sample, 1> cfg;
  auto cfg_p = umx::Advertise(cfg);
  ASSERT_EQ(cfg_p.Publish(Sample{1u, 1.5f}), umx::Err::kOk);
  Sample cfg_out{};
  ASSERT_EQ(umx::StateGet(cfg, &cfg_out), umx::Err::kOk);
  ASSERT_EQ(cfg_out.seq, 1u);

  umx::Topic<Sample, 4, umx::Mode::kOverwrite> sens;
  auto sens_p = umx::Advertise(sens);
  auto sens_s = umx::Subscribe(sens);
  for (uint32_t i = 1u; i <= 12u; ++i) {
    ASSERT_EQ(sens_p.Publish(Sample{i, static_cast<float>(i)}), umx::Err::kOk);
  }
  ASSERT_GT(sens_s.DroppedBytes(), 0u);
  Sample last{};
  uint32_t got = 0u;
  while (sens_s.TryRecv(&last) == umx::Err::kOk) ++got;
  ASSERT_GE(got, 1u);
  ASSERT_EQ(last.seq, 12u);

  /* Lossless 0-sub boot retention, drop-new, and 1->0 close g0 advance */
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> log_q;
  auto log_p = umx::Advertise(log_q);
  for (uint32_t i = 1u; i <= 4u; ++i) ASSERT_EQ(log_p.Publish(i), umx::Err::kOk);
  ASSERT_EQ(log_p.Publish(5u), umx::Err::kFull);

  {
    auto log_s = umx::Subscribe(log_q, umx::Start::kOldest);
    uint32_t val = 0u;
    ASSERT_EQ(log_s.TryRecv(&val), umx::Err::kOk);
    ASSERT_EQ(val, 1u);
    ASSERT_EQ(log_s.TryRecv(&val), umx::Err::kOk);
    ASSERT_EQ(val, 2u);
  }
  auto log_s2 = umx::Subscribe(log_q, umx::Start::kOldest);
  uint32_t v3 = 0u, v4 = 0u;
  ASSERT_EQ(log_s2.TryRecv(&v3), umx::Err::kOk);
  ASSERT_EQ(v3, 3u);
  ASSERT_EQ(log_s2.TryRecv(&v4), umx::Err::kOk);
  ASSERT_EQ(v4, 4u);
}

TEST(ScenariosTest, ParseDispatchCompetingPoolZeroCopyBytesAndCallbackWorker) {
  struct Packet { uint32_t id; uint32_t weight; bool stop; };
  umx::BytesTopic<256, umx::Mode::kLossless> raw_rx;
  umx::Topic<uint32_t, 1> status_st;
  umx::Topic<Packet, 16, umx::Mode::kCompeting> pool_q;

  std::atomic<uint64_t> weight_sum{0u};
  std::atomic<uint32_t> processed{0u};
  constexpr uint32_t kJobs = 40u;

  std::vector<std::thread> workers;
  for (int i = 0; i < 3; ++i) {
    workers.emplace_back([&]() {
      auto ws = umx::Subscribe(pool_q);
      for (;;) {
        Packet pkt{};
        ASSERT_EQ(ws.Recv(&pkt, UMX_WAIT_FOREVER), umx::Err::kOk);
        if (pkt.stop) return;
        weight_sum.fetch_add(pkt.weight, std::memory_order_relaxed);
        processed.fetch_add(1u, std::memory_order_acq_rel);
      }
    });
  }

  std::thread parser([&]() {
    auto rx_s = umx::Subscribe(raw_rx);
    auto st_p = umx::Advertise(status_st);
    auto wk_p = umx::Advertise(pool_q);
    for (uint32_t seen = 0u; seen < kJobs;) {
      umx::BytesView bv;
      if (rx_s.TryRecvView(&bv) != umx::Err::kOk) {
        ASSERT_EQ(rx_s.Wait(200), umx::Err::kOk);
        continue;
      }
      ASSERT_EQ(bv.size(), sizeof(uint32_t));
      uint32_t w = 0u;
      std::memcpy(&w, bv.data(), sizeof(w));
      bv.Release();
      ++seen;
      (void)st_p.Publish(seen);
      while (wk_p.Publish(Packet{seen, w, false}) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
    for (int i = 0; i < 3; ++i) {
      while (wk_p.Publish(Packet{0u, 0u, true}) == umx::Err::kFull) {
        std::this_thread::yield();
      }
    }
  });

  auto rx_p = umx::Advertise(raw_rx);
  for (uint32_t i = 1u; i <= kJobs; ++i) {
    umx::BytesLoan l;
    while (rx_p.Loan(16u, &l) == umx::Err::kFull) {
      std::this_thread::yield();
    }
    std::memcpy(l.data(), &i, sizeof(i));
    ASSERT_EQ(l.Send(sizeof(i)), umx::Err::kOk);
  }

  parser.join();
  for (auto &w : workers) w.join();
  uint32_t fin_st = 0u;
  ASSERT_EQ(umx::StateGet(status_st, &fin_st), umx::Err::kOk);
  ASSERT_EQ(fin_st, kJobs);
  ASSERT_EQ(processed.load(), kJobs);
  ASSERT_EQ(weight_sum.load(), static_cast<uint64_t>(kJobs) * (kJobs + 1u) / 2u);

  /* External callback + umx_wait_any multiplexer */
  umx::Topic<uint32_t, 4, umx::Mode::kLossless> ch_a, ch_b;
  auto pa = umx::Advertise(ch_a), pb = umx::Advertise(ch_b);
  auto sa = umx::Subscribe(ch_a), sb = umx::Subscribe(ch_b);
  umx_waitset_t ws = UMX_WAITSET_INIT;
  ASSERT_EQ(umx_waitset_init(&ws), UMX_OK);
  umx_poll_item_t items[2] = { UMX_POLL_ITEM(sa.native_handle()), UMX_POLL_ITEM(sb.native_handle()) };
  size_t ready = 0u;
  ASSERT_EQ(umx_wait_any(&ws, items, 2u, UMX_NO_WAIT, &ready), UMX_ERR_TIMEOUT);
  ASSERT_EQ(pb.Publish(88u), umx::Err::kOk);
  ASSERT_EQ(umx_wait_any(&ws, items, 2u, UMX_MS(50), &ready), UMX_OK);
  ASSERT_EQ(ready, 1u);
  ASSERT_FALSE(items[0].ready);
  ASSERT_TRUE(items[1].ready);
  uint32_t got_b = 0u;
  ASSERT_EQ(sb.TryRecv(&got_b), umx::Err::kOk);
  ASSERT_EQ(got_b, 88u);
  ASSERT_EQ(umx_waitset_destroy(&ws), UMX_OK);
  (void)pa;
}

uint32_t Fnv1a32(const uint8_t *data, size_t len) noexcept {
  uint32_t h = 2166136261u;
  for (size_t i = 0u; i < len; ++i) {
    h ^= static_cast<uint32_t>(data[i]);
    h *= 16777619u;
  }
  return h;
}

void FillVarFrame(uint8_t *buf, uint32_t prod_id, uint32_t seq, uint32_t len) noexcept {
  ASSERT_GE(len, 12u);
  ASSERT_LE(len, 48u);
  std::memcpy(buf, &prod_id, sizeof(prod_id));
  std::memcpy(buf + 4u, &seq, sizeof(seq));
  for (uint32_t i = 8u; i < len - 4u; ++i) {
    buf[i] = static_cast<uint8_t>((prod_id * 31u + seq * 13u + i) & 0xFFu);
  }
  uint32_t crc = Fnv1a32(buf, len - 4u);
  std::memcpy(buf + (len - 4u), &crc, sizeof(crc));
}

void VerifyVarFrame(const uint8_t *buf, uint32_t len, uint32_t *out_prod, uint32_t *out_seq) {
  ASSERT_GE(len, 12u);
  ASSERT_LE(len, 48u);
  uint32_t prod_id = 0u, seq = 0u, expected_crc = 0u;
  std::memcpy(&prod_id, buf, sizeof(prod_id));
  std::memcpy(&seq, buf + 4u, sizeof(seq));
  std::memcpy(&expected_crc, buf + (len - 4u), sizeof(expected_crc));
  for (uint32_t i = 8u; i < len - 4u; ++i) {
    ASSERT_EQ(buf[i], static_cast<uint8_t>((prod_id * 31u + seq * 13u + i) & 0xFFu));
  }
  ASSERT_EQ(expected_crc, Fnv1a32(buf, len - 4u));
  *out_prod = prod_id;
  *out_seq = seq;
}

TEST(ScenariosTest, HighConcurrencyVarLenBytesStressAllThreeModes) {
  /* Part 1: Overwrite mode (4P x 150 msgs + 4 fast & 2 slow readers) */
  {
    umx::BytesTopic<512, umx::Mode::kOverwrite> topic;
    constexpr uint32_t kProds = 4u, kPerProd = 150u;
    std::atomic<int>      readers_ready{0};
    std::atomic<bool>     producers_done{false};
    std::atomic<uint64_t> total_valid{0u};

    std::vector<std::thread> readers;
    for (int r = 0; r < 6; ++r) {
      readers.emplace_back([&, r]() {
        auto sub = umx::Subscribe(topic, umx::Start::kOldest);
        uint32_t last_seq[kProds] = {};
        uint8_t  buf[64] = {};
        uint32_t reads = 0u;
        readers_ready.fetch_add(1, std::memory_order_acq_rel);
        while (!producers_done.load(std::memory_order_acquire) || sub.HasData()) {
          uint32_t rlen = 0u;
          umx::Err rc = sub.TryRecv(buf, sizeof(buf), &rlen);
          if (rc == umx::Err::kOk) {
            if (rlen > 0u) {
              uint32_t pid = 0u, seq = 0u;
              VerifyVarFrame(buf, rlen, &pid, &seq);
              ASSERT_LT(pid, kProds);
              ASSERT_GT(seq, last_seq[pid]);
              last_seq[pid] = seq;
            }
            total_valid.fetch_add(1u, std::memory_order_relaxed);
            ++reads;
            if (r >= 4 && (reads % 5u) == 0u) {
              std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
          } else {
            ASSERT_EQ(rc, umx::Err::kEmpty);
            std::this_thread::yield();
          }
        }
      });
    }

    while (readers_ready.load(std::memory_order_acquire) < 6) {
      std::this_thread::yield();
    }

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(topic);
        uint8_t frame[48] = {};
        uint32_t seq = 0u;
        for (uint32_t i = 1u; i <= kPerProd; ++i) {
          umx::Err rc;
          if ((i % 10u) == 0u) {
            do {
              rc = pub.Publish(nullptr, 0u);
              ASSERT_TRUE(rc == umx::Err::kOk || rc == umx::Err::kBusy);
              if (rc == umx::Err::kBusy) std::this_thread::yield();
            } while (rc != umx::Err::kOk);
          } else {
            ++seq;
            uint32_t len = 12u + ((p * 7u + i * 5u) % 37u);
            FillVarFrame(frame, p, seq, len);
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
    ASSERT_GT(total_valid.load(std::memory_order_acquire), 0u);
  }

  /* Part 2: Lossless mode (4P x 100 msgs mixing Publish & Loan+shrink + 3S = 2 TryRecv + 1 TryRecvView) */
  {
    umx::BytesTopic<512, umx::Mode::kLossless> topic;
    constexpr uint32_t kProds = 4u, kPerProd = 100u, kNonEmptyPerProd = 90u, kEmptyTotal = 40u, kAllTotal = 400u;

    auto sub0 = umx::Subscribe(topic, umx::Start::kOldest);
    auto sub1 = umx::Subscribe(topic, umx::Start::kOldest);
    auto sub2 = umx::Subscribe(topic, umx::Start::kOldest);

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(topic);
        uint8_t frame[48] = {};
        uint32_t seq = 0u;
        for (uint32_t i = 1u; i <= kPerProd; ++i) {
          bool use_loan = ((i % 2u) == 0u);
          if ((i % 10u) == 0u) {
            if (use_loan) {
              umx::BytesLoan l;
              while (pub.Loan(48u, &l) == umx::Err::kFull) std::this_thread::yield();
              ASSERT_EQ(l.Send(0u), umx::Err::kOk);
            } else {
              while (pub.Publish(nullptr, 0u) == umx::Err::kFull) std::this_thread::yield();
            }
          } else {
            ++seq;
            uint32_t len = 12u + ((p * 11u + i * 3u) % 37u);
            if (use_loan) {
              umx::BytesLoan l;
              while (pub.Loan(48u, &l) == umx::Err::kFull) std::this_thread::yield();
              FillVarFrame(l.data(), p, seq, len);
              ASSERT_EQ(l.Send(len), umx::Err::kOk);
            } else {
              FillVarFrame(frame, p, seq, len);
              while (pub.Publish(frame, len) == umx::Err::kFull) std::this_thread::yield();
            }
          }
        }
      });
    }

    auto run_copy_sub = [&](umx::BytesSubscriber &sub) {
      uint32_t expected[kProds] = {1u, 1u, 1u, 1u};
      uint32_t empty_cnt = 0u, total = 0u;
      uint8_t  buf[64] = {};
      while (total < kAllTotal) {
        uint32_t rlen = 0u;
        umx::Err rc = sub.TryRecv(buf, sizeof(buf), &rlen);
        if (rc == umx::Err::kOk) {
          if (rlen == 0u) {
            ++empty_cnt;
          } else {
            uint32_t pid = 0u, seq = 0u;
            VerifyVarFrame(buf, rlen, &pid, &seq);
            ASSERT_LT(pid, kProds);
            ASSERT_EQ(seq, expected[pid]);
            ++expected[pid];
          }
          ++total;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      }
      ASSERT_EQ(empty_cnt, kEmptyTotal);
      for (uint32_t p = 0u; p < kProds; ++p) ASSERT_EQ(expected[p], kNonEmptyPerProd + 1u);
    };

    auto run_view_sub = [&](umx::BytesSubscriber &sub) {
      uint32_t expected[kProds] = {1u, 1u, 1u, 1u};
      uint32_t empty_cnt = 0u, total = 0u;
      while (total < kAllTotal) {
        umx::BytesView bv;
        umx::Err rc = sub.TryRecvView(&bv);
        if (rc == umx::Err::kOk) {
          ASSERT_TRUE(bv.valid());
          if (bv.size() == 0u) {
            ++empty_cnt;
          } else {
            uint32_t pid = 0u, seq = 0u;
            VerifyVarFrame(bv.data(), bv.size(), &pid, &seq);
            ASSERT_LT(pid, kProds);
            ASSERT_EQ(seq, expected[pid]);
            ++expected[pid];
          }
          bv.Release();
          ++total;
        } else {
          ASSERT_EQ(rc, umx::Err::kEmpty);
          std::this_thread::yield();
        }
      }
      ASSERT_EQ(empty_cnt, kEmptyTotal);
      for (uint32_t p = 0u; p < kProds; ++p) ASSERT_EQ(expected[p], kNonEmptyPerProd + 1u);
    };

    std::thread ts0(run_copy_sub, std::ref(sub0));
    std::thread ts1(run_copy_sub, std::ref(sub1));
    std::thread ts2(run_view_sub, std::ref(sub2));
    for (auto &pt : producers) pt.join();
    ts0.join();
    ts1.join();
    ts2.join();
  }

  /* Part 3: Competing mode (4P x 100 msgs + 4C = 2 TryRecv + 2 TryRecvView) */
  {
    umx::BytesTopic<512, umx::Mode::kCompeting> topic;
    constexpr uint32_t kProds = 4u, kPerProd = 100u, kNonEmptyPerProd = 90u;
    constexpr uint32_t kEmptyTotal = 40u, kNonEmptyTotal = kProds * kNonEmptyPerProd, kAllTotal = 400u;

    std::atomic<uint32_t> empty_cnt{0u};
    std::atomic<uint32_t> non_empty_cnt{0u};
    std::atomic<uint32_t> seen[kNonEmptyTotal];
    for (uint32_t k = 0u; k < kNonEmptyTotal; ++k) seen[k].store(0u, std::memory_order_relaxed);

    std::vector<std::thread> consumers;
    for (int c = 0; c < 4; ++c) {
      consumers.emplace_back([&, c]() {
        auto sub = umx::Subscribe(topic, umx::Start::kOldest);
        uint8_t buf[64] = {};
        bool use_view = (c >= 2);
        while (empty_cnt.load(std::memory_order_acquire) +
                   non_empty_cnt.load(std::memory_order_acquire) < kAllTotal) {
          if (use_view) {
            umx::BytesView bv;
            umx::Err rc = sub.TryRecvView(&bv);
            if (rc == umx::Err::kOk) {
              ASSERT_TRUE(bv.valid());
              if (bv.size() == 0u) {
                empty_cnt.fetch_add(1u, std::memory_order_acq_rel);
              } else {
                uint32_t pid = 0u, seq = 0u;
                VerifyVarFrame(bv.data(), bv.size(), &pid, &seq);
                ASSERT_LT(pid, kProds);
                ASSERT_GE(seq, 1u);
                ASSERT_LE(seq, kNonEmptyPerProd);
                ASSERT_EQ(seen[pid * kNonEmptyPerProd + (seq - 1u)].fetch_add(1u, std::memory_order_relaxed), 0u);
                non_empty_cnt.fetch_add(1u, std::memory_order_acq_rel);
              }
              bv.Release();
              continue;
            }
            ASSERT_EQ(rc, umx::Err::kEmpty);
          } else {
            uint32_t rlen = 0u;
            umx::Err rc = sub.TryRecv(buf, sizeof(buf), &rlen);
            if (rc == umx::Err::kOk) {
              if (rlen == 0u) {
                empty_cnt.fetch_add(1u, std::memory_order_acq_rel);
              } else {
                uint32_t pid = 0u, seq = 0u;
                VerifyVarFrame(buf, rlen, &pid, &seq);
                ASSERT_LT(pid, kProds);
                ASSERT_GE(seq, 1u);
                ASSERT_LE(seq, kNonEmptyPerProd);
                ASSERT_EQ(seen[pid * kNonEmptyPerProd + (seq - 1u)].fetch_add(1u, std::memory_order_relaxed), 0u);
                non_empty_cnt.fetch_add(1u, std::memory_order_acq_rel);
              }
              continue;
            }
            ASSERT_EQ(rc, umx::Err::kEmpty);
          }
          umx::Err wrc = sub.Wait(5);
          ASSERT_TRUE(wrc == umx::Err::kOk || wrc == umx::Err::kTimeout);
        }
      });
    }

    std::vector<std::thread> producers;
    for (uint32_t p = 0u; p < kProds; ++p) {
      producers.emplace_back([&, p]() {
        auto pub = umx::Advertise(topic);
        uint8_t frame[48] = {};
        uint32_t seq = 0u;
        for (uint32_t i = 1u; i <= kPerProd; ++i) {
          bool use_loan = ((i % 2u) == 1u);
          if ((i % 10u) == 0u) {
            if (use_loan) {
              umx::BytesLoan l;
              while (pub.Loan(48u, &l) == umx::Err::kFull) std::this_thread::yield();
              ASSERT_EQ(l.Send(0u), umx::Err::kOk);
            } else {
              while (pub.Publish(nullptr, 0u) == umx::Err::kFull) std::this_thread::yield();
            }
          } else {
            ++seq;
            uint32_t len = 12u + ((p * 13u + i * 7u) % 37u);
            if (use_loan) {
              umx::BytesLoan l;
              while (pub.Loan(48u, &l) == umx::Err::kFull) std::this_thread::yield();
              FillVarFrame(l.data(), p, seq, len);
              ASSERT_EQ(l.Send(len), umx::Err::kOk);
            } else {
              FillVarFrame(frame, p, seq, len);
              while (pub.Publish(frame, len) == umx::Err::kFull) std::this_thread::yield();
            }
          }
        }
      });
    }

    for (auto &pt : producers) pt.join();
    for (auto &ct : consumers) ct.join();
    ASSERT_EQ(empty_cnt.load(std::memory_order_acquire), kEmptyTotal);
    ASSERT_EQ(non_empty_cnt.load(std::memory_order_acquire), kNonEmptyTotal);
    for (uint32_t k = 0u; k < kNonEmptyTotal; ++k) {
      ASSERT_EQ(seen[k].load(std::memory_order_acquire), 1u);
    }
  }
}

}  // namespace

