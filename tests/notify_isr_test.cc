#include <gtest/gtest.h>

#if defined(__linux__)

#include <umx/event_loop.h>
#include <umx/node.h>
#include <umx/waker.h>
#include <umx/waker_posix.h>
#include <umx_pal/pal.h>

#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <poll.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>

namespace {

struct IsrPod {
  uint32_t seq;
  uint32_t tag;
};

struct SigIsrState {
  std::atomic<bool> active{false};
  std::atomic<uint32_t> in_handler{0u};
  std::atomic<uint32_t> seq{0u};
  std::atomic<uint32_t> irq_hits{0u};
  std::atomic<uint32_t> bcast_ok{0u};
  std::atomic<uint32_t> loop_ok{0u};
  std::atomic<uint32_t> stream_ok{0u};
  std::atomic<uint32_t> stream_full{0u};

  umx::Publisher<IsrPod> *pub_bcast{nullptr};
  umx::Publisher<IsrPod> *pub_loop{nullptr};
  umx::Publisher<IsrPod> *pub_stream_efd{nullptr};
};

std::atomic<SigIsrState *> g_sig_state{nullptr};

// Strictly async-signal-safe handler: only Publish() (lock-free, no mutex,
// no heap) and atomic counters.
void OnIsrSignal(int) {
  SigIsrState *st = g_sig_state.load(std::memory_order_acquire);
  if (!st || !st->active.load(std::memory_order_acquire)) {
    return;
  }
  st->in_handler.fetch_add(1u, std::memory_order_acq_rel);
  if (st->active.load(std::memory_order_acquire)) {
    const uint32_t s = st->seq.fetch_add(1u, std::memory_order_acq_rel) + 1u;
    if (st->pub_bcast &&
        st->pub_bcast->Publish(IsrPod{s, 0xA1u}) == UMX_OK) {
      st->bcast_ok.fetch_add(1u, std::memory_order_acq_rel);
    }
    if (st->pub_loop &&
        st->pub_loop->Publish(IsrPod{s, 0xA2u}) == UMX_OK) {
      st->loop_ok.fetch_add(1u, std::memory_order_acq_rel);
    }
    if (st->pub_stream_efd) {
      const umx_err rc = st->pub_stream_efd->Publish(IsrPod{s, 0xA3u});
      if (rc == UMX_OK) {
        st->stream_ok.fetch_add(1u, std::memory_order_acq_rel);
      } else {
        st->stream_full.fetch_add(1u, std::memory_order_acq_rel);
      }
    }
    st->irq_hits.fetch_add(1u, std::memory_order_acq_rel);
  }
  st->in_handler.fetch_sub(1u, std::memory_order_acq_rel);
}

bool PollEventfdRetryEintr(int efd, int timeout_ms) noexcept {
  struct pollfd pfd {};
  pfd.fd = efd;
  pfd.events = POLLIN;
  for (;;) {
    const int rc = ::poll(&pfd, 1, timeout_ms);
    if (rc < 0 && errno == EINTR) {
      continue;
    }
    if (rc <= 0 || (pfd.revents & POLLIN) == 0) {
      return false;
    }
    uint64_t val = 0u;
    ssize_t n = 0;
    do {
      n = ::read(efd, &val, sizeof(val));
    } while (n < 0 && errno == EINTR);
    return n == static_cast<ssize_t>(sizeof(val)) && val > 0u;
  }
}

TEST(NotifyIsrTest, SigalrmPublishWakesRecvEventLoopAndEventfd) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_isr_sigalrm";
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto bcfg = umx::TopicConfig::Broadcast(16u);
  const auto scfg = umx::TopicConfig::Stream(8u);

  auto pub_bcast = node.Advertise<IsrPod>("/isr/sigalrm/bcast", bcfg);
  auto sub_bcast = node.Subscribe<IsrPod>("/isr/sigalrm/bcast", bcfg);
  auto pub_loop = node.Advertise<IsrPod>("/isr/sigalrm/loop", bcfg);
  auto sub_loop = node.Subscribe<IsrPod>("/isr/sigalrm/loop", bcfg);
  auto pub_stream = node.Advertise<IsrPod>("/isr/sigalrm/stream", scfg);
  auto sub_stream = node.Subscribe<IsrPod>(
      "/isr/sigalrm/stream", scfg,
      umx::SubscribeOptions{umx::OverflowMode::kOverwrite, umx::History::kLatest,
                            0u});
  ASSERT_TRUE(pub_bcast.valid() && sub_bcast.valid());
  ASSERT_TRUE(pub_loop.valid() && sub_loop.valid());
  ASSERT_TRUE(pub_stream.valid() && sub_stream.valid());

  const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  ASSERT_GE(efd, 0);
  umx::WakerRegistration efd_reg;
  ASSERT_EQ(efd_reg.Register(sub_stream, umx_waker_eventfd(efd)), UMX_OK);

  umx::EventLoop loop;
  std::atomic<uint32_t> loop_hits{0u};
  auto h = loop.OnData(sub_loop, [&loop_hits](const IsrPod &msg) {
    ASSERT_EQ(msg.tag, 0xA2u);
    loop_hits.fetch_add(1u, std::memory_order_acq_rel);
  });
  ASSERT_TRUE(h.valid());

  SigIsrState st{};
  st.pub_bcast = &pub_bcast;
  st.pub_loop = &pub_loop;
  st.pub_stream_efd = &pub_stream;
  st.active.store(true, std::memory_order_release);
  g_sig_state.store(&st, std::memory_order_release);

  struct sigaction sa {};
  sa.sa_handler = &OnIsrSignal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART;
  struct sigaction old_sa {};
  ASSERT_EQ(::sigaction(SIGALRM, &sa, &old_sa), 0);

  struct itimerval it {};
  it.it_interval.tv_sec = 0;
  it.it_interval.tv_usec = 2000;
  it.it_value.tv_sec = 0;
  it.it_value.tv_usec = 2000;
  ASSERT_EQ(::setitimer(ITIMER_REAL, &it, nullptr), 0);

  // 1) Verify blocking sub.Recv() wakes from SIGALRM Publish.
  IsrPod bmsg{};
  ASSERT_EQ(
      sub_bcast.Recv(&bmsg, 2000LL * static_cast<int64_t>(umx::pal::kNsPerMs)),
      UMX_OK);
  ASSERT_EQ(bmsg.tag, 0xA1u);

  // 2) Verify EventLoop::RunOnce() wakes and dispatches from SIGALRM Publish.
  const uint64_t loop_deadline =
      umx::pal::MonotonicTimeNs() + 2000ULL * umx::pal::kNsPerMs;
  while (loop_hits.load(std::memory_order_acquire) == 0u &&
         umx::pal::MonotonicTimeNs() < loop_deadline) {
    const umx_err lrc =
        loop.RunOnce(200LL * static_cast<int64_t>(umx::pal::kNsPerMs));
    ASSERT_TRUE(lrc == UMX_OK || lrc == UMX_ERR_TIMEOUT);
  }
  ASSERT_GT(loop_hits.load(std::memory_order_acquire), 0u);

  // 3) Verify Stream(kOverwrite) + umx_waker_eventfd + poll() wakes cleanly.
  uint32_t stream_received = 0u;
  IsrPod smsg{};
  if (sub_stream.TryRecv(&smsg) == UMX_OK) {
    ++stream_received;
  } else {
    ASSERT_TRUE(PollEventfdRetryEintr(efd, 2000));
    while (sub_stream.TryRecv(&smsg) == UMX_OK) {
      ASSERT_EQ(smsg.tag, 0xA3u);
      ++stream_received;
    }
  }
  ASSERT_GT(stream_received, 0u);

  // Clean disarm BEFORE destroying UMX resources.
  struct itimerval stop_it {};
  ASSERT_EQ(::setitimer(ITIMER_REAL, &stop_it, nullptr), 0);
  st.active.store(false, std::memory_order_seq_cst);
  ASSERT_EQ(::sigaction(SIGALRM, &old_sa, nullptr), 0);
  while (st.in_handler.load(std::memory_order_acquire) != 0u) {
    std::this_thread::yield();
  }
  g_sig_state.store(nullptr, std::memory_order_seq_cst);

  ASSERT_GT(st.irq_hits.load(std::memory_order_acquire), 0u);
  ASSERT_EQ(st.bcast_ok.load(std::memory_order_acquire),
            st.irq_hits.load(std::memory_order_acquire));
  ASSERT_GT(st.stream_ok.load(std::memory_order_acquire), 0u);

  efd_reg.Unregister();
  ::close(efd);
}

TEST(NotifyIsrTest, Sigusr1BurstFromThreadPreemptingReceiver) {
  umx::NodeOptions nopts{};
  nopts.domain = "notify_isr_sigusr1";
  umx::Node node(nopts);
  ASSERT_TRUE(node.valid());

  const auto bcfg = umx::TopicConfig::Broadcast(32u);
  const auto scfg = umx::TopicConfig::Stream(4u);

  auto pub_bcast = node.Advertise<IsrPod>("/isr/sigusr1/bcast", bcfg);
  auto sub_bcast = node.Subscribe<IsrPod>("/isr/sigusr1/bcast", bcfg);
  auto pub_stream = node.Advertise<IsrPod>("/isr/sigusr1/stream", scfg);
  auto sub_stream = node.Subscribe<IsrPod>(
      "/isr/sigusr1/stream", scfg,
      umx::SubscribeOptions{umx::OverflowMode::kOverwrite, umx::History::kLatest,
                            0u});
  ASSERT_TRUE(pub_bcast.valid() && sub_bcast.valid());
  ASSERT_TRUE(pub_stream.valid() && sub_stream.valid());

  const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  ASSERT_GE(efd, 0);
  umx::WakerRegistration efd_reg;
  ASSERT_EQ(efd_reg.Register(sub_stream, umx_waker_eventfd(efd)), UMX_OK);

  SigIsrState st{};
  st.pub_bcast = &pub_bcast;
  st.pub_stream_efd = &pub_stream;
  st.active.store(true, std::memory_order_release);
  g_sig_state.store(&st, std::memory_order_release);

  struct sigaction sa {};
  sa.sa_handler = &OnIsrSignal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART;
  struct sigaction old_sa {};
  ASSERT_EQ(::sigaction(SIGUSR1, &sa, &old_sa), 0);

  constexpr uint32_t kBurstSignals = 40u;
  const pthread_t target_tid = ::pthread_self();
  std::thread sender([&]() {
    for (uint32_t i = 0u; i < kBurstSignals; ++i) {
      (void)::pthread_kill(target_tid, SIGUSR1);
      std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
  });

  uint32_t stream_got = 0u;
  const uint64_t deadline =
      umx::pal::MonotonicTimeNs() + 3000ULL * umx::pal::kNsPerMs;
  while ((st.irq_hits.load(std::memory_order_acquire) < 5u || stream_got == 0u) &&
         umx::pal::MonotonicTimeNs() < deadline) {
    IsrPod m{};
    while (sub_stream.TryRecv(&m) == UMX_OK) {
      ASSERT_EQ(m.tag, 0xA3u);
      ++stream_got;
    }
    if (stream_got == 0u) {
      (void)PollEventfdRetryEintr(efd, 50);
    }
  }

  sender.join();
  st.active.store(false, std::memory_order_seq_cst);
  ASSERT_EQ(::sigaction(SIGUSR1, &old_sa, nullptr), 0);
  while (st.in_handler.load(std::memory_order_acquire) != 0u) {
    std::this_thread::yield();
  }
  g_sig_state.store(nullptr, std::memory_order_seq_cst);

  // Drain any remaining items from Stream and Broadcast.
  IsrPod drain{};
  while (sub_stream.TryRecv(&drain) == UMX_OK) {
    ASSERT_EQ(drain.tag, 0xA3u);
    ++stream_got;
  }
  uint32_t bcast_got = 0u;
  while (sub_bcast.TryRecv(&drain) == UMX_OK) {
    ASSERT_EQ(drain.tag, 0xA1u);
    ++bcast_got;
  }

  ASSERT_GT(st.irq_hits.load(std::memory_order_acquire), 0u);
  ASSERT_GT(stream_got, 0u);
  ASSERT_GT(bcast_got, 0u);

  efd_reg.Unregister();
  ::close(efd);
}

}  // namespace

#endif  // defined(__linux__)
