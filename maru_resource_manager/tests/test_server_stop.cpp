#include "recovery_fixture.h"

#include <pthread.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <mutex>
#include <system_error>
#include <thread>
#include <utility>

#include "mutex_probe.h"
#include "tcp_server.h"

using namespace std::chrono_literals;

namespace {

constexpr auto kLimit = 5s;

class WorkerHeldBeforeSleep {
public:
    WorkerHeldBeforeSleep() { next = this; }
    ~WorkerHeldBeforeSleep() { next = nullptr; }

    void hold(std::condition_variable *condition, pthread_mutex_t *conditionMutex) {
        cv = condition;
        mutex = conditionMutex;
        auto resumed = resume.get_future();
        held.set_value();
        resumedInTime.set_value(resumed.wait_for(kLimit) == std::future_status::ready);
    }

    static inline std::atomic<WorkerHeldBeforeSleep *> next{nullptr};

    std::condition_variable *cv{nullptr};
    pthread_mutex_t *mutex{nullptr};
    std::promise<void> held;
    std::promise<void> resume;
    std::promise<bool> resumedInTime;
};

thread_local std::condition_variable *notifyProbe{nullptr};
thread_local int threadsUntilFailure{-1};

class TcpServerStopTest : public HeaderRecoveryTest {};

}  // namespace

extern "C" void __real__ZNSt18condition_variable4waitERSt11unique_lockISt5mutexE(
    std::condition_variable *cv, std::unique_lock<std::mutex> &lock);
extern "C" void __real__ZNSt18condition_variable10notify_allEv(std::condition_variable *cv);
// INTENTIONAL: the state is a unique_ptr of a private type; the C++ ABI passes its address.
extern "C" void __real__ZNSt6thread15_M_start_threadESt10unique_ptrINS_6_StateESt14default_deleteIS1_EEPFvvE(
    std::thread *thread, void *state, void (*depend)());

extern "C" void __wrap__ZNSt18condition_variable4waitERSt11unique_lockISt5mutexE(
    std::condition_variable *cv, std::unique_lock<std::mutex> &lock) {
    if (auto *worker = WorkerHeldBeforeSleep::next.exchange(nullptr))
        worker->hold(cv, lock.mutex()->native_handle());
    __real__ZNSt18condition_variable4waitERSt11unique_lockISt5mutexE(cv, lock);
}

extern "C" void __wrap__ZNSt18condition_variable10notify_allEv(std::condition_variable *cv) {
    __real__ZNSt18condition_variable10notify_allEv(cv);
    if (notifyProbe == cv && mutexProbe.reached)
        std::exchange(mutexProbe.reached, nullptr)->set_value();
}

extern "C" void __wrap__ZNSt6thread15_M_start_threadESt10unique_ptrINS_6_StateESt14default_deleteIS1_EEPFvvE(
    std::thread *thread, void *state, void (*depend)()) {
    if (threadsUntilFailure >= 0 && threadsUntilFailure-- == 0)
        throw std::system_error(EAGAIN, std::generic_category(), "injected");
    __real__ZNSt6thread15_M_start_threadESt10unique_ptrINS_6_StateESt14default_deleteIS1_EEPFvvE(
        thread, state, depend);
}

TEST_F(TcpServerStopTest, WakesAWorkerThatCheckedForStopButIsNotYetAsleep) {
    PoolManager pm(state);
    WorkerHeldBeforeSleep worker;
    TcpServer server(pm, "127.0.0.1", 0, 1);
    ASSERT_EQ(server.start(), 0);
    ASSERT_EQ(worker.held.get_future().wait_for(kLimit), std::future_status::ready)
        << "std::condition_variable::wait() was not intercepted";

    auto stopped = std::async(std::launch::async, [&] {
        mutexProbe = {worker.mutex, MutexEvent::BeforeLock, &worker.resume};
        notifyProbe = worker.cv;
        server.stop();
    });
    EXPECT_TRUE(worker.resumedInTime.get_future().get())
        << "stop() neither waited for the queue lock nor notified the workers";
    EXPECT_EQ(stopped.wait_for(kLimit), std::future_status::ready)
        << "stop() is still joining a worker that missed the notification";

    const auto deadline = std::chrono::steady_clock::now() + kLimit;
    while (stopped.wait_for(1ms) != std::future_status::ready) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::fprintf(stderr, "stop() did not return after another notification\n");
            std::abort();
        }
        worker.cv->notify_all();
    }
    stopped.get();
}

TEST_F(TcpServerStopTest, DoesNotWaitForAWorkerThatCouldNotBeCreated) {
    PoolManager pm(state);
    TcpServer server(pm, "127.0.0.1", 0, 2);
    threadsUntilFailure = 1;
    ASSERT_THROW(server.start(), std::system_error);

    auto stopped = std::async(std::launch::async, [&] { server.stop(); });
    if (stopped.wait_for(kLimit) != std::future_status::ready) {
        std::fprintf(stderr, "stop() is waiting for a worker that was never created\n");
        std::abort();
    }
    stopped.get();
}
