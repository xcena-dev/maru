#include "recovery_fixture.h"

#include <pthread.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <mutex>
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

class TcpServerStopTest : public HeaderRecoveryTest {};

}  // namespace

extern "C" void __real__ZNSt18condition_variable4waitERSt11unique_lockISt5mutexE(
    std::condition_variable *cv, std::unique_lock<std::mutex> &lock);
extern "C" void __real__ZNSt18condition_variable10notify_allEv(std::condition_variable *cv);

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
