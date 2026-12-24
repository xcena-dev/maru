#pragma once

#include <pthread.h>

#include <future>

enum class MutexEvent { BeforeLock, AfterUnlock };

struct MutexProbe {
    pthread_mutex_t *mutex{nullptr};
    MutexEvent event{MutexEvent::BeforeLock};
    std::promise<void> *reached{nullptr};
};

inline thread_local MutexProbe mutexProbe;
