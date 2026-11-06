#include "thread_pool.h"

#include <exception>
#include <iostream>
#include <stdexcept>
#include <utility>

ThreadPool::ThreadPool(std::size_t worker_count, std::size_t queue_capacity)
    : queue_capacity(queue_capacity) {
    if (worker_count == 0 || queue_capacity == 0) {
        throw std::invalid_argument(
            "thread pool workers and queue capacity must be positive");
    }

    try {
        workers.reserve(worker_count);
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers.emplace_back([this] { worker_loop(); });
        }
    } catch (...) {
        shutdown();
        throw;
    }
}

ThreadPool::~ThreadPool() {
    shutdown();
}

bool ThreadPool::try_submit(std::function<void()> task) {
    if (!task) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(queue_mutex);
        if (stopping || tasks.size() >= queue_capacity) {
            return false;
        }
        tasks.push(std::move(task));
    }
    queue_condition.notify_one();
    return true;
}

void ThreadPool::shutdown() {
    std::lock_guard<std::mutex> shutdown_lock(shutdown_mutex);
    {
        std::lock_guard<std::mutex> lock(queue_mutex);
        stopping = true;
    }
    queue_condition.notify_all();

    for (std::thread& worker : workers) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    workers.clear();
}

void ThreadPool::worker_loop() {
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            queue_condition.wait(lock, [this] {
                return stopping || !tasks.empty();
            });
            if (stopping && tasks.empty()) {
                return;
            }
            task = std::move(tasks.front());
            tasks.pop();
        }

        try {
            task();
        } catch (const std::exception& exception) {
            std::cerr << "Worker task failed: " << exception.what()
                      << std::endl;
        } catch (...) {
            std::cerr << "Worker task failed with an unknown exception"
                      << std::endl;
        }
    }
}
