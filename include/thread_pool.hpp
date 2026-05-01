#pragma once
#include "task.hpp"
#include "metrics.hpp"
#include <vector>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <future>
#include <type_traits>
#include <stdexcept>
#include <iostream>

#ifdef _WIN32
#  define WIN32_LEAN_AND_MEAN
#  include <windows.h>
#else
#  include <pthread.h>
#  include <sched.h>
#endif

class ThreadPool {
public:
    // ── Construction ───────────────────────────────────────────────────────
    explicit ThreadPool(size_t num_threads, bool cpu_affinity = false)
        : stop_(false), active_(0)
    {
        size_t hw = std::thread::hardware_concurrency();
        if (hw == 0) hw = 1;

        for (size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back([this, i, hw, cpu_affinity] {
                if (cpu_affinity) pin_thread(i % hw);
                worker_loop();
            });
        }
        std::cout << "[ThreadPool] Started " << num_threads << " workers"
                  << (cpu_affinity ? " (CPU affinity ON)" : "")
                  << "  |  HW threads: " << hw << "\n";
    }

    ~ThreadPool() { shutdown(); }

    // ── Submit with future ─────────────────────────────────────────────────
    template<typename F, typename... Args>
    auto submit(std::string name, Priority prio, F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>
    {
        using Ret = std::invoke_result_t<F, Args...>;
        auto prom = std::make_shared<std::promise<Ret>>();
        auto fut  = prom->get_future();

        auto fn = [prom,
                   f   = std::forward<F>(f),
                   tup = std::make_tuple(std::forward<Args>(args)...)]() mutable {
            try {
                if constexpr (std::is_void_v<Ret>) {
                    std::apply(f, tup);
                    prom->set_value();
                } else {
                    prom->set_value(std::apply(f, tup));
                }
            } catch (...) {
                prom->set_exception(std::current_exception());
            }
        };

        push_task(std::move(name), prio, std::move(fn));
        return fut;
    }

    // ── Fire-and-forget ────────────────────────────────────────────────────
    void enqueue(std::string name, Priority prio, std::function<void()> fn) {
        push_task(std::move(name), prio, std::move(fn));
    }

    // ── Block until queue is drained and all workers idle ─────────────────
    void wait_all() {
        std::unique_lock<std::mutex> lk(mtx_);
        idle_cv_.wait(lk, [this] {
            return heap_.empty() && active_.load() == 0;
        });
    }

    // ── Graceful shutdown ──────────────────────────────────────────────────
    void shutdown() {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (stop_) return;
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& w : workers_)
            if (w.joinable()) w.join();
        std::cout << "[ThreadPool] All workers joined.\n";
    }

    // ── Accessors ──────────────────────────────────────────────────────────
    const Metrics& metrics()    const { return metrics_; }
    size_t         thread_count() const { return workers_.size(); }
    bool           stopped()    const { return stop_.load(); }

    size_t queue_depth() const {
        std::lock_guard<std::mutex> lk(mtx_);
        return heap_.size();
    }

private:
    // ── Internal helpers ───────────────────────────────────────────────────
    void push_task(std::string name, Priority prio, std::function<void()> fn) {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (stop_) throw std::runtime_error("ThreadPool is stopped");
            heap_.push_back(Task(std::move(name), prio, std::move(fn)));
            std::push_heap(heap_.begin(), heap_.end());
            metrics_.total_submitted.fetch_add(1, std::memory_order_relaxed);
        }
        cv_.notify_one();
    }

    void worker_loop() {
        while (true) {
            Task task;
            {
                std::unique_lock<std::mutex> lk(mtx_);
                cv_.wait(lk, [this] { return stop_ || !heap_.empty(); });

                if (stop_ && heap_.empty()) return;

                std::pop_heap(heap_.begin(), heap_.end());
                task = std::move(heap_.back());
                heap_.pop_back();
                active_.fetch_add(1, std::memory_order_relaxed);
            }

            double wait_ms = std::chrono::duration<double, std::milli>(
                std::chrono::steady_clock::now() - task.submit_time).count();

            auto t0 = std::chrono::steady_clock::now();
            try {
                task.func();
                metrics_.total_completed.fetch_add(1, std::memory_order_relaxed);
            } catch (...) {
                metrics_.total_failed.fetch_add(1, std::memory_order_relaxed);
            }
            double exec_ms = std::chrono::duration<double, std::milli>(
                std::chrono::steady_clock::now() - t0).count();

            metrics_.record(task.id, task.name,
                            priority_name(task.priority), wait_ms, exec_ms);

            active_.fetch_sub(1, std::memory_order_relaxed);
            idle_cv_.notify_all();
        }
    }

    static void pin_thread(size_t cpu) {
#ifdef _WIN32
        DWORD_PTR mask = static_cast<DWORD_PTR>(1ULL << cpu);
        if (!SetThreadAffinityMask(GetCurrentThread(), mask))
            std::cerr << "[affinity] SetThreadAffinityMask failed\n";
#else
        cpu_set_t cs;
        CPU_ZERO(&cs);
        CPU_SET(cpu, &cs);
        pthread_setaffinity_np(pthread_self(), sizeof(cs), &cs);
#endif
    }

    // ── Data members ───────────────────────────────────────────────────────
    std::vector<std::thread> workers_;
    std::vector<Task>        heap_;       // max-heap (manual push/pop_heap)
    mutable std::mutex       mtx_;
    std::condition_variable  cv_;
    std::condition_variable  idle_cv_;
    std::atomic<bool>        stop_;
    std::atomic<int>         active_;
    Metrics                  metrics_;
};
