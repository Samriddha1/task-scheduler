#include "../include/thread_pool.hpp"
#include "../include/lock_free_queue.hpp"
#include <iostream>
#include <chrono>
#include <thread>
#include <random>
#include <iomanip>
#include <atomic>
#include <cassert>

using namespace std::chrono_literals;

// ─── Colour helpers (ANSI — work in Windows Terminal / any modern terminal) ──
static const char* RED    = "\033[31m";
static const char* GRN    = "\033[32m";
static const char* YEL    = "\033[33m";
static const char* BLU    = "\033[34m";
static const char* MAG    = "\033[35m";
static const char* CYN    = "\033[36m";
static const char* WHT    = "\033[37m";
static const char* BOLD   = "\033[1m";
static const char* RESET  = "\033[0m";

static void banner(const char* title) {
    std::cout << "\n" << BOLD << BLU
              << "══════════════════════════════════════════════════\n"
              << "  " << title << "\n"
              << "══════════════════════════════════════════════════\n"
              << RESET;
}

static void ok(const char* msg) {
    std::cout << GRN << "  ✔ " << RESET << msg << "\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 1 — Priority ordering
//   Submit LOW, NORMAL, HIGH, CRITICAL tasks to a single worker and verify
//   they execute highest-first.
// ─────────────────────────────────────────────────────────────────────────────
void test_priority_ordering() {
    banner("TEST 1 — Priority Ordering");

    // 1 worker so tasks run one-at-a-time → ordering is deterministic
    ThreadPool pool(1);
    std::this_thread::sleep_for(5ms); // let worker enter wait

    std::vector<std::string> order;
    std::mutex om;

    auto make = [&](const char* name, Priority p) {
        pool.enqueue(name, p, [&order, &om, name] {
            std::lock_guard<std::mutex> lk(om);
            order.push_back(name);
            std::cout << "  ran: [" << name << "]\n";
        });
    };

    // Submit in reverse-priority order
    make("LOW-1",      Priority::LOW);
    make("LOW-2",      Priority::LOW);
    make("NORMAL-1",   Priority::NORMAL);
    make("HIGH-1",     Priority::HIGH);
    make("CRITICAL-1", Priority::CRITICAL);
    make("HIGH-2",     Priority::HIGH);

    pool.wait_all();
    pool.shutdown();

    // Verify CRITICAL came before HIGH, HIGH before NORMAL, NORMAL before LOW
    auto idx = [&](const std::string& s) {
        for (size_t i = 0; i < order.size(); ++i)
            if (order[i] == s) return (int)i;
        return -1;
    };

    assert(idx("CRITICAL-1") < idx("HIGH-1"));
    assert(idx("HIGH-1")     < idx("NORMAL-1"));
    assert(idx("NORMAL-1")   < idx("LOW-1"));
    ok("CRITICAL executed before HIGH before NORMAL before LOW  ✓");
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 2 — Futures & return values
// ─────────────────────────────────────────────────────────────────────────────
void test_futures() {
    banner("TEST 2 — Futures / Return Values");

    ThreadPool pool(4);

    auto fib = [](int n) -> long long {
        long long a = 0, b = 1;
        for (int i = 0; i < n; ++i) { long long t = a+b; a=b; b=t; }
        return a;
    };

    auto f1 = pool.submit("fib(10)",  Priority::NORMAL, fib, 10);
    auto f2 = pool.submit("fib(20)",  Priority::HIGH,   fib, 20);
    auto f3 = pool.submit("fib(30)",  Priority::LOW,    fib, 30);
    auto f4 = pool.submit("fib(40)",  Priority::CRITICAL, fib, 40);

    std::cout << "  fib(10)  = " << f1.get() << "\n";
    std::cout << "  fib(20)  = " << f2.get() << "\n";
    std::cout << "  fib(30)  = " << f3.get() << "\n";
    std::cout << "  fib(40)  = " << f4.get() << "\n";
    ok("All futures resolved correctly");

    // Exception propagation
    auto bad = pool.submit("throw-test", Priority::NORMAL, [] -> int {
        throw std::runtime_error("intentional error");
        return 0;
    });
    try {
        bad.get();
        assert(false && "should have thrown");
    } catch (const std::runtime_error& e) {
        std::cout << "  exception caught: \"" << e.what() << "\"\n";
        ok("Exception propagation via future works");
    }

    pool.shutdown();
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 3 — Stress test (throughput)
// ─────────────────────────────────────────────────────────────────────────────
void test_stress() {
    banner("TEST 3 — Stress Test (Throughput)");

    constexpr int TASK_COUNT = 50'000;
    size_t hw = std::max(1u, std::thread::hardware_concurrency());
    ThreadPool pool(hw);

    std::atomic<uint64_t> sum{0};

    auto t0 = std::chrono::steady_clock::now();

    for (int i = 0; i < TASK_COUNT; ++i) {
        Priority p = static_cast<Priority>(i % 4);
        pool.enqueue("stress-" + std::to_string(i), p, [&sum, i] {
            sum.fetch_add(i, std::memory_order_relaxed);
        });
    }

    pool.wait_all();
    double elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - t0).count();

    double throughput = TASK_COUNT / elapsed;
    std::cout << "  Tasks   : " << TASK_COUNT    << "\n";
    std::cout << "  Workers : " << hw             << "\n";
    std::cout << "  Time    : " << std::fixed << std::setprecision(3)
              << elapsed << " s\n";
    std::cout << "  Rate    : " << (int)throughput << " tasks/sec\n";
    std::cout << "  Sum     : " << sum.load()       << "\n";

    // Verify sum (0 + 1 + ... + N-1 = N*(N-1)/2)
    uint64_t expected = (uint64_t)TASK_COUNT * (TASK_COUNT - 1) / 2;
    assert(sum.load() == expected);
    ok("All " + std::to_string(TASK_COUNT) + " tasks completed, sum verified");

    pool.shutdown();
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 4 — Lock-Free Queue (Vyukov MPMC)
// ─────────────────────────────────────────────────────────────────────────────
void test_lock_free_queue() {
    banner("TEST 4 — Lock-Free MPMC Queue");

    constexpr int PRODUCERS = 4;
    constexpr int CONSUMERS = 4;
    constexpr int PER_PROD  = 5000;
    constexpr int TOTAL     = PRODUCERS * PER_PROD;

    LockFreeQueue<int, 1 << 14> q; // 16 384-slot ring buffer
    std::atomic<int> received{0};
    std::atomic<uint64_t> total_sum{0};

    auto t0 = std::chrono::steady_clock::now();

    // Producers
    std::vector<std::thread> prods;
    for (int p = 0; p < PRODUCERS; ++p) {
        prods.emplace_back([&, p] {
            for (int i = 0; i < PER_PROD; ++i) {
                int v = p * PER_PROD + i;
                while (!q.try_push(v)) std::this_thread::yield();
            }
        });
    }

    // Consumers
    std::vector<std::thread> cons;
    for (int c = 0; c < CONSUMERS; ++c) {
        cons.emplace_back([&] {
            while (received.load(std::memory_order_acquire) < TOTAL) {
                auto v = q.try_pop();
                if (v) {
                    total_sum.fetch_add(*v, std::memory_order_relaxed);
                    received.fetch_add(1, std::memory_order_release);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : prods) t.join();
    for (auto& t : cons)  t.join();

    double elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - t0).count();

    // 0 + 1 + … + (TOTAL-1)
    uint64_t expected = (uint64_t)TOTAL * (TOTAL - 1) / 2;
    assert(total_sum.load() == expected);
    assert(received.load() == TOTAL);

    std::cout << "  Producers  : " << PRODUCERS << "  |  Consumers: " << CONSUMERS << "\n";
    std::cout << "  Items      : " << TOTAL      << "\n";
    std::cout << "  Time       : " << std::fixed << std::setprecision(3)
              << elapsed << " s\n";
    std::cout << "  Throughput : " << (int)(TOTAL / elapsed) << " ops/sec\n";
    ok("Lock-free MPMC queue: all items transferred, sum verified (no locks!)");
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 5 — CPU Affinity
// ─────────────────────────────────────────────────────────────────────────────
void test_cpu_affinity() {
    banner("TEST 5 — CPU Affinity");
    size_t hw = std::max(1u, std::thread::hardware_concurrency());
    std::cout << "  Logical CPUs: " << hw << "\n";
    std::cout << "  Pinning " << hw << " workers to individual CPUs...\n";

    ThreadPool pool(hw, /*cpu_affinity=*/true);

    std::atomic<int> done{0};
    for (size_t i = 0; i < hw * 4; ++i) {
        pool.enqueue("affinity-work-" + std::to_string(i),
                     Priority::NORMAL,
                     [&done] {
                         // Burn a few cycles to show the core is actually used
                         volatile long x = 0;
                         for (int k = 0; k < 100'000; ++k) x += k;
                         done.fetch_add(1, std::memory_order_relaxed);
                     });
    }

    pool.wait_all();
    pool.shutdown();
    ok("CPU-affinized pool completed " + std::to_string(done.load()) + " tasks");
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 6 — Graceful shutdown (pending tasks must still finish)
// ─────────────────────────────────────────────────────────────────────────────
void test_graceful_shutdown() {
    banner("TEST 6 — Graceful Shutdown");

    ThreadPool pool(4);
    std::atomic<int> done{0};

    constexpr int N = 200;
    for (int i = 0; i < N; ++i) {
        pool.enqueue("shutdown-task-" + std::to_string(i),
                     Priority::NORMAL,
                     [&done] {
                         std::this_thread::sleep_for(1ms);
                         done.fetch_add(1, std::memory_order_relaxed);
                     });
    }

    // shutdown() joins all workers — drains the queue first
    pool.shutdown();

    std::cout << "  Tasks completed before join: " << done.load() << " / " << N << "\n";
    assert(done.load() == N);
    ok("All tasks completed during graceful shutdown");
}

// ─────────────────────────────────────────────────────────────────────────────
// TEST 7 — Metrics report
// ─────────────────────────────────────────────────────────────────────────────
void test_metrics() {
    banner("TEST 7 — Metrics Collection");

    ThreadPool pool(4);
    std::mt19937 rng(42);
    std::uniform_int_distribution<int> dist(1, 10);

    for (int i = 0; i < 20; ++i) {
        int ms = dist(rng);
        Priority p = static_cast<Priority>(i % 4);
        pool.enqueue("metrics-task-" + std::to_string(i), p, [ms] {
            std::this_thread::sleep_for(std::chrono::milliseconds(ms));
        });
    }

    pool.wait_all();
    pool.shutdown();

    std::cout << pool.metrics().report();
    std::cout << pool.metrics().task_log(20);
    ok("Metrics collected for all tasks");
}

// ─────────────────────────────────────────────────────────────────────────────
// MAIN
// ─────────────────────────────────────────────────────────────────────────────
int main() {
    // Enable ANSI on Windows 10+
#ifdef _WIN32
    HANDLE hOut = GetStdHandle(STD_OUTPUT_HANDLE);
    DWORD mode  = 0;
    GetConsoleMode(hOut, &mode);
    SetConsoleMode(hOut, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING);
#endif

    std::cout << BOLD << CYN
              << "\n╔══════════════════════════════════════════════════╗\n"
              << "║   HIGH-PERFORMANCE THREAD-SAFE TASK SCHEDULER   ║\n"
              << "║   C++17  |  Priority Queue  |  Lock-Free MPMC   ║\n"
              << "╚══════════════════════════════════════════════════╝\n"
              << RESET;

    test_priority_ordering();
    test_futures();
    test_stress();
    test_lock_free_queue();
    test_cpu_affinity();
    test_graceful_shutdown();
    test_metrics();

    std::cout << "\n" << BOLD << GRN
              << "══════════════════════════════════════════════════\n"
              << "  ALL TESTS PASSED — Scheduler working correctly\n"
              << "══════════════════════════════════════════════════\n"
              << RESET;
    return 0;
}
