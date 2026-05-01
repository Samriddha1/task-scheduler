#pragma once
#include <atomic>
#include <mutex>
#include <vector>
#include <string>
#include <sstream>
#include <iomanip>
#include <algorithm>

struct TaskRecord {
    int         id;
    std::string name;
    std::string priority;
    double      wait_ms;
    double      exec_ms;
};

class Metrics {
public:
    std::atomic<uint64_t> total_submitted{0};
    std::atomic<uint64_t> total_completed{0};
    std::atomic<uint64_t> total_failed{0};

    void record(int id, const std::string& name, const std::string& prio,
                double wait_ms, double exec_ms)
    {
        std::lock_guard<std::mutex> lk(mtx_);
        records_.push_back({id, name, prio, wait_ms, exec_ms});
        total_exec_ms_ += exec_ms;
        total_wait_ms_ += wait_ms;
        if (exec_ms > peak_exec_ms_) peak_exec_ms_ = exec_ms;
    }

    std::string report() const {
        std::lock_guard<std::mutex> lk(mtx_);
        uint64_t done = total_completed.load();

        std::ostringstream o;
        o << std::fixed << std::setprecision(3);
        o << "\n";
        o << "╔══════════════════════════════════════════════════╗\n";
        o << "║          TASK SCHEDULER  —  METRICS REPORT       ║\n";
        o << "╠══════════════════════════════════════════════════╣\n";
        o << "║  Tasks submitted : " << std::setw(8) << total_submitted.load() << "                        ║\n";
        o << "║  Tasks completed : " << std::setw(8) << done                   << "                        ║\n";
        o << "║  Tasks failed    : " << std::setw(8) << total_failed.load()    << "                        ║\n";

        if (done > 0) {
            o << "╠══════════════════════════════════════════════════╣\n";
            o << "║  Avg exec time   : " << std::setw(10) << (total_exec_ms_ / done) << " ms                  ║\n";
            o << "║  Avg wait time   : " << std::setw(10) << (total_wait_ms_ / done) << " ms                  ║\n";
            o << "║  Peak exec time  : " << std::setw(10) << peak_exec_ms_            << " ms                  ║\n";
            o << "║  Total exec time : " << std::setw(10) << total_exec_ms_           << " ms                  ║\n";
        }
        o << "╚══════════════════════════════════════════════════╝\n";
        return o.str();
    }

    // Per-task breakdown (last N records)
    std::string task_log(size_t last_n = 20) const {
        std::lock_guard<std::mutex> lk(mtx_);
        std::ostringstream o;
        o << std::fixed << std::setprecision(3);
        o << "\n  ID   Priority    Name                       Wait(ms)  Exec(ms)\n";
        o <<   "  ──── ────────── ─────────────────────────  ────────  ────────\n";

        size_t start = records_.size() > last_n ? records_.size() - last_n : 0;
        for (size_t i = start; i < records_.size(); ++i) {
            const auto& r = records_[i];
            o << "  " << std::setw(4)  << r.id
              << " "  << std::setw(10) << r.priority
              << " "  << std::setw(27) << std::left << r.name << std::right
              << "  " << std::setw(8)  << r.wait_ms
              << "  " << std::setw(8)  << r.exec_ms << "\n";
        }
        return o.str();
    }

    const std::vector<TaskRecord>& records() const { return records_; }

private:
    mutable std::mutex mtx_;
    std::vector<TaskRecord> records_;
    double total_exec_ms_{0.0};
    double total_wait_ms_{0.0};
    double peak_exec_ms_{0.0};
};
