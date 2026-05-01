#pragma once
#include <functional>
#include <string>
#include <chrono>
#include <atomic>

enum class Priority : int {
    LOW      = 0,
    NORMAL   = 1,
    HIGH     = 2,
    CRITICAL = 3
};

inline const char* priority_name(Priority p) {
    switch (p) {
        case Priority::LOW:      return "LOW     ";
        case Priority::NORMAL:   return "NORMAL  ";
        case Priority::HIGH:     return "HIGH    ";
        case Priority::CRITICAL: return "CRITICAL";
        default:                 return "UNKNOWN ";
    }
}

struct Task {
    inline static std::atomic<int> id_counter{0};

    int         id;
    std::string name;
    Priority    priority;
    std::function<void()> func;
    std::chrono::steady_clock::time_point submit_time;

    Task() : id(0), priority(Priority::NORMAL) {}

    Task(std::string name_, Priority priority_, std::function<void()> func_)
        : id(++id_counter)
        , name(std::move(name_))
        , priority(priority_)
        , func(std::move(func_))
        , submit_time(std::chrono::steady_clock::now())
    {}

    // Max-heap: higher priority = "greater" → pops first
    bool operator<(const Task& o) const {
        if (priority != o.priority)
            return static_cast<int>(priority) < static_cast<int>(o.priority);
        return submit_time > o.submit_time; // FIFO within same priority
    }
};
