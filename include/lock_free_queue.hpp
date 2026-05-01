#pragma once
#include <atomic>
#include <optional>
#include <array>
#include <cassert>
#include <stdexcept>

// ─────────────────────────────────────────────────────────────────────────────
// Dmitry Vyukov's MPMC bounded ring-buffer queue (lock-free, wait-free push/pop)
// Capacity must be a power of two.
// ─────────────────────────────────────────────────────────────────────────────
template<typename T, size_t Capacity = 4096>
class LockFreeQueue {
    static_assert((Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of two");

    struct Slot {
        alignas(64) std::atomic<size_t> seq{0};
        T data;
    };

    static constexpr size_t MASK = Capacity - 1;

    alignas(64) std::array<Slot, Capacity> slots_;
    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};

public:
    LockFreeQueue() {
        for (size_t i = 0; i < Capacity; ++i)
            slots_[i].seq.store(i, std::memory_order_relaxed);
    }

    // Returns false if queue is full (non-blocking)
    bool try_push(T value) {
        size_t pos = tail_.load(std::memory_order_relaxed);
        for (;;) {
            Slot& slot = slots_[pos & MASK];
            size_t seq  = slot.seq.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);

            if (diff == 0) {
                if (tail_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) {
                    slot.data = std::move(value);
                    slot.seq.store(pos + 1, std::memory_order_release);
                    return true;
                }
            } else if (diff < 0) {
                return false; // full
            } else {
                pos = tail_.load(std::memory_order_relaxed);
            }
        }
    }

    // Returns nullopt if queue is empty (non-blocking)
    std::optional<T> try_pop() {
        size_t pos = head_.load(std::memory_order_relaxed);
        for (;;) {
            Slot& slot = slots_[pos & MASK];
            size_t seq  = slot.seq.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);

            if (diff == 0) {
                if (head_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) {
                    T value = std::move(slot.data);
                    slot.seq.store(pos + Capacity, std::memory_order_release);
                    return value;
                }
            } else if (diff < 0) {
                return std::nullopt; // empty
            } else {
                pos = head_.load(std::memory_order_relaxed);
            }
        }
    }

    bool empty() const {
        size_t h = head_.load(std::memory_order_relaxed);
        size_t t = tail_.load(std::memory_order_relaxed);
        return h >= t;
    }

    size_t size() const {
        size_t h = head_.load(std::memory_order_relaxed);
        size_t t = tail_.load(std::memory_order_relaxed);
        return t > h ? t - h : 0;
    }

    static constexpr size_t capacity() { return Capacity; }
};
