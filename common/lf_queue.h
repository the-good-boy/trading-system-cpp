
#pragma once

#include <vector>
#include <atomic>
#include <cstddef>
#include <cassert>

namespace Common {

template<typename T>
class LFQueue final {
public:

    explicit LFQueue(std::size_t num_elems)
        : store_(num_elems + 1, T()) {
        assert(num_elems > 0);
    }

    // Called only by the producer.
    auto getNextToWriteTo() noexcept -> T* {
        const auto write = next_write_index_.load(
            std::memory_order_relaxed
        );

        const auto next = (write + 1) % store_.size();

        // Queue is full.
        if (next == next_read_index_.load(
                std::memory_order_acquire)) {
            return nullptr;
        }

        return &store_[write];
    }

    // Called only by the producer, after writing the element.
    auto updateWriteIndex() noexcept {
        const auto write = next_write_index_.load(
            std::memory_order_relaxed
        );

        next_write_index_.store(
            (write + 1) % store_.size(),
            std::memory_order_release
        );
    }

    // Called only by the consumer.
    auto getNextToRead() const noexcept -> const T* {
        const auto read = next_read_index_.load(
            std::memory_order_relaxed
        );

        if (read == next_write_index_.load(
                std::memory_order_acquire)) {
            return nullptr;
        }

        return &store_[read];
    }

    // Called only by the consumer, after reading the element.
    auto updateReadIndex() noexcept {
        const auto read = next_read_index_.load(
            std::memory_order_relaxed
        );

        next_read_index_.store(
            (read + 1) % store_.size(),
            std::memory_order_release
        );
    }

    // Approximate size under concurrent operation.
    auto size() const noexcept -> std::size_t {
        const auto write = next_write_index_.load(
            std::memory_order_acquire
        );

        const auto read = next_read_index_.load(
            std::memory_order_acquire
        );

        return (write + store_.size() - read) % store_.size();
    }

    LFQueue() = delete;
    LFQueue(const LFQueue&) = delete;
    LFQueue(LFQueue&&) = delete;

    LFQueue& operator=(const LFQueue&) = delete;
    LFQueue& operator=(LFQueue&&) = delete;

private:

    // One extra slot distinguishes full from empty.
    std::vector<T> store_;

    // Producer-owned index.
    alignas(64) std::atomic<std::size_t> next_write_index_{0};

    // Consumer-owned index.
    alignas(64) std::atomic<std::size_t> next_read_index_{0};
};

}

