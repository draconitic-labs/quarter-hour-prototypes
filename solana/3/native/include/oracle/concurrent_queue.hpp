#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

namespace oracle {

template <typename T>
class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t capacity) : capacity_(capacity) {
        if (capacity_ == 0) throw std::invalid_argument("queue capacity must be positive");
    }

    bool push(T value) {
        std::unique_lock lock(mutex_);
        not_full_.wait(lock, [&] { return closed_ || failed_ || queue_.size() < capacity_; });
        if (closed_ || failed_) return false;
        queue_.push_back(std::move(value));
        not_empty_.notify_one();
        return true;
    }

    std::optional<T> pop() {
        std::unique_lock lock(mutex_);
        not_empty_.wait(lock, [&] { return closed_ || failed_ || !queue_.empty(); });
        if (failed_) throw std::runtime_error(error_);
        if (queue_.empty()) return std::nullopt;
        T value = std::move(queue_.front());
        queue_.pop_front();
        not_full_.notify_one();
        return value;
    }

    void close() {
        std::lock_guard lock(mutex_);
        closed_ = true;
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    void fail(std::string error) {
        std::lock_guard lock(mutex_);
        failed_ = true;
        error_ = std::move(error);
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    bool failed() const {
        std::lock_guard lock(mutex_);
        return failed_;
    }

    std::string error() const {
        std::lock_guard lock(mutex_);
        return error_;
    }

private:
    std::size_t capacity_;
    mutable std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::deque<T> queue_;
    bool closed_{false};
    bool failed_{false};
    std::string error_;
};

}  // namespace oracle
