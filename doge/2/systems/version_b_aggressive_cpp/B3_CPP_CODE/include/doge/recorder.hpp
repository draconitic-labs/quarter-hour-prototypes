#pragma once
#include "doge/types.hpp"
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <fstream>
#include <mutex>
#include <string>
#include <thread>
namespace doge {
class ProspectiveRecorder {
public:
    explicit ProspectiveRecorder(std::string path,std::size_t capacity=8192);
    ~ProspectiveRecorder();void start();void stop();bool try_record(DecisionRecord record);
    [[nodiscard]] std::uint64_t dropped()const{return dropped_.load();}
private:
    void run();std::string serialize(const DecisionRecord&)const;
    std::string path_;std::size_t capacity_;std::deque<DecisionRecord>queue_;std::mutex mutex_;std::condition_variable condition_;std::atomic<bool>stopping_{false};std::atomic<std::uint64_t>dropped_{0};std::thread thread_;
};
}
