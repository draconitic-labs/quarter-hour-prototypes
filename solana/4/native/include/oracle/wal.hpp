#pragma once

#include "oracle/event.hpp"
#include "oracle/hash.hpp"

#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace oracle {

struct WalState {
    std::uint64_t count{0};
    std::string last_hash{64, '0'};
};

inline WalState verify_wal(const std::filesystem::path& path) {
    WalState state;
    if (!std::filesystem::exists(path)) return state;
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot open WAL for verification: " + path.string());
    std::string line;
    std::uint64_t expected_index = 0;
    while (std::getline(in, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        const auto parts = split_tabs(line);
        if (parts.size() != 6 || parts[0] != "WAL1") throw std::runtime_error("malformed WAL line");
        const auto index_field = parts[1].substr(parts[1].find('=') + 1);
        const auto prev_field = parts[2].substr(parts[2].find('=') + 1);
        const auto payload_hash_field = parts[3].substr(parts[3].find('=') + 1);
        const auto chain_field = parts[4].substr(parts[4].find('=') + 1);
        const auto payload_field = parts[5].substr(parts[5].find('=') + 1);
        const auto index = static_cast<std::uint64_t>(std::stoull(std::string(index_field)));
        if (index != expected_index) throw std::runtime_error("WAL index discontinuity");
        const auto prev = std::string(prev_field);
        if (prev != state.last_hash) throw std::runtime_error("WAL previous hash mismatch");
        const auto payload = percent_decode(payload_field);
        const auto payload_hash = sha256_hex(payload);
        if (payload_hash != payload_hash_field) throw std::runtime_error("WAL payload hash mismatch");
        const auto chain_hash = sha256_hex(prev + "\n" + payload_hash + "\n" + payload);
        if (chain_hash != chain_field) throw std::runtime_error("WAL chain hash mismatch");
        state.last_hash = chain_hash;
        ++expected_index;
    }
    state.count = expected_index;
    return state;
}

class WalWriter {
public:
    explicit WalWriter(std::filesystem::path path) : path_(std::move(path)), state_(verify_wal(path_)) {
        if (path_.has_parent_path()) std::filesystem::create_directories(path_.parent_path());
        out_.open(path_, std::ios::binary | std::ios::app);
        if (!out_) throw std::runtime_error("cannot open WAL for append: " + path_.string());
    }

    void append(std::string_view payload) {
        const auto payload_hash = sha256_hex(payload);
        const auto chain_hash = sha256_hex(state_.last_hash + "\n" + payload_hash + "\n" + std::string(payload));
        out_ << "WAL1\tindex=" << state_.count
             << "\tprev=" << state_.last_hash
             << "\tpayload_hash=" << payload_hash
             << "\tchain=" << chain_hash
             << "\tpayload=" << percent_encode(payload) << '\n';
        out_.flush();
        if (!out_) throw std::runtime_error("WAL append failed");
        state_.last_hash = chain_hash;
        ++state_.count;
    }

    const WalState& state() const { return state_; }

private:
    std::filesystem::path path_;
    WalState state_;
    std::ofstream out_;
};

}  // namespace oracle
