#pragma once

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace oracle {

inline std::uint64_t wall_now_ns() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

inline std::uint64_t mono_now_ns() {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

inline bool unreserved(unsigned char c) {
    return std::isalnum(c) != 0 || c == '-' || c == '_' || c == '.' || c == '~';
}

inline std::string percent_encode(std::string_view value) {
    static constexpr char hex[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(value.size());
    for (unsigned char c : value) {
        if (unreserved(c)) {
            out.push_back(static_cast<char>(c));
        } else {
            out.push_back('%');
            out.push_back(hex[(c >> 4U) & 0x0FU]);
            out.push_back(hex[c & 0x0FU]);
        }
    }
    return out;
}

inline unsigned char hex_value(char c) {
    if (c >= '0' && c <= '9') return static_cast<unsigned char>(c - '0');
    if (c >= 'A' && c <= 'F') return static_cast<unsigned char>(10 + c - 'A');
    if (c >= 'a' && c <= 'f') return static_cast<unsigned char>(10 + c - 'a');
    throw std::invalid_argument("invalid percent escape");
}

inline std::string percent_decode(std::string_view value) {
    std::string out;
    out.reserve(value.size());
    for (std::size_t i = 0; i < value.size(); ++i) {
        if (value[i] != '%') {
            out.push_back(value[i]);
            continue;
        }
        if (i + 2 >= value.size()) throw std::invalid_argument("truncated percent escape");
        const auto hi = hex_value(value[i + 1]);
        const auto lo = hex_value(value[i + 2]);
        out.push_back(static_cast<char>((hi << 4U) | lo));
        i += 2;
    }
    return out;
}

inline std::vector<std::string_view> split_tabs(std::string_view line) {
    std::vector<std::string_view> parts;
    std::size_t begin = 0;
    while (begin <= line.size()) {
        const auto end = line.find('\t', begin);
        parts.emplace_back(line.substr(begin, end == std::string_view::npos ? line.size() - begin : end - begin));
        if (end == std::string_view::npos) break;
        begin = end + 1;
    }
    return parts;
}

struct Event {
    std::map<std::string, std::string> fields;

    std::string get(std::string_view key, std::string_view fallback = {}) const {
        const auto it = fields.find(std::string(key));
        return it == fields.end() ? std::string(fallback) : it->second;
    }

    bool has(std::string_view key) const {
        return fields.find(std::string(key)) != fields.end();
    }

    double number(std::string_view key, double fallback = 0.0) const {
        const auto it = fields.find(std::string(key));
        if (it == fields.end() || it->second.empty()) return fallback;
        char* end = nullptr;
        const double value = std::strtod(it->second.c_str(), &end);
        return end == it->second.c_str() ? fallback : value;
    }

    std::int64_t integer(std::string_view key, std::int64_t fallback = 0) const {
        const auto it = fields.find(std::string(key));
        if (it == fields.end() || it->second.empty()) return fallback;
        std::int64_t value = fallback;
        const auto result = std::from_chars(it->second.data(), it->second.data() + it->second.size(), value);
        return result.ec == std::errc{} ? value : fallback;
    }

    std::uint64_t uinteger(std::string_view key, std::uint64_t fallback = 0) const {
        const auto v = integer(key, static_cast<std::int64_t>(fallback));
        return v < 0 ? fallback : static_cast<std::uint64_t>(v);
    }

    std::string serialize() const {
        std::ostringstream out;
        out << "OFLOW1";
        for (const auto& [key, value] : fields) {
            out << '\t' << percent_encode(key) << '=' << percent_encode(value);
        }
        return out.str();
    }

    static Event parse(std::string_view line) {
        if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
        const auto parts = split_tabs(line);
        if (parts.empty() || parts.front() != "OFLOW1") throw std::invalid_argument("not an OFLOW1 event");
        Event event;
        for (std::size_t i = 1; i < parts.size(); ++i) {
            const auto eq = parts[i].find('=');
            if (eq == std::string_view::npos) throw std::invalid_argument("malformed OFLOW1 field");
            auto key = percent_decode(parts[i].substr(0, eq));
            auto value = percent_decode(parts[i].substr(eq + 1));
            if (key.empty()) throw std::invalid_argument("empty OFLOW1 key");
            event.fields[std::move(key)] = std::move(value);
        }
        return event;
    }
};

inline std::string format_double(double value, int precision = 10) {
    std::ostringstream out;
    out << std::setprecision(precision) << value;
    return out.str();
}

}  // namespace oracle
