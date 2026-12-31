#include "oracle/concurrent_queue.hpp"
#include "oracle/wal.hpp"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace oracle;

namespace {

struct Options {
    std::string input{"-"};
    std::vector<std::string> outputs;
    std::string wal;
    std::size_t capacity{4096};
    std::size_t flush_every{1};
};

Options parse_options(int argc, char** argv) {
    Options options;
    for (int index = 1; index < argc; ++index) {
        const std::string flag = argv[index];
        auto value = [&]() -> std::string {
            if (index + 1 >= argc) throw std::invalid_argument("missing value for " + flag);
            return argv[++index];
        };
        if (flag == "--input") options.input = value();
        else if (flag == "--output") options.outputs.push_back(value());
        else if (flag == "--wal") options.wal = value();
        else if (flag == "--capacity") options.capacity = std::stoull(value());
        else if (flag == "--flush-every") options.flush_every = std::stoull(value());
        else if (flag == "--help" || flag == "-h") {
            std::cout << "oracle_stream_tee --input FILE|- --output FILE|- [--output FILE ...] "
                         "[--wal FILE] [--capacity N] [--flush-every N]\n";
            std::exit(0);
        } else {
            throw std::invalid_argument("unknown argument: " + flag);
        }
    }
    if (options.outputs.empty()) throw std::invalid_argument("at least one --output is required");
    if (options.flush_every == 0) throw std::invalid_argument("--flush-every must be positive");
    std::size_t stdout_count = 0;
    for (const auto& output : options.outputs) stdout_count += output == "-" ? 1U : 0U;
    if (stdout_count > 1) throw std::invalid_argument("stdout may appear only once");
    return options;
}

void create_parent(const std::string& path) {
    if (path == "-") return;
    const auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent);
}

struct Sink {
    std::string path;
    std::unique_ptr<BoundedQueue<std::string>> queue;
    std::thread worker;
};

}  // namespace

int main(int argc, char** argv) {
    try {
        const Options options = parse_options(argc, argv);
        std::ifstream input_file;
        std::istream* input = &std::cin;
        if (options.input != "-") {
            input_file.open(options.input, std::ios::binary);
            if (!input_file) throw std::runtime_error("cannot open input: " + options.input);
            input = &input_file;
        }
        std::unique_ptr<WalWriter> wal;
        if (!options.wal.empty()) wal = std::make_unique<WalWriter>(options.wal);

        std::atomic<bool> failed{false};
        std::string first_error;
        std::mutex error_mutex;
        std::vector<Sink> sinks;
        sinks.reserve(options.outputs.size());
        for (const auto& path : options.outputs) {
            create_parent(path);
            sinks.push_back(Sink{path, std::make_unique<BoundedQueue<std::string>>(options.capacity), {}});
        }
        auto fail_all = [&](const std::string& message) {
            failed = true;
            {
                std::lock_guard lock(error_mutex);
                if (first_error.empty()) first_error = message;
            }
            for (auto& target : sinks) target.queue->fail(message);
        };
        for (auto& sink : sinks) {
            const std::string path = sink.path;
            auto* queue = sink.queue.get();
            sink.worker = std::thread([&, path, queue] {
                try {
                    std::ofstream file;
                    std::ostream* output = &std::cout;
                    if (path != "-") {
                        file.open(path, std::ios::binary | std::ios::trunc);
                        if (!file) throw std::runtime_error("cannot open output: " + path);
                        output = &file;
                    }
                    std::size_t since_flush = 0;
                    while (auto item = queue->pop()) {
                        *output << *item << '\n';
                        if (!*output) throw std::runtime_error("write failed: " + path);
                        if (++since_flush >= options.flush_every) {
                            output->flush();
                            if (!*output) throw std::runtime_error("flush failed: " + path);
                            since_flush = 0;
                        }
                    }
                    output->flush();
                    if (!*output) throw std::runtime_error("final flush failed: " + path);
                } catch (const std::exception& error) {
                    fail_all(error.what());
                }
            });
        }

        std::string line;
        std::uint64_t lines = 0;
        while (!failed && std::getline(*input, line)) {
            if (wal) wal->append(line);
            for (auto& sink : sinks) {
                if (!sink.queue->push(line)) {
                    failed = true;
                    break;
                }
            }
            ++lines;
        }
        for (auto& sink : sinks) sink.queue->close();
        for (auto& sink : sinks) if (sink.worker.joinable()) sink.worker.join();
        if (failed) throw std::runtime_error(first_error.empty() ? "stream tee failed" : first_error);
        std::cerr << "stream_tee lines=" << lines << " outputs=" << sinks.size() << '\n';
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "oracle_stream_tee: " << error.what() << '\n';
        return 2;
    }
}
