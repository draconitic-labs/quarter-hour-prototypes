#include "oracle/concurrent_queue.hpp"
#include "oracle/event.hpp"
#include "oracle/wal.hpp"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace oracle;

namespace {

struct InputSpec {
    std::string name;
    std::string path;
};

struct Item {
    std::string source;
    std::uint64_t source_sequence{0};
    std::string line;
};

struct Options {
    std::vector<InputSpec> inputs;
    std::string output{"-"};
    std::string wal;
    std::size_t capacity{8192};
    bool annotate{true};
};

InputSpec parse_input_spec(std::string value, std::size_t index) {
    const auto equals = value.find('=');
    if (equals == std::string::npos) {
        return {"input-" + std::to_string(index), std::move(value)};
    }
    if (equals == 0 || equals + 1 >= value.size()) {
        throw std::invalid_argument("--input must be NAME=PATH or PATH");
    }
    return {value.substr(0, equals), value.substr(equals + 1)};
}

Options parse_options(int argc, char** argv) {
    Options options;
    for (int index = 1; index < argc; ++index) {
        const std::string flag = argv[index];
        auto value = [&]() -> std::string {
            if (index + 1 >= argc) throw std::invalid_argument("missing value for " + flag);
            return argv[++index];
        };
        if (flag == "--input") options.inputs.push_back(parse_input_spec(value(), options.inputs.size()));
        else if (flag == "--output") options.output = value();
        else if (flag == "--wal") options.wal = value();
        else if (flag == "--capacity") options.capacity = std::stoull(value());
        else if (flag == "--no-annotate") options.annotate = false;
        else if (flag == "--help" || flag == "-h") {
            std::cout << "oracle_stream_mux --input NAME=FILE [--input NAME=FILE ...] "
                         "[--output FILE|-] [--wal FILE] [--capacity N] [--no-annotate]\n";
            std::exit(0);
        } else {
            throw std::invalid_argument("unknown argument: " + flag);
        }
    }
    if (options.inputs.empty()) throw std::invalid_argument("at least one --input is required");
    std::size_t stdin_count = 0;
    for (const auto& input : options.inputs) stdin_count += input.path == "-" ? 1U : 0U;
    if (stdin_count > 1) throw std::invalid_argument("stdin may appear only once");
    return options;
}

void create_parent(const std::string& path) {
    if (path == "-") return;
    const auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const Options options = parse_options(argc, argv);
        create_parent(options.output);
        std::ofstream output_file;
        std::ostream* output = &std::cout;
        if (options.output != "-") {
            output_file.open(options.output, std::ios::binary | std::ios::trunc);
            if (!output_file) throw std::runtime_error("cannot open output: " + options.output);
            output = &output_file;
        }
        std::unique_ptr<WalWriter> wal;
        if (!options.wal.empty()) wal = std::make_unique<WalWriter>(options.wal);

        BoundedQueue<Item> queue(options.capacity);
        std::atomic<std::size_t> remaining{options.inputs.size()};
        std::vector<std::thread> readers;
        readers.reserve(options.inputs.size());
        for (const auto& input_spec : options.inputs) {
            readers.emplace_back([&, input_spec] {
                try {
                    std::ifstream file;
                    std::istream* input = &std::cin;
                    if (input_spec.path != "-") {
                        file.open(input_spec.path, std::ios::binary);
                        if (!file) throw std::runtime_error("cannot open input: " + input_spec.path);
                        input = &file;
                    }
                    std::string line;
                    std::uint64_t source_sequence = 0;
                    while (std::getline(*input, line)) {
                        if (!queue.push({input_spec.name, ++source_sequence, std::move(line)})) break;
                    }
                    if (--remaining == 0) queue.close();
                } catch (const std::exception& error) {
                    queue.fail(input_spec.name + ": " + error.what());
                }
            });
        }

        std::uint64_t mux_sequence = 0;
        std::string processing_error;
        try {
            while (auto item = queue.pop()) {
                std::string encoded = item->line;
                if (options.annotate) {
                    Event event = Event::parse(item->line);
                    event.fields["mux_source"] = item->source;
                    event.fields["mux_source_seq"] = std::to_string(item->source_sequence);
                    event.fields["mux_seq"] = std::to_string(++mux_sequence);
                    event.fields["mux_recv_mono_ns"] = std::to_string(mono_now_ns());
                    encoded = event.serialize();
                } else {
                    ++mux_sequence;
                }
                *output << encoded << '\n';
                if (!*output) throw std::runtime_error("stream mux output write failed");
                output->flush();
                if (wal) wal->append(encoded);
            }
        } catch (const std::exception& error) {
            processing_error = error.what();
            queue.fail(processing_error);
        }
        for (auto& reader : readers) if (reader.joinable()) reader.join();
        if (!processing_error.empty()) throw std::runtime_error(processing_error);
        output->flush();
        std::cerr << "stream_mux lines=" << mux_sequence << " inputs=" << options.inputs.size() << '\n';
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "oracle_stream_mux: " << error.what() << '\n';
        return 2;
    }
}
