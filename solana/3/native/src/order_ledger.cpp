#include "oracle/order_lifecycle.hpp"
#include "oracle/wal.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

using namespace oracle;

namespace {

struct Options {
    std::string input{"-"};
    std::string output{"-"};
    std::string wal;
    std::string snapshot_output;
    bool strict{false};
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
        else if (flag == "--output") options.output = value();
        else if (flag == "--wal") options.wal = value();
        else if (flag == "--snapshot-out") options.snapshot_output = value();
        else if (flag == "--strict") options.strict = true;
        else if (flag == "--help" || flag == "-h") {
            std::cout << "oracle_order_ledger --input FILE|- [--output FILE|-] [--wal FILE] "
                         "[--snapshot-out FILE] [--strict]\n";
            std::exit(0);
        } else {
            throw std::invalid_argument("unknown argument: " + flag);
        }
    }
    return options;
}

void create_parent(const std::string& path) {
    if (path.empty() || path == "-") return;
    const auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent);
}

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

        OrderLedger ledger;
        std::string line;
        std::uint64_t input_count = 0;
        std::uint64_t recognized_count = 0;
        while (std::getline(*input, line)) {
            if (line.empty() || line.front() == '#') continue;
            const Event event = Event::parse(line);
            const Event audit = ledger.apply(event);
            const std::string encoded = audit.serialize();
            *output << encoded << '\n';
            if (wal) wal->append(encoded);
            ++input_count;
            if (audit.get("recognized") == "true") ++recognized_count;
        }
        output->flush();
        if (!options.snapshot_output.empty()) {
            create_parent(options.snapshot_output);
            std::ofstream snapshot(options.snapshot_output, std::ios::binary | std::ios::trunc);
            if (!snapshot) throw std::runtime_error("cannot open snapshot output");
            snapshot << ledger.snapshot_tsv();
        }
        std::cerr << "order_ledger inputs=" << input_count << " recognized=" << recognized_count
                  << " canonical_orders=" << ledger.orders().size()
                  << " anomalies=" << ledger.anomaly_count() << '\n';
        if (options.strict && ledger.anomaly_count() != 0) return 3;
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "oracle_order_ledger: " << error.what() << '\n';
        return 2;
    }
}
