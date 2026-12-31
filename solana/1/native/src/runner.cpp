#include "oracle/engine.hpp"
#include "oracle/strategy/corrected_transfer.hpp"
#include "oracle/wal.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

using namespace oracle;

namespace {

struct Args {
    std::string input;
    std::string output{"-"};
    std::string engine_wal;
    std::string intent_output;
    std::string intent_wal;
    std::string ticker{"KXSOL"};
    ExecutionMode execution_mode{ExecutionMode::Paper};
    double max_position{10.0};
    double minimum_expression{0.0};
    double fee_rate{0.0};
    double slippage{0.001};
    double max_predicted_odds_move{0.28};
    double edge_scale{0.025};
    double extra_execution_cost{0.0};
    bool allow_noncausal_teacher_events{false};
};

Args parse_args(int argc, char** argv) {
    Args args;
    for (int index = 1; index < argc; ++index) {
        const std::string flag = argv[index];
        auto value = [&]() -> std::string {
            if (index + 1 >= argc) throw std::invalid_argument("missing value for " + flag);
            return argv[++index];
        };
        if (flag == "--replay" || flag == "--input") args.input = value();
        else if (flag == "--out") args.output = value();
        else if (flag == "--wal") args.engine_wal = value();
        else if (flag == "--intent-out") args.intent_output = value();
        else if (flag == "--intent-wal") args.intent_wal = value();
        else if (flag == "--market-ticker") args.ticker = value();
        else if (flag == "--execution-mode") args.execution_mode = parse_execution_mode(value());
        else if (flag == "--max-position") args.max_position = std::stod(value());
        else if (flag == "--minimum-expression") args.minimum_expression = std::stod(value());
        else if (flag == "--fee-rate") args.fee_rate = std::stod(value());
        else if (flag == "--paper-slippage") args.slippage = std::stod(value());
        else if (flag == "--max-predicted-odds-move") args.max_predicted_odds_move = std::stod(value());
        else if (flag == "--edge-scale") args.edge_scale = std::stod(value());
        else if (flag == "--extra-execution-cost") args.extra_execution_cost = std::stod(value());
        else if (flag == "--allow-noncausal-teacher-events") args.allow_noncausal_teacher_events = true;
        else if (flag == "--help" || flag == "-h") {
            std::cout
                << "oracle_runner --replay FILE|- --out FILE|- [--wal FILE] [--intent-out FILE] "
                   "[--intent-wal FILE] [--market-ticker TICKER] "
                   "[--execution-mode paper|reconciled] [--max-predicted-odds-move X] "
                   "[--edge-scale X] [--extra-execution-cost X] "
                   "[--allow-noncausal-teacher-events]\n";
            std::exit(0);
        } else {
            throw std::invalid_argument("unknown argument: " + flag);
        }
    }
    if (args.input.empty()) throw std::invalid_argument("--replay FILE|- is required");
    if (!(args.max_position > 0.0)) throw std::invalid_argument("--max-position must be positive");
    if (!(args.minimum_expression >= 0.0 && args.minimum_expression <= 1.0)) {
        throw std::invalid_argument("--minimum-expression must be inside [0,1]");
    }
    if (!(args.max_predicted_odds_move > 0.0 && args.max_predicted_odds_move <= 1.0)) {
        throw std::invalid_argument("--max-predicted-odds-move must be inside (0,1]");
    }
    if (!(args.edge_scale > 0.0)) throw std::invalid_argument("--edge-scale must be positive");
    return args;
}

void create_parent(const std::string& path) {
    const auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const Args args = parse_args(argc, argv);
        std::ifstream input_file;
        std::istream* input = &std::cin;
        if (args.input != "-") {
            input_file.open(args.input, std::ios::binary);
            if (!input_file) throw std::runtime_error("cannot open input: " + args.input);
            input = &input_file;
        }

        std::ofstream output_file;
        std::ostream* output = &std::cout;
        if (args.output != "-") {
            create_parent(args.output);
            output_file.open(args.output, std::ios::binary | std::ios::trunc);
            if (!output_file) throw std::runtime_error("cannot open output: " + args.output);
            output = &output_file;
        }

        std::ofstream intent_file;
        if (!args.intent_output.empty()) {
            create_parent(args.intent_output);
            intent_file.open(args.intent_output, std::ios::binary | std::ios::trunc);
            if (!intent_file) throw std::runtime_error("cannot open intent output: " + args.intent_output);
        }

        std::unique_ptr<WalWriter> engine_wal;
        if (!args.engine_wal.empty()) engine_wal = std::make_unique<WalWriter>(args.engine_wal);
        std::unique_ptr<WalWriter> intent_wal;
        if (!args.intent_wal.empty()) intent_wal = std::make_unique<WalWriter>(args.intent_wal);

        CorrectedTransferStrategy strategy;
        EngineConfig config;
        config.ticker = args.ticker;
        config.controller.execution_mode = args.execution_mode;
        config.controller.max_position = args.max_position;
        config.controller.minimum_expression = args.minimum_expression;
        config.controller.fee_rate = args.fee_rate;
        config.controller.paper_slippage = args.slippage;
        config.odds.max_predicted_odds_move = args.max_predicted_odds_move;
        config.odds.edge_scale = args.edge_scale;
        config.odds.extra_cost = args.extra_execution_cost;
        config.allow_noncausal_teacher_events = args.allow_noncausal_teacher_events;
        Engine engine(strategy, config);
        write_decision_header(*output);

        std::string line;
        std::uint64_t accepted = 0;
        std::uint64_t rejected = 0;
        while (std::getline(*input, line)) {
            if (line.empty() || line.front() == '#') continue;
            try {
                const Event event = Event::parse(line);
                if (engine_wal) engine_wal->append(line);
                auto [decision, intents] = engine.on_event(event);
                write_decision(*output, decision);
                for (const auto& intent : intents) {
                    const std::string encoded = intent.as_event().serialize();
                    if (intent_file) intent_file << encoded << '\n';
                    if (intent_wal) intent_wal->append(encoded);
                }
                ++accepted;
            } catch (const std::exception& error) {
                ++rejected;
                std::cerr << "rejected event: " << error.what() << '\n';
            }
        }
        output->flush();
        if (intent_file) intent_file.flush();
        std::cerr << "strategy=" << strategy.name() << " execution_mode="
                  << execution_mode_name(args.execution_mode) << " accepted=" << accepted
                  << " rejected=" << rejected << " signed_qty=" << engine.inventory().signed_qty()
                  << " projected_signed_qty="
                  << (engine.controller().projected_yes_qty() - engine.controller().projected_no_qty())
                  << " realized_pnl=" << engine.inventory().realized_pnl << '\n';
        return rejected == 0 ? 0 : 2;
    } catch (const std::exception& error) {
        std::cerr << "fatal: " << error.what() << '\n';
        return 1;
    }
}
