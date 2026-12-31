#include "doge/config.hpp"
#include "doge/engine.hpp"

#include <chrono>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {

struct Arguments {
    std::string config_path{"config/example.env"};
    long run_seconds{30};
};

void print_help() {
    std::cout
        << "doge_extremum_hunter "
        << "[--config config/local.env] "
        << "[--seconds 30]\n";
}

Arguments parse_arguments(int argc, char **argv) {
    Arguments arguments;

    for (int index = 1; index < argc; ++index) {
        const std::string value = argv[index];

        if (value == "--config") {
            if (index + 1 >= argc) {
                throw std::runtime_error("--config requires a path");
            }
            arguments.config_path = argv[++index];
            continue;
        }

        if (value == "--seconds") {
            if (index + 1 >= argc) {
                throw std::runtime_error("--seconds requires a positive integer");
            }
            arguments.run_seconds = std::stol(argv[++index]);
            if (arguments.run_seconds <= 0) {
                throw std::runtime_error("--seconds must be greater than zero");
            }
            continue;
        }

        if (value == "--help" || value == "-h") {
            print_help();
            std::exit(0);
        }

        throw std::runtime_error("unknown argument: " + value);
    }

    return arguments;
}

} // namespace

int main(int argc, char **argv) {
    try {
        const Arguments arguments = parse_arguments(argc, argv);
        auto config = doge::load_config(arguments.config_path);
        doge::apply_environment(config);

        doge::Engine engine(std::move(config));
        return engine.run(std::chrono::seconds(arguments.run_seconds));
    } catch (const std::exception &error) {
        std::cerr << "fatal: " << error.what() << '\n';
        return 1;
    }
}
