#include "oracle/event.hpp"
#include "oracle/wal.hpp"

#include <curl/curl.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>

#include <algorithm>
#include <chrono>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace oracle;

namespace {

struct Options {
    std::string input{"-"};
    std::string rendered_output{"-"};
    std::string lifecycle_output;
    std::string lifecycle_wal;
    std::string base_url{"https://external-api.kalshi.com/trade-api/v2"};
    std::string path{"/portfolio/events/orders"};
    std::string api_key_id;
    std::string private_key_path;
    std::string time_in_force{"good_till_canceled"};
    std::string self_trade_prevention{"taker_at_cross"};
    bool live{false};
    bool post_only{false};
    bool cancel_on_pause{false};
    bool reduce_only{false};
    int subaccount{0};
    int exchange_index{-1};
    long timeout_ms{5000};
    int max_retries{3};
};

struct CurlResponse {
    CURLcode code{CURLE_OK};
    long status{0};
    std::string body;
};

std::string getenv_string(const char* name) {
    if (const char* value = std::getenv(name)) return value;
    return {};
}

void create_parent(const std::string& path) {
    if (path.empty() || path == "-") return;
    const auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent);
}

std::string json_escape(std::string_view input) {
    std::ostringstream output;
    for (unsigned char byte : input) {
        switch (byte) {
            case '"': output << "\\\""; break;
            case '\\': output << "\\\\"; break;
            case '\b': output << "\\b"; break;
            case '\f': output << "\\f"; break;
            case '\n': output << "\\n"; break;
            case '\r': output << "\\r"; break;
            case '\t': output << "\\t"; break;
            default:
                if (byte < 0x20) {
                    output << "\\u" << std::hex << std::setw(4) << std::setfill('0')
                           << static_cast<int>(byte) << std::dec;
                } else {
                    output << static_cast<char>(byte);
                }
        }
    }
    return output.str();
}

std::string fixed(double value, int precision) {
    std::ostringstream stream;
    stream << std::fixed << std::setprecision(precision) << value;
    return stream.str();
}

std::string base64(const unsigned char* data, std::size_t size) {
    std::string output(4 * ((size + 2) / 3), '\0');
    const int written = EVP_EncodeBlock(
        reinterpret_cast<unsigned char*>(output.data()), data, static_cast<int>(size));
    if (written < 0) throw std::runtime_error("base64 encoding failed");
    output.resize(static_cast<std::size_t>(written));
    return output;
}

std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> load_private_key(const std::string& path) {
    FILE* file = std::fopen(path.c_str(), "rb");
    if (!file) throw std::runtime_error("cannot open private key: " + path);
    EVP_PKEY* raw = PEM_read_PrivateKey(file, nullptr, nullptr, nullptr);
    std::fclose(file);
    if (!raw) throw std::runtime_error("cannot parse RSA private key");
    return {raw, EVP_PKEY_free};
}

std::string sign_request(EVP_PKEY* key, std::string_view timestamp, std::string_view method,
                         std::string_view path) {
    std::string signing_path(path);
    if (const auto query = signing_path.find('?'); query != std::string::npos) signing_path.resize(query);
    const std::string message = std::string(timestamp) + std::string(method) + signing_path;
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!context) throw std::runtime_error("EVP_MD_CTX_new failed");
    EVP_PKEY_CTX* key_context = nullptr;
    if (EVP_DigestSignInit(context.get(), &key_context, EVP_sha256(), nullptr, key) != 1 ||
        EVP_PKEY_CTX_set_rsa_padding(key_context, RSA_PKCS1_PSS_PADDING) != 1 ||
        EVP_PKEY_CTX_set_rsa_pss_saltlen(key_context, RSA_PSS_SALTLEN_DIGEST) != 1 ||
        EVP_DigestSignUpdate(context.get(), message.data(), message.size()) != 1) {
        throw std::runtime_error("RSA-PSS signing initialization failed");
    }
    std::size_t size = 0;
    if (EVP_DigestSignFinal(context.get(), nullptr, &size) != 1) {
        throw std::runtime_error("RSA-PSS signature sizing failed");
    }
    std::vector<unsigned char> signature(size);
    if (EVP_DigestSignFinal(context.get(), signature.data(), &size) != 1) {
        throw std::runtime_error("RSA-PSS signing failed");
    }
    signature.resize(size);
    return base64(signature.data(), signature.size());
}

std::string deterministic_client_id(const Event& event) {
    const std::string seed = event.get("ticker") + "|" + event.get("transition_group") + "|" +
                             event.get("action") + "|" + event.get("side") + "|" +
                             event.get("thesis_id") + "|" +
                             event.get("intent_seq", event.get("seq")) + "|" +
                             event.get("quantity") + "|" + event.get("reference_price");
    const std::string digest = sha256_hex(seed);
    return digest.substr(0, 8) + "-" + digest.substr(8, 4) + "-4" + digest.substr(13, 3) +
           "-a" + digest.substr(17, 3) + "-" + digest.substr(20, 12);
}

std::string bool_json(bool value) { return value ? "true" : "false"; }

std::string ascii_lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char character) {
        return static_cast<char>(std::tolower(character));
    });
    return value;
}

struct RenderedOrder {
    std::string client_order_id;
    std::string payload;
};

RenderedOrder render_order(const Event& event, const Options& options) {
    const std::string action = ascii_lower(event.get("action"));
    const std::string contract_side = ascii_lower(event.get("side"));
    if (action != "buy" && action != "sell") throw std::runtime_error("invalid intent action");
    if (contract_side != "yes" && contract_side != "no") throw std::runtime_error("invalid intent side");

    const double quantity = event.number("quantity", 0.0);
    const double contract_price = event.number("reference_price", 0.0);
    if (!(quantity > 0.0) || !std::isfinite(quantity)) throw std::runtime_error("invalid quantity");
    if (!(contract_price > 0.0 && contract_price < 1.0) || !std::isfinite(contract_price)) {
        throw std::runtime_error("reference price must be inside (0,1)");
    }

    // Kalshi V2 expresses both outcomes through one YES book. Buying NO is an ask at the
    // complementary YES price; selling NO is a bid at the complementary YES price.
    const bool bid = (contract_side == "yes" && action == "buy") ||
                     (contract_side == "no" && action == "sell");
    const double yes_price = contract_side == "yes" ? contract_price : 1.0 - contract_price;
    const std::string client_id = deterministic_client_id(event);

    std::ostringstream json;
    json << '{'
         << "\"ticker\":\"" << json_escape(event.get("ticker")) << "\","
         << "\"client_order_id\":\"" << client_id << "\","
         << "\"side\":\"" << (bid ? "bid" : "ask") << "\","
         << "\"count\":\"" << fixed(quantity, 2) << "\","
         << "\"price\":\"" << fixed(std::clamp(yes_price, 0.0001, 0.9999), 4) << "\","
         << "\"time_in_force\":\"" << json_escape(options.time_in_force) << "\","
         << "\"self_trade_prevention_type\":\"" << json_escape(options.self_trade_prevention) << "\","
         << "\"post_only\":" << bool_json(options.post_only) << ','
         << "\"cancel_order_on_pause\":" << bool_json(options.cancel_on_pause) << ','
         << "\"reduce_only\":" << bool_json(options.reduce_only) << ','
         << "\"subaccount\":" << options.subaccount << ','
         << "\"exchange_index\":" << options.exchange_index
         << '}';
    return {client_id, json.str()};
}

Event lifecycle_event(const Event& intent, std::string kind, std::string status,
                      const std::string& client_id, const std::string& payload = {}) {
    Event event;
    event.fields = {
        {"kind", std::move(kind)},
        {"status", std::move(status)},
        {"recv_ns", std::to_string(wall_now_ns())},
        {"source", "kalshi_order_bridge"},
        {"client_order_id", client_id},
        {"intent_seq", intent.get("intent_seq", intent.get("seq"))},
        {"origin_seq", intent.get("origin_seq")},
        {"ticker", intent.get("ticker")},
        {"transition_group", intent.get("transition_group")},
        {"thesis_id", intent.get("thesis_id")},
        {"side", intent.get("side")},
        {"action", intent.get("action")},
        {"quantity", intent.get("quantity")},
        {"reference_price", intent.get("reference_price")},
    };
    if (!payload.empty()) event.fields["payload_sha256"] = sha256_hex(payload);
    return event;
}

std::size_t write_callback(char* pointer, std::size_t size, std::size_t count, void* userdata) {
    auto* output = static_cast<std::string*>(userdata);
    output->append(pointer, size * count);
    return size * count;
}

CurlResponse post_order(const Options& options, const std::string& payload, EVP_PKEY* private_key) {
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    const std::string timestamp = std::to_string(now);
    const std::string signature = sign_request(private_key, timestamp, "POST", options.path);
    const std::string url = options.base_url + options.path;

    CURL* raw = curl_easy_init();
    if (!raw) throw std::runtime_error("curl_easy_init failed");
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(raw, curl_easy_cleanup);
    curl_slist* raw_headers = nullptr;
    const std::vector<std::string> header_values{
        "Content-Type: application/json",
        "KALSHI-ACCESS-KEY: " + options.api_key_id,
        "KALSHI-ACCESS-SIGNATURE: " + signature,
        "KALSHI-ACCESS-TIMESTAMP: " + timestamp,
    };
    for (const auto& header : header_values) raw_headers = curl_slist_append(raw_headers, header.c_str());
    std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> headers(raw_headers, curl_slist_free_all);

    CurlResponse response;
    curl_easy_setopt(curl.get(), CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl.get(), CURLOPT_HTTPHEADER, headers.get());
    curl_easy_setopt(curl.get(), CURLOPT_POST, 1L);
    curl_easy_setopt(curl.get(), CURLOPT_POSTFIELDS, payload.c_str());
    curl_easy_setopt(curl.get(), CURLOPT_POSTFIELDSIZE, static_cast<long>(payload.size()));
    curl_easy_setopt(curl.get(), CURLOPT_TIMEOUT_MS, options.timeout_ms);
    curl_easy_setopt(curl.get(), CURLOPT_CONNECTTIMEOUT_MS, std::min<long>(options.timeout_ms, 2500));
    curl_easy_setopt(curl.get(), CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(curl.get(), CURLOPT_WRITEFUNCTION, write_callback);
    curl_easy_setopt(curl.get(), CURLOPT_WRITEDATA, &response.body);
    curl_easy_setopt(curl.get(), CURLOPT_USERAGENT, "solana-oracle-engine/0.2");
    response.code = curl_easy_perform(curl.get());
    if (response.code == CURLE_OK) curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &response.status);
    return response;
}

bool retryable(const CurlResponse& response) {
    return response.code != CURLE_OK || response.status == 429 || response.status >= 500;
}

Options parse_options(int argc, char** argv) {
    Options options;
    auto require_value = [&](int& index, std::string_view flag) -> std::string {
        if (index + 1 >= argc) throw std::runtime_error("missing value for " + std::string(flag));
        return argv[++index];
    };
    for (int index = 1; index < argc; ++index) {
        const std::string flag = argv[index];
        if (flag == "--input") options.input = require_value(index, flag);
        else if (flag == "--rendered-out") options.rendered_output = require_value(index, flag);
        else if (flag == "--lifecycle-out") options.lifecycle_output = require_value(index, flag);
        else if (flag == "--lifecycle-wal") options.lifecycle_wal = require_value(index, flag);
        else if (flag == "--base-url") options.base_url = require_value(index, flag);
        else if (flag == "--path") options.path = require_value(index, flag);
        else if (flag == "--api-key-id") options.api_key_id = require_value(index, flag);
        else if (flag == "--private-key") options.private_key_path = require_value(index, flag);
        else if (flag == "--time-in-force") options.time_in_force = require_value(index, flag);
        else if (flag == "--self-trade-prevention") options.self_trade_prevention = require_value(index, flag);
        else if (flag == "--subaccount") options.subaccount = std::stoi(require_value(index, flag));
        else if (flag == "--exchange-index") options.exchange_index = std::stoi(require_value(index, flag));
        else if (flag == "--timeout-ms") options.timeout_ms = std::stol(require_value(index, flag));
        else if (flag == "--max-retries") options.max_retries = std::stoi(require_value(index, flag));
        else if (flag == "--live") options.live = true;
        else if (flag == "--post-only") options.post_only = true;
        else if (flag == "--cancel-on-pause") options.cancel_on_pause = true;
        else if (flag == "--reduce-only") options.reduce_only = true;
        else if (flag == "--help" || flag == "-h") {
            std::cout << "oracle_order_bridge [--input FILE|-] [--rendered-out FILE|-] "
                         "[--lifecycle-out FILE] [--lifecycle-wal FILE] [--live]\n"
                         "  [--base-url URL] [--path PATH] [--api-key-id ID] [--private-key PEM]\n"
                         "  [--time-in-force VALUE] [--self-trade-prevention VALUE] [--post-only]\n"
                         "  [--cancel-on-pause] [--reduce-only] [--subaccount N] [--exchange-index N]\n"
                         "  [--timeout-ms N] [--max-retries N]\n"
                         "Dry-run is the default. Lifecycle output is OFLOW1 and may be a FIFO.\n";
            std::exit(0);
        } else {
            throw std::runtime_error("unknown argument: " + flag);
        }
    }
    if (options.api_key_id.empty()) options.api_key_id = getenv_string("KALSHI_API_KEY_ID");
    if (options.private_key_path.empty()) options.private_key_path = getenv_string("KALSHI_PRIVATE_KEY_PATH");
    if (options.path.empty() || options.path.front() != '/') throw std::runtime_error("--path must begin with /");
    if (options.live && (options.api_key_id.empty() || options.private_key_path.empty())) {
        throw std::runtime_error("--live requires KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH or equivalent flags");
    }
    return options;
}

void emit_lifecycle(std::ostream* output, WalWriter* wal, const Event& event) {
    if (!output && !wal) return;
    const std::string encoded = event.serialize();
    if (output) {
        *output << encoded << '\n';
        output->flush();
        if (!*output) throw std::runtime_error("lifecycle output write failed");
    }
    if (wal) wal->append(encoded);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const Options options = parse_options(argc, argv);
        if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
            throw std::runtime_error("curl_global_init failed");
        }
        struct CurlGlobalCleanup { ~CurlGlobalCleanup() { curl_global_cleanup(); } } curl_cleanup;

        std::ifstream input_file;
        std::istream* input = &std::cin;
        if (options.input != "-") {
            input_file.open(options.input, std::ios::binary);
            if (!input_file) throw std::runtime_error("cannot open input: " + options.input);
            input = &input_file;
        }
        create_parent(options.rendered_output);
        std::ofstream rendered_file;
        std::ostream* rendered_output = &std::cout;
        if (options.rendered_output != "-") {
            rendered_file.open(options.rendered_output, std::ios::binary | std::ios::trunc);
            if (!rendered_file) throw std::runtime_error("cannot open rendered output");
            rendered_output = &rendered_file;
        }
        create_parent(options.lifecycle_output);
        std::ofstream lifecycle_file;
        std::ostream* lifecycle_output = nullptr;
        if (!options.lifecycle_output.empty()) {
            lifecycle_file.open(options.lifecycle_output, std::ios::binary | std::ios::trunc);
            if (!lifecycle_file) throw std::runtime_error("cannot open lifecycle output");
            lifecycle_output = &lifecycle_file;
        }
        std::unique_ptr<WalWriter> lifecycle_wal;
        if (!options.lifecycle_wal.empty()) lifecycle_wal = std::make_unique<WalWriter>(options.lifecycle_wal);
        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> private_key(nullptr, EVP_PKEY_free);
        if (options.live) private_key = load_private_key(options.private_key_path);

        std::string line;
        std::size_t accepted = 0;
        std::size_t rejected = 0;
        while (std::getline(*input, line)) {
            if (line.empty() || line.front() == '#') continue;
            Event intent;
            std::string client_id;
            try {
                intent = Event::parse(line);
                if (intent.get("kind") != "order_intent") continue;
                const RenderedOrder rendered = render_order(intent, options);
                client_id = rendered.client_order_id;
                Event rendered_event = lifecycle_event(intent, "order_rendered", "rendered",
                                                        client_id, rendered.payload);
                emit_lifecycle(lifecycle_output, lifecycle_wal.get(), rendered_event);
                if (!options.live) {
                    *rendered_output << "DRY_RUN\tintent_seq="
                                     << intent.get("intent_seq", intent.get("seq"))
                                     << "\tclient_order_id=" << client_id
                                     << "\tpayload=" << rendered.payload << '\n';
                    rendered_output->flush();
                    ++accepted;
                    continue;
                }

                emit_lifecycle(lifecycle_output, lifecycle_wal.get(),
                               lifecycle_event(intent, "order_submitted", "submitted", client_id,
                                               rendered.payload));
                CurlResponse response;
                int attempts = 0;
                for (int attempt = 0; attempt <= options.max_retries; ++attempt) {
                    attempts = attempt + 1;
                    response = post_order(options, rendered.payload, private_key.get());
                    if (!retryable(response) || attempt == options.max_retries) break;
                    Event retry = lifecycle_event(intent, "bridge_retry", "retrying", client_id);
                    retry.fields["attempt"] = std::to_string(attempts);
                    retry.fields["http_status"] = std::to_string(response.status);
                    retry.fields["curl_code"] = std::to_string(static_cast<int>(response.code));
                    emit_lifecycle(lifecycle_output, lifecycle_wal.get(), retry);
                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(100 * (1 << std::min(attempt, 6))));
                }
                *rendered_output << "LIVE\tintent_seq="
                                 << intent.get("intent_seq", intent.get("seq"))
                                 << "\tclient_order_id=" << client_id << "\thttp=" << response.status
                                 << "\tcurl=" << static_cast<int>(response.code)
                                 << "\tbody=" << response.body << '\n';
                rendered_output->flush();

                const bool success = response.code == CURLE_OK &&
                                     (response.status == 201 || response.status == 409);
                Event terminal = lifecycle_event(
                    intent, success ? "order_ack" : "order_rejected",
                    success ? (response.status == 409 ? "duplicate_ack" : "acknowledged") : "rejected",
                    client_id);
                terminal.fields["http_status"] = std::to_string(response.status);
                terminal.fields["curl_code"] = std::to_string(static_cast<int>(response.code));
                terminal.fields["attempts"] = std::to_string(attempts);
                terminal.fields["response_sha256"] = sha256_hex(response.body);
                emit_lifecycle(lifecycle_output, lifecycle_wal.get(), terminal);
                if (success) ++accepted;
                else ++rejected;
            } catch (const std::exception& error) {
                ++rejected;
                std::cerr << "intent rejected: " << error.what() << '\n';
                Event failure = lifecycle_event(intent, "bridge_error", "failed", client_id);
                failure.fields["error"] = error.what();
                emit_lifecycle(lifecycle_output, lifecycle_wal.get(), failure);
            }
        }
        std::cerr << "order_bridge accepted=" << accepted << " rejected=" << rejected
                  << " mode=" << (options.live ? "live" : "dry-run") << '\n';
        return rejected == 0 ? 0 : 1;
    } catch (const std::exception& error) {
        std::cerr << "oracle_order_bridge: " << error.what() << '\n';
        return 2;
    }
}
