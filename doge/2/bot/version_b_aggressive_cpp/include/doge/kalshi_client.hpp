#pragma once
#include "doge/config.hpp"
#include "doge/types.hpp"
#include <map>
#include <optional>
#include <string>
namespace doge {
struct HttpResponse { long status{}; std::string body; std::string error; };
class KalshiSigner {
public:
    KalshiSigner(std::string key_id,std::string private_key_path);
    [[nodiscard]] bool configured()const;
    [[nodiscard]] std::map<std::string,std::string> headers(const std::string&method,const std::string&path)const;
private:
    [[nodiscard]] std::string signature(const std::string&message)const;
    std::string key_id_;std::string private_key_path_;
};
class KalshiClient {
public:
    explicit KalshiClient(EngineConfig config); ~KalshiClient();
    KalshiClient(const KalshiClient&)=delete;KalshiClient&operator=(const KalshiClient&)=delete;
    [[nodiscard]] std::optional<ContractMetadata> discover_active_market(const std::string&series_ticker,std::string*error=nullptr);
    [[nodiscard]] std::optional<KalshiBook> fetch_orderbook(const std::string&market_ticker,std::string*error=nullptr);
    [[nodiscard]] OrderResult submit(const OrderRequest&request);
    [[nodiscard]] bool cancel(const std::string&order_id,std::string*error=nullptr);
    [[nodiscard]] std::map<std::string,std::string> websocket_headers()const;
private:
    [[nodiscard]] HttpResponse request(const std::string&method,const std::string&path,const std::string&body={},bool authenticated=false);
    EngineConfig config_;KalshiSigner signer_;void*curl_{};
};
[[nodiscard]] std::string random_client_order_id();
}
