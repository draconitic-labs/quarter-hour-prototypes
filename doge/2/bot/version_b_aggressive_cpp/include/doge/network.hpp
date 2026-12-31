#pragma once
#include <atomic>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
namespace doge {
struct ParsedUrl { std::string scheme,host,port,target; };
[[nodiscard]] ParsedUrl parse_url(const std::string&url);
class WebSocketFeed {
public:
    using MessageCallback=std::function<void(std::string_view)>;
    using StateCallback=std::function<void(bool,const std::string&)>;
    WebSocketFeed(std::string url,std::vector<std::string>initial,std::map<std::string,std::string>headers,MessageCallback message,StateCallback state={});
    ~WebSocketFeed();
    void start(); void stop();
    WebSocketFeed(const WebSocketFeed&)=delete; WebSocketFeed&operator=(const WebSocketFeed&)=delete;
private:
    void run(); void connection();
    std::string url_;std::vector<std::string>initial_;std::map<std::string,std::string>headers_;MessageCallback message_;StateCallback state_;std::atomic<bool>stop_{false};std::thread thread_;
};
class SseFeed {
public:
    using MessageCallback=std::function<void(std::string_view)>;
    using StateCallback=std::function<void(bool,const std::string&)>;
    SseFeed(std::string url,std::vector<std::string>headers,MessageCallback message,StateCallback state={});
    ~SseFeed(); void start(); void stop();
private:
    static std::size_t write(char*ptr,std::size_t size,std::size_t count,void*userdata);
    std::size_t accept(const char*data,std::size_t length); void run();
    std::string url_;std::vector<std::string>headers_;MessageCallback message_;StateCallback state_;std::string buffer_;std::atomic<bool>stop_{false};std::thread thread_;
};
}
