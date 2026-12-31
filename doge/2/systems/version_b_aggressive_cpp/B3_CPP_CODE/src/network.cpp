#include "doge/network.hpp"
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <curl/curl.h>
#include <openssl/ssl.h>
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <sstream>
namespace doge {
namespace beast=boost::beast;namespace websocket=beast::websocket;namespace net=boost::asio;namespace ssl=net::ssl;using tcp=net::ip::tcp;
namespace {
std::size_t collect_bytes(char*ptr,std::size_t size,std::size_t count,void*userdata){auto*out=static_cast<std::string*>(userdata);out->append(ptr,size*count);return size*count;}
std::string resolve_pyth_url(const std::string&configured,const std::vector<std::string>&headers){
    if(configured.find("/v2/updates/price/stream")!=std::string::npos&&configured.find("ids")!=std::string::npos)return configured;
    std::string base=configured;while(!base.empty()&&base.back()=='/')base.pop_back();
    const std::string discovery=base+"/v2/price_feeds?query=Crypto.DOGE%2FUSD";
    CURL*curl=curl_easy_init();if(!curl)throw std::runtime_error("cannot initialize Pyth discovery request");
    std::string body;curl_slist*list=nullptr;for(const auto&header:headers)list=curl_slist_append(list,header.c_str());
    curl_easy_setopt(curl,CURLOPT_URL,discovery.c_str());curl_easy_setopt(curl,CURLOPT_HTTPHEADER,list);curl_easy_setopt(curl,CURLOPT_WRITEFUNCTION,&collect_bytes);curl_easy_setopt(curl,CURLOPT_WRITEDATA,&body);curl_easy_setopt(curl,CURLOPT_FOLLOWLOCATION,1L);curl_easy_setopt(curl,CURLOPT_CONNECTTIMEOUT_MS,5000L);curl_easy_setopt(curl,CURLOPT_TIMEOUT_MS,10000L);
    const auto result=curl_easy_perform(curl);long status=0;curl_easy_getinfo(curl,CURLINFO_RESPONSE_CODE,&status);curl_slist_free_all(list);curl_easy_cleanup(curl);
    if(result!=CURLE_OK||status<200||status>=300)throw std::runtime_error("Pyth feed discovery failed");
    const auto key=body.find("\"id\"");if(key==std::string::npos)throw std::runtime_error("Pyth DOGE/USD feed response has no identifier");const auto colon=body.find(':',key+4);const auto quote=colon==std::string::npos?std::string::npos:body.find('"',colon+1);const auto end_quote=quote==std::string::npos?std::string::npos:body.find('"',quote+1);if(quote==std::string::npos||end_quote==std::string::npos)throw std::runtime_error("Pyth DOGE/USD feed identifier is malformed");const std::string id=body.substr(quote+1,end_quote-quote-1);if(id.empty())throw std::runtime_error("Pyth DOGE/USD feed identifier is empty");
    return base+"/v2/updates/price/stream?ids%5B%5D="+id+"&parsed=true";
}
}
ParsedUrl parse_url(const std::string&url){const auto marker=url.find("://");if(marker==std::string::npos)throw std::invalid_argument("URL has no scheme: "+url);ParsedUrl p;p.scheme=url.substr(0,marker);const auto start=marker+3,path=url.find('/',start);const auto authority=url.substr(start,path==std::string::npos?std::string::npos:path-start);const auto colon=authority.rfind(':');if(colon!=std::string::npos&&authority.find(']')==std::string::npos){p.host=authority.substr(0,colon);p.port=authority.substr(colon+1);}else{p.host=authority;p.port=(p.scheme=="wss"||p.scheme=="https")?"443":"80";}p.target=path==std::string::npos?"/":url.substr(path);return p;}
WebSocketFeed::WebSocketFeed(std::string url,std::vector<std::string>initial,std::map<std::string,std::string>headers,MessageCallback message,StateCallback state):url_(std::move(url)),initial_(std::move(initial)),headers_(std::move(headers)),message_(std::move(message)),state_(std::move(state)){}
WebSocketFeed::~WebSocketFeed(){stop();}
void WebSocketFeed::start(){if(thread_.joinable())return;stop_=false;thread_=std::thread(&WebSocketFeed::run,this);}void WebSocketFeed::stop(){stop_=true;if(thread_.joinable())thread_.join();}
void WebSocketFeed::run(){auto backoff=std::chrono::milliseconds(100);while(!stop_){try{connection();backoff=std::chrono::milliseconds(100);}catch(const std::exception&e){if(state_)state_(false,e.what());}if(!stop_){std::this_thread::sleep_for(backoff);backoff=std::min(backoff*2,std::chrono::milliseconds(5000));}}}
void WebSocketFeed::connection(){const auto p=parse_url(url_);if(p.scheme!="wss")throw std::invalid_argument("WebSocketFeed requires wss");net::io_context context;ssl::context tls(ssl::context::tls_client);tls.set_default_verify_paths();tls.set_verify_mode(ssl::verify_peer);tcp::resolver resolver(context);websocket::stream<beast::ssl_stream<beast::tcp_stream>>ws(context,tls);if(!SSL_set_tlsext_host_name(ws.next_layer().native_handle(),p.host.c_str()))throw std::runtime_error("failed to set TLS server name");auto endpoints=resolver.resolve(p.host,p.port);beast::get_lowest_layer(ws).expires_after(std::chrono::seconds(10));beast::get_lowest_layer(ws).connect(endpoints);ws.next_layer().handshake(ssl::stream_base::client);ws.set_option(websocket::stream_base::timeout{std::chrono::seconds(10),std::chrono::seconds(30),true});ws.set_option(websocket::stream_base::decorator([this](websocket::request_type&request){request.set(boost::beast::http::field::user_agent,"doge-extremum-hunter/0.1");for(const auto&[key,value]:headers_)request.set(key,value);}));ws.handshake(p.host,p.target);if(state_)state_(true,"connected");for(const auto&subscription:initial_){ws.text(true);ws.write(net::buffer(subscription));}while(!stop_){beast::flat_buffer buffer;boost::system::error_code error;ws.read(buffer,error);if(error==websocket::error::closed)break;if(error)throw beast::system_error(error);const auto payload=beast::buffers_to_string(buffer.data());if(message_)message_(payload);}boost::system::error_code ignored;ws.close(websocket::close_code::normal,ignored);if(state_)state_(false,"closed");}
SseFeed::SseFeed(std::string url,std::vector<std::string>headers,MessageCallback message,StateCallback state):url_(std::move(url)),headers_(std::move(headers)),message_(std::move(message)),state_(std::move(state)){}
SseFeed::~SseFeed(){stop();}void SseFeed::start(){if(thread_.joinable())return;stop_=false;thread_=std::thread(&SseFeed::run,this);}void SseFeed::stop(){stop_=true;if(thread_.joinable())thread_.join();}
std::size_t SseFeed::write(char*ptr,std::size_t size,std::size_t count,void*userdata){return static_cast<SseFeed*>(userdata)->accept(ptr,size*count);}
std::size_t SseFeed::accept(const char*data,std::size_t length){buffer_.append(data,length);std::size_t consumed=0;while(true){const auto newline=buffer_.find('\n',consumed);if(newline==std::string::npos)break;std::string_view line(buffer_.data()+consumed,newline-consumed);if(!line.empty()&&line.back()=='\r')line.remove_suffix(1);if(line.rfind("data:",0)==0&&message_)message_(line);consumed=newline+1;}if(consumed)buffer_.erase(0,consumed);return stop_?0:length;}
void SseFeed::run(){curl_global_init(CURL_GLOBAL_DEFAULT);auto backoff=std::chrono::milliseconds(200);while(!stop_){std::string request_url;try{request_url=resolve_pyth_url(url_,headers_);}catch(const std::exception&e){if(state_)state_(false,e.what());if(!stop_){std::this_thread::sleep_for(backoff);backoff=std::min(backoff*2,std::chrono::milliseconds(5000));}continue;}CURL*curl=curl_easy_init();if(!curl)break;curl_slist*list=nullptr;for(const auto&header:headers_)list=curl_slist_append(list,header.c_str());curl_easy_setopt(curl,CURLOPT_URL,request_url.c_str());curl_easy_setopt(curl,CURLOPT_HTTPHEADER,list);curl_easy_setopt(curl,CURLOPT_WRITEFUNCTION,&SseFeed::write);curl_easy_setopt(curl,CURLOPT_WRITEDATA,this);curl_easy_setopt(curl,CURLOPT_FOLLOWLOCATION,1L);curl_easy_setopt(curl,CURLOPT_HTTP_VERSION,CURL_HTTP_VERSION_2TLS);curl_easy_setopt(curl,CURLOPT_TCP_KEEPALIVE,1L);curl_easy_setopt(curl,CURLOPT_CONNECTTIMEOUT_MS,5000L);curl_easy_setopt(curl,CURLOPT_LOW_SPEED_LIMIT,1L);curl_easy_setopt(curl,CURLOPT_LOW_SPEED_TIME,30L);if(state_)state_(true,"connecting");const auto result=curl_easy_perform(curl);if(state_)state_(false,curl_easy_strerror(result));curl_slist_free_all(list);curl_easy_cleanup(curl);buffer_.clear();if(!stop_){std::this_thread::sleep_for(backoff);backoff=std::min(backoff*2,std::chrono::milliseconds(5000));}}curl_global_cleanup();}
}
