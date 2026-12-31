#define BOOST_ERROR_CODE_HEADER_ONLY
#include "oracle/event.hpp"
#include "oracle/wal.hpp"
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <chrono>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
using namespace oracle;namespace beast=boost::beast;namespace websocket=beast::websocket;namespace net=boost::asio;namespace ssl=net::ssl;using tcp=net::ip::tcp;
int main(int argc,char**argv){if(argc<7){std::cerr<<"usage: oracle_ws_collector HOST PORT TARGET SOURCE SUBSCRIPTIONS_FILE WAL\n";return 2;}const std::string host=argv[1],port=argv[2],target=argv[3],source=argv[4],subs=argv[5],walpath=argv[6];WalWriter wal(walpath);std::vector<std::string>messages;{std::ifstream in(subs);std::string l;while(std::getline(in,l))if(!l.empty()&&l[0]!='#')messages.push_back(l);}std::uint64_t seq=0;for(int attempt=0;;++attempt){try{net::io_context ioc;ssl::context ctx(ssl::context::tls_client);ctx.set_default_verify_paths();ctx.set_verify_mode(ssl::verify_peer);tcp::resolver resolver(ioc);websocket::stream<beast::ssl_stream<tcp::socket>>ws(ioc,ctx);if(!SSL_set_tlsext_host_name(ws.next_layer().native_handle(),host.c_str()))throw beast::system_error(static_cast<int>(::ERR_get_error()),net::error::get_ssl_category());auto results=resolver.resolve(host,port);net::connect(ws.next_layer().next_layer(),results.begin(),results.end());ws.next_layer().handshake(ssl::stream_base::client);ws.handshake(host,target);for(const auto&m:messages)ws.write(net::buffer(m));beast::flat_buffer buffer;for(;;){buffer.clear();ws.read(buffer);auto raw=beast::buffers_to_string(buffer.data());Event e;e.fields={{"kind","raw_frame"},{"transport","wss"},{"source",source},{"seq",std::to_string(++seq)},{"recv_ns",std::to_string(wall_now_ns())},{"recv_mono_ns",std::to_string(mono_now_ns())},{"raw",raw}};auto line=e.serialize();std::cout<<line<<'\n'<<std::flush;wal.append(line);}}catch(const std::exception&e){std::cerr<<"websocket reconnect: "<<e.what()<<'\n';std::this_thread::sleep_for(std::chrono::milliseconds(std::min(30000,250*(1<<std::min(attempt,7)))));}}}
