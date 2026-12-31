#include "oracle/event.hpp"
#include "oracle/wal.hpp"
#include <curl/curl.h>
#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

using namespace oracle;
static std::atomic<bool> running{true};
static void stop(int){running=false;}
static size_t write_cb(char* p,size_t s,size_t n,void* u){auto* out=static_cast<std::string*>(u);out->append(p,s*n);return s*n;}
int main(int argc,char** argv){if(argc<3){std::cerr<<"usage: oracle_http_poll URL SOURCE [INTERVAL_MS] [WAL]\n";return 2;}std::signal(SIGINT,stop);std::signal(SIGTERM,stop);const std::string url=argv[1],source=argv[2];const int interval=argc>3?std::stoi(argv[3]):1000;std::unique_ptr<WalWriter>wal;if(argc>4)wal=std::make_unique<WalWriter>(argv[4]);curl_global_init(CURL_GLOBAL_DEFAULT);std::uint64_t seq=0;while(running){std::string body;CURL*c=curl_easy_init();if(!c)break;curl_easy_setopt(c,CURLOPT_URL,url.c_str());curl_easy_setopt(c,CURLOPT_WRITEFUNCTION,write_cb);curl_easy_setopt(c,CURLOPT_WRITEDATA,&body);curl_easy_setopt(c,CURLOPT_USERAGENT,"solana-oracle-engine/1.0");curl_easy_setopt(c,CURLOPT_FOLLOWLOCATION,1L);curl_easy_setopt(c,CURLOPT_TIMEOUT_MS,5000L);const auto rc=curl_easy_perform(c);long status=0;curl_easy_getinfo(c,CURLINFO_RESPONSE_CODE,&status);curl_easy_cleanup(c);Event e;e.fields={{"kind","raw_frame"},{"transport","http"},{"source",source},{"seq",std::to_string(++seq)},{"recv_ns",std::to_string(wall_now_ns())},{"http_status",std::to_string(status)},{"curl_code",std::to_string(rc)},{"raw",body}};auto line=e.serialize();std::cout<<line<<'\n'<<std::flush;if(wal)wal->append(line);std::this_thread::sleep_for(std::chrono::milliseconds(interval));}curl_global_cleanup();return 0;}
