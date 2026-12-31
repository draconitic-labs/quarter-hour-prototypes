#include "oracle/event.hpp"
#include "oracle/wal.hpp"
#include <curl/curl.h>
#include <iostream>
#include <memory>
#include <string>
using namespace oracle;
struct Ctx{std::string source,buffer;std::uint64_t seq{0};std::unique_ptr<WalWriter>wal;};
static void emit(Ctx&c,std::string data){Event e;e.fields={{"kind","raw_frame"},{"transport","sse"},{"source",c.source},{"seq",std::to_string(++c.seq)},{"recv_ns",std::to_string(wall_now_ns())},{"raw",std::move(data)}};auto line=e.serialize();std::cout<<line<<'\n'<<std::flush;if(c.wal)c.wal->append(line);}
static size_t cb(char*p,size_t s,size_t n,void*u){auto&c=*static_cast<Ctx*>(u);c.buffer.append(p,s*n);std::size_t pos;while((pos=c.buffer.find('\n'))!=std::string::npos){auto line=c.buffer.substr(0,pos);c.buffer.erase(0,pos+1);if(!line.empty()&&line.back()=='\r')line.pop_back();if(line.rfind("data:",0)==0){auto d=line.substr(5);if(!d.empty()&&d[0]==' ')d.erase(0,1);emit(c,std::move(d));}}return s*n;}
int main(int argc,char**argv){if(argc<3){std::cerr<<"usage: oracle_sse_collector URL SOURCE [WAL]\n";return 2;}Ctx c;c.source=argv[2];if(argc>3)c.wal=std::make_unique<WalWriter>(argv[3]);curl_global_init(CURL_GLOBAL_DEFAULT);CURL*h=curl_easy_init();curl_easy_setopt(h,CURLOPT_URL,argv[1]);curl_easy_setopt(h,CURLOPT_WRITEFUNCTION,cb);curl_easy_setopt(h,CURLOPT_WRITEDATA,&c);curl_easy_setopt(h,CURLOPT_FOLLOWLOCATION,1L);curl_easy_setopt(h,CURLOPT_TCP_KEEPALIVE,1L);curl_easy_setopt(h,CURLOPT_USERAGENT,"solana-oracle-engine/1.0");auto rc=curl_easy_perform(h);curl_easy_cleanup(h);curl_global_cleanup();return rc==CURLE_OK?0:1;}
