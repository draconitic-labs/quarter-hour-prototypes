#include "oracle/event.hpp"
#include "oracle/wal.hpp"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#include <array>
#include <iostream>
#include <memory>
#include <string>
using namespace oracle;
int main(int argc,char**argv){if(argc<3){std::cerr<<"usage: oracle_udp_collector PORT SOURCE [WAL]\n";return 2;}int fd=::socket(AF_INET,SOCK_DGRAM,0);if(fd<0)return 1;sockaddr_in addr{};addr.sin_family=AF_INET;addr.sin_addr.s_addr=htonl(INADDR_ANY);addr.sin_port=htons(static_cast<uint16_t>(std::stoi(argv[1])));if(::bind(fd,reinterpret_cast<sockaddr*>(&addr),sizeof(addr))<0){::close(fd);return 1;}std::unique_ptr<WalWriter>w;if(argc>3)w=std::make_unique<WalWriter>(argv[3]);std::array<char,65536>b{};std::uint64_t seq=0;for(;;){auto n=::recv(fd,b.data(),b.size(),0);if(n<=0)continue;Event e;e.fields={{"kind","raw_frame"},{"transport","udp"},{"source",argv[2]},{"seq",std::to_string(++seq)},{"recv_ns",std::to_string(wall_now_ns())},{"raw",std::string(b.data(),static_cast<size_t>(n))}};auto line=e.serialize();std::cout<<line<<'\n'<<std::flush;if(w)w->append(line);} }
