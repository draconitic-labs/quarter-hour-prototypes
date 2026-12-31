#include "oracle/wal.hpp"
#include <iostream>
int main(int argc,char** argv){
    if(argc!=2){std::cerr<<"usage: oracle_wal_verify WAL\n";return 2;}
    try{const auto s=oracle::verify_wal(argv[1]);std::cout<<"valid count="<<s.count<<" last_hash="<<s.last_hash<<"\n";return 0;}
    catch(const std::exception& e){std::cerr<<"invalid: "<<e.what()<<"\n";return 1;}
}
