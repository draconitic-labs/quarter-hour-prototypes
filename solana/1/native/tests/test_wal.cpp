#include "oracle/wal.hpp"
#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
int main(){auto p=std::filesystem::temp_directory_path()/"oracle-wal-test.wal";std::filesystem::remove(p);{oracle::WalWriter w(p);w.append("one");w.append("two");}{oracle::WalWriter w(p);w.append("three");}auto s=oracle::verify_wal(p);assert(s.count==3);{std::ofstream o(p,std::ios::app);o<<"corrupt\n";}bool bad=false;try{oracle::verify_wal(p);}catch(...){bad=true;}assert(bad);std::filesystem::remove(p);std::cout<<"wal tests passed\n";}
