#include "oracle/event.hpp"
#include <cassert>
#include <iostream>
int main(){oracle::Event e;e.fields={{"kind","trade"},{"raw","x\ty\n%\xF0\x9F\x9A\x80"},{"price","150.25"}};auto s=e.serialize();auto p=oracle::Event::parse(s);assert(p.get("raw")==e.get("raw"));assert(p.number("price")==150.25);bool bad=false;try{oracle::Event::parse("OFLOW1\tx=%Q0");}catch(...){bad=true;}assert(bad);std::cout<<"event tests passed\n";}
