#include "oracle/event.hpp"
#include "oracle/math.hpp"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

using namespace oracle;

static std::vector<int> parse_ints(const std::string& text) {
    std::vector<int> out; std::stringstream ss(text); std::string part;
    while (std::getline(ss, part, ',')) out.push_back(std::stoi(part));
    return out;
}
static std::vector<double> parse_doubles(const std::string& text) {
    std::vector<double> out; std::stringstream ss(text); std::string part;
    while (std::getline(ss, part, ',')) out.push_back(std::stod(part));
    return out;
}

int main(int argc, char** argv) {
    try {
        std::string input, output; std::vector<int> radii{1,3,9}; std::vector<double> weights{0.5,0.3,0.2};
        for (int i=1;i<argc;++i) {
            std::string k=argv[i]; auto v=[&](){ if(i+1>=argc) throw std::invalid_argument("missing value"); return std::string(argv[++i]);};
            if(k=="--input") input=v(); else if(k=="--output") output=v(); else if(k=="--radii") radii=parse_ints(v()); else if(k=="--weights") weights=parse_doubles(v());
            else if(k=="--help"){ std::cout<<"oracle_teacher --input FILE --output FILE [--radii 1,3,9 --weights .5,.3,.2]\n"; return 0; }
        }
        if(input.empty()||output.empty()) throw std::invalid_argument("--input and --output are required");
        if(radii.size()!=weights.size()) throw std::invalid_argument("radii/weights size mismatch");
        std::ifstream in(input); if(!in) throw std::runtime_error("cannot open input");
        std::vector<Event> events; std::vector<double> p; std::string line; double last=0.5;
        while(std::getline(in,line)){
            if (line.empty() || line[0] == '#') continue;
            auto e = Event::parse(line);
            if(e.has("yes_bid")&&e.has("yes_ask")) last=0.5*(e.number("yes_bid")+e.number("yes_ask"));
            else if(e.get("lane")=="kalshi"&&e.has("price")) last=e.number("price");
            events.push_back(std::move(e)); p.push_back(last);
        }
        std::vector<double> target(p.size(),0.0); std::vector<std::string> turn(p.size(),"none");
        for(std::size_t rix=0;rix<radii.size();++rix){
            int r=radii[rix]; double w=weights[rix]; std::vector<int> extrema;
            for(int i=r;i+ r < static_cast<int>(p.size());++i){
                bool lo=true,hi=true; for(int j=i-r;j<=i+r;++j){ if(p[i]>p[j])lo=false; if(p[i]<p[j])hi=false; }
                if(lo||hi){ if(extrema.empty()||i-extrema.back()>0) extrema.push_back(i); if(lo)turn[i]="local_min"; if(hi)turn[i]="local_max"; }
            }
            int sign= p.size()>1 && p[1]>=p[0] ? 1 : -1; std::size_t eix=0;
            for(std::size_t i=0;i<p.size();++i){
                while(eix<extrema.size()&&static_cast<std::size_t>(extrema[eix])<=i){
                    const int ix=extrema[eix];
                    if(turn[ix]=="local_min") sign=1; else if(turn[ix]=="local_max") sign=-1;
                    ++eix;
                }
                target[i]+=w*sign;
            }
        }
        std::filesystem::create_directories(std::filesystem::path(output).parent_path());
        std::ofstream out(output); if(!out) throw std::runtime_error("cannot open output");
        for(std::size_t i=0;i<events.size();++i){ Event e; e.fields={{"kind","teacher_target"},{"oracle","perfect_extrema_noncausal"},
            {"causal","false"},{"seq",events[i].get("seq",std::to_string(i+1))},{"recv_ns",events[i].get("recv_ns","0")},
            {"target",format_double(clamp(target[i],-1.0,1.0))},{"turn",turn[i]},{"source_price",format_double(p[i])}}; out<<e.serialize()<<'\n'; }
        std::cerr<<"teacher_labels="<<events.size()<<" radii="<<radii.size()<<"\n"; return 0;
    }catch(const std::exception& ex){ std::cerr<<"fatal: "<<ex.what()<<'\n'; return 1; }
}
