#define BOOST_JSON_NO_LIB
#include <boost/json/src.hpp>

#include "oracle/event.hpp"
#include "oracle/hash.hpp"
#include "oracle/wal.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

using namespace oracle;
namespace json = boost::json;

struct Args { std::string source, input{"-"}, output{"-"}, wal; };
static Args args(int argc,char** argv){ Args a; for(int i=1;i<argc;++i){std::string k=argv[i];auto v=[&](){if(i+1>=argc)throw std::invalid_argument("missing value");return std::string(argv[++i]);};
 if(k=="--source")a.source=v();else if(k=="--input")a.input=v();else if(k=="--output")a.output=v();else if(k=="--wal")a.wal=v();else if(k=="--help"){std::cout<<"oracle_normalize --source ID --input FILE|- --output FILE|- [--wal FILE]\n";std::exit(0);}else throw std::invalid_argument("unknown arg "+k);} if(a.source.empty())throw std::invalid_argument("--source required");return a;}

static const json::value* find_key(const json::value& v, const std::vector<std::string>& keys) {
    if (v.is_object()) {
        const auto& o = v.as_object();
        for (const auto& k : keys) {
            if (auto* p = o.if_contains(k)) return p;
        }
        for (const auto& kv : o) {
            if (auto* p = find_key(kv.value(), keys)) return p;
        }
    } else if (v.is_array()) {
        for (const auto& x : v.as_array()) {
            if (auto* p = find_key(x, keys)) return p;
        }
    }
    return nullptr;
}
static std::optional<double> num(const json::value* v){if(!v)return{};if(v->is_double())return v->as_double();if(v->is_int64())return static_cast<double>(v->as_int64());if(v->is_uint64())return static_cast<double>(v->as_uint64());if(v->is_string()){try{return std::stod(std::string(v->as_string()));}catch(...){}}return{};}
static std::optional<std::string> str(const json::value* v){if(!v)return{};if(v->is_string())return std::string(v->as_string());if(v->is_int64())return std::to_string(v->as_int64());if(v->is_uint64())return std::to_string(v->as_uint64());return{};}

static Event normalize(std::string_view raw,const std::string& source,std::uint64_t seq){
 Event e; e.fields={{"source",source},{"recv_ns",std::to_string(wall_now_ns())},{"recv_mono_ns",std::to_string(mono_now_ns())},{"seq",std::to_string(seq)},{"raw_sha256",sha256_hex(raw)}};
 boost::system::error_code ec; auto v=json::parse(raw,ec); if(ec){e.fields["kind"]="normalizer_error";e.fields["error"]=ec.message();e.fields["raw"]=std::string(raw);return e;}
 auto price=num(find_key(v,{"price","p","last","mark_price","markPrice","value","mid","close"}));
 auto qty=num(find_key(v,{"qty","q","size","amount","volume","sz"}));
 auto bid=num(find_key(v,{"yes_bid","best_bid","bid","b"})); auto ask=num(find_key(v,{"yes_ask","best_ask","ask","a"}));
 auto side=str(find_key(v,{"side","S","taker_side","direction"})); auto symbol=str(find_key(v,{"symbol","s","market_ticker","ticker","product_id","instId"}));
 auto event_time=str(find_key(v,{"source_ns","timestamp","time","ts","E","T","publish_time"})); auto slot=str(find_key(v,{"slot","context_slot"}));
 if (symbol) e.fields["symbol"] = *symbol;
 if (event_time) e.fields["source_time_raw"] = *event_time;
 if (slot) e.fields["slot"] = *slot;
 if (qty) e.fields["qty"] = format_double(*qty);
 if(side){std::string s=*side;std::transform(s.begin(),s.end(),s.begin(),[](unsigned char c){return static_cast<char>(std::tolower(c));});if(s=="b"||s=="buy"||s=="bid")s="buy";else if(s=="s"||s=="sell"||s=="ask")s="sell";e.fields["side"]=s;}
 const bool is_kalshi=source.find("kalshi")!=std::string::npos; const bool is_solana=source.find("solana")!=std::string::npos||source.find("orca")!=std::string::npos||source.find("raydium")!=std::string::npos||source.find("meteora")!=std::string::npos;
 const bool is_oracle=source.find("pyth")!=std::string::npos||source.find("switchboard")!=std::string::npos;
 if(is_kalshi&&(bid||ask)){e.fields["kind"]="book";e.fields["lane"]="kalshi";if(bid)e.fields["yes_bid"]=format_double(*bid>1.0?*bid/100.0:*bid);if(ask)e.fields["yes_ask"]=format_double(*ask>1.0?*ask/100.0:*ask);if(bid)e.fields["no_ask"]=format_double(1.0-(*bid>1.0?*bid/100.0:*bid));if(ask)e.fields["no_bid"]=format_double(1.0-(*ask>1.0?*ask/100.0:*ask));}
 else if(price){e.fields["price"]=format_double(*price);e.fields["kind"]=is_oracle?"oracle":(is_solana?"native_price":"trade");e.fields["lane"]=is_oracle?"oracle":(is_solana?"native":"cex");}
 else {e.fields["kind"]="raw_unmapped";e.fields["raw"]=std::string(raw);} return e;
}

int main(int argc,char** argv){try{auto a=args(argc,argv);std::ifstream inf;std::istream* in=&std::cin;if(a.input!="-"){inf.open(a.input);if(!inf)throw std::runtime_error("cannot open input");in=&inf;}std::ofstream outf;std::ostream* out=&std::cout;if(a.output!="-"){if(std::filesystem::path(a.output).has_parent_path())std::filesystem::create_directories(std::filesystem::path(a.output).parent_path());outf.open(a.output);if(!outf)throw std::runtime_error("cannot open output");out=&outf;}std::unique_ptr<WalWriter>w;if(!a.wal.empty())w=std::make_unique<WalWriter>(a.wal);std::string line;std::uint64_t seq=0;while(std::getline(*in,line)){if(line.empty())continue;auto e=normalize(line,a.source,++seq);auto encoded=e.serialize();*out<<encoded<<'\n';if(w)w->append(encoded);}return 0;}catch(const std::exception& e){std::cerr<<"fatal: "<<e.what()<<'\n';return 1;}}
