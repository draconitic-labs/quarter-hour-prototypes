#include "doge/decision.hpp"
#include "doge/execution.hpp"
#include "doge/fees.hpp"
#include "doge/settlement.hpp"
#include "doge/source_adapters.hpp"
#include "doge/types.hpp"
#include "book_kernel.h"
#include "fixed_point.h"
#include "ring_buffer.h"
#include <array>
#include <cmath>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <iostream>
#include <string>
namespace {
int failures=0;
void expect(bool condition,const std::string&message){if(!condition){++failures;std::cerr<<"FAIL: "<<message<<'\n';}}
bool near(double a,double b,double tolerance=1e-9){return std::abs(a-b)<=tolerance;}
void fixed_point_test(){doge_fp value{};expect(doge_fp_parse("0.123456789",&value)==0,"parse fixed point");expect(near(doge_fp_to_double(value),0.12345679,1e-10),"round fixed point to eight decimals");char buffer[32]{};expect(doge_fp_format(value,buffer,sizeof buffer,8)>0,"format fixed point");expect(std::string(buffer)=="0.12345679","formatted decimal");}
void ring_test(){std::array<doge_event,4>storage{};doge_spsc_ring ring{};expect(doge_ring_init(&ring,storage.data(),storage.size())==0,"ring init");doge_event e{};e.sequence=7;expect(doge_ring_push(&ring,&e)==1,"ring push");doge_event out{};expect(doge_ring_pop(&ring,&out)==1&&out.sequence==7,"ring pop");}
void book_test(){doge_book book{};doge_book_clear(&book);doge_book_update(&book,1,doge_fp_from_double(0.50),doge_fp_from_double(10),1,1);doge_book_update(&book,0,doge_fp_from_double(0.52),doge_fp_from_double(20),1,1);expect(near(doge_fp_to_double(doge_book_mid(&book)),0.51),"book midpoint");expect(doge_book_microprice(&book)>doge_fp_from_double(0.50),"microprice inside spread");doge_fp filled{};expect(near(doge_fp_to_double(doge_book_executable(&book,1,doge_fp_from_double(2),&filled)),0.52),"executable ask");}
void settlement_test(){doge::SettlementGeometry geometry(7,true);geometry.set_opening_target(0.2000000);for(std::size_t i=0;i<60;++i)geometry.put_closing_sample(i,0.2000000,false,static_cast<std::int64_t>(i));expect(geometry.resolves_yes_if_complete(),"equality resolves Yes");geometry.put_closing_sample(0,0.1999990,true,0);expect(near(geometry.closing_raw(),(59*0.2+0.199999)/60,1e-12),"official sample replaces provisional");expect(geometry.present_count()==60,"replacement does not double count");}
void fee_test(){expect(near(doge::kalshi_fee(1.0,0.5),0.0175),"fee formula at fifty cents");expect(near(doge::kalshi_fee(0.01,0.5),0.0002),"fee rounds up to centicent");}
void parser_test(){
    auto read_fixture=[](const char*name){std::ifstream file(std::string(DOGE_FIXTURE_DIR)+"/"+name);std::stringstream buffer;buffer<<file.rdbuf();return buffer.str();};
    auto parsed=doge::SourceAdapters::parse(doge::SourceId::Coinbase,read_fixture("coinbase_snapshot.json"),100);
    expect(parsed.error.empty(),"Coinbase fixture is valid JSON");
    expect(parsed.snapshot,"Coinbase snapshot recognized");
    expect(parsed.events.size()==3,"Coinbase reset and levels parsed");
    auto k=doge::SourceAdapters::parse(doge::SourceId::Kalshi,read_fixture("kalshi_snapshot.json"),200);
    expect(k.error.empty(),"Kalshi fixture is valid JSON");
    expect(k.events.size()==5,"Kalshi reset and bid-side levels parsed");
}
void sell_first_test(){doge::MockOrderTransport transport;doge::SellFirstExecutionOwner owner(transport,"KXDOGE15M-TEST");doge::Target yes{doge::ContractSide::Yes,2.0,doge::TimeInForce::ImmediateOrCancel,0.02,0.45,0.55,"test"};auto first=owner.apply_target(yes,[&]{return yes;});expect(first.accepted&&owner.position().side==doge::ContractSide::Yes,"acquire Yes");doge::Target no{doge::ContractSide::No,2.0,doge::TimeInForce::ImmediateOrCancel,0.03,0.44,0.44,"turn"};auto second=owner.apply_target(no,[&]{return no;});expect(second.accepted&&owner.position().side==doge::ContractSide::No,"rotate to No");expect(transport.requests.size()==3,"rotation emits acquire, reduce, acquire");expect(transport.requests[1].reduce_only&&transport.requests[1].order_side==doge::ContractSide::No,"old Yes reduced by opposite-side reduce-only buy");expect(!transport.requests[2].reduce_only&&transport.requests[2].order_side==doge::ContractSide::No,"new No acquired only after reduction");}
}
int main(){fixed_point_test();ring_test();book_test();settlement_test();fee_test();parser_test();sell_first_test();if(failures){std::cerr<<failures<<" test(s) failed\n";return EXIT_FAILURE;}std::cout<<"all tests passed\n";return EXIT_SUCCESS;}
