#include <curl/curl.h>
#include <iostream>
#include <string>
static size_t sink(char*,size_t s,size_t n,void*){return s*n;}
int main(int argc,char**argv){if(argc<2){std::cerr<<"usage: oracle_source_probe URL [METHOD]\n";return 2;}curl_global_init(CURL_GLOBAL_DEFAULT);CURL*h=curl_easy_init();curl_easy_setopt(h,CURLOPT_URL,argv[1]);curl_easy_setopt(h,CURLOPT_WRITEFUNCTION,sink);curl_easy_setopt(h,CURLOPT_FOLLOWLOCATION,1L);curl_easy_setopt(h,CURLOPT_TIMEOUT_MS,7000L);curl_easy_setopt(h,CURLOPT_USERAGENT,"solana-oracle-engine/1.0");if(argc>2&&std::string(argv[2])=="HEAD")curl_easy_setopt(h,CURLOPT_NOBODY,1L);auto rc=curl_easy_perform(h);long status=0;double total=0;curl_easy_getinfo(h,CURLINFO_RESPONSE_CODE,&status);curl_easy_getinfo(h,CURLINFO_TOTAL_TIME,&total);std::cout<<"curl_code="<<rc<<" http_status="<<status<<" total_seconds="<<total<<'\n';curl_easy_cleanup(h);curl_global_cleanup();return rc==CURLE_OK?0:1;}
