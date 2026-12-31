#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
static std::string b64(const unsigned char*d,size_t n){std::string o(4*((n+2)/3),'\0');auto m=EVP_EncodeBlock(reinterpret_cast<unsigned char*>(o.data()),d,static_cast<int>(n));o.resize(static_cast<size_t>(m));return o;}
int main(int argc,char**argv){if(argc!=5){std::cerr<<"usage: oracle_kalshi_sign PRIVATE_KEY_PEM TIMESTAMP_MS METHOD PATH\n";return 2;}FILE*f=fopen(argv[1],"rb");if(!f){perror("fopen");return 1;}EVP_PKEY*raw=PEM_read_PrivateKey(f,nullptr,nullptr,nullptr);fclose(f);if(!raw){std::cerr<<"cannot read key\n";return 1;}std::unique_ptr<EVP_PKEY,decltype(&EVP_PKEY_free)>key(raw,EVP_PKEY_free);std::string path=argv[4];if(auto q=path.find('?');q!=std::string::npos)path.resize(q);const std::string msg=std::string(argv[2])+argv[3]+path;EVP_MD_CTX*ctx=EVP_MD_CTX_new();EVP_PKEY_CTX*pctx=nullptr;if(EVP_DigestSignInit(ctx,&pctx,EVP_sha256(),nullptr,key.get())!=1)return 1;if(EVP_PKEY_CTX_set_rsa_padding(pctx,RSA_PKCS1_PSS_PADDING)!=1)return 1;if(EVP_PKEY_CTX_set_rsa_pss_saltlen(pctx,RSA_PSS_SALTLEN_DIGEST)!=1)return 1;if(EVP_DigestSignUpdate(ctx,msg.data(),msg.size())!=1)return 1;size_t n=0;if(EVP_DigestSignFinal(ctx,nullptr,&n)!=1)return 1;std::vector<unsigned char>sig(n);if(EVP_DigestSignFinal(ctx,sig.data(),&n)!=1)return 1;EVP_MD_CTX_free(ctx);sig.resize(n);std::cout<<b64(sig.data(),sig.size())<<'\n';return 0;}
