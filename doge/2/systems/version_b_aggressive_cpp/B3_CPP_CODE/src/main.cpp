#include "doge/config.hpp"
#include "doge/engine.hpp"
#include <chrono>
#include <iostream>
#include <string>
int main(int argc,char**argv){std::string config_path="config/example.env";long seconds=5;for(int i=1;i<argc;++i){const std::string arg=argv[i];if(arg=="--config"&&i+1<argc)config_path=argv[++i];else if(arg=="--seconds"&&i+1<argc)seconds=std::stol(argv[++i]);else if(arg=="--live"){}else if(arg=="--help"){std::cout<<"doge_extremum_hunter [--config path] [--seconds n]\n";return 0;}}auto config=doge::load_config(config_path);doge::apply_environment(config);doge::Engine engine(std::move(config));return engine.run(std::chrono::seconds(seconds));}
