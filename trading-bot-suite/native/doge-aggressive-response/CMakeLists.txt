cmake_minimum_required(VERSION 3.25)
project(doge_aggressive_response_sidecar LANGUAGES CXX)

add_executable(doge-aggressive-response src/main.cpp)
target_compile_features(doge-aggressive-response PRIVATE cxx_std_20)
target_compile_options(doge-aggressive-response PRIVATE -Wall -Wextra -Wpedantic -Werror)

# response_surface.cpp is the byte-preserved historical C++ response surface.
# It is hash evidence and intentionally not linked: the production sidecar is
# the strict request/reply boundary in main.cpp and owns no network or orders.
