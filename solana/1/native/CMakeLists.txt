cmake_minimum_required(VERSION 3.24)
project(solana_oracle_engine VERSION 0.3.1 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ORACLE_ENABLE_SANITIZERS "Enable ASan and UBSan" OFF)
option(ORACLE_WARNINGS_AS_ERRORS "Treat native warnings as errors" OFF)

if(ORACLE_ENABLE_SANITIZERS AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

find_package(OpenSSL REQUIRED)
find_library(ORACLE_CURL_LIBRARY NAMES curl PATHS /usr/lib/x86_64-linux-gnu /usr/lib64 /usr/lib NO_DEFAULT_PATH)
if(NOT ORACLE_CURL_LIBRARY)
  find_package(CURL REQUIRED)
  set(ORACLE_CURL_LIBRARY CURL::libcurl)
endif()
find_package(Threads REQUIRED)

set(ORACLE_WARNING_FLAGS -Wall -Wextra -Wpedantic)
if(ORACLE_WARNINGS_AS_ERRORS)
  list(APPEND ORACLE_WARNING_FLAGS -Werror)
endif()

add_library(oracle_strategy STATIC src/strategy/corrected_transfer.cpp)
target_include_directories(oracle_strategy PUBLIC include)
target_link_libraries(oracle_strategy PUBLIC OpenSSL::Crypto)
target_compile_options(oracle_strategy PRIVATE ${ORACLE_WARNING_FLAGS} -Wconversion)

function(add_oracle name source)
  add_executable(${name} ${source})
  target_include_directories(${name} PRIVATE include)
  target_compile_options(${name} PRIVATE ${ORACLE_WARNING_FLAGS})
endfunction()

add_oracle(oracle_runner src/runner.cpp)
target_link_libraries(oracle_runner PRIVATE oracle_strategy OpenSSL::Crypto)

add_oracle(oracle_teacher src/teacher.cpp)
target_link_libraries(oracle_teacher PRIVATE OpenSSL::Crypto)

add_oracle(oracle_wal_verify src/wal_verify.cpp)
target_link_libraries(oracle_wal_verify PRIVATE OpenSSL::Crypto)

add_oracle(oracle_normalize src/normalizer.cpp)
target_link_libraries(oracle_normalize PRIVATE OpenSSL::Crypto Threads::Threads)

add_oracle(oracle_http_poll src/http_poll.cpp)
target_link_libraries(oracle_http_poll PRIVATE ${ORACLE_CURL_LIBRARY} OpenSSL::Crypto Threads::Threads)

add_oracle(oracle_sse_collector src/sse_collector.cpp)
target_link_libraries(oracle_sse_collector PRIVATE ${ORACLE_CURL_LIBRARY} OpenSSL::Crypto)

add_oracle(oracle_udp_collector src/udp_collector.cpp)
target_link_libraries(oracle_udp_collector PRIVATE OpenSSL::Crypto)

add_oracle(oracle_ws_collector src/ws_collector.cpp)
target_link_libraries(oracle_ws_collector PRIVATE OpenSSL::SSL OpenSSL::Crypto Threads::Threads)

add_oracle(oracle_kalshi_sign src/kalshi_sign.cpp)
target_link_libraries(oracle_kalshi_sign PRIVATE OpenSSL::Crypto)

add_oracle(oracle_source_probe src/source_probe.cpp)
target_link_libraries(oracle_source_probe PRIVATE ${ORACLE_CURL_LIBRARY})

add_oracle(oracle_order_bridge src/order_bridge.cpp)
target_link_libraries(oracle_order_bridge PRIVATE OpenSSL::Crypto ${ORACLE_CURL_LIBRARY})

add_oracle(oracle_stream_tee src/stream_tee.cpp)
target_link_libraries(oracle_stream_tee PRIVATE OpenSSL::Crypto Threads::Threads)

add_oracle(oracle_stream_mux src/stream_mux.cpp)
target_link_libraries(oracle_stream_mux PRIVATE OpenSSL::Crypto Threads::Threads)

add_oracle(oracle_order_ledger src/order_ledger.cpp)
target_link_libraries(oracle_order_ledger PRIVATE OpenSSL::Crypto)

enable_testing()

add_oracle(test_event tests/test_event.cpp)
target_link_libraries(test_event PRIVATE OpenSSL::Crypto)
add_test(NAME event COMMAND test_event)

add_oracle(test_wal tests/test_wal.cpp)
target_link_libraries(test_wal PRIVATE OpenSSL::Crypto)
add_test(NAME wal COMMAND test_wal)

add_oracle(test_engine tests/test_engine.cpp)
target_link_libraries(test_engine PRIVATE OpenSSL::Crypto)
add_test(NAME engine COMMAND test_engine)

add_oracle(test_strategy tests/test_strategy.cpp)
target_link_libraries(test_strategy PRIVATE oracle_strategy OpenSSL::Crypto)
add_test(NAME strategy COMMAND test_strategy)

add_oracle(test_execution tests/test_execution.cpp)
target_link_libraries(test_execution PRIVATE OpenSSL::Crypto)
add_test(NAME execution COMMAND test_execution)

add_oracle(test_lifecycle tests/test_lifecycle.cpp)
target_link_libraries(test_lifecycle PRIVATE OpenSSL::Crypto)
add_test(NAME lifecycle COMMAND test_lifecycle)

add_oracle(test_odds tests/test_odds.cpp)
target_link_libraries(test_odds PRIVATE OpenSSL::Crypto)
target_compile_options(test_odds PRIVATE -O0)
add_test(NAME odds COMMAND test_odds)

foreach(test_target test_event test_wal test_engine test_strategy test_execution test_lifecycle test_odds)
  target_compile_options(${test_target} PRIVATE -UNDEBUG)
endforeach()

install(TARGETS
  oracle_runner
  oracle_teacher
  oracle_wal_verify
  oracle_normalize
  oracle_http_poll
  oracle_sse_collector
  oracle_udp_collector
  oracle_ws_collector
  oracle_kalshi_sign
  oracle_source_probe
  oracle_order_bridge
  oracle_stream_tee
  oracle_stream_mux
  oracle_order_ledger
  RUNTIME DESTINATION bin
)
