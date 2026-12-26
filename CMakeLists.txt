cmake_minimum_required(VERSION 3.14)
project(FlashKV LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -Wall -Wextra -pthread")

include_directories(include)

add_executable(flashkv_server src/server_main.cpp)
add_executable(flashkv_tests tests/test_kv.cpp)
add_executable(flashkv_bench benchmarks/bench_kv.cpp)
