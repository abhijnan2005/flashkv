CXX = g++
CXXFLAGS = -std=c++17 -O3 -Wall -Wextra -pthread -Iinclude

all: flashkv_server flashkv_tests flashkv_bench

flashkv_server: src/server_main.cpp include/*.hpp
	$(CXX) $(CXXFLAGS) src/server_main.cpp -o flashkv_server

flashkv_tests: tests/test_kv.cpp include/*.hpp
	$(CXX) $(CXXFLAGS) tests/test_kv.cpp -o flashkv_tests

flashkv_bench: benchmarks/bench_kv.cpp include/*.hpp
	$(CXX) $(CXXFLAGS) benchmarks/bench_kv.cpp -o flashkv_bench

test: flashkv_tests
	./flashkv_tests

bench: flashkv_bench
	./flashkv_bench

clean:
	rm -f flashkv_server flashkv_tests flashkv_bench *.wal
