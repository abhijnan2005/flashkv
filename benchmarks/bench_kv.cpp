#include <algorithm>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "kv_store.hpp"

using namespace flashkv;
using Clock = std::chrono::high_resolution_clock;

struct BenchResult {
    size_t threads;
    size_t shards;
    size_t total_ops;
    double throughput_ops_sec;
    double p50_us;
    double p99_us;
};

BenchResult run_benchmark(size_t num_threads, size_t num_shards, size_t ops_per_thread) {
    const size_t keyspace = 20000;
    FlashKV kv(50000, num_shards);

    for (size_t i = 0; i < keyspace; ++i) {
        kv.put("key_" + std::to_string(i), "payload_value_" + std::to_string(i));
    }

    std::vector<std::string> keys(keyspace);
    for (size_t i = 0; i < keyspace; ++i) {
        keys[i] = "key_" + std::to_string(i);
    }

    std::vector<std::vector<double>> thread_latencies(num_threads);
    auto wall_start = Clock::now();

    std::vector<std::thread> workers;
    workers.reserve(num_threads);
    for (size_t t = 0; t < num_threads; ++t) {
        workers.emplace_back([&, t]() {
            std::mt19937 rng(static_cast<uint32_t>(42 + t));
            std::uniform_int_distribution<size_t> key_dist(0, keyspace - 1);
            std::uniform_int_distribution<int> op_dist(0, 99);

            auto& lats = thread_latencies[t];
            lats.reserve(ops_per_thread);

            for (size_t i = 0; i < ops_per_thread; ++i) {
                const std::string& k = keys[key_dist(rng)];
                int op = op_dist(rng);

                auto t0 = Clock::now();
                if (op < 80) {
                    auto val = kv.get(k);
                    (void)val;
                } else {
                    kv.put(k, "updated_payload");
                }
                auto t1 = Clock::now();
                lats.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
            }
        });
    }

    for (auto& w : workers) w.join();
    auto wall_end = Clock::now();

    double elapsed_sec = std::chrono::duration<double>(wall_end - wall_start).count();
    size_t total_ops = num_threads * ops_per_thread;

    std::vector<double> all_lats;
    all_lats.reserve(total_ops);
    for (const auto& v : thread_latencies) {
        all_lats.insert(all_lats.end(), v.begin(), v.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    return BenchResult{
        num_threads,
        num_shards,
        total_ops,
        total_ops / elapsed_sec,
        all_lats[all_lats.size() / 2],
        all_lats[static_cast<size_t>(all_lats.size() * 0.99)]
    };
}

int main() {
    std::cout << "=== FlashKV Benchmark (80% GET / 20% PUT, 200,000 ops/run) ===\n";
    std::cout << std::left << std::setw(10) << "Threads"
              << std::setw(10) << "Shards"
              << std::setw(20) << "Throughput"
              << std::setw(12) << "p50 (us)"
              << std::setw(12) << "p99 (us)" << "\n";
    std::cout << std::string(64, '-') << "\n";

    std::vector<std::tuple<size_t, size_t, size_t>> configs = {
        {1, 1, 200000},
        {4, 1, 50000},
        {4, 16, 50000},
        {4, 32, 50000}
    };

    for (const auto& [threads, shards, ops] : configs) {
        auto r = run_benchmark(threads, shards, ops);
        std::cout << std::left << std::setw(10) << r.threads
                  << std::setw(10) << r.shards
                  << std::setw(20) << (std::to_string(static_cast<long long>(r.throughput_ops_sec)) + " ops/s")
                  << std::fixed << std::setprecision(2) << std::setw(12) << r.p50_us
                  << std::setw(12) << r.p99_us << "\n";
    }
    return 0;
}
