#include <cassert>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <thread>
#include <vector>

#include "kv_store.hpp"

using namespace flashkv;

void test_basic_crud() {
    FlashKV kv(100, 4);
    kv.put("alpha", "100");
    kv.put("beta", "200");
    assert(kv.get("alpha").value() == "100");
    assert(kv.get("beta").value() == "200");
    assert(!kv.get("gamma").has_value());

    kv.put("alpha", "101");
    assert(kv.get("alpha").value() == "101");

    assert(kv.del("beta") == true);
    assert(kv.del("beta") == false);
    assert(!kv.get("beta").has_value());
    std::cout << "[PASS] test_basic_crud\n";
}

void test_lru_eviction() {
    // Single shard of capacity 3 for deterministic LRU order verification
    FlashKV kv(3, 1);
    kv.put("k1", "v1");
    kv.put("k2", "v2");
    kv.put("k3", "v3");

    // Promote k1 to most-recently-used; k2 becomes LRU victim
    assert(kv.get("k1").value() == "v1");

    kv.put("k4", "v4");
    assert(!kv.get("k2").has_value());
    assert(kv.get("k1").value() == "v1");
    assert(kv.get("k3").value() == "v3");
    assert(kv.get("k4").value() == "v4");
    assert(kv.stats().evictions == 1);
    std::cout << "[PASS] test_lru_eviction\n";
}

void test_ttl_expiration() {
    FlashKV kv(100, 4);
    kv.put("session_1", "active", 60); // 60 ms TTL
    assert(kv.get("session_1").value() == "active");

    std::this_thread::sleep_for(std::chrono::milliseconds(90));
    assert(!kv.get("session_1").has_value());
    std::cout << "[PASS] test_ttl_expiration\n";
}

void test_wal_recovery_and_corruption() {
    const std::string wal_file = "test_recovery.wal";
    std::remove(wal_file.c_str());

    {
        FlashKV kv(100, 4, wal_file, true);
        kv.put("user:1", "alice");
        kv.put("user:2", "bob");
        kv.put("user:3", "charlie");
        kv.del("user:2");
    }

    // Append simulated partial crash bytes to verify CRC32 guards against tail corruption
    {
        std::ofstream corrupt(wal_file, std::ios::binary | std::ios::app);
        const char garbage[] = "\xDE\xAD\xBE\xEF\x01\x05\x00\x00\x00";
        corrupt.write(garbage, sizeof(garbage));
    }

    {
        FlashKV recovered(100, 4, wal_file, false);
        assert(recovered.get("user:1").value() == "alice");
        assert(!recovered.get("user:2").has_value());
        assert(recovered.get("user:3").value() == "charlie");
        assert(recovered.stats().wal_replayed_records == 4);

        recovered.compact_wal();
    }

    {
        FlashKV post_compact(100, 4, wal_file, false);
        assert(post_compact.get("user:1").value() == "alice");
        assert(post_compact.get("user:3").value() == "charlie");
        assert(post_compact.stats().wal_replayed_records == 2);
    }

    std::remove(wal_file.c_str());
    std::cout << "[PASS] test_wal_recovery_and_corruption\n";
}

void test_multithreaded_safety() {
    FlashKV kv(50000, 16);
    const int num_threads = 8;
    const int ops_per_thread = 10000;

    std::vector<std::thread> workers;
    for (int t = 0; t < num_threads; ++t) {
        workers.emplace_back([&kv, t, ops_per_thread]() {
            for (int i = 0; i < ops_per_thread; ++i) {
                std::string k = "t" + std::to_string(t) + "_k" + std::to_string(i % 1000);
                kv.put(k, "val_" + std::to_string(i));
                auto v = kv.get(k);
                assert(v.has_value());
            }
        });
    }
    for (auto& w : workers) w.join();
    assert(kv.stats().puts == static_cast<uint64_t>(num_threads * ops_per_thread));
    std::cout << "[PASS] test_multithreaded_safety\n";
}

int main() {
    test_basic_crud();
    test_lru_eviction();
    test_ttl_expiration();
    test_wal_recovery_and_corruption();
    test_multithreaded_safety();
    std::cout << "All FlashKV unit tests passed successfully!\n";
    return 0;
}
