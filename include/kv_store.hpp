#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lru_shard.hpp"
#include "wal.hpp"

namespace flashkv {

struct StoreStats {
    size_t total_keys;
    size_t num_shards;
    uint64_t hits;
    uint64_t misses;
    uint64_t puts;
    uint64_t deletes;
    uint64_t evictions;
    uint64_t expired;
    size_t wal_replayed_records;
};

class FlashKV {
public:
    FlashKV(size_t total_capacity = 100000,
            size_t num_shards = 16,
            const std::string& wal_path = "",
            bool sync_wal = false)
        : num_shards_(num_shards == 0 ? 1 : num_shards),
          wal_(wal_path, sync_wal) {
        size_t per_shard = (total_capacity + num_shards_ - 1) / num_shards_;
        shards_.reserve(num_shards_);
        for (size_t i = 0; i < num_shards_; ++i) {
            shards_.push_back(std::make_unique<LRUShard>(per_shard));
        }

        if (wal_.enabled()) {
            wal_replayed_ = wal_.replay([this](const WalRecord& rec) {
                if (rec.op == WalOp::PUT) {
                    if (rec.expire_at_ms == 0 || wall_now_ms() < rec.expire_at_ms) {
                        shard_for(rec.key).put(rec.key, rec.value, rec.expire_at_ms);
                    }
                } else if (rec.op == WalOp::DEL) {
                    shard_for(rec.key).erase(rec.key);
                }
            });
        }
    }

    // Set key -> value with optional TTL in milliseconds (0 = no expiration)
    void put(const std::string& key, const std::string& value, int64_t ttl_ms = 0) {
        int64_t expire_at = ttl_ms > 0 ? (wall_now_ms() + ttl_ms) : 0;
        wal_.append(WalOp::PUT, key, value, expire_at);
        shard_for(key).put(key, value, expire_at);
        puts_.fetch_add(1, std::memory_order_relaxed);
    }

    // Retrieve value for key. Set strict_lru=false for maximum read-heavy concurrency via shared_lock.
    std::optional<std::string> get(const std::string& key, bool strict_lru = true) {
        auto res = shard_for(key).get(key, strict_lru);
        if (res.has_value()) {
            hits_.fetch_add(1, std::memory_order_relaxed);
        } else {
            misses_.fetch_add(1, std::memory_order_relaxed);
        }
        return res;
    }

    bool del(const std::string& key) {
        wal_.append(WalOp::DEL, key, "", 0);
        bool removed = shard_for(key).erase(key);
        if (removed) {
            deletes_.fetch_add(1, std::memory_order_relaxed);
        }
        return removed;
    }

    size_t sweep_expired() {
        size_t total = 0;
        for (auto& shard : shards_) {
            total += shard->purge_expired();
        }
        return total;
    }

    void compact_wal() {
        if (!wal_.enabled()) return;
        std::vector<WalRecord> snap;
        for (const auto& shard : shards_) {
            shard->snapshot(snap);
        }
        wal_.rewrite(snap);
    }

    void flush_wal() { wal_.flush(); }

    StoreStats stats() const {
        size_t keys = 0;
        uint64_t evicts = 0;
        uint64_t exps = 0;
        for (const auto& s : shards_) {
            keys += s->size();
            evicts += s->evictions();
            exps += s->expired();
        }
        return StoreStats{
            keys,
            num_shards_,
            hits_.load(std::memory_order_relaxed),
            misses_.load(std::memory_order_relaxed),
            puts_.load(std::memory_order_relaxed),
            deletes_.load(std::memory_order_relaxed),
            evicts,
            exps,
            wal_replayed_
        };
    }

private:
    LRUShard& shard_for(const std::string& key) {
        size_t idx = std::hash<std::string>{}(key) % num_shards_;
        return *shards_[idx];
    }

    size_t num_shards_;
    std::vector<std::unique_ptr<LRUShard>> shards_;
    WriteAheadLog wal_;
    size_t wal_replayed_{0};

    std::atomic<uint64_t> hits_{0};
    std::atomic<uint64_t> misses_{0};
    std::atomic<uint64_t> puts_{0};
    std::atomic<uint64_t> deletes_{0};
};

} // namespace flashkv
