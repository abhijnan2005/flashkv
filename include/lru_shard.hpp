#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "wal.hpp"

namespace flashkv {

inline int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

inline int64_t wall_now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

struct Entry {
    std::string key;
    std::string value;
    int64_t expire_at_ms; // 0 = no TTL (Unix epoch ms for WAL portability)
};

// Single lock-striped LRU partition: O(1) lookup, insertion, deletion, and eviction.
class LRUShard {
public:
    explicit LRUShard(size_t capacity) : capacity_(capacity == 0 ? 1 : capacity) {}

    // Lookup key. Returns value if present and unexpired.
    // Uses unique lock only when promoting LRU position or purging expired key.
    std::optional<std::string> get(const std::string& key, bool update_lru = true) {
        if (!update_lru) {
            std::lock_guard<std::mutex> rlock(mu_);
            auto it = index_.find(key);
            if (it == index_.end()) return std::nullopt;
            if (is_expired(*it->second)) return std::nullopt;
            return it->second->value;
        }

        std::lock_guard<std::mutex> wlock(mu_);
        auto it = index_.find(key);
        if (it == index_.end()) return std::nullopt;

        if (is_expired(*it->second)) {
            lru_list_.erase(it->second);
            index_.erase(it);
            ++expired_count_;
            return std::nullopt;
        }

        // O(1) splice to front of doubly-linked list (most recently used)
        lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
        return it->second->value;
    }

    // Insert or update key; evicts least-recently-used entry if capacity exceeded.
    // Returns true if an eviction occurred.
    bool put(const std::string& key, const std::string& value, int64_t expire_at_ms = 0) {
        std::lock_guard<std::mutex> wlock(mu_);
        auto it = index_.find(key);
        if (it != index_.end()) {
            it->second->value = value;
            it->second->expire_at_ms = expire_at_ms;
            lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
            return false;
        }

        bool evicted = false;
        if (lru_list_.size() >= capacity_) {
            const auto& victim = lru_list_.back();
            index_.erase(victim.key);
            lru_list_.pop_back();
            ++eviction_count_;
            evicted = true;
        }

        lru_list_.push_front(Entry{key, value, expire_at_ms});
        index_[lru_list_.front().key] = lru_list_.begin();
        return evicted;
    }

    bool erase(const std::string& key) {
        std::lock_guard<std::mutex> wlock(mu_);
        auto it = index_.find(key);
        if (it == index_.end()) return false;
        lru_list_.erase(it->second);
        index_.erase(it);
        return true;
    }

    size_t purge_expired() {
        std::lock_guard<std::mutex> wlock(mu_);
        size_t purged = 0;
        int64_t now = wall_now_ms();
        for (auto it = lru_list_.begin(); it != lru_list_.end();) {
            if (it->expire_at_ms > 0 && now >= it->expire_at_ms) {
                index_.erase(it->key);
                it = lru_list_.erase(it);
                ++purged;
                ++expired_count_;
            } else {
                ++it;
            }
        }
        return purged;
    }

    void snapshot(std::vector<WalRecord>& out) const {
        std::lock_guard<std::mutex> rlock(mu_);
        int64_t now = wall_now_ms();
        for (const auto& e : lru_list_) {
            if (e.expire_at_ms == 0 || now < e.expire_at_ms) {
                out.push_back(WalRecord{WalOp::PUT, e.key, e.value, e.expire_at_ms});
            }
        }
    }

    size_t size() const {
        std::lock_guard<std::mutex> rlock(mu_);
        return index_.size();
    }

    uint64_t evictions() const { return eviction_count_.load(std::memory_order_relaxed); }
    uint64_t expired() const { return expired_count_.load(std::memory_order_relaxed); }

private:
    static bool is_expired(const Entry& e) {
        return e.expire_at_ms > 0 && wall_now_ms() >= e.expire_at_ms;
    }

    size_t capacity_;
    mutable std::mutex mu_;
    std::list<Entry> lru_list_;
    std::unordered_map<std::string, std::list<Entry>::iterator> index_;
    std::atomic<uint64_t> eviction_count_{0};
    std::atomic<uint64_t> expired_count_{0};
};

} // namespace flashkv
