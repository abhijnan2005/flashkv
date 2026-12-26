#pragma once

#include <cstdint>
#include <cstring>
#include <fstream>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

namespace flashkv {

enum class WalOp : uint8_t {
    PUT = 1,
    DEL = 2
};

struct WalRecord {
    WalOp op;
    std::string key;
    std::string value;
    int64_t expire_at_ms; // 0 means no expiration
};

// IEEE 802.3 CRC32 checksum for crash-safe WAL integrity verification
inline uint32_t compute_crc32(const uint8_t* data, size_t len) {
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        crc ^= data[i];
        for (int b = 0; b < 8; ++b) {
            uint32_t mask = -(crc & 1u);
            crc = (crc >> 1) ^ (0xEDB88320u & mask);
        }
    }
    return ~crc;
}

class WriteAheadLog {
public:
    explicit WriteAheadLog(const std::string& filepath, bool sync_on_write = false)
        : filepath_(filepath), sync_on_write_(sync_on_write) {
        if (!filepath_.empty()) {
            out_.open(filepath_, std::ios::binary | std::ios::app);
        }
    }

    ~WriteAheadLog() {
        if (out_.is_open()) {
            out_.flush();
            out_.close();
        }
    }

    bool enabled() const { return !filepath_.empty(); }

    void append(WalOp op, const std::string& key, const std::string& value, int64_t expire_at_ms) {
        if (filepath_.empty()) return;
        std::vector<uint8_t> frame = serialize_frame(op, key, value, expire_at_ms);

        std::lock_guard<std::mutex> lock(mu_);
        if (!out_.is_open()) {
            out_.open(filepath_, std::ios::binary | std::ios::app);
        }
        out_.write(reinterpret_cast<const char*>(frame.data()), static_cast<std::streamsize>(frame.size()));
        if (sync_on_write_) {
            out_.flush();
        }
    }

    void flush() {
        if (filepath_.empty()) return;
        std::lock_guard<std::mutex> lock(mu_);
        if (out_.is_open()) {
            out_.flush();
        }
    }

    // Replays all valid records from disk, stopping gracefully on corrupted tail records
    size_t replay(const std::function<void(const WalRecord&)>& callback) {
        if (filepath_.empty()) return 0;
        std::lock_guard<std::mutex> lock(mu_);
        if (out_.is_open()) {
            out_.flush();
        }

        std::ifstream in(filepath_, std::ios::binary);
        if (!in.is_open()) return 0;

        size_t replayed = 0;
        while (true) {
            uint32_t stored_crc = 0;
            if (!in.read(reinterpret_cast<char*>(&stored_crc), sizeof(stored_crc))) break;

            uint8_t header[17]; // 1 (op) + 4 (klen) + 4 (vlen) + 8 (expire_at_ms)
            if (!in.read(reinterpret_cast<char*>(header), sizeof(header))) break;

            WalOp op = static_cast<WalOp>(header[0]);
            uint32_t klen = read_pod<uint32_t>(header + 1);
            uint32_t vlen = read_pod<uint32_t>(header + 5);
            int64_t expire_at_ms = read_pod<int64_t>(header + 9);

            if (klen > (16u << 20) || vlen > (64u << 20)) break;

            std::string key(klen, '\0');
            std::string value(vlen, '\0');
            if (klen > 0 && !in.read(&key[0], static_cast<std::streamsize>(klen))) break;
            if (vlen > 0 && !in.read(&value[0], static_cast<std::streamsize>(vlen))) break;

            std::vector<uint8_t> payload(17 + klen + vlen);
            std::memcpy(payload.data(), header, 17);
            if (klen > 0) std::memcpy(payload.data() + 17, key.data(), klen);
            if (vlen > 0) std::memcpy(payload.data() + 17 + klen, value.data(), vlen);

            uint32_t actual_crc = compute_crc32(payload.data(), payload.size());
            if (actual_crc != stored_crc) {
                break;
            }

            callback(WalRecord{op, std::move(key), std::move(value), expire_at_ms});
            ++replayed;
        }
        return replayed;
    }

    void rewrite(const std::vector<WalRecord>& snapshot) {
        if (filepath_.empty()) return;
        std::lock_guard<std::mutex> lock(mu_);
        if (out_.is_open()) {
            out_.close();
        }
        std::string tmp_path = filepath_ + ".compact.tmp";
        {
            std::ofstream tmp(tmp_path, std::ios::binary | std::ios::trunc);
            for (const auto& rec : snapshot) {
                std::vector<uint8_t> frame = serialize_frame(rec.op, rec.key, rec.value, rec.expire_at_ms);
                tmp.write(reinterpret_cast<const char*>(frame.data()), static_cast<std::streamsize>(frame.size()));
            }
            tmp.flush();
        }
        std::rename(tmp_path.c_str(), filepath_.c_str());
        out_.open(filepath_, std::ios::binary | std::ios::app);
    }

private:
    static std::vector<uint8_t> serialize_frame(WalOp op, const std::string& key,
                                                const std::string& value, int64_t expire_at_ms) {
        uint32_t klen = static_cast<uint32_t>(key.size());
        uint32_t vlen = static_cast<uint32_t>(value.size());
        size_t payload_size = 17 + static_cast<size_t>(klen) + static_cast<size_t>(vlen);

        std::vector<uint8_t> frame(4 + payload_size);
        uint8_t* p = frame.data() + 4;
        p[0] = static_cast<uint8_t>(op);
        std::memcpy(p + 1, &klen, sizeof(klen));
        std::memcpy(p + 5, &vlen, sizeof(vlen));
        std::memcpy(p + 9, &expire_at_ms, sizeof(expire_at_ms));
        if (klen > 0) std::memcpy(p + 17, key.data(), klen);
        if (vlen > 0) std::memcpy(p + 17 + klen, value.data(), vlen);

        uint32_t crc = compute_crc32(p, payload_size);
        std::memcpy(frame.data(), &crc, sizeof(crc));
        return frame;
    }

    template <typename T>
    static T read_pod(const uint8_t* ptr) {
        T val{};
        std::memcpy(&val, ptr, sizeof(T));
        return val;
    }

    std::string filepath_;
    bool sync_on_write_;
    std::ofstream out_;
    std::mutex mu_;
};

} // namespace flashkv
