#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <csignal>
#include <iostream>
#include <mutex>
#include <queue>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "kv_store.hpp"

namespace {
std::atomic<bool> g_running{true};
void handle_signal(int) { g_running = false; }
} // namespace

class ThreadPool {
public:
    explicit ThreadPool(size_t workers) {
        for (size_t i = 0; i < workers; ++i) {
            threads_.emplace_back([this]() {
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lock(mu_);
                        cv_.wait(lock, [this]() { return stop_ || !tasks_.empty(); });
                        if (stop_ && tasks_.empty()) return;
                        task = std::move(tasks_.front());
                        tasks_.pop();
                    }
                    task();
                }
            });
        }
    }

    ~ThreadPool() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& t : threads_) {
            if (t.joinable()) t.join();
        }
    }

    void enqueue(std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            tasks_.push(std::move(task));
        }
        cv_.notify_one();
    }

private:
    std::vector<std::thread> threads_;
    std::queue<std::function<void()>> tasks_;
    std::mutex mu_;
    std::condition_variable cv_;
    bool stop_{false};
};

void handle_client(int client_fd, flashkv::FlashKV& store) {
    char buffer[4096];
    std::string pending;

    while (g_running) {
        ssize_t n = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
        if (n <= 0) break;
        pending.append(buffer, static_cast<size_t>(n));

        size_t pos;
        while ((pos = pending.find('\n')) != std::string::npos) {
            std::string line = pending.substr(0, pos);
            pending.erase(0, pos + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            if (line.empty()) continue;

            std::istringstream iss(line);
            std::string cmd;
            iss >> cmd;
            std::string reply;

            if (cmd == "SET" || cmd == "PUT") {
                std::string key, val;
                int64_t ttl = 0;
                if (iss >> key >> val) {
                    iss >> ttl;
                    store.put(key, val, ttl);
                    reply = "+OK\r\n";
                } else {
                    reply = "-ERR usage: SET <key> <value> [ttl_ms]\r\n";
                }
            } else if (cmd == "GET") {
                std::string key;
                if (iss >> key) {
                    auto v = store.get(key);
                    reply = v ? ("$" + *v + "\r\n") : "$-1\r\n";
                } else {
                    reply = "-ERR usage: GET <key>\r\n";
                }
            } else if (cmd == "DEL") {
                std::string key;
                if (iss >> key) {
                    reply = store.del(key) ? ":1\r\n" : ":0\r\n";
                } else {
                    reply = "-ERR usage: DEL <key>\r\n";
                }
            } else if (cmd == "STATS") {
                auto st = store.stats();
                std::ostringstream oss;
                oss << "+KEYS=" << st.total_keys
                    << " HITS=" << st.hits
                    << " MISSES=" << st.misses
                    << " EVICTIONS=" << st.evictions
                    << " WAL_REPLAYED=" << st.wal_replayed_records << "\r\n";
                reply = oss.str();
            } else if (cmd == "COMPACT") {
                store.compact_wal();
                reply = "+COMPACTED\r\n";
            } else if (cmd == "PING") {
                reply = "+PONG\r\n";
            } else if (cmd == "QUIT") {
                reply = "+BYE\r\n";
                send(client_fd, reply.c_str(), reply.size(), 0);
                close(client_fd);
                return;
            } else {
                reply = "-ERR unknown command\r\n";
            }
            send(client_fd, reply.c_str(), reply.size(), 0);
        }
    }
    close(client_fd);
}

int main(int argc, char* argv[]) {
    int port = (argc > 1) ? std::stoi(argv[1]) : 6380;
    std::string wal_path = (argc > 2) ? argv[2] : "flashkv.wal";

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    flashkv::FlashKV store(100000, 16, wal_path, false);
    auto st = store.stats();
    std::cout << "[FlashKV] Initialized with " << st.num_shards << " shards"
              << " | WAL replayed: " << st.wal_replayed_records << " records\n";

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create socket\n";
        return 1;
    }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (bind(server_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::cerr << "Failed to bind port " << port << "\n";
        close(server_fd);
        return 1;
    }

    listen(server_fd, 128);
    std::cout << "[FlashKV] Listening on TCP port " << port << " (Ctrl+C to stop)\n";

    ThreadPool pool(std::max(4u, std::thread::hardware_concurrency()));
    while (g_running) {
        sockaddr_in client_addr{};
        socklen_t len = sizeof(client_addr);
        int client_fd = accept(server_fd, reinterpret_cast<sockaddr*>(&client_addr), &len);
        if (client_fd < 0) continue;
        pool.enqueue([client_fd, &store]() { handle_client(client_fd, store); });
    }

    store.flush_wal();
    close(server_fd);
    return 0;
}
