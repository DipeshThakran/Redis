#ifndef REDIS_DATABASE_H
#define REDIS_DATABASE_H

#include <string>
#include <mutex>
#include <unordered_map>
#include <vector>
#include <deque>
#include <chrono>
#include <atomic>
#include <thread>
#include <condition_variable>
#include <array>
#include <functional>

class RedisDatabase {
public: 
    // Get the singleton instance
    static RedisDatabase& getInstance();

    // Common Comands
    bool flushAll();

    // Key/Value Operations
    void set(const std::string& key, const std::string& value);
    bool get(const std::string& key, std::string& value);
    std::vector<std::string> keys();
    std::string type(const std::string& key);
    bool del(const std::string& key);
    bool expire(const std::string& key, int seconds);
    void purgeExpired();
    bool rename(const std::string& oldKey, const std::string& newKey);

    // List Opreations
    std::deque<std::string> lget(const std::string& key);
    ssize_t llen(const std::string& key);
    void lpush(const std::string& key, const std::string& value);
    void rpush(const std::string& key, const std::string& value);
    bool lpop(const std::string& key, std::string& value);
    bool rpop(const std::string& key, std::string& value);
    int lrem(const std::string& key, int count, const std::string& value);
    bool lindex(const std::string& key, int index, std::string& value);
    bool lset(const std::string& key, int index, const std::string& value);

    // Hash Operations
    bool hset(const std::string& key, const std::string& field, const std::string& value);
    bool hget(const std::string& key, const std::string& field, std::string& value);
    bool hexists(const std::string& key, const std::string& field);
    bool hdel(const std::string& key, const std::string& field);
    std::unordered_map<std::string, std::string> hgetall(const std::string& key);
    std::vector<std::string> hkeys(const std::string& key);
    std::vector<std::string> hvals(const std::string& key);
    ssize_t hlen(const std::string& key);
    bool hmset(const std::string& key, const std::vector<std::pair<std::string, std::string>>& fieldValues);

    // Persistance: Dump / load the database from a file.
    bool dump(const std::string& filename);
    bool load(const std::string& filename);

private:
    RedisDatabase();
    ~RedisDatabase();
    RedisDatabase(const RedisDatabase&) = delete;
    RedisDatabase& operator=(const RedisDatabase&) = delete;

    static constexpr size_t NUM_SHARDS = 32;

    // alignas(64) puts each shard on its own CPU cache line (prevents false sharing)
    struct alignas(64) Shard {
        std::mutex mtx;
        std::unordered_map<std::string, std::string> kv_store;
        std::unordered_map<std::string, std::deque<std::string>> list_store;
        std::unordered_map<std::string, std::unordered_map<std::string, std::string>> hash_store;
        std::unordered_map<std::string, std::chrono::steady_clock::time_point> expiry_map;
    };

    std::array<Shard, NUM_SHARDS> shards;

    // Maps any key to its exact shard in O(1)
    Shard& getShard(const std::string& key) {
        return shards[std::hash<std::string>{}(key) % NUM_SHARDS];
    }

    // Helpers (caller MUST already hold shard.mtx before calling these!)
    bool isExpiredAndDelete(Shard& shard, const std::string& key);
    void purgeExpiredLocked(Shard& shard);

    // Background thread machinery
    std::atomic<bool> stop_cleanup{false};
    std::thread cleanup_thread;
    std::mutex cleanup_mutex;
    std::condition_variable cleanup_cv;
};

#endif