#include "../include/RedisDatabase.h"

#include <fstream>
#include <sstream>
#include <algorithm>
#include <iterator>
#include <utility>

// Singleton accessor
RedisDatabase& RedisDatabase::getInstance() {
    static RedisDatabase instance;
    return instance;
}

RedisDatabase::RedisDatabase() {
    cleanup_thread = std::thread([this]() {
        std::unique_lock<std::mutex> lk(cleanup_mutex);
        while (!stop_cleanup) {
            // Sleep for 5s, OR wake up immediately if stop_cleanup becomes true
            cleanup_cv.wait_for(lk, std::chrono::seconds(5), [this]() {
                return stop_cleanup.load();
            });
            if (stop_cleanup) break; // Woken up by destructor -> exit immediately

            // Woken up by 5s timer -> lock each shard and sweep expired keys
            for (auto& shard : shards) {
                std::lock_guard<std::mutex> lock(shard.mtx);
                purgeExpiredLocked(shard);
            }
        }
    });
}

RedisDatabase::~RedisDatabase() {
    {
        std::lock_guard<std::mutex> lk(cleanup_mutex);
        stop_cleanup = true;   // 1. Flip the switch
    }                          // 2. Release cleanup_mutex BEFORE notifying
    cleanup_cv.notify_one();   // 3. Ring the doorbell -> wakes thread instantly
    if (cleanup_thread.joinable()) {
        cleanup_thread.join(); // 4. Wait for thread to exit cleanly
    }
}

// Common Comands
bool RedisDatabase::flushAll() {
    for (auto& shard : shards) {
        std::lock_guard<std::mutex> lock(shard.mtx);
        shard.kv_store.clear();
        shard.list_store.clear();
        shard.hash_store.clear();
        shard.expiry_map.clear();
    }
    return true;
}

// Key/Value Operations
void RedisDatabase::set(const std::string& key, const std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    shard.kv_store[key] = value;
    shard.expiry_map.erase(key);
}

bool RedisDatabase::get(const std::string& key, std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;

    auto it = shard.kv_store.find(key);
    if (it != shard.kv_store.end()) {
        value = it->second;
        return true;
    }
    return false;
}

std::vector<std::string> RedisDatabase::keys() {
    std::vector<std::string> result;
    for (auto& shard : shards) {
        std::lock_guard<std::mutex> lock(shard.mtx);
        purgeExpiredLocked(shard);
        for (const auto& pair : shard.kv_store) {
            result.push_back(pair.first);
        }
        for (const auto& pair : shard.list_store) {
            result.push_back(pair.first);
        }
        for (const auto& pair : shard.hash_store) {
            result.push_back(pair.first);
        }
    }
    return result;
}

std::string RedisDatabase::type(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return "none";
    if (shard.kv_store.find(key) != shard.kv_store.end())
        return "string";
    if (shard.list_store.find(key) != shard.list_store.end())
        return "list";
    if (shard.hash_store.find(key) != shard.hash_store.end())
        return "hash";
    return "none";
}

bool RedisDatabase::del(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    bool erased = false;
    erased |= shard.kv_store.erase(key) > 0;
    erased |= shard.list_store.erase(key) > 0;
    erased |= shard.hash_store.erase(key) > 0;
    if (erased) shard.expiry_map.erase(key);
    return erased;
}

bool RedisDatabase::expire(const std::string& key, int seconds) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    bool exists = (shard.kv_store.find(key) != shard.kv_store.end()) ||
                  (shard.list_store.find(key) != shard.list_store.end()) ||
                  (shard.hash_store.find(key) != shard.hash_store.end());
    if (!exists)
        return false;

    shard.expiry_map[key] = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
    return true;
}

// O(1) Lazy Check: Only checks the ONE key being accessed
bool RedisDatabase::isExpiredAndDelete(Shard& shard, const std::string& key) {
    auto it = shard.expiry_map.find(key);
    if (it == shard.expiry_map.end()) return false;

    if (std::chrono::steady_clock::now() >= it->second) {
        shard.kv_store.erase(key);
        shard.list_store.erase(key);
        shard.hash_store.erase(key);
        shard.expiry_map.erase(it);
        return true;
    }
    return false;
}

// O(N) Full Sweep: Only called by background thread (every 5s) and keys()
void RedisDatabase::purgeExpiredLocked(Shard& shard) {
    auto now = std::chrono::steady_clock::now();
    for (auto it = shard.expiry_map.begin(); it != shard.expiry_map.end(); ) {
        if (now >= it->second) {
            shard.kv_store.erase(it->first);
            shard.list_store.erase(it->first);
            shard.hash_store.erase(it->first);
            it = shard.expiry_map.erase(it);
        } else {
            ++it;
        }
    }
}

void RedisDatabase::purgeExpired() {
    for (auto& shard : shards) {
        std::lock_guard<std::mutex> lock(shard.mtx);
        purgeExpiredLocked(shard);
    }
}

bool RedisDatabase::rename(const std::string& oldKey, const std::string& newKey) {
    if (oldKey == newKey) {
        Shard& shard = getShard(oldKey);
        std::lock_guard<std::mutex> lock(shard.mtx);
        if (isExpiredAndDelete(shard, oldKey)) return false;
        return (shard.kv_store.find(oldKey) != shard.kv_store.end()) ||
               (shard.list_store.find(oldKey) != shard.list_store.end()) ||
               (shard.hash_store.find(oldKey) != shard.hash_store.end());
    }

    Shard& s1 = getShard(oldKey);
    Shard& s2 = getShard(newKey);

    auto moveKey = [&](Shard& src, Shard& dst) -> bool {
        isExpiredAndDelete(src, oldKey);
        isExpiredAndDelete(dst, newKey);
        bool found = false;

        auto itKv = src.kv_store.find(oldKey);
        if (itKv != src.kv_store.end()) {
            dst.kv_store[newKey] = std::move(itKv->second);
            src.kv_store.erase(itKv);
            found = true;
        }

        auto itList = src.list_store.find(oldKey);
        if (itList != src.list_store.end()) {
            dst.list_store[newKey] = std::move(itList->second);
            src.list_store.erase(itList);
            found = true;
        }

        auto itHash = src.hash_store.find(oldKey);
        if (itHash != src.hash_store.end()) {
            dst.hash_store[newKey] = std::move(itHash->second);
            src.hash_store.erase(itHash);
            found = true;
        }

        auto itExpire = src.expiry_map.find(oldKey);
        if (itExpire != src.expiry_map.end()) {
            dst.expiry_map[newKey] = itExpire->second;
            src.expiry_map.erase(itExpire);
        } else if (found) {
            dst.expiry_map.erase(newKey);
        }

        return found;
    };

    // If both keys land in the same shard, only lock once; otherwise lock both safely
    if (&s1 == &s2) {
        std::lock_guard<std::mutex> lock(s1.mtx);
        return moveKey(s1, s1);
    } else {
        std::scoped_lock lock(s1.mtx, s2.mtx); // Deadlock-free!
        return moveKey(s1, s2);
    }
}

// List Opreations
std::deque<std::string> RedisDatabase::lget(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return {};
    auto it = shard.list_store.find(key);
    if (it != shard.list_store.end()) {
        return it->second;
    }
    return {};
}

ssize_t RedisDatabase::llen(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return 0;
    auto it = shard.list_store.find(key);
    if (it != shard.list_store.end())
        return it->second.size();
    return 0;
}

void RedisDatabase::lpush(const std::string& key, const std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    isExpiredAndDelete(shard, key);
    shard.list_store[key].push_front(value);
}

void RedisDatabase::rpush(const std::string& key, const std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    isExpiredAndDelete(shard, key);
    shard.list_store[key].push_back(value);
}

bool RedisDatabase::lpop(const std::string& key, std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.list_store.find(key);
    if (it != shard.list_store.end() && !it->second.empty()) {
        value = it->second.front();
        it->second.pop_front();
        return true;
    }
    return false;
}

bool RedisDatabase::rpop(const std::string& key, std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.list_store.find(key);
    if (it != shard.list_store.end() && !it->second.empty()) {
        value = it->second.back();
        it->second.pop_back();
        return true;
    }
    return false;
}

int RedisDatabase::lrem(const std::string& key, int count, const std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return 0;
    int removed = 0;
    auto it = shard.list_store.find(key);
    if (it == shard.list_store.end())
        return 0;

    auto& lst = it->second;

    if (count == 0) {
        // Remove all occurances
        auto new_end = std::remove(lst.begin(), lst.end(), value);
        removed = std::distance(new_end, lst.end());
        lst.erase(new_end, lst.end());
    } else if (count > 0) {
        // Remove from head to tail
        for (auto iter = lst.begin(); iter != lst.end() && removed < count; ) {
            if (*iter == value) {
                iter = lst.erase(iter);
                ++removed;
            } else {
                ++iter;
            }
        }
    } else {
        // Remove from tail to head (count is negative)
        for (auto riter = lst.rbegin(); riter != lst.rend() && removed < (-count); ) {
            if (*riter == value) {
                auto fwdIter = riter.base();
                --fwdIter;
                fwdIter = lst.erase(fwdIter);
                ++removed;
                riter = std::reverse_iterator<std::deque<std::string>::iterator>(fwdIter);
            } else {
                ++riter;
            }
        }
    }
    return removed;
}

bool RedisDatabase::lindex(const std::string& key, int index, std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.list_store.find(key);
    if (it == shard.list_store.end())
        return false;

    const auto& lst = it->second;
    if (index < 0)
        index = lst.size() + index;
    if (index < 0 || index >= static_cast<int>(lst.size()))
        return false;

    value = lst[index];
    return true;
}

bool RedisDatabase::lset(const std::string& key, int index, const std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.list_store.find(key);
    if (it == shard.list_store.end())
        return false;

    auto& lst = it->second;
    if (index < 0)
        index = lst.size() + index;
    if (index < 0 || index >= static_cast<int>(lst.size()))
        return false;

    lst[index] = value;
    return true;
}

// Hash Operations
bool RedisDatabase::hset(const std::string& key, const std::string& field, const std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    isExpiredAndDelete(shard, key);
    shard.hash_store[key][field] = value;
    return true;
}

bool RedisDatabase::hget(const std::string& key, const std::string& field, std::string& value) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.hash_store.find(key);
    if (it != shard.hash_store.end()) {
        auto f = it->second.find(field);
        if (f != it->second.end()) {
            value = f->second;
            return true;
        }
    }
    return false;
}

bool RedisDatabase::hexists(const std::string& key, const std::string& field) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.hash_store.find(key);
    if (it != shard.hash_store.end())
        return it->second.find(field) != it->second.end();
    return false;
}

bool RedisDatabase::hdel(const std::string& key, const std::string& field) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return false;
    auto it = shard.hash_store.find(key);
    if (it != shard.hash_store.end())
        return it->second.erase(field) > 0;
    return false;
}

std::unordered_map<std::string, std::string> RedisDatabase::hgetall(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return {};
    if (shard.hash_store.find(key) != shard.hash_store.end())
        return shard.hash_store[key];
    return {};
}

std::vector<std::string> RedisDatabase::hkeys(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return {};
    std::vector<std::string> fields;
    auto it = shard.hash_store.find(key);
    if (it != shard.hash_store.end()) {
        for (const auto& pair : it->second)
            fields.push_back(pair.first);
    }
    return fields;
}

std::vector<std::string> RedisDatabase::hvals(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return {};
    std::vector<std::string> values;
    auto it = shard.hash_store.find(key);
    if (it != shard.hash_store.end()) {
        for (const auto& pair : it->second)
            values.push_back(pair.second);
    }
    return values;
}

ssize_t RedisDatabase::hlen(const std::string& key) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    if (isExpiredAndDelete(shard, key)) return 0;
    auto it = shard.hash_store.find(key);
    return (it != shard.hash_store.end()) ? it->second.size() : 0;
}

bool RedisDatabase::hmset(const std::string& key, const std::vector<std::pair<std::string, std::string>>& fieldValues) {
    Shard& shard = getShard(key);
    std::lock_guard<std::mutex> lock(shard.mtx);
    isExpiredAndDelete(shard, key);
    for (const auto& pair : fieldValues) {
        shard.hash_store[key][pair.first] = pair.second;
    }
    return true;
}

/*
Very simple text based persistance: each line encodes a record

Memory -> File - dump()
File -> Memory - load()

K = Key Value
L = List
H= Hash
*/
bool RedisDatabase::dump(const std::string& filename) {
    std::ofstream ofs(filename, std::ios::binary);
    if (!ofs) return false;

    for (auto& shard : shards) {
        std::lock_guard<std::mutex> lock(shard.mtx);
        for (const auto& kv : shard.kv_store) {
            ofs << "K " << kv.first << " " << kv.second << "\n";
        }
        for (const auto& kv : shard.list_store) {
            ofs << "L " << kv.first;
            for (const auto& item : kv.second)
                ofs << " " << item;
            ofs << "\n";
        }
        for (const auto& kv : shard.hash_store) {
            ofs << "H " << kv.first;
            for (const auto& field_val : kv.second)
                ofs << " " << field_val.first << ":" << field_val.second;
            ofs << "\n";
        }
    }
    return true;
}

/*
Key-Value (K)
kv_store["name"] = "Alice";
kv_store["city"] = "Berlin";

List (L)
list_store["fruits"] = {"apple", "banana", "orange"};
list_store["colors"] = {"red", "green", "blue"};

Hash (H)
hash_store["user:100"] = {
    {"name", "Bob"},
    {"age", "30"},
    {"email", "bob@example.com"}
};

hash_store["user:200"] = {
    {"name", "Eve"},
    {"age", "25"},
    {"email", "eve@example.com"}
};
*/
bool RedisDatabase::load(const std::string& filename) {
    std::ifstream ifs(filename, std::ios::binary);
    if (!ifs) return false;

    flushAll();

    std::string line;
    while (std::getline(ifs, line)) {
        std::istringstream iss(line);
        char type = 0;
        iss >> type;
        if (type == 'K') {
            std::string key, value;
            iss >> key >> value;
            Shard& shard = getShard(key);
            std::lock_guard<std::mutex> lock(shard.mtx);
            shard.kv_store[key] = value;
        } else if (type == 'L') {
            std::string key;
            iss >> key;
            std::string item;
            std::deque<std::string> list;
            while (iss >> item)
                list.push_back(item);
            Shard& shard = getShard(key);
            std::lock_guard<std::mutex> lock(shard.mtx);
            shard.list_store[key] = std::move(list);
        } else if (type == 'H') {
            std::string key;
            iss >> key;
            std::unordered_map<std::string, std::string> hash;
            std::string pair;
            while (iss >> pair) {
                auto pos = pair.find(':');
                if (pos != std::string::npos) {
                    std::string field = pair.substr(0, pos);
                    std::string value = pair.substr(pos + 1);
                    hash[field] = value;
                }
            }
            Shard& shard = getShard(key);
            std::lock_guard<std::mutex> lock(shard.mtx);
            shard.hash_store[key] = std::move(hash);
        }
    }
    return true;
}
