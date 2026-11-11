#ifndef KEY_VALUE_STORE_H
#define KEY_VALUE_STORE_H

#include <chrono>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <unordered_map>
#include <vector>

struct KeyValueSnapshotEntry {
    std::string key;
    std::string value;
    std::optional<std::int64_t> expires_at_ms;
};

struct KeyValueStoreStats {
    std::size_t total_keys = 0;
    std::uint64_t memory_usage_estimate_bytes = 0;
};

class KeyValueStore {
public:
    void set(const std::string& key, const std::string& value,
             std::optional<std::chrono::milliseconds> ttl = std::nullopt);
    void set_many(
        const std::vector<std::pair<std::string, std::string>>& entries);
    void set_with_expiry(
        const std::string& key, const std::string& value,
        std::optional<std::chrono::system_clock::time_point> expires_at);
    std::optional<std::string> get(const std::string& key);
    std::vector<std::optional<std::string>> get_many(
        const std::vector<std::string>& keys);
    std::optional<KeyValueSnapshotEntry> get_entry(const std::string& key);
    bool del(const std::string& key);
    bool exists(const std::string& key);
    std::int64_t ttl_seconds(const std::string& key);
    std::vector<std::string> expired_keys();
    KeyValueStoreStats statistics() const;
    std::uint64_t expired_key_count() const;
    bool remove_if_expired(const std::string& key);
    bool expire_at(const std::string& key,
                   std::chrono::system_clock::time_point expires_at);
    std::vector<KeyValueSnapshotEntry> snapshot();
    void replace(const std::vector<KeyValueSnapshotEntry>& entries);
    void clear();

private:
    using Clock = std::chrono::steady_clock;

    struct Entry {
        std::string value;
        std::optional<Clock::time_point> expires_at;
    };

    bool expire_if_needed(
        std::unordered_map<std::string, Entry>::iterator entry);

    std::unordered_map<std::string, Entry> values;
    mutable std::mutex mutex;
    std::atomic<std::uint64_t> expired_key_count_{0};
};

#endif
