#include "key_value_store.h"

#include <limits>
#include <utility>

void KeyValueStore::set(const std::string& key, const std::string& value,
                        std::optional<std::chrono::milliseconds> ttl) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto existing = values.find(key);
    if (existing != values.end()) {
        expire_if_needed(existing);
    }
    Entry entry{value, std::nullopt};
    if (ttl) {
        const auto now = Clock::now();
        entry.expires_at = *ttl <= std::chrono::milliseconds::zero()
                               ? now
                               : now + *ttl;
    }
    values[key] = std::move(entry);
}

void KeyValueStore::set_many(
    const std::vector<std::pair<std::string, std::string>>& entries) {
    std::lock_guard<std::mutex> lock(mutex);
    for (const auto& entry : entries) {
        const auto existing = values.find(entry.first);
        if (existing != values.end()) {
            expire_if_needed(existing);
        }
        values[entry.first] = Entry{entry.second, std::nullopt};
    }
}

void KeyValueStore::set_with_expiry(
    const std::string& key, const std::string& value,
    std::optional<std::chrono::system_clock::time_point> expires_at) {
    Entry entry{value, std::nullopt};
    if (expires_at) {
        const auto steady_now = Clock::now();
        const auto remaining = *expires_at - std::chrono::system_clock::now();
        entry.expires_at =
            remaining <= std::chrono::system_clock::duration::zero()
                ? steady_now
                : steady_now +
                      std::chrono::duration_cast<Clock::duration>(remaining);
    }
    std::lock_guard<std::mutex> lock(mutex);
    const auto existing = values.find(key);
    if (existing != values.end()) {
        expire_if_needed(existing);
    }
    values[key] = std::move(entry);
}

std::optional<std::string> KeyValueStore::get(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    if (entry == values.end() || expire_if_needed(entry)) {
        return std::nullopt;
    }
    return entry->second.value;
}

std::vector<std::optional<std::string>> KeyValueStore::get_many(
    const std::vector<std::string>& keys) {
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<std::optional<std::string>> results;
    results.reserve(keys.size());
    for (const std::string& key : keys) {
        const auto entry = values.find(key);
        if (entry == values.end() || expire_if_needed(entry)) {
            results.emplace_back(std::nullopt);
        } else {
            results.emplace_back(entry->second.value);
        }
    }
    return results;
}

std::optional<KeyValueSnapshotEntry> KeyValueStore::get_entry(
    const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    if (entry == values.end() || expire_if_needed(entry)) {
        return std::nullopt;
    }

    KeyValueSnapshotEntry result{key, entry->second.value, std::nullopt};
    if (entry->second.expires_at) {
        const auto remaining = *entry->second.expires_at - Clock::now();
        const auto expires_at = std::chrono::system_clock::now() +
            std::chrono::duration_cast<std::chrono::system_clock::duration>(
                remaining);
        result.expires_at_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                expires_at.time_since_epoch()).count();
    }
    return result;
}

bool KeyValueStore::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    if (entry == values.end() || expire_if_needed(entry)) {
        return false;
    }
    values.erase(entry);
    return true;
}

bool KeyValueStore::exists(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    return entry != values.end() && !expire_if_needed(entry);
}

std::int64_t KeyValueStore::ttl_seconds(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    if (entry == values.end() || expire_if_needed(entry)) {
        return -2;
    }
    if (!entry->second.expires_at) {
        return -1;
    }
    const auto remaining = *entry->second.expires_at - Clock::now();
    return std::chrono::duration_cast<std::chrono::seconds>(remaining).count();
}

std::vector<std::string> KeyValueStore::expired_keys() {
    std::lock_guard<std::mutex> lock(mutex);
    const auto now = Clock::now();
    std::vector<std::string> keys;
    for (const auto& entry : values) {
        if (entry.second.expires_at && now >= *entry.second.expires_at) {
            keys.push_back(entry.first);
        }
    }
    return keys;
}

KeyValueStoreStats KeyValueStore::statistics() const {
    std::lock_guard<std::mutex> lock(mutex);
    const auto now = Clock::now();
    KeyValueStoreStats result;
    for (const auto& entry : values) {
        if (entry.second.expires_at && now >= *entry.second.expires_at) {
            continue;
        }
        ++result.total_keys;
        const std::uint64_t key_size =
            static_cast<std::uint64_t>(entry.first.size());
        const std::uint64_t value_size =
            static_cast<std::uint64_t>(entry.second.value.size());
        const std::uint64_t maximum =
            std::numeric_limits<std::uint64_t>::max();
        if (key_size > maximum - result.memory_usage_estimate_bytes) {
            result.memory_usage_estimate_bytes = maximum;
        } else {
            result.memory_usage_estimate_bytes += key_size;
            if (value_size >
                maximum - result.memory_usage_estimate_bytes) {
                result.memory_usage_estimate_bytes = maximum;
            } else {
                result.memory_usage_estimate_bytes += value_size;
            }
        }
    }
    return result;
}

std::uint64_t KeyValueStore::expired_key_count() const {
    return expired_key_count_.load(std::memory_order_relaxed);
}

bool KeyValueStore::remove_if_expired(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    return entry != values.end() && expire_if_needed(entry);
}

bool KeyValueStore::expire_at(
    const std::string& key,
    std::chrono::system_clock::time_point expires_at) {
    std::lock_guard<std::mutex> lock(mutex);
    const auto entry = values.find(key);
    if (entry == values.end() || expire_if_needed(entry)) {
        return false;
    }

    const auto remaining = expires_at - std::chrono::system_clock::now();
    if (remaining <= std::chrono::system_clock::duration::zero()) {
        values.erase(entry);
        expired_key_count_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    entry->second.expires_at = Clock::now() +
        std::chrono::duration_cast<Clock::duration>(remaining);
    return true;
}

std::vector<KeyValueSnapshotEntry> KeyValueStore::snapshot() {
    std::lock_guard<std::mutex> lock(mutex);
    const auto steady_now = Clock::now();
    const auto system_now = std::chrono::system_clock::now();
    std::vector<KeyValueSnapshotEntry> entries;
    entries.reserve(values.size());

    for (auto entry = values.begin(); entry != values.end();) {
        if (entry->second.expires_at &&
            steady_now >= *entry->second.expires_at) {
            expired_key_count_.fetch_add(1, std::memory_order_relaxed);
            entry = values.erase(entry);
            continue;
        }

        KeyValueSnapshotEntry snapshot_entry{
            entry->first, entry->second.value, std::nullopt};
        if (entry->second.expires_at) {
            const auto remaining = *entry->second.expires_at - steady_now;
            const auto expires_at = system_now +
                std::chrono::duration_cast<
                    std::chrono::system_clock::duration>(remaining);
            snapshot_entry.expires_at_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    expires_at.time_since_epoch()).count();
        }
        entries.push_back(std::move(snapshot_entry));
        ++entry;
    }
    return entries;
}

void KeyValueStore::replace(
    const std::vector<KeyValueSnapshotEntry>& entries) {
    const auto steady_now = Clock::now();
    const auto system_now = std::chrono::system_clock::now();
    std::unordered_map<std::string, Entry> replacement;
    replacement.reserve(entries.size());
    std::uint64_t expired_entries = 0;
    const auto maximum_expiration_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::time_point::max().time_since_epoch())
            .count();
    const auto minimum_expiration_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::time_point::min().time_since_epoch())
            .count();

    for (const KeyValueSnapshotEntry& snapshot_entry : entries) {
        Entry entry{snapshot_entry.value, std::nullopt};
        if (snapshot_entry.expires_at_ms) {
            const std::int64_t expiration_ms =
                *snapshot_entry.expires_at_ms;
            if (expiration_ms > maximum_expiration_ms ||
                expiration_ms < minimum_expiration_ms) {
                continue;
            }
            const auto expires_at =
                std::chrono::system_clock::time_point(
                    std::chrono::duration_cast<
                        std::chrono::system_clock::duration>(
                        std::chrono::milliseconds(expiration_ms)));
            const auto remaining = expires_at - system_now;
            if (remaining <= std::chrono::system_clock::duration::zero()) {
                ++expired_entries;
                continue;
            }
            entry.expires_at =
                steady_now +
                std::chrono::duration_cast<Clock::duration>(remaining);
        }
        replacement[snapshot_entry.key] = std::move(entry);
    }

    std::lock_guard<std::mutex> lock(mutex);
    values.swap(replacement);
    expired_key_count_.fetch_add(expired_entries,
                                 std::memory_order_relaxed);
}

bool KeyValueStore::expire_if_needed(
    std::unordered_map<std::string, Entry>::iterator entry) {
    if (!entry->second.expires_at ||
        Clock::now() < *entry->second.expires_at) {
        return false;
    }
    values.erase(entry);
    expired_key_count_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void KeyValueStore::clear() {
    std::lock_guard<std::mutex> lock(mutex);
    values.clear();
}
