#include "key_value_store.h"

#include <utility>

void KeyValueStore::set(const std::string& key, const std::string& value,
                        std::optional<std::chrono::milliseconds> ttl) {
    std::lock_guard<std::mutex> lock(mutex);
    Entry entry{value, std::nullopt};
    if (ttl) {
        const auto now = Clock::now();
        entry.expires_at = *ttl <= std::chrono::milliseconds::zero()
                               ? now
                               : now + *ttl;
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
}

bool KeyValueStore::expire_if_needed(
    std::unordered_map<std::string, Entry>::iterator entry) {
    if (!entry->second.expires_at ||
        Clock::now() < *entry->second.expires_at) {
        return false;
    }
    values.erase(entry);
    return true;
}

void KeyValueStore::clear() {
    std::lock_guard<std::mutex> lock(mutex);
    values.clear();
}
