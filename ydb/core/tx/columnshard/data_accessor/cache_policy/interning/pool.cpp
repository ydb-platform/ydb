#include "pool.h"

#include <util/generic/hash.h>

#include <algorithm>

namespace NKikimr::NOlap::NGeneralCache {

TDictionaryStringPool::TEntries::iterator TDictionaryStringPool::Erase(TEntries::iterator it) {
    if (it == SweepCursor) {
        ++SweepCursor;
    }
    return Entries.erase(it);
}

void TDictionaryStringPool::CleanExpired(const size_t limit) {
    const size_t count = std::min(limit, Entries.size());
    for (size_t i = 0; i < count; ++i) {
        if (SweepCursor == Entries.end()) {
            SweepCursor = Entries.begin();
        }
        if (SweepCursor->second.expired()) {
            Erase(SweepCursor);
        } else {
            ++SweepCursor;
        }
    }
}

std::shared_ptr<const TString> TDictionaryStringPool::Intern(const TString& value) {
    CleanExpired(8);
    const size_t hash = THash<TString>()(value);
    const auto [begin, end] = Entries.equal_range(hash);
    for (auto it = begin; it != end;) {
        if (auto existing = it->second.lock()) {
            if (*existing == value) {
                return existing;
            }
            ++it;
        } else {
            it = Erase(it);
        }
    }
    auto result = std::make_shared<const TString>(value.data(), value.size());
    Entries.emplace(hash, result);
    return result;
}

}   // namespace NKikimr::NOlap::NGeneralCache
