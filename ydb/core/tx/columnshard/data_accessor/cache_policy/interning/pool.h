#pragma once

#include <util/generic/string.h>

#include <map>
#include <memory>

namespace NKikimr::NOlap::NGeneralCache {

class TDictionaryStringPool {
private:
    using TEntries = std::multimap<size_t, std::weak_ptr<const TString>>;
    TEntries Entries;
    TEntries::iterator SweepCursor = Entries.end();

    TEntries::iterator Erase(TEntries::iterator it);

public:
    TDictionaryStringPool() = default;
    TDictionaryStringPool(const TDictionaryStringPool&) = delete;
    TDictionaryStringPool& operator=(const TDictionaryStringPool&) = delete;
    TDictionaryStringPool(TDictionaryStringPool&&) = delete;
    TDictionaryStringPool& operator=(TDictionaryStringPool&&) = delete;

    std::shared_ptr<const TString> Intern(const TString& value);
    void CleanExpired(size_t limit);

    size_t GetEntriesCount() const {
        return Entries.size();
    }
};

}   // namespace NKikimr::NOlap::NGeneralCache
