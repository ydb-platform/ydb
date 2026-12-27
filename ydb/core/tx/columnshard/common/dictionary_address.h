#pragma once

#include "path_id.h"

#include <util/generic/string.h>

#include <compare>

namespace NKikimr::NOlap::NGlobalDictionary {

struct TDictionaryAddress {
    TInternalPathId InternalPathId;
    ui32 ColumnId = 0;
    ui64 DictionaryId = 0;

    bool IsValid() const;
    bool operator==(const TDictionaryAddress& other) const;
    std::strong_ordering operator<=>(const TDictionaryAddress& other) const;
    ui64 Hash() const;
    TString DebugString() const;
};

}   // namespace NKikimr::NOlap::NGlobalDictionary
