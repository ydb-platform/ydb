#pragma once

#include "path_id.h"

#include <util/generic/string.h>

namespace NKikimr::NOlap::NGlobalDictionary {

struct TDictionaryAddress {
    TInternalPathId InternalPathId;
    ui32 ColumnId = 0;
    ui64 DictionaryId = 0;

    bool IsValid() const;
    TString DebugString() const;
};

}   // namespace NKikimr::NOlap::NGlobalDictionary
