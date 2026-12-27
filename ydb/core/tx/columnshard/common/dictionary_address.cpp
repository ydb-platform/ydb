#include "dictionary_address.h"

#include <util/string/builder.h>

namespace NKikimr::NOlap::NGlobalDictionary {

bool TDictionaryAddress::IsValid() const {
    return InternalPathId.IsValid() && ColumnId && DictionaryId;
}

TString TDictionaryAddress::DebugString() const {
    return TStringBuilder() << "path: " << InternalPathId << ", column: " << ColumnId << ", dictionary: " << DictionaryId;
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
