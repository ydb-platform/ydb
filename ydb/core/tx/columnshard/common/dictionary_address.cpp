#include "dictionary_address.h"

#include <util/digest/numeric.h>
#include <util/string/builder.h>

namespace NKikimr::NOlap::NGlobalDictionary {

bool TDictionaryAddress::IsValid() const {
    return InternalPathId.IsValid() && ColumnId && DictionaryId;
}

bool TDictionaryAddress::operator==(const TDictionaryAddress& other) const = default;

std::strong_ordering TDictionaryAddress::operator<=>(const TDictionaryAddress& other) const = default;

ui64 TDictionaryAddress::Hash() const {
    return CombineHashes(CombineHashes(InternalPathId.GetRawValue(), ui64(ColumnId)), DictionaryId);
}

TString TDictionaryAddress::DebugString() const {
    return TStringBuilder() << "path: " << InternalPathId << ", column: " << ColumnId << ", dictionary: " << DictionaryId;
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
