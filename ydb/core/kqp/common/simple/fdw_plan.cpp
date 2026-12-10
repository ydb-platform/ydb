#include "fdw_plan.h"

#include <util/generic/algorithm.h>
#include <util/generic/guid.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/ascii.h>

namespace NKikimr::NKqp {

// PostgreSQL FDW uses _temp/_pool_<number> for local pools and _temp/_pool_<UUIDv4> for shared pools.
// A matching path admits a table to generic plan lookup. The optimizer checks its schema.
bool IsFdwTablePath(TStringBuf path) {
    const auto name = path.RNextTok('/');
    if (path.RNextTok('/') != "_temp" || !name.StartsWith("_pool_")) {
        return false;
    }
    const auto id = name.SubStr(6);
    if (!id.empty() && AllOf(id, [](char c) { return IsAsciiDigit(c); })) {
        return true;
    }
    TGUID uuid;
    return id.size() == 36 && id[8] == '-' && id[13] == '-' && id[18] == '-' && id[23] == '-' &&
        id[14] == '4' && TStringBuf("89abAB").Contains(id[19]) && GetUuid(id, uuid);
}

TString FdwSlotName(size_t slot) {
    return TStringBuilder() << FdwSlotPrefix << slot;
}

TString ReplaceFdwSlots(TStringBuf text, const TVector<TString>& poolNames) {
    TString result;
    for (size_t pos = text.find(FdwSlotPrefix); pos != TStringBuf::npos; pos = text.find(FdwSlotPrefix)) {
        size_t end = pos + FdwSlotPrefix.size();
        while (end < text.size() && IsAsciiDigit(text[end])) {
            ++end;
        }
        size_t slot = 0;
        result += text.Head(pos);
        if (end > pos + FdwSlotPrefix.size() && TryFromString(text.SubStr(pos + FdwSlotPrefix.size(), end - pos - FdwSlotPrefix.size()), slot)
            && slot < poolNames.size()) {
            result += poolNames[slot];
        } else {
            result += text.SubStr(pos, end - pos);
        }
        text = text.Tail(end);
    }
    result += text;
    return result;
}

} // namespace NKikimr::NKqp
