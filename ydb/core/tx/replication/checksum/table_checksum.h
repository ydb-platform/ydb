#pragma once

#include <util/generic/string.h>
#include <util/system/types.h>

namespace NKikimr::NReplication::NChecksum {

struct TTableChecksum {
    ui64 RowCount = 0;
    TString Hash;

    bool operator==(const TTableChecksum&) const = default;
};

}   // namespace NKikimr::NReplication::NChecksum
