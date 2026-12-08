#pragma once

#include <util/generic/strbuf.h>

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication {

bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
    const NKikimrReplication::TSchemaChange& rhs);

bool IsSecondaryIndexType(TStringBuf type);

}
