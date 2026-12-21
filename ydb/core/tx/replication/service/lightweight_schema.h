#pragma once

#include <ydb/core/scheme_types/scheme_type_info.h>
#include <ydb/core/tablet_flat/base/flat_row_eggs.h>
#include <ydb/core/tx/replication/common/column_mapping/column_mapping.h>

#include <util/generic/hash.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NReplication::NService {

struct TLightweightSchema: public TThrRefBase {
    using TPtr = TIntrusivePtr<TLightweightSchema>;
    using TCPtr = TIntrusiveConstPtr<TLightweightSchema>;

    struct TColumn {
        NTable::TTag Tag;
        NScheme::TTypeInfo Type;
    };

    TVector<NScheme::TTypeInfo> KeyColumns;
    THashMap<TString, TColumn> ValueColumns;
    ui64 Version = 0;

    THolder<TColumnMapping> Mapping;
};

}
