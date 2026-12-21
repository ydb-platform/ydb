#pragma once

#include <ydb/core/scheme_types/scheme_type_info.h>
#include <ydb/core/tablet_flat/base/flat_row_eggs.h>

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

    struct TPhysicalColumn {
        NScheme::TTypeInfo Type;
        bool Key;
        bool NotNull;
        TString Name;
        TString TypeName;
    };

    TVector<ui32> KeyTags;
    THashMap<ui32, TPhysicalColumn> PhysicalColumns;
    ui64 Layout = 0;
};

}
