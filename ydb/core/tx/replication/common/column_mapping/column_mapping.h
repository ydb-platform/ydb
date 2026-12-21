#pragma once

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <variant>

namespace NKikimr::NReplication {

struct TColumnSchema {
    struct TColumn {
        ui32 Id;
        TString Name;
        TString Type;
    };

    // The initial source DescribeTable has no CDC schema version.
    ui64 Version = 0;
    TVector<TColumn> Columns;
    TVector<TString> PrimaryKey;
};

struct TColumnHistory {
    struct TIdentity {
        ui32 Id;
        TString Type;
    };

    ui64 Version = 0;
    // SchemeShard allocates increasing column IDs. Dropping the highest
    // column must never allow its tag to be interpreted as a new column.
    ui32 MaxId = 0;
    THashMap<TString, TIdentity> Columns;
    TVector<TString> PrimaryKey;
};

struct TColumnMapping {
    struct TValue {
        ui32 Tag;
        size_t Ordinal;
    };

    TColumnHistory Source;
    TColumnHistory Destination;
    TVector<ui32> KeyTags;
    THashMap<ui32, TValue> Values;
};

// Also used at the controller before any destructive DDL is proposed.
std::variant<TColumnHistory, TString> AdvanceColumns(const TColumnHistory* previous, const TColumnSchema& schema);

// nullptr denotes initialization. A retry of the same snapshot is idempotent.
// Failure returns only an error and cannot publish a partially built map.
std::variant<TColumnMapping, TString> BuildMapping(const TColumnMapping* previous,
    const TColumnSchema& source, const TColumnSchema& destination);

} // namespace NKikimr::NReplication
