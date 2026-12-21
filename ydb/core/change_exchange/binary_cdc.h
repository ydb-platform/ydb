#pragma once

#include <ydb/public/api/protos/ydb_cdc.pb.h>

#include <util/digest/city.h>
#include <util/generic/array_ref.h>
#include <util/generic/map.h>

namespace NKikimrChangeExchange {
    class TDataChange;
}

namespace NKikimr::NBinaryCdc {

// Table versions differ across clusters. Bind the bytes to the physical
// meaning of every tag, including untouched columns (RESET) and key order.
// Build once per schema, independently on each side.
class TLayout {
public:
    bool AddColumn(ui32 id, TStringBuf name, TStringBuf type, bool notNull) {
        const auto seed = (ui64(id) << 1) | notNull;
        return Columns.emplace(id, CityHash64WithSeed(type, CityHash64WithSeed(name, seed))).second;
    }

    ui64 Fingerprint(TConstArrayRef<ui32> key) const {
        ui64 hash = CityHash64(reinterpret_cast<const char*>(key.data()), key.size() * sizeof(ui32));
        for (const auto& [id, column] : Columns) {
            hash = Hash128to64({hash, column});
        }
        return hash;
    }

private:
    TMap<ui32, ui64> Columns;
};

inline ui64 AddCells(ui64 hash, TConstArrayRef<ui32> tags, TStringBuf cells) {
    if (!tags.empty()) {
        hash = CityHash64WithSeed(reinterpret_cast<const char*>(tags.data()), tags.size() * sizeof(ui32), hash);
    }
    return CityHash64WithSeed(cells, hash);
}

// The operation numbers are shared by DataChange and TEvApplyReplicationChanges.
inline ui64 RowChecksum(ui64 layout, TStringBuf key, ui32 operation, TConstArrayRef<ui32> tags, TStringBuf cells) {
    return AddCells(CityHash64WithSeeds(key, layout, operation), tags, cells);
}

ui64 RowChecksum(ui64 layout, const NKikimrChangeExchange::TDataChange& change);
ui64 RowChecksum(ui64 layout, const Ydb::Cdc::DataChange& change);
ui64 RecordChecksum(const Ydb::Cdc::ChangeRecord& record, ui64 rowChecksum);

} // namespace NKikimr::NBinaryCdc
