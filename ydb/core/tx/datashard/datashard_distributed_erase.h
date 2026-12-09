#pragma once

#include "defs.h"

#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <ydb/core/protos/tx_datashard.pb.h>

#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>

#include <util/generic/bitmap.h>
#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/stream/str.h>

#include <limits>
#include <optional>

namespace NKikimr {
namespace NDataShard {

using TKeyMap = TVector<std::pair<ui32, ui32>>; // index to main
using TIndexes = THashMap<TTableId, TKeyMap>;

// Description of one vector index whose posting table has to be cleaned up on TTL.
struct TVectorIndexDescription {
    // indexImplPostingTable.
    TTableId TableId;

    // Posting table key columns (except __ydb_parent) mapped to the main table
    // columns, in the posting key order.
    TKeyMap KeyMap;

    ui32 ParentColumnId = 0;
    ui32 EmbeddingColumnId = 0;
    TVector<ui32> PrefixColumnIds;
    TVector<TString> PrefixColumnNames;

    TString LevelTablePath;
    TString PrefixTablePath;
    TString PostingTablePath;
    TVector<TString> PostingKeyColumns;

    Ydb::Table::VectorIndexSettings Settings;
    ui32 OverlapClusters = 1;
    double OverlapRatio = 0;
};

using TVectorIndexes = TVector<TVectorIndexDescription>;

// Description of one compact fulltext index. TTL appends a negative delta
// segment per expired document instead of erasing posting rows, so the writer
// needs the posting table layout and the main table columns to tokenize.
struct TFulltextAuxTable {
    TTableId TableId;
    TVector<ui32> KeyColumnIds;   // table key columns, in key order
    TVector<ui32> ValueColumnIds; // columns for upsert-increment rows
};

struct TFulltextIndexDescription {
    // indexImplTable (the compact posting table).
    TTableId TableId;

    // Posting table key columns, in key order:
    // [prefix..., __ydb_token, __ydb_generation, __ydb_max_id].
    TVector<ui32> KeyColumnIds;
    ui32 AddedColumnId = 0;   // __ydb_added
    ui32 SegmentColumnId = 0; // __ydb_segment

    // Main table columns.
    ui32 TextColumnId = 0;
    TVector<ui32> PrefixColumnIds;
    ui32 DocIdColumnId = 0;
    ui32 DocIdTypeId = 0; // signedness is implied by the type
    ui32 TextTypeId = 0;  // String/Utf8 are fulltext, Json/JsonDocument are JSON

    Ydb::Table::FulltextIndexSettings Settings;

    // Relevance indexes keep token frequencies in segments and also update the
    // docs and stats tables.
    bool WithFreq = false;
    std::optional<TFulltextAuxTable> DocsTable;
    std::optional<TFulltextAuxTable> StatsTable;

    // Sequence to allocate segment generations from.
    TString GenSequencePath;
};

using TFulltextIndexes = TVector<TFulltextIndexDescription>;

inline bool IsSignedDocIdType(ui32 typeId) {
    return typeId == NScheme::NTypeIds::Int64 || typeId == NScheme::NTypeIds::Int32;
}

// Segments are written with max_id = Max<docid>: it is only an upper bound, so
// the key does not depend on the exact document set and can stay unchanged when
// unconfirmed documents are filtered out on execution.
inline bool MakeMaxDocIdCell(ui32 typeId, TCell& cell) {
    switch (typeId) {
    case NScheme::NTypeIds::Uint64:
        cell = TCell::Make(std::numeric_limits<ui64>::max());
        return true;
    case NScheme::NTypeIds::Int64:
        cell = TCell::Make(std::numeric_limits<i64>::max());
        return true;
    case NScheme::NTypeIds::Uint32:
        cell = TCell::Make(std::numeric_limits<ui32>::max());
        return true;
    case NScheme::NTypeIds::Int32:
        cell = TCell::Make(std::numeric_limits<i32>::max());
        return true;
    default:
        return false;
    }
}

IActor* CreateDistributedEraser(const TActorId& replyTo, const TString& databaseName,
    const TTableId& mainTableId, const TIndexes& indexes, const TVectorIndexes& vectorIndexes = {},
    const TFulltextIndexes& fulltextIndexes = {});

// Filters a compact delta segment down to the documents that are still confirmed
// by the main table transaction. Only the value is rewritten: the key (and its
// max_id) stays unchanged, so the row remains on the same shard. Returns false
// when no documents are left and the row must be skipped.
bool FilterCompactSegment(const NKikimrTxDataShard::TDistributedWriteRow& row,
    const TDynBitMap& confirmedRows, bool withFreq, bool sign,
    TSerializedCellVec& valueCells);

template <typename TBitMapType>
static TString SerializeBitMap(const TBitMapType& bitmap) {
    TString serialized;
    TStringOutput output(serialized);
    bitmap.Save(&output);
    return serialized;
}

template <typename TBitMapType>
static TBitMapType DeserializeBitMap(const TString& serialized) {
    TBitMapType bitmap;
    // Empty string is an empty bitmap.
    if (serialized) {
        TStringInput input(serialized);
        bitmap.Load(&input);
    }
    return bitmap;
}

} // NDataShard
} // NKikimr
