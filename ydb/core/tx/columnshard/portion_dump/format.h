#pragma once

#include <ydb/core/tx/columnshard/common/blob.h>
#include <ydb/core/tx/columnshard/data_sharing/protos/data.pb.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>

#include <ydb/library/conclusion/result.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NOlap::NPortionDump {

// One file, little-endian.
// magic "YDBPRT01" | u32 version=1 | u32 portionCount
// portion: u32 protoSize | TPortionInfo proto | u32 schemaJsonSize | schema json
//          | u32 rangeCount
//          range: u32 blobIdx | u32 offset | u32 size | u32 dataSize | bytes
// Range bytes are the bytes returned by a blob-storage read of that link.
// Schema json carries arrow schema plus per-column serializer and accessor protos.

inline constexpr char Magic[] = "YDBPRT01";
inline constexpr ui32 FormatVersion = 1;

struct TDumpRange {
    ui32 BlobIdx = 0;
    ui32 Offset = 0;
    ui32 Size = 0;
    TString Data;
};

struct TDumpPortion {
    NKikimrColumnShardDataSharingProto::TPortionInfo Proto;
    TString SchemaJson;
    std::vector<TDumpRange> Ranges;
};

TString BuildSchemaJson(const TIndexInfo& index);

TConclusion<TDumpPortion> BuildDumpPortion(
    const TPortionDataAccessor& accessor, const TIndexInfo& index, const THashMap<TBlobRange, TString>& blobs);

TString SerializeDump(const std::vector<TDumpPortion>& portions);

TConclusion<std::vector<TDumpPortion>> ParseDump(const TString& bytes);

}   // namespace NKikimr::NOlap::NPortionDump
