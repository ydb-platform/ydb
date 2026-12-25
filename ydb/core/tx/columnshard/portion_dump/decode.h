#pragma once

#include <ydb/library/conclusion/result.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NOlap::NPortionDump {

struct TDecodedColumn {
    ui32 Id = 0;
    TString Name;
    TString TypeName;
    bool Special = false;
    bool DefaultFilled = false;
    std::shared_ptr<arrow::Array> Array;
    TString Error;
};

struct TDecodedIndex {
    ui32 Id = 0;
    ui32 ChunkIdx = 0;
    TString Name;
    TString ClassName;
    bool Inline = false;
    TString Data;
    TString Error;
};

struct TDecodedPortion {
    ui64 PortionId = 0;
    ui64 PathId = 0;
    ui64 SchemaVersion = 0;
    ui64 IndexVersion = 0;
    ui32 RecordsCount = 0;
    ui64 CompactionLevel = 0;
    bool Removed = false;
    ui32 RangeCount = 0;
    ui64 RawBytes = 0;
    TString SchemaText;
    std::vector<TDecodedColumn> Columns;
    std::vector<TDecodedIndex> Indexes;
    std::vector<TString> Errors;
    std::shared_ptr<arrow::RecordBatch> Batch;
};

// limit 0 prints every row of summary/json views
TConclusion<std::vector<TDecodedPortion>> DecodePortions(const TString& bytes);

TString RenderSummary(const std::vector<TDecodedPortion>& portions, ui32 rowLimit);

TString RenderJson(const std::vector<TDecodedPortion>& portions, ui32 rowLimit);

TConclusion<std::vector<TString>> WriteArrowFiles(const std::vector<TDecodedPortion>& portions, const TString& directory);

TConclusion<std::vector<TString>> WriteCsvFiles(const std::vector<TDecodedPortion>& portions, const TString& directory);

}   // namespace NKikimr::NOlap::NPortionDump
