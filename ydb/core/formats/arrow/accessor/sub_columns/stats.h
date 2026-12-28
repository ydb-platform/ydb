#pragma once
#include "settings.h"
#include <ydb/core/formats/arrow/accessor/common/types.h>

#include <ydb/core/formats/arrow/accessor/abstract/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/actors/core/log.h>

#include <library/cpp/containers/absl/flat_hash_map.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <util/generic/string.h>
#include <util/stream/output.h>
#include <ydb/library/conclusion/verify/verify.h>

#include <algorithm>
#include <vector>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

class TDictStats {
public:
    struct TResolvedPath {
        ui32 ColumnIndex;
        EValueType ValueType;
        TString RemainingPath;

        bool operator==(const TResolvedPath&) const = default;

        friend IOutputStream& operator<<(IOutputStream& out, const TResolvedPath& pathInfo) {
            return out << "{ " << pathInfo.ColumnIndex << ", " << static_cast<ui32>(pathInfo.ValueType) << ", " << pathInfo.RemainingPath << " }";
        }
    };

private:
    std::shared_ptr<arrow::RecordBatch> Original;
    std::shared_ptr<arrow::BinaryArray> DataNames;
    std::shared_ptr<arrow::UInt32Array> DataRecordsCount;
    std::shared_ptr<arrow::UInt32Array> DataSize;
    std::shared_ptr<arrow::UInt8Array> AccessorType;
    std::shared_ptr<arrow::UInt8Array> ValueType;
    // keys are references to DataNames array values
    absl::flat_hash_map<std::string_view, ui32> ColumnIndexes;

public:
    std::optional<ui32> GetExactKeyIndexOptional(const std::string_view name) const {
        const auto it = ColumnIndexes.find(name);
        if (it != ColumnIndexes.end()) {
            return it->second;
        }
        return std::nullopt;
    }

    ui32 GetExactKeyIndexVerified(const std::string_view keyName) const {
        const auto idx = GetExactKeyIndexOptional(keyName);
        YDB_LOG_VERIFY_OR_THROW(idx.has_value());
        return *idx;
    }

    ui32 GetFilledValuesCount() const {
        ui32 result = 0;
        for (ui32 i = 0; i < (ui32)DataRecordsCount->length(); ++i) {
            result += DataRecordsCount->Value(i);
        }
        return result;
    }

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("key_names", NArrow::DebugJson(DataNames, 1000000, 1000000)["data"]);
        result.InsertValue("records", NArrow::DebugJson(DataRecordsCount, 1000000, 1000000)["data"]);
        result.InsertValue("size", NArrow::DebugJson(DataSize, 1000000, 1000000)["data"]);
        result.InsertValue("accessor", NArrow::DebugJson(AccessorType, 1000000, 1000000)["data"]);
        result.InsertValue("value_type", NArrow::DebugJson(ValueType, 1000000, 1000000)["data"]);
        return result;
    }
    static TDictStats BuildEmpty();
    TString SerializeAsString(const std::shared_ptr<NSerialization::ISerializer>& serializer) const;

    // Deserialize a stats blob, transparently accepting both the current (5-column, with value_type)
    // and the legacy (4-column) layout via try-decode-fallback.
    static TDictStats DeserializeFromBlob(const TString& blob);

    // Returns every stored member-wise prefix of the path, the longest one first.
    std::vector<TResolvedPath> ResolveAllPaths(const TParsedJsonPath& jsonPath) const {
        const auto& [pathItems, pathTypes, startPositions] = jsonPath.Items;
        YDB_LOG_VERIFY_OR_THROW(pathItems.size() == pathTypes.size());
        YDB_LOG_VERIFY_OR_THROW(pathItems.size() == startPositions.size());

        std::vector<TResolvedPath> result;
        TString columnName;
        columnName.reserve(EstimateSubcolumnNameSize(jsonPath.Source, pathItems.size()));
        for (ui32 i = 0; i < pathItems.size(); ++i) {
            if (pathTypes[i] != NYql::NJsonPath::EJsonPathItemType::MemberAccess) {
                break;
            }
            AppendSubcolumnName(columnName, pathItems[i]);
            const auto columnIndex = GetExactKeyIndexOptional(columnName);
            if (!columnIndex) {
                continue;
            }
            TString remainingPath;
            // strict is required, because there is a memory problem in NYql::NJsonPath::ExecuteJsonPath with lax and BinaryJson
            if (i + 1 < startPositions.size()) {
                remainingPath = "strict $" + TString(jsonPath.Source.SubStr(startPositions[i + 1]));
            }
            result.emplace_back(TResolvedPath{ *columnIndex, GetValueType(*columnIndex), std::move(remainingPath) });
        }
        std::ranges::reverse(result);
        return result;
    }

    // Returns the longest stored member-wise prefix of the path.
    TConclusion<std::optional<TResolvedPath>> ResolvePath(const TJsonPathBuf jsonPath) const {
        auto parsed = ParseJsonPathAsSubcolumn(jsonPath);
        if (parsed.IsFail()) {
            return TConclusionStatus::Fail(parsed.GetErrorMessage());
        }
        auto paths = ResolveAllPaths(parsed.GetResult());
        if (paths.empty()) {
            return std::optional<TResolvedPath>();
        }
        return std::optional<TResolvedPath>(std::move(paths.front()));
    }

    // Returns the longest stored member-wise prefix; malformed paths do not match.
    std::optional<ui32> GetKeyOrPrefixIndexOptional(const std::string_view keyName) const {
        auto pathInfoResult = ResolvePath(ToJsonPath(keyName));
        if (pathInfoResult.IsFail()) {
            return std::nullopt;
        }
        auto pathInfo = pathInfoResult.DetachResult();
        if (!pathInfo) {
            return std::nullopt;
        }
        return pathInfo->ColumnIndex;
    }

    class TRTStatsValue {
    private:
        YDB_READONLY(ui32, RecordsCount, 0);
        YDB_READONLY(ui32, DataSize, 0);
        std::optional<EValueType> DeducedValueType;

    public:
        TRTStatsValue() = default;
        TRTStatsValue(const ui32 recordsCount, const ui32 dataSize, const std::optional<EValueType>& valueType)
            : RecordsCount(recordsCount)
            , DataSize(dataSize)
            , DeducedValueType(valueType) {
        }

        EValueType GetValueType() const {
            return DeducedValueType.value_or(EValueType::BinaryJson);
        }

        void AddValue(const std::string_view str) {
            ++RecordsCount;
            DataSize += str.size();
        }

        void Add(const TDictStats& stats, const ui32 idx) {
            RecordsCount += stats.GetColumnRecordsCount(idx);
            DataSize += stats.GetColumnSize(idx);
            DeducedValueType = MergeValueTypes(DeducedValueType, stats.GetValueType(idx));
        }

        // Decides only the Array-vs-Sparsed axis and never returns Dictionary,
        // because dictionary decision is deferred until the values are materialized.
        IChunkedArray::EType GetAccessorType(const TSettings& settings, const ui32 recordsCount) const {
            return settings.IsSparsed(RecordsCount, recordsCount) ? IChunkedArray::EType::SparsedArray : IChunkedArray::EType::Array;
        }
    };

    class TRTStats: public TRTStatsValue {
    private:
        using TBase = TRTStatsValue;
        YDB_READONLY_DEF(TString, KeyName);

    public:
        TRTStats(const TString& keyName)
            : KeyName(keyName) {
        }
        TRTStats(const TString& keyName, const ui32 recordsCount, const ui32 dataSize, const std::optional<EValueType>& valueType)
            : TBase(recordsCount, dataSize, valueType)
            , KeyName(keyName) {
        }

        TRTStats(const std::string_view keyName)
            : KeyName(keyName.data(), keyName.size()) {
        }
        TRTStats(const std::string_view keyName, const ui32 recordsCount, const ui32 dataSize, const std::optional<EValueType>& valueType)
            : TBase(recordsCount, dataSize, valueType)
            , KeyName(keyName.data(), keyName.size()) {
        }

        bool operator<(const TRTStats& item) const {
            return KeyName < item.KeyName;
        }
    };

    static TDictStats Merge(const std::vector<TDictStats>& stats, const TSettings& settings, const ui32 recordsCount);

    // Selects which keys become separated columns;
    // the rest fall into the Others store, whose stats are built by the caller.
    TDictStats SelectSeparatedColumns(const TSettings& settings, const ui32 recordsCount) const;

    class TBuilder: TNonCopyable {
    private:
        std::vector<std::unique_ptr<arrow::ArrayBuilder>> Builders;
        arrow::BinaryBuilder* Names;
        arrow::UInt32Builder* Records;
        arrow::UInt32Builder* DataSize;
        arrow::UInt8Builder* AccessorType;
        arrow::UInt8Builder* ValueType;

        std::optional<TString> LastKeyName;
        ui32 RecordsCount = 0;

    public:
        TBuilder();
        void Add(const TString& name, const ui32 recordsCount, const ui32 dataSize, const IChunkedArray::EType accessorType,
            const EValueType valueType);
        void Add(const std::string_view name, const ui32 recordsCount, const ui32 dataSize, const IChunkedArray::EType accessorType,
            const EValueType valueType);
        TDictStats Finish();
    };

    static TBuilder MakeBuilder() {
        return TBuilder();
    }

    std::shared_ptr<arrow::Schema> BuildColumnsSchema() const {
        arrow::FieldVector fields;
        for (ui32 i = 0; i < DataNames->length(); ++i) {
            fields.emplace_back(GetField(i));
        }
        return std::make_shared<arrow::Schema>(fields);
    }

    std::shared_ptr<arrow::Field> GetField(const ui32 index) const {
        YDB_LOG_VERIFY_OR_THROW(index < DataNames->length());
        auto name = DataNames->GetView(index);
        return std::make_shared<arrow::Field>(std::string(name.data(), name.size()), GetArrowTypeForValueType(GetValueType(index)));
    }

    TRTStats GetRTStats(const ui32 index) const {
        auto view = GetColumnName(index);
        return TRTStats(TString(view.data(), view.size()), GetColumnRecordsCount(index), GetColumnSize(index), GetValueType(index));
    }

    ui32 GetDataNamesCount() const {
        return DataNames->length();
    }

    ui32 GetColumnsCount() const {
        return Original->num_rows();
    }

    // The serialization constructor for `columnIndex`. encodingParams selects the offset/index
    // re-encoding for binary-backed Array/Dictionary columns; a disabled params yields the plain
    // accessor constructor. Since the encoding lives in the accessor settings (not the stats blob),
    // it is supplied per call rather than stored here.
    TConstructorContainer GetAccessorConstructor(const ui32 columnIndex, const TEncodingParams& encodingParams) const;
    IChunkedArray::EType GetAccessorType(const ui32 columnIndex) const;
    EValueType GetValueType(const ui32 columnIndex) const;

    std::string_view GetColumnName(const ui32 index) const;
    TString GetColumnNameString(const ui32 index) const {
        auto view = GetColumnName(index);
        return TString(view.data(), view.size());
    }
    ui32 GetColumnRecordsCount(const ui32 index) const;
    ui32 GetColumnSize(const ui32 index) const;

    static std::shared_ptr<arrow::Schema> GetStatsSchema() {
        static arrow::FieldVector fields = { std::make_shared<arrow::Field>("name", arrow::binary()),
            std::make_shared<arrow::Field>("count", arrow::uint32()), std::make_shared<arrow::Field>("size", arrow::uint32()),
            std::make_shared<arrow::Field>("accessor_type", arrow::uint8()), std::make_shared<arrow::Field>("value_type", arrow::uint8()) };
        static std::shared_ptr<arrow::Schema> result = std::make_shared<arrow::Schema>(fields);
        return result;
    }

    // Legacy schema without value_type; used only as the fallback when deserializing blobs written
    // before native scalar columns existed.
    static std::shared_ptr<arrow::Schema> GetStatsSchemaLegacy() {
        static arrow::FieldVector fields = { std::make_shared<arrow::Field>("name", arrow::binary()),
            std::make_shared<arrow::Field>("count", arrow::uint32()), std::make_shared<arrow::Field>("size", arrow::uint32()),
            std::make_shared<arrow::Field>("accessor_type", arrow::uint8()) };
        static std::shared_ptr<arrow::Schema> result = std::make_shared<arrow::Schema>(fields);
        return result;
    }

    TDictStats(const std::shared_ptr<arrow::RecordBatch>& original);
};

struct TResolvedPathMatch {
    TDictStats::TResolvedPath Path;
    bool IsColumn = false;
};

// Returns all stored paths that can hold values for the requested path, the most specific one first.
// One chunk may keep the same document path at different depths: compaction merges portions written with
// SCAN_FIRST_LEVEL_ONLY=true ("a" holding {"b": 1}) and SCAN_FIRST_LEVEL_ONLY=false ("a"."b" holding 1).
inline std::vector<TResolvedPathMatch> ResolvePathMatches(
    const TDictStats& columnsStats, const TDictStats& othersStats, const TParsedJsonPath& path) {
    std::vector<TResolvedPathMatch> result;
    const auto addMatches = [&](const TDictStats& stats, const bool isColumn) {
        for (auto&& resolved : stats.ResolveAllPaths(path)) {
            // A native scalar has no sub-structure, so a remaining path cannot resolve against it.
            if (resolved.RemainingPath.empty() || resolved.ValueType == EValueType::BinaryJson) {
                result.emplace_back(TResolvedPathMatch{ std::move(resolved), isColumn });
            }
        }
    };
    addMatches(columnsStats, true);
    addMatches(othersStats, false);
    std::ranges::stable_sort(result, {}, [](const TResolvedPathMatch& match) {
        return match.Path.RemainingPath.size();
    });
    return result;
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
