#pragma once
#include "columns_storage.h"
#include "data_extractor.h"
#include "iterators.h"
#include "others_storage.h"
#include "settings.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/filter/filter.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/container/container.h>

#include <ydb/library/accessor/accessor.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_base.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type_fwd.h>
#include <ydb/library/conclusion/verify/verify.h>

#include <array>

namespace NKikimr::NArrow::NAccessor {

class TSubColumnsArray: public IChunkedArray {
private:
    using TBase = IChunkedArray;
    NSubColumns::TColumnsData ColumnsData;
    NSubColumns::TOthersData OthersData;
    const NSubColumns::TSettings Settings;
    TString SourceDeserializationString;

    TConclusion<std::vector<TBlobWithAdditionalAccessorData>> SerializeKeyBodies(
        const TChunkConstructionData& externalInfo, const NSubColumns::TSettings& settings) const;
    TConclusion<std::array<TString, 3>> SerializeOtherBodies(
        const TChunkConstructionData& externalInfo, const NSubColumns::TSettings& settings) const;

protected:
    virtual NJson::TJsonValue DoDebugJson() const override {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("columns_data", ColumnsData.DebugJson());
        result.InsertValue("others_data", OthersData.DebugJson());
        result.InsertValue("settings", Settings.DebugJson());
        return result;
    }
    virtual ui32 DoGetNullsCount() const override {
        YDB_LOG_VERIFY_OR_THROW(false);
        return 0;
    }
    virtual ui32 DoGetValueRawBytes() const override {
        YDB_LOG_VERIFY_OR_THROW(false);
        return 0;
    }

    virtual TMinMax DoGetMinMaxScalars() const override { 
        YDB_ABORT_OR_THROW("Not implemented");
    }

    virtual TLocalDataAddress DoGetLocalData(const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const override;
    virtual std::optional<ui64> DoGetRawSize() const override {
        return ColumnsData.GetRawSize() + OthersData.GetRawSize();
    }
    virtual std::shared_ptr<IChunkedArray> DoApplyFilter(const TColumnFilter& filter) const override {
        return std::make_shared<TSubColumnsArray>(ColumnsData.ApplyFilter(filter), OthersData.ApplyFilter(filter, Settings), GetDataType(),
            filter.GetFilteredCountVerified(), Settings);
    }

    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const override {
        return std::make_shared<TSubColumnsArray>(
            ColumnsData.Slice(offset, count), OthersData.Slice(offset, count, Settings), GetDataType(), count, Settings);
    }

    std::shared_ptr<arrow::Array> BuildBJsonArray(const TColumnConstructionContext& context) const;

    virtual std::shared_ptr<arrow::ChunkedArray> DoGetChunkedArray(
        const TColumnConstructionContext& context = Default<TColumnConstructionContext>()) const override;

public:
    virtual void DoVisitValues(const std::function<void(std::shared_ptr<arrow::Array>)>& /*visitor*/) const override {
        YDB_LOG_VERIFY_OR_THROW(false);
    }

    bool HasSubColumn(const TString& subColumnName) const {
        return ColumnsData.GetStats().GetKeyOrPrefixIndexOptional(std::string_view(subColumnName.data(), subColumnName.size())) ||
               OthersData.GetStats().GetKeyOrPrefixIndexOptional(std::string_view(subColumnName.data(), subColumnName.size()));
    }

    void StoreSourceString(const TString& sourceDeserializationString) {
        YDB_LOG_VERIFY_OR_THROW(!SourceDeserializationString);
        SourceDeserializationString = sourceDeserializationString;
    }

    std::shared_ptr<NSubColumns::TReadIteratorOrderedKeys> BuildOrderedIterator() const {
        return std::make_shared<NSubColumns::TReadIteratorOrderedKeys>(ColumnsData, OthersData);
    }

    NSubColumns::TReadIteratorUnorderedKeys BuildUnorderedIterator() const {
        return NSubColumns::TReadIteratorUnorderedKeys(ColumnsData, OthersData);
    }

    const NSubColumns::TColumnsData& GetColumnsData() const {
        return ColumnsData;
    }
    const NSubColumns::TOthersData& GetOthersData() const {
        return OthersData;
    }

    TString SerializeToString(const TChunkConstructionData& externalInfo) const;
    TConclusion<TBlobWithAdditionalAccessorData> SerializeToBlobAndMeta(
        const TChunkConstructionData& externalInfo, const NSubColumns::TSettings& settings) const;

    TSubColumnsArray(NSubColumns::TColumnsData&& columns, NSubColumns::TOthersData&& others, const std::shared_ptr<arrow::DataType>& type,
        const ui32 recordsCount, const NSubColumns::TSettings& settings);

    static TConclusion<std::shared_ptr<TSubColumnsArray>> Make(const std::shared_ptr<IChunkedArray>& sourceArray,
        const NSubColumns::TSettings& settings, const std::shared_ptr<arrow::DataType>& columnType);

    TSubColumnsArray(const std::shared_ptr<arrow::DataType>& type, const ui32 recordsCount, const NSubColumns::TSettings& settings);

    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 /*index*/) const override {
        return nullptr;
    }

    TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> GetPathAccessor(const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const {
        auto pathResult = NSubColumns::ResolveBestPath(ColumnsData.GetStats(), OthersData.GetStats(), parsedPath);
        if (pathResult.IsFail()) {
            return TConclusionStatus::Fail(pathResult.GetErrorMessage());
        }
        auto path = pathResult.DetachResult();
        if (path && path->IsColumn) {
            return ColumnsData.GetPathAccessor(std::move(path->Path));
        }
        if (path) {
            return OthersData.GetPathAccessor(std::move(path->Path), recordsCount);
        }
        return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
    }
};

class TJsonRestorer {
private:
    NJson::TJsonValue Result;

public:
    bool IsNull() const;

    const NJson::TJsonValue& GetResult() const;

    void SetValueByPath(const NSubColumns::TSplittedJsonPath& path, const NJson::TJsonValue& jsonValue);
};

}   // namespace NKikimr::NArrow::NAccessor
