#pragma once
#include "header.h"
#include "others_storage.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/filter/filter.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

class TPartialColumnsData {
private:
    THashMap<ui32, std::shared_ptr<IChunkedArray>> ColumnsData;

public:
    void AddColumn(const ui32 columnId, const std::shared_ptr<IChunkedArray>& arr) {
        YDB_LOG_VERIFY_OR_THROW(ColumnsData.emplace(columnId, arr).second);
    }

    bool HasColumn(const ui32 columnId) const {
        return ColumnsData.contains(columnId);
    }

    const std::shared_ptr<IChunkedArray>& GetAccessorVerified(const ui32 columnId) const {
        auto it = ColumnsData.find(columnId);
        YDB_LOG_VERIFY_OR_THROW(it != ColumnsData.end(),
            {"id", columnId});
        return it->second;
    }

    TPartialColumnsData ApplyFilter(const TColumnFilter& filter) const {
        TPartialColumnsData result;
        for (auto&& i : ColumnsData) {
            YDB_LOG_VERIFY_OR_THROW(result.ColumnsData.emplace(i.first, filter.Apply(i.second)).second);
        }
        return result;
    }
    TPartialColumnsData Slice(const ui32 offset, const ui32 count) const {
        TPartialColumnsData result;
        for (auto&& i : ColumnsData) {
            YDB_LOG_VERIFY_OR_THROW(result.ColumnsData.emplace(i.first, i.second->ISlice(offset, count)).second);
        }
        return result;
    }
};

class TSubColumnsPartialArray: public IChunkedArray {
public:
    using TPendingPaths = THashMap<TString, bool>;

    struct TPath {
        TString Name;
        bool IsColumn;
        bool HasData;
    };

private:
    using TBase = IChunkedArray;
    using TSubColumnsHeader = NSubColumns::TSubColumnsHeader;
    const TSubColumnsHeader Header;
    TPartialColumnsData PartialColumnsData;
    std::optional<NSubColumns::TOthersData> OthersData;
    NSubColumns::TSettings Settings;
    TString StoreOthersString;
    std::shared_ptr<const TPendingPaths> PendingPaths;

    virtual void DoVisitValues(const TValuesSimpleVisitor& /*visitor*/) const override {
        YDB_LOG_VERIFY_OR_THROW(false);
    }

protected:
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

    virtual TLocalDataAddress DoGetLocalData(
        const std::optional<TCommonChunkAddress>& /*chunkCurrent*/, const ui64 /*position*/) const override {
        YDB_LOG_VERIFY_OR_THROW(false);
        return TLocalDataAddress(nullptr, 0, 0);
    }
    virtual std::optional<ui64> DoGetRawSize() const override {
        return std::nullopt;
    }
    virtual std::shared_ptr<IChunkedArray> DoApplyFilter(const TColumnFilter& filter) const override {
        std::optional<NSubColumns::TOthersData> others;
        if (OthersData) {
            others = OthersData->ApplyFilter(filter, Settings);
        }
        return std::make_shared<TSubColumnsPartialArray>(
            Header, PartialColumnsData.ApplyFilter(filter), std::move(others), GetDataType(), filter.GetFilteredCountVerified(), Settings,
            PendingPaths);
    }

    virtual std::shared_ptr<IChunkedArray> DoISlice(const ui32 offset, const ui32 count) const override {
        std::optional<NSubColumns::TOthersData> others;
        if (OthersData) {
            others = OthersData->Slice(offset, count, Settings);
        }
        return std::make_shared<TSubColumnsPartialArray>(
            Header, PartialColumnsData.Slice(offset, count), std::move(others), GetDataType(), count, Settings, PendingPaths);
    }

public:
    TSubColumnsPartialArray(TSubColumnsHeader&& header, const ui32 recordsCount, const std::shared_ptr<arrow::DataType>& dataType,
        const NSubColumns::TSettings& settings)
        : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
        , Header(std::move(header))
        , Settings(settings)
    {
    }

    virtual bool HasWholeDataVolume() const override {
        return false;
    }

    virtual bool HasSubColumnData(const TString& subColumnName) const override {
        if (!subColumnName) {
            return false;
        }
        return !NeedFetch(std::string_view(subColumnName.data(), subColumnName.size()));
    }

    static std::shared_ptr<TSubColumnsPartialArray> BuildEmpty(
        const std::shared_ptr<arrow::DataType>& dataType, const ui32 recordsCount, const NSubColumns::TSettings& settings) {
        return std::make_shared<TSubColumnsPartialArray>(TSubColumnsHeader::BuildEmpty(), recordsCount, dataType, settings);
    }

    const TSubColumnsHeader& GetHeader() const {
        return Header;
    }

    const NSubColumns::TSettings& GetSettings() const {
        return Settings;
    }

    TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> GetPathAccessor(
        const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const;

    std::optional<TPath> ResolvePath(const NSubColumns::TParsedJsonPath& parsedPath, bool onlyLoaded = false) const;
    const std::shared_ptr<const TPendingPaths>& GetPendingPaths() const;
    std::shared_ptr<TSubColumnsPartialArray> WithHeader(
        const TSubColumnsHeader& header, std::shared_ptr<const TPendingPaths> pendingPaths) const;
    void SetOthers(NSubColumns::TOthersData others);

    bool NeedFetch(const std::string_view colName) const {
        const auto jsonPath = NSubColumns::ToJsonPath(colName);
        auto pathResult = NSubColumns::ParseJsonPathAsSubcolumn(jsonPath);
        YDB_LOG_ENSURE(pathResult.IsSuccess(),
            {"column", colName},
            {"error", pathResult.GetErrorMessage()});
        const auto path = ResolvePath(*pathResult);
        return path && !path->HasData;
    }

    void AddColumn(const ui32 columnIndex, const std::shared_ptr<IChunkedArray>& arr) {
        PartialColumnsData.AddColumn(columnIndex, arr);
    }

    bool HasOthers() const {
        return !!OthersData;
    }

    void InitOthers(const TString& blob, const TChunkConstructionData& externalInfo, const std::shared_ptr<NArrow::TColumnFilter>& applyFilter,
        const bool deserialize);

    NSubColumns::TReadRange GetColumnReadRange(const ui32 colIndex) const {
        return Header.GetColumnReadRange(colIndex);
    }

    TSubColumnsPartialArray(const TSubColumnsHeader& header, TPartialColumnsData&& columnsData,
        std::optional<NSubColumns::TOthersData>&& othersData, const std::shared_ptr<arrow::DataType>& dataType, const ui32 recordsCount,
        const NSubColumns::TSettings& settings, std::shared_ptr<const TPendingPaths> pendingPaths = nullptr)
        : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
        , Header(header)
        , PartialColumnsData(std::move(columnsData))
        , OthersData(std::move(othersData))
        , Settings(settings)
        , PendingPaths(std::move(pendingPaths))
    {
    }

    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 /*index*/) const override {
        return nullptr;
    }
};

}   // namespace NKikimr::NArrow::NAccessor
