#pragma once
#include "header.h"
#include "others_storage.h"
#include "read_layout.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/filter/filter.h>

#include <ydb/library/conclusion/verify/verify.h>

#include <variant>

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

    bool IsColumnEmpty(const ui32 columnId) const;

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
private:
    using TBase = IChunkedArray;
    using TSubColumnsHeader = NSubColumns::TSubColumnsHeader;

    struct TV2State {
        std::shared_ptr<const NSubColumns::NV2::TReadLayout> Layout;
        ui32 SourceRecordsCount;
        THashMap<ui32, NSubColumns::NV2::TSubColumnPayloadHeader> ColumnHeaders;
        std::optional<NSubColumns::NV2::TOthersPayloadHeader> OthersHeader;
    };

    using TReadState = std::variant<TSubColumnsHeader, TV2State>;
    TReadState ReadState;
    TPartialColumnsData PartialColumnsData;
    std::optional<NSubColumns::TOthersData> OthersData;
    NSubColumns::TSettings Settings;
    TString StoreOthersString;

    bool HasV2PathValues(const NSubColumns::NV2::TReadLayout::TPathAddress& address) const;
    TConclusionStatus ValidateV2BodyContext(const TChunkConstructionData& externalInfo, const std::shared_ptr<TColumnFilter>& applyFilter) const;
    TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> GetV2PathAccessor(
        const NSubColumns::TParsedJsonPath& parsedPath, ui32 recordsCount) const;

    TSubColumnsPartialArray(TReadState readState, TPartialColumnsData columnsData, std::optional<NSubColumns::TOthersData> othersData,
        const std::shared_ptr<arrow::DataType>& dataType, ui32 recordsCount, const NSubColumns::TSettings& settings);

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

    virtual std::shared_ptr<IChunkedArray> DoApplyFilter(const TColumnFilter& filter) const override;

    virtual std::shared_ptr<IChunkedArray> DoISlice(ui32 offset, ui32 count) const override;

public:
    TSubColumnsPartialArray(TSubColumnsHeader&& header, const ui32 recordsCount, const std::shared_ptr<arrow::DataType>& dataType,
        const NSubColumns::TSettings& settings)
        : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
        , ReadState(std::move(header))
        , Settings(settings)
    {
    }

    TSubColumnsPartialArray(std::shared_ptr<const NSubColumns::NV2::TReadLayout> layout, ui32 recordsCount,
        const std::shared_ptr<arrow::DataType>& dataType, const NSubColumns::TSettings& settings);

    bool IsSubColumnsV2() const {
        return std::holds_alternative<TV2State>(ReadState);
    }

    const NSubColumns::NV2::TReadLayout& GetReadLayout() const;
    const NSubColumns::NV2::TSubColumnPayloadHeader* GetColumnPayloadHeader(ui32 index) const;
    const NSubColumns::NV2::TOthersPayloadHeader* GetOthersPayloadHeader() const;
    TConclusionStatus InitColumnHeader(ui32 index, TStringBuf prefix);
    TConclusionStatus InitOthersHeader(TStringBuf prefix);
    TConclusionStatus InitColumnBody(ui32 index, const TString& body, const TChunkConstructionData& externalInfo,
        const std::shared_ptr<TColumnFilter>& applyFilter = nullptr);
    TConclusionStatus InitOthersBody(
        const TString& body, const TChunkConstructionData& externalInfo, const std::shared_ptr<TColumnFilter>& applyFilter = nullptr);
    TConclusion<std::shared_ptr<TSubColumnsPartialArray>> BuildDictionaryOnly(
        ui32 index, const TString& dictionaryBody, const TChunkConstructionData& sourceInfo) const;
    std::optional<NSubColumns::NV2::TReadLayout::TResolvedPath> ResolveV2Path(const NSubColumns::TParsedJsonPath& path) const;
    TConclusion<std::optional<NSubColumns::TResolvedPathMatch>> ResolveLegacyPath(const NSubColumns::TParsedJsonPath& path) const;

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
        YDB_LOG_VERIFY_OR_THROW(!IsSubColumnsV2());
        return std::get<TSubColumnsHeader>(ReadState);
    }

    const NSubColumns::TSettings& GetSettings() const {
        return Settings;
    }

    TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> GetPathAccessor(
        const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const;

    bool NeedFetch(std::string_view colName) const;

    void AddColumn(ui32 columnIndex, const std::shared_ptr<IChunkedArray>& arr);
    void AddOthers(NSubColumns::TOthersData data);

    bool HasOthers() const {
        return !!OthersData;
    }

    void InitOthers(const TString& blob, const TChunkConstructionData& externalInfo, const std::shared_ptr<NArrow::TColumnFilter>& applyFilter,
        const bool deserialize);

    NSubColumns::TReadRange GetColumnReadRange(const ui32 colIndex) const {
        if (IsSubColumnsV2()) {
            const auto& range = GetReadLayout().GetColumnReadRange(colIndex);
            return NSubColumns::TReadRange(range.Offset, range.Size);
        }
        return GetHeader().GetColumnReadRange(colIndex);
    }

    TSubColumnsPartialArray(const TSubColumnsHeader& header, TPartialColumnsData&& columnsData,
        std::optional<NSubColumns::TOthersData>&& othersData, const std::shared_ptr<arrow::DataType>& dataType, const ui32 recordsCount,
        const NSubColumns::TSettings& settings)
        : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
        , ReadState(header)
        , PartialColumnsData(std::move(columnsData))
        , OthersData(std::move(othersData))
        , Settings(settings)
    {
    }

    virtual std::shared_ptr<arrow::Scalar> DoGetScalar(const ui32 /*index*/) const override {
        return nullptr;
    }
};

}   // namespace NKikimr::NArrow::NAccessor
