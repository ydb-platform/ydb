#include "accessor.h"
#include "constructor.h"

#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/formats/arrow/accessor/composite_serial/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

namespace {

TConclusionStatus ValidateSettings(const TSettings& settings) {
    if (!settings.IsDenseEncodingVersionSupported()) {
        return TConclusionStatus::Fail(
            TStringBuilder{} << "unsupported dense encoding version " << settings.GetDenseEncodingVersionResolved()
                             << "; maximum supported version is " << GetMaxDenseEncodingVersion());
    }
    return TConclusionStatus::Success();
}

}   // namespace

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoConstructDefault(const TChunkConstructionData& externalInfo) const {
<<<<<<< HEAD
    AFL_VERIFY(externalInfo.GetDefaultValue() == nullptr);
=======
    YDB_LOG_VERIFY_OR_THROW(externalInfo.GetDefaultValue() == nullptr);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return std::make_shared<TSubColumnsArray>(externalInfo.GetColumnType(), externalInfo.GetRecordsCount(), Settings);
}

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoDeserializeFromString(
    const TString& originalData, const TChunkConstructionData& externalInfo) const {
    if (auto conclusion = ValidateSettings(Settings); conclusion.IsFail()) {
        return conclusion;
    }
    auto headerConclusion = TSubColumnsHeader::ReadHeader(originalData, externalInfo);
    if (headerConclusion.IsFail()) {
        return headerConclusion;
    }
    ui32 currentIndex = headerConclusion->GetHeaderSize();
    const auto& proto = headerConclusion->GetAddressesProto();

    std::shared_ptr<TGeneralContainer> columnKeysContainer;
    {
        std::vector<std::shared_ptr<IChunkedArray>> columns;
        auto schema = headerConclusion->GetColumnStats().BuildColumnsSchema();
<<<<<<< HEAD
        AFL_VERIFY(headerConclusion->GetColumnStats().GetColumnsCount() == (ui32)proto.GetKeyColumns().size())(
                                                                             "schema", headerConclusion->GetColumnStats().GetColumnsCount())(
                                                                             "proto", proto.GetKeyColumns().size());
=======
        YDB_LOG_VERIFY_OR_THROW(headerConclusion->GetColumnStats().GetColumnsCount() == (ui32)proto.GetKeyColumns().size(),
            {"schema", headerConclusion->GetColumnStats().GetColumnsCount()},
            {"proto", proto.GetKeyColumns().size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        for (ui32 i = 0; i < (ui32)proto.GetKeyColumns().size(); ++i) {
            std::shared_ptr<TColumnLoader> columnLoader =
                std::make_shared<TColumnLoader>(externalInfo.GetDefaultSerializer(),
                    headerConclusion->GetColumnStats().GetAccessorConstructor(i, Settings.GetEncodingParams()), schema->field(i), nullptr, 0);
            const TStringBuf columnBlob(originalData.data() + currentIndex, proto.GetKeyColumns(i).GetSize());
            auto additionalData = NArrow::NAccessor::BuildAdditionalAccessorData(proto.GetKeyColumns(i).GetAdditionalAccessorData());
            columns.emplace_back(std::make_shared<TDeserializeChunkedArray>(
                externalInfo.GetRecordsCount(), columnLoader, columnBlob, true, std::move(additionalData)));
            currentIndex += proto.GetKeyColumns(i).GetSize();
        }
        columnKeysContainer = std::make_shared<TGeneralContainer>(schema, std::move(columns));
    }
    TOthersData otherData = TOthersData::BuildEmpty();
    if (proto.GetOtherColumns().size() && proto.GetOtherRecordsCount()) {
<<<<<<< HEAD
        AFL_VERIFY(currentIndex < originalData.size());
=======
        YDB_LOG_VERIFY_OR_THROW(currentIndex < originalData.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        std::shared_ptr<TGeneralContainer> otherKeysContainer =
            BuildOthersContainer(TStringBuf(originalData.data() + currentIndex, headerConclusion->GetOthersSize()), proto, externalInfo, false)
                .DetachResult();
        currentIndex += headerConclusion->GetOthersSize();
        otherData = TOthersData(headerConclusion->GetOtherStats(), otherKeysContainer);
    }
    TColumnsData columnData(headerConclusion->GetColumnStats(), columnKeysContainer);
    auto result = std::make_shared<TSubColumnsArray>(
        std::move(columnData), std::move(otherData), externalInfo.GetColumnType(), externalInfo.GetRecordsCount(), Settings);
    result->StoreSourceString(originalData);
<<<<<<< HEAD
    AFL_VERIFY(currentIndex == originalData.size())("index", currentIndex)("size", originalData.size());
=======
    YDB_LOG_VERIFY_OR_THROW(currentIndex == originalData.size(),
        {"index", currentIndex},
        {"size", originalData.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return result;
}

NKikimrArrowAccessorProto::TConstructor TConstructor::DoSerializeToProto() const {
    NKikimrArrowAccessorProto::TConstructor result;
    *result.MutableSubColumns()->MutableSettings() = Settings.SerializeToProto();
    return result;
}

bool TConstructor::DoDeserializeFromProto(const NKikimrArrowAccessorProto::TConstructor& proto) {
    return Settings.DeserializeFromProto(proto.GetSubColumns().GetSettings());
}

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoConstruct(
    const std::shared_ptr<IChunkedArray>& originalData, const TChunkConstructionData& externalInfo) const {
    auto conclusion = NAccessor::TSubColumnsArray::Make(originalData, Settings, externalInfo.GetColumnType());
    if (conclusion.IsFail()) {
        return conclusion;
    }
    return conclusion.DetachResult();
}

TBlobWithAdditionalAccessorData TConstructor::DoSerializeToBlobAndMeta(
    const std::shared_ptr<IChunkedArray>& columnData, const TChunkConstructionData& externalInfo) const {
    const std::shared_ptr<TSubColumnsArray> arr = std::static_pointer_cast<TSubColumnsArray>(columnData);
    return { arr->SerializeToString(externalInfo), std::make_shared<TEmptyAdditionalData>() };
}

TConclusion<std::shared_ptr<TGeneralContainer>> TConstructor::BuildOthersContainer(const TStringBuf data,
    const NKikimrArrowAccessorProto::TSubColumnsAccessor& proto, const TChunkConstructionData& externalInfo, const bool deserialize) {
    std::vector<std::shared_ptr<IChunkedArray>> columns;
<<<<<<< HEAD
    AFL_VERIFY(TOthersData::GetSchema()->num_fields() == proto.GetOtherColumns().size())("proto", proto.GetOtherColumns().size())(
                                                           "schema", TOthersData::GetSchema()->num_fields());
=======
    YDB_LOG_VERIFY_OR_THROW(TOthersData::GetSchema()->num_fields() == proto.GetOtherColumns().size(),
        {"proto", proto.GetOtherColumns().size()},
        {"schema", TOthersData::GetSchema()->num_fields()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto schema = TOthersData::GetSchema();
    ui32 currentIndex = 0;
    for (ui32 i = 0; i < (ui32)proto.GetOtherColumns().size(); ++i) {
        std::shared_ptr<TColumnLoader> columnLoader = std::make_shared<TColumnLoader>(
            externalInfo.GetDefaultSerializer(), std::make_shared<NPlain::TConstructor>(), schema->field(i), nullptr, 0);
        if (deserialize) {
            columns.emplace_back(columnLoader->ApplyVerified(
                TString(data.data() + currentIndex, proto.GetOtherColumns(i).GetSize()), proto.GetOtherRecordsCount()));
        } else {
            columns.emplace_back(std::make_shared<TDeserializeChunkedArray>(
                proto.GetOtherRecordsCount(), columnLoader, TStringBuf(data.data() + currentIndex, proto.GetOtherColumns(i).GetSize()), true));
        }
        currentIndex += proto.GetOtherColumns(i).GetSize();
    }
    return std::make_shared<TGeneralContainer>(schema, std::move(columns));
}

TConclusion<std::shared_ptr<TSubColumnsPartialArray>> TConstructor::BuildPartialReader(
    const TString& originalData, const TChunkConstructionData& externalInfo, const TSettings& settings) {
    if (auto conclusion = ValidateSettings(settings); conclusion.IsFail()) {
        return conclusion;
    }
    auto headerConclusion = TSubColumnsHeader::ReadHeader(originalData, externalInfo);
    if (headerConclusion.IsFail()) {
        return headerConclusion;
    }
    return std::make_shared<TSubColumnsPartialArray>(
        headerConclusion.DetachResult(), externalInfo.GetRecordsCount(), externalInfo.GetColumnType(), settings);
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
