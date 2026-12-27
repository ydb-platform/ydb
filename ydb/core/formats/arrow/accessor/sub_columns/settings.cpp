#include "settings.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

ui32 GetMaxDenseEncodingVersion() {
    return 1;
}

TEncodingParams TEncodingParams::FromVersion(const ui32 version) {
    YDB_LOG_VERIFY_OR_THROW(version && version <= GetMaxDenseEncodingVersion(),
        {"version", version});
    return TEncodingParams{ .UseDenseEncoder = true };
}

TSettings::TColumnsDistributor::EColumnType TSettings::TColumnsDistributor::TakeAndDetect(const ui64 columnSize, const ui32 columnValuesCount) {
    if (!!PredSize) {
        YDB_LOG_VERIFY_OR_THROW(columnSize <= *PredSize,
            {"col", columnSize},
            {"pred", PredSize});
    }
    PredSize = columnSize;
    if (Settings.GetColumnsLimit() <= SeparatedCount) {
        return EColumnType::Other;
    }
    YDB_LOG_VERIFY_OR_THROW(SumSize >= CurrentColumnsSize,
        {"sum", SumSize},
        {"columns", CurrentColumnsSize});
    if (!SumSize || 1.0 * CurrentColumnsSize / SumSize < 1 - Settings.GetOthersAllowedFraction()) {
        CurrentColumnsSize += columnSize;
        ++SeparatedCount;
        return EColumnType::Separated;
    } else if (!RecordsCount || RecordsCount < Settings.GetSparsedDetectorKff() * columnValuesCount) {
        CurrentColumnsSize += columnSize;
        ++SeparatedCount;
        return EColumnType::Separated;
    }
    return EColumnType::Other;
}

NJson::TJsonValue TSettings::DebugJson() const {
    NJson::TJsonValue result = NJson::JSON_MAP;
    result.InsertValue("sparsed_detector_kff", SparsedDetectorKff);
    result.InsertValue("columns_limit", ColumnsLimit);
    result.InsertValue("memory_limit", ChunkMemoryLimit);
    result.InsertValue("others_allowed_fraction", OthersAllowedFraction);
    if (DictionaryUniqueFraction) {
        result.InsertValue("dictionary_unique_fraction", *DictionaryUniqueFraction);
    }
    if (EnableNativeColumns) {
        result.InsertValue("enable_native_columns", *EnableNativeColumns);
    }
    if (DenseEncodingVersion) {
        result.InsertValue("dense_encoding_version", *DenseEncodingVersion);
    }
    if (FormatVersion) {
        result.InsertValue("format_version", *FormatVersion);
    }
    result.InsertValue("data_extractor", DataExtractor->DebugJson());
    return result;
}

template <class TProto>
void TSettings::SerializeToProtoImpl(TProto& result) const {
    result.SetSparsedDetectorKff(SparsedDetectorKff);
    result.SetColumnsLimit(ColumnsLimit);
    result.SetChunkMemoryLimit(ChunkMemoryLimit);
    result.SetOthersAllowedFraction(OthersAllowedFraction);
    // These are set only when non-default, so an unset option (equivalent to its default)
    // is not persisted and not surfaced back by SHOW CREATE.
    if (DictionaryUniqueFraction) {
        result.SetDictionaryUniqueFraction(*DictionaryUniqueFraction);
    }
    if (EnableNativeColumns) {
        result.SetEnableNativeColumns(*EnableNativeColumns);
    }
    if (DenseEncodingVersion) {
        result.SetDenseEncodingVersion(*DenseEncodingVersion);
    }
    if (FormatVersion) {
        result.SetFormatVersion(*FormatVersion);
    }
    DataExtractor.SerializeToProto(*result.MutableDataExtractor());
}

template <class TProto>
bool TSettings::DeserializeFromProtoImpl(const TProto& proto) {
    SparsedDetectorKff = proto.GetSparsedDetectorKff();
    ColumnsLimit = proto.GetColumnsLimit();
    ChunkMemoryLimit = proto.GetChunkMemoryLimit();
    OthersAllowedFraction = proto.GetOthersAllowedFraction();
    if (proto.HasDictionaryUniqueFraction()) {
        DictionaryUniqueFraction = proto.GetDictionaryUniqueFraction();
    }
    if (proto.HasEnableNativeColumns()) {
        EnableNativeColumns = proto.GetEnableNativeColumns();
    }
    if (proto.HasDenseEncodingVersion()) {
        DenseEncodingVersion = proto.GetDenseEncodingVersion();
    }
    FormatVersion = proto.HasFormatVersion() ? std::optional<ui32>(proto.GetFormatVersion()) : std::nullopt;
    if (!IsFormatVersionSupported()) {
        return false;
    }
    if (!proto.HasDataExtractor()) {
        YDB_LOG_ENSURE(DataExtractor.Initialize(TJsonScanExtractor::GetClassNameStatic()));
    } else if (!DataExtractor.DeserializeFromProto(proto.GetDataExtractor())) {
        return false;
    }
    return true;
}

ui32 TSettings::GetFormatVersionResolved() const {
    return FormatVersion.value_or(1);
}

bool TSettings::IsFormatVersionSupported() const {
    const ui32 version = GetFormatVersionResolved();
    return version == 1 || version == 2;
}

NKikimrArrowAccessorProto::TConstructor::TSubColumns::TSettings TSettings::SerializeToProto() const {
    NKikimrArrowAccessorProto::TConstructor::TSubColumns::TSettings result;
    SerializeToProtoImpl(result);
    return result;
}

bool TSettings::DeserializeFromProto(const NKikimrArrowAccessorProto::TConstructor::TSubColumns::TSettings& proto) {
    return DeserializeFromProtoImpl(proto);
}

NKikimrArrowAccessorProto::TRequestedConstructor::TSubColumns::TSettings TSettings::SerializeToRequestedProto() const {
    NKikimrArrowAccessorProto::TRequestedConstructor::TSubColumns::TSettings result;
    SerializeToProtoImpl(result);
    return result;
}

bool TSettings::DeserializeFromRequestedProto(const NKikimrArrowAccessorProto::TRequestedConstructor::TSubColumns::TSettings& proto) {
    return DeserializeFromProtoImpl(proto);
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
