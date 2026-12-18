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

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
