#include "sub_columns_fetching.h"

#include <ydb/core/base/appdata.h>

namespace NKikimr::NOlap::NReader::NCommon {

ui32 TColumnChunkRestoreInfo::GetHeaderPrefetchBytes() {
    ui32 result = 4096;
    if (HasAppData() && AppData()->ColumnShardConfig.HasSubColumnsHeaderPrefetchBytes()) {
        result = AppData()->ColumnShardConfig.GetSubColumnsHeaderPrefetchBytes();
    }
    YDB_LOG_VERIFY(result >= sizeof(ui32), {"subColumnsHeaderPrefetchBytes", result});
    return result;
}

}   // namespace NKikimr::NOlap::NReader::NCommon
