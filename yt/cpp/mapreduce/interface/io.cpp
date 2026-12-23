#include "io.h"

#include <yt/cpp/mapreduce/interface/logging/yt_log.h>

#include <util/string/cast.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

void LogTableReaderStatistics(ui64 rowCount, TMaybe<size_t> byteCount)
{
    YT_TLOG_DEBUG("Table reader finished")
        .With("RowCount", rowCount)
        .WithIf(byteCount.Defined(), "Size", byteCount.GetOrElse(0));
}

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
