#include "omit_backup.h"

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <string>

namespace NKikimr::NBackup {

bool IsChangefeedOmittedFromBackup(const Ydb::Table::ChangefeedDescription& changefeed) {
    // Continuous backup uses the internal Proto format, which has no public
    // ChangefeedFormat value. Older S3 exports contain these feeds without a format.
    const bool isContinuousBackup = changefeed.format() == Ydb::Table::ChangefeedFormat::FORMAT_UNSPECIFIED
        && TStringBuf(changefeed.name()).EndsWith("_continuousBackupImpl");
    return isContinuousBackup || IsOmittedFromBackup(changefeed.attributes())
        || changefeed.attributes().count(std::string(ASYNC_REPLICATION_ATTRIBUTE)) > 0;
}

} // namespace NKikimr::NBackup
