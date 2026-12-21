#include "dump_impl.h"

#include <ydb/library/backup/backup.h>
#include <ydb/library/backup/backup_impl.h>
#include <ydb/library/backup/util.h>
#include <ydb/public/lib/ydb_cli/common/normalize_path.h>
#include <ydb/public/lib/ydb_cli/dump/util/util.h>

#include <util/generic/algorithm.h>
#include <util/string/split.h>

namespace NYdb::NDump {

TDumpClient::TDumpClient(const TDriver& driver, const std::shared_ptr<TLog>& log)
    : Driver(driver)
    , Log(log)
{
}

TDumpResult TDumpClient::Dump(const TString& dbPath, const TString& fsPath, const TDumpSettings& settings) {
    if (dbPath.empty() || AnyOf(StringSplitter(dbPath).Split('/'), [](TStringBuf part) { return part == ".."; })) {
        return Result<TDumpResult>(EStatus::BAD_REQUEST, "Dump source must not be empty or contain '..' path components");
    }
    try {
        NBackup::SetLog(Log);
        TString source = dbPath;
        TString database = settings.Database_;
        TMaybe<TString> exclusionSource;
        if ((database.empty() && dbPath.StartsWith('/')) || database == "/") {
            // Before absolute sources were preserved, the iterator received this path.
            const TString legacySource = dbPath.StartsWith('/') ? RelPathFromAbsolute(database, dbPath) : dbPath;
            if (NConsoleClient::NormalizePath(legacySource) == ".") {
                // "." listed the driver database, not the virtual cluster root.
                database = TString(Driver.GetConfig().GetDatabase());
                source = "/";
                exclusionSource = ".";
            } else {
                exclusionSource = legacySource;
            }
        } else if (dbPath == "/") {
            source = RelPathFromAbsolute(database, dbPath);
        } else if (database.empty()) {
            database = TString(Driver.GetConfig().GetDatabase());
        }
        NBackup::NPrivate::BackupFolder(
            Driver,
            database,
            source,
            exclusionSource,
            fsPath,
            settings.ExclusionPatterns_,
            settings.SchemaOnly_,
            settings.UseConsistentCopyTable(),
            settings.AvoidCopy_,
            settings.SavePartialResult_,
            settings.PreservePoolKinds_,
            settings.Ordered_);
        return Result<TDumpResult>();
    } catch (NBackup::TYdbErrorException& e) {
        return TDumpResult(std::move(e.Status));
    } catch (const yexception& e) {
        return Result<TDumpResult>(EStatus::INTERNAL_ERROR, e.what());
    }
}

TDumpResult TDumpClient::DumpCluster(const TString& fsPath) {
    try {
        NBackup::SetLog(Log);
        NBackup::BackupCluster(Driver, fsPath);
        return Result<TDumpResult>();
    } catch (NBackup::TYdbErrorException& e) {
        return TDumpResult(std::move(e.Status));
    } catch (const yexception& e) {
        return Result<TDumpResult>(EStatus::INTERNAL_ERROR, e.what());
    }
}

TDumpResult TDumpClient::DumpDatabase(const TString& database, const TString& fsPath) {
    try {
        NBackup::SetLog(Log);
        NBackup::BackupDatabase(Driver, database, fsPath);
        return Result<TDumpResult>();
    } catch (NBackup::TYdbErrorException& e) {
        return TDumpResult(std::move(e.Status));
    } catch (const yexception& e) {
        return Result<TDumpResult>(EStatus::INTERNAL_ERROR, e.what());
    }
}

} // NYdb::NDump
