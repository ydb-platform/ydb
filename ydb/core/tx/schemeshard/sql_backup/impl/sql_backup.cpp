#include "factory.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/ydb_convert/external_data_source_description.h>
#include <ydb/core/ydb_convert/external_table_description.h>
#include <ydb/core/ydb_convert/replication_description.h>

#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_table_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/view_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <util/string/builder.h>

#include <utility>

namespace NKikimr::NSchemeShard::NSqlBackup {
namespace {

bool BuildViewScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    const TString& database,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasViewDescription()) {
        error = "Path description does not contain a description of View";
        return false;
    }

    const auto& viewDesc = pathDesc.GetViewDescription();
    NYql::TIssues issues;
    scheme = NYdb::NDump::BuildCreateViewQuery(
        viewDesc.GetName(),
        describeResult.GetPath(),
        viewDesc.GetQueryText(),
        database,
        database,
        issues
    );

    if (!scheme) {
        error = issues.ToString();
        return false;
    }
    return true;
}

bool BuildReplicationScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    const TString& database,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasReplicationDescription()) {
        error = "Path description does not contain a description of Async Replication";
        return false;
    }

    const auto& replicationDesc = pathDesc.GetReplicationDescription();
    Ydb::Replication::DescribeReplicationResult replicationDescResult;
    Ydb::StatusIds::StatusCode status;

    if (!FillReplicationDescription(replicationDescResult, replicationDesc, pathDesc.GetSelf(), status, error)) {
        return false;
    }

    if (!replicationDescResult.has_availability_period()) {
        replicationDescResult.mutable_availability_period()->mutable_duration()->set_seconds(
            AppData()->ReplicationConfig.GetConsumerAvailabilityPeriodSeconds());
    }

    scheme = NYdb::NDump::BuildCreateReplicationQuery(
        database, database, replicationDesc.GetName(),
        NYdb::NReplication::TReplicationDescription(replicationDescResult));

    return true;
}

bool BuildTransferScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    const TString& database,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasReplicationDescription()) {
        error = "Path description does not contain a description of transfer";
        return false;
    }

    const auto& replicationDesc = pathDesc.GetReplicationDescription();
    Ydb::Replication::DescribeTransferResult transferDescResult;
    Ydb::StatusIds::StatusCode status;

    if (!FillTransferDescription(transferDescResult, replicationDesc, pathDesc.GetSelf(), status, error)) {
        return false;
    }

    scheme = NYdb::NDump::BuildCreateTransferQuery(
        database, database, replicationDesc.GetName(),
        NYdb::NReplication::TTransferDescription(transferDescResult));

    return true;
}

bool BuildExternalDataSourceScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    const TString& database,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasExternalDataSourceDescription()) {
        error = "Path description does not contain a description of external data source";
        return false;
    }

    const auto& dataSourceDesc = pathDesc.GetExternalDataSourceDescription();
    Ydb::Table::DescribeExternalDataSourceResult dataSourceDescResult;

    FillExternalDataSourceDescription(dataSourceDescResult, dataSourceDesc, pathDesc.GetSelf());
    dataSourceDescResult.mutable_properties()->erase("REFERENCES");

    scheme = NYdb::NDump::BuildCreateExternalDataSourceQuery(dataSourceDescResult, database);

    return true;
}

bool BuildExternalTableScheme(
    const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
    TString& scheme,
    const TString& database,
    TString& error)
{
    const auto& pathDesc = describeResult.GetPathDescription();
    if (!pathDesc.HasExternalTableDescription()) {
        error = "Path description does not contain a description of external table";
        return false;
    }

    const auto& externalTableDesc = pathDesc.GetExternalTableDescription();
    Ydb::Table::DescribeExternalTableResult externalTableDescResult;
    Ydb::StatusIds::StatusCode status;

    if (!FillExternalTableDescription(externalTableDescResult, externalTableDesc, pathDesc.GetSelf(), status, error)) {
        return false;
    }

    scheme = NYdb::NDump::BuildCreateExternalTableQuery(database, database, externalTableDescResult);

    return true;
}

bool IsCreateViewQuery(const TString& query) {
    return query.Contains("CREATE VIEW");
}

bool IsCreateReplicationQuery(const TString& query) {
    return query.Contains("CREATE ASYNC REPLICATION");
}

bool IsCreateTransferQuery(const TString& query) {
    return query.Contains("CREATE TRANSFER");
}

bool IsCreateExternalDataSourceQuery(const TString& query) {
    return query.Contains("CREATE EXTERNAL DATA SOURCE");
}

bool IsCreateExternalTableQuery(const TString& query) {
    return query.Contains("CREATE EXTERNAL TABLE");
}

bool RewriteSqlQuery(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    const std::optional<TSecretPathResolver> secretPathResolver,
    NYql::TIssues& issues)
{
    const auto rewriteSecrets = [&] {
        const auto original = NYdb::NDump::GetSecretSettings(query);
        auto rewritten = original;
        // Use the database-root rewrite as the default. Match against the original
        // paths to find the resolved destinations of secrets selected for this import.
        NYdb::NDump::RewriteSecretSettings(rewritten, NYdb::NDump::GetDatabase(query), dbRestoreRoot);
        if (secretPathResolver) {
            for (size_t idx = 0; idx < original.size(); ++idx) {
                if (!NYdb::NDump::IsSchemaSecret(original[idx].Value)) {
                    continue;
                }
                auto destinationPath = (*secretPathResolver)(original[idx].Value, rewritten[idx].Value, issues);
                if (!destinationPath) {
                    return false;
                }
                rewritten[idx].Value = std::move(*destinationPath);
            }
        }
        return NYdb::NDump::RewriteQuerySecrets(query, rewritten, issues);
    };

    if (IsCreateViewQuery(query)) {
        return NYdb::NDump::RewriteCreateViewQuery(query, dbRestoreRoot, /* restoreRootIsDatabase */ true, dbPath, issues);
    } else if (IsCreateReplicationQuery(query)) {
        return rewriteSecrets() && NYdb::NDump::RewriteCreateAsyncReplicationQueryNoSecrets(query, dbRestoreRoot, dbPath, issues);
    } else if (IsCreateTransferQuery(query)) {
        return rewriteSecrets() && NYdb::NDump::RewriteCreateTransferQueryNoSecrets(query, dbRestoreRoot, dbPath, issues);
    } else if (IsCreateExternalDataSourceQuery(query)) {
        return rewriteSecrets() && NYdb::NDump::RewriteCreateExternalDataSourceQueryNoSecrets(query, dbPath, issues);
    } else if (IsCreateExternalTableQuery(query)) {
        return NYdb::NDump::RewriteCreateExternalTableQuery(query, dbRestoreRoot, dbPath, issues);
    }

    issues.AddIssue(TStringBuilder() << "unsupported create query: " << query);
    return false;
}

class TProvider final: public IProvider {
public:
    bool BuildScheme(
        const NKikimrScheme::TEvDescribeSchemeResult& describeResult,
        TString& scheme,
        const TString& database,
        TString& error) const override
    {
        switch (describeResult.GetPathDescription().GetSelf().GetPathType()) {
            case NKikimrSchemeOp::EPathTypeView:
                return BuildViewScheme(describeResult, scheme, database, error);
            case NKikimrSchemeOp::EPathTypeReplication:
                return BuildReplicationScheme(describeResult, scheme, database, error);
            case NKikimrSchemeOp::EPathTypeTransfer:
                return BuildTransferScheme(describeResult, scheme, database, error);
            case NKikimrSchemeOp::EPathTypeExternalDataSource:
                return BuildExternalDataSourceScheme(describeResult, scheme, database, error);
            case NKikimrSchemeOp::EPathTypeExternalTable:
                return BuildExternalTableScheme(describeResult, scheme, database, error);
            default:
                error = TStringBuilder() << "unsupported SQL object path type: "
                    << describeResult.GetPathDescription().GetSelf().GetPathType();
                return false;
        }
    }

    bool RewriteCreateQuery(
        TString& query,
        const TString& dbRestoreRoot,
        const TString& dbPath,
        NYql::TIssues& issues) const override
    {
        return RewriteSqlQuery(query, dbRestoreRoot, dbPath, /* secretPathResolver */ std::nullopt, issues);
    }

    bool RewriteCreateQuery(
        TString& query,
        const TString& dbRestoreRoot,
        const TString& dbPath,
        const TSecretPathResolver secretPathResolver,
        NYql::TIssues& issues) const override
    {
        return RewriteSqlQuery(query, dbRestoreRoot, dbPath, secretPathResolver, issues);
    }
};

} // anonymous namespace

IProvider* CreateProvider() {
    return new TProvider();
}

} // namespace NKikimr::NSchemeShard::NSqlBackup
