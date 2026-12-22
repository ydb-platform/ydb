#include "external_data_source_utils.h"
#include "query_utils.h"

#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/string/join.h>

#include <format>
#include <ranges>

namespace NYdb::NDump {

namespace {

std::string PropertyToString(const std::pair<TString, TString>& property) {
    const auto& [key, value] = property;
    return KeyValueToString(key, value);
}

}

TString BuildCreateExternalDataSourceQuery(
    const Ydb::Table::DescribeExternalDataSourceResult& description,
    const TString& db)
{
    return std::format(
        "{}\n"
        "-- database: \"{}\"\n"
        "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS {}\n"
        "WITH (\n"
        "{},\n"
        "{}"
        "{}\n"
        ");",
        EscapedSettingsHeader,
        db.c_str(),
        NKikimr::QuoteYqlIdentifier(description.self().name()).c_str(),
        KeyValueToString("SOURCE_TYPE", description.source_type()),
        KeyValueToString("LOCATION", description.location()),
        description.properties().empty()
            ? ""
            : std::string(",\n") +
                JoinSeq(",\n", std::views::transform(description.properties(), PropertyToString)).c_str()
    );
}

bool RewriteCreateExternalDataSourceQueryNoSecrets(
    TString& query,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    return RewriteCreateQuery(query, "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS `{}`", dbPath, issues);
}

bool RewriteCreateExternalDataSourceQuery(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    // Replace legacy unescaped object names before parsing the WITH clause.
    return RewriteCreateExternalDataSourceQueryNoSecrets(query, dbPath, issues)
        && RewriteQuerySecretsNoCheck(query, dbRestoreRoot, issues);
}

}
