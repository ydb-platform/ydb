#include "workload_manager.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <util/generic/yexception.h>
#include <ydb/library/sql_identifier/sql_identifier.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

#include <util/stream/str.h>
#include <util/string/cast.h>

namespace NKikimr::NBackup {
namespace {

class TCreateQuery {
public:
    TCreateQuery(TStringBuf kind, const TString& name) {
        Sql << "CREATE RESOURCE POOL " << kind << QuoteYqlIdentifier(name) << " WITH (\n";
    }

    void Add(TStringBuf key, const TString& value) {
        if (HasProperties) {
            Sql << ",\n";
        }
        HasProperties = true;
        Sql << "    " << key << " = ";
        NYql::EscapeArbitraryAtom(value, '\'', &Sql);
    }

    TString Finish() {
        Sql << "\n);\n";
        return Sql.Str();
    }

private:
    TStringStream Sql;
    bool HasProperties = false;
};

} // namespace

TString BuildResourcePoolQuery(const NKikimrSchemeOp::TResourcePoolDescription& pool) {
    TCreateQuery query("", pool.GetName());
    const auto& properties = pool.GetProperties().GetProperties();
    // Preserve the effective settings exposed by .sys/resource_pools.
    for (const char* key : {"concurrent_query_limit", "queue_size", "database_load_cpu_threshold",
            "resource_weight", "total_cpu_limit_percent_per_node", "query_cpu_limit_percent_per_node",
            "query_memory_limit_percent_per_node", "total_memory_limit_percent_per_node",
            "total_cpu_guarantee_percent_per_node"}) {
        const auto it = properties.find(key);
        query.Add(key, it == properties.end() ? TString("-1") : it->second);
    }
    return query.Finish();
}

void BuildClassifierQueries(const Ydb::ResultSet& result, THashMap<TString, TString>& queries) {
    Y_ENSURE(!result.truncated(), "Truncated resource pool classifier definitions");
    THashMap<TString, int> columns;
    for (int i = 0; i < result.columns_size(); ++i) {
        columns.emplace(result.columns(i).name(), i);
    }
    for (const auto& row : result.rows()) {
        Y_ENSURE(row.items_size() == result.columns_size(), "Incomplete classifier definition");
        const auto& name = row.items(columns.at("Name"));
        const auto& rank = row.items(columns.at("Rank"));
        Y_ENSURE(name.has_text_value() && rank.has_int64_value(), "Classifier name or rank missing");
        TCreateQuery query("CLASSIFIER ", name.text_value());
        query.Add("rank", ToString(rank.int64_value()));
        for (const auto& [column, setting] : {std::pair{"MemberName", "member_name"}, {"ResourcePool", "resource_pool"},
                {"HasAppName", "has_app_name"}, {"Action", "action"}, {"HasFullScan", "has_full_scan"}, {"HasPath", "has_path"}}) {
            if (const auto* index = columns.FindPtr(column)) {
                const auto& value = row.items(*index);
                if (!value.has_null_flag_value()) {
                    Y_ENSURE(value.has_text_value(), "Invalid classifier column " << column);
                    query.Add(setting, value.text_value());
                }
            }
        }
        if (const auto* index = columns.FindPtr("HasStream")) {
            const auto& stream = row.items(*index);
            if (!stream.has_null_flag_value()) {
                Y_ENSURE(stream.has_bool_value(), "Invalid classifier HasStream");
                query.Add("has_stream", stream.bool_value() ? "true" : "false");
            }
        }
        queries.emplace(name.text_value(), query.Finish());
    }
}

} // namespace NKikimr::NBackup
