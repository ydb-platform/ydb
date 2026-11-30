#include "pool_plan.h"

#include <contrib/libs/re2/re2/re2.h>
#include <ydb/core/base/path.h>

namespace NKikimr::NKqp {
namespace {

// Ограничиваем первую версию теми SELECT, для которых роли обеих таблиц
// однозначны и все выходные колонки имеют явный квалификатор.
const RE2& SimpleJoin() {
    static const std::string id = R"((?:[a-z_]\w*|`[a-z_]\w*`))";
    static const std::string column = id + R"(\s*\.\s*)" + id;
    static const std::string projection = column + R"((?:\s+AS\s+)" + id + ")?";
    // The PostgreSQL FDW uses _temp/_pool_<number> for local pools and _temp/_pool_<UUIDv4> for shared pools.
    // An MVP using an unmodified FDW could recognize these paths in FROM and JOIN to look up a plan template.
    // KQP would still check the schema for each table before reusing the template.
    // The current matcher requires a ydb_pg_pool_v1 marker before each path.
    static const std::string relation =
        R"(/\*ydb_pg_pool_v1:([01])\*/`((?:/[a-z0-9_-]+)*/_temp/[a-z0-9_-]+|_temp/[a-z0-9_-]+)`\s+AS\s+)" + id;
    static const std::string order = column + R"((?:\s+(?:ASC|DESC))?)";
    static const RE2 pattern("(?i)SELECT\\s+" + projection + "(?:\\s*,\\s*" + projection + ")*"
        + R"(\s+FROM\s+)" + relation + R"(\s+(?:INNER\s+)?JOIN\s+)" + relation
        + R"(\s+ON\s*\(*\s*)" + column + R"(\s*=\s*)" + column + R"(\s*\)*(?:\s+ORDER\s+BY\s+)" + order + "(?:\\s*,\\s*" + order + ")*)?\\s*;?\\s*");
    return pattern;
}

} // namespace

std::optional<TPoolPlanKey> ExtractPoolPlanKey(const TString& query) {
    if (query.size() > 65536 || !query.Contains("/*ydb_pg_pool_v1:")) {
        return {};
    }
    re2::StringPiece body(query.data(), query.size());
    static const RE2 whitespace(R"(\s*)");
    RE2::Consume(&body, whitespace);

    static const RE2 tablePrefix(R"sql((?i)PRAGMA\s+TablePathPrefix\s*=\s*"((?:/+[a-z0-9_-]+)+/*)"\s*;\s*)sql");
    re2::StringPiece prefix;
    RE2::Consume(&body, tablePrefix, &prefix);
    // Эти настройки отправляет BuildFullQuery. Пролог целиком остаётся в ключе.
    static const RE2 option(R"sql((?i)PRAGMA\s+(?:config\.flags\(\s*"DecimalCommonTypeConversionMode"\s*,\s*"with_common_type_fixup"\s*\)|ydb\.(?:OptFallbackToLegacyOptimizer|EnableNewRBOPhysicalStagePeephole)\s*=\s*(?:'true'|"true"|"false"))\s*;\s*)sql");
    while (RE2::Consume(&body, option)) {
    }

    re2::StringPiece firstSlot, left, secondSlot, right;
    if (!RE2::FullMatch(body, SimpleJoin(), &firstSlot, &left, &secondSlot, &right) || firstSlot != "0") {
        return {};
    }
    TPoolPlanKey key;
    const char* pos = query.data();
    for (const auto& path : {left, right}) {
        TString name;
        if (path.front() != '/') {
            if (prefix.empty()) {
                return {};
            }
            name.assign(prefix.data(), prefix.size());
            if (name.back() != '/') {
                name += '/';
            }
        }
        name.append(path.data(), path.size());
        name = CanonizePath(name);
        if (key.Paths.empty() || key.Paths.front() != name) {
            key.Paths.push_back(std::move(name));
        }
        key.Text.append(pos, path.data() - pos);
        key.Text += key.Paths.size() == 1 ? "table_1" : "table_2";
        pos = path.data() + path.size();
    }
    if ((key.Paths.size() == 1) != (secondSlot == "0")) {
        return {};
    }
    key.Text.append(pos, query.data() + query.size() - pos);
    return key;
}

} // namespace NKikimr::NKqp
