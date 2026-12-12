#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/stats.h>

class TDuration;

namespace Ydb {
    namespace TableStats {
        class QueryStats;
    }

    namespace Table {
        class QueryStatsCollection;
    }
}

namespace NYdb::inline Dev {

class TProtoAccessor;

namespace NScripting {

class TScriptingClient;
class TYqlResultPartIterator;

} // namespace NScripting

namespace NTable {

//! Selects the execution statistics collected by the Table Service.
enum class ECollectQueryStatsMode {
    None = 0,  // Stats collection is disabled
    Basic = 1, // Aggregated stats of reads, updates and deletes per table
    Full = 2,   // Add per-stage execution profile, query plan and query meta on top of Basic mode
    Profile = 3   // Detailed execution stats including stats for individual tasks and channels
};

//! Execution statistics returned by data queries, scan queries, and transaction commits.
using TQueryStats = NQuery::TExecStats;

//! Parses a statistics mode name. Returns an empty optional for an unrecognized name.
std::optional<ECollectQueryStatsMode> ParseQueryStatsMode(std::string_view statsMode);

//! Returns the textual name of the statistics collection mode.
std::string_view QueryStatsModeToString(ECollectQueryStatsMode statsMode);

} // namespace NTable
} // namespace NYdb
