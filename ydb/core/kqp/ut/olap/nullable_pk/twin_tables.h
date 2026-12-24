#pragma once

#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <optional>
#include <vector>

namespace NKikimr::NKqp::NNullablePk {

struct TOptions {
    // SIMPLE is the default of the KQP tests, TRIVIAL the production default, PLAIN the reader EXPORT uses.
    TString Reader = "SIMPLE";
    bool AllowNullableKeys = true;
    std::optional<bool> IntervalTreeForMetadataSelect;
    std::optional<ui64> LimitSortedStartInFlight;
};

// A row table and column tables with the same schema, which the tests keep at the same data.
struct TTwins {
    TString Row;
    std::vector<TString> Column;

    std::vector<TString> All() const;
};

// Nullable key columns in column tables must behave as in row tables, so the row table is the oracle: every statement
// runs on both kinds and the results must be equal. In a statement `$T` stands for the table.
// Background compaction is off until Compact() is called, so every committed write stays a portion of its own.
class TTwinTables {
private:
    NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> Controller;
    TTestHelper Helper;
    NYdb::NQuery::TQueryClient Client;

    struct TSelected {
        bool Success = false;
        TString Yson;
        TString Issues;
    };

    TSelected TrySelect(const TString& sql, const NYdb::TParams* params);

public:
    explicit TTwinTables(const TOptions& options = {});

    TKikimrRunner& GetKikimr() {
        return Helper.GetKikimr();
    }

    TTestHelper& GetHelper() {
        return Helper;
    }

    NYdb::NQuery::TQueryClient& GetClient() {
        return Client;
    }

    NYDBTest::NColumnShard::TController& GetController() {
        return *Controller.operator->();
    }

    static TString For(const TString& sqlTemplate, const TString& path);

    void Ddl(const TString& sql);
    NYdb::NQuery::TExecuteQueryResult Run(const TString& sql);
    // The first result set of a query that must succeed.
    TString Select(const TString& sql);

    // Creates `/Root/<name>_ds` and, for every shards count, `/Root/<name>_cs<count>` hashed by hashColumns.
    TTwins Create(const TString& name, const TString& columnsAndKey, const TString& hashColumns, const std::vector<ui32>& shardCounts = { 1 });

    // Every table must accept the statement.
    void Write(const TTwins& twins, const TString& sqlTemplate);
    // Every table must reject the statement, with a message that has the given part.
    void WriteFails(const TTwins& twins, const TString& sqlTemplate, const TString& messagePart = {});

    // Column tables must answer every query as the row table does. Rows are compared in order, so a query needs an
    // ORDER BY that fixes it. The pragmas are prepended for column tables only. Reports all differences at once.
    void CheckSame(const TTwins& twins, const std::vector<TString>& queries, const TString& pragmas = {}, const TString& stage = {},
        const NYdb::TParams* params = nullptr);
    void CheckSame(const TTwins& twins, const TString& query, const TString& pragmas = {}, const TString& stage = {});

    // Every table, the row one included, must answer exactly this.
    void Expect(const TTwins& twins, const TString& sqlTemplate, const TString& expectedYson, const TString& pragmas = {});

    ui64 CountPortions(const TString& path);
    // Merges the portions of every column table until none of them intersect.
    void Compact(const TTwins& twins);
    // Restarts the shards of every column table and waits until they answer again.
    void Reboot(const TTwins& twins);
};

// Declares the tests <Name>Simple, <Name>Trivial and <Name>Plain, which call check(<reader class name>).
#define Y_UNIT_TEST_FOR_READERS(Name, check) \
    Y_UNIT_TEST(Name##Simple) {              \
        check("SIMPLE");                     \
    }                                        \
    Y_UNIT_TEST(Name##Trivial) {             \
        check("TRIVIAL");                    \
    }                                        \
    Y_UNIT_TEST(Name##Plain) {               \
        check("PLAIN");                      \
    }

}   // namespace NKikimr::NKqp::NNullablePk
