#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>

#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

#include <library/cpp/testing/unittest/registar.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>


namespace NKikimr {
namespace NKqp {

using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NSchemeShard;
using namespace Tests;
using namespace NYdb;
using namespace NYdb::NTable;


namespace {

using TRows = TVector<std::pair<TSerializedCellVec, TString>>;
using TRowTypes = TVector<std::pair<TString, Ydb::Type>>;

static void DoStartUploadTestRows(
        const Tests::TServer::TPtr& server,
        const TActorId& sender,
        const TString& database,
        const TString& tableName,
        Ydb::Type::PrimitiveTypeId typeId,
        bool uploadNull)
{
    auto& runtime = *server->GetRuntime();

    std::shared_ptr<TRows> rows(new TRows);
    auto types = std::make_shared<TRowTypes>();
    Ydb::Type type;
    type.set_type_id(typeId);
    types->emplace_back("key", type);
    types->emplace_back("value", type);
    auto makeCell = [&uploadNull](ui32 i) -> TCell {
        return uploadNull ? TCell(nullptr, 0) : TCell::Make(i);
    };
    for (ui32 i = 0; i < 32; i++) {
        auto key = TVector<TCell>{makeCell(i)};
        auto value = TVector<TCell>{makeCell(i)};
        TSerializedCellVec serializedKey(key);
        TString serializedValue = TSerializedCellVec::Serialize(value);
        rows->emplace_back(serializedKey, serializedValue);
    }

    auto actor = NTxProxy::CreateUploadRowsInternal(sender, database, tableName, types, rows);
    runtime.Register(actor);
}

static void DoWaitUploadTestRows(
        const Tests::TServer::TPtr& server,
        const TActorId& sender,
        Ydb::StatusIds::StatusCode expected)
{
    auto& runtime = *server->GetRuntime();

    auto ev = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, expected);
}

static void DoUploadTestRows(Tests::TServer::TPtr server, const TActorId& sender,
                             const TString& database, const TString& tableName,
                             Ydb::Type::PrimitiveTypeId typeId,
                             Ydb::StatusIds::StatusCode expected, bool uploadNull)
{
    DoStartUploadTestRows(server, sender, database, tableName, typeId, uploadNull);
    DoWaitUploadTestRows(server, sender, expected);
}

struct TQueryResult {
    Ydb::StatusIds::StatusCode Status;
    NYql::TIssues Issues;
    TString Plan;
};

static TQueryResult ExecQuery(Tests::TServer::TPtr server, const TActorId& sender, const TString& sql) {
    auto& runtime = *server->GetRuntime();
    auto request = MakeSQLRequest(sql, true);
    request->Record.MutableRequest()->SetCollectStats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL);
    runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release()));
    auto ev = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(sender);

    TQueryResult result;
    result.Status = ev->Get()->Record.GetYdbStatus();
    NYql::IssuesFromMessage(ev->Get()->Record.GetResponse().GetQueryIssues(), result.Issues);
    result.Plan = ev->Get()->Record.GetResponse().GetQueryPlan();
    return result;
}

static void UploadRightRow(Tests::TServer::TPtr server, const TActorId& sender, TCell valueCell) {
    auto types = std::make_shared<TRowTypes>();
    Ydb::Type keyType;
    keyType.set_type_id(Ydb::Type::UINT32);
    Ydb::Type valueType;
    valueType.set_type_id(Ydb::Type::STRING);
    types->emplace_back("key", keyType);
    types->emplace_back("value", valueType);

    ui32 key = 1;
    TVector<TCell> keyCells{TCell::Make(key)};
    TVector<TCell> valueCells{valueCell};

    auto rows = std::make_shared<TRows>();
    rows->emplace_back(TSerializedCellVec(keyCells), TSerializedCellVec::Serialize(valueCells));

    auto& runtime = *server->GetRuntime();
    runtime.Register(NTxProxy::CreateUploadRowsInternal(sender, "/Root", "/Root/right", types, rows));
    auto ev = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, Ydb::StatusIds::SUCCESS);
}

static TString LookupQuery() {
    return R"(
        PRAGMA ydb.OptimizerHints = 'JoinType(l r Lookup)';
        SELECT r.value AS value
        FROM `/Root/left` AS l
        INNER JOIN `/Root/right` AS r
        ON l.fk = r.key
    )";
}

} // namespace

Y_UNIT_TEST_SUITE(KqpUserConstraint) {
    Y_UNIT_TEST_TWIN(KqpReadNull, UploadNull) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);

        TVector<NKikimr::TShardedTableOptions::TColumn> columns;
        columns.emplace_back("key", "Uint32", true, false);
        columns.emplace_back("value", "Uint32", false, true);
        auto opts = TShardedTableOptions()
            .Shards(4)
            .EnableOutOfOrder(false)
            .Columns(std::move(columns));

        CreateShardedTable(server, sender, "/Root", "table-1", std::move(opts));

        DoUploadTestRows(server, sender, "/Root", "/Root/table-1", Ydb::Type::UINT32, Ydb::StatusIds::SUCCESS, UploadNull);

        auto request = MakeSQLRequest("SELECT * FROM `/Root/table-1`", true);
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release()));
        auto ev = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(sender);

        if (UploadNull) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetYdbStatus(), Ydb::StatusIds::INTERNAL_ERROR);
            NYql::TIssues issues;
            NYql::IssuesFromMessage(ev->Get()->Record.GetResponse().GetQueryIssues(), issues);
            UNIT_ASSERT(HasIssue(issues, NYql::TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION, [](const NYql::TIssue& issue) {
                return issue.GetMessage().Contains("got NULL from NOT NULL column");
            }));
        } else {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
        }
    }

    // Stream lookup does not check NOT NULL before GetCellValue(). A NULL cell becomes an empty
    // TUnboxedValue in a non-optional String slot. Metering then calls AsStringRef() and aborts.
    // A plain SELECT goes through the read actor and returns "got NULL from NOT NULL column" instead.
    Y_UNIT_TEST(KqpStreamLookupReadNullString) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableNotNullColumns(true);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);

        {
            TVector<NKikimr::TShardedTableOptions::TColumn> columns;
            columns.emplace_back("key", "Uint32", true, true);
            columns.emplace_back("fk", "Uint32", false, true);
            CreateShardedTable(server, sender, "/Root", "left", TShardedTableOptions()
                .Shards(1)
                .Columns(std::move(columns)));
        }
        {
            TVector<NKikimr::TShardedTableOptions::TColumn> columns;
            columns.emplace_back("key", "Uint32", true, true);
            columns.emplace_back("value", "String", false, true);
            CreateShardedTable(server, sender, "/Root", "right", TShardedTableOptions()
                .Shards(1)
                .Columns(std::move(columns)));
        }

        ExecSQL(server, sender, "UPSERT INTO `/Root/left` (key, fk) VALUES (1u, 1u);");

        TString ok = "ok";
        UploadRightRow(server, sender, TCell(ok.data(), ok.size()));

        {
            auto result = ExecQuery(server, sender, LookupQuery());
            UNIT_ASSERT_C(result.Status == Ydb::StatusIds::SUCCESS,
                TStringBuilder() << result.Issues.ToString() << "\nplan:\n" << result.Plan);
            UNIT_ASSERT_C(result.Plan.Contains("Lookup"),
                TStringBuilder() << "query did not use stream lookup\nplan:\n" << result.Plan);
        }

        UploadRightRow(server, sender, TCell());

        auto result = ExecQuery(server, sender, LookupQuery());
        UNIT_ASSERT_C(false, TStringBuilder()
            << "expected abort in AsStringRef while metering a NULL NOT NULL string, got status "
            << static_cast<int>(result.Status)
            << " issues: " << result.Issues.ToString()
            << "\nplan:\n" << result.Plan);
    }

}
} // namespace NKqp
} // namespace NKikimr
