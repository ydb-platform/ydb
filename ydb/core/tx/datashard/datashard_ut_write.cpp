#include "change_exchange.h"
#include "datashard_active_transaction.h"
#include "datashard_failpoints.h"
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common_tx.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/test_tli.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/services/services.pb.h>
#include "datashard_ut_common_kqp.h"

namespace NKikimr {

using namespace NKikimr::NDataShard;
using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NSchemeShard;
using namespace Tests;

Y_UNIT_TEST_SUITE(DataShardWrite) {

    constexpr i16 operator""_i16(unsigned long long val) { return static_cast<i16>(val); }
    constexpr i32 operator""_i32(unsigned long long val) { return static_cast<i32>(val); }
    constexpr ui32 operator""_ui32(unsigned long long val) { return static_cast<ui32>(val); }

    const TString expectedTableState = "key = 0, value = 1\nkey = 2, value = 3\nkey = 4, value = 5\n";

    std::tuple<TTestActorRuntime&, Tests::TServer::TPtr, TActorId> TestCreateServer(std::optional<TServerSettings> serverSettings = {}) {
        if (!serverSettings) {
            TPortManager pm;
            serverSettings = TServerSettings(pm.GetPort(2134));
            serverSettings->SetDomainName("Root").SetUseRealThreads(false);
        }

        Tests::TServer::TPtr server = new TServer(serverSettings.value());
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);

        return {runtime, server, sender};
    }

    std::pair<ui64, ui64> ReadImmediateTxCounters(TTestActorRuntime& runtime, ui64 shard) {
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shard, sender, new TEvTablet::TEvGetCounters(), 0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(sender);
        std::optional<ui64> all;
        std::optional<ui64> writes;
        for (const auto& counter : response->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            if (counter.GetName() == "DataShard/ImmediateTxInFly") {
                all = counter.GetValue();
            } else if (counter.GetName() == "DataShard/ImmediateWriteTxInFly") {
                writes = counter.GetValue();
            }
        }
        UNIT_ASSERT_C(all && writes, "Immediate transaction counters not found");
        return {*all, *writes};
    }

    Y_UNIT_TEST(ImmediateWriteTxInFly) {
        auto [runtime, server, sender] = TestCreateServer();
        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards.at(0);

        auto checkCounters = [&](ui64 expectedAll, ui64 expectedWrites) {
            const auto [all, writes] = ReadImmediateTxCounters(runtime, shard);
            UNIT_ASSERT_VALUES_EQUAL(all, expectedAll);
            UNIT_ASSERT_VALUES_EQUAL(writes, expectedWrites);
        };
        checkCounters(0, 0);

        // Keep writes active after admission to the pipeline, before execution.
        TBlockOperationsFailPoint::TGuard blockedWrites([shard](ui64 tabletId, ui64 txId) {
            return tabletId == shard && (txId == 100 || txId == 101);
        });
        for (ui64 txId : {100, 101}) {
            auto request = MakeWriteRequestOneKeyValue(txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, opts.Columns_, txId, txId);
            runtime.SendToPipe(shard, sender, request.release());
            runtime.WaitFor("active immediate write", [&] {
                return blockedWrites.size() == txId - 99;
            });
        }
        checkCounters(2, 2);

        blockedWrites.front().Unblock();
        blockedWrites.pop_front();
        WaitForWriteCompleted(runtime, sender);
        checkCounters(1, 1);

        blockedWrites.Disable();
        blockedWrites.Unblock();
        WaitForWriteCompleted(runtime, sender);
        checkCounters(0, 0);

        // A write that fails during execution must leave no active operation.
        auto duplicate = MakeWriteRequestOneKeyValue(102,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
            tableId, opts.Columns_, 100, 200);
        Write(runtime, sender, shard, std::move(duplicate),
            NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        checkCounters(0, 0);

        // The gauge must also start from zero after tablet initialization.
        RebootTablet(runtime, shard, sender);
        checkCounters(0, 0);
    }

    Y_UNIT_TEST(ImmediateWriteTxInFlyIgnoresReads) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        auto [runtime, server, sender] = TestCreateServer(settings);
        TDisableDataShardLogBatching disableLogBatching;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1",
            TShardedTableOptions().ExecutorCacheSize(1));
        const ui64 shard = shards.at(0);
        const auto tables = GetTablesByPathId(server, shard).first;
        const auto description = tables.at(tableId.PathId).GetDescription();
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 10)");
        CompactTable(runtime, shard, tableId, false);
        RebootTablet(runtime, shard, sender);
        runtime.SimulateSleep(TDuration::Seconds(1));

        // Keep a read active on a page fault. It must not prevent write draining.
        TBlockEvents<NSharedCache::TEvRequest> pages(runtime);
        auto read = GetBaseReadRequest(tableId, description, 1, NKikimrDataEvents::FORMAT_CELLVEC);
        AddKeyQuery(*read, {1});
        runtime.SendToPipe(shard, sender, read.release());
        runtime.WaitFor("read page fault", [&] { return !pages.empty(); });
        {
            const auto [all, writes] = ReadImmediateTxCounters(runtime, shard);
            UNIT_ASSERT_VALUES_EQUAL(all, 1);
            UNIT_ASSERT_VALUES_EQUAL(writes, 0);
        }

        pages.Stop().Unblock();
        const auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetRowsCount(), 1);
        const auto [all, writes] = ReadImmediateTxCounters(runtime, shard);
        UNIT_ASSERT_VALUES_EQUAL(all, 0);
        UNIT_ASSERT_VALUES_EQUAL(writes, 0);
    }

    Y_UNIT_TEST(ExecSQLUpsertImmediate) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        Cout << "========= Send immediate write =========\n";
        {
            ExecSQL(server, sender, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (0, 1);"));
            ExecSQL(server, sender, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (2, 3);"));
            ExecSQL(server, sender, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (4, 5);"));
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST(UpsertWithDefaults) {

        auto [runtime, server, sender] = TestCreateServer();

        // Define a table with different column types
        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint64", true, false},           // key (id=1)
                {"uint8_val", "Uint8", false, false},     // id=2
                {"uint16_val", "Uint16", false, false},   // id=3
                {"uint32_val", "Uint32", false, false},   // id=4
                {"uint64_val", "Uint64", false, false},   // id=5
            });

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        ui64 txId = 100;

        Cout << "========= Insert initial data =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3, 4, 5}; // all columns
            TVector<TCell> cells = {
                TCell::Make(ui64(1)),     // key = 1
                TCell::Make(ui8(2)),
                TCell::Make(ui16(3)),
                TCell::Make(ui32(4)),
                TCell::Make(ui64(5)),
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify initial data =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 2, uint16_val = 3, uint32_val = 4, uint64_val = 5\n");
        }

        Cout << "========= Upsert exist row with default values in columns 2, 3 =========\n";
        {
            TVector<ui32> columnIds = {1, 4, 5, 2, 3}; // key and numeric columns
            ui32 defaultFilledColumns = 2;

            TVector<TCell> cells = {
                TCell::Make(ui64(1)),    // key = 1
                TCell::Make(ui32(44)),
                TCell::Make(ui64(55)),
                TCell::Make(ui8(22)),
                TCell::Make(ui16(33)),

                TCell::Make(ui64(333)),    // key = 333
                TCell::Make(ui32(44)),
                TCell::Make(ui64(55)),
                TCell::Make(ui8(22)),
                TCell::Make(ui16(33))

            };

            auto result = UpsertWithDefaultValues(runtime, sender, shard, tableId, txId,
                                    NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, defaultFilledColumns);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify results =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 2, uint16_val = 3, uint32_val = 44, uint64_val = 55\n"
                "key = 333, uint8_val = 22, uint16_val = 33, uint32_val = 44, uint64_val = 55\n");
        }

        Cout << "========= Try replace with default values in columns 2, 3 (should fail) =========\n";
        {
            TVector<ui32> columnIds = {1, 4, 5, 2, 3};
            ui32 defaultFilledColumns = 2;
            TVector<TCell> cells = {
                TCell::Make(ui64(1)),    // key = 1
                TCell::Make(ui32(944)),
                TCell::Make(ui64(955)),
                TCell::Make(ui8(92)),
                TCell::Make(ui16(933))
            };

            auto request = MakeWriteRequest(txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE, tableId, columnIds, cells, defaultFilledColumns);
            auto result = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);

            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        Cout << "========= Verify results after fail operations =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 2, uint16_val = 3, uint32_val = 44, uint64_val = 55\n"
                "key = 333, uint8_val = 22, uint16_val = 33, uint32_val = 44, uint64_val = 55\n");
        }

        Cout << "========= Try upsert with default values in too much columns  (should fail) =========\n";
        {
            TVector<ui32> columnIds = {1, 4, 5, 2, 3};
            ui32 defaultFilledColumns = 9;
            TVector<TCell> cells = {
                TCell::Make(ui64(1)),    // key = 1
                TCell::Make(ui32(944)),
                TCell::Make(ui64(955)),
                TCell::Make(ui8(92)),
                TCell::Make(ui16(933))
            };

            auto result = UpsertWithDefaultValues(runtime, sender, shard, tableId, txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, defaultFilledColumns, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(AsyncIndexKeySizeConstraint) {
        auto [runtime, server, sender] = TestCreateServer();

        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "String", true, false},
                {"val1", "String", false, false},
                {"val2", "String", false, false},
                {"val3", "String", false, false}

            }).Indexes({{"by_val12", {"val1", "val2"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}});

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        ui64 txId = 100;

        auto bigString = TString(NLimits::MaxWriteKeySize + 1,  'a');
        auto halfBigString1 = TString(NLimits::MaxWriteKeySize / 2,  'a');
        auto halfBigString2 = TString(bigString.size() - halfBigString1.size(),  'a');

        Cout << "========= Insert normal data {sad, qwe, null} =========\n";
        {
            TVector<ui32> columnIds = {1, 2};
            TVector<TCell> cells = {
                TCell("sad"),
                TCell("qwe"),
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data =========\n";
        {
            auto expectedState = "key = sad\\0, val1 = qwe\\0, val2 = NULL, val3 = NULL\n";
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState, expectedState);
        }

        Cout << "========= Insert data with big string in index column =========\n";
        {
            TVector<ui32> columnIds = {1, 2};
            TVector<TCell> cells = {
                TCell("sad"),
                TCell("not qwe string"), // should not change
                TCell("asdasdg"),
                TCell(bigString.c_str(), bigString.size())
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().size(), 1);
            UNIT_ASSERT(result.GetIssues(0).message().Contains("Size of key in secondary index is more than 1049600"));
        }

        Cout << "========= Verify data (no changes should be) =========\n";
        {
            auto expectedState = "key = sad\\0, val1 = qwe\\0, val2 = NULL, val3 = NULL\n";
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState, expectedState);
        }

        Cout << "========= Insert initial data with half of threshold constraint in index column =========\n";
        {
            TVector<ui32> columnIds = {1, 2};
            TVector<TCell> cells = {
                TCell("sad"),
                TCell("qwe"),
                TCell("xyz"),
                TCell(halfBigString1.c_str(), halfBigString1.size())
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data =========\n";
        {
            auto expectedState = "key = sad\\0, val1 = qwe\\0, val2 = NULL, val3 = NULL\n"
                                                    "key = xyz\\0, val1 = " + halfBigString1 + ", val2 = NULL, val3 = NULL\n";
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState, expectedState);
        }

        Cout << "========= Upsert data with other half of threshold constraint in index column (should fail) =========\n";
        {
            TVector<ui32> columnIds = {1, 3};
            TVector<TCell> cells = {
                TCell("sad"),
                TCell("qwe"),
                TCell("xyz"),
                TCell(halfBigString2.c_str(), halfBigString2.size())
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().size(), 1);
            UNIT_ASSERT(result.GetIssues(0).message().Contains("Size of key in secondary index is more than 1049600"));
        }

        Cout << "========= Verify data =========\n";
        {
            auto expectedState = "key = sad\\0, val1 = qwe\\0, val2 = NULL, val3 = NULL\n"
                                                    "key = xyz\\0, val1 = " + halfBigString1 + ", val2 = NULL, val3 = NULL\n";
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState, expectedState);
        }

        Cout << "========= Upsert data with threshold constraint in index column and key column in sum (should fail) =========\n";
        {
            TVector<ui32> columnIds = {1, 2};
            TVector<TCell> cells = {
                TCell(halfBigString1.c_str(), halfBigString1.size()),
                TCell(halfBigString2.c_str(), halfBigString2.size())
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().size(), 1);
            UNIT_ASSERT(result.GetIssues(0).message().Contains("Size of key in secondary index is more than 1049600"));
        }

        Cout << "========= Verify data =========\n";
        {
            auto expectedState = "key = sad\\0, val1 = qwe\\0, val2 = NULL, val3 = NULL\n"
                                                    "key = xyz\\0, val1 = " + halfBigString1 + ", val2 = NULL, val3 = NULL\n";
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState, expectedState);
        }

        Cout << "========= Upsert data with threshold constraint for key in NOT index column =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3, 4};
            TVector<TCell> cells = {
                TCell("sad"),
                TCell("qwe"),
                TCell("zxc"),
                TCell(bigString.c_str(), bigString.size())
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data =========\n";
        {
            auto expectedState = "key = sad\\0, val1 = qwe\\0, val2 = zxc\\0, val3 = " + bigString + "\n"
                                                    "key = xyz\\0, val1 = " + halfBigString1 + ", val2 = NULL, val3 = NULL\n";
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState, expectedState);
        }

        return;
    }

    Y_UNIT_TEST(IncrementImmediate) {

        auto [runtime, server, sender] = TestCreateServer();

        // Define a table with different column types
        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint64", true, false},           // key (id=1)
                {"uint8_val", "Uint8", false, false},     // id=2
                {"uint16_val", "Uint16", false, false},   // id=3
                {"uint32_val", "Uint32", false, false},   // id=4
                {"uint64_val", "Uint64", false, false},   // id=5
                {"int8_val", "Int8", false, false},       // id=6
                {"int16_val", "Int16", false, false},     // id=7
                {"int32_val", "Int32", false, false},     // id=8
                {"int64_val", "Int64", false, false},     // id=9
                {"utf8_val", "Utf8", false, false},       // id=10 (not numeric)
                {"double_val", "Double", false, false}   // id=11 (not supported by increment)
            });

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        ui64 txId = 100;

        Cout << "========= Insert initial data =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}; // all columns
            TVector<TCell> cells = {
                TCell::Make(ui64(1)),     // key = 1
                TCell::Make(ui8(10)),     // uint8_val
                TCell::Make(ui16(100)),   // uint16_val
                TCell::Make(ui32(1000)),  // uint32_val
                TCell::Make(ui64(10000)), // uint64_val
                TCell::Make(i8(-10)),     // int8_val
                TCell::Make(i16(-50)),    // int16_val
                TCell::Make(i32(-500)),   // int32_val
                TCell::Make(i64(-5000)),  // int64_val
                TCell::Make("text"),      // utf8_val
                TCell::Make(3.14),        // double_val

                TCell::Make(ui64(3)),     // key = 3
                TCell::Make(ui8(15)),     // uint8_val
                TCell::Make(ui16(150)),   // uint16_val
                TCell::Make(ui32(1500)),  // uint32_val
                TCell::Make(ui64(15000)), // uint64_val
                TCell::Make(i8(-15)),     // int8_val
                TCell::Make(i16(-55)),    // int16_val
                TCell::Make(i32(-550)),   // int32_val
                TCell::Make(i64(-5500)),  // int64_val
                TCell::Make("othertext"), // utf8_val
                TCell::Make(3.15)         // double_val
            };

            auto result = Upsert(runtime, sender, shard, tableId, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells);

            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify initial data =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 10, uint16_val = 100, uint32_val = 1000, "
                "uint64_val = 10000, int8_val = -10, int16_val = -50, int32_val = -500, int64_val = -5000, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }

        Cout << "========= Increment numeric columns =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3, 4, 5, 6, 7, 8, 9}; // key and numerical columns
            TVector<TCell> increments = {
                TCell::Make(ui64(1)),    // key
                TCell::Make(ui8(5)),     // +5 to uint8_val
                TCell::Make(ui16(50)),   // +50 to uint16_val
                TCell::Make(ui32(500)),  // +500 to uint32_val
                TCell::Make(ui64(5000)), // +5000 to uint64_val
                TCell::Make(i8(5)),      // +5 to int8_val
                TCell::Make(i16(10)),    // +50 to int16_val
                TCell::Make(i32(100)),   // +100 to int32_val
                TCell::Make(i64(1000))   // +1000 to int64_val
            };

            auto result = Increment(runtime, sender, shard, tableId, txId,
                                  NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify increment results =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -5, int16_val = -40, int32_val = -400, int64_val = -4000, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }

        Cout << "========= Try increment several rows (one don't exist) =========\n";
        {
            TVector<ui32> columnIds = {1,2}; //key column and uint8_val column
            TVector<TCell> increments = {TCell::Make(ui64(7)), TCell::Make(ui8(3)), // id 7 don't exist
                                         TCell::Make(ui64(1)), TCell::Make(ui8(3))}; // id 1 exist

            auto result = Increment(runtime, sender, shard, tableId, txId,
                                  NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data changed after increments =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 18, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -5, int16_val = -40, int32_val = -400, int64_val = -4000, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }

        Cout << "========= Try increment utf-8 column (should fail) =========\n";
        {
            TVector<ui32> columnIds = {1, 10}; // id, utf8_val
            TVector<TCell> increments = {
                TCell::Make(ui64(1)),
                TCell::Make("new_text"),
            };

            auto result = Increment(runtime, sender, shard, tableId, txId++,
                                  NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        Cout << "========= Try increment double column (should fail) =========\n";
        {
            TVector<ui32> columnIds = {1, 11}; // id, double_val
            TVector<TCell> increments = {
                TCell::Make(ui64(1)),
                TCell::Make(double(1.0))
            };

            auto result = Increment(runtime, sender, shard, tableId, txId++,
                                  NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        Cout << "========= Verify data remains unchanged after failed increments =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 18, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -5, int16_val = -40, int32_val = -400, int64_val = -4000, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }

        Cout << "========= Try increment key columns =========\n";
        {
            TVector<ui32> columnIds = {1, 1}; // id, id
            TVector<TCell> increments = {
                TCell::Make(ui64(1)),
                TCell::Make(ui64(3))
            };

            auto result = Increment(runtime, sender, shard, tableId, txId++,
                                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments, NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        Cout << "========= Verify data remains unchanged =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 18, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -5, int16_val = -40, int32_val = -400, int64_val = -4000, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }

        Cout << "========= Try increment with overflow =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3, 4, 5, 6, 7, 8, 9}; // id, id
            TVector<TCell> increments = {
                TCell::Make(ui64(1)),                 // key
                TCell::Make(ui8(~0)),                 // +2^8 - 1
                TCell::Make(ui16(~0)),                // +2^16 - 1
                TCell::Make(ui32(~0)),                // +2^32 - 1
                TCell::Make(ui64(~0ll)),              // +2^64 - 1
                TCell::Make(i8(-((1 << 7) - 1))),     // - (2^7-1)
                TCell::Make(i16(-((1 << 15) - 1))),   // - (2^15-1)
                TCell::Make(i32(-((1 << 31) - 1))),   // - (2^31-1)
                TCell::Make(i64(-((1ll << 63) - 1)))  // - (2^63-1)
            };

            auto result = Increment(runtime, sender, shard, tableId, txId++,
                                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 17, uint16_val = 149, uint32_val = 1499, "
                "uint64_val = 14999, int8_val = 124, int16_val = 32729, int32_val = 2147483249, int64_val = 9223372036854771809, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }

        Cout << "========= Try increment no delta columns =========\n";
        {
            TVector<ui32> columnIds = {1}; // id
            TVector<TCell> increments = {TCell::Make(ui64(1))};

            auto result = Increment(runtime, sender, shard, tableId, txId++,
                                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint8_val = 17, uint16_val = 149, uint32_val = 1499, "
                "uint64_val = 14999, int8_val = 124, int16_val = 32729, int32_val = 2147483249, int64_val = 9223372036854771809, "
                "utf8_val = text\\0, double_val = 3.14\n"

                "key = 3, uint8_val = 15, uint16_val = 150, uint32_val = 1500, "
                "uint64_val = 15000, int8_val = -15, int16_val = -55, int32_val = -550, int64_val = -5500, "
                "utf8_val = othertext\\0, double_val = 3.15\n"
            );
        }
    }

    Y_UNIT_TEST(UpsertIncrement) {

        auto [runtime, server, sender] = TestCreateServer();

        // Define a table with different column types
        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint64", true, false},           // key (id=1)
                {"uint32_val", "Uint32", false, false},   // id=2
                {"uint64_val", "Uint64", false, false}    // id=3
            });

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        ui64 txId = 100;

        Cout << "========= Upsert a row using upsert-increment =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3}; // key and numeric columns
            TVector<TCell> increments = {
                TCell::Make(ui64(1)),    // key
                TCell::Make(ui32(500)),  // +500 to uint32_val
                TCell::Make(ui64(5000)), // +5000 to uint64_val
            };

            auto result = UpsertIncrement(runtime, sender, shard, tableId, txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify the inserted row =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint32_val = 500, uint64_val = 5000\n"
            );
        }

        Cout << "========= Try to insert a row and increment another row =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3}; // key column and uint8_val column
            TVector<TCell> increments = {
                TCell::Make(ui64(7)), TCell::Make(ui32(20)), TCell::Make(ui64(200)),  // id 7 don't exist
                TCell::Make(ui64(1)), TCell::Make(ui32(-30)), TCell::Make(ui64(-300)) // id 1 exists
            };

            auto result = UpsertIncrement(runtime, sender, shard, tableId, txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments);
            UNIT_ASSERT(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Verify data after increments =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);

            UNIT_ASSERT_STRINGS_EQUAL(tableState,
                "key = 1, uint32_val = 470, uint64_val = 4700\n"
                "key = 7, uint32_val = 20, uint64_val = 200\n"
            );
        }
    }

    Y_UNIT_TEST(UpsertIncrementPrecharge) {
        auto [runtime, server, sender] = TestCreateServer();

        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint64", true, false},           // key (id=1)
                {"uint32_val", "Uint32", false, false},   // id=2
                {"uint64_val", "Uint64", false, false}    // id=3
            });

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        ui64 txId = 100;

        Cout << "========= Upsert 1000 rows =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3}; // key and numeric columns
            TVector<TCell> increments;
            for (ui64 id = 1; id <= 1000; id++) {
                increments.push_back(TCell::Make(id));
                increments.push_back(TCell::Make(ui32(1)));
                increments.push_back(TCell::Make(ui64(1)));
            }
            auto result = UpsertIncrement(runtime, sender, shard, tableId, txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        Cout << "========= Compact and reboot to clear cache =========\n";
        CompactTable(runtime, shard, tableId, false);
        RebootTablet(runtime, shard, sender);
        runtime.SimulateSleep(TDuration::Seconds(1));

        auto getTabletNotReadyCount = [&]() -> ui64 {
            auto edge = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, edge, new TEvTablet::TEvGetCounters(),
                0, GetPipeConfigWithRetries());
            auto ev = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(edge);
            UNIT_ASSERT(ev);
            for (const auto& counter : ev->Get()->Record.GetTabletCounters().GetAppCounters().GetCumulativeCounters()) {
                if (counter.GetName() == "DataShard/TxTabletNotReady") {
                    return counter.GetValue();
                }
            }
            return 0;
        };

        ui64 notReadyBefore = getTabletNotReadyCount();

        Cout << "========= UPSERT_INCREMENT on rows 1, 500, 1000 =========\n";
        {
            TVector<ui32> columnIds = {1, 2, 3};
            TVector<TCell> increments = {
                TCell::Make(ui64(1)), TCell::Make(ui32(10)), TCell::Make(ui64(100)),
                TCell::Make(ui64(500)), TCell::Make(ui32(10)), TCell::Make(ui64(100)),
                TCell::Make(ui64(1000)), TCell::Make(ui32(10)), TCell::Make(ui64(100)),
            };

            auto result = UpsertIncrement(runtime, sender, shard, tableId, txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, increments);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        ui64 notReadyAfter = getTabletNotReadyCount();

        // Should have at most 1 TabletNotReady
        Cout << "TabletNotReady count after UPSERT_INCREMENT: " << (notReadyAfter - notReadyBefore) << "\n";
        UNIT_ASSERT_C(notReadyAfter - notReadyBefore <= 1, "Too many page faults: " << (notReadyAfter - notReadyBefore));
    }

    Y_UNIT_TEST_TWIN(ExecSQLUpsertPrepared, Volatile) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        runtime.GetAppData().FeatureFlags.SetEnableDataShardVolatileTransactions(Volatile);

        TShardedTableOptions opts;
        auto [shards1, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        auto [shards2, tableId2] = CreateShardedTable(server, sender, "/Root", "table-2", opts);

        Cout << "========= Send distributed write =========\n";
        {
            ExecSQL(server, sender, Q_(
                "UPSERT INTO `/Root/table-1` (key, value) VALUES (0, 1);"
                "UPSERT INTO `/Root/table-2` (key, value) VALUES (2, 3);"));
        }

        Cout << "========= Read tables =========\n";
        {
            auto tableState1 = ReadTable(server, shards1, tableId1);
            auto tableState2 = ReadTable(server, shards2, tableId2);
            UNIT_ASSERT_VALUES_EQUAL(tableState1, "key = 0, value = 1\n");
            UNIT_ASSERT_VALUES_EQUAL(tableState2, "key = 2, value = 3\n");
        }
    }

    Y_UNIT_TEST(UpsertImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;

        Cout << "========= Send immediate write =========\n";
        {
            const auto writeResult = Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStep(), 0);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST(UpsertImmediateManyColumns) {
        auto [runtime, server, sender] = TestCreateServer();

        auto opts = TShardedTableOptions().Columns({{"key64", "Uint64", true, false}, {"key32", "Uint32", true, false},
                                                    {"value64", "Uint64", false, false}, {"value32", "Uint32", false, false}, {"valueUtf8", "Utf8", false, false}});
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;

        Cout << "========= Send immediate upsert =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "key64 = 0, key32 = 1, value64 = 2, value32 = 3, valueUtf8 = String_4\n"
                                                 "key64 = 5, key32 = 6, value64 = 7, value32 = 8, valueUtf8 = String_9\n"
                                                 "key64 = 10, key32 = 11, value64 = 12, value32 = 13, valueUtf8 = String_14\n");
        }

        Cout << "========= Send immediate delete =========\n";
        {
            Delete(runtime, sender, shard, tableId, opts.Columns_, 1, ++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table with 1th row deleted =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "key64 = 5, key32 = 6, value64 = 7, value32 = 8, valueUtf8 = String_9\n"
                                                 "key64 = 10, key32 = 11, value64 = 12, value32 = 13, valueUtf8 = String_14\n");
        }
    }

    Y_UNIT_TEST(UpsertEmptyAndSingleRowWideMatrix) {
        auto [runtime, server, sender] = TestCreateServer();
        auto opts = TShardedTableOptions().Columns({{"key", "Uint32", true, false}});
        TString expected = "key = 0";
        for (ui32 i = 1; i <= 17; ++i) {
            const TString name = "value" + ToString(i);
            opts.Columns_.emplace_back(name, "Uint32", false, false);
            expected += ", " + name + " = " + ToString(i);
        }
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        Upsert(runtime, sender, shards.at(0), tableId, opts.Columns_, 0, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");

        Upsert(runtime, sender, shards.at(0), tableId, opts.Columns_, 1, 101, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), expected + "\n");
    }

    Y_UNIT_TEST(UpsertReorderedColumnsWithNulls) {
        auto [runtime, server, sender] = TestCreateServer();
        auto opts = TShardedTableOptions().Columns({
            {"key64", "Uint64", true, false},
            {"key32", "Uint32", true, false},
            {"value64", "Uint64", false, false},
            {"value32", "Uint32", false, false},
        });
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        const std::vector<ui32> columnIds = {1, 2, 4, 3};
        const std::vector<TCell> cells = {
            TCell::Make(ui64(1)), TCell::Make(ui32(1)), TCell(),              TCell(),
            TCell::Make(ui64(1)), TCell::Make(ui32(2)), TCell::Make(ui32(3)), TCell::Make(ui64(4)),
            TCell::Make(ui64(1)), TCell::Make(ui32(5)), TCell(),              TCell::Make(ui64(6)),
            TCell::Make(ui64(1)), TCell::Make(ui32(7)), TCell::Make(ui32(8)), TCell(),
        };
        Upsert(runtime, sender, shards.at(0), tableId, 100,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, columnIds, cells);

        const auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState,
            "key64 = 1, key32 = 1, value64 = NULL, value32 = NULL\n"
            "key64 = 1, key32 = 2, value64 = 4, value32 = 3\n"
            "key64 = 1, key32 = 5, value64 = 6, value32 = NULL\n"
            "key64 = 1, key32 = 7, value64 = NULL, value32 = 8\n");
    }

    Y_UNIT_TEST(WriteImmediateBadRequest) {
        auto [runtime, server, sender] = TestCreateServer();

        auto opts = TShardedTableOptions().Columns({
            {"key", "Utf8", true, true},
            {"value1", "Uint32", false, false},
            {"value2", "Uint32", false, true},
        });
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];

        auto prepareEvWrite = [&](
            NKikimrDataEvents::TEvWrite::TOperation::EOperationType opType,
            TSerializedCellMatrix matrix,
            const std::vector<ui32>& columnIds) {
            auto evWrite = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>(100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            ui64 payloadIndex = NKikimr::NEvWrite::TPayloadWriter<NKikimr::NEvents::TDataEvents::TEvWrite>(*evWrite).AddDataToPayload(matrix.ReleaseBuffer());
            evWrite->AddOperation(opType, tableId, columnIds, payloadIndex, NKikimrDataEvents::FORMAT_CELLVEC);
            return evWrite;
        };

        Cout << "========= Send immediate write with huge key=========\n";
        {
            TString hugeStringValue(NLimits::MaxWriteKeySize + 1, 'X');
            TSerializedCellMatrix matrix({TCell(hugeStringValue.c_str(), hugeStringValue.size()), TCell::Make(ui32(123))}, 1, 2);

            const auto writeResult = Write(
                runtime, sender, shard,
                prepareEvWrite(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, std::move(matrix), {1, 3}),
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetIssues().size(), 1);
            UNIT_ASSERT(writeResult.GetIssues(0).message().Contains("Row key size of 1049601 bytes is larger than the allowed threshold 1049600"));
        }

        Cout << "========= Send immediate write with OPERATION_UNSPECIFIED =========\n";
        {
            TString stringValue('X');
            TSerializedCellMatrix matrix({TCell(stringValue.c_str(), stringValue.size())}, 1, 1);

            auto evWrite = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>(100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            ui64 payloadIndex = NKikimr::NEvWrite::TPayloadWriter<NKikimr::NEvents::TDataEvents::TEvWrite>(*evWrite).AddDataToPayload(matrix.ReleaseBuffer());
            auto operation = evWrite->Record.AddOperations();
            operation->SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UNSPECIFIED);
            operation->SetPayloadFormat(NKikimrDataEvents::FORMAT_CELLVEC);
            operation->SetPayloadIndex(payloadIndex);
            operation->MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
            operation->MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
            operation->MutableTableId()->SetSchemaVersion(tableId.SchemaVersion);
            operation->MutableColumnIds()->Add(1);

            const auto writeResult = Write(runtime, sender, shards[0], std::move(evWrite), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetIssues().size(), 1);
            UNIT_ASSERT(writeResult.GetIssues(0).message().Contains("OPERATION_UNSPECIFIED operation is not supported now"));
        }

        Cout << "========= Send immediate write with NULL value for NOT NULL column=========\n";
        {
            TString stringValue("KEY");
            TSerializedCellMatrix matrix(
                {TCell(stringValue.data(), stringValue.size()), TCell()},
                1, 2);

            const auto writeResult = Write(
                runtime, sender, shard,
                prepareEvWrite(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, matrix, {1, 3}),
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetIssues().size(), 1);
            UNIT_ASSERT(writeResult.GetIssues(0).message().Contains("NULL value for NON NULL column"));
        }

        Cout << "========= Send immediate write without data for NOT NULL column=========\n";
        {
            TString stringValue("KEY");
            TSerializedCellMatrix matrix(
                {TCell(stringValue.data(), stringValue.size()), TCell::Make(ui32(123))},
                1, 2);

            // Insert should fail.
            const auto insertResult = Write(
                runtime, sender, shard,
                prepareEvWrite(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT, matrix, {1, 2}),
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(insertResult.GetIssues().size(), 1);
            UNIT_ASSERT(insertResult.GetIssues(0).message().Contains("Missing inserted values for NON NULL column"));

            // Update should complete successfully.
            const auto updateResult = Write(
                runtime, sender, shard,
                prepareEvWrite(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE, matrix, {1, 2}),
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }
    }

    Y_UNIT_TEST(WriteImmediateSeveralOperations) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        Cout << "========= Send immediate write with several operations =========\n";
        {
            auto evWrite = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            const std::vector<ui32> columnIds = {1,2};

            for (ui32 row = 0; row < rowCount; ++row) {
                TVector<TCell> cells;

                for (ui32 col = 0; col < columnIds.size(); ++col) {
                    ui32 value32 = row * columnIds.size() + col;
                    cells.emplace_back(TCell((const char*)&value32, sizeof(ui32)));
                }

                TSerializedCellMatrix matrix(cells, 1, columnIds.size());
                ui64 payloadIndex = NKikimr::NEvWrite::TPayloadWriter<NKikimr::NEvents::TDataEvents::TEvWrite>(*evWrite).AddDataToPayload(matrix.ReleaseBuffer());
                evWrite->AddOperation(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, tableId, columnIds, payloadIndex, NKikimrDataEvents::FORMAT_CELLVEC);
            }

            const auto writeResult = Write(runtime, sender, shard, std::move(evWrite));

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST(DeleteImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];

        ui64 txId = 100;

        Cout << "========= Send immediate upsert =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, 3, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }

        Cout << "========= Send immediate delete =========\n";
        {
            const auto writeResult = Delete(runtime, sender, shard, tableId, opts.Columns_, 1, ++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStep(), 0);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetEraseRow().GetCount(), 1);
        }

        Cout << "========= Read table with 1th row deleted =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 2, value = 3\nkey = 4, value = 5\n");
        }
    }

    Y_UNIT_TEST(ReplaceImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;

        Cout << "========= Send immediate replace =========\n";
        {
            const auto writeResult = Replace(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStep(), 0);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST(ReplaceImmediate_DefaultValue) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 1;

        ui64 txId = 100;

        Cout << "========= Send immediate upsert =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Send immediate replace =========\n";
        {
            std::vector<ui32> columnIds = {1};

            // Set only key and leave value default
            ui32 value = 0;
            TVector<TCell> cells;
            cells.emplace_back(TCell((const char*)&value, sizeof(ui32)));

            TSerializedCellMatrix matrix(cells, rowCount, columnIds.size());
            TString blobData = matrix.ReleaseBuffer();

            auto request = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>(++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            ui64 payloadIndex = NKikimr::NEvWrite::TPayloadWriter<NKikimr::NEvents::TDataEvents::TEvWrite>(*request).AddDataToPayload(std::move(blobData));
            request->AddOperation(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE, tableId, columnIds, payloadIndex, NKikimrDataEvents::FORMAT_CELLVEC);

            auto writeResult = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStep(), 0);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 0, value = NULL\n");
        }
    }

    Y_UNIT_TEST(InsertImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;

        Cout << "========= Send immediate insert, keys 0, 2, 4 =========\n";
        {
            const auto writeResult = Insert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStep(), 0);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }

        Cout << "========= Send immediate insert with duplicate, keys -2, 0, 2 =========\n";
        {
            auto request = MakeWriteRequest(++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT, tableId, opts.Columns_, rowCount, -2);
            const auto writeResult = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST(UpdateImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;

        Cout << "========= Send immediate update to empty table, it should be no op =========\n";
        {
            Update(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "");
        }

        Cout << "========= Send immediate insert =========\n";
        {
            Insert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }

        Cout << "========= Send immediate upsert, change one row =========\n";
        {
            UpsertOneKeyValue(runtime, sender, shard, tableId, opts.Columns_, 0, 555, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 0, value = 555\nkey = 2, value = 3\nkey = 4, value = 5\n");
        }

        Cout << "========= Send immediate update, it should override all the rows =========\n";
        {
            const auto writeResult = Update(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStep(), 0);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST_TWIN(UpsertPrepared, Volatile) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const TString tableName = "table-1";
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", tableName, opts);
        const ui64 shard = shards[0];
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);
        const ui32 rowCount = 3;

        ui64 txId = 100;
        ui64 minStep, maxStep;

        Cout << "========= Send prepare =========\n";
        {
            const auto writeResult = Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE);

            UNIT_ASSERT_GT(writeResult.GetMinStep(), 0);
            UNIT_ASSERT_GT(writeResult.GetMaxStep(), writeResult.GetMinStep());
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetDomainCoordinators().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetDomainCoordinators(0), coordinator);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTabletInfo().GetTabletId(), shard);

            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        Cout << "========= Send propose to coordinator =========\n";
        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = Volatile,
            });

        Cout << "========= Wait for completed transaction =========\n";
        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_GE(writeResult.GetStep(), minStep);
            UNIT_ASSERT_LE(writeResult.GetStep(), maxStep);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/" + tableName);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }

    Y_UNIT_TEST(CancelImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const TString tableName = "table-1";
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", tableName, opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;

        TActorId shardActorId = ResolveTablet( runtime, shard, 0, false);

        Cout << "========= Send immediate =========\n";
        {
            auto request = MakeWriteRequest(txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, tableId, opts.Columns_, rowCount);
            runtime.Send(new IEventHandle(shardActorId, sender, request.release()), 0, true);
        }

        Cout << "========= Send cancel to tablet =========\n";
        {
            auto request = std::make_unique<TEvDataShard::TEvCancelTransactionProposal>(txId);
            runtime.Send(new IEventHandle(shardActorId, sender, request.release()), 0, true);
        }

        Cout << "========= Wait for STATUS_CANCELLED result =========\n";
        {
            const auto writeResult = WaitForWriteCompleted(runtime, sender, NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
            // A cancelled proposal may finish without ever becoming active.
            const auto [all, writes] = ReadImmediateTxCounters(runtime, shard);
            UNIT_ASSERT_VALUES_EQUAL(all, 0);
            UNIT_ASSERT_VALUES_EQUAL(writes, 0);
        }

        Cout << "========= Send immediate upserts =========\n";
        {
            ExecSQL(server, sender, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (0, 1);"));
            Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }
    }

    Y_UNIT_TEST(CancelMultipleImmediateTransactionsFromQueue) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const TString tableName = "table-1";
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", tableName, opts);
        const ui64 shard = shards[0];

        TActorId shardActorId = ResolveTablet(runtime, shard, 0, false);

        const ui64 txId1 = 101, txId2 = 102, txId3 = 103, txId4 = 104, txId5 = 105;

        auto sendWrite = [&](ui64 txId, ui32 key, ui32 value) {
            auto request = MakeWriteRequestOneKeyValue(
                txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, opts.Columns_, key, value);
            runtime.Send(new IEventHandle(shardActorId, sender, request.release()), 0, true);
        };

        // All 6 writes and both cancels are sent with viaActorSystem=true — they are
        // queued in the shard mailbox but NOT dispatched yet.  Because the actor mailbox
        // is FIFO, the shard will:
        //   1. Enqueue tx1 → ProposeQueue sends TEvDelayedProposeTransaction to self (to
        //      the END of the same mailbox, after all messages already in it)
        //   2. Enqueue tx2 (first), tx2 (retry), tx3, tx4, tx5 (no new drive event —
        //      idempotent scalar queue).  The two tx2 items are linked via NextForTxId.
        //   3. Cancel tx2 → ProposeQueue.Cancel walks the NextForTxId chain, removes
        //      BOTH tx2 items, sends 2 CANCELLED replies
        //   4. Cancel tx3 → ProposeQueue.Cancel removes tx3, sends 1 CANCELLED reply
        //   5. TEvDelayedProposeTransaction fires → drains remaining queue: tx1, tx4, tx5
        // So we expect 6 total replies: 2×CANCELLED(tx2) + 1×CANCELLED(tx3) +
        // 3×COMPLETED(tx1, tx4, tx5).

        Cout << "========= Enqueue 6 immediate writes into ProposeQueue =========\n";
        sendWrite(txId1, 1, 10);
        sendWrite(txId2, 2, 20);         // first attempt
        sendWrite(txId2, 2, 20);         // retry of the same txId — goes into NextForTxId chain
        sendWrite(txId3, 3, 30);
        sendWrite(txId4, 4, 40);
        sendWrite(txId5, 5, 50);

        Cout << "========= Send cancels for tx2 and tx3 (still not dispatched) =========\n";
        {
            auto cancel2 = std::make_unique<TEvDataShard::TEvCancelTransactionProposal>(txId2);
            runtime.Send(new IEventHandle(shardActorId, sender, cancel2.release()), 0, true);
            auto cancel3 = std::make_unique<TEvDataShard::TEvCancelTransactionProposal>(txId3);
            runtime.Send(new IEventHandle(shardActorId, sender, cancel3.release()), 0, true);
        }

        Cout << "========= Collect 6 write results =========\n";
        // Use GrabEdgeEventRethrow directly: WaitForWriteCompleted asserts a fixed status
        // and would fail if it received STATUS_CANCELLED for tx2/tx3.
        // Cancel(txId2) sends 2 replies (one per NextForTxId chain element), so we
        // expect 6 results total, not 5.
        THashMap<ui64, NKikimrDataEvents::TEvWriteResult::EStatus> results;
        ui32 cancelledTx2Count = 0;
        for (int i = 0; i < 6; ++i) {
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            const auto& rec = ev->Get()->Record;
            if (rec.GetTxId() == txId2 &&
                rec.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED) {
                ++cancelledTx2Count;
            }
            results[rec.GetTxId()] = rec.GetStatus();
        }

        // Both retries of tx2 must be cancelled
        UNIT_ASSERT_VALUES_EQUAL(cancelledTx2Count, 2u);
        UNIT_ASSERT_VALUES_EQUAL(results[txId1], NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(results[txId2], NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(results[txId3], NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(results[txId4], NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(results[txId5], NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        Cout << "========= Verify table state: only rows 1, 4, 5 =========\n";
        {
            auto tableData = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(tableData,
                "key = 1, value = 10\n"
                "key = 4, value = 40\n"
                "key = 5, value = 50\n");
        }

        Cout << "========= Verify shard still works correctly =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, 1, 106,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }
    }

    // Companion test to CancelMultipleFromQueue that exercises the
    // TEvProposeTransaction::EventType branch in SendCancelledProposeReply.
    // Enqueues a TX_KIND_DATA|Immediate TEvProposeTransaction (old MiniKQL path)
    // into ProposeQueue and cancels it before the queue is drained.
    Y_UNIT_TEST(CancelImmediateProposeTransaction) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const TString tableName = "table-1";
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", tableName, opts);
        const ui64 shard = shards[0];
        Y_UNUSED(shard);
        Y_UNUSED(tableId);

        TActorId shardActorId = ResolveTablet(runtime, shard, 0, false);

        const ui64 txId = 201;

        // Both messages are sent with viaActorSystem=true — they sit in the shard
        // mailbox in FIFO order and are NOT dispatched until the runtime runs.
        // ProposeQueue appends TEvDelayedProposeTransaction to the END of the
        // mailbox when the first propose is enqueued, so the order is:
        //   propose(txId) → cancel(txId) → TEvDelayedProposeTransaction
        // The cancel fires before the drive event, so ProposeQueue.Cancel finds
        // the item, removes it, and calls SendCancelledProposeReply through the
        // TEvProposeTransaction::EventType branch, sending CANCELLED immediately.
        // When TEvDelayedProposeTransaction fires the queue is already empty.
        Cout << "========= Enqueue immediate TEvProposeTransaction into ProposeQueue =========\n";
        {
            auto request = std::make_unique<TEvDataShard::TEvProposeTransaction>(
                NKikimrTxDataShard::TX_KIND_DATA,
                sender,
                txId,
                /* txBody = */ TString{},
                NDataShard::TTxFlags::Immediate);
            runtime.Send(new IEventHandle(shardActorId, sender, request.release()), 0, true);
        }

        Cout << "========= Cancel while still in ProposeQueue =========\n";
        {
            auto cancel = std::make_unique<TEvDataShard::TEvCancelTransactionProposal>(txId);
            runtime.Send(new IEventHandle(shardActorId, sender, cancel.release()), 0, true);
        }

        Cout << "========= Expect CANCELLED TEvProposeTransactionResult =========\n";
        {
            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetStatus(),
                NKikimrTxDataShard::TEvProposeTransactionResult::CANCELLED);
        }
    }

    Y_UNIT_TEST_TWIN(UpsertPreparedManyTables, Volatile) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const TString tableName1 = "table-1";
        const TString tableName2 = "table-2";
        const auto [shards1, tableId1] = CreateShardedTable(server, sender, "/Root", tableName1, opts);
        const auto [shards2, tableId2] = CreateShardedTable(server, sender, "/Root", tableName2, opts);
        const ui64 tabletId1 = shards1[0];
        const ui64 tabletId2 = shards2[0];
        const ui64 rowCount = 3;

        ui64 txId = 100;
        ui64 minStep1, maxStep1;
        ui64 minStep2, maxStep2;
        ui64 coordinator;

        Cerr << "===== Write prepared to table 1" << Endl;
        {
            const auto writeResult = Upsert(runtime, sender, tabletId1, tableId1, opts.Columns_, rowCount, txId,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE);

            minStep1 = writeResult.GetMinStep();
            maxStep1 = writeResult.GetMaxStep();
            coordinator = writeResult.GetDomainCoordinators(0);
        }

        Cerr << "===== Write prepared to table 2" << Endl;
        {
            const auto writeResult = Upsert(runtime, sender, tabletId2, tableId2, opts.Columns_, rowCount, txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);

            minStep2 = writeResult.GetMinStep();
            maxStep2 = writeResult.GetMaxStep();
        }

        Cerr << "========= Send propose to coordinator" << Endl;
        SendProposeToCoordinator(
            runtime, sender, {tabletId1, tabletId2}, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = Max(minStep1, minStep2),
                .MaxStep = Min(maxStep1, maxStep2),
                .Volatile = Volatile,
            });

        Cerr << "========= Wait for completed transactions" << Endl;
        for (ui8 i = 0; i < 1; ++i)
        {
            const auto writeResult = WaitForWriteCompleted(runtime, sender);

            UNIT_ASSERT_GE(writeResult.GetStep(), Max(minStep1, minStep2));
            UNIT_ASSERT_LE(writeResult.GetStep(), Min(maxStep1, maxStep2));
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.TxLocksSize(), 0);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetUpdateRow().GetCount(), rowCount);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/" + (writeResult.GetOrigin() == tabletId1 ? tableName1 : tableName2));
        }

        Cout << "========= Read from tables" << Endl;
        {
            auto tableState = ReadTable(server, shards1, tableId1);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
            tableState = ReadTable(server, shards2, tableId2);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }
    }


    Y_UNIT_TEST_TWIN(UpsertPreparedNoTxCache, Volatile) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        opts.DataTxCacheSize(0);  //disabling the tx cache for forced serialization/deserialization of txs
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui32 rowCount = 3;

        ui64 txId = 100;
        ui64 minStep, maxStep;
        ui64 coordinator;

        Cout << "========= Send prepare =========\n";
        {
            const auto writeResult = Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, txId,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE);

            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
            coordinator = writeResult.GetDomainCoordinators(0);
        }

        Cout << "========= Send propose to coordinator =========\n";
        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = Volatile,
            });

        Cout << "========= Wait for completed transaction =========\n";
        {
            WaitForWriteCompleted(runtime, sender);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }

    }

    Y_UNIT_TEST_TWIN(DeletePrepared, Volatile) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const TString tableName = "table-1";
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", tableName, opts);
        const ui64 shard = shards[0];
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        ui64 txId = 100;
        ui64 minStep, maxStep;

        Cout << "========= Send immediate upsert =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, 3, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, expectedTableState);
        }

        Cout << "========= Send delete prepare =========\n";
        {
            const auto writeResult = Delete(runtime, sender, shard, tableId, opts.Columns_, 1, ++txId, Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE);

            UNIT_ASSERT_GT(writeResult.GetMinStep(), 0);
            UNIT_ASSERT_GT(writeResult.GetMaxStep(), writeResult.GetMinStep());
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetDomainCoordinators().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetDomainCoordinators(0), coordinator);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTabletInfo().GetTabletId(), shard);

            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        Cout << "========= Send propose to coordinator =========\n";
        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = Volatile,
            });

        Cout << "========= Wait for completed transaction =========\n";
        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);

            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shard);
            UNIT_ASSERT_GE(writeResult.GetStep(), minStep);
            UNIT_ASSERT_LE(writeResult.GetStep(), maxStep);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrderId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);

            const auto& tableAccessStats = writeResult.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetTableInfo().GetName(), "/Root/" + tableName);
            UNIT_ASSERT_VALUES_EQUAL(tableAccessStats.GetEraseRow().GetCount(), 1);
        }

        Cout << "========= Read table =========\n";
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 2, value = 3\nkey = 4, value = 5\n");
        }
    }

    Y_UNIT_TEST(ConflictsCacheRollbackOnCommitFailure) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        opts.Columns({
            {"key", "Uint64", true, false},
            {"value", "String", false, false},
        });
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        const ui64 txId = 100;
        const TString bigValue(2 * 1024 * 1024, 'x');

        auto request = MakeWriteRequest(
            txId,
            NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            tableId,
            {1, 2},
            {TCell::Make(ui64(1)), TCell(bigValue.data(), bigValue.size())});
        auto prepared = Write(runtime, sender, shard, std::move(request));
        UNIT_ASSERT_GT(prepared.GetMinStep(), 0);
        UNIT_ASSERT_GT(prepared.GetMaxStep(), prepared.GetMinStep());

        bool tabletDead = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::TEvTabletDead::EventType) {
                auto* msg = ev->Get<TEvTablet::TEvTabletDead>();
                if (msg->TabletID == shard) {
                    tabletDead = true;
                    TControlBoard::SetValue(256, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TControlBoard::SetValue(1, runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        SendProposeToCoordinator(runtime, sender, shards, {
            .TxId = txId,
            .Coordinator = coordinator,
            .MinStep = prepared.GetMinStep(),
            .MaxStep = prepared.GetMaxStep(),
            .Volatile = true,
        });

        for (int i = 0; i < 100 && !tabletDead; ++i) {
            runtime.DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(100));
        }

        UNIT_ASSERT_C(tabletDead, "DataShard was expected to fail commit and restart after commit redo limit");
    }

    Y_UNIT_TEST(RejectOnChangeQueueOverflow) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false).SetChangesQueueItemsLimit(1);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        auto opts = TShardedTableOptions().Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}});

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        TVector<THolder<IEventHandle>> blockedEnqueueRecords;
        auto prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NChangeExchange::TEvChangeExchange::EvEnqueueRecords) {
                blockedEnqueueRecords.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const ui64 shard = shards[0];
        const ui32 rowCount = 1;

        ui64 txId = 100;

        Cout << "========= Send immediate write, expecting success =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, ++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        UNIT_ASSERT_VALUES_EQUAL(blockedEnqueueRecords.size(), rowCount);

        Cout << "========= Send immediate write, expecting overloaded =========\n";
        {
            Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount, ++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        }

        Cout << "========= Send immediate write + OverloadSubscribe, expecting overloaded =========\n";
        {
            ui64 secNo = 55;

            auto request = MakeWriteRequest(++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, tableId, opts.Columns_, rowCount);
            request->Record.SetOverloadSubscribe(secNo);

            auto writeResult = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOverloadSubscribed(), secNo);
        }

    }  // Y_UNIT_TEST


    ui64 ReadChangeQueueSize(TTestActorRuntime& runtime, ui64 tabletId) {
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(tabletId, sender, new TEvTablet::TEvGetCounters(),
            0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(sender);
        UNIT_ASSERT(response);
        for (const auto& counter : response->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            if (counter.GetName() == "DataShard/ChangeQueueSize") {
                return counter.GetValue();
            }
        }
        UNIT_ASSERT_C(false, "CDC change queue counter not found");
        return 0;
    }

    std::tuple<TTestActorRuntime&, Tests::TServer::TPtr, TActorId> CreateCdcQueueServer(
        bool volatileTransactions, bool inMemoryStateMigration = false, bool writeAlwaysVolatile = false)
    {
        TPortManager portManager;
        NKikimrPQ::TPQConfig pqConfig;
        pqConfig.SetEnabled(true);
        pqConfig.SetEnableProtoSourceIdInfo(true);
        pqConfig.SetTopicsAreFirstClassCitizen(true);
        pqConfig.SetMaxReadCookies(10);
        pqConfig.AddClientServiceType()->SetName("data-streams");
        pqConfig.SetCheckACL(false);
        pqConfig.SetRequireCredentialsInNewProtocol(false);
        pqConfig.MutableQuotingConfig()->SetEnableQuoting(false);

        TServerSettings settings(portManager.GetPort(2134), {}, pqConfig);
        settings.SetDomainName("Root").SetUseRealThreads(false).SetChangesQueueItemsLimit(1);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardVolatileTransactions(volatileTransactions);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardWriteAlwaysVolatile(writeAlwaysVolatile);
        settings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(inMemoryStateMigration);
        return TestCreateServer(settings);
    }

    void CheckReadLocksPrepareOnCdcQueueOverflow(bool volatileTransactions, bool writeAlwaysVolatile = false) {
        auto [runtime, server, sender] = CreateCdcQueueServer(volatileTransactions, false, writeAlwaysVolatile);

        TShardedTableOptions tableOptions;
        auto [sourceShards, sourceTableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const auto [targetShards, targetTableId] = CreateShardedTable(server, sender, "/Root", "target", tableOptions);
        const ui64 sourceShard = sourceShards.at(0);
        const ui64 targetShard = targetShards.at(0);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "source", {
            .Name = "cdc",
            .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
            .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
        }));

        sourceTableId = ResolveTableId(server, sender, "/Root/source");
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedChanges(runtime);
        UpsertOneKeyValue(runtime, sender, sourceShard, sourceTableId, tableOptions.Columns_,
            1, 10, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        runtime.WaitFor("blocked CDC change", [&]{ return !blockedChanges.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(blockedChanges.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, sourceShard), 1u);

        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        const auto sourceInfo = GetTablesByPathId(server, sourceShard).first;
        auto readRequest = GetBaseReadRequest(sourceTableId,
            sourceInfo.at(sourceTableId.PathId).GetDescription(), 1, NKikimrDataEvents::FORMAT_CELLVEC);
        readRequest->Record.SetLockTxId(lockTxId);
        readRequest->Record.SetLockNodeId(runtime.GetNodeId(0));
        AddKeyQuery(*readRequest, {1});
        const auto readResult = SendRead(server, sourceShard, readRequest.release(), sender);
        UNIT_ASSERT(readResult);
        UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(readResult.get()), "1, 10\n");
        UNIT_ASSERT_VALUES_EQUAL(readResult->Record.GetTxLocks().size(), 1u);
        const auto& readLock = readResult->Record.GetTxLocks(0);
        UNIT_ASSERT_C(readLock.GetCounter() < TSysTables::TLocksTable::TLock::ErrorMin,
            readLock.ShortDebugString());
        UNIT_ASSERT(!readLock.GetHasWrites());

        const ui64 transactionId = 10000;
        const auto mode = volatileTransactions
            ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE
            : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        auto configureLocks = [&](NKikimrDataEvents::TKqpLocks* locks) {
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(sourceShard);
            if (volatileTransactions) {
                locks->AddSendingShards(targetShard);
            }
            locks->AddReceivingShards(targetShard);
        };

        auto targetRequest = MakeWriteRequestOneKeyValue(transactionId, mode,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            targetTableId, tableOptions.Columns_, 1, 10);
        configureLocks(targetRequest->Record.MutableLocks());
        const auto targetPrepared = Write(runtime, sender, targetShard, std::move(targetRequest),
            NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        auto sourceRequest = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, mode);
        configureLocks(sourceRequest->Record.MutableLocks());
        *sourceRequest->Record.MutableLocks()->AddLocks() = readLock;
        const auto sourcePrepared = Write(runtime, sender, sourceShard, std::move(sourceRequest),
            NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        SendProposeToCoordinator(runtime, sender, {sourceShard, targetShard}, {
            .TxId = transactionId,
            .Coordinator = targetPrepared.GetDomainCoordinators(0),
            .MinStep = Max(sourcePrepared.GetMinStep(), targetPrepared.GetMinStep()),
            .MaxStep = Min(sourcePrepared.GetMaxStep(), targetPrepared.GetMaxStep()),
            .Volatile = volatileTransactions,
        });
        THashSet<ui64> completedShards;
        for (size_t responseIndex = 0; responseIndex < 2; ++responseIndex) {
            completedShards.insert(WaitForWriteCompleted(runtime, sender).GetOrigin());
        }
        UNIT_ASSERT(completedShards.contains(sourceShard));
        UNIT_ASSERT(completedShards.contains(targetShard));
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, targetShards, targetTableId), "key = 1, value = 10\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, sourceShard), 1u);
        UNIT_ASSERT_VALUES_EQUAL(blockedChanges.size(), 1u);
        UpsertOneKeyValue(runtime, sender, sourceShard, sourceTableId, tableOptions.Columns_, 2, 20, 10001,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        blockedChanges.Stop().Unblock();
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareOnCdcQueueOverflow, Volatile) {
        CheckReadLocksPrepareOnCdcQueueOverflow(Volatile);
    }

    Y_UNIT_TEST(ReadLocksPrepareOnCdcQueueOverflowAlwaysVolatile) {
        CheckReadLocksPrepareOnCdcQueueOverflow(false, true);
    }

    enum class EReadOnlyPrepareLocks {
        None,
        Empty,
        RollbackWrites,
        Read,
        BrokenRead,
        MissingRead,
    };

    void CheckReadOnlyPrepareOnCdcQueueOverflow(bool volatileTransactions, EReadOnlyPrepareLocks locksKind) {
        auto [runtime, server, sender] = CreateCdcQueueServer(volatileTransactions);
        TShardedTableOptions tableOptions;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const ui64 shard = shards.at(0);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "source", {
            .Name = "cdc",
            .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
            .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
        }));
        tableId = ResolveTableId(server, sender, "/Root/source");

        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        std::optional<NKikimrDataEvents::TLock> txLock;
        if (locksKind == EReadOnlyPrepareLocks::RollbackWrites) {
            const auto buffered = UncommittedWrite(runtime, sender, shard, tableId,
                tableOptions.Columns_, lockTxId, runtime.GetNodeId(0), 2, 20, 0, 0);
            UNIT_ASSERT_VALUES_EQUAL(buffered.GetTxLocks().size(), 1u);
            txLock = buffered.GetTxLocks(0);
            UNIT_ASSERT(txLock->GetHasWrites());
        } else if (locksKind == EReadOnlyPrepareLocks::Read ||
                   locksKind == EReadOnlyPrepareLocks::BrokenRead ||
                   locksKind == EReadOnlyPrepareLocks::MissingRead) {
            const auto sourceInfo = GetTablesByPathId(server, shard).first;
            auto request = GetBaseReadRequest(tableId,
                sourceInfo.at(tableId.PathId).GetDescription(), 1, NKikimrDataEvents::FORMAT_CELLVEC);
            request->Record.SetLockTxId(lockTxId);
            request->Record.SetLockNodeId(runtime.GetNodeId(0));
            AddKeyQuery(*request, { locksKind == EReadOnlyPrepareLocks::BrokenRead ? 1u : 2u });
            const auto result = SendRead(server, shard, request.release(), sender);
            UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(result.get()), "");
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetTxLocks().size(), 1u);
            txLock = result->Record.GetTxLocks(0);
            UNIT_ASSERT(txLock->GetCounter() < TSysTables::TLocksTable::TLock::ErrorMin);
            UNIT_ASSERT(!txLock->GetHasWrites());
            if (locksKind == EReadOnlyPrepareLocks::MissingRead) {
                txLock->SetLockId(lockTxId + 1);
            }
        }

        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedChanges(runtime);
        UpsertOneKeyValue(runtime, sender, shard, tableId, tableOptions.Columns_,
            1, 10, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        runtime.WaitFor("blocked CDC change", [&]{ return !blockedChanges.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, shard), 1u);

        const ui64 transactionId = 10000;
        const auto mode = volatileTransactions
            ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE
            : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, mode);
        if (locksKind != EReadOnlyPrepareLocks::None) {
            auto* locks = request->Record.MutableLocks();
            locks->SetOp(locksKind == EReadOnlyPrepareLocks::RollbackWrites
                ? NKikimrDataEvents::TKqpLocks::Rollback : NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(shard);
            if (txLock) {
                *locks->AddLocks() = *txLock;
            }
        }
        const auto prepared = Write(runtime, sender, shard, std::move(request),
            NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        SendProposeToCoordinator(runtime, sender, { shard }, {
            .TxId = transactionId,
            .Coordinator = prepared.GetDomainCoordinators(0),
            .MinStep = prepared.GetMinStep(),
            .MaxStep = prepared.GetMaxStep(),
            .Volatile = volatileTransactions,
        });
        const auto response = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
        const bool broken = locksKind == EReadOnlyPrepareLocks::BrokenRead || locksKind == EReadOnlyPrepareLocks::MissingRead;
        const auto expectedStatus = broken ? NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN
                                           : NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED;
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), expectedStatus,
            response->Get()->Record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetTxId(), transactionId);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "key = 1, value = 10\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, shard), 1u);
        UpsertOneKeyValue(runtime, sender, shard, tableId, tableOptions.Columns_, 3, 30, 10001,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        blockedChanges.Stop().Unblock();

        if (locksKind == EReadOnlyPrepareLocks::RollbackWrites) {
            runtime.WaitFor("CDC queue drained", [&]{ return ReadChangeQueueSize(runtime, shard) == 0; });
            auto check = std::make_unique<NEvents::TDataEvents::TEvWrite>(10002, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            check->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            *check->Record.MutableLocks()->AddLocks() = *txLock;
            Write(runtime, sender, shard, std::move(check), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
            UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "key = 1, value = 10\n");
        }
    }

    Y_UNIT_TEST_TWIN(ReadOnlyPrepareWithoutLocksOnCdcQueueOverflow, Volatile) {
        CheckReadOnlyPrepareOnCdcQueueOverflow(Volatile, EReadOnlyPrepareLocks::None);
    }

    Y_UNIT_TEST_TWIN(ReadOnlyPrepareWithEmptyLocksOnCdcQueueOverflow, Volatile) {
        CheckReadOnlyPrepareOnCdcQueueOverflow(Volatile, EReadOnlyPrepareLocks::Empty);
    }

    Y_UNIT_TEST_TWIN(ReadOnlyRollbackOnCdcQueueOverflow, Volatile) {
        CheckReadOnlyPrepareOnCdcQueueOverflow(Volatile, EReadOnlyPrepareLocks::RollbackWrites);
    }

    Y_UNIT_TEST_TWIN(ReadOnlyPrepareWithoutReceivingShardsOnCdcQueueOverflow, Volatile) {
        CheckReadOnlyPrepareOnCdcQueueOverflow(Volatile, EReadOnlyPrepareLocks::Read);
    }

    Y_UNIT_TEST_TWIN(ReadOnlyPrepareRejectsBrokenReadLocksOnCdcQueueOverflow, Volatile) {
        CheckReadOnlyPrepareOnCdcQueueOverflow(Volatile, EReadOnlyPrepareLocks::BrokenRead);
    }

    Y_UNIT_TEST_TWIN(ReadOnlyPrepareRejectsMissingReadLocksOnCdcQueueOverflow, Volatile) {
        CheckReadOnlyPrepareOnCdcQueueOverflow(Volatile, EReadOnlyPrepareLocks::MissingRead);
    }

    enum class EReadLocksChange {
        BufferedWrite,
        ReadConflict,
        BufferedWriteAfterRestart,
        BufferedWriteWithoutOverflow,
        BufferedWriteInWriterRole,
    };

    void CheckReadLocksPrepareChange(bool volatileTransactions, EReadLocksChange change, bool writeAlwaysVolatile = false) {
        const bool restart = change == EReadLocksChange::BufferedWriteAfterRestart;
        auto [runtime, server, sender] = CreateCdcQueueServer(volatileTransactions, volatileTransactions && restart, writeAlwaysVolatile);
        TShardedTableOptions tableOptions;
        auto [sourceShards, sourceTableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const auto [targetShards, targetTableId] = CreateShardedTable(server, sender, "/Root", "target", tableOptions);
        const ui64 sourceShard = sourceShards.at(0);
        const ui64 targetShard = targetShards.at(0);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "source", {
            .Name = "cdc",
            .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
            .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
        }));
        sourceTableId = ResolveTableId(server, sender, "/Root/source");
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedChanges(runtime);
        UpsertOneKeyValue(runtime, sender, sourceShard, sourceTableId, tableOptions.Columns_,
            1, 10, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        runtime.WaitFor("blocked CDC change", [&]{ return !blockedChanges.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, sourceShard), 1u);

        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        const auto sourceInfo = GetTablesByPathId(server, sourceShard).first;
        auto readRequest = GetBaseReadRequest(sourceTableId,
            sourceInfo.at(sourceTableId.PathId).GetDescription(), 1, NKikimrDataEvents::FORMAT_CELLVEC);
        readRequest->Record.SetLockTxId(lockTxId);
        readRequest->Record.SetLockNodeId(runtime.GetNodeId(0));
        AddKeyQuery(*readRequest, {1});
        const auto readResult = SendRead(server, sourceShard, readRequest.release(), sender);
        UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(readResult.get()), "1, 10\n");
        UNIT_ASSERT_VALUES_EQUAL(readResult->Record.GetTxLocks().size(), 1u);
        const auto readLock = readResult->Record.GetTxLocks(0);
        UNIT_ASSERT(readLock.GetCounter() < TSysTables::TLocksTable::TLock::ErrorMin);
        UNIT_ASSERT(!readLock.GetHasWrites());

        auto drainChanges = [&] {
            auto request = MakeWriteRequestOneKeyValue(10001, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                sourceTableId, tableOptions.Columns_, 99, 99);
            request->Record.SetOverloadSubscribe(55);
            const auto overloaded = Write(runtime, sender, sourceShard, std::move(request),
                NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
            UNIT_ASSERT_VALUES_EQUAL(overloaded.GetOverloadSubscribed(), 55u);
            blockedChanges.Stop().Unblock();
            const auto ready = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvOverloadReady>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ready->Get()->Record.GetTabletID(), sourceShard);
            UNIT_ASSERT_VALUES_EQUAL(ready->Get()->Record.GetSeqNo(), 55u);
            UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, sourceShard), 0u);
        };
        const bool writerRole = change == EReadLocksChange::BufferedWriteInWriterRole;
        const bool prepareWithoutOverflow = change == EReadLocksChange::BufferedWriteWithoutOverflow || writerRole;
        if (prepareWithoutOverflow) {
            drainChanges();
        }

        const ui64 transactionId = 10000;
        const auto mode = volatileTransactions ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        auto configureLocks = [&](NKikimrDataEvents::TKqpLocks* locks) {
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(sourceShard);
            if (volatileTransactions) {
                locks->AddSendingShards(targetShard);
            }
            locks->AddReceivingShards(targetShard);
            if (writerRole) {
                locks->AddReceivingShards(sourceShard);
            }
        };
        auto targetRequest = MakeWriteRequestOneKeyValue(
            transactionId, mode, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, targetTableId, tableOptions.Columns_, 1, 10);
        configureLocks(targetRequest->Record.MutableLocks());
        const auto targetPrepared = Write(runtime, sender, targetShard, std::move(targetRequest),
            NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        auto sourceRequest = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, mode);
        configureLocks(sourceRequest->Record.MutableLocks());
        *sourceRequest->Record.MutableLocks()->AddLocks() = readLock;
        const auto sourcePrepared = Write(runtime, sender, sourceShard, std::move(sourceRequest),
            NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        if (!prepareWithoutOverflow) {
            drainChanges();
        }
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedLaterChanges(runtime);
        const bool readConflict = change == EReadLocksChange::ReadConflict;
        if (readConflict) {
            UpsertOneKeyValue(runtime, sender, sourceShard, sourceTableId, tableOptions.Columns_,
                1, 99, 101, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        } else {
            const auto buffered = UncommittedWrite(runtime, sender, sourceShard, sourceTableId,
                tableOptions.Columns_, lockTxId, runtime.GetNodeId(0), 2, 20, 0, 0);
            UNIT_ASSERT_VALUES_EQUAL(buffered.GetTxLocks().size(), 1u);
            UNIT_ASSERT(buffered.GetTxLocks(0).GetHasWrites());
            UNIT_ASSERT_VALUES_EQUAL(buffered.GetTxLocks(0).GetCounter(), readLock.GetCounter());
            UpsertOneKeyValue(runtime, sender, sourceShard, sourceTableId, tableOptions.Columns_,
                3, 30, 102, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }
        runtime.WaitFor("CDC queue refilled", [&]{ return !blockedLaterChanges.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, sourceShard), 1u);
        if (restart) {
            RebootTablet(runtime, sourceShard, sender);
            UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, sourceShard), 1u);
        }

        const auto sourceActor = ResolveTablet(runtime, sourceShard);
        const bool validateSnapshot = prepareWithoutOverflow && !writerRole;
        bool capturedProgress = false;
        TBlockEvents<IEventHandle> blockedProgress(runtime, [&](const TAutoPtr<IEventHandle>& event) {
            if (validateSnapshot && !capturedProgress && event->GetRecipientRewrite() == sourceActor &&
                event->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 0)
            {
                capturedProgress = true;
                return true;
            }
            return false;
        });
        ui64 planStep = 0;
        auto observePlanSteps = runtime.AddObserver<TEvTxProcessing::TEvPlanStep>([&](TEvTxProcessing::TEvPlanStep::TPtr& event) {
            if (event->Get()->Record.GetTabletID() == sourceShard) {
                for (const auto& transaction : event->Get()->Record.GetTransactions()) {
                    if (transaction.GetTxId() == transactionId) {
                        planStep = event->Get()->Record.GetStep();
                    }
                }
            }
        });
        auto sendSnapshotRead = [&](ui64 readId) {
            auto request = GetBaseReadRequest(sourceTableId, sourceInfo.at(sourceTableId.PathId).GetDescription(), readId,
                NKikimrDataEvents::FORMAT_CELLVEC, TRowVersion(planStep, transactionId));
            AddKeyQuery(*request, { 1 });
            AddKeyQuery(*request, { 2 });
            SendReadAsync(server, sourceShard, request.release(), sender);
        };
        auto checkSnapshotRead = [&](ui64 readId) {
            const auto result = WaitReadResult(server);
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetReadId(), readId);
            UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(result.get()), "1, 10\n");
        };
        SendProposeToCoordinator(runtime, sender, { sourceShard, targetShard },
            {
                .TxId = transactionId,
                .Coordinator = targetPrepared.GetDomainCoordinators(0),
                .MinStep = Max(sourcePrepared.GetMinStep(), targetPrepared.GetMinStep()),
                .MaxStep = Min(sourcePrepared.GetMaxStep(), targetPrepared.GetMaxStep()),
                .Volatile = volatileTransactions,
            });
        if (validateSnapshot) {
            runtime.WaitFor("planned transaction before progress", [&] {
                return planStep && !blockedProgress.empty();
            });
            sendSnapshotRead(2);
            UNIT_ASSERT(!WaitReadResult(server, TDuration::MilliSeconds(10)));
            blockedProgress.Stop().Unblock();
        }
        THashSet<ui64> completedShards;
        for (size_t responseIndex = 0; responseIndex < 2; ++responseIndex) {
            const auto response = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            const auto& result = response->Get()->Record;
            const auto expectedStatus = writerRole ? NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                                        : volatileTransactions && result.GetOrigin() == targetShard
                                            ? NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED
                                            : NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN;
            if (writeAlwaysVolatile && !writerRole && result.GetOrigin() == targetShard) {
                UNIT_ASSERT_C(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN ||
                                  result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED, result.ShortDebugString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.ShortDebugString());
            }
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), transactionId);
            completedShards.insert(result.GetOrigin());
        }
        UNIT_ASSERT(completedShards.contains(sourceShard));
        UNIT_ASSERT(completedShards.contains(targetShard));
        if (validateSnapshot) {
            checkSnapshotRead(2);
            sendSnapshotRead(3);
            checkSnapshotRead(3);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, targetShards, targetTableId), writerRole ? "key = 1, value = 10\n" : "");
        UNIT_ASSERT_VALUES_EQUAL(
            ReadTable(server, sourceShards, sourceTableId), readConflict ? "key = 1, value = 99\n"
                                                            : writerRole ? "key = 1, value = 10\nkey = 2, value = 20\nkey = 3, value = 30\n"
                                                                         : "key = 1, value = 10\nkey = 3, value = 30\n");
        blockedLaterChanges.Stop().Unblock();
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareRejectsLateWrites, Volatile) {
        CheckReadLocksPrepareChange(Volatile, EReadLocksChange::BufferedWrite);
    }

    Y_UNIT_TEST(ReadLocksPrepareRejectsLateWritesAlwaysVolatile) {
        CheckReadLocksPrepareChange(false, EReadLocksChange::BufferedWrite, true);
    }

    Y_UNIT_TEST_TWIN(ReadLocksPreparePreservesReadConflict, Volatile) {
        CheckReadLocksPrepareChange(Volatile, EReadLocksChange::ReadConflict);
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareRejectsLateWritesAfterRestart, Volatile) {
        CheckReadLocksPrepareChange(Volatile, EReadLocksChange::BufferedWriteAfterRestart);
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareRejectsLateWritesWithoutOverflow, Volatile) {
        CheckReadLocksPrepareChange(Volatile, EReadLocksChange::BufferedWriteWithoutOverflow);
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareWriterRolePreservesLateWrites, Volatile) {
        CheckReadLocksPrepareChange(Volatile, EReadLocksChange::BufferedWriteInWriterRole);
    }

    Y_UNIT_TEST(ReadLocksPrepareSnapshotWaitsForDurableCommit) {
        auto [runtime, server, sender] = CreateCdcQueueServer(false);
        TDisableDataShardLogBatching disableDataShardLogBatching;
        TShardedTableOptions tableOptions;
        const auto [sourceShards, sourceTableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const auto [targetShards, targetTableId] = CreateShardedTable(server, sender, "/Root", "target", tableOptions);
        const ui64 sourceShard = sourceShards.at(0);
        const ui64 targetShard = targetShards.at(0);
        UpsertOneKeyValue(
            runtime, sender, sourceShard, sourceTableId, tableOptions.Columns_, 1, 10, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        const auto sourceInfo = GetTablesByPathId(server, sourceShard).first;
        auto readRequest =
            GetBaseReadRequest(sourceTableId, sourceInfo.at(sourceTableId.PathId).GetDescription(), 1, NKikimrDataEvents::FORMAT_CELLVEC);
        readRequest->Record.SetLockTxId(lockTxId);
        readRequest->Record.SetLockNodeId(runtime.GetNodeId(0));
        AddKeyQuery(*readRequest, { 1 });
        const auto readResult = SendRead(server, sourceShard, readRequest.release(), sender);
        UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(readResult.get()), "1, 10\n");
        UNIT_ASSERT_VALUES_EQUAL(readResult->Record.GetTxLocks().size(), 1u);
        const auto& readLock = readResult->Record.GetTxLocks(0);
        UNIT_ASSERT(readLock.GetCounter() < TSysTables::TLocksTable::TLock::ErrorMin);
        UNIT_ASSERT(!readLock.GetHasWrites());

        const ui64 transactionId = 10000;
        auto configureLocks = [&](NKikimrDataEvents::TKqpLocks* locks) {
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(sourceShard);
            locks->AddReceivingShards(targetShard);
        };
        auto targetRequest = MakeWriteRequestOneKeyValue(transactionId, NKikimrDataEvents::TEvWrite::MODE_PREPARE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, targetTableId, tableOptions.Columns_, 1, 10);
        configureLocks(targetRequest->Record.MutableLocks());
        const auto targetPrepared =
            Write(runtime, sender, targetShard, std::move(targetRequest), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        auto sourceRequest = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        configureLocks(sourceRequest->Record.MutableLocks());
        *sourceRequest->Record.MutableLocks()->AddLocks() = readLock;
        const auto sourcePrepared =
            Write(runtime, sender, sourceShard, std::move(sourceRequest), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        ui64 planStep = 0;
        auto observePlanSteps = runtime.AddObserver<TEvTxProcessing::TEvPlanStep>([&](TEvTxProcessing::TEvPlanStep::TPtr& event) {
            if (event->Get()->Record.GetTabletID() == sourceShard) {
                for (const auto& transaction : event->Get()->Record.GetTransactions()) {
                    if (transaction.GetTxId() == transactionId) {
                        planStep = event->Get()->Record.GetStep();
                    }
                }
            }
        });
        bool sourceCompleted = false;
        auto observeCompletion =
            runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](NEvents::TDataEvents::TEvWriteResult::TPtr& event) {
                const auto& result = event->Get()->Record;
                if (result.GetOrigin() == sourceShard && result.GetTxId() == transactionId &&
                    result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED)
                {
                    sourceCompleted = true;
                }
            });
        TBlockOperationsFailPoint::TGuard blockedOperation([=](ui64 tabletId, ui64 txId) {
            return tabletId == sourceShard && txId == transactionId;
        });
        SendProposeToCoordinator(runtime, sender, { sourceShard, targetShard },
            {
                .TxId = transactionId,
                .Coordinator = targetPrepared.GetDomainCoordinators(0),
                .MinStep = Max(sourcePrepared.GetMinStep(), targetPrepared.GetMinStep()),
                .MaxStep = Min(sourcePrepared.GetMaxStep(), targetPrepared.GetMaxStep()),
            });
        runtime.WaitFor("read-lock transaction before execution", [&] {
            return planStep && !blockedOperation.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(blockedOperation.size(), 1u);
        auto sendSnapshotRead = [&](ui64 readId) {
            auto request = GetBaseReadRequest(sourceTableId, sourceInfo.at(sourceTableId.PathId).GetDescription(), readId,
                NKikimrDataEvents::FORMAT_CELLVEC, TRowVersion(planStep, transactionId));
            AddKeyQuery(*request, { 1 });
            SendReadAsync(server, sourceShard, request.release(), sender);
        };
        auto checkSnapshotRead = [&](ui64 readId) {
            const auto result = WaitReadResult(server);
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetReadId(), readId);
            UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(result.get()), "1, 10\n");
        };
        sendSnapshotRead(2);
        checkSnapshotRead(2);
        TBlockEvents<TEvBlobStorage::TEvPut> blockedCommits(runtime, [sourceShard](const auto& event) {
            return event->Get()->Id.TabletID() == sourceShard && event->Get()->Id.Channel() == 0;
        });
        blockedOperation.Disable();
        blockedOperation.Unblock();
        runtime.WaitFor("read-lock transaction durable commit", [&] {
            return !blockedCommits.empty();
        });
        sendSnapshotRead(3);
        UNIT_ASSERT(!WaitReadResult(server, TDuration::MilliSeconds(10)));
        UNIT_ASSERT(!sourceCompleted);
        blockedCommits.Stop().Unblock();

        THashSet<ui64> completedShards;
        for (size_t responseIndex = 0; responseIndex < 2; ++responseIndex) {
            completedShards.insert(WaitForWriteCompleted(runtime, sender).GetOrigin());
        }
        UNIT_ASSERT(completedShards.contains(sourceShard));
        UNIT_ASSERT(completedShards.contains(targetShard));
        checkSnapshotRead(3);
        sendSnapshotRead(4);
        checkSnapshotRead(4);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, targetShards, targetTableId), "key = 1, value = 10\n");
    }

    Y_UNIT_TEST_TWIN(BufferedWritesPrepareWithoutCdcQueueOverflow, Volatile) {
        auto [runtime, server, sender] = CreateCdcQueueServer(Volatile);
        TShardedTableOptions tableOptions;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const ui64 shard = shards.at(0);
        WaitTxNotification(server, sender,
            AsyncAlterAddStream(server, "/Root", "source",
                {
                    .Name = "cdc",
                    .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
                    .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
                }));
        tableId = ResolveTableId(server, sender, "/Root/source");

        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        const auto buffered =
            UncommittedWrite(runtime, sender, shard, tableId, tableOptions.Columns_, lockTxId, runtime.GetNodeId(0), 2, 20, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(buffered.GetTxLocks().size(), 1u);
        auto requestLock = buffered.GetTxLocks(0);
        UNIT_ASSERT(requestLock.GetHasWrites());
        requestLock.SetHasWrites(false);
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, shard), 0u);

        const ui64 transactionId = 10000;
        const auto mode = Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, mode);
        auto* locks = request->Record.MutableLocks();
        locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        locks->AddSendingShards(shard);
        locks->AddReceivingShards(shard);
        *locks->AddLocks() = requestLock;
        const auto prepared = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        SendProposeToCoordinator(runtime, sender, shards,
            {
                .TxId = transactionId,
                .Coordinator = prepared.GetDomainCoordinators(0),
                .MinStep = prepared.GetMinStep(),
                .MaxStep = prepared.GetMaxStep(),
                .Volatile = Volatile,
            });
        UNIT_ASSERT_VALUES_EQUAL(WaitForWriteCompleted(runtime, sender).GetOrigin(), shard);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "key = 2, value = 20\n");
    }

    Y_UNIT_TEST_TWIN(ReadLocksPreparePreservesBrokenCurrentLock, Volatile) {
        auto [runtime, server, sender] = CreateCdcQueueServer(Volatile);
        TShardedTableOptions tableOptions;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const auto [targetShards, targetTableId] = CreateShardedTable(server, sender, "/Root", "target", tableOptions);
        const ui64 shard = shards.at(0);
        const ui64 targetShard = targetShards.at(0);
        UpsertOneKeyValue(runtime, sender, shard, tableId, tableOptions.Columns_, 1, 10, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        UpsertOneKeyValue(runtime, sender, shard, tableId, tableOptions.Columns_, 2, 20, 101, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        const ui64 readLockTxId = 1234567890001;
        const ui64 currentLockTxId = 1234567890002;
        NLongTxService::TLockHandle readLockHandle(readLockTxId, runtime.GetActorSystem(0));
        NLongTxService::TLockHandle currentLockHandle(currentLockTxId, runtime.GetActorSystem(0));
        const auto sourceInfo = GetTablesByPathId(server, shard).first;
        auto readWithLock = [&](ui64 lockTxId, ui32 key) {
            auto request =
                GetBaseReadRequest(tableId, sourceInfo.at(tableId.PathId).GetDescription(), lockTxId, NKikimrDataEvents::FORMAT_CELLVEC);
            request->Record.SetLockTxId(lockTxId);
            request->Record.SetLockNodeId(runtime.GetNodeId(0));
            AddKeyQuery(*request, { key });
            const auto result = SendRead(server, shard, request.release(), sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetTxLocks().size(), 1u);
            const auto lock = result->Record.GetTxLocks(0);
            UNIT_ASSERT(lock.GetCounter() < TSysTables::TLocksTable::TLock::ErrorMin);
            UNIT_ASSERT(!lock.GetHasWrites());
            return lock;
        };
        const auto readLock = readWithLock(readLockTxId, 1);
        readWithLock(currentLockTxId, 2);
        UpsertOneKeyValue(runtime, sender, shard, tableId, tableOptions.Columns_, 2, 99, 102, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        const ui64 transactionId = 10000;
        const auto mode = Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        auto configureLocks = [&](NKikimrDataEvents::TKqpLocks* locks) {
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(shard);
            if (Volatile) {
                locks->AddSendingShards(targetShard);
            }
            locks->AddReceivingShards(targetShard);
        };
        const auto targetSender = runtime.AllocateEdgeActor();
        auto targetRequest = MakeWriteRequestOneKeyValue(
            transactionId, mode, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, targetTableId, tableOptions.Columns_, 1, 10);
        configureLocks(targetRequest->Record.MutableLocks());
        const auto targetPrepared =
            Write(runtime, targetSender, targetShard, std::move(targetRequest), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, mode);
        request->SetLockId(currentLockTxId, runtime.GetNodeId(0));
        configureLocks(request->Record.MutableLocks());
        *request->Record.MutableLocks()->AddLocks() = readLock;
        const auto prepared = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        SendProposeToCoordinator(runtime, sender, { shard, targetShard },
            {
                .TxId = transactionId,
                .Coordinator = targetPrepared.GetDomainCoordinators(0),
                .MinStep = Max(prepared.GetMinStep(), targetPrepared.GetMinStep()),
                .MaxStep = Min(prepared.GetMaxStep(), targetPrepared.GetMaxStep()),
                .Volatile = Volatile,
            });
        const auto response = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
        const auto& result = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, result.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), transactionId);
        UNIT_ASSERT_VALUES_EQUAL(result.GetOrigin(), shard);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetLocksBrokenAsVictim(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "key = 1, value = 10\nkey = 2, value = 99\n");
    }

    void CheckReadLocksPrepareAdmission(bool volatileTransactions, bool replicated) {
        auto [runtime, server, sender] = CreateCdcQueueServer(volatileTransactions);
        TShardedTableOptions tableOptions;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const auto [targetShards, targetTableId] = CreateShardedTable(server, sender, "/Root", "target", tableOptions);
        const ui64 shard = shards.at(0);
        const ui64 targetShard = targetShards.at(0);
        const ui64 readLockTxId = 1234567890001;
        const ui64 writeLockTxId = 1234567890002;
        NLongTxService::TLockHandle readLockHandle(readLockTxId, runtime.GetActorSystem(0));
        NLongTxService::TLockHandle writeLockHandle(writeLockTxId, runtime.GetActorSystem(0));
        const auto buffered =
            UncommittedWrite(runtime, sender, shard, tableId, tableOptions.Columns_, writeLockTxId, runtime.GetNodeId(0), 2, 20, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(buffered.GetTxLocks().size(), 1u);
        UNIT_ASSERT(buffered.GetTxLocks(0).GetHasWrites());

        auto alter = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& transaction = *alter->Record.MutableTransaction()->MutableModifyScheme();
        transaction.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        transaction.SetWorkingDir("/Root");
        auto* description = transaction.MutableAlterTable();
        description->SetName("source");
        if (replicated) {
            transaction.SetInternal(true);
            description->MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        } else {
            description->MutablePartitionConfig()->SetFreezeState(NKikimrSchemeOp::EFreezeState::Freeze);
        }
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, alter.Release()));
        const auto altered = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL(altered->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
        WaitTxNotification(server, sender, altered->Get()->Record.GetTxId());
        tableId = ResolveTableId(server, sender, "/Root/source");
        const auto sourceInfo = GetTablesByPathId(server, shard).first;
        auto readRequest = GetBaseReadRequest(tableId, sourceInfo.at(tableId.PathId).GetDescription(), 1, NKikimrDataEvents::FORMAT_CELLVEC);
        readRequest->Record.SetLockTxId(readLockTxId);
        readRequest->Record.SetLockNodeId(runtime.GetNodeId(0));
        AddKeyQuery(*readRequest, { 1 });
        const auto readResult = SendRead(server, shard, readRequest.release(), sender);
        UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(readResult.get()), "");
        UNIT_ASSERT_VALUES_EQUAL(readResult->Record.GetTxLocks().size(), 1u);
        const auto& readLock = readResult->Record.GetTxLocks(0);
        UNIT_ASSERT(readLock.GetCounter() < TSysTables::TLocksTable::TLock::ErrorMin);
        UNIT_ASSERT(!readLock.GetHasWrites());

        const auto mode = volatileTransactions ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        auto configureLocks = [&](NKikimrDataEvents::TKqpLocks* locks) {
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(shard);
            if (volatileTransactions) {
                locks->AddSendingShards(targetShard);
            }
            locks->AddReceivingShards(targetShard);
        };
        auto prepareLocks = [&](ui64 transactionId, const NKikimrDataEvents::TLock& lock,
                                NKikimrDataEvents::TEvWriteResult::EStatus expectedStatus) {
            auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(transactionId, mode);
            configureLocks(request->Record.MutableLocks());
            *request->Record.MutableLocks()->AddLocks() = lock;
            return Write(runtime, sender, shard, std::move(request), expectedStatus);
        };
        const auto rejectedStatus =
            replicated ? NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST : NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR;
        prepareLocks(9999, buffered.GetTxLocks(0), rejectedStatus);
        auto requestWriteLock = buffered.GetTxLocks(0);
        requestWriteLock.SetHasWrites(false);
        const ui64 invalidTransactionId = 10000;
        const auto invalidPrepared = prepareLocks(invalidTransactionId, requestWriteLock, NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        auto invalidTargetRequest = MakeWriteRequestOneKeyValue(
            invalidTransactionId, mode, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, targetTableId, tableOptions.Columns_, 1, 10);
        configureLocks(invalidTargetRequest->Record.MutableLocks());
        const auto invalidTargetPrepared =
            Write(runtime, sender, targetShard, std::move(invalidTargetRequest), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        SendProposeToCoordinator(runtime, sender, { shard, targetShard }, {
            .TxId = invalidTransactionId,
            .Coordinator = invalidTargetPrepared.GetDomainCoordinators(0),
            .MinStep = Max(invalidPrepared.GetMinStep(), invalidTargetPrepared.GetMinStep()),
            .MaxStep = Min(invalidPrepared.GetMaxStep(), invalidTargetPrepared.GetMaxStep()),
            .Volatile = volatileTransactions,
        });
        THashSet<ui64> abortedShards;
        for (size_t responseIndex = 0; responseIndex < 2; ++responseIndex) {
            const auto response = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            const auto& result = response->Get()->Record;
            if (result.GetOrigin() == shard || !volatileTransactions) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, result.ShortDebugString());
            } else {
                UNIT_ASSERT_C(result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN ||
                              result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED, result.ShortDebugString());
            }
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), invalidTransactionId);
            abortedShards.insert(result.GetOrigin());
        }
        UNIT_ASSERT(abortedShards.contains(shard));
        UNIT_ASSERT(abortedShards.contains(targetShard));
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, targetShards, targetTableId), "");
        UpsertOneKeyValue(
            runtime, sender, shard, tableId, tableOptions.Columns_, 3, 30, 10001, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, rejectedStatus);

        const ui64 transactionId = 10002;
        auto targetRequest = MakeWriteRequestOneKeyValue(
            transactionId, mode, NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, targetTableId, tableOptions.Columns_, 1, 10);
        configureLocks(targetRequest->Record.MutableLocks());
        const auto targetPrepared =
            Write(runtime, sender, targetShard, std::move(targetRequest), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        const auto prepared = prepareLocks(transactionId, readLock, NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        SendProposeToCoordinator(runtime, sender, { shard, targetShard },
            {
                .TxId = transactionId,
                .Coordinator = targetPrepared.GetDomainCoordinators(0),
                .MinStep = Max(prepared.GetMinStep(), targetPrepared.GetMinStep()),
                .MaxStep = Min(prepared.GetMaxStep(), targetPrepared.GetMaxStep()),
                .Volatile = volatileTransactions,
            });
        THashSet<ui64> completedShards;
        for (size_t responseIndex = 0; responseIndex < 2; ++responseIndex) {
            completedShards.insert(WaitForWriteCompleted(runtime, sender).GetOrigin());
        }
        UNIT_ASSERT(completedShards.contains(shard));
        UNIT_ASSERT(completedShards.contains(targetShard));
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, targetShards, targetTableId), "key = 1, value = 10\n");
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareOnReplicatedTable, Volatile) {
        CheckReadLocksPrepareAdmission(Volatile, true);
    }

    Y_UNIT_TEST_TWIN(ReadLocksPrepareOnFrozenTable, Volatile) {
        CheckReadLocksPrepareAdmission(Volatile, false);
    }

    Y_UNIT_TEST_TWIN(BufferedWritesCommitOnCdcQueueOverflow, Volatile) {
        auto [runtime, server, sender] = CreateCdcQueueServer(Volatile);
        TShardedTableOptions tableOptions;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "source", tableOptions);
        const auto targetShards = std::get<0>(CreateShardedTable(server, sender, "/Root", "target", tableOptions));
        const ui64 shard = shards.at(0);
        const ui64 targetShard = targetShards.at(0);
        WaitTxNotification(server, sender,
            AsyncAlterAddStream(server, "/Root", "source",
                {
                    .Name = "cdc",
                    .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
                    .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
                }));
        tableId = ResolveTableId(server, sender, "/Root/source");

        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        const auto buffered = UncommittedWrite(runtime, sender, shard, tableId, tableOptions.Columns_,
            lockTxId, runtime.GetNodeId(0), 2, 20, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(buffered.GetTxLocks().size(), 1u);
        const auto& writeLock = buffered.GetTxLocks(0);
        UNIT_ASSERT(writeLock.GetHasWrites());

        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedChanges(runtime);
        UpsertOneKeyValue(runtime, sender, shard, tableId, tableOptions.Columns_,
            1, 10, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        runtime.WaitFor("blocked CDC change", [&]{ return !blockedChanges.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, shard), 1u);

        const auto mode = Volatile
            ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE
            : NKikimrDataEvents::TEvWrite::MODE_PREPARE;
        const ui64 subscriptionSequence = 55;
        for (size_t variantIndex = 0; variantIndex < 3; ++variantIndex) {
            auto requestLock = writeLock;
            if (variantIndex == 1) {
                requestLock.SetHasWrites(false);
            } else if (variantIndex == 2) {
                requestLock.ClearHasWrites();
            }
            auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(10000 + variantIndex, mode);
            auto* locks = request->Record.MutableLocks();
            locks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks->AddSendingShards(shard);
            if (Volatile) {
                locks->AddSendingShards(targetShard);
            }
            locks->AddReceivingShards(targetShard);
            *locks->AddLocks() = requestLock;
            if (variantIndex == 0) {
                request->Record.SetOverloadSubscribe(subscriptionSequence);
            }
            UNIT_ASSERT_VALUES_EQUAL(request->Record.OperationsSize(), 0u);
            const auto overloaded = Write(runtime, sender, shard, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
            if (variantIndex == 0) {
                UNIT_ASSERT_VALUES_EQUAL(overloaded.GetOverloadSubscribed(), subscriptionSequence);
            }
        }
        CommitLock(runtime, sender, shard, writeLock,
            NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, shard), 1u);

        blockedChanges.Stop().Unblock();
        const auto ready = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvOverloadReady>(sender);
        UNIT_ASSERT_VALUES_EQUAL(ready->Get()->Record.GetTabletID(), shard);
        UNIT_ASSERT_VALUES_EQUAL(ready->Get()->Record.GetSeqNo(), subscriptionSequence);
        UNIT_ASSERT_VALUES_EQUAL(ReadChangeQueueSize(runtime, shard), 0u);
        CommitLock(runtime, sender, shard, writeLock);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId),
            "key = 1, value = 10\nkey = 2, value = 20\n");
    }
    using TWriteRequestPtr = std::unique_ptr<NEvents::TDataEvents::TEvWrite>;
    using TModifyWriteRequestCallback = std::function<void(const TWriteRequestPtr&)>;

    void PrepareMultiShardWrite(
            TTestActorRuntime& runtime,
            const TActorId& sender,
            const TTableId& tableId,
            ui64 txId, ui64& coordinator, ui64& minStep, ui64& maxStep,
            ui64 shardId,
            i32 key,
            i32 value,
            ui64 arbiterShard,
            const std::vector<ui64>& sendingShards,
            const std::vector<ui64>& receivingShards,
            const TModifyWriteRequestCallback& modifyWriteRequest = [](auto&){})
    {
        Cerr << "========= Sending prepare to " << shardId << " =========" << Endl;

        auto req = std::make_unique<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE);

        const std::vector<ui32> columnIds({ 1, 2 });

        TVector<TCell> cells;
        cells.push_back(TCell::Make(key));
        cells.push_back(TCell::Make(value));
        TSerializedCellMatrix matrix(cells, 1, columnIds.size());
        TString data = matrix.ReleaseBuffer();
        const ui64 payloadIndex = req->AddPayload(TRope(std::move(data)));
        req->AddOperation(NKikimrDataEvents::TEvWrite_TOperation::OPERATION_UPSERT, tableId, columnIds, payloadIndex, NKikimrDataEvents::FORMAT_CELLVEC);

        auto* kqpLocks = req->Record.MutableLocks();
        kqpLocks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        if (arbiterShard) {
            kqpLocks->SetArbiterShard(arbiterShard);
        }
        for (ui64 sendingShard : sendingShards) {
            kqpLocks->AddSendingShards(sendingShard);
        }
        for (ui64 receivingShard : receivingShards) {
            kqpLocks->AddReceivingShards(receivingShard);
        }

        modifyWriteRequest(req);

        SendViaPipeCache(runtime, shardId, sender, std::move(req));

        auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
        auto* msg = ev->Get();
        UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        minStep = Max(minStep, msg->Record.GetMinStep());
        maxStep = Min(maxStep, msg->Record.GetMaxStep());
        UNIT_ASSERT_VALUES_EQUAL(msg->Record.DomainCoordinatorsSize(), 1);
        if (coordinator == 0) {
            coordinator = msg->Record.GetDomainCoordinators(0);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(coordinator, msg->Record.GetDomainCoordinators(0));
        }
    }

    void RunUpsertWithArbiter(
            TTestActorRuntime& runtime,
            const TTableId& tableId,
            const std::vector<ui64>& shards,
            const ui64 txId,
            const size_t expectedReadSets,
            int keyBase = 1,
            int keyFactor = 10,
            const std::unordered_set<size_t>& shardsWithoutPrepare = {},
            const std::unordered_set<size_t>& shardsWithBrokenLocks = {},
            NKikimrDataEvents::TEvWriteResult::EStatus expectedStatus = NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
            const std::unordered_map<ui64, NKikimrDataEvents::TEvWriteResult::EStatus>& expectedShardStatus = {})
    {
        auto sender = runtime.AllocateEdgeActor();

        ui64 coordinator = 0;
        ui64 minStep = 0;
        ui64 maxStep = Max<ui64>();

        size_t expectedResults = 0;
        for (size_t i = 0; i < shards.size(); ++i) {
            if (shardsWithoutPrepare.contains(i)) {
                continue;
            }

            const ui64 shardId = shards.at(i);
            const i32 key = i * keyFactor + keyBase;
            const i32 value = key * keyFactor + keyBase;

            PrepareMultiShardWrite(
                runtime,
                sender,
                tableId,
                txId, coordinator, minStep, maxStep,
                shardId,
                key,
                value,
                /* arbiter */ shards.at(0),
                /* sending */ shards,
                /* receiving */ shards,
                [&](const TWriteRequestPtr& req) {
                    // We use a lock that should have never existed to simulate a broken lock
                    if (shardsWithBrokenLocks.contains(i)) {
                        auto* kqpLock = req->Record.MutableLocks()->AddLocks();
                        kqpLock->SetLockId(txId);
                        kqpLock->SetDataShard(shardId);
                        kqpLock->SetGeneration(1);
                        kqpLock->SetCounter(1);
                        kqpLock->SetSchemeShard(tableId.PathId.OwnerId);
                        kqpLock->SetPathId(tableId.PathId.LocalPathId);
                    }
                });

            ++expectedResults;
        }

        size_t observedReadSets = 0;
        auto observeReadSets = runtime.AddObserver<TEvTxProcessing::TEvReadSet>(
            [&](TEvTxProcessing::TEvReadSet::TPtr&) {
                ++observedReadSets;
            });

        Cerr << "========= Sending propose to coordinator " << coordinator << " =========" << Endl;
        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = true,
            });

        Cerr << "========= Waiting for write results =========" << Endl;
        for (size_t i = 0; i < expectedResults; ++i) {
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            auto* msg = ev->Get();
            auto it = expectedShardStatus.find(msg->Record.GetOrigin());
            if (it != expectedShardStatus.end()) {
                UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), it->second);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetStatus(), expectedStatus);
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(observedReadSets, expectedReadSets);
    }

    Y_UNIT_TEST(UpsertNoLocksArbiter) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10, 20, 30));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);

        RunUpsertWithArbiter(
            runtime, tableId, shards,
            /* txId */ 1000001,
            // arbiter will send 6 readsets (3 decisions + 3 expectations)
            // shards will send 2 readsets each (decision + expectation)
            /* expectedReadSets */ 6 + 3 * 2);

        Cerr << "========= Checking table =========" << Endl;
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState,
                "key = 1, value = 11\n"
                "key = 11, value = 111\n"
                "key = 21, value = 211\n"
                "key = 31, value = 311\n");
        }
    }

    Y_UNIT_TEST(UpsertLostPrepareArbiter) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10, 20, 30));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);

        for (size_t i = 0; i < shards.size(); ++i) {
            RunUpsertWithArbiter(
                runtime, tableId, shards,
                /* txId */ 1000001 + i,
                // arbiter will send 3 or 6 readsets (3 nodata or 3 decisions + 3 expectations)
                // shards will send 1 or 2 readsets each (nodata or decistion + expectation)
                /* expectedReadSets */ (i == 0 ? 3 + 3 * 2 : 6 + 2 * 2 + 1),
                /* keyBase */ 1 + i,
                /* keyFactor */ 10,
                /* shardsWithoutPrepare */ { i },
                /* shardsWithBrokenLocks */ {},
                /* expectedStatus */ NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED);
        }

        Cerr << "========= Checking table =========" << Endl;
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "");
        }
    }

    Y_UNIT_TEST(UpsertBrokenLockArbiter) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10, 20, 30));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);

        for (size_t i = 0; i < shards.size(); ++i) {
            RunUpsertWithArbiter(
                runtime, tableId, shards,
                /* txId */ 1000001 + i,
                // arbiter will send 3 or 6 readsets (3 aborts or 3 decisions + 3 expectations)
                // shards will send 1 or 2 readsets each (abort or decision + expectation)
                /* expectedReadSets */ (i == 0 ? 3 + 3 * 2 : 6 + 2 * 2 + 1),
                /* keyBase */ 1 + i,
                /* keyFactor */ 10,
                /* shardsWithoutPrepare */ {},
                /* shardsWithBrokenLocks */ { i },
                /* expectedStatus */ NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED,
                /* expectedShardStatus */ { { shards[i], NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN } });
        }

        Cerr << "========= Checking table =========" << Endl;
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "");
        }
    }

    Y_UNIT_TEST(UpsertNoLocksArbiterRestart) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10, 20, 30));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);

        ui64 txId = 1000001;
        ui64 coordinator = 0;
        ui64 minStep = 0;
        ui64 maxStep = Max<ui64>();

        for (size_t i = 0; i < shards.size(); ++i) {
            ui64 shardId = shards.at(i);
            i32 key = 10 * i + 1;
            i32 value = 100 * i + 11;
            PrepareMultiShardWrite(
                runtime,
                sender,
                tableId,
                txId, coordinator, minStep, maxStep,
                shardId,
                key,
                value,
                /* arbiter */ shards.at(0),
                /* sending */ shards,
                /* receiving */ shards);
        }

        std::vector<TEvTxProcessing::TEvReadSet::TPtr> blockedReadSets;
        auto blockReadSets = runtime.AddObserver<TEvTxProcessing::TEvReadSet>(
            [&](TEvTxProcessing::TEvReadSet::TPtr& ev) {
                Cerr << "... blocking readset" << Endl;
                blockedReadSets.push_back(std::move(ev));
            });

        Cerr << "========= Sending propose to coordinator " << coordinator << " =========" << Endl;
        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = true,
            });

        // arbiter will send 3 expectations
        // shards will send 1 commit decision + 1 expectation
        size_t expectedReadSets = 3 + 3 * 2;
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReadSets.size(), expectedReadSets);

        // Reboot arbiter
        blockedReadSets.clear();
        Cerr << "========= Rebooting arbiter =========" << Endl;
        RebootTablet(runtime, shards.at(0), sender);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReadSets.size(), expectedReadSets);

        blockReadSets.Remove();
        Cerr << "========= Unblocking readsets =========" << Endl;
        for (auto& ev : blockedReadSets) {
            runtime.Send(ev.Release(), 0, true);
        }
        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "========= Checking table =========" << Endl;
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState,
                "key = 1, value = 11\n"
                "key = 11, value = 111\n"
                "key = 21, value = 211\n"
                "key = 31, value = 311\n");
        }
    }

    Y_UNIT_TEST(UpsertLostPrepareArbiterRestart) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10, 20, 30));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);

        ui64 txId = 1000001;
        ui64 coordinator = 0;
        ui64 minStep = 0;
        ui64 maxStep = Max<ui64>();

        // Note: we skip prepare at the last shard, so tx must abort
        for (size_t i = 0; i < shards.size()-1; ++i) {
            ui64 shardId = shards.at(i);
            i32 key = 10 * i + 1;
            i32 value = 100 * i + 11;
            PrepareMultiShardWrite(
                runtime,
                sender,
                tableId,
                txId, coordinator, minStep, maxStep,
                shardId,
                key,
                value,
                /* arbiter */ shards.at(0),
                /* sending */ shards,
                /* receiving */ shards);
        }

        std::vector<TEvTxProcessing::TEvReadSet::TPtr> blockedReadSets;
        auto blockReadSets = runtime.AddObserver<TEvTxProcessing::TEvReadSet>(
            [&](TEvTxProcessing::TEvReadSet::TPtr& ev) {
                Cerr << "... blocking readset" << Endl;
                blockedReadSets.push_back(std::move(ev));
            });

        Cerr << "========= Sending propose to coordinator " << coordinator << " =========" << Endl;
        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
                .Volatile = true,
            });

        // arbiter will send 3 expectations
        // shards will send 1 commit decision + 1 expectation
        size_t expectedReadSets = 3 + 2 * 2;
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReadSets.size(), expectedReadSets);

        // Reboot arbiter
        blockedReadSets.clear();
        Cerr << "========= Rebooting arbiter =========" << Endl;
        RebootTablet(runtime, shards.at(0), sender);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blockedReadSets.size(), expectedReadSets);

        blockReadSets.Remove();
        Cerr << "========= Unblocking readsets =========" << Endl;
        for (auto& ev : blockedReadSets) {
            runtime.Send(ev.Release(), 0, true);
        }
        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "========= Checking table =========" << Endl;
        {
            auto tableState = ReadTable(server, shards, tableId);
            UNIT_ASSERT_VALUES_EQUAL(tableState, "");
        }
    }

    Y_UNIT_TEST(ImmediateAndPlannedCommittedOpsRace) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            // It's easier to reproduce without volatile transactions, since
            // then we can block pipeline by blocking readsets
            .SetEnableDataShardVolatileTransactions(false)
            // We need to block transaction post validation, which is
            // impossible with volatile execution.
            .SetEnableDataShardWriteAlwaysVolatile(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        TVector<TShardedTableOptions::TColumn> columns{
            {"key", "Int32", true, false},
            {"value", "Int32", false, false},
        };

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        const ui64 lockTxId1 = 1234567890001;
        const ui64 lockTxId2 = 1234567890002;
        const ui64 lockTxId3 = 1234567890003;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle1(lockTxId1, runtime.GetActorSystem(0));
        NLongTxService::TLockHandle lockHandle2(lockTxId2, runtime.GetActorSystem(0));
        NLongTxService::TLockHandle lockHandle3(lockTxId3, runtime.GetActorSystem(0));

        auto shard1 = shards.at(0);
        auto shard1actor = ResolveTablet(runtime, shard1);
        auto shard2 = shards.at(1);

        NKikimrDataEvents::TLock lock1shard1;
        NKikimrDataEvents::TLock lock1shard2;
        NKikimrDataEvents::TLock lock2;

        // 1. Make a read (lock1 shard1)
        auto read1sender = runtime.AllocateEdgeActor();
        {
            Cerr << "... making a read from " << shard1 << Endl;
            auto req = std::make_unique<TEvDataShard::TEvRead>();
            {
                auto& record = req->Record;
                record.SetReadId(1);
                record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
                record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
                record.AddColumns(1);
                record.AddColumns(2);
                record.SetLockTxId(lockTxId1);
                record.SetLockNodeId(lockNodeId);
                record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
                i32 key = 1;
                TVector<TCell> keys;
                keys.push_back(TCell::Make(key));
                req->Keys.push_back(TSerializedCellVec(TSerializedCellVec::Serialize(keys)));
            }
            ForwardToTablet(runtime, shard1, read1sender, req.release());
            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(read1sender);
            auto* res = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetFinished(), true);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetTxLocks().size(), 1u);
            lock1shard1 = res->Record.GetTxLocks().at(0);
            UNIT_ASSERT_C(lock1shard1.GetCounter() < 1000, "Unexpected lock in the result: " << lock1shard1.ShortDebugString());
        }

        // 2. Make an uncommitted write (lock1 shard2)
        {
            Cerr << "... making an uncommmited write to " << shard2 << Endl;
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                11, 1101);
            req->SetLockId(lockTxId1, lockNodeId);
            auto result = Write(runtime, sender, shard2, std::move(req));
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock1shard2 = result.GetTxLocks().at(0);
            UNIT_ASSERT_C(lock1shard2.GetCounter() < 1000, "Unexpected lock in the result: " << lock1shard2.ShortDebugString());
        }

        // 3. Make an uncommitted write (lock2 shard1)
        {
            Cerr << "... making an uncommmited write to " << shard1 << Endl;
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                2, 202);
            req->SetLockId(lockTxId2, lockNodeId);
            auto result = Write(runtime, sender, shard1, std::move(req));
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock2 = result.GetTxLocks().at(0);
            UNIT_ASSERT_C(lock2.GetCounter() < 1000, "Unexpected lock in the result: " << lock2.ShortDebugString());
        }

        // 4. Break lock2 so later we could make an aborted distributed commit
        {
            Cerr << "... making an immediate write to " << shard1 << Endl;
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                2, 203);
            Write(runtime, sender, shard1, std::move(req));
        }

        // Start blocking readsets
        TBlockEvents<TEvTxProcessing::TEvReadSet> blockedReadSets(runtime);

        // Prepare an upsert (readsets flow between shards)
        ui64 txId1 = 1234567890011;
        auto tx1sender = runtime.AllocateEdgeActor();
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                3, 304);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req1->Record.MutableLocks()->AddSendingShards(shard1);
            req1->Record.MutableLocks()->AddSendingShards(shard2);
            req1->Record.MutableLocks()->AddReceivingShards(shard1);
            req1->Record.MutableLocks()->AddReceivingShards(shard2);
            *req1->Record.MutableLocks()->AddLocks() = lock1shard1;

            auto req2 = MakeWriteRequestOneKeyValue(
                txId1,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                13, 1304);
            req2->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req2->Record.MutableLocks()->AddSendingShards(shard1);
            req2->Record.MutableLocks()->AddSendingShards(shard2);
            req2->Record.MutableLocks()->AddReceivingShards(shard1);
            req2->Record.MutableLocks()->AddReceivingShards(shard2);
            *req2->Record.MutableLocks()->AddLocks() = lock1shard2;

            Cerr << "... preparing tx1 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx1sender, shard1, std::move(req1));
            Cerr << "... preparing tx1 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx1sender, shard2, std::move(req2));

            ui64 minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            ui64 maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());

            Cerr << "... planning tx1 at " << coordinator << Endl;
            SendProposeToCoordinator(
                runtime, tx1sender, shards, {
                    .TxId = txId1,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                });
        }

        runtime.WaitFor("blocked readsets", [&]{ return blockedReadSets.size() >= 2; });
        UNIT_ASSERT_VALUES_EQUAL(blockedReadSets.size(), 2u);

        // Start blocking new plan steps
        TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlanSteps(runtime);

        // Prepare an upsert (readset flows from shard 1 to shard 2, already broken)
        // Must not conflict with other transactions
        ui64 txId2 = 1234567890012;
        auto tx2sender = runtime.AllocateEdgeActor();
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId2,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                5, 505);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req1->Record.MutableLocks()->AddSendingShards(shard1);
            req1->Record.MutableLocks()->AddReceivingShards(shard2);
            *req1->Record.MutableLocks()->AddLocks() = lock2;

            auto req2 = MakeWriteRequestOneKeyValue(
                txId2,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                15, 1505);
            req2->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req2->Record.MutableLocks()->AddSendingShards(shard1);
            req2->Record.MutableLocks()->AddReceivingShards(shard2);

            Cerr << "... preparing tx2 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx2sender, shard1, std::move(req1));
            Cerr << "... preparing tx2 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx2sender, shard2, std::move(req2));

            ui64 minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            ui64 maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());

            Cerr << "... planning tx2 at " << coordinator << Endl;
            SendProposeToCoordinator(
                runtime, tx2sender, shards, {
                    .TxId = txId2,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                });
        }

        runtime.WaitFor("blocked plan steps", [&]{ return blockedPlanSteps.size() >= 2; });
        UNIT_ASSERT_VALUES_EQUAL(blockedPlanSteps.size(), 2u);

        // Block TEvPrivate::TEvProgressTransaction for shard1
        TBlockEvents<IEventHandle> blockedProgress(runtime,
            [&](const TAutoPtr<IEventHandle>& ev) {
                return ev->GetRecipientRewrite() == shard1actor &&
                    ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 0;
            });

        blockedPlanSteps.Unblock();
        runtime.WaitFor("blocked progress", [&]{ return blockedProgress.size() >= 1; });
        runtime.SimulateSleep(TDuration::MilliSeconds(1)); // let it commit
        UNIT_ASSERT_VALUES_EQUAL(blockedProgress.size(), 1u);

        // Make an unrelated immediate write, this will pin write (and future snapshot) version to tx2
        {
            Cerr << "... making an immediate write to " << shard1 << Endl;
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                4, 406);
            Write(runtime, sender, shard1, std::move(req));
        }

        // Block commit attempts at shard1
        TBlockEvents<TEvBlobStorage::TEvPut> blockedCommits(runtime,
            [&](const TEvBlobStorage::TEvPut::TPtr& ev) {
                auto* msg = ev->Get();
                return msg->Id.TabletID() == shard1 && msg->Id.Channel() == 0;
            });

        // Make an uncommitted write to a key overlapping with tx1
        // Since tx1 has been validated, and reads are pinned at tx2, tx3 will
        // be after tx1 and blocked by a read dependency. Since tx2 has not
        // entered the pipeline yet, version will not be above tx2.
        auto tx3sender = runtime.AllocateEdgeActor();
        {
            Cerr << "... starting uncommitted upsert at " << shard1 << Endl;
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                3, 307);
            req->SetLockId(lockTxId3, lockNodeId);
            runtime.SendToPipe(shard1, tx3sender, req.release());
        }

        // Wait for some time and make sure there have been no unexpected
        // commits, which would indicate the upsert is blocked by tx1.
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        size_t commitsBeforeTx2 = blockedCommits.size();
        UNIT_ASSERT_VALUES_EQUAL_C(commitsBeforeTx2, 0u,
            "The uncommitted upsert didn't block. Something may have changed and the test needs to be revised.");

        // Now, while blocking commits, unblock progress and let tx2 to execute,
        // which will abort due to broken locks.
        blockedProgress.Unblock();
        blockedProgress.Stop();

        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        size_t commitsAfterTx2 = blockedCommits.size() - commitsBeforeTx2;
        Cerr << "... observed " << commitsAfterTx2 << " commits after tx2 unblock" << Endl;
        UNIT_ASSERT_C(commitsAfterTx2 >= 2,
            "Expected tx2 to produce at least 2 commits (store out rs + abort tx)"
            << ", observed " << commitsAfterTx2 << ". Something may have changed.");

        // Now, while still blocking commits, unblock readsets
        // Everything will unblock and execute tx1 then tx3
        blockedReadSets.Unblock();
        blockedReadSets.Stop();

        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        size_t commitsAfterTx3 = blockedCommits.size() - commitsAfterTx2 - commitsBeforeTx2;
        Cerr << "... observed " << commitsAfterTx3 << " more commits after readset unblock" << Endl;
        UNIT_ASSERT_C(commitsAfterTx3 >= 2,
            "Expected at least 2 commits after readset unblock (tx1, tx3), but only "
            << commitsAfterTx3 << " have been observed.");

        // Finally, stop blocking commits
        // We expect completion handlers to run in tx3, tx1, tx2 order, triggering the bug
        blockedCommits.Unblock();
        blockedCommits.Stop();

        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        // Check tx3 reply
        {
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx3sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        // Check tx1 reply
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        // Check tx2 reply
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx2sender);
            UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx2sender);
            UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        }
    }

    Y_UNIT_TEST(PreparedDistributedWritePageFault) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataShardVolatileTransactions(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        // Use a policy without levels and very small page sizes, effectively making each row on its own page
        NLocalDb::TCompactionPolicyPtr policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;

        auto opts = TShardedTableOptions()
                .Columns({{"key", "Int32", true, false},
                          {"value", "Int32", false, false}})
                .Policy(policy.Get());
        const auto& columns = opts.Columns_;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table", opts);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        const ui64 lockTxId1 = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle1(lockTxId1, runtime.GetActorSystem(0));

        auto shard1 = shards.at(0);
        NKikimrDataEvents::TLock lock1shard1;

        // 1. Make an uncommitted write (lock1 shard1)
        {
            Cerr << "... making an uncommmited write to " << shard1 << Endl;
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                1, 11);
            req->SetLockId(lockTxId1, lockNodeId);
            auto result = Write(runtime, sender, shard1, std::move(req));
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock1shard1 = result.GetTxLocks().at(0);
            UNIT_ASSERT_C(lock1shard1.GetCounter() < 1000, "Unexpected lock in the result: " << lock1shard1.ShortDebugString());
        }

        // 2. Compact and reboot the tablet
        Cerr << "... compacting shard " << shard1 << Endl;
        CompactTable(runtime, shard1, tableId, false);
        Cerr << "... rebooting shard " << shard1 << Endl;
        RebootTablet(runtime, shard1, sender);
        runtime.SimulateSleep(TDuration::Seconds(1));

        // 3. Prepare a distributed write (single shard for simplicity)
        ui64 txId1 = 1234567890011;
        auto tx1sender = runtime.AllocateEdgeActor();
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                1, 22);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);

            Cerr << "... preparing tx1 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx1sender, shard1, std::move(req1));

            // Reboot, making sure tx is only loaded after it's planned
            // This causes tx to skip conflicts cache and go to execution
            // The first attempt to execute will page fault looking for conflicts
            // Tx will be released, and will trigger the bug on restore
            Cerr << "... rebooting shard " << shard1 << Endl;
            RebootTablet(runtime, shard1, sender);
            runtime.SimulateSleep(TDuration::Seconds(1));

            ui64 minStep = res1.GetMinStep();
            ui64 maxStep = res1.GetMaxStep();

            Cerr << "... planning tx1 at " << coordinator << Endl;
            SendProposeToCoordinator(
                runtime, tx1sender, { shard1 }, {
                    .TxId = txId1,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                });
        }

        // 4. Check tx1 reply (it must succeed)
        {
            Cerr << "... waiting for tx1 result" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }
    }

    Y_UNIT_TEST(DelayedVolatileTxAndEvWrite) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataShardVolatileTransactions(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, a int, b int, c int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS");

        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        const auto tableId = ResolveTableId(server, sender, "/Root/table");

        auto [tablesMap, ownerId_] = GetTablesByPathId(server, shards.at(0));

        // Start blocking readsets
        TBlockEvents<TEvTxProcessing::TEvReadSet> blockedReadSets(runtime);

        // Prepare a distributed upsert
        Cerr << "... starting a distributed upsert" << Endl;
        auto upsertFuture = KqpSimpleSend(runtime, R"(
            UPSERT INTO `/Root/table` (key, a, b, c) VALUES (1, 2, 2, 2), (11, 12, 12, 12);
        )");
        runtime.WaitFor("blocked readsets", [&]{ return blockedReadSets.size() >= 4; });

        // 1. Make an upsert to (key, b)
        {
            Cerr << "... making a write to " << shards.at(0) << Endl;
            auto req = MakeWriteRequest(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                { 1_ui32, 3_ui32 },
                { TCell::Make(1_i32), TCell::Make(3_i32) });
            Write(runtime, sender, shards.at(0), std::move(req));
        }

        // 1. Make an upsert to (key, c)
        {
            Cerr << "... making a write to " << shards.at(0) << Endl;
            auto req = MakeWriteRequest(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                { 1_ui32, 4_ui32 },
                { TCell::Make(1_i32), TCell::Make(4_i32) });
            Write(runtime, sender, shards.at(0), std::move(req));
        }

        // Unblock readsets
        blockedReadSets.Stop().Unblock();

        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        // Make a validating read, the volatile tx changes must not be lost
        Cerr << "... validating table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, a, b, c FROM `/Root/table` ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 2 } items { int32_value: 3 } items { int32_value: 4 } }, "
            "{ items { int32_value: 11 } items { int32_value: 12 } items { int32_value: 12 } items { int32_value: 12 } }");
    }

    Y_UNIT_TEST(DoubleWriteUncommittedThenDoubleReadWithCommit) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(2)
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key Int64, index Int64, value Int64, ballast String, PRIMARY KEY (key, index));
            )"),
            "SUCCESS");

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, index, value) VALUES
                (251, 0, 1000),
                (251, 1, 1001),
                (251, 2, 1002),
                (251, 3, 1003),
                (251, 4, 1004),
                (251, 5, 1005),
                (252, 0, 2000),
                (252, 1, 2001),
                (252, 2, 2002),
                (252, 3, 2003),
                (252, 4, 2004),
                (252, 5, 2005);
        )");

        TString sqlWrite = R"(
            DECLARE $write0 AS List<Struct<key:Int64, index:Int64, value:Int64>>;
            DECLARE $ballast AS Bytes;
            $write0_keys = (SELECT DISTINCT(key) FROM AS_TABLE($write0));
            $write0_last_index = (
                SELECT w.key AS key, MAX(t.index) AS index
                FROM $write0_keys AS w
                INNER JOIN `/Root/table` AS t ON t.key = w.key
                GROUP BY w.key
            );
            UPSERT INTO `/Root/table` (
                SELECT w.key AS key,
                    COALESCE(li.index + 1, 0) + w.index AS index,
                    w.value AS value,
                    $ballast AS ballast
                FROM AS_TABLE($write0) AS w
                LEFT JOIN $write0_last_index AS li ON li.key = w.key
            );
        )";

        TString sqlRead = R"(
            DECLARE $read0 AS Int64;
            DECLARE $read1 AS Int64;
            SELECT index, value FROM `/Root/table` WHERE key = $read0 ORDER BY index;
            SELECT index, value FROM `/Root/table` WHERE key = $read1 ORDER BY index;
        )";

        TString sessionId = CreateSessionRPC(runtime, "/Root");

        // auto chunkReads = runtime.AddObserver<TEvDataShard::TEvRead>(
        //     [&](TEvDataShard::TEvRead::TPtr& ev) {
        //         ev->Get()->Record.SetMaxRowsInResult(1);
        //     });

        Cerr << "... sending write request" << Endl;
        Ydb::Table::ExecuteDataQueryRequest writeRequest;
        writeRequest.set_session_id(sessionId);
        writeRequest.mutable_tx_control()->set_commit_tx(false);
        writeRequest.mutable_tx_control()->mutable_begin_tx()->mutable_serializable_read_write();
        writeRequest.mutable_query()->set_yql_text(sqlWrite);
        auto& writeParams = *writeRequest.mutable_parameters();
        if (auto* p = &writeParams["$write0"]) {
            auto* t = p->mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type();
            if (auto* m = t->add_members()) {
                m->set_name("key");
                m->mutable_type()->set_type_id(Ydb::Type::INT64);
            }
            if (auto* m = t->add_members()) {
                m->set_name("index");
                m->mutable_type()->set_type_id(Ydb::Type::INT64);
            }
            if (auto* m = t->add_members()) {
                m->set_name("value");
                m->mutable_type()->set_type_id(Ydb::Type::INT64);
            }
            if (auto* row = p->mutable_value()->add_items()) {
                row->add_items()->set_int64_value(251);
                row->add_items()->set_int64_value(0);
                row->add_items()->set_int64_value(5001);
            }
            if (auto* row = p->mutable_value()->add_items()) {
                row->add_items()->set_int64_value(252);
                row->add_items()->set_int64_value(0);
                row->add_items()->set_int64_value(5002);
            }
        }
        if (auto* p = &writeParams["$ballast"]) {
            p->mutable_type()->set_type_id(Ydb::Type::STRING);
            p->mutable_value()->set_bytes_value("xxx");
        }
        auto writeResponse = AwaitResponse(runtime, SendRequest(runtime, std::move(writeRequest), "/Root"));
        UNIT_ASSERT_C(writeResponse.operation().status() == Ydb::StatusIds::SUCCESS, "ERROR: " << writeResponse.operation().status());
        Ydb::Table::ExecuteQueryResult writeResult;
        writeResponse.operation().result().UnpackTo(&writeResult);
        TString txId = writeResult.tx_meta().id();

        Cerr << "... sending read request" << Endl;
        Ydb::Table::ExecuteDataQueryRequest readRequest;
        readRequest.set_session_id(sessionId);
        readRequest.mutable_tx_control()->set_commit_tx(true);
        readRequest.mutable_tx_control()->set_tx_id(txId);
        readRequest.mutable_query()->set_yql_text(sqlRead);
        auto& readParams = *readRequest.mutable_parameters();
        if (auto* p = &readParams["$read0"]) {
            p->mutable_type()->set_type_id(Ydb::Type::INT64);
            p->mutable_value()->set_int64_value(251);
        }
        if (auto* p = &readParams["$read1"]) {
            p->mutable_type()->set_type_id(Ydb::Type::INT64);
            p->mutable_value()->set_int64_value(252);
        }
        auto readResponse = AwaitResponse(runtime, SendRequest(runtime, std::move(readRequest), "/Root"));
        UNIT_ASSERT_C(readResponse.operation().status() == Ydb::StatusIds::SUCCESS, "ERROR: " << readResponse.operation().status());
        Ydb::Table::ExecuteQueryResult readResult;
        readResponse.operation().result().UnpackTo(&readResult);
        UNIT_ASSERT_VALUES_EQUAL(FormatResult(readResult),
            "{ items { int64_value: 0 } items { int64_value: 1000 } }, "
            "{ items { int64_value: 1 } items { int64_value: 1001 } }, "
            "{ items { int64_value: 2 } items { int64_value: 1002 } }, "
            "{ items { int64_value: 3 } items { int64_value: 1003 } }, "
            "{ items { int64_value: 4 } items { int64_value: 1004 } }, "
            "{ items { int64_value: 5 } items { int64_value: 1005 } }, "
            "{ items { int64_value: 6 } items { int64_value: 5001 } }\n"
            "{ items { int64_value: 0 } items { int64_value: 2000 } }, "
            "{ items { int64_value: 1 } items { int64_value: 2001 } }, "
            "{ items { int64_value: 2 } items { int64_value: 2002 } }, "
            "{ items { int64_value: 3 } items { int64_value: 2003 } }, "
            "{ items { int64_value: 4 } items { int64_value: 2004 } }, "
            "{ items { int64_value: 5 } items { int64_value: 2005 } }, "
            "{ items { int64_value: 6 } items { int64_value: 5002 } }");
        Cerr << readResult.DebugString();
    }

    Y_UNIT_TEST(WriteCommitVersion) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10, 20));;
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002),
                (21, 1003);
        )");

        std::deque<std::optional<TRowVersion>> commitVersions;
        auto commitVersionObserver = runtime.AddObserver<NKikimr::NEvents::TDataEvents::TEvWriteResult>([&](auto& ev) {
            auto* msg = ev->Get();
            if (msg->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                if (msg->Record.HasCommitVersion()) {
                    commitVersions.emplace_back(TRowVersion::FromProto(msg->Record.GetCommitVersion()));
                } else {
                    commitVersions.emplace_back();
                }
            }
        });

        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 2001);
                SELECT key, value FROM `/Root/table` WHERE key < 10 ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 2 } items { int32_value: 2001 } }"
        );
        UNIT_ASSERT_VALUES_EQUAL(commitVersions.size(), 1u);
        UNIT_ASSERT_C(!commitVersions.front(), "Unexpected commit version: " << commitVersions.front().value());
        commitVersions.clear();

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(SELECT 1)"),
            "{ items { int32_value: 1 } }"
        );
        UNIT_ASSERT_VALUES_EQUAL(commitVersions.size(), 1u);
        UNIT_ASSERT_C(commitVersions.front(), "Missing commit version");

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, value FROM `/Root/table` WHERE key < 20 ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 2 } items { int32_value: 2001 } }, "
            "{ items { int32_value: 11 } items { int32_value: 1002 } }"
        );

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (12, 3001);
            )"),
            "<empty>"
        );
        UNIT_ASSERT_VALUES_EQUAL(commitVersions.size(), 2u);
        UNIT_ASSERT_C(commitVersions[0] < commitVersions[1],
            "Unexpected commit version: " << commitVersions[0].value() << " then " << commitVersions[1].value()
        );

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES
                    (13, 4001),
                    (22, 4002);
            )"),
            "<empty>"
        );
        UNIT_ASSERT_VALUES_EQUAL(commitVersions.size(), 4u);
        UNIT_ASSERT_C(commitVersions[1] < commitVersions[2] && commitVersions[2] == commitVersions[3],
            "Unexpected commit version: " << commitVersions[1].value() << " then "
            << commitVersions[2].value() << " and " << commitVersions[3].value()
        );
    }

    Y_UNIT_TEST(WriteUniqueRowsInsertDuplicateBeforeCommit) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/counts` (key int, rows int, PRIMARY KEY (key));
                CREATE TABLE `/Root/rows` (key int, subkey int, value int, PRIMARY KEY (key, subkey));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/counts` (key, rows) VALUES
                (42, 2);
            UPSERT INTO `/Root/rows` (key, subkey, value) VALUES
                (42, 1, 101),
                (42, 2, 102);
        )");

        TString sessionId1, txId1;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId1, txId1, R"(
                UPDATE `/Root/counts` SET rows = rows + 1 WHERE key = 42;
                SELECT rows FROM `/Root/counts` WHERE key = 42;
            )"),
            "{ items { int32_value: 3 } }"
        );

        TString sessionId2, txId2;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId2, txId2, R"(
                UPDATE `/Root/counts` SET rows = rows + 1 WHERE key = 42;
                SELECT rows FROM `/Root/counts` WHERE key = 42;
            )"),
            "{ items { int32_value: 3 } }"
        );

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId2, txId2, R"(
                INSERT INTO `/Root/rows` (key, subkey, value) VALUES
                    (42, 3, 203);
            )"),
            "<empty>"
        );

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId1, txId1, R"(
                INSERT INTO `/Root/rows` (key, subkey, value) VALUES
                    (42, 3, 303);
            )"),
            "ERROR: ABORTED"
        );
    }

    Y_UNIT_TEST(WriteUniqueRowsInsertDuplicateAtCommit) {
        // KQP will flush INSERTs before commit, so this test uses the TTransactionState
        // helper instead of SQL statements.
        using namespace NKikimr::NDataShard::NTxHelpers;
        using TOperation = NKikimr::NDataShard::NTxHelpers::TWriteOperation;

        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/counts` (key int, rows int, PRIMARY KEY (key));
                CREATE TABLE `/Root/rows` (key int, subkey int, PRIMARY KEY (key, subkey));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/counts` (key, rows) VALUES
                (42, 2);
            UPSERT INTO `/Root/rows` (key, subkey) VALUES
                (42, 1),
                (42, 2);
        )");

        auto getTableInfo = [&](const TString& table) {
            const auto tableId = ResolveTableId(server, sender, table);
            UNIT_ASSERT(tableId);
            const auto shards = GetTableShards(server, sender, table);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
            return std::pair(tableId, shards[0]);
        };

        const auto [countsTableId, countsTableShard] = getTableInfo("/Root/counts");
        const auto [rowsTableId, rowsTableShard] = getTableInfo("/Root/rows");

        TTransactionState tx1(runtime, NKikimrDataEvents::OPTIMISTIC);

        UNIT_ASSERT_VALUES_EQUAL(
            tx1.ReadKey(countsTableId, countsTableShard, 42),
            "42, 2\n");

        TTransactionState tx2(runtime, NKikimrDataEvents::OPTIMISTIC);

        UNIT_ASSERT_VALUES_EQUAL(
            tx2.ReadKey(countsTableId, countsTableShard, 42),
            "42, 2\n");

        // Insert the (42, 3) row and commit tx2.
        {
            tx2.InitCommit({countsTableShard, rowsTableShard});
            auto w1 = tx2.PrepareCommit(countsTableId, countsTableShard);
            auto w2 = tx2.PrepareCommit(rowsTableId, rowsTableShard, TOperation::Insert(42, 3));
            tx2.SendPlan();
            UNIT_ASSERT_VALUES_EQUAL(w1.NextString(), "OK");
            UNIT_ASSERT_VALUES_EQUAL(w2.NextString(), "OK");
        }

        // Try inserting the (42, 3) row while committing tx1.
        // The commit should fail with STATUS_LOCKS_BROKEN error and not STATUS_CONSTRAINT_VIOLATION
        // because the conflicting row didn't exist at the time of tx1 snapshot.
        {
            tx1.InitCommit({countsTableShard, rowsTableShard});
            auto w1 = tx1.PrepareCommit(countsTableId, countsTableShard);
            auto w2 = tx1.PrepareCommit(rowsTableId, rowsTableShard, TOperation::Insert(42, 3));
            tx1.SendPlan();
            UNIT_ASSERT_VALUES_EQUAL(w1.NextString(), "OK");
            UNIT_ASSERT_VALUES_EQUAL(w2.NextString(), "ERROR: STATUS_LOCKS_BROKEN");
        }
    }

    Y_UNIT_TEST_TWIN(DistributedInsertReadSetWithoutLocks, Volatile) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        auto shard1 = shards.at(0);
        auto shard2 = shards.at(1);

        TVector<TShardedTableOptions::TColumn> columns{
            {"key", "Int32", true, false},
            {"value", "Int32", false, false},
        };

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        // Prepare an insert (readsets flow between shards)
        ui64 txId1 = 1234567890011;
        auto tx1sender = runtime.AllocateEdgeActor();
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId,
                columns,
                2, 1003);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req1->Record.MutableLocks()->AddSendingShards(shard1);
            req1->Record.MutableLocks()->AddSendingShards(shard2);
            req1->Record.MutableLocks()->AddReceivingShards(shard1);
            req1->Record.MutableLocks()->AddReceivingShards(shard2);

            auto req2 = MakeWriteRequestOneKeyValue(
                txId1,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId,
                columns,
                12, 1004);
            req2->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req2->Record.MutableLocks()->AddSendingShards(shard1);
            req2->Record.MutableLocks()->AddSendingShards(shard2);
            req2->Record.MutableLocks()->AddReceivingShards(shard1);
            req2->Record.MutableLocks()->AddReceivingShards(shard2);

            Cerr << "... preparing tx1 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx1sender, shard1, std::move(req1));
            Cerr << "... preparing tx1 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx1sender, shard2, std::move(req2));

            ui64 minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            ui64 maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());

            Cerr << "... planning tx1 at " << coordinator << Endl;
            SendProposeToCoordinator(
                runtime, tx1sender, shards, {
                    .TxId = txId1,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                    .Volatile = Volatile,
                });
        }

        // Check tx1 replies
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            UNIT_ASSERT_C(
                ev1->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED &&
                ev2->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                "Unexpected status: " << ev1->Get()->Record.GetStatus() << " and " << ev2->Get()->Record.GetStatus()
            );
        }

        // Validate commit was fully applied
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, value FROM `/Root/table` ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 2 } items { int32_value: 1003 } }, "
            "{ items { int32_value: 11 } items { int32_value: 1002 } }, "
            "{ items { int32_value: 12 } items { int32_value: 1004 } }"
        );
    }

    Y_UNIT_TEST_TWIN(DistributedInsertWithoutLocks, Volatile) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        auto shard1 = shards.at(0);
        auto shard2 = shards.at(1);

        TVector<TShardedTableOptions::TColumn> columns{
            {"key", "Int32", true, false},
            {"value", "Int32", false, false},
        };

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        // Prepare an insert (readsets flow between shards)
        ui64 txId1 = 1234567890011;
        auto tx1sender = runtime.AllocateEdgeActor();
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId,
                columns,
                2, 1003);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req1->Record.MutableLocks()->AddSendingShards(shard1);
            req1->Record.MutableLocks()->AddSendingShards(shard2);
            req1->Record.MutableLocks()->AddReceivingShards(shard1);
            req1->Record.MutableLocks()->AddReceivingShards(shard2);

            auto req2 = MakeWriteRequestOneKeyValue(
                txId1,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId,
                columns,
                12, 1004);
            req2->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req2->Record.MutableLocks()->AddSendingShards(shard1);
            req2->Record.MutableLocks()->AddSendingShards(shard2);
            req2->Record.MutableLocks()->AddReceivingShards(shard1);
            req2->Record.MutableLocks()->AddReceivingShards(shard2);

            Cerr << "... preparing tx1 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx1sender, shard1, std::move(req1));
            Cerr << "... preparing tx1 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx1sender, shard2, std::move(req2));

            ui64 minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            ui64 maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());

            Cerr << "... planning tx1 at " << coordinator << Endl;
            SendProposeToCoordinator(
                runtime, tx1sender, shards, {
                    .TxId = txId1,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                    .Volatile = Volatile,
                });
        }

        // Check tx1 replies
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            UNIT_ASSERT_C(
                ev1->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED &&
                ev2->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                "Unexpected status: " << ev1->Get()->Record.GetStatus() << " and " << ev2->Get()->Record.GetStatus()
            );
        }

        // Validate commit was not partially applied
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, value FROM `/Root/table` ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 2 } items { int32_value: 1003 } }, "
            "{ items { int32_value: 11 } items { int32_value: 1002 } }, "
            "{ items { int32_value: 12 } items { int32_value: 1004 } }"
        );
    }

    Y_UNIT_TEST_TWIN(DistributedInsertDuplicateWithLocks, Volatile) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        auto shard1 = shards.at(0);
        auto shard2 = shards.at(1);

        TVector<TShardedTableOptions::TColumn> columns{
            {"key", "Int32", true, false},
            {"value", "Int32", false, false},
        };

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        const ui64 lockTxId1 = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle1(lockTxId1, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock1shard1;
        NKikimrDataEvents::TLock lock1shard2;

        // Make a read (lock1 shard1)
        auto read1sender = runtime.AllocateEdgeActor();
        {
            Cerr << "... making a read from " << shard1 << Endl;
            auto req = std::make_unique<TEvDataShard::TEvRead>();
            {
                auto& record = req->Record;
                record.SetReadId(1);
                record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
                record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
                record.AddColumns(1);
                record.AddColumns(2);
                record.SetLockTxId(lockTxId1);
                record.SetLockNodeId(lockNodeId);
                record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
                i32 key = 1;
                TVector<TCell> keys;
                keys.push_back(TCell::Make(key));
                req->Keys.push_back(TSerializedCellVec(TSerializedCellVec::Serialize(keys)));
            }
            ForwardToTablet(runtime, shard1, read1sender, req.release());
            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(read1sender);
            auto* res = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetFinished(), true);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetTxLocks().size(), 1u);
            lock1shard1 = res->Record.GetTxLocks().at(0);
            UNIT_ASSERT_C(lock1shard1.GetCounter() < 1000, "Unexpected lock in the result: " << lock1shard1.ShortDebugString());
        }

        // Make a read (lock1 shard2)
        auto read2sender = runtime.AllocateEdgeActor();
        {
            Cerr << "... making a read from " << shard2 << Endl;
            auto req = std::make_unique<TEvDataShard::TEvRead>();
            {
                auto& record = req->Record;
                record.SetReadId(1);
                record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
                record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
                record.AddColumns(1);
                record.AddColumns(2);
                record.SetLockTxId(lockTxId1);
                record.SetLockNodeId(lockNodeId);
                record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
                i32 key = 11;
                TVector<TCell> keys;
                keys.push_back(TCell::Make(key));
                req->Keys.push_back(TSerializedCellVec(TSerializedCellVec::Serialize(keys)));
            }
            ForwardToTablet(runtime, shard2, read2sender, req.release());
            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(read2sender);
            auto* res = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetFinished(), true);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetTxLocks().size(), 1u);
            lock1shard2 = res->Record.GetTxLocks().at(0);
            UNIT_ASSERT_C(lock1shard2.GetCounter() < 1000, "Unexpected lock in the result: " << lock1shard2.ShortDebugString());
        }

        // Prepare an insert (readsets flow between shards)
        ui64 txId1 = 1234567890011;
        auto tx1sender = runtime.AllocateEdgeActor();
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId,
                columns,
                1, 1003);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req1->Record.MutableLocks()->AddSendingShards(shard1);
            req1->Record.MutableLocks()->AddSendingShards(shard2);
            req1->Record.MutableLocks()->AddReceivingShards(shard1);
            req1->Record.MutableLocks()->AddReceivingShards(shard2);
            *req1->Record.MutableLocks()->AddLocks() = lock1shard1;

            auto req2 = MakeWriteRequestOneKeyValue(
                txId1,
                Volatile ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE : NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId,
                columns,
                12, 1004);
            req2->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req2->Record.MutableLocks()->AddSendingShards(shard1);
            req2->Record.MutableLocks()->AddSendingShards(shard2);
            req2->Record.MutableLocks()->AddReceivingShards(shard1);
            req2->Record.MutableLocks()->AddReceivingShards(shard2);
            *req2->Record.MutableLocks()->AddLocks() = lock1shard2;

            Cerr << "... preparing tx1 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx1sender, shard1, std::move(req1));
            Cerr << "... preparing tx1 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx1sender, shard2, std::move(req2));

            ui64 minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            ui64 maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());

            Cerr << "... planning tx1 at " << coordinator << Endl;
            SendProposeToCoordinator(
                runtime, tx1sender, shards, {
                    .TxId = txId1,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                    .Volatile = Volatile,
                });
        }

        // Check tx1 replies
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender);
            UNIT_ASSERT_C(
                ev1->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION ||
                ev2->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION,
                "Unexpected status: " << ev1->Get()->Record.GetStatus() << " and " << ev2->Get()->Record.GetStatus()
            );
        }

        // Validate commit was not partially applied
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, value FROM `/Root/table` ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 11 } items { int32_value: 1002 } }"
        );
    }

    Y_UNIT_TEST(VolatileAndNonVolatileWritePlanStepCommitFailure) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        auto shard1 = shards.at(0);
        auto shard2 = shards.at(1);

        TVector<TShardedTableOptions::TColumn> columns{
            {"key", "Int32", true, false},
            {"value", "Int32", false, false},
        };

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        // Prepare upsert 1 (non-volatile)
        ui64 txId1 = 1234567890011;
        auto tx1sender = runtime.AllocateEdgeActor();
        ui64 tx1minStep;
        ui64 tx1maxStep;
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                2, 1003);

            auto req2 = MakeWriteRequestOneKeyValue(
                txId1,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                12, 1003);

            Cerr << "... preparing tx1 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx1sender, shard1, std::move(req1));
            Cerr << "... preparing tx1 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx1sender, shard2, std::move(req2));

            tx1minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            tx1maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());
        }

        // Prepare upsert 2 (volatile)
        ui64 txId2 = 1234567890012;
        auto tx2sender = runtime.AllocateEdgeActor();
        ui64 tx2minStep;
        ui64 tx2maxStep;
        {
            auto req1 = MakeWriteRequestOneKeyValue(
                txId2,
                NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                2, 1004);
            req1->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req1->Record.MutableLocks()->AddSendingShards(shard1);
            req1->Record.MutableLocks()->AddSendingShards(shard2);
            req1->Record.MutableLocks()->AddReceivingShards(shard1);
            req1->Record.MutableLocks()->AddReceivingShards(shard2);

            auto req2 = MakeWriteRequestOneKeyValue(
                txId2,
                NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId,
                columns,
                13, 1004);
            req2->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            req2->Record.MutableLocks()->AddSendingShards(shard1);
            req2->Record.MutableLocks()->AddSendingShards(shard2);
            req2->Record.MutableLocks()->AddReceivingShards(shard1);
            req2->Record.MutableLocks()->AddReceivingShards(shard2);

            Cerr << "... preparing tx2 at " << shard1 << Endl;
            auto res1 = Write(runtime, tx2sender, shard1, std::move(req1));
            Cerr << "... preparing tx2 at " << shard2 << Endl;
            auto res2 = Write(runtime, tx2sender, shard2, std::move(req2));

            tx2minStep = Max(res1.GetMinStep(), res2.GetMinStep());
            tx2maxStep = Min(res1.GetMaxStep(), res2.GetMaxStep());
        }

        // Block plan steps at shard 1
        TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlan(runtime,
            [shard1](const auto& ev) {
                if (ev->Get()->Record.GetTabletID() == shard1) {
                    Cerr << "... blocking plan step at " << shard1 << Endl;
                    return true;
                }
                return false;
            });

        Cerr << "... planning tx1 at " << coordinator << Endl;
        SendProposeToCoordinator(
            runtime, tx1sender, shards, {
                .TxId = txId1,
                .Coordinator = coordinator,
                .MinStep = tx1minStep,
                .MaxStep = tx1maxStep,
                .Volatile = false,
            });
        while (auto ev = runtime.GrabEdgeEventRethrow<TEvTxProxy::TEvProposeTransactionStatus>(tx1sender, TDuration::Seconds(10))) {
            if (ev->Get()->GetStatus() == TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusPlanned) {
                break;
            }
        }

        Cerr << "... planning tx2 at " << coordinator << Endl;
        SendProposeToCoordinator(
            runtime, tx2sender, shards, {
                .TxId = txId2,
                .Coordinator = coordinator,
                .MinStep = tx2minStep,
                .MaxStep = tx2maxStep,
                .Volatile = true,
            });
        while (auto ev = runtime.GrabEdgeEventRethrow<TEvTxProxy::TEvProposeTransactionStatus>(tx2sender, TDuration::Seconds(10))) {
            if (ev->Get()->GetStatus() == TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusPlanned) {
                break;
            }
        }

        runtime.WaitFor("blocked plan steps", [&]{
            return blockedPlan.size() >= 2;
        });
        Cerr << "... blocked " << blockedPlan.size() << " plan steps" << Endl;
        runtime.SimulateSleep(TDuration::MilliSeconds(10));

        // Block commits at shard 1
        TBlockEvents<TEvBlobStorage::TEvPut> blockedCommits(runtime,
            [shard1](const auto& ev) {
                auto* msg = ev->Get();
                if (msg->Id.TabletID() == shard1 && msg->Id.Channel() == 0) {
                    Cerr << "... blocking put " << msg->Id << Endl;
                    return true;
                }
                return false;
            });

        // Block TEvPrivate::TEvProgressTransaction at shard 1
        TBlockEvents<IEventHandle> blockedProgress(runtime,
            [actor = ResolveTablet(runtime, shard1)](const TAutoPtr<IEventHandle>& ev) {
                return ev->GetRecipientRewrite() == actor &&
                    ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 0;
            });

        Cerr << "... unblocking plan steps" << Endl;
        blockedPlan.Unblock();
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_C(blockedCommits.size() > 0, "expected to block some commits");
        Cerr << "... blocked " << blockedCommits.size() << " commits" << Endl;

        Cerr << "... replying ERROR to all blocked commits" << Endl;
        blockedCommits.Stop();
        for (auto& ev : blockedCommits) {
            auto proxy = ev->Recipient;
            ui32 groupId = GroupIDFromBlobStorageProxyID(proxy);
            auto res = ev->Get()->MakeErrorResponse(NKikimrProto::ERROR, "Something went wrong", TGroupId::FromValue(groupId));
            runtime.Send(new IEventHandle(ev->Sender, proxy, res.release()), 0, true);
        }
        blockedCommits.clear();

        // Shard 1 will restart and we will block plan steps again
        // However volatile transaction will be migrated, and since it already
        // has a plan step it might erroneously execute before another
        // non-volatile transaction (since plan step commit failed). It is
        // important that migration transforms such known steps to predicted
        // plan steps.
        runtime.WaitFor("blocked plan steps", [&]{
            return blockedPlan.size() >= 2;
        });
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        Cerr << "... unblocking plan steps again" << Endl;
        blockedPlan.Stop().Unblock();

        // Everything should commit successfully

        // Check tx1 replies
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender, TDuration::Seconds(10));
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx1sender, TDuration::Seconds(10));
            UNIT_ASSERT(ev1 && ev2);
            UNIT_ASSERT_C(
                ev1->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED &&
                ev2->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                "Unexpected status: " << ev1->Get()->Record.GetStatus() << " and " << ev2->Get()->Record.GetStatus()
            );
        }

        // Check tx2 replies
        {
            auto ev1 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx2sender, TDuration::Seconds(10));
            auto ev2 = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(tx2sender, TDuration::Seconds(10));
            UNIT_ASSERT(ev1 && ev2);
            UNIT_ASSERT_C(
                ev1->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED &&
                ev2->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                "Unexpected status: " << ev1->Get()->Record.GetStatus() << " and " << ev2->Get()->Record.GetStatus()
            );
        }

        // Validate the final result (tx1 should have executed before tx2)
        Cerr << "... validating table" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, value FROM `/Root/table` ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 2 } items { int32_value: 1004 } }, "
            "{ items { int32_value: 11 } items { int32_value: 1002 } }, "
            "{ items { int32_value: 12 } items { int32_value: 1003 } }, "
            "{ items { int32_value: 13 } items { int32_value: 1004 } }");
    }

    Y_UNIT_TEST_TWIN(UncommittedUpdateLockMissingRow, WithWriteSeqNum) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(WithWriteSeqNum);
        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        UNIT_ASSERT(tableId);
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        // Observe write results and corresponding locks
        size_t writeResults = 0;
        std::deque<NKikimrDataEvents::TLock> writeLocks;
        auto writeResultsObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                auto* msg = ev->Get();
                for (const auto& lock : msg->Record.GetTxLocks()) {
                    writeLocks.push_back(lock);
                }
                ++writeResults;
            });

        // Conditionally change UPSERT into UPDATE operations
        size_t writesChanged = 0;
        size_t writesObserved = 0;
        bool changeUpsertToUpdate = false;
        auto changeUpsertToUpdateObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>(
            [&](NEvents::TDataEvents::TEvWrite::TPtr& ev) {
                if (changeUpsertToUpdate) {
                    auto* msg = ev->Get();
                    for (auto& op : *msg->Record.MutableOperations()) {
                        if (op.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT) {
                            op.SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
                            ++writesChanged;
                        }
                    }
                }
                ++writesObserved;
            });

        // Only a single existing row should be updated
        // Bug: the missing row was not locked in any way
        TString sessionId, txId;
        changeUpsertToUpdate = true;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 2001);
            )"),
            "<empty>");
        changeUpsertToUpdate = false;
        UNIT_ASSERT_VALUES_EQUAL(writesObserved, 1u);
        UNIT_ASSERT_VALUES_EQUAL(writesChanged, 1u);
        UNIT_ASSERT_VALUES_EQUAL(writeResults, 1u);
        UNIT_ASSERT_VALUES_EQUAL(writeLocks.size(), 1u);
        {
            const auto& lock = writeLocks.back();
            // A no-op with WSN keeps a write lock for deduplication, even though
            // the missing row produced no uncommitted data for this transaction.
            UNIT_ASSERT_VALUES_EQUAL_C(lock.GetHasWrites(), WithWriteSeqNum, lock.DebugString());
            UNIT_ASSERT_LT(lock.GetCounter(), 1000000u);
            UNIT_ASSERT_VALUES_EQUAL(lock.WriteSeqNumsSize(), WithWriteSeqNum ? 1 : 0);
            runtime.SendToPipe(lock.GetDataShard(), sender, new TEvDataShard::TEvGetOpenTxs(tableId.PathId));
            auto open = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetOpenTxsResult>(sender);
            UNIT_ASSERT(!open->Get()->OpenTxs.contains(lock.GetLockId()));
        }

        // Upsert a value which conflicts with the update above
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 3001), (3, 3002);
            )"),
            "<empty>");

        // Observe current state of the table
        // Now the above update could only commit after keys 2 and 3 appeared
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                SELECT key, value FROM `/Root/table` ORDER BY key;
            )"),
            "{ items { int32_value: 1 } items { int32_value: 1001 } }, "
            "{ items { int32_value: 2 } items { int32_value: 3001 } }, "
            "{ items { int32_value: 3 } items { int32_value: 3002 } }");

        // Since we cannot possibly commit without also updating 2 the commit must abort
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (3, 2002);
            )"),
            "ERROR: ABORTED");
    }

    Y_UNIT_TEST(UncommittedUpdateLockNewRowAboveSnapshot) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        UNIT_ASSERT(tableId);
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        // Observe write results and corresponding locks
        size_t writeResults = 0;
        std::deque<NKikimrDataEvents::TLock> writeLocks;
        auto writeResultsObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                auto* msg = ev->Get();
                for (const auto& lock : msg->Record.GetTxLocks()) {
                    writeLocks.push_back(lock);
                }
                ++writeResults;
            });

        // Conditionally change UPSERT into UPDATE operations
        size_t writesChanged = 0;
        size_t writesObserved = 0;
        bool changeUpsertToUpdate = false;
        auto changeUpsertToUpdateObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>(
            [&](NEvents::TDataEvents::TEvWrite::TPtr& ev) {
                if (changeUpsertToUpdate) {
                    auto* msg = ev->Get();
                    for (auto& op : *msg->Record.MutableOperations()) {
                        if (op.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT) {
                            op.SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
                            ++writesChanged;
                        }
                    }
                }
                ++writesObserved;
            });

        // Perform a SELECT query which will establish a repeatable read snapshot
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                SELECT key, value FROM `/Root/table` WHERE key = 11;
            )"),
            "{ items { int32_value: 11 } items { int32_value: 1002 } }");

        // Make sure timecast advances past the snapshot
        runtime.SimulateSleep(TDuration::Seconds(2));

        // Upsert some new rows above the snapshot
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 3001), (3, 3002);
            )"),
            "<empty>");

        writeResults = 0;
        writeLocks.clear();
        writesChanged = 0;
        writesObserved = 0;

        // Bug: row doesn't exist in the snapshot, but there was no lock and no conflict detection
        // When fixed the read lock should report "already broken", which would result in an aborted error
        changeUpsertToUpdate = true;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 2001);
            )"),
            "ERROR: ABORTED");
        changeUpsertToUpdate = false;
        UNIT_ASSERT_C(writesObserved >= 1u, writesObserved);
        UNIT_ASSERT_C(writesChanged >= 1u, writesChanged);
        UNIT_ASSERT_C(writeResults >= 1u, writeResults);
        UNIT_ASSERT_VALUES_EQUAL(writeLocks.size(), 1u);
        {
            const auto& lock = writeLocks.back();
            UNIT_ASSERT_C(
                !lock.GetHasWrites() && lock.GetCounter() == TSysTables::TLocksTable::TLock::ErrorAlreadyBroken,
                "Unexpected lock: " << lock.DebugString());
        }
    }

    Y_UNIT_TEST(UncommittedUpdateLockDeletedRowAboveSnapshot) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        UNIT_ASSERT(tableId);
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        // Observe write results and corresponding locks
        size_t writeResults = 0;
        std::deque<NKikimrDataEvents::TLock> writeLocks;
        auto writeResultsObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                auto* msg = ev->Get();
                for (const auto& lock : msg->Record.GetTxLocks()) {
                    writeLocks.push_back(lock);
                }
                ++writeResults;
            });

        // Conditionally change UPSERT into UPDATE operations
        size_t writesChanged = 0;
        size_t writesObserved = 0;
        bool changeUpsertToUpdate = false;
        auto changeUpsertToUpdateObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>(
            [&](NEvents::TDataEvents::TEvWrite::TPtr& ev) {
                if (changeUpsertToUpdate) {
                    auto* msg = ev->Get();
                    for (auto& op : *msg->Record.MutableOperations()) {
                        if (op.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT) {
                            op.SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
                            ++writesChanged;
                        }
                    }
                }
                ++writesObserved;
            });

        // Perform a SELECT query which will establish a repeatable read snapshot
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                SELECT key, value FROM `/Root/table` WHERE key = 11;
            )"),
            "{ items { int32_value: 11 } items { int32_value: 1002 } }");

        // Make sure timecast advances past the snapshot
        runtime.SimulateSleep(TDuration::Seconds(2));

        // Delete an existing row above the snapshot
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleExec(runtime, R"(
                DELETE FROM `/Root/table` WHERE key = 1;
            )"),
            "<empty>");

        writeResults = 0;
        writeLocks.clear();
        writesChanged = 0;
        writesObserved = 0;

        // Row exists in the snapshot, but the update doesn't make sense since it would never be able to commit
        changeUpsertToUpdate = true;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 2001);
            )"),
            "ERROR: ABORTED");
        changeUpsertToUpdate = false;
        UNIT_ASSERT_C(writesObserved >= 1u, writesObserved);
        UNIT_ASSERT_C(writesChanged >= 1u, writesChanged);
        UNIT_ASSERT_C(writeResults >= 1u, writeResults);
        UNIT_ASSERT_VALUES_EQUAL(writeLocks.size(), 1u);
        {
            const auto& lock = writeLocks.back();
            UNIT_ASSERT_C(
                !lock.GetHasWrites() && lock.GetCounter() == TSysTables::TLocksTable::TLock::ErrorAlreadyBroken,
                "Unexpected lock: " << lock.DebugString());
        }
    }

    Y_UNIT_TEST_TWIN(UncommittedUpdateLockUncommittedNewRow, WithWriteSeqNum) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(WithWriteSeqNum);
        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        UNIT_ASSERT(tableId);
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        // Observe write results and corresponding locks
        size_t writeResults = 0;
        std::deque<NKikimrDataEvents::TLock> writeLocks;
        auto writeResultsObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                auto* msg = ev->Get();
                for (const auto& lock : msg->Record.GetTxLocks()) {
                    writeLocks.push_back(lock);
                }
                ++writeResults;
            });

        // Conditionally change UPSERT into UPDATE operations
        size_t writesChanged = 0;
        size_t writesObserved = 0;
        bool changeUpsertToUpdate = false;
        auto changeUpsertToUpdateObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>(
            [&](NEvents::TDataEvents::TEvWrite::TPtr& ev) {
                if (changeUpsertToUpdate) {
                    auto* msg = ev->Get();
                    for (auto& op : *msg->Record.MutableOperations()) {
                        if (op.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT) {
                            op.SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
                            ++writesChanged;
                        }
                    }
                }
                ++writesObserved;
            });

        // Perform a SELECT query which will establish a repeatable read snapshot
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                SELECT key, value FROM `/Root/table` WHERE key = 11;
            )"),
            "{ items { int32_value: 11 } items { int32_value: 1002 } }");

        // Make sure timecast advances past the snapshot
        runtime.SimulateSleep(TDuration::Seconds(2));

        // Upsert some new rows above the snapshot
        TString sessionId2, txId2;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId2, txId2, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 3001), (3, 3002);
            )"),
            "<empty>");

        writeResults = 0;
        writeLocks.clear();
        writesChanged = 0;
        writesObserved = 0;

        // Row doesn't exist in the snapshot and there's a chance for tx to commit
        // The conflict with tx2 must be recorded however
        changeUpsertToUpdate = true;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 2001);
            )"),
            "<empty>");
        changeUpsertToUpdate = false;
        UNIT_ASSERT_C(writesObserved == 1u, writesObserved);
        UNIT_ASSERT_C(writesChanged == 1u, writesChanged);
        UNIT_ASSERT_C(writeResults == 1u, writeResults);
        UNIT_ASSERT_VALUES_EQUAL(writeLocks.size(), 1u);
        {
            const auto& lock = writeLocks.back();
            // A no-op with WSN keeps a write lock for deduplication, even though
            // the missing row produced no uncommitted data for this transaction.
            UNIT_ASSERT_VALUES_EQUAL_C(lock.GetHasWrites(), WithWriteSeqNum, lock.DebugString());
            UNIT_ASSERT_LT(lock.GetCounter(), 1000000u);
            UNIT_ASSERT_VALUES_EQUAL(lock.WriteSeqNumsSize(), WithWriteSeqNum ? 1 : 0);
            runtime.SendToPipe(lock.GetDataShard(), sender, new TEvDataShard::TEvGetOpenTxs(tableId.PathId));
            auto open = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetOpenTxsResult>(sender);
            UNIT_ASSERT(!open->Get()->OpenTxs.contains(lock.GetLockId()));
        }

        // Now we commit tx2, which makes it impossible to commit tx1
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId2, txId2, R"(
                SELECT 1;
            )"),
            "{ items { int32_value: 1 } }");

        // Trying to commit tx1 should fail with an aborted error now
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (3, 2002);
            )"),
            "ERROR: ABORTED");
    }

    Y_UNIT_TEST(UncommittedUpdateLockUncommittedDeleteRow) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        UNIT_ASSERT(tableId);
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        // Observe write results and corresponding locks
        size_t writeResults = 0;
        std::deque<NKikimrDataEvents::TLock> writeLocks;
        auto writeResultsObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                auto* msg = ev->Get();
                for (const auto& lock : msg->Record.GetTxLocks()) {
                    writeLocks.push_back(lock);
                }
                ++writeResults;
            });

        // Conditionally change UPSERT into UPDATE operations
        size_t writesChanged = 0;
        size_t writesObserved = 0;
        bool changeUpsertToUpdate = false;
        auto changeUpsertToUpdateObserver = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>(
            [&](NEvents::TDataEvents::TEvWrite::TPtr& ev) {
                if (changeUpsertToUpdate) {
                    auto* msg = ev->Get();
                    for (auto& op : *msg->Record.MutableOperations()) {
                        if (op.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT) {
                            op.SetType(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
                            ++writesChanged;
                        }
                    }
                }
                ++writesObserved;
            });

        // Perform a SELECT query which will establish a repeatable read snapshot
        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                SELECT key, value FROM `/Root/table` WHERE key = 11;
            )"),
            "{ items { int32_value: 11 } items { int32_value: 1002 } }");

        // Make sure timecast advances past the snapshot
        runtime.SimulateSleep(TDuration::Seconds(2));

        // Delete a row in an uncommitted transaction
        TString sessionId2, txId2;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId2, txId2, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                DELETE FROM `/Root/table` WHERE key = 1;
            )"),
            "<empty>");
        UNIT_ASSERT_VALUES_EQUAL(writeResults, 1u);

        writeResults = 0;
        writeLocks.clear();
        writesChanged = 0;
        writesObserved = 0;

        // Row with key=1 exist in the snapshot and must be updated (might commit later)
        // The conflict with tx2 must be recorded however
        changeUpsertToUpdate = true;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId, txId, R"(
                PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
                UPSERT INTO `/Root/table` (key, value) VALUES (1, 2001);
            )"),
            "<empty>");
        changeUpsertToUpdate = false;
        UNIT_ASSERT_C(writesObserved == 1u, writesObserved);
        UNIT_ASSERT_C(writesChanged == 1u, writesChanged);
        UNIT_ASSERT_C(writeResults == 1u, writeResults);
        UNIT_ASSERT_VALUES_EQUAL(writeLocks.size(), 1u);
        {
            const auto& lock = writeLocks.back();
            UNIT_ASSERT_C(
                lock.GetHasWrites() && lock.GetCounter() < 1000000,
                "Unexpected lock: " << lock.DebugString());
        }

        // Now we commit tx2, which makes it impossible to commit tx1
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId2, txId2, R"(
                SELECT 1;
            )"),
            "{ items { int32_value: 1 } }");

        // Trying to commit tx1 should fail with an aborted error now
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(
                UPSERT INTO `/Root/table` (key, value) VALUES (2, 2002);
            )"),
            "ERROR: ABORTED");
    }

    Y_UNIT_TEST(LocksBrokenStats) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];

        // Insert initial data
        ExecSQL(server, sender, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100);"));

        TString sessionId, txId;
        KqpSimpleBegin(runtime, sessionId, txId, Q_("SELECT * FROM `/Root/table-1` WHERE key = 1;"));
        UNIT_ASSERT(!txId.empty());

        // Breaker write - breaks the locks established by the SELECT above
        auto writeRequest = MakeWriteRequestOneKeyValue(
            std::nullopt,  // No lock context - this will break locks
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            tableId,
            opts.Columns_,
            1,  // key
            200 // value
        );

        auto writeResult = Write(runtime, sender, shard, std::move(writeRequest), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        // Verify breaker stats
        UNIT_ASSERT(writeResult.HasTxStats());
        UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxStats().GetLocksBrokenAsBreaker(), 1u);

        // Now try to commit the victim transaction - it should fail with LOCKS_BROKEN
        TMaybe<NKikimrDataEvents::TEvWriteResult> victimRecord;
        auto observer = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
            if (ev->Get()->Record.GetOrigin() == shard &&
                ev->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN) {
                victimRecord = ev->Get()->Record;
            }
        });

        auto commitResult = KqpSimpleCommit(runtime, sessionId, txId, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 300);"));
        UNIT_ASSERT_VALUES_EQUAL(commitResult, "ERROR: ABORTED");

        // Verify victim was captured
        UNIT_ASSERT(victimRecord.Defined());

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT(tableState.find("key = 1, value = 200") != TString::npos);
    }

    Y_UNIT_TEST(TliLocksBrokenByWrite) {
        TStringStream ss;
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetLogBackend(new TStreamLogBackend(&ss));

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TLI, NLog::PRI_INFO);

        InitRoot(server, sender);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];

        // Insert initial data
        ExecSQL(server, sender, Q_("UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100);"));

        TString sessionId, txId;
        KqpSimpleBegin(runtime, sessionId, txId, Q_("SELECT * FROM `/Root/table-1` WHERE key = 1;"));
        UNIT_ASSERT(!txId.empty());

        // Breaker write - breaks the locks established by the SELECT above
        auto writeRequest = MakeWriteRequestOneKeyValue(
            std::nullopt,  // No lock context - this will break locks
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            tableId,
            opts.Columns_,
            1,  // key
            200 // value
        );

        auto writeResult = Write(runtime, sender, shard, std::move(writeRequest), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(writeResult.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        // Verify breaker stats
        UNIT_ASSERT(writeResult.HasTxStats());
        UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxStats().GetLocksBrokenAsBreaker(), 1u);

        // Verify TLI logs contain the lock breaking information
        // The log should contain: Component: DataShard, TabletId, TxId, Message: "Write transaction broke other locks", BrokenLocks: [...]
        TVector<std::pair<TString, ui64>> regexToMatchCount{
            {NTestTli::ConstructRegexToCheckLogs("INFO", "DataShard", "Write transaction broke other locks"), 1},
        };

        NTestTli::CheckRegexMatch(ss.Str(), regexToMatchCount);
    }

    Y_UNIT_TEST(ImmediateWriteVolatileTxIdOnPageFault) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES
                (1, 1001),
                (11, 1002);
        )");

        // Start blocking readsets
        TBlockEvents<TEvTxProcessing::TEvReadSet> blockedReadSets(runtime);

        // Prepare a distributed upsert
        Cerr << "... starting a distributed upsert" << Endl;
        auto distributedUpsertFuture = KqpSimpleSend(runtime, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES (2, 2001), (12, 2002);
        )");
        runtime.WaitFor("blocked readsets", [&]{ return blockedReadSets.size() >= 4; });

        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "... compacting shard " << shards.at(0) << Endl;
        CompactTable(runtime, shards.at(0), tableId, false);
        Cerr << "... rebooting shard " << shards.at(0) << Endl;
        RebootTablet(runtime, shards.at(0), sender);

        runtime.SimulateSleep(TDuration::Seconds(1));

        Cerr << "... sending an immediate upsert" << Endl;
        auto immediateUpsertFuture = KqpSimpleSend(runtime, R"(
            UPSERT INTO `/Root/table` (key, value) VALUES (2, 3001);
        )");

        runtime.SimulateSleep(TDuration::Seconds(1));

        // Check shard open transactions
        {
            runtime.SendToPipe(shards.at(0), sender, new TEvDataShard::TEvGetOpenTxs(tableId.PathId));
            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetOpenTxsResult>(sender);
            for (ui64 txId : ev->Get()->OpenTxs) {
                UNIT_ASSERT_C(txId > 1000000, "unexpected open tx " << txId << " at shard " << shards.at(0));
            }
        }
    }

    Y_UNIT_TEST(TxCompleteLagForEvWrite) {
        // Verifies that a planned-but-not-completed TEvWrite transaction
        // contributes to the TxCompleteLag metric.
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);
        const TActorId shardActor = ResolveTablet(runtime, shard);

        auto getDataTxCompleteLag = [&]() -> ui64 {
            auto edge = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, edge, new TEvDataShard::TEvGetInfoRequest(),
                0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto* resp = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(handle);
            UNIT_ASSERT(resp);
            return resp->Record.GetActivities().GetDataTxCompleteLag();
        };

        auto getTxCompleteLagCounter = [&]() -> ui64 {
            auto edge = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, edge, new TEvTablet::TEvGetCounters(),
                0, GetPipeConfigWithRetries());
            auto ev = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(edge);
            UNIT_ASSERT(ev);
            for (const auto& counter : ev->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
                if (counter.GetName() == "DataShard/TxCompleteLag") {
                    return counter.GetValue();
                }
            }
            UNIT_ASSERT_C(false, "DataShard/TxCompleteLag counter not found");
            return 0;
        };

        Cout << "========= Baseline: no pending tx, lag must be 0 =========\n";
        UNIT_ASSERT_VALUES_EQUAL(getDataTxCompleteLag(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(getTxCompleteLagCounter(), 0u);

        Cout << "========= Prepare a distributed write =========\n";
        const ui64 txId = 100;
        const ui32 rowCount = 1;
        ui64 minStep, maxStep;
        {
            const auto writeResult = Upsert(runtime, sender, shard, tableId, opts.Columns_, rowCount,
                txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        // Block TEvPrivate::TEvProgressTransaction so the write stays in the plan
        // queue after the plan step is processed. This keeps the oldest-planned
        // WriteTx pinned at its plan step while mediator time keeps advancing.
        TBlockEvents<IEventHandle> blockedProgress(runtime,
            [shardActor](const TAutoPtr<IEventHandle>& ev) {
                return ev->GetRecipientRewrite() == shardActor &&
                    ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 0;
            });

        Cout << "========= Send propose to coordinator =========\n";
        SendProposeToCoordinator(runtime, sender, shards, {
            .TxId = txId,
            .Coordinator = coordinator,
            .MinStep = minStep,
            .MaxStep = maxStep,
        });

        runtime.WaitFor("blocked progress transaction",
            [&]{ return blockedProgress.size() >= 1; });

        // Sleep long enough for mediator time to advance past the plan step and
        // for at least one periodic tablet wakeup (5s) to refresh the counter.
        Cout << "========= Let mediator time advance past the plan step =========\n";
        runtime.SimulateSleep(TDuration::Seconds(6));

        const ui64 lag = getDataTxCompleteLag();
        Cout << "========= Observed DataTxCompleteLag = " << lag << " ms =========\n";
        UNIT_ASSERT_C(lag > 0,
            "Expected non-zero DataTxCompleteLag for a pending WriteTx, got " << lag);

        const ui64 counterLag = getTxCompleteLagCounter();
        Cout << "========= Observed TxCompleteLag counter = " << counterLag << " ms =========\n";
        UNIT_ASSERT_C(counterLag > 0,
            "Expected non-zero TxCompleteLag counter for a pending WriteTx, got " << counterLag);

        // Unblock and let the write finish so the lag returns to 0.
        blockedProgress.Stop().Unblock();
        WaitForWriteCompleted(runtime, sender);

        // Another periodic wakeup is needed for the counter to be refreshed.
        runtime.SimulateSleep(TDuration::Seconds(6));
        UNIT_ASSERT_VALUES_EQUAL(getDataTxCompleteLag(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(getTxCompleteLagCounter(), 0u);
    }

    Y_UNIT_TEST_TWIN(UncommittedAncestorWriteRequiresLocksTransfer, TransferEnabled) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardLocksTransferOnSplit(TransferEnabled);
        auto [runtime, server, sender] = TestCreateServer(settings);
        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards.at(0);
        const ui64 owner = shard + 100;

        for (bool empty : {false, true}) {
            const ui64 lockId = 1234567890001 + ui64(empty);
            NLongTxService::TLockHandle handle(lockId, runtime.GetActorSystem(0));
            auto makeRequest = [&](bool ancestor) {
                auto req = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
                req->SetLockId(lockId, runtime.GetNodeId(0));
                TVector<TCell> cells;
                if (!empty) {
                    cells = {TCell::Make(ui32(1)), TCell::Make(ui32(11))};
                }
                TSerializedCellMatrix matrix(cells, empty ? 0 : 1, 2);
                const auto payload = NKikimr::NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite>(*req)
                    .AddDataToPayload(matrix.ReleaseBuffer());
                auto& op = req->AddOperation(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                    tableId, {1, 2}, payload, NKikimrDataEvents::FORMAT_CELLVEC);
                op.MutableWriteSeqNum()->SetWriterIndex(0);
                op.MutableWriteSeqNum()->SetWriteSeqNum(1);
                if (ancestor) {
                    op.AddAncestors(owner);
                }
                return req;
            };

            NKikimrDataEvents::TEvWriteResult result;
            if (TransferEnabled) {
                result = Write(runtime, sender, shard, makeRequest(true),
                    NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            } else {
                const auto rejected = Write(runtime, sender, shard, makeRequest(true),
                    NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
                UNIT_ASSERT_VALUES_EQUAL(rejected.TxLocksSize(), 0);
                UNIT_ASSERT(rejected.GetIssues(0).message().Contains("EnableDataShardLocksTransferOnSplit"));
                // Rejection must not consume WSN=1 or disable ordinary current writes.
                result = Write(runtime, sender, shard, makeRequest(false),
                    NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            }
            UNIT_ASSERT_VALUES_EQUAL(result.TxLocksSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks(0).GetDataShard(), TransferEnabled ? owner : shard);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks(0).GetCreatedOn(), shard);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 1);
            CommitLock(runtime, sender, shard, result.GetTxLocks(0));
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "key = 1, value = 11\n");
    }

    Y_UNIT_TEST_TWIN(UncommittedWriteRejectsWrongTableOwner, Empty) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        auto [runtime, server, sender] = TestCreateServer(settings);
        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards.at(0);
        const ui64 lockId = 1234567890001;
        NLongTxService::TLockHandle handle(lockId, runtime.GetActorSystem(0));
        const TTableId wrongTableId(tableId.PathId.OwnerId + 1, tableId.PathId.LocalPathId, tableId.SchemaVersion);
        auto makeRequest = [&](const TTableId& target, ui64 wsn) {
            auto req = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            req->SetLockId(lockId, runtime.GetNodeId(0));
            TVector<TCell> cells;
            if (!Empty) {
                cells = {TCell::Make(ui32(1)), TCell::Make(ui32(wsn * 11))};
            }
            TSerializedCellMatrix matrix(cells, Empty ? 0 : 1, 2);
            const auto payload = NKikimr::NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite>(*req)
                .AddDataToPayload(matrix.ReleaseBuffer());
            auto& op = req->AddOperation(NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                target, {1, 2}, payload, NKikimrDataEvents::FORMAT_CELLVEC);
            op.MutableWriteSeqNum()->SetWriterIndex(0);
            op.MutableWriteSeqNum()->SetWriteSeqNum(wsn);
            return req;
        };

        NKikimrDataEvents::TEvWriteResult result;
        for (ui64 wsn : {1, 2}) {
            const auto rejected = Write(runtime, sender, shard, makeRequest(wrongTableId, wsn),
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(rejected.TxLocksSize(), 0);
            result = Write(runtime, sender, shard, makeRequest(tableId, wsn),
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.TxLocksSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), wsn);
        }
        CommitLock(runtime, sender, shard, result.GetTxLocks(0));
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), Empty ? "" : "key = 1, value = 22\n");
    }

    Y_UNIT_TEST(UncommittedAncestorBranchesAreAtomicAndSurviveRestart) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        settings.AppConfig->MutableFeatureFlags()->SetEnableDataShardLocksTransferOnSplit(true);
        auto [runtime, server, sender] = TestCreateServer(settings);
        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards.at(0);
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 0);");
        const ui64 lockId = 1234567890001;
        NLongTxService::TLockHandle handle(lockId, runtime.GetActorSystem(0));
        const ui64 owner = shard + 100;
        const ui64 left = shard + 101;
        const ui64 right = shard + 102;
        using TOperation = NKikimrDataEvents::TEvWrite::TOperation;
        struct TBranchOp {
            ui64 Wsn;
            ui64 Delta;
            TVector<ui64> Ancestors;
            TOperation::EOperationType Type = TOperation::OPERATION_INCREMENT;
        };
        auto send = [&](const TVector<TBranchOp>& ops,
                NKikimrDataEvents::TEvWriteResult::EStatus expected = NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
            auto req = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            req->SetLockId(lockId, runtime.GetNodeId(0));
            for (const auto& op : ops) {
                TVector<TCell> cells{TCell::Make(ui32(1)), TCell::Make(ui32(op.Delta))};
                TSerializedCellMatrix matrix(cells, 1, 2);
                auto payload = NKikimr::NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite>(*req)
                    .AddDataToPayload(matrix.ReleaseBuffer());
                auto& proto = req->AddOperation(op.Type, tableId, {1, 2}, payload, NKikimrDataEvents::FORMAT_CELLVEC);
                proto.MutableWriteSeqNum()->SetWriterIndex(7);
                proto.MutableWriteSeqNum()->SetWriteSeqNum(op.Wsn);
                for (ui64 ancestor : op.Ancestors) {
                    proto.AddAncestors(ancestor);
                }
            }
            return Write(runtime, sender, shard, std::move(req), expected);
        };

        // Failure during execution rolls back the increment and the new logical lock.
        send({{1, 1, {owner, left}}, {1, 10, {owner, right}, TOperation::OPERATION_INSERT}},
            NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        auto result = send({{1, 1, {owner, left}}, {1, 10, {owner, right}}});
        UNIT_ASSERT_VALUES_EQUAL(result.TxLocksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks(0).GetDataShard(), owner);
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks(0).GetCreatedOn(), shard);
        UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 1);

        result = send({{1, 1, {owner, left}}, {1, 10, {owner, right}}});
        UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 1);
        // Only the fresh branch advances; its sibling's older position stays a duplicate.
        result = send({{2, 100, {owner, left}}, {1, 10, {owner, right}}});
        UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 2);

        // Failure of the final classification must not consume the earlier position.
        send({{3, 1000, {owner, left}}, {3, 1000, {owner, right}}},
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        result = send({{3, 1, {owner, left}}});
        UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 3);
        result = send({{1, 1, {owner, left}}});
        UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 3);

        RebootTablet(runtime, shard, sender);
        result = send({{3, 1, {owner, left}}, {1, 10, {owner, right}}});
        UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 3);
        const auto ancestorLock = result.GetTxLocks(0);
        // A mixed batch starts the current chain but can still be replayed in full.
        send({{3, 999, {owner, left}}, {1, 1, {}}, {2, 1, {}}});
        send({{3, 999, {owner, left}}, {1, 1, {}}, {2, 1, {}}});
        // Failing after staging a pure current request must leave the paths intact.
        send({{3, 1, {}}, {4, 1, {}, TOperation::OPERATION_INSERT}},
            NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        send({{3, 999, {owner, left}}});
        // Even a duplicate-only current batch establishes a bound. Its result
        // survives reboot, as does the ancestor aggregate used by commit.
        const auto beforeReboot = send({{2, 999, {}}});
        UNIT_ASSERT(beforeReboot.GetTxStats().TableAccessStatsSize());
        const auto rowsUpdated = beforeReboot.GetTxStats().GetTableAccessStats(0).GetUpdateRow().GetRows();
        UNIT_ASSERT_GT(rowsUpdated, 0u);
        RebootTablet(runtime, shard, sender);
        send({{3, 999, {owner, left}}}, NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE);
        send({{1, 999, {}}}, NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE);
        result = send({{2, 999, {}}});
        UNIT_ASSERT(result.GetTxStats().TableAccessStatsSize());
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetTableAccessStats(0).GetUpdateRow().GetRows(), rowsUpdated);
        CommitLock(runtime, sender, shard, ancestorLock);
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "key = 1, value = 114\n");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumChain) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriterIndex(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 1u);
        }
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 2);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 2u);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\nkey = 2, value = 22\n");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumGap) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);
            lock = result.GetTxLocks().at(0);
        }

        // A gap between EvWrites is a protocol error: the next batch must
        // continue the chain at current + 1. current == 1, so seq 3 is rejected.
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 3,
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("must continue the writer chain"),
                result.GetIssues(0).message());
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("at 2"),
                result.GetIssues(0).message());
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\n");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumMultipleWriters) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);

        // The interface admits many writers per lock, DataShard implements one
        auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 1, 1,
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_C(result.GetIssues(0).message().Contains("Multiple writers"), result.GetIssues(0).message());
        UNIT_ASSERT_C(result.GetIssues(0).message().Contains("writer 0"), result.GetIssues(0).message());
        UNIT_ASSERT_C(result.GetIssues(0).message().Contains("got 1"), result.GetIssues(0).message());
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumCommitIndexMismatch) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 2);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 2u);
        }

        // Commit as if the second flush had never been observed by the shard
        NKikimrDataEvents::TLock staleLock = lock;
        staleLock.MutableWriteSeqNums(0)->SetWriteSeqNum(1);
        CommitLock(runtime, sender, shard, staleLock, NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumCommitExtraWriter) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 2);
            lock = result.GetTxLocks().at(0);
        }

        // The echoed set must exactly match what the shard has.
        NKikimrDataEvents::TLock extraWriterLock = lock;
        auto* extra = extraWriterLock.AddWriteSeqNums();
        extra->SetWriterIndex(1);
        extra->SetWriteSeqNum(1);
        CommitLock(runtime, sender, shard, extraWriterLock, NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumCommitWithoutWriteSeqNum) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);
            lock = result.GetTxLocks().at(0);
        }

        // An empty echo must not pass validation either.
        NKikimrDataEvents::TLock lockWithoutWriteSeqNum = lock;
        lockWithoutWriteSeqNum.ClearWriteSeqNums();
        CommitLock(runtime, sender, shard, lockWithoutWriteSeqNum, NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumAlreadyApplied) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);

        NKikimrDataEvents::TLock lock;
        NKikimrQueryStats::TTableAccessStats access;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 2);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 2u);

            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            access = result.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(access.GetUpdateRow().GetRows(), 1u);
        }

        {
            // A duplicate delivery of the same flush must not re-apply it, but must report
            // it the same way, statistics included: KQP never saw the first reply.
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 2,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            const auto& echoed = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriterIndex(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriteSeqNum(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetGeneration(), lock.GetGeneration());
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetCounter(), lock.GetCounter());

            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetTableAccessStats(0).DebugString(),
                access.DebugString());
        }

        {
            // The second flush began at WSN 2, so the first flush is obsolete.
            UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1,
                NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\nkey = 2, value = 22\n");
    }

    // A multi-operation write (WriteSeqNums [1, 2]) must be detected as a duplicate
    // when resent, not rejected as STATUS_BAD_REQUEST on the first operation.
    Y_UNIT_TEST(UncommittedWriteSeqNumAlreadyAppliedMultiOperation) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        NKikimrQueryStats::TTableAccessStats access;
        {
            TVector<TUncommittedWriteOp> ops{{1, 11, 1}, {2, 22, 2}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            access = result.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(access.GetUpdateRow().GetRows(), 2u);
        }

        {
            // A duplicate delivery of the same multi-operation batch must be detected
            // as a duplicate (replayed stats, no STATUS_BAD_REQUEST): duplicates
            // answer with a plain completed result.
            TVector<TUncommittedWriteOp> ops{{1, 11, 1}, {2, 22, 2}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            const auto& echoed = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriterIndex(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriteSeqNum(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetGeneration(), lock.GetGeneration());
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetCounter(), lock.GetCounter());
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetTableAccessStats(0).DebugString(),
                access.DebugString());
        }

        {
            // Older positions are duplicates, without replaying their data.
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 1, 11, 0, 1,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks(0)).GetWriteSeqNum(), 2);
        }

        {
            // A gap within one EvWrite: seq nums must be ascending and contiguous.
            TVector<TUncommittedWriteOp> ops{{3, 33, 3}, {4, 44, 5}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops,
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("must continue the writer chain"),
                result.GetIssues(0).message());
        }

        {
            // Out-of-order seq nums within one batch are a protocol error:
            // KQP allocates them sequentially, so descending is never valid.
            TVector<TUncommittedWriteOp> ops{{4, 44, 4}, {3, 33, 3}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops,
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("must continue the writer chain"),
                result.GetIssues(0).message());
        }

        {
            // A gap between EvWrites: the next batch must continue the chain
            // exactly at current + 1. current == 2, so batch must start at 3.
            TVector<TUncommittedWriteOp> ops{{4, 44, 4}, {5, 55, 5}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops,
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("must continue the writer chain"),
                result.GetIssues(0).message());
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("at 3"),
                result.GetIssues(0).message());
        }

        {
            // Partial overlap (mixed group): the batch starts at current instead of
            // current + 1. current == 2, batch [2, 3]. The leading position 2 was
            // already applied: its op is skipped (key 2 keeps its original value) and
            // the tail is applied as a continuation. This reproduces how a re-routed
            // batch after a split mixes already applied positions with new ones.
            TVector<TUncommittedWriteOp> ops{{2, 222, 2}, {3, 33, 3}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 3u);

            // The reply reports the sum of the duplicate and new operations'
            // statistics: position 2's original delivery (the [1, 2] batch, 2 rows
            // never seen by the writer if its reply was lost) plus the fresh tail
            // op for key 3.
            const auto& access = result.GetTxStats().GetTableAccessStats(0);
            UNIT_ASSERT_VALUES_EQUAL(access.GetUpdateRow().GetRows(), 3u);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\nkey = 2, value = 22\nkey = 3, value = 33\n");
    }

    // A write that applies no rows still takes a position in the chain
    Y_UNIT_TEST(UncommittedWriteSeqNumAlreadyAppliedMissingRow) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        auto updateMissingRow = [&](NKikimrDataEvents::TEvWriteResult::EStatus expected) {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE,
                tableId, columns, 1, 11);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.MutableOperations(0)->MutableWriteSeqNum()->SetWriteSeqNum(1);
            return Write(runtime, sender, shard, std::move(req), expected);
        };

        NKikimrQueryStats::TTableAccessStats access;
        {
            auto result = updateMissingRow(NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            const auto& lock = result.GetTxLocks().at(0);
            // Consuming a WSN binds a write lock even when UPDATE finds no row.
            UNIT_ASSERT(lock.GetHasWrites());
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            access = result.GetTxStats().GetTableAccessStats(0);
        }

        {
            auto result = updateMissingRow(NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            const auto& echoed = result.GetTxLocks().at(0);
            UNIT_ASSERT(echoed.GetHasWrites());
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetSchemeShard(), tableId.PathId.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetPathId(), tableId.PathId.LocalPathId);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriteSeqNum(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetTableAccessStats(0).DebugString(),
                access.DebugString());
        }
    }

    // WriteSeqNum is restored from the Locks table after a reboot (no in-memory
    // migration): seq 1 then 2 persist, then seq 3 continues the chain, a gap
    // and a stale duplicate are still detected.
    Y_UNIT_TEST(UncommittedWriteSeqNumRestoredFromStorage) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        serverSettings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 22, 0, 2);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 2u);
        }

        RebootTablet(runtime, shard, sender);

        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 2, 222, 0, 2,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(result.GetTxLocks().at(0)).GetWriteSeqNum(), 2u);
        }

        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 4, 44, 0, 4,
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("must continue the writer chain"),
                result.GetIssues(0).message());
            UNIT_ASSERT_C(result.GetIssues(0).message().Contains("at 3"),
                result.GetIssues(0).message());
        }

        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 3, 33, 0, 3);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 3u);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\nkey = 2, value = 22\nkey = 3, value = 33\n");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumAlreadyAppliedAfterStateMigration) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        serverSettings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);
            lock = result.GetTxLocks().at(0);
        }

        // The in-memory state actor transfers the lock state, including the serialized result.
        RebootTablet(runtime, shard, sender);

        // A duplicate of write 1 must report the unchanged lock and the replayed result.
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            const auto& echoed = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriterIndex(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriteSeqNum(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetGeneration(), lock.GetGeneration());
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetCounter(), lock.GetCounter());
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetSchemeShard(), tableId.PathId.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(echoed.GetPathId(), tableId.PathId.LocalPathId);
            // The stored result was replayed via in-memory state migration
            UNIT_ASSERT(result.GetTxStats().TableAccessStatsSize() > 0);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\n");
    }

    // Duplicate after reboot (no in-memory migration): result comes from the Locks row.
    Y_UNIT_TEST(UncommittedWriteSeqNumDuplicateAfterRestart) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        serverSettings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        NKikimrQueryStats::TTableAccessStats access;
        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            access = result.GetTxStats().GetTableAccessStats(0);
        }

        RebootTablet(runtime, shard, sender);

        {
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns, lockTxId, lockNodeId, 1, 11, 0, 1,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            const auto& echoed = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriteSeqNum(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetTableAccessStats(0).DebugString(),
                access.DebugString());
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\n");
    }

    // A failed INSERT does not consume WriteSeqNum; the same seq can be retried
    // and applies once the conflicting row is gone.
    Y_UNIT_TEST(UncommittedWriteSeqNumConstraintViolationRetry) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            Write(runtime, sender, shard, std::move(req));
        }

        auto insertSeq1 = [&](NKikimrDataEvents::TEvWriteResult::EStatus expected) {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId, columns, 1, 22);
            req->SetLockId(lockTxId, lockNodeId);
            auto* writeSeqNum = req->Record.MutableOperations(0)->MutableWriteSeqNum();
            writeSeqNum->SetWriterIndex(0);
            writeSeqNum->SetWriteSeqNum(1);
            return Write(runtime, sender, shard, std::move(req), expected);
        };

        {
            auto result = insertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().size(), 1u);
            UNIT_ASSERT(result.GetIssues(0).message().Contains("Conflict with existing key."));
        }

        {
            auto result = insertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        }

        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE,
                tableId, columns, 1, 11);
            Write(runtime, sender, shard, std::move(req));
        }

        NKikimrDataEvents::TLock lock;
        {
            auto result = insertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 1u);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 22\n");
    }

    // Same after reboot: the failed seq num was not persisted.
    Y_UNIT_TEST(UncommittedWriteSeqNumConstraintViolationAfterRestart) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        serverSettings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            Write(runtime, sender, shard, std::move(req));
        }

        auto insertSeq1 = [&](NKikimrDataEvents::TEvWriteResult::EStatus expected) {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId, columns, 1, 22);
            req->SetLockId(lockTxId, lockNodeId);
            auto* writeSeqNum = req->Record.MutableOperations(0)->MutableWriteSeqNum();
            writeSeqNum->SetWriterIndex(0);
            writeSeqNum->SetWriteSeqNum(1);
            return Write(runtime, sender, shard, std::move(req), expected);
        };

        {
            auto result = insertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        }

        RebootTablet(runtime, shard, sender);

        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE,
                tableId, columns, 1, 11);
            Write(runtime, sender, shard, std::move(req));
        }

        NKikimrDataEvents::TLock lock;
        {
            auto result = insertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            lock = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(lock).GetWriteSeqNum(), 1u);
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 22\n");
    }

    // A snapshot-isolation write conflict does not consume WriteSeqNum.
    Y_UNIT_TEST(UncommittedWriteSeqNumWriteConflictRetry) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        serverSettings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        const auto snapshot = CreateVolatileSnapshot(server, {"/Root/table-1"});
        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            Write(runtime, sender, shard, std::move(req));
        }

        auto upsertSeq1 = [&](NKikimrDataEvents::TEvWriteResult::EStatus expected) {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 22);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.SetLockMode(NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
            req->Record.MutableMvccSnapshot()->SetStep(snapshot.Step);
            req->Record.MutableMvccSnapshot()->SetTxId(snapshot.TxId);
            auto* writeSeqNum = req->Record.MutableOperations(0)->MutableWriteSeqNum();
            writeSeqNum->SetWriterIndex(0);
            writeSeqNum->SetWriteSeqNum(1);
            return Write(runtime, sender, shard, std::move(req), expected);
        };

        {
            auto result = upsertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
            UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().size(), 1u);
            UNIT_ASSERT(result.GetIssues(0).message().Contains("Write conflict with concurrent transaction."));
        }

        {
            auto result = upsertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        }

        RebootTablet(runtime, shard, sender);

        {
            auto result = upsertSeq1(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        }

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\n");
    }

    // A multi-operation duplicate arriving after in-memory state migration:
    // the serialized result for the whole batch must be replayed, not just one op.
    Y_UNIT_TEST(UncommittedWriteSeqNumMultiOpDuplicateAfterStateMigration) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);
        serverSettings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        NKikimrDataEvents::TLock lock;
        NKikimrQueryStats::TTableAccessStats access;
        {
            TVector<TUncommittedWriteOp> ops{{1, 11, 1}, {2, 22, 2}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops);
            lock = result.GetTxLocks().at(0);
            access = result.GetTxStats().GetTableAccessStats(0);
        }

        // The in-memory state actor transfers the lock state, including the serialized result.
        RebootTablet(runtime, shard, sender);

        // A duplicate of the multi-op batch must answer with stats that merge the
        // stored result (both rows) into the fresh delivery's stats.
        {
            TVector<TUncommittedWriteOp> ops{{1, 11, 1}, {2, 22, 2}};
            auto result = UncommittedWrite(runtime, sender, shard, tableId, columns,
                lockTxId, lockNodeId, 0, ops,
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
            const auto& echoed = result.GetTxLocks().at(0);
            UNIT_ASSERT_VALUES_EQUAL(WriteSeqNumOf(echoed).GetWriteSeqNum(), 2u);
            // The stored result was replayed via in-memory state migration
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().TableAccessStatsSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTxStats().GetTableAccessStats(0).DebugString(),
                access.DebugString());
        }

        CommitLock(runtime, sender, shard, lock);

        auto tableState = ReadTable(server, shards, tableId);
        UNIT_ASSERT_VALUES_EQUAL(tableState, "key = 1, value = 11\nkey = 2, value = 22\n");
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumBreaksOwnLock) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);
        const ui64 lockNodeId = runtime.GetNodeId(0);

        // Take a snapshot, then commit a newer version of key 1 behind it
        const auto snapshot = CreateVolatileSnapshot(server, {"/Root/table-1"});
        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            Write(runtime, sender, shard, std::move(req));
        }

        // Reading the old snapshot skips the newer row as invisible, breaking its own lock.
        const ui64 lockTxId = 1234567890001;
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));
        auto req = MakeWriteRequestOneKeyValue(std::nullopt,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
            tableId, columns, 1, 22);
        req->SetLockId(lockTxId, lockNodeId);
        req->Record.MutableMvccSnapshot()->SetStep(snapshot.Step);
        req->Record.MutableMvccSnapshot()->SetTxId(snapshot.TxId);
        auto* writeSeqNum = req->Record.MutableOperations(0)->MutableWriteSeqNum();
        writeSeqNum->SetWriterIndex(0);
        writeSeqNum->SetWriteSeqNum(1);
        auto result = Write(runtime, sender, shard, std::move(req));

        UNIT_ASSERT_VALUES_EQUAL(result.GetTxLocks().size(), 1u);
        const auto& lock = result.GetTxLocks().at(0);
        UNIT_ASSERT_C(lock.GetCounter() >= NKikimr::TSysTables::TLocksTable::TLock::ErrorMin,
            "Expected a broken lock, got " << lock.ShortDebugString());
    }

    Y_UNIT_TEST(UncommittedWriteSeqNumBadRequest) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        // Ancestors require an explicit position in the writer's chain.
        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.MutableOperations(0)->AddAncestors(shard + 1);
            req->Record.MutableOperations(0)->AddAncestors(shard + 2);
            Write(runtime, sender, shard, std::move(req), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        // WriteSeqNum without LockTxId
        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            req->Record.MutableOperations(0)->MutableWriteSeqNum()->SetWriteSeqNum(1);
            Write(runtime, sender, shard, std::move(req), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        // WriteSeqNum with a prepare mode: an uncommitted write has to be immediate
        for (auto txMode : {NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                            NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE})
        {
            auto req = MakeWriteRequestOneKeyValue(1234567890011, txMode,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.MutableOperations(0)->MutableWriteSeqNum()->SetWriteSeqNum(1);
            Write(runtime, sender, shard, std::move(req), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        // WriteSeqNum with Locks{Op=Commit}
        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.MutableOperations(0)->MutableWriteSeqNum()->SetWriteSeqNum(1);
            req->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            Write(runtime, sender, shard, std::move(req), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        // WriteSeqNum with zero operations
        {
            auto req = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.AddOperations()->MutableWriteSeqNum()->SetWriteSeqNum(1);
            Write(runtime, sender, shard, std::move(req), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        // A writer without a position in its chain
        {
            auto req = MakeWriteRequestOneKeyValue(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            req->SetLockId(lockTxId, lockNodeId);
            req->Record.MutableOperations(0)->MutableWriteSeqNum()->SetWriterIndex(1);
            Write(runtime, sender, shard, std::move(req), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }
    }

    // A batch where some operations have WriteSeqNum and others don't must be rejected.
    Y_UNIT_TEST(UncommittedWriteSeqNumMixedBatchRejected) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);
        serverSettings.AppConfig->MutableFeatureFlags()->SetEnableDataShardUncommittedWriteSeqNum(true);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto& columns = opts.Columns_;
        const ui64 shard = shards.at(0);

        const ui64 lockTxId = 1234567890001;
        const ui64 lockNodeId = runtime.GetNodeId(0);
        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        // First op has WriteSeqNum=1, second op has no WriteSeqNum (0) — mixed batch.
        TVector<TUncommittedWriteOp> ops{{1, 11, 1}, {2, 22, 0}};
        UncommittedWrite(runtime, sender, shard, tableId, columns,
            lockTxId, lockNodeId, 0, ops,
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
    }

    // Write results must carry the cookie of the TEvWrite request on all reply
    // paths: immediate, parse errors, planned (PREPARED and final COMPLETED),
    // volatile (PREPARED, deferred COMPLETED and deferred ABORTED)
    Y_UNIT_TEST(WriteResultsCarryCookie) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TDisableDataShardLogBatching disableDataShardLogBatching;

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSchemeExec(runtime, R"(
                CREATE TABLE `/Root/table` (key int, value int, PRIMARY KEY (key))
                WITH (PARTITION_AT_KEYS = (10));
            )"),
            "SUCCESS"
        );

        const auto tableId = ResolveTableId(server, sender, "/Root/table");
        const auto shards = GetTableShards(server, sender, "/Root/table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        const ui64 shard = shards.at(0);

        TVector<TShardedTableOptions::TColumn> columns{
            {"key", "Int32", true, false},
            {"value", "Int32", false, false},
        };

        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        auto txSender = runtime.AllocateEdgeActor();

        Cout << "========= Send immediate write with a cookie =========\n";
        {
            const ui64 txId = 1001;
            const ui64 cookie = 0xC0FFEE01;

            auto request = MakeWriteRequestOneKeyValue(
                txId,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);

            runtime.SendToPipe(shard, txSender, request.release(), 0, GetPipeConfigWithRetries(), TActorId(), cookie);

            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                "Immediate write result must carry the cookie of the request");
        }

        Cout << "========= Send a write with an unsupported lock mode and a cookie =========\n";
        {
            const ui64 txId = 1002;
            const ui64 cookie = 0xC0FFEE02;

            auto request = MakeWriteRequestOneKeyValue(
                txId,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 11);
            request->Record.SetLockMode(NKikimrDataEvents::PESSIMISTIC_EXCLUSIVE);

            runtime.SendToPipe(shard, txSender, request.release(), 0, GetPipeConfigWithRetries(), TActorId(), cookie);

            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                "Parse error result must carry the cookie of the request");
        }

        Cout << "========= Prepare a planned write with a cookie =========\n";
        {
            const ui64 txId = 1003;
            const ui64 cookie = 0xC0FFEE03;

            auto req = MakeWriteRequestOneKeyValue(
                txId,
                NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                tableId, columns, 2, 1003);

            runtime.SendToPipe(shard, txSender, req.release(), 0, GetPipeConfigWithRetries(), TActorId(), cookie);

            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                "PREPARED reply must carry the cookie of the request");

            Cout << "========= Plan the transaction at the coordinator =========\n";
            SendProposeToCoordinator(
                runtime, txSender, {shard}, {
                    .TxId = txId,
                    .Coordinator = coordinator,
                    .MinStep = ev->Get()->Record.GetMinStep(),
                    .MaxStep = ev->Get()->Record.GetMaxStep(),
                });

            Cout << "========= Check the final completed result =========\n";
            auto done = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
            UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL_C(done->Cookie, cookie,
                "Final COMPLETED write result must carry the cookie of the request");
        }

        Cout << "========= Prepare volatile writes with a cookie =========\n";
        {
            const ui64 txId = 1004;
            const ui64 cookie = 0xC0FFEE04;

            ui64 minStep = 0;
            ui64 maxStep = Max<ui64>();

            for (ui64 shardId : shards) {
                auto req = MakeWriteRequestOneKeyValue(
                    txId,
                    NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE,
                    NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                    tableId, columns,
                    shardId == shards.at(0) ? 3 : 13,
                    shardId == shards.at(0) ? 1004 : 1005);
                req->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
                req->Record.MutableLocks()->AddSendingShards(shards.at(0));
                req->Record.MutableLocks()->AddSendingShards(shards.at(1));
                req->Record.MutableLocks()->AddReceivingShards(shards.at(0));
                req->Record.MutableLocks()->AddReceivingShards(shards.at(1));

                runtime.SendToPipe(shardId, txSender, req.release(), 0, GetPipeConfigWithRetries(), TActorId(), cookie);
            }

            for (int i = 0; i < 2; ++i) {
                auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
                UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                    "PREPARED reply must carry the cookie of the request");
                minStep = Max(minStep, ev->Get()->Record.GetMinStep());
                maxStep = Min(maxStep, ev->Get()->Record.GetMaxStep());
            }

            Cout << "========= Plan the transaction at the coordinator =========\n";
            SendProposeToCoordinator(
                runtime, txSender, shards, {
                    .TxId = txId,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                    .Volatile = true,
                });

            Cout << "========= Check the final completed results =========\n";
            for (int i = 0; i < 2; ++i) {
                auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
                UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                    "Final COMPLETED volatile write result must carry the cookie of the request");
            }
        }

        Cout << "========= Prepare volatile writes that will be aborted =========\n";
        {
            const ui64 txId = 1005;
            const ui64 cookie = 0xC0FFEE05;

            // Block non-expectation readsets so that the distributed commit
            // cannot resolve and will be aborted with decision unknown
            TBlockEvents<TEvTxProcessing::TEvReadSet> blockedReadSets(runtime, [&](auto& ev) {
                auto* msg = ev->Get();
                return !(msg->Record.GetFlags() & NKikimrTx::TEvReadSet::FLAG_EXPECT_READSET);
            });

            ui64 minStep = 0;
            ui64 maxStep = Max<ui64>();

            for (ui64 shardId : shards) {
                auto req = MakeWriteRequestOneKeyValue(
                    txId,
                    NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE,
                    NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT,
                    tableId, columns,
                    shardId == shards.at(0) ? 4 : 14,
                    shardId == shards.at(0) ? 1006 : 1007);
                req->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
                req->Record.MutableLocks()->AddSendingShards(shards.at(0));
                req->Record.MutableLocks()->AddSendingShards(shards.at(1));
                req->Record.MutableLocks()->AddReceivingShards(shards.at(0));
                req->Record.MutableLocks()->AddReceivingShards(shards.at(1));

                runtime.SendToPipe(shardId, txSender, req.release(), 0, GetPipeConfigWithRetries(), TActorId(), cookie);
            }

            for (int i = 0; i < 2; ++i) {
                auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
                UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                    "PREPARED reply must carry the cookie of the request");
                minStep = Max(minStep, ev->Get()->Record.GetMinStep());
                maxStep = Min(maxStep, ev->Get()->Record.GetMaxStep());
            }

            Cout << "========= Plan the transaction at the coordinator =========\n";
            SendProposeToCoordinator(
                runtime, txSender, shards, {
                    .TxId = txId,
                    .Coordinator = coordinator,
                    .MinStep = minStep,
                    .MaxStep = maxStep,
                    .Volatile = true,
                });

            Cout << "========= Rewrite readsets into decision unknown =========\n";
            runtime.WaitFor("blocked readsets", [&]{ return blockedReadSets.size() >= 2; });
            UNIT_ASSERT_VALUES_EQUAL(blockedReadSets.size(), 2u);

            for (auto& ev : blockedReadSets) {
                auto* msg = ev->Get();
                msg->Record.ClearReadSet();
            }
            blockedReadSets.Unblock();

            Cout << "========= Check the final aborted results =========\n";
            for (int i = 0; i < 2; ++i) {
                auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(txSender);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED);
                UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie,
                    "Final ABORTED volatile write result must carry the cookie of the request");
            }
        }
    }

    // Rejected writes must carry the cookie of the TEvWrite request.
    // Uses MaxTxInFly=0 so that any write arriving while another one is still
    // in the propose queue gets rejected with STATUS_OVERLOADED.
    Y_UNIT_TEST(RejectWriteResultCarriesCookie) {
        TPortManager pm;
        TServerSettings::TControls controls;
        controls.MutableDataShardControls()->SetMaxTxInFly(0);
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetControls(controls);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards.at(0);
        const auto& columns = opts.Columns_;
        TActorId shardActorId = ResolveTablet(runtime, shard, 0, false);

        const ui64 txId1 = 2001, txId2 = 2002;
        const ui64 cookie1 = 0x11111111, cookie2 = 0x22222222;

        Cout << "========= Enqueue two immediate writes with cookies =========\n";
        {
            // Both writes are sent with viaActorSystem=true — they stay in the
            // shard mailbox and are not dispatched yet. ProposeQueue sends
            // TEvDelayedProposeTransaction to the END of the mailbox, so the
            // order is: write#1 (enqueued), write#2 (rejected while write#1
            // is still in the propose queue), delayed propose (write#1 runs).
            auto req1 = MakeWriteRequestOneKeyValue(
                txId1,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 1, 10);
            runtime.Send(new IEventHandle(shardActorId, sender, req1.release(), 0, cookie1), 0, true);

            auto req2 = MakeWriteRequestOneKeyValue(
                txId2,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, columns, 2, 20);
            runtime.Send(new IEventHandle(shardActorId, sender, req2.release(), 0, cookie2), 0, true);
        }

        Cout << "========= Check the rejected write result =========\n";
        {
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId2);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie2,
                "Rejected write result must carry the cookie of the request");
        }

        Cout << "========= Check the completed write result =========\n";
        {
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTxId(), txId1);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Cookie, cookie1,
                "Completed write result must carry the cookie of the request");
        }
    }

    namespace {
        std::unique_ptr<NEvents::TDataEvents::TEvWrite> MakeUnsafeTruncateRequest(
            std::optional<ui64> txId, NKikimrDataEvents::TEvWrite::ETxMode txMode, const TTableId& tableId)
        {
            auto evWrite = txId
                ? std::make_unique<NEvents::TDataEvents::TEvWrite>(*txId, txMode)
                : std::make_unique<NEvents::TDataEvents::TEvWrite>(txMode);
            evWrite->AddUnsafeTruncateOperation(tableId);
            return evWrite;
        }

        ui64 GetUnsafeTruncateCounter(TTestActorRuntime& runtime, ui64 shard) {
            auto edge = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, edge, new TEvTablet::TEvGetCounters(), 0, GetPipeConfigWithRetries());
            auto ev = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(edge);
            for (const auto& counter : ev->Get()->Record.GetTabletCounters().GetAppCounters().GetCumulativeCounters()) {
                if (counter.GetName() == "DataShard/UnsafeTruncate") {
                    return counter.GetValue();
                }
            }
            UNIT_ASSERT_C(false, "DataShard/UnsafeTruncate counter not found");
            return 0;
        }
    }

    Y_UNIT_TEST(UnsafeTruncatePreserveLocksWithoutTruncateRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        for (auto mode : {NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, NKikimrDataEvents::TEvWrite::MODE_PREPARE}) {
            auto request = MakeWriteRequest(100, mode,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, tableId, opts.Columns_, 1);
            request->Record.AddPreserveLockTxIds(42);

            Write(runtime, sender, shards[0], std::move(request),
                NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        }

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shards[0]), 0u);
    }

    Y_UNIT_TEST(UnsafeTruncateImmediate) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        UNIT_ASSERT_VALUES_UNEQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shards[0]), 0u);

        Write(runtime, sender, shards[0],
            MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, tableId),
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shards[0]), 1u);
    }

    Y_UNIT_TEST(UnsafeTruncatePrepared) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        ui64 txId = 100;
        ui64 minStep, maxStep;
        {
            const auto writeResult = Write(runtime, sender, shards[0],
                MakeUnsafeTruncateRequest(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE, tableId),
                NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
            });

        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetOrigin(), shards[0]);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
        }

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shards[0]), 1u);

        // The whole point of the data-plane unsafe truncate: the schema version must not move.
        // A write still carrying the original version would fail with SCHEME_CHANGED otherwise.
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 2, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_UNEQUAL(ReadTable(server, shards, tableId), "");
    }

    Y_UNIT_TEST(UnsafeTruncateStaleSchemaVersionRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        TTableId staleTableId(tableId.PathId.OwnerId, tableId.PathId.LocalPathId, tableId.SchemaVersion + 1);
        Write(runtime, sender, shards[0],
            MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, staleTableId),
            NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED);

        UNIT_ASSERT_VALUES_UNEQUAL(ReadTable(server, shards, tableId), "");
    }

    // TruncateTable asserts !DataModified, so mixing an unsafe truncate with anything else
    // touching the same table would abort the tablet. It must be a bad request instead.
    Y_UNIT_TEST(UnsafeTruncateMixedWithUpsertRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        auto request = MakeWriteRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, tableId, opts.Columns_, 1);
        request->AddUnsafeTruncateOperation(tableId);

        Write(runtime, sender, shards[0], std::move(request),
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);

        UNIT_ASSERT_VALUES_UNEQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shards[0]), 0u);
    }

    // TruncateTable also asserts !Truncated, so truncating the same table twice in one write
    // transaction would abort the tablet as well. It must be a bad request instead.
    Y_UNIT_TEST(UnsafeTruncateDuplicateTableRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        auto request = MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, tableId);
        request->AddUnsafeTruncateOperation(tableId);

        Write(runtime, sender, shards[0], std::move(request),
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);

        UNIT_ASSERT_VALUES_UNEQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shards[0]), 0u);
    }

    // Unsafe truncate only frees space, so it must keep working once the shard has run out of it.
    // Only the distributed path depends on the exemption: an immediate truncate has no keys, and
    // the out-of-space check lets immediate transactions without writes through anyway.
    Y_UNIT_TEST(UnsafeTruncateOnOutOfSpace) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        Upsert(runtime, sender, shard, tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        // The shard learns it is out of space from the status flags of its blob writes. The periodic
        // blobstorage status check would clear them again, so it is kept from arriving.
        auto putObserver = runtime.AddObserver<TEvBlobStorage::TEvPutResult>([&](TEvBlobStorage::TEvPutResult::TPtr& ev) {
            auto* msg = ev->Get();
            if (msg->Id.TabletID() == shard) {
                const_cast<TStorageStatusFlags&>(msg->StatusFlags).Raw |= NKikimrBlobStorage::StatusDiskSpaceYellowStop;
            }
        });
        TBlockEvents<TEvTablet::TEvCheckBlobstorageStatusResult> blockedStatusChecks(runtime);

        // The flags come back with the commit of any write.
        Upsert(runtime, sender, shard, tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        // Control: an ordinary distributed write is refused, so the shard really is out of space.
        Write(runtime, sender, shard,
            MakeWriteRequest(99, NKikimrDataEvents::TEvWrite::MODE_PREPARE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, tableId, opts.Columns_, 1),
            NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE);

        const ui64 txId = 100;
        ui64 minStep, maxStep;
        {
            const auto writeResult = Write(runtime, sender, shard,
                MakeUnsafeTruncateRequest(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE, tableId),
                NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
            });

        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
        }

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");
        UNIT_ASSERT_VALUES_EQUAL(GetUnsafeTruncateCounter(runtime, shard), 1u);
    }

    // Whether a lock survived is read off its identity: writing again under the same lock id
    // returns the very same generation:counter while the lock lives, and a fresh one once it is
    // gone. The control below pins that this signal actually works before it is relied upon.
    Y_UNIT_TEST(UnsafeTruncatePreservesRequestedLocks) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui64 lockNodeId = runtime.GetNodeId(0);

        const ui64 controlLockTxId = 1234567890000;
        const ui64 preservedLockTxId = 1234567890001;
        const ui64 competingLockTxId = 1234567890002;
        // Without a registered handle the shard un-subscribes and deletes the lock right away,
        // long before the truncate runs, which would make this test measure nothing.
        NLongTxService::TLockHandle controlHandle(controlLockTxId, runtime.GetActorSystem(0));
        NLongTxService::TLockHandle preservedHandle(preservedLockTxId, runtime.GetActorSystem(0));
        NLongTxService::TLockHandle competingHandle(competingLockTxId, runtime.GetActorSystem(0));

        Upsert(runtime, sender, shard, tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        // Writing under a lock that is still alive succeeds; once the lock is broken the shard
        // refuses the write outright, which is the signal this test reads.
        auto writeUnderLock = [&](ui64 lockTxId, ui64 key) {
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, opts.Columns_, key, key * 10);
            req->SetLockId(lockTxId, lockNodeId);
            runtime.SendToPipe(shard, sender, req.release(), 0, GetPipeConfigWithRetries());
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            return ev->Get()->Record.GetStatus();
        };

        // Control: nothing disturbs this lock, so a second write under it must still succeed.
        // If this ever fails the test measures lock bookkeeping rather than the truncate.
        UNIT_ASSERT_VALUES_EQUAL(writeUnderLock(controlLockTxId, 50),
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL_C(writeUnderLock(controlLockTxId, 51),
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
            "an undisturbed lock must stay usable, otherwise this test proves nothing");

        UNIT_ASSERT_VALUES_EQUAL(writeUnderLock(preservedLockTxId, 100),
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(writeUnderLock(competingLockTxId, 200),
            NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        {
            auto req = MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, tableId);
            req->Record.AddPreserveLockTxIds(preservedLockTxId);
            Write(runtime, sender, shard, std::move(req),
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        const auto preservedAfter = writeUnderLock(preservedLockTxId, 101);
        const auto competingAfter = writeUnderLock(competingLockTxId, 201);

        UNIT_ASSERT_VALUES_EQUAL_C(preservedAfter, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
            "the issuing transaction's lock must survive its own unsafe truncate");
        UNIT_ASSERT_VALUES_EQUAL_C(competingAfter, NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN,
            "a competing lock must be broken by the unsafe truncate");
    }

    // The issuing transaction keeps reading at the snapshot it took before the truncate. That read
    // must succeed and see an empty table, which is why the truncate must not advance the snapshot
    // low watermark the way the schema truncate does: the snapshot would be lost.
    Y_UNIT_TEST(UnsafeTruncateThenReadInSameTransaction) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        // The truncate must spare the lock the transaction reads under, as KQP does.
        ui64 userLockTxId = 0;
        auto readObserver = runtime.AddObserver<TEvDataShard::TEvRead>([&](TEvDataShard::TEvRead::TPtr& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTableId().GetTableId() == tableId.PathId.LocalPathId && record.GetLockTxId()) {
                userLockTxId = record.GetLockTxId();
            }
        });

        TString sessionId, txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, R"(
                SELECT key, value FROM `/Root/table-1` ORDER BY key;
            )"),
            "{ items { uint32_value: 0 } items { uint32_value: 1 } }, "
            "{ items { uint32_value: 2 } items { uint32_value: 3 } }, "
            "{ items { uint32_value: 4 } items { uint32_value: 5 } }");
        UNIT_ASSERT(userLockTxId);

        {
            auto req = MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, tableId);
            req->Record.AddPreserveLockTxIds(userLockTxId);
            Write(runtime, sender, shards[0], std::move(req),
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId, txId, R"(
                SELECT key, value FROM `/Root/table-1` ORDER BY key;
            )"),
            "");

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, R"(SELECT 1)"),
            "{ items { int32_value: 1 } }");
    }

    Y_UNIT_TEST(UnsafeTruncateVolatileRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        Write(runtime, sender, shards[0],
            MakeUnsafeTruncateRequest(100, NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE, tableId),
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);

        UNIT_ASSERT_VALUES_UNEQUAL(ReadTable(server, shards, tableId), "");
    }

    // A competing write arriving while the truncate is prepared but not yet planned must not be
    // refused: this is what forbids reaching for a propose blocker the way the schema truncate
    // does, since that one rejects such transactions outright.
    //
    // Note it is not held back either. An unplanned distributed transaction has no step yet, so the
    // dependency tracker has nothing to order immediate operations against and they run straight
    // away; the truncate is planned later and wipes what they wrote. The write therefore reports
    // success and then loses its data - which is the same thing that happens to any write landing
    // just before a truncate, and is what the word "unsafe" in the syntax stands for.
    Y_UNIT_TEST(UnsafeTruncateDoesNotRejectCompetingWrite) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        const ui64 txId = 100;
        ui64 minStep, maxStep;
        {
            const auto writeResult = Write(runtime, sender, shards[0],
                MakeUnsafeTruncateRequest(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE, tableId),
                NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        auto competingSender = runtime.AllocateEdgeActor();
        {
            auto request = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, opts.Columns_, /* key */ 100, /* value */ 1000);
            runtime.SendToPipe(shards[0], competingSender, request.release(), 0, GetPipeConfigWithRetries());
        }

        {
            auto competingResult = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
                competingSender);
            UNIT_ASSERT_VALUES_EQUAL_C(competingResult->Get()->Record.GetStatus(),
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED,
                "a prepared unsafe truncate must never make a competing write fail");
        }

        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
            });

        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
        }

        // The truncate is ordered after that write, so its row goes too.
        UNIT_ASSERT_VALUES_EQUAL_C(ReadTable(server, shards, tableId), "",
            "the truncate must be ordered after the write it raced with");
    }

    // A prepared truncate is persisted, so losing the tablet between prepare and plan must not lose
    // the transaction: the coordinator plans it afterwards and it still applies.
    Y_UNIT_TEST(UnsafeTruncateShardRestartBeforePlan) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        const ui64 txId = 100;
        ui64 minStep, maxStep;
        {
            const auto writeResult = Write(runtime, sender, shards[0],
                MakeUnsafeTruncateRequest(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE, tableId),
                NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        RebootTablet(runtime, shards[0], sender);

        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
            });

        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
        }

        UNIT_ASSERT_VALUES_EQUAL_C(ReadTable(server, shards, tableId), "",
            "a truncate prepared before the restart must still apply after it");
    }

    // Once planned the truncate is not rollbackable, so a restart right after it applied must not
    // bring the rows back.
    Y_UNIT_TEST(UnsafeTruncateShardRestartAfterPlan) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);

        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        const ui64 txId = 100;
        ui64 minStep, maxStep;
        {
            const auto writeResult = Write(runtime, sender, shards[0],
                MakeUnsafeTruncateRequest(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE, tableId),
                NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
            minStep = writeResult.GetMinStep();
            maxStep = writeResult.GetMaxStep();
        }

        SendProposeToCoordinator(
            runtime, sender, shards, {
                .TxId = txId,
                .Coordinator = coordinator,
                .MinStep = minStep,
                .MaxStep = maxStep,
            });

        {
            auto writeResult = WaitForWriteCompleted(runtime, sender);
            UNIT_ASSERT_VALUES_EQUAL(writeResult.GetTxId(), txId);
        }

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, tableId), "");

        RebootTablet(runtime, shards[0], sender);

        UNIT_ASSERT_VALUES_EQUAL_C(ReadTable(server, shards, tableId), "",
            "the truncate is not rollbackable, a restart must not resurrect the rows");
    }

    // Committing a lock applies that lock's uncommitted rows, which marks the table modified in the
    // very same tablet transaction the truncate then runs in. NTable's TruncateTable asserts
    // !DataModified, so this must be refused as a bad request rather than reach the local database.
    Y_UNIT_TEST(UnsafeTruncateWithLockCommitRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards[0];
        const ui64 lockTxId = 1234567890123;
        const ui64 lockNodeId = runtime.GetNodeId(0);

        NLongTxService::TLockHandle lockHandle(lockTxId, runtime.GetActorSystem(0));

        Upsert(runtime, sender, shard, tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        // An uncommitted write under the lock: the table now has an open tx for lockTxId.
        NKikimrDataEvents::TLock lock;
        {
            auto req = MakeWriteRequestOneKeyValue(
                std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, opts.Columns_, /* key */ 100, /* value */ 1000);
            req->SetLockId(lockTxId, lockNodeId);
            runtime.SendToPipe(shard, sender, req.release(), 0, GetPipeConfigWithRetries());
            auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(),
                NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.TxLocksSize(), 1u);
            lock = ev->Get()->Record.GetTxLocks(0);
        }

        auto req = MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, tableId);
        auto* kqpLocks = req->Record.MutableLocks();
        kqpLocks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        *kqpLocks->AddLocks() = lock;

        runtime.SendToPipe(shard, sender, req.release(), 0, GetPipeConfigWithRetries());
        auto ev = runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Record.GetStatus(),
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST,
            "committing a lock together with an unsafe truncate must not reach the local database");

        UNIT_ASSERT_VALUES_UNEQUAL_C(ReadTable(server, shards, tableId), "",
            "a refused truncate must not have wiped anything");
    }

    // The operation is applied unconditionally and cannot be rolled back, so it must not be
    // accepted as an uncommitted write: the caller would believe it still holds the decision.
    Y_UNIT_TEST(UnsafeTruncateUnderLockRejected) {
        auto [runtime, server, sender] = TestCreateServer();

        TShardedTableOptions opts;
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        Upsert(runtime, sender, shards[0], tableId, opts.Columns_, 3, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        auto req = MakeUnsafeTruncateRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, tableId);
        req->SetLockId(1234567890123, runtime.GetNodeId(0));

        Write(runtime, sender, shards[0], std::move(req),
            NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);

        UNIT_ASSERT_VALUES_UNEQUAL_C(ReadTable(server, shards, tableId), "",
            "a refused truncate must not have wiped anything");
    }

    Y_UNIT_TEST(WriteToDroppingShardReturnsWrongShardState) {
        // Regression: an atomic secondary-index replace (RENAME INDEX ... with replace) drops the
        // old index impl table. A write that races this drop hits a datashard whose
        // Pipeline.HasDrop() is already true (the drop scheme tx has been planned) but
        // which has not yet advanced to the PreOffline state. Such writes used to be
        // rejected with a fatal, non-retryable STATUS_INTERNAL_ERROR (surfacing as
        // INTERNAL_ERROR 400030 to the client), even though the condition is transient:
        // the client only needs to re-resolve and retry against the swapped-in table.
        //
        // The drop-in-progress rejection must instead be reported as a retryable
        // STATUS_WRONG_SHARD_STATE, exactly like the pre/offline shard state.
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false);

        auto [runtime, server, sender] = TestCreateServer(serverSettings);

        TShardedTableOptions opts;
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const ui64 shard = shards.at(0);
        const TActorId shardActor = ResolveTablet(runtime, shard);

        const auto columns = TVector<TShardedTableOptions::TColumn>{
            {"key", "Uint32", true, false},
            {"value", "Uint32", false, false},
        };

        // Pause the shard right after the drop scheme tx is planned (HasDrop() == true)
        // but before it executes and moves the shard to PreOffline, by blocking the
        // shard's TEvPrivate::TEvProgressTransaction.
        TBlockEvents<IEventHandle> blockedProgress(runtime,
            [&](const TAutoPtr<IEventHandle>& ev) {
                return ev->GetRecipientRewrite() == shardActor &&
                    ev->GetTypeRewrite() == EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 0;
            });

        const ui64 dropTxId = AsyncDropTable(server, sender, "/Root", "table-1");

        runtime.WaitFor("drop reached the shard", [&]{ return blockedProgress.size() >= 1; });

        // A concurrent immediate write now hits the shard in the drop-in-progress window.
        Upsert(runtime, sender, shard, tableId, columns, 1, std::nullopt,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE);

        blockedProgress.Unblock();
        WaitTxNotification(server, sender, dropTxId);
    }

} // Y_UNIT_TEST_SUITE(DataShardWrite)
} // namespace NKikimr
