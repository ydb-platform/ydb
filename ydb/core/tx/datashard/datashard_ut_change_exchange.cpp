#include "defs.h"
#include "change_exchange_impl.h"
#include "change_record.h"
#include "change_record_cdc_serializer.h"
#include "datashard_distributed_erase.h"
#include "datashard_impl.h"
#include "datashard_ut_common_kqp.h"

#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common_tx.h>

#include <ydb/core/base/hive.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/resource_profile.h>
#include <ydb/core/change_exchange/change_sender.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tablet_flat/flat_scan_events.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/events_internal.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/datastreams/datastreams.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/persqueue.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/string/strip.h>

#include <array>
#include <optional>

namespace NKikimr {

using namespace NDataShard;
using namespace NDataShard::NKqpHelpers;
using namespace Tests;
using namespace NSchemeShardUT_Private;

NKikimrTabletBase::TTabletCountersBase GetAppCounters(TTestActorRuntime& runtime, ui64 tabletId) {
    const auto edge = runtime.AllocateEdgeActor();
    runtime.SendToPipe(tabletId, edge, new TEvTablet::TEvGetCounters(), 0, GetPipeConfigWithRetries());
    auto ev = runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(edge);
    UNIT_ASSERT(ev);
    return ev->Get()->Record.GetTabletCounters().GetAppCounters();
}

ui64 GetSimpleCounter(TTestActorRuntime& runtime, ui64 tabletId, const TString& name) {
    const auto counters = GetAppCounters(runtime, tabletId);
    for (const auto& counter : counters.GetSimpleCounters()) {
        if (counter.GetName() == name) {
            return counter.GetValue();
        }
    }
    UNIT_ASSERT_C(false, name << " counter not found");
    return 0;
}

ui64 GetCumulativeCounter(TTestActorRuntime& runtime, ui64 tabletId, const TString& name) {
    const auto counters = GetAppCounters(runtime, tabletId);
    for (const auto& counter : counters.GetCumulativeCounters()) {
        if (counter.GetName() == name) {
            return counter.GetValue();
        }
    }
    UNIT_ASSERT_C(false, name << " counter not found");
    return 0;
}

// which one is bumped depends on whether the op came as TEvWrite or TEvProposeTransaction
ui64 GetRejectedByOverloadCount(TTestActorRuntime& runtime, ui64 tabletId) {
    return GetCumulativeCounter(runtime, tabletId, "DataShard/WriteOverloaded")
        + GetCumulativeCounter(runtime, tabletId, "DataShard/PrepareOverloaded");
}

ui64 AsyncAlterFreezeState(TServer::TPtr server, const TString& workingDir, const TString& name,
        NKikimrSchemeOp::EFreezeState state)
{
    auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    request->Record.SetExecTimeoutPeriod(Max<ui64>());

    auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
    tx.SetWorkingDir(workingDir);

    auto& desc = *tx.MutableAlterTable();
    desc.SetName(name);
    desc.MutablePartitionConfig()->SetFreezeState(state);

    auto& runtime = *server->GetRuntime();
    const auto sender = runtime.AllocateEdgeActor();
    runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()), 0, false);

    auto ev = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
    UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Record.GetStatus(),
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress,
        "Issues: " << ev->Get()->Record.GetIssues());

    return ev->Get()->Record.GetTxId();
}

Y_UNIT_TEST_SUITE(AsyncIndexChangeExchange) {
    void SenderShouldBeActivated(const TString& path, const TShardedTableOptions& opts) {
        const auto pathParts = SplitPath(path);
        UNIT_ASSERT(pathParts.size() > 1);

        const auto domainName = pathParts.at(0);
        const auto workingDir = CombinePath(pathParts.begin(), pathParts.begin() + pathParts.size() - 1);
        const auto tableName = pathParts.at(pathParts.size() - 1);

        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName(domainName)
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        bool activated = false;
        runtime.SetObserverFunc([&activated](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvChangeExchange::EvActivateSender) {
                activated = true;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateShardedTable(server, sender, workingDir, tableName, opts);

        if (!activated) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&activated](IEventHandle&) {
                return activated;
            });
            server->GetRuntime()->DispatchEvents(opts);
        }
    }

    TShardedTableOptions TableWoIndexes() {
        return TShardedTableOptions()
            .Columns({
                {"pkey", "Uint32", true, false},
                {"ikey", "Uint32", false, false},
            });
    }

    TShardedTableOptions::TIndex SimpleSyncIndex() {
        return TShardedTableOptions::TIndex{
            "by_ikey", {"ikey"}, {}, NKikimrSchemeOp::EIndexTypeGlobal
        };
    }

    TShardedTableOptions::TIndex SimpleAsyncIndex() {
        return TShardedTableOptions::TIndex{
            "by_ikey", {"ikey"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync
        };
    }

    TShardedTableOptions TableWithIndex(const TShardedTableOptions::TIndex& index) {
        return TShardedTableOptions()
            .Columns({
                {"pkey", "Uint32", true, false},
                {"ikey", "Uint32", false, false},
            })
            .Indexes({
                index
            });
    }

    Y_UNIT_TEST(SenderShouldBeActivatedOnTableWoIndexes) {
        SenderShouldBeActivated("/Root/Table", TableWoIndexes());
    }

    Y_UNIT_TEST(SenderShouldBeActivatedOnTableWithSyncIndex) {
        SenderShouldBeActivated("/Root/Table", TableWithIndex(SimpleSyncIndex()));
    }

    Y_UNIT_TEST(SenderShouldBeActivatedOnTableWithAsyncIndex) {
        SenderShouldBeActivated("/Root/Table", TableWithIndex(SimpleAsyncIndex()));
    }

    void SenderShouldShakeHands(const TString& path, ui32 times, const TShardedTableOptions& opts,
            TMaybe<TShardedTableOptions::TIndex> addIndex, const TString& query)
    {
        const auto pathParts = SplitPath(path);
        UNIT_ASSERT(pathParts.size() > 1);

        const auto domainName = pathParts.at(0);
        const auto workingDir = CombinePath(pathParts.begin(), pathParts.begin() + pathParts.size() - 1);
        const auto tableName = pathParts.at(pathParts.size() - 1);

        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName(domainName)
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        ui32 counter = 0;
        runtime.SetObserverFunc([&counter](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvChangeExchange::EvHandshake) {
                ++counter;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateShardedTable(server, sender, workingDir, tableName, opts);
        if (addIndex) {
            WaitTxNotification(server, sender, AsyncAlterAddIndex(server, domainName, path, *addIndex));
        }

        // trigger initialization
        ExecSQL(server, sender, query);

        if (counter != times) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&](IEventHandle&) {
                return counter == times;
            });
            server->GetRuntime()->DispatchEvents(opts);
        }
    }

    Y_UNIT_TEST(SenderShouldShakeHandsOnce) {
        SenderShouldShakeHands("/Root/Table", 1, TableWithIndex(SimpleAsyncIndex()), {},
            "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);");
    }

    Y_UNIT_TEST(SenderShouldShakeHandsTwice) {
        SenderShouldShakeHands("/Root/Table", 2, TShardedTableOptions()
            .Columns({
                {"pkey", "Uint32", true, false},
                {"i1key", "Uint32", false, false},
                {"i2key", "Uint32", false, false},
            })
            .Indexes({
                {"by_i1key", {"i1key"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync},
                {"by_i2key", {"i2key"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync},
            }), {},
            "UPSERT INTO `/Root/Table` (pkey, i1key, i2key) VALUES (1, 10, 100);"
        );
    }

    Y_UNIT_TEST(SenderShouldShakeHandsAfterAddingIndex) {
        SenderShouldShakeHands("/Root/Table", 1, TableWoIndexes(), SimpleAsyncIndex(),
            "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);");
    }

    void ShouldDeliverChanges(const TString& path, const TShardedTableOptions& opts,
            TMaybe<TShardedTableOptions::TIndex> addIndex, const TVector<TString>& queries)
    {
        const auto pathParts = SplitPath(path);
        UNIT_ASSERT(pathParts.size() > 1);

        const auto domainName = pathParts.at(0);
        const auto workingDir = CombinePath(pathParts.begin(), pathParts.begin() + pathParts.size() - 1);
        const auto tableName = pathParts.at(pathParts.size() - 1);

        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName(domainName)
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        THashSet<ui64> enqueued;
        THashSet<ui64> requested;
        THashSet<ui64> removed;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>()->Records) {
                    enqueued.insert(record.Order);
                }
                break;

            case NChangeExchange::TEvChangeExchange::EvRequestRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvRequestRecords>()->Records) {
                    requested.insert(record.Order);
                }
                break;

            case NChangeExchange::TEvChangeExchange::EvRemoveRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>()->Records) {
                    removed.insert(record);
                }
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateShardedTable(server, sender, workingDir, tableName, opts);
        if (addIndex) {
            WaitTxNotification(server, sender, AsyncAlterAddIndex(server, domainName, path, *addIndex));
        }

        for (const auto& query : queries) {
            ExecSQL(server, sender, query);
        }

        if (removed.size() != queries.size()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&removed, expected = queries.size()](IEventHandle&) {
                return removed.size() == expected;
            });
            server->GetRuntime()->DispatchEvents(opts);
        }

        UNIT_ASSERT_VALUES_EQUAL(enqueued.size(), requested.size());
        UNIT_ASSERT_VALUES_EQUAL(enqueued.size(), removed.size());
    }

    Y_UNIT_TEST(ShouldDeliverChangesOnFreshTable) {
        ShouldDeliverChanges("/Root/Table", TableWithIndex(SimpleAsyncIndex()), Nothing(), {
            "INSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);",
            "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);",
        });
    }

    Y_UNIT_TEST(ShouldDeliverChangesOnAlteredTable) {
        ShouldDeliverChanges("/Root/Table", TableWoIndexes(), SimpleAsyncIndex(), {
            "INSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);",
            "DELETE FROM `/Root/Table` WHERE pkey = 1;",
        });
    }

    Y_UNIT_TEST(ShouldRemoveRecordsAfterDroppingIndex) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        bool preventActivation = true;
        TVector<THolder<IEventHandle>> activations;

        THashSet<ui64> enqueued;
        THashSet<ui64> removed;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvChangeExchange::EvActivateSender:
                if (preventActivation) {
                    activations.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>()->Records) {
                    enqueued.insert(record.Order);
                }
                break;

            case NChangeExchange::TEvChangeExchange::EvRemoveRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>()->Records) {
                    removed.insert(record);
                }
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateShardedTable(server, sender, "/Root", "Table", TableWithIndex(SimpleAsyncIndex()));
        ExecSQL(server, sender, "INSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);");
        WaitTxNotification(server, sender, AsyncAlterDropIndex(server, "/Root", "Table", "by_ikey"));

        if (activations.size() != 2 /* main + index */) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&activations](IEventHandle&) {
                return activations.size() == 2;
            });
            server->GetRuntime()->DispatchEvents(opts);
        }

        preventActivation = false;
        for (auto& ev : activations) {
            server->GetRuntime()->Send(ev.Release(), 0, true);
        }

        if (removed.size() != 1) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&removed](IEventHandle&) {
                return removed.size() == 1;
            });
            server->GetRuntime()->DispatchEvents(opts);
        }

        UNIT_ASSERT_VALUES_EQUAL(enqueued.size(), removed.size());
    }

    Y_UNIT_TEST(ShouldRemoveRecordsAfterCancelIndexBuild) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        TVector<THolder<IEventHandle>> delayed;
        bool inited = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                delayed.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;

            case TEvDataShard::EvBuildIndexCreateRequest:
                inited = true;
                return TTestActorRuntime::EEventAction::DROP;

            default:
                return TTestActorRuntime::EEventAction::PROCESS;
            }
        });

        CreateShardedTable(server, sender, "/Root", "Table", TableWoIndexes());
        ExecSQL(server, sender, R"(INSERT INTO `/Root/Table` (pkey, ikey) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        const auto buildIndexId = AsyncAlterAddIndex(server, "/Root", "/Root/Table", SimpleAsyncIndex());
        if (!inited) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&inited](IEventHandle&) {
                return inited;
            });
            runtime.DispatchEvents(opts);
        }

        ExecSQL(server, sender, "INSERT INTO `/Root/Table` (pkey, ikey) VALUES (4, 40);");
        if (delayed.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return !delayed.empty();
            });
            runtime.DispatchEvents(opts);
        }

        CancelAddIndex(server, "/Root", buildIndexId);
        WaitTxNotification(server, sender, buildIndexId);

        THashSet<ui64> enqueued;
        THashSet<ui64> removed;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>()->Records) {
                    enqueued.insert(record.Order);
                }
                break;

            case NChangeExchange::TEvChangeExchange::EvRemoveRecords:
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>()->Records) {
                    removed.insert(record);
                }
                break;

            default:
                break;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        for (auto& ev : std::exchange(delayed, TVector<THolder<IEventHandle>>())) {
            runtime.Send(ev.Release(), 0, true);
        }

        if (removed.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&enqueued, &removed](IEventHandle&) {
                return removed && enqueued == removed;
            });
            runtime.DispatchEvents(opts);
        }
    }

    void WaitForContent(TServer::TPtr server, const TString& tablePath, const TString& expected) {
        while (true) {
            auto content = ReadShardedTable(server, tablePath);
            if (StripInPlace(content) == expected) {
                break;
            } else {
                SimulateSleep(server, TDuration::Seconds(1));
            }
        }
    }

    Y_UNIT_TEST(ShouldDeliverChangesOnSplitMerge) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        bool preventEnqueueing = true;
        TVector<THolder<IEventHandle>> enqueued;
        THashMap<ui64, ui32> splitAcks;
        ui32 allowedRejects = Max<ui32>();

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                if (preventEnqueueing) {
                    enqueued.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

            case TEvChangeExchange::EvStatus:
                if (ev->Get<TEvChangeExchange::TEvStatus>()->Record.GetStatus() == NKikimrChangeExchange::TEvStatus::STATUS_REJECT) {
                    if (!allowedRejects) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    --allowedRejects;
                }
                break;

            case TEvDataShard::EvSplitAck:
                ++splitAcks[ev->Get<TEvDataShard::TEvSplitAck>()->Record.GetOperationCookie()];
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto waitForSplitAcks = [&](ui64 txId, ui32 count) {
            if (splitAcks[txId] != count) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return splitAcks[txId] == count;
                });
                server->GetRuntime()->DispatchEvents(opts);
            }
        };

        auto sendEnqueued = [&]() {
            preventEnqueueing = false;
            for (auto& ev : std::exchange(enqueued, TVector<THolder<IEventHandle>>())) {
                server->GetRuntime()->Send(ev.Release(), 0, true);
            }
        };

        CreateShardedTable(server, sender, "/Root", "Table", TableWithIndex(SimpleAsyncIndex()));
        SimulateSleep(server, TDuration::Seconds(1));
        SetSplitMergePartCountLimit(&runtime, -1);

        // split of main table
        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/Table` (pkey, ikey) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        auto tabletIds = GetTableShards(server, sender, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        auto txId = AsyncSplitTable(server, sender, "/Root/Table", tabletIds.at(0), 4);
        waitForSplitAcks(txId, 1);
        sendEnqueued();

        WaitTxNotification(server, sender, txId);
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1\nikey = 20, pkey = 2\nikey = 30, pkey = 3");

        // merge of main table
        preventEnqueueing = true;
        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/Table` (pkey, ikey) VALUES
            (1, 11),
            (2, 21),
            (3, 31);
        )");

        tabletIds = GetTableShards(server, sender, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 2);

        txId = AsyncMergeTable(server, sender, "/Root/Table", tabletIds);
        waitForSplitAcks(txId, 2);

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (3, 32);");
        sendEnqueued();

        WaitTxNotification(server, sender, txId);
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 11, pkey = 1\nikey = 21, pkey = 2\nikey = 32, pkey = 3");

        // split of index table
        preventEnqueueing = true;
        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/Table` (pkey, ikey) VALUES
            (1, 13),
            (2, 23),
            (3, 33);
        )");

        tabletIds = GetTableShards(server, sender, "/Root/Table/by_ikey/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        txId = AsyncSplitTable(server, sender, "/Root/Table/by_ikey/indexImplTable", tabletIds.at(0), 40);
        waitForSplitAcks(txId, 1);

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (4, 44);");
        sendEnqueued();

        WaitTxNotification(server, sender, txId);
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 13, pkey = 1\nikey = 23, pkey = 2\nikey = 33, pkey = 3\nikey = 44, pkey = 4");

        // merge of index table
        preventEnqueueing = true;
        allowedRejects = 1; // skip 2nd reject from index shard
        ExecSQL(server, sender, R"(
            UPSERT INTO `/Root/Table` (pkey, ikey) VALUES
            (1, 15),
            (2, 25),
            (3, 35),
            (4, 45);
        )");

        tabletIds = GetTableShards(server, sender, "/Root/Table/by_ikey/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 2);

        txId = AsyncMergeTable(server, sender, "/Root/Table/by_ikey/indexImplTable", tabletIds);
        waitForSplitAcks(txId, 2);
        sendEnqueued();

        WaitTxNotification(server, sender, txId);
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 15, pkey = 1\nikey = 25, pkey = 2\nikey = 35, pkey = 3\nikey = 45, pkey = 4");
    }

    using TSetQueueLimitFunc = std::function<void(TServerSettings&)>;
    void ShouldRejectChangesOnQueueOverflow(TSetQueueLimitFunc setLimit) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);
        setLimit(serverSettings);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        bool preventEnqueueing = true;
        TVector<THolder<IEventHandle>> enqueued;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                if (preventEnqueueing) {
                    enqueued.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto sendEnqueued = [&]() {
            preventEnqueueing = false;
            for (auto& ev : std::exchange(enqueued, TVector<THolder<IEventHandle>>())) {
                server->GetRuntime()->Send(ev.Release(), 0, true);
            }
        };

        CreateShardedTable(server, sender, "/Root", "Table", TableWithIndex(SimpleAsyncIndex()));

        const auto tabletIds = GetTableShards(server, sender, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);
        const ui64 tabletId = tabletIds.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);");

        // the record is enqueued but never delivered, so the queue stays full
        UNIT_ASSERT_GT(GetSimpleCounter(runtime, tabletId, "DataShard/ChangeQueueSize"), 0);
        UNIT_ASSERT_GT(GetSimpleCounter(runtime, tabletId, "DataShard/ChangeQueueBytes"), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, tabletId, "DataShard/ChangeQueueOverflowRejects"), 0);

        const ui64 rejectedBefore = GetRejectedByOverloadCount(runtime, tabletId);

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);", true, Ydb::StatusIds::TIMEOUT);

        UNIT_ASSERT_GT(GetCumulativeCounter(runtime, tabletId, "DataShard/ChangeQueueOverflowRejects"), 0);
        UNIT_ASSERT_GT(GetRejectedByOverloadCount(runtime, tabletId), rejectedBefore);

        sendEnqueued();
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1");

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);");
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1\nikey = 20, pkey = 2");
    }

    Y_UNIT_TEST(ShouldRejectChangesOnQueueOverflowByCount) {
        ShouldRejectChangesOnQueueOverflow([](TServerSettings& opts) {
            opts.SetChangesQueueItemsLimit(1);
        });
    }

    Y_UNIT_TEST(ShouldRejectChangesOnQueueOverflowBySize) {
        ShouldRejectChangesOnQueueOverflow([](TServerSettings& opts) {
            opts.SetChangesQueueBytesLimit(1);
        });
    }

    Y_UNIT_TEST(ShouldNotEnqueueChangesOnFrozenShard) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "Table", TableWithIndex(SimpleAsyncIndex()));

        const auto tabletIds = GetTableShards(server, sender, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);
        const ui64 tabletId = tabletIds.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);");
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1");
        WaitFor(runtime, [&]{
            return GetSimpleCounter(runtime, tabletId, "DataShard/ChangeQueueSize") == 0;
        }, "empty change queue");

        WaitTxNotification(server, sender, AsyncAlterFreezeState(server, "/Root", "Table",
            NKikimrSchemeOp::EFreezeState::Freeze));

        const ui64 rejectedBefore = GetRejectedByOverloadCount(runtime, tabletId);

        // a frozen shard passes admission checks and is rejected by the pipeline instead
        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);",
            true, Ydb::StatusIds::INTERNAL_ERROR);

        UNIT_ASSERT_GT(GetRejectedByOverloadCount(runtime, tabletId), rejectedBefore);
        // the rejected write must not leave anything behind in the change queue
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, tabletId, "DataShard/ChangeQueueSize"), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, tabletId, "DataShard/ChangeQueueBytes"), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, tabletId, "DataShard/ChangeQueueOverflowRejects"), 0);

        WaitTxNotification(server, sender, AsyncAlterFreezeState(server, "/Root", "Table",
            NKikimrSchemeOp::EFreezeState::Unfreeze));

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);");
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1\nikey = 20, pkey = 2");
    }

    Y_UNIT_TEST(ShouldNotReorderChangesOnRace) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataColumnForIndexTable(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_DEBUG);
        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "Table", TableWithIndex(SimpleAsyncIndex()));
        SimulateSleep(server, TDuration::Seconds(1));
        SetSplitMergePartCountLimit(&runtime, -1);

        // find main change sender
        TActorId changeSenderMain;
        auto findChangeSenderMain = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRequestRecords>(
            [&](NChangeExchange::TEvChangeExchange::TEvRequestRecords::TPtr& ev) {
                changeSenderMain = ev->Sender;
            }
        );

        ExecSQL(server, sender, R"(UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);)");
        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1");
        UNIT_ASSERT(changeSenderMain);
        findChangeSenderMain.Remove();

        // block outgoing records
        TVector<THolder<IEventHandle>> blockedOutRecords;
        auto blockOutRecords = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRecords>(
            [&](NChangeExchange::TEvChangeExchange::TEvRecords::TPtr& ev) {
                if (changeSenderMain == ev->Sender) {
                    blockedOutRecords.emplace_back(ev.Release());
                }
            }
        );

        ExecSQL(server, sender, R"(UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);)");
        WaitFor(runtime, [&]{ return blockedOutRecords.size() == 1; }, "records");
        blockOutRecords.Remove();

        // block incoming records
        TDeque<THolder<IEventHandle>> blockedInRecords;
        auto blockInRecords = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRecords>(
            [&](NChangeExchange::TEvChangeExchange::TEvRecords::TPtr& ev) {
                if (changeSenderMain == ev->Recipient) {
                    blockedInRecords.emplace_back(ev.Release());
                }
            }
        );

        ExecSQL(server, sender, R"(UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (3, 30);)");
        WaitFor(runtime, [&]{ return blockedInRecords.size() == 1; }, "records");

        // start split
        THashMap<ui64, ui32> splitAcks;
        auto countSplitAcks = runtime.AddObserver<TEvDataShard::TEvSplitAck>(
            [&](TEvDataShard::TEvSplitAck::TPtr& ev) {
                ++splitAcks[ev->Get()->Record.GetOperationCookie()];
            }
        );

        auto tabletIds = GetTableShards(server, sender, "/Root/Table/by_ikey/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);
        auto txId = AsyncSplitTable(server, sender, "/Root/Table/by_ikey/indexImplTable", tabletIds.at(0), 10);
        WaitFor(runtime, [&]{ return splitAcks[txId] == 1; }, "split acks");
        countSplitAcks.Remove();

        // send outgoing records
        for (auto& ev : std::exchange(blockedOutRecords, TVector<THolder<IEventHandle>>())) {
            server->GetRuntime()->Send(ev.Release(), 0, true);
        }

        // finish split
        WaitTxNotification(server, sender, txId);
        WaitFor(runtime, [&]{ return blockedInRecords.size() == 2; }, "records");

        // send first incoming record (key = 3)
        blockInRecords.Remove();
        {
            auto& ev = blockedInRecords.front();
            server->GetRuntime()->Send(ev.Release(), 0, true);
            blockedInRecords.pop_front();
        }

        // give some time & send second (re-enqueued) incoming record (key = 2)
        SimulateSleep(server, TDuration::Seconds(1));
        {
            auto& ev = blockedInRecords.front();
            server->GetRuntime()->Send(ev.Release(), 0, true);
            blockedInRecords.pop_front();
        }

        WaitForContent(server, "/Root/Table/by_ikey/indexImplTable",
            "ikey = 10, pkey = 1\nikey = 20, pkey = 2\nikey = 30, pkey = 3");
    }

} // AsyncIndexChangeExchange

Y_UNIT_TEST_SUITE(Cdc) {
    using namespace NYdb::NPersQueue;
    using namespace NYdb::NDataStreams::V1;

    using TCdcStream = TShardedTableOptions::TCdcStream;

    static NKikimrPQ::TPQConfig DefaultPQConfig() {
        NKikimrPQ::TPQConfig pqConfig;
        pqConfig.SetEnabled(true);
        pqConfig.SetEnableProtoSourceIdInfo(true);
        pqConfig.SetTopicsAreFirstClassCitizen(true);
        pqConfig.SetMaxReadCookies(10);
        pqConfig.AddClientServiceType()->SetName("data-streams");
        pqConfig.SetCheckACL(false);
        pqConfig.SetRequireCredentialsInNewProtocol(false);
        pqConfig.MutableQuotingConfig()->SetEnableQuoting(false);
        return pqConfig;
    }

    static void SetupLogging(TTestActorRuntime& runtime) {
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::CHANGE_EXCHANGE, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::PERSQUEUE, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::PQ_READ_PROXY, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::PQ_METACACHE, NLog::PRI_DEBUG);
    }

    template <typename TDerived, typename TClient>
    class TTestEnv {
    public:
        explicit TTestEnv(
            const TShardedTableOptions& tableDesc,
            const TCdcStream& streamDesc,
            bool useRealThreads = true,
            const TString& root = "Root",
            const TString& tableName = "Table",
            bool enableGrpc = false)
        {
            auto settings = TServerSettings(PortManager.GetPort(2134), {}, DefaultPQConfig())
                .SetUseRealThreads(useRealThreads)
                .SetDomainName(root)
                .SetGrpcPort(PortManager.GetPort(2135))
                .SetEnableChangefeedDynamoDBStreamsFormat(true)
                .SetEnableChangefeedDebeziumJsonFormat(true)
                .SetEnableChangefeedInitialScan(true)
                .SetEnableUuidAsPrimaryKey(true)
                .SetEnableTablePgTypes(true)
                .SetEnableTableDatetime64(true)
                .SetEnableParameterizedDecimal(true);
            if (AnyOf(tableDesc.Columns_, [](const auto& column) { return column.Type.StartsWith("pg"); })) {
                settings.SetDisablePgCompatibility(false);
            }

            Server = new TServer(settings);
            if (useRealThreads || enableGrpc) {
                Server->EnableGRpc(settings.GrpcPort);
            }

            const auto database = JoinPath({root});
            auto& runtime = *Server->GetRuntime();
            EdgeActor = runtime.AllocateEdgeActor();

            SetupLogging(runtime);
            InitRoot(Server, EdgeActor);

            CreateShardedTable(Server, EdgeActor, database, tableName, tableDesc);
            WaitTxNotification(Server, EdgeActor, AsyncAlterAddStream(Server, database, tableName, streamDesc));

            if (useRealThreads || enableGrpc) {
                TString endpoint = "localhost:" + ToString(settings.GrpcPort);
                auto driverConfig = NYdb::TDriverConfig()
                    .SetEndpoint(endpoint)
                    .SetDatabase("/" + settings.DomainName);
                if (!useRealThreads) {
                    // Synchronous discovery blocks the client constructor while
                    // simulated actors need DispatchEvents to serve discovery.
                    driverConfig.SetDiscoveryMode(NYdb::EDiscoveryMode::Async);
                }
                Driver = MakeHolder<NYdb::TDriver>(driverConfig);
                Client = TDerived::MakeClient(*Driver, CanonizePath(database));
            }
        }

        TServer::TPtr GetServer() {
            UNIT_ASSERT(Server);
            return Server;
        }

        TClient& GetClient() {
            UNIT_ASSERT(Client);
            return *Client;
        }

        NYdb::TDriver& GetDriver() {
            UNIT_ASSERT(Driver);
            return *Driver;
        }

        const TActorId& GetEdgeActor() const {
            return EdgeActor;
        }

    private:
        TPortManager PortManager;
        TServer::TPtr Server;
        TActorId EdgeActor;
        THolder<NYdb::TDriver> Driver;
        THolder<TClient> Client;

    }; // TTestEnv

    class TTestPqEnv: public TTestEnv<TTestPqEnv, TPersQueueClient> {
    public:
        using TTestEnv<TTestPqEnv, TPersQueueClient>::TTestEnv;

        static THolder<TPersQueueClient> MakeClient(const NYdb::TDriver& driver, const TString& database) {
            return MakeHolder<TPersQueueClient>(driver, TPersQueueClientSettings().Database(database));
        }
    };

    class TTestYdsEnv: public TTestEnv<TTestYdsEnv, TDataStreamsClient> {
    public:
        using TTestEnv<TTestYdsEnv, TDataStreamsClient>::TTestEnv;

        static THolder<TDataStreamsClient> MakeClient(const NYdb::TDriver& driver, const TString& database) {
            return MakeHolder<TDataStreamsClient>(driver, NYdb::TCommonClientSettings().Database(database));
        }
    };

    class TTestTopicEnv: public TTestEnv<TTestTopicEnv, NYdb::NTopic::TTopicClient> {
    public:
        using TTestEnv<TTestTopicEnv, NYdb::NTopic::TTopicClient>::TTestEnv;

        static THolder<NYdb::NTopic::TTopicClient> MakeClient(const NYdb::TDriver& driver, const TString& database) {
            return MakeHolder<NYdb::NTopic::TTopicClient>(driver, NYdb::NTopic::TTopicClientSettings().Database(database));
        }
    };

    TShardedTableOptions SimpleTable() {
        return TShardedTableOptions();
    }

    TShardedTableOptions UuidTable() {
        return TShardedTableOptions()
            .Columns({
                {"key", "Uuid", true, false},
                {"value", "Uint32", false, false},
            });
    }

    TCdcStream KeysOnly(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream", bool userSIDs = true, bool traceIds = true) {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
            .Format = format,
            .UserSIDs = userSIDs,
            .TraceIds = traceIds
        };
    }

    TCdcStream Updates(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream") {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeUpdate,
            .Format = format,
        };
    }

    TCdcStream WithZstdCompression(i32 level, TCdcStream streamDesc) {
        streamDesc.Compression = NKikimrSchemeOp::ECdcStreamCompressionZstd;
        streamDesc.CompressionLevel = level;
        return streamDesc;
    }

    TCdcStream NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream", bool userSIDs = true, bool traceIds = true) {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeNewAndOldImages,
            .Format = format,
            .UserSIDs = userSIDs,
            .TraceIds = traceIds,
        };
    }

    TCdcStream OldImage(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream") {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeOldImage,
            .Format = format,
        };
    }

    TCdcStream NewImage(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream") {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeNewImage,
            .Format = format,
        };
    }

    TCdcStream WithVirtualTimestamps(TCdcStream streamDesc) {
        streamDesc.VirtualTimestamps = true;
        return streamDesc;
    }

    TCdcStream WithResolvedTimestamps(TDuration interval, TCdcStream streamDesc) {
        streamDesc.ResolvedTimestamps = interval;
        return streamDesc;
    }

    TCdcStream WithInitialScan(TCdcStream streamDesc) {
        streamDesc.InitialState = NKikimrSchemeOp::ECdcStreamStateScan;
        return streamDesc;
    }

    TCdcStream WithTopicAutoPartitioning(bool value, TCdcStream streamDesc) {
        streamDesc.TopicAutoPartitioning = value;
        return streamDesc;
    }

    TCdcStream WithAwsRegion(const TString& awsRegion, TCdcStream streamDesc) {
        streamDesc.AwsRegion = awsRegion;
        return streamDesc;
    }

    TCdcStream WithSchemaChanges(TCdcStream streamDesc) {
        streamDesc.SchemaChanges = true;
        return streamDesc;
    }

    TString CalcPartitionKey(const TString& data) {
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(data, &json));

        NJson::TJsonValue::TMapType root;
        UNIT_ASSERT(json.GetMap(&root));

        UNIT_ASSERT(root.contains("key"));
        return MD5::Calc(root.at("key").GetStringRobust());
    }

    static bool AreJsonsEqual(const TString& actual, const TString& expected, bool assertOnParseError = true) {
        bool parseResult;
        NJson::TJsonValue actualJson;
        parseResult = NJson::ReadJsonTree(actual, &actualJson);
        if (assertOnParseError) {
            UNIT_ASSERT(parseResult);
        } else if (!parseResult) {
            return false;
        }

        NJson::TJsonValue expectedJson;
        parseResult = NJson::ReadJsonTree(expected, &expectedJson);
        if (assertOnParseError) {
            UNIT_ASSERT(parseResult);
        } else if (!parseResult) {
            return false;
        }

        class TScanner: public NJson::IScanCallback {
            NJson::TJsonValue& Actual;
            bool Success = true;

        public:
            explicit TScanner(NJson::TJsonValue& actual)
                : Actual(actual)
            {}

            bool Do(const TString& path, NJson::TJsonValue*, NJson::TJsonValue& expectedValue) override {
                // Skip if not "***"
                if (expectedValue.GetStringRobust() != "***") {
                    return true;
                }

                // Discrepancy in path format here.
                // GetValueByPath expects ".array.[0]" while Scanner provides with ".array[0]".
                // Don't use "***" inside a non-root array.
                UNIT_ASSERT_C(!path.Contains("["), TStringBuilder()
                    << "Please don't use \"***\" inside an array. Seems like " << path << " has array on the way");

                NJson::TJsonValue actualValue;
                // If "***", find a corresponding actual value
                if (!Actual.GetValueByPath(path, actualValue)) {
                    // Couldn't find an actual value for "***"
                    Success = false;
                    return false;
                }

                // Replace "***" with actual value
                expectedValue = actualValue;
                return true;
            }

            bool IsSuccess() const {
                return Success;
            }
        };

        TScanner scanner(actualJson);
        expectedJson.Scan(scanner);

        if (!scanner.IsSuccess()) {
            return false; // actualJson is missing a path to ***
        }

        return actualJson == expectedJson;
    }

    static void AssertJsonsEqual(const TString& actual, const TString& expected) {
        UNIT_ASSERT_C(AreJsonsEqual(actual, expected), TStringBuilder()
            << "Jsons are different: " << actual << " != " << expected);
    }

    static bool CheckJsonsEqual(const TString& actual, const TString& expected) {
        return AreJsonsEqual(actual, expected, false);
    }

    Y_UNIT_TEST(AreJsonsEqualReturnsTrueOnEqual) {
        UNIT_ASSERT(AreJsonsEqual("{}", "{}"));
        UNIT_ASSERT(AreJsonsEqual("[]", "[]"));
        UNIT_ASSERT(AreJsonsEqual("1", "1"));
        UNIT_ASSERT(AreJsonsEqual("null", "null"));
        UNIT_ASSERT(AreJsonsEqual(R"({"a":"b","c":"d","e":[1,2,"3"]})", R"({"a":"b","c":"d","e":[1,2,"3"]})"));
        UNIT_ASSERT(AreJsonsEqual(R"({"update":{},"key":[1]})", R"({"update":{},"key":[1]})"));
        UNIT_ASSERT(AreJsonsEqual(R"({"update":{},"key":[1,2]})", R"({"update":{},"key":[1,2]})"));
        // Root wildcard
        UNIT_ASSERT(AreJsonsEqual("{}", R"("***")"));
        UNIT_ASSERT(AreJsonsEqual("1", R"("***")"));
        UNIT_ASSERT(AreJsonsEqual(R"({"a": "b"})", R"("***")"));
        UNIT_ASSERT(AreJsonsEqual("[1,2,3]", R"("***")"));
        // Deep wildcard
        UNIT_ASSERT(AreJsonsEqual(R"({"a":"b","c":"d","e":[1,2,"3"]})", R"({"a":"b","c":"***","e":"***"})"));
        UNIT_ASSERT(AreJsonsEqual(R"({"update":{},"key":[1]})", R"({"update":{},"key":"***"})"));
        UNIT_ASSERT(AreJsonsEqual(R"({"update":{},"ts":[1,2]})", R"({"update":{},"ts":"***"})"));
    };

    Y_UNIT_TEST(AreJsonsEqualReturnsFalseOnDifferent) {
        // Simple cases
        UNIT_ASSERT(!AreJsonsEqual("{}", "[]"));
        UNIT_ASSERT(!AreJsonsEqual("[]", "{}"));
        UNIT_ASSERT(!AreJsonsEqual("1", "2"));
        UNIT_ASSERT(!AreJsonsEqual("null", "[]"));
        UNIT_ASSERT(!AreJsonsEqual("null", "{}"));
        UNIT_ASSERT(!AreJsonsEqual("[]", "null"));
        UNIT_ASSERT(!AreJsonsEqual("{}", "null"));
        UNIT_ASSERT(!AreJsonsEqual(R"({"a":"b","c":"d","e":[1,2,"3"]})", R"({"a":"b","c":"d","e":[9,2,"3"]})"));
        UNIT_ASSERT(!AreJsonsEqual(R"({"update":{},"key":[1]})", R"({"update":[],"key":[1]})"));
        UNIT_ASSERT(!AreJsonsEqual(R"({"update":{},"ts":[1,2]})", R"({"update":{},"key":[9,2]})"));
        // Wildcart in actual value shouldn't be treated as a wildcard
        UNIT_ASSERT(!AreJsonsEqual(R"("***")", "{}"));
        UNIT_ASSERT(!AreJsonsEqual(R"({"a":"***"})", R"({"a":"b"})"));
        // Deep wildcard
        UNIT_ASSERT(!AreJsonsEqual(R"({"a":"z","c":"d","e":[1,2,"3"]})", R"({"a":"b","c":"***","e":"***"})"));
        UNIT_ASSERT(!AreJsonsEqual(R"({"update":{"a":"b"},"key":[1]})", R"({"update":{},"key":"***"})"));
        UNIT_ASSERT(!AreJsonsEqual(R"({"update":{},"key":{},"ts":[1,2]})", R"({"update":{},"ts":"***"})"));
    };

    Y_UNIT_TEST(AreJsonsEqualFailsOnWildcardInArray) {
        // Wildcard in a not-root array is not supported because of a bug in code
        UNIT_ASSERT_TEST_FAILS(AreJsonsEqual(R"({"a":[1,{"a":"b"}]})", R"({"a":[1,{"a":"***"}]})"));
        UNIT_ASSERT_TEST_FAILS(AreJsonsEqual(R"({"a":[1]})", R"({"a":["***"]})"));
        UNIT_ASSERT_TEST_FAILS(AreJsonsEqual(R"([1])", R"(["***"])"));
    }

    struct PqRunner {
        static void Read(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc,
                const TVector<TString>& queries, const TVector<TString>& records, bool checkKey = true, TIntrusivePtr<NACLib::TUserContext> userCtx = nullptr)
        {
            TTestPqEnv env(tableDesc, streamDesc);

            for (const auto& query : queries) {
                ExecSQL(env.GetServer(), env.GetEdgeActor(), query, true, userCtx);
            }

            auto& client = env.GetClient();

            // add consumer
            {
                auto res = client.AddReadRule("/Root/Table/Stream", TAddReadRuleSettings()
                    .ReadRule(TReadRuleSettings().ConsumerName("user"))).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }

            // get records
            auto reader = client.CreateReadSession(TReadSessionSettings()
                .AppendTopics(std::string{"/Root/Table/Stream"})
                .ConsumerName("user")
                .DisableClusterDiscovery(true)
            );

            ui32 reads = 0;
            while (reads < records.size()) {
                auto ev = reader->GetEvent(true);
                UNIT_ASSERT(ev);

                TPartitionStream::TPtr pStream;
                if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*ev)) {
                    pStream = data->GetPartitionStream();
                    for (const auto& item : data->GetMessages()) {
                        const auto& record = records.at(reads++);
                        AssertJsonsEqual(TString{item.GetData()}, record);
                        if (checkKey) {
                            UNIT_ASSERT_VALUES_EQUAL(item.GetPartitionKey(), CalcPartitionKey(record));
                        }
                    }
                } else if (auto* create = std::get_if<TReadSessionEvent::TCreatePartitionStreamEvent>(&*ev)) {
                    pStream = create->GetPartitionStream();
                    create->Confirm();
                } else if (auto* destroy = std::get_if<TReadSessionEvent::TDestroyPartitionStreamEvent>(&*ev)) {
                    pStream = destroy->GetPartitionStream();
                    destroy->Confirm();
                } else if (std::get_if<TSessionClosedEvent>(&*ev)) {
                    break;
                }

                if (pStream) {
                    UNIT_ASSERT_VALUES_EQUAL(pStream->GetTopicPath(), "/Root/Table/Stream");
                }
            }

            // remove consumer
            {
                auto res = client.RemoveReadRule("/Root/Table/Stream", TRemoveReadRuleSettings()
                    .ConsumerName("user")).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }
        }

        static void Write(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc) {
            TTestPqEnv env(tableDesc, streamDesc);

            auto session = env.GetClient().CreateSimpleBlockingWriteSession(TWriteSessionSettings()
                .Path("/Root/Table/Stream")
                .MessageGroupId("user")
                .ClusterDiscoveryMode(EClusterDiscoveryMode::Off)
            );

            const bool failed = !session->Write("message-1");
            UNIT_ASSERT(failed);

            session->Close();
        }

        static void Drop(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc) {
            TTestPqEnv env(tableDesc, streamDesc);

            auto res = env.GetClient().DropTopic("/Root/Table/Stream").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    };

    struct YdsRunner {
        static void Read(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc,
                const TVector<TString>& queries, const TVector<TString>& records, bool checkKey = true, TIntrusivePtr<NACLib::TUserContext> userCtx = nullptr)
        {
            TTestYdsEnv env(tableDesc, streamDesc);

            for (const auto& query : queries) {
                ExecSQL(env.GetServer(), env.GetEdgeActor(), query, true, userCtx);
            }

            auto& client = env.GetClient();

            // add consumer
            {
                auto res = client.RegisterStreamConsumer("/Root/Table/Stream", "user").ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }

            // list consumers
            {
                auto res = client.ListStreamConsumers("/Root/Table/Stream", TListStreamConsumersSettings()
                    .MaxResults(100)).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(res.GetResult().consumers().size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(res.GetResult().consumers().begin()->consumer_name(), "user");
            }

            // get shards
            TString shardId;
            {
                auto res = client.ListShards("/Root/Table/Stream", {}).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(res.GetResult().shards().size(), 1);
                shardId = res.GetResult().shards().begin()->shard_id();
            }

            // get iterator
            TString shardIt;
            {
                auto res = client.GetShardIterator("/Root/Table/Stream", shardId, Ydb::DataStreams::V1::ShardIteratorType::TRIM_HORIZON).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
                shardIt = res.GetResult().shard_iterator();
            }

            // get records
            {
                WaitForDataRecords(client, shardIt);

                auto res = client.GetRecords(shardIt).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(res.GetResult().records().size(), records.size());

                for (ui32 i = 0; i < records.size(); ++i) {
                    const auto& actual = res.GetResult().records().at(i);
                    const auto& expected = records.at(i);
                    AssertJsonsEqual(actual.data(), expected);
                    if (checkKey) {
                        UNIT_ASSERT_VALUES_EQUAL(actual.partition_key(), CalcPartitionKey(expected));
                    }
                }
            }

            // remove consumer
            {
                auto res = client.DeregisterStreamConsumer("/Root/Table/Stream", "user").ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }
        }

        static void WaitForDataRecords(TDataStreamsClient& client, const TString& shardIt) {
            int n = 0;
            for (; n < 100; ++n) {
                auto res = client.GetRecords(shardIt).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
                if (res.GetResult().records().size()) {
                    break;
                }
                Sleep(TDuration::MilliSeconds(100));
            }
            UNIT_ASSERT_VALUES_UNEQUAL(n, 100);
        }

        static void Write(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc) {
            TTestYdsEnv env(tableDesc, streamDesc);

            auto res = env.GetClient().PutRecord("/Root/Table/Stream", {"data", "key", ""}).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }

        static void Drop(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc) {
            TTestYdsEnv env(tableDesc, streamDesc);

            auto res = env.GetClient().DeleteStream("/Root/Table/Stream").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    };

    struct TJsonString: public TString {
        bool IsRaw = false;

        template <typename T>
        TJsonString(T&& str)
            : TString(std::forward<T>(str))
        {
        }

        template <typename T>
        static TJsonString Raw(T&& str) {
            auto result = TJsonString(std::forward<T>(str));
            result.IsRaw = true;
            return result;
        }
    };

    struct TopicRunner {
    private:
        using TMessageMeta = std::vector<std::pair<std::string, std::string>>;

        static TString DumpMessageMeta(TMessageMeta messageMeta) {
            std::stable_sort(messageMeta.begin(), messageMeta.end());
            return JoinSeq(", ", messageMeta);
        }

        static void AssertMessageMetaContains(const TMessageMeta& actual, const TMessageMeta& expected) {
            for (const auto& e : expected) {
                auto it = std::find_if(actual.begin(), actual.end(), [&e](const auto& a) {
                    return a.first == e.first && CheckJsonsEqual(TString{a.second}, TString{e.second});
                });
                UNIT_ASSERT_C(it != actual.end(), TStringBuilder() << "Message meta '" << e << "' was expected"
                    << ": actual# " << DumpMessageMeta(actual)
                    << ", expected# " << DumpMessageMeta(expected));
            }
        }

    public:
        static void WaitForContent(NYdb::NTopic::IReadSession* reader,
                const TVector<std::pair<TJsonString, TMessageMeta>>& records)
        {
            ui32 reads = 0;
            while (reads < records.size()) {
                auto ev = reader->GetEvent(true);
                UNIT_ASSERT(ev);

                NYdb::NTopic::TPartitionSession::TPtr pStream;
                if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev)) {
                    pStream = data->GetPartitionSession();
                    for (const auto& item : data->GetMessages()) {
                        const auto& [body, meta] = records.at(reads++);
                        if (body.IsRaw) {
                            UNIT_ASSERT_EQUAL(item.GetData(), body);
                        } else {
                            AssertJsonsEqual(TString{item.GetData()}, body);
                        }
                        AssertMessageMetaContains(item.GetMessageMeta()->Fields, meta);
                    }
                } else if (auto* create = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*ev)) {
                    pStream = create->GetPartitionSession();
                    create->Confirm();
                } else if (auto* destroy = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*ev)) {
                    pStream = destroy->GetPartitionSession();
                    destroy->Confirm();
                } else if (std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*ev)) {
                    break;
                }

                if (pStream) {
                    UNIT_ASSERT_VALUES_EQUAL(pStream->GetTopicPath(), "/Root/Table/Stream");
                }
            }
        }

        static void Read(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc,
                const TVector<TString>& queries, const TVector<std::pair<TJsonString, TMessageMeta>>& records,
                TIntrusivePtr<NACLib::TUserContext> userCtx = nullptr)
        {
            TTestTopicEnv env(tableDesc, streamDesc);

            for (const auto& query : queries) {
                ExecSQL(env.GetServer(), env.GetEdgeActor(), query, true, userCtx);
            }

            auto& client = env.GetClient();

            // add consumer
            {
                auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                    .BeginAddConsumer("user").EndAddConsumer()).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }

            // create reader
            auto reader = client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
                .AppendTopics(std::string{"/Root/Table/Stream"})
                .ConsumerName("user")
            );

            // get records
            WaitForContent(reader.get(), records);

            // remove consumer
            {
                auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                    .AppendDropConsumers("user")).ExtractValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }
        }

        static void Read(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc,
                const TVector<TString>& queries, const TVector<TJsonString>& records, bool checkKey = true,
                TIntrusivePtr<NACLib::TUserContext> userCtx = nullptr)
        {
            Y_UNUSED(checkKey);

            TVector<std::pair<TJsonString, TMessageMeta>> recordsWithMetadata(Reserve(records.size()));
            for (const auto& record : records) {
                recordsWithMetadata.emplace_back(record, TMessageMeta());
            }

            Read(tableDesc, streamDesc, queries, recordsWithMetadata, userCtx);
        }

        static void Write(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc) {
            TTestPqEnv env(tableDesc, streamDesc);

            auto session = env.GetClient().CreateSimpleBlockingWriteSession(TWriteSessionSettings()
                .Path("/Root/Table/Stream")
                .MessageGroupId("user")
                .ClusterDiscoveryMode(EClusterDiscoveryMode::Off)
            );

            const bool failed = !session->Write("message-1");
            UNIT_ASSERT(failed);

            session->Close();
        }

        static void Drop(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc) {
            TTestTopicEnv env(tableDesc, streamDesc);

            auto res = env.GetClient().DropTopic("/Root/Table/Stream").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    };

    Y_UNIT_TEST(ReadRowsAfterCdcDoesNotReturnStaleValue) {
        static constexpr ui32 Key = 1;
        static constexpr ui32 InitialValue = 1;
        static constexpr ui32 UpdatedValue = 2;

        // Event observers only intercept actor delivery in simulated runtime.
        // Keep gRPC enabled to exercise the public Topic and Table SDKs.
        TTestTopicEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson),
            false, "Root", "Table", true);
        auto& runtime = *env.GetServer()->GetRuntime();
        auto& topicClient = env.GetClient();
        NYdb::NTable::TTableClient tableClient(env.GetDriver());

        {
            auto result = runtime.WaitFuture(topicClient.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .BeginAddConsumer("user").EndAddConsumer()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto reader = topicClient.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .AppendTopics(std::string{"/Root/Table/Stream"})
            .ConsumerName("user"));

        auto readCdcRecord = [&]() -> std::pair<ui32, ui32> {
            while (true) {
                runtime.WaitFuture(reader->WaitEvent());
                auto event = reader->GetEvent(false);
                UNIT_ASSERT(event);

                if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                    UNIT_ASSERT_VALUES_EQUAL(data->GetMessages().size(), 1);

                    NJson::TJsonValue json;
                    UNIT_ASSERT(NJson::ReadJsonTree(TString{data->GetMessages().front().GetData()}, &json));
                    return {
                        json["key"][0].GetUIntegerSafe(),
                        json["update"]["value"].GetUIntegerSafe(),
                    };
                }

                if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    start->Confirm();
                } else if (auto* stop = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                    stop->Confirm();
                } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                    UNIT_FAIL(TStringBuilder() << "CDC read session closed: " << closed->DebugString());
                }
            }
        };

        const auto tableId = ResolveTableId(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        const auto shard = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table").at(0);

        auto sendUpsert = [&](ui32 value) {
            const auto sender = runtime.AllocateEdgeActor();
            auto request = MakeWriteRequest(std::nullopt,
                NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                tableId, std::vector<ui32>{1, 2},
                std::vector<TCell>{TCell::Make(Key), TCell::Make(value)});
            runtime.SendToPipe(shard, sender, request.release());
            return sender;
        };

        {
            WaitForWriteCompleted(runtime, sendUpsert(InitialValue));
            const auto [cdcKey, cdcValue] = readCdcRecord();
            UNIT_ASSERT_VALUES_EQUAL(cdcKey, Key);
            UNIT_ASSERT_VALUES_EQUAL(cdcValue, InitialValue);
        }

        NTxHelpers::TTransactionState snapshotReader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);

        TBlockEvents<TEvMediatorTimecast::TEvUpdate> blockUpdate(runtime);
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> blockGranular(runtime);

        // Protect the acquired snapshot so the next immediate write is ahead
        // of the observed mediator step.
        UNIT_ASSERT_VALUES_EQUAL(snapshotReader.ReadKey(tableId, shard, Key), "1, 1\n");

        // Select the write version after UnprotectedReadEdge has been promoted.
        // Neither its reply nor CDC may expose it before it is readable.
        bool cdcRequested = false;
        auto observeRequests = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRequestRecords>(
            [&](auto&) { cdcRequested = true; });
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvRecords> cdcBodies(runtime,
            [](const auto& ev) {
                return AnyOf(ev->Get()->Records, [](const auto& record) {
                    return record->GetKind() == NChangeExchange::IChangeRecord::EKind::CdcDataChange;
                });
            });
        const auto writeSender = sendUpsert(UpdatedValue);
        runtime.WaitFor("CDC body request", [&] { return cdcRequested; });
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
            writeSender, TDuration::Seconds(1)));

        const bool cdcWaitedForVisibility = cdcBodies.empty();
        cdcBodies.Stop().Unblock();
        if (cdcWaitedForVisibility) {
            // A correct shard withholds CDC until time advances. If a body was
            // published early, keep time frozen through CDC -> ReadRows so the
            // unfixed shard reproduces the stale value observed by consumers.
            blockUpdate.Stop().Unblock();
            blockGranular.Stop().Unblock();
        }

        const auto [cdcKey, cdcValue] = readCdcRecord();
        // Cancel the streaming RPC while simulated actors are still being
        // dispatched below. Leaving it to the destructor would make gRPC
        // shutdown wait for a session whose server actor cannot run anymore.
        reader->Close(TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(cdcKey, Key);
        UNIT_ASSERT_VALUES_EQUAL(cdcValue, UpdatedValue);

        NYdb::TValueBuilder keys;
        keys.BeginList()
            .AddListItem()
                .BeginStruct()
                    .AddMember("key").Uint32(cdcKey)
                .EndStruct()
            .EndList();

        auto readResult = runtime.WaitFuture(tableClient.ReadRows("/Root/Table", keys.Build()),
            TDuration::Seconds(10));

        UNIT_ASSERT_C(readResult.IsSuccess(), readResult.GetIssues().ToString());

        NYdb::TResultSetParser parser(readResult.GetResultSet());
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("key").GetOptionalUint32().value(), cdcKey);
        const ui32 readValue = parser.ColumnParser("value").GetOptionalUint32().value();
        UNIT_ASSERT(!parser.TryNextRow());

        if (!cdcWaitedForVisibility) {
            blockUpdate.Stop().Unblock();
            blockGranular.Stop().Unblock();
        }
        // Await the write reply only for cleanup, after capturing ReadRows.
        WaitForWriteCompleted(runtime, writeSender);

        UNIT_ASSERT_VALUES_EQUAL_C(readValue, cdcValue,
            "ReadRows returned a row version older than the CDC record");
        UNIT_ASSERT_C(cdcWaitedForVisibility, "CDC was published before its row version became readable");
        UNIT_ASSERT_VALUES_EQUAL_C(snapshotReader.ReadKey(tableId, shard, Key), "1, 1\n",
            "Publishing CDC must not change an existing snapshot");
    }

    static TString DebeziumBody(const char* op, const char* before, const char* after, bool snapshot = false, TIntrusivePtr<NACLib::TUserContext> userCtx = nullptr) {
        NJsonWriter::TBuf body;
        auto root = body.BeginObject();
        auto payload = root.WriteKey("payload").BeginObject();

        payload
            .WriteKey("op").WriteString(op)
            .WriteKey("source")
                .BeginObject()
                    .WriteKey("connector").WriteString("ydb")
                    .WriteKey("version").WriteString("1.0.0")
                    .WriteKey("step").WriteString("***")
                    .WriteKey("txId").WriteString("***")
                    .WriteKey("ts_ms").WriteString("***")
                    .WriteKey("snapshot").WriteBool(snapshot);
        if (userCtx != nullptr) {
            if (!userCtx->GetUserSID().empty()) {
                payload.WriteKey("user").WriteString(userCtx->GetUserSID());
            }
            if (userCtx->GetUserTraceId()) {
                payload.WriteKey("traceId").WriteString(userCtx->GetUserTraceId().GetHexTraceId());
            }
        }
        payload.EndObject();

        if (before) {
            payload.WriteKey("before").UnsafeWriteValue(before);
        }

        if (after) {
            payload.WriteKey("after").UnsafeWriteValue(after);
        }

        payload.EndObject();
        root.EndObject();
        return body.Str();
    }

    #define Y_UNIT_TEST_TRIPLET(N, VAR1, VAR2, VAR3)                                                                   \
        template<typename TRunner> void N(NUnitTest::TTestContext&);                                                   \
        struct TTestRegistration##N {                                                                                  \
            TTestRegistration##N() {                                                                                   \
                TCurrentTest::AddTest(#N "[" #VAR1 "]", static_cast<void (*)(NUnitTest::TTestContext&)>(&N<VAR1>), false); \
                TCurrentTest::AddTest(#N "[" #VAR2 "]", static_cast<void (*)(NUnitTest::TTestContext&)>(&N<VAR2>), false); \
                TCurrentTest::AddTest(#N "[" #VAR3 "]", static_cast<void (*)(NUnitTest::TTestContext&)>(&N<VAR3>), false); \
            }                                                                                                          \
        };                                                                                                             \
        static TTestRegistration##N testRegistration##N;                                                               \
        template<typename TRunner>                                                                                     \
        void N(NUnitTest::TTestContext&)

    Y_UNIT_TEST_TRIPLET(KeysOnlyLog, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"update":{},"key":[1]})",
            R"({"update":{},"key":[2]})",
            R"({"update":{},"key":[3]})",
            R"({"erase":{},"key":[1]})",
        });
    }

    Y_UNIT_TEST(KeysOnlyLogZstd) {
        TopicRunner::Read(SimpleTable(),
            WithZstdCompression(7, KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson)), {R"(
                UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);
            )"}, {
                R"({"update":{},"key":[1]})",
            });
    }

    Y_UNIT_TEST(LargeBinaryPayloadZstd) {
        const auto table = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "String", false, false},
            });
        TTestTopicEnv env(table,
            WithZstdCompression(7, Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        auto& client = env.GetClient();
        for (const TString consumer : {"compressed", "decompressed"}) {
            auto result = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .BeginAddConsumer(consumer).EndAddConsumer()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        TString binary;
        binary.reserve(256_KB);
        for (ui32 repeat = 0; repeat < 1024; ++repeat) {
            for (ui32 value = 0; value < 256; ++value) {
                binary.push_back(static_cast<char>(value));
            }
        }
        const TString encoded = Base64Encode(binary);

        ExecSQL(env.GetServer(), env.GetEdgeActor(), Sprintf(R"(
            $value = Unwrap(String::Base64Decode("%s"));
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, $value);
        )", encoded.c_str()), true);

        auto readOne = [&](const TString& consumer, bool decompress, auto&& callback) {
            auto reader = client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
                .AppendTopics(std::string{"/Root/Table/Stream"})
                .ConsumerName(consumer)
                .Decompress(decompress));

            while (true) {
                auto event = reader->GetEvent(true);
                UNIT_ASSERT(event);

                if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                    callback(*data);
                    break;
                } else if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    start->Confirm();
                } else if (auto* stop = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                    stop->Confirm();
                } else if (std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                    UNIT_FAIL("Topic read session closed before receiving the CDC message");
                }
            }

            reader->Close(TDuration::Zero());
        };

        size_t compressedSize = 0;
        readOne("compressed", false, [&](const auto& event) {
            const auto& messages = event.GetCompressedMessages();
            UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(messages[0].GetCodec(), NYdb::NTopic::ECodec::ZSTD);
            compressedSize = messages[0].GetData().size();
        });

        TString decompressed;
        readOne("decompressed", true, [&](const auto& event) {
            const auto& messages = event.GetMessages();
            UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
            decompressed = messages[0].GetData();
        });

        constexpr size_t MinCompressionRatio = 4;
        UNIT_ASSERT_GT(compressedSize, 0);
        UNIT_ASSERT_C(compressedSize * MinCompressionRatio <= decompressed.size(), TStringBuilder()
            << "Expected at least " << MinCompressionRatio << ":1 compression ratio"
            << ", compressed size: " << compressedSize
            << ", uncompressed size: " << decompressed.size());

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(decompressed, &json));
        UNIT_ASSERT_VALUES_EQUAL(json["key"][0].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Base64Decode(json["update"]["value"].GetString()), binary);
    }

    Y_UNIT_TEST_TRIPLET(UuidExchange, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(UuidTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (Uuid("65df1ec1-a97d-47b2-ae56-3c023da6ee8c"), 10),
            (Uuid("65df1ec2-a97d-47b2-ae56-3c023da6ee8c"), 20),
            (Uuid("65df1ec3-a97d-47b2-ae56-3c023da6ee8c"), 30);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = Uuid("65df1ec1-a97d-47b2-ae56-3c023da6ee8c");
        )"}, {
            R"({"update":{},"key":["65df1ec1-a97d-47b2-ae56-3c023da6ee8c"]})",
            R"({"update":{},"key":["65df1ec2-a97d-47b2-ae56-3c023da6ee8c"]})",
            R"({"update":{},"key":["65df1ec3-a97d-47b2-ae56-3c023da6ee8c"]})",
            R"({"erase":{},"key":["65df1ec1-a97d-47b2-ae56-3c023da6ee8c"]})",
        });
    }

    Y_UNIT_TEST(KeysOnlyLogDebezium) {
        TopicRunner::Read(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            {DebeziumBody("u", nullptr, nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", nullptr, nullptr), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", nullptr, nullptr), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("d", nullptr, nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
        });
    }

    Y_UNIT_TEST_TRIPLET(UpdatesLog, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"erase":{},"key":[1]})",
        });
    }

    Y_UNIT_TEST_TRIPLET(NewAndOldImagesLog, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"update":{},"newImage":{"value":10},"key":[1]})",
            R"({"update":{},"newImage":{"value":20},"key":[2]})",
            R"({"update":{},"newImage":{"value":30},"key":[3]})",
            R"({"update":{},"newImage":{"value":100},"key":[1],"oldImage":{"value":10}})",
            R"({"update":{},"newImage":{"value":200},"key":[2],"oldImage":{"value":20}})",
            R"({"update":{},"newImage":{"value":300},"key":[3],"oldImage":{"value":30}})",
            R"({"erase":{},"key":[1],"oldImage":{"value":100}})",
        });
    }

    Y_UNIT_TEST_TRIPLET(NewAndOldImagesLogUserSID, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"user":"user@test","update":{},"newImage":{"value":10},"key":[1]})",
            R"({"user":"user@test","update":{},"newImage":{"value":20},"key":[2]})",
            R"({"user":"user@test","update":{},"newImage":{"value":30},"key":[3]})",
            R"({"user":"user@test","update":{},"newImage":{"value":100},"key":[1],"oldImage":{"value":10}})",
            R"({"user":"user@test","update":{},"newImage":{"value":200},"key":[2],"oldImage":{"value":20}})",
            R"({"user":"user@test","update":{},"newImage":{"value":300},"key":[3],"oldImage":{"value":30}})",
            R"({"user":"user@test","erase":{},"key":[1],"oldImage":{"value":100}})",
        }, true, NACLib::TUserContextBuilder().WithUserSID("user@test").Build());
    }

    Y_UNIT_TEST_TRIPLET(NewAndOldImagesLogUserSIDDisabled, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", false), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"update":{},"newImage":{"value":10},"key":[1]})",
            R"({"update":{},"newImage":{"value":20},"key":[2]})",
            R"({"update":{},"newImage":{"value":30},"key":[3]})",
            R"({"update":{},"newImage":{"value":100},"key":[1],"oldImage":{"value":10}})",
            R"({"update":{},"newImage":{"value":200},"key":[2],"oldImage":{"value":20}})",
            R"({"update":{},"newImage":{"value":300},"key":[3],"oldImage":{"value":30}})",
            R"({"erase":{},"key":[1],"oldImage":{"value":100}})",
        }, true, NACLib::TUserContextBuilder().WithUserSID("user@test").Build());
    }

    NWilson::TTraceId GetTestTraceId() {
        const TString hexTraceId = "6A4ABE11C2D44B6576C8476461CC167F0000000000000000FFFF0000";
        NWilson::TTraceId::TSerializedTraceId serializedTrace{};
        HexDecode(hexTraceId.c_str(), hexTraceId.size(), &serializedTrace);

        return NWilson::TTraceId(serializedTrace);
    }

    Y_UNIT_TEST_TRIPLET(NewAndOldImagesLogUserTraceId, PqRunner, YdsRunner, TopicRunner) {

        auto userCtx = NACLib::TUserContextBuilder().WithUserTraceId(GetTestTraceId()).Build();

        TRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","update":{},"newImage":{"value":10},"key":[1]})",
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","update":{},"newImage":{"value":20},"key":[2]})",
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","update":{},"newImage":{"value":30},"key":[3]})",
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","update":{},"newImage":{"value":100},"key":[1],"oldImage":{"value":10}})",
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","update":{},"newImage":{"value":200},"key":[2],"oldImage":{"value":20}})",
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","update":{},"newImage":{"value":300},"key":[3],"oldImage":{"value":30}})",
            R"({"traceId":"6A4ABE11C2D44B6576C8476461CC167F","erase":{},"key":[1],"oldImage":{"value":100}})",
        }, true, userCtx);
    }

    Y_UNIT_TEST_TRIPLET(NewAndOldImagesLogUserTraceIdDisabled, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", true, false), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            R"({"update":{},"newImage":{"value":10},"key":[1]})",
            R"({"update":{},"newImage":{"value":20},"key":[2]})",
            R"({"update":{},"newImage":{"value":30},"key":[3]})",
            R"({"update":{},"newImage":{"value":100},"key":[1],"oldImage":{"value":10}})",
            R"({"update":{},"newImage":{"value":200},"key":[2],"oldImage":{"value":20}})",
            R"({"update":{},"newImage":{"value":300},"key":[3],"oldImage":{"value":30}})",
            R"({"erase":{},"key":[1],"oldImage":{"value":100}})",
        }, true, NACLib::TUserContextBuilder().WithUserTraceId(GetTestTraceId()).Build());
    }

    Y_UNIT_TEST(NewAndOldImagesLogDebezium) {
        TopicRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            {DebeziumBody("c", nullptr, R"({"key":1,"value":10})"), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("c", nullptr, R"({"key":2,"value":20})"), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("c", nullptr, R"({"key":3,"value":30})"), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("u", R"({"key":1,"value":10})", R"({"key":1,"value":100})"), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", R"({"key":2,"value":20})", R"({"key":2,"value":200})"), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", R"({"key":3,"value":30})", R"({"key":3,"value":300})"), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("d", R"({"key":1,"value":100})", nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
        });
    }

    void CheckLogDebezium(TIntrusivePtr<NACLib::TUserContext>& userCtx, TIntrusivePtr<NACLib::TUserContext>& checkUserCtx, bool userSIDS = true, bool traceIds = true) {
        TopicRunner::Read(SimpleTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson, "Stream", userSIDS, traceIds), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            {DebeziumBody("c", nullptr, R"({"key":1,"value":10})", false, checkUserCtx), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("c", nullptr, R"({"key":2,"value":20})", false, checkUserCtx), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("c", nullptr, R"({"key":3,"value":30})", false, checkUserCtx), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("u", R"({"key":1,"value":10})", R"({"key":1,"value":100})", false, checkUserCtx), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", R"({"key":2,"value":20})", R"({"key":2,"value":200})", false, checkUserCtx), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", R"({"key":3,"value":30})", R"({"key":3,"value":300})", false, checkUserCtx), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("d", R"({"key":1,"value":100})", nullptr, false, checkUserCtx), {{"__key", R"({"payload":{"key":1}})"}}},
        }, userCtx);
    }

    Y_UNIT_TEST(NewAndOldImagesLogDebeziumUserSID) {
        auto userCtx = NACLib::TUserContextBuilder()
            .WithUserSID("user@test")
            .Build();
        CheckLogDebezium(userCtx, userCtx, true);
    }

    Y_UNIT_TEST(NewAndOldImagesLogDebeziumUserSIDDisabled) {
        auto userCtx = NACLib::TUserContextBuilder()
            .WithUserSID("user@test")
            .Build();
        auto checkUserCtx = NACLib::TUserContextBuilder().Build();
        CheckLogDebezium(userCtx, checkUserCtx, false);
    }

    Y_UNIT_TEST(NewAndOldImagesLogDebeziumUserTraceId) {
        auto userCtx = NACLib::TUserContextBuilder()
            .WithUserTraceId(GetTestTraceId())
            .Build();
        CheckLogDebezium(userCtx, userCtx, true);
    }

    Y_UNIT_TEST(NewAndOldImagesLogDebeziumUserTraceIdDisabled) {
        auto userCtx = NACLib::TUserContextBuilder()
            .WithUserTraceId(GetTestTraceId())
            .Build();
        auto checkUserCtx = NACLib::TUserContextBuilder().Build();
        CheckLogDebezium(userCtx, checkUserCtx, true, false);
    }

    Y_UNIT_TEST(OldImageLogDebezium) {
        TopicRunner::Read(SimpleTable(), OldImage(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            {DebeziumBody("u", nullptr, nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", nullptr, nullptr), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", nullptr, nullptr), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("u", R"({"key":1,"value":10})", nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", R"({"key":2,"value":20})", nullptr), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", R"({"key":3,"value":30})", nullptr), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("d", R"({"key":1,"value":100})", nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
        });
    }

    Y_UNIT_TEST(NewImageLogDebezium) {
        TopicRunner::Read(SimpleTable(), NewImage(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )", R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )", R"(
            DELETE FROM `/Root/Table` WHERE key = 1;
        )"}, {
            {DebeziumBody("u", nullptr, R"({"key":1,"value":10})"), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", nullptr, R"({"key":2,"value":20})"), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", nullptr, R"({"key":3,"value":30})"), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("u", nullptr, R"({"key":1,"value":100})"), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", nullptr, R"({"key":2,"value":200})"), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", nullptr, R"({"key":3,"value":300})"), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("d", nullptr, nullptr), {{"__key", R"({"payload":{"key":1}})"}}},
        });
    }

    Y_UNIT_TEST_TRIPLET(VirtualTimestamps, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(SimpleTable(), WithVirtualTimestamps(KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson)), {R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )"}, {
            R"({"update":{},"key":[1],"ts":"***"})",
            R"({"update":{},"key":[2],"ts":"***"})",
            R"({"update":{},"key":[3],"ts":"***"})",
        });
    }

    TShardedTableOptions DocApiTable() {
        return TShardedTableOptions()
            .Columns({
                {"__Hash", "Uint64", true, false},
                {"id_shard", "Utf8", true, false},
                {"id_sort", "Utf8", true, false},
                {"__RowData", "JsonDocument", false, false},
                {"extra", "Bool", false, false},
            })
            .Attributes({
                {"__document_api_version", "1"},
            });
    }

    Y_UNIT_TEST_TRIPLET(DocApi, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Read(DocApiTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson), {R"(
            UPSERT INTO `/Root/Table` (__Hash, id_shard, id_sort, __RowData) VALUES (
                1, "10", "100", JsonDocument('{"M":{"color":{"S":"pink"},"weight":{"N":"4.5"}}}')
            );
        )"}, {
            WriteJson(NJson::TJsonMap({
                {"awsRegion", ""},
                {"dynamodb", NJson::TJsonMap({
                    {"ApproximateCreationDateTime", "***"},
                    {"Keys", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                    })},
                    {"SequenceNumber", "000000000000000000001"},
                    {"StreamViewType", "KEYS_ONLY"},
                })},
                {"eventID", "***"},
                {"eventName", "MODIFY"},
                {"eventSource", "ydb:document-table"},
                {"eventVersion", "1.0"},
            }), false),
        }, false /* do not check key */);

        TRunner::Read(DocApiTable(), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson), {R"(
            UPSERT INTO `/Root/Table` (__Hash, id_shard, id_sort, __RowData, extra) VALUES (
                1, "10", "100", JsonDocument('{"M":{"color":{"S":"pink"},"weight":{"N":"4.5"}}}'), true
            );
        )", R"(
            UPSERT INTO `/Root/Table` (__Hash, id_shard, id_sort, __RowData, extra) VALUES (
                1, "10", "100", JsonDocument('{"M":{"color":{"S":"yellow"},"weight":{"N":"5.4"}}}'), false
            );
        )", R"(
            DELETE FROM `/Root/Table` WHERE __Hash = 1;
        )"}, {
            WriteJson(NJson::TJsonMap({
                {"awsRegion", ""},
                {"dynamodb", NJson::TJsonMap({
                    {"ApproximateCreationDateTime", "***"},
                    {"Keys", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                    })},
                    {"NewImage", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                        {"color", NJson::TJsonMap({{"S", "pink"}})},
                        {"weight", NJson::TJsonMap({{"N", "4.5"}})},
                        {"extra", NJson::TJsonMap({{"BOOL", true}})},
                    })},
                    {"SequenceNumber", "000000000000000000001"},
                    {"StreamViewType", "NEW_AND_OLD_IMAGES"},
                })},
                {"eventID", "***"},
                {"eventName", "INSERT"},
                {"eventSource", "ydb:document-table"},
                {"eventVersion", "1.0"},
            }), false),
            WriteJson(NJson::TJsonMap({
                {"awsRegion", ""},
                {"dynamodb", NJson::TJsonMap({
                    {"ApproximateCreationDateTime", "***"},
                    {"Keys", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                    })},
                    {"OldImage", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                        {"color", NJson::TJsonMap({{"S", "pink"}})},
                        {"weight", NJson::TJsonMap({{"N", "4.5"}})},
                        {"extra", NJson::TJsonMap({{"BOOL", true}})},
                    })},
                    {"NewImage", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                        {"color", NJson::TJsonMap({{"S", "yellow"}})},
                        {"weight", NJson::TJsonMap({{"N", "5.4"}})},
                        {"extra", NJson::TJsonMap({{"BOOL", false}})},
                    })},
                    {"SequenceNumber", "000000000000000000002"},
                    {"StreamViewType", "NEW_AND_OLD_IMAGES"},
                })},
                {"eventID", "***"},
                {"eventName", "MODIFY"},
                {"eventSource", "ydb:document-table"},
                {"eventVersion", "1.0"},
            }), false),
            WriteJson(NJson::TJsonMap({
                {"awsRegion", ""},
                {"dynamodb", NJson::TJsonMap({
                    {"ApproximateCreationDateTime", "***"},
                    {"Keys", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                    })},
                    {"OldImage", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                        {"color", NJson::TJsonMap({{"S", "yellow"}})},
                        {"weight", NJson::TJsonMap({{"N", "5.4"}})},
                        {"extra", NJson::TJsonMap({{"BOOL", false}})},
                    })},
                    {"SequenceNumber", "000000000000000000003"},
                    {"StreamViewType", "NEW_AND_OLD_IMAGES"},
                })},
                {"eventID", "***"},
                {"eventName", "REMOVE"},
                {"eventSource", "ydb:document-table"},
                {"eventVersion", "1.0"},
            }), false),
        }, false /* do not check key */);
    }

    Y_UNIT_TEST_TRIPLET(DocApiUser, PqRunner, YdsRunner, TopicRunner) {
        auto userCtx = NACLib::TUserContextBuilder().WithUserSID("user@test").Build();
        TRunner::Read(DocApiTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson), {R"(
            UPSERT INTO `/Root/Table` (__Hash, id_shard, id_sort, __RowData) VALUES (
                1, "10", "100", JsonDocument('{"M":{"color":{"S":"pink"},"weight":{"N":"4.5"}}}')
            );
        )"}, {
            WriteJson(NJson::TJsonMap({
                {"awsRegion", ""},
                {"dynamodb", NJson::TJsonMap({
                    {"ApproximateCreationDateTime", "***"},
                    {"Keys", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                    })},
                    {"SequenceNumber", "000000000000000000001"},
                    {"StreamViewType", "KEYS_ONLY"},
                })},
                {"eventID", "***"},
                {"eventName", "MODIFY"},
                {"eventSource", "ydb:document-table"},
                {"eventVersion", "1.0"},
                {"userIdentity", NJson::TJsonMap({
                    {"type", "User"},
                    {"principalId", userCtx->GetUserSID()}})
                },
            }), false),
        }, false /* do not check key */, userCtx);
    }

    Y_UNIT_TEST_TRIPLET(DocApiUserDisabled, PqRunner, YdsRunner, TopicRunner) {
        auto userCtx = NACLib::TUserContextBuilder().WithUserSID("user@test").Build();
        TRunner::Read(DocApiTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson, "Stream", false), {R"(
            UPSERT INTO `/Root/Table` (__Hash, id_shard, id_sort, __RowData) VALUES (
                1, "10", "100", JsonDocument('{"M":{"color":{"S":"pink"},"weight":{"N":"4.5"}}}')
            );
        )"}, {
            WriteJson(NJson::TJsonMap({
                {"awsRegion", ""},
                {"dynamodb", NJson::TJsonMap({
                    {"ApproximateCreationDateTime", "***"},
                    {"Keys", NJson::TJsonMap({
                        {"id_shard", NJson::TJsonMap({{"S", "10"}})},
                        {"id_sort", NJson::TJsonMap({{"S", "100"}})},
                    })},
                    {"SequenceNumber", "000000000000000000001"},
                    {"StreamViewType", "KEYS_ONLY"},
                })},
                {"eventID", "***"},
                {"eventName", "MODIFY"},
                {"eventSource", "ydb:document-table"},
                {"eventVersion", "1.0"},
            }), false),
        }, false /* do not check key */, userCtx);
    }

    Y_UNIT_TEST_TRIPLET(NaN, PqRunner, YdsRunner, TopicRunner) {
        const auto variants = std::vector<std::pair<const char*, const char*>>{
            {"Double", ""},
            {"Float", "f"},
        };

        for (const auto& [type, s] : variants) {
            const auto table = TShardedTableOptions()
                .Columns({
                    {"key", "Uint32", true, false},
                    {"value", type, false, false},
                });

            TRunner::Read(table, Updates(NKikimrSchemeOp::ECdcStreamFormatJson), {Sprintf(R"(
                UPSERT INTO `/Root/Table` (key, value) VALUES
                (1, 0.0%s/0.0%s),
                (2, 1.0%s/0.0%s),
                (3, -1.0%s/0.0%s);
            )", s, s, s, s, s, s)}, {
                R"({"update":{"value":"nan"},"key":[1]})",
                R"({"update":{"value":"inf"},"key":[2]})",
                R"({"update":{"value":"-inf"},"key":[3]})",
            });
        }
    }

    Y_UNIT_TEST_TRIPLET(HugeKey, PqRunner, YdsRunner, TopicRunner) {
        const auto key = TString(512_KB, 'A');
        const auto table = TShardedTableOptions()
            .Columns({
                {"key", "Utf8", true, false},
                {"value", "Uint32", false, false},
            });

        TRunner::Read(table, KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson), {Sprintf(R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            ("%s", 1);
        )", key.c_str())}, {
            Sprintf(R"({"update":{},"key":["%s"]})", key.c_str()),
        });
    }

    Y_UNIT_TEST(HugeKeyDebezium) {
        const auto key = TString(512_KB, 'A');
        const auto table = TShardedTableOptions()
            .Columns({
                {"key", "Utf8", true, false},
                {"value", "Uint32", false, false},
            });

        TopicRunner::Read(table, KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson), {Sprintf(R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            ("%s", 1);
        )", key.c_str())}, {
            {DebeziumBody("u", nullptr, nullptr), {{"__key", Sprintf(R"({"payload":{"key":"%s"}})", key.c_str())}}},
        });
    }

    Y_UNIT_TEST_TRIPLET(Write, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Write(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));
    }

    Y_UNIT_TEST_TRIPLET(Drop, PqRunner, YdsRunner, TopicRunner) {
        TRunner::Drop(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));
    }

    Y_UNIT_TEST(AlterViaTopicService) {
        TTestTopicEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));
        auto& client = env.GetClient();

        // try to update partitions count
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .AlterPartitioningSettings(5, 5)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }

        // try to update supported codecs
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .AppendSetSupportedCodecs(NYdb::NTopic::ECodec(5))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }

        // try to update attributes
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .BeginAlterAttributes().Add("key", "value").EndAlterAttributes()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }
    }

    // Pq specific
    Y_UNIT_TEST(Alter) {
        TTestPqEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));
        auto& client = env.GetClient();

        auto desc = client.DescribeTopic("/Root/Table/Stream").ExtractValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());

        // try to update partitions count
        {
            UNIT_ASSERT_VALUES_EQUAL(desc.TopicSettings().PartitionsCount(), 1);
            auto res = client.AlterTopic("/Root/Table/Stream", TAlterTopicSettings()
                .SetSettings(desc.TopicSettings()).PartitionsCount(2)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }

        // try to update retention period
        {
            UNIT_ASSERT_VALUES_EQUAL(desc.TopicSettings().RetentionPeriod().Hours(), 24);
            auto res = client.AlterTopic("/Root/Table/Stream", TAlterTopicSettings()
                .SetSettings(desc.TopicSettings()).RetentionPeriod(TDuration::Hours(48))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    }

    // Yds specific
    Y_UNIT_TEST(DescribeStream) {
        TTestYdsEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));

        auto res = env.GetClient().DescribeStream("/Root/Table/Stream").ExtractValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(res.GetResult().stream_description().stream_name(), "/Root/Table/Stream");
    }

    Y_UNIT_TEST(UpdateStream) {
        TTestYdsEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));

        auto res = env.GetClient().UpdateStream("/Root/Table/Stream", TUpdateStreamSettings()
            .RetentionPeriodHours(8).TargetShardCount(2).WriteQuotaKbPerSec(128)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(UpdateShardCount) {
        TTestYdsEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));

        auto res = env.GetClient().UpdateShardCount("/Root/Table/Stream", TUpdateShardCountSettings()
            .TargetShardCount(2)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(UpdateRetentionPeriod) {
        TTestYdsEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson));
        auto& client = env.GetClient();

        {
            auto res = client.DecreaseStreamRetentionPeriod("/Root/Table/Stream", TDecreaseStreamRetentionPeriodSettings()
                .RetentionPeriodHours(12)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }

        {
            auto res = client.IncreaseStreamRetentionPeriod("/Root/Table/Stream", TIncreaseStreamRetentionPeriodSettings()
                .RetentionPeriodHours(48)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    }

    Y_UNIT_TEST(SupportedTypes) {
        const auto table = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"int32_value", "Int32", false, false},
                {"uint32_value", "Uint32", false, false},
                {"int64_value", "Int64", false, false},
                {"uint64_value", "Uint64", false, false},
                {"uint8_value", "Uint8", false, false},
                {"bool_value", "Bool", false, false},
                {"double_value", "Double", false, false},
                {"float_value", "Float", false, false},
                {"date_value", "Date", false, false},
                {"datetime_value", "Datetime", false, false},
                {"timestamp_value", "Timestamp", false, false},
                {"interval_value", "Interval", false, false},
                {"decimal_value", "Decimal", false, false},
                {"decimal35_value", "Decimal(35, 10)", false, false},
                {"dynumber_value", "DyNumber", false, false},
                {"string_value", "String", false, false},
                {"utf8_value", "Utf8", false, false},
                {"json_value", "Json", false, false},
                {"jsondoc_value", "JsonDocument", false, false},
                {"uuid_value", "Uuid", false, false},
                {"date32_value", "Date32", false, false},
                {"datetime64_value", "Datetime64", false, false},
                {"timestamp64_value", "Timestamp64", false, false},
                {"interval64_value", "Interval64", false, false},
                {"pgint2_value", "pgint2", false, false},
                {"pgint4_value", "pgint4", false, false},
                {"pgint8_value", "pgint8", false, false},
                {"pgfloat4_value", "pgfloat4", false, false},
                {"pgfloat8_value", "pgfloat8", false, false},
                {"pgbytea_value", "pgbytea", false, false},
                {"pgtext_value", "pgtext", false, false},
                {"pgtimestamp_value", "pgtimestamp", false, false},
                {"pgdate_value", "pgdate", false, false},
            });
        TopicRunner::Read(table, Updates(NKikimrSchemeOp::ECdcStreamFormatJson), {
            R"(UPSERT INTO `/Root/Table` (key, int32_value) VALUES (1, -100500);)",
            R"(UPSERT INTO `/Root/Table` (key, uint32_value) VALUES (2, 100500);)",
            R"(UPSERT INTO `/Root/Table` (key, int64_value) VALUES (3, -200500);)",
            R"(UPSERT INTO `/Root/Table` (key, uint64_value) VALUES (4, 200500);)",
            R"(UPSERT INTO `/Root/Table` (key, uint8_value) VALUES (5, 255);)",
            R"(UPSERT INTO `/Root/Table` (key, bool_value) VALUES (6, true);)",
            R"(UPSERT INTO `/Root/Table` (key, double_value) VALUES (7, 1.1234);)",
            R"(UPSERT INTO `/Root/Table` (key, float_value) VALUES (8, -1.123f);)",
            R"(UPSERT INTO `/Root/Table` (key, date_value) VALUES (9, CAST("2020-08-12" AS Date));)",
            R"(UPSERT INTO `/Root/Table` (key, datetime_value) VALUES (10, CAST("2020-08-12T12:34:56Z" AS Datetime));)",
            R"(UPSERT INTO `/Root/Table` (key, timestamp_value) VALUES (11, CAST("2020-08-12T12:34:56.123456Z" AS Timestamp));)",
            R"(UPSERT INTO `/Root/Table` (key, interval_value) VALUES (12, CAST(-300500 AS Interval));)",
            R"(UPSERT INTO `/Root/Table` (key, decimal_value) VALUES (13, CAST("3.321" AS Decimal(22, 9)));)",
            R"(UPSERT INTO `/Root/Table` (key, decimal35_value) VALUES (13, CAST("355555555555555.321" AS Decimal(35, 10)));)",
            R"(UPSERT INTO `/Root/Table` (key, dynumber_value) VALUES (14, CAST(".3321e1" AS DyNumber));)",
            R"(UPSERT INTO `/Root/Table` (key, string_value) VALUES (15, CAST("lorem ipsum" AS String));)",
            R"(UPSERT INTO `/Root/Table` (key, utf8_value) VALUES (16, CAST("lorem ipsum" AS Utf8));)",
            R"(UPSERT INTO `/Root/Table` (key, json_value) VALUES (17, CAST(@@{"numbers":[93.829127966695111,9007199254740991.0]}@@ AS Json));)",
            R"(UPSERT INTO `/Root/Table` (key, jsondoc_value) VALUES (18, CAST(@@{"numbers":[1.0000000000000002,10000000000000002,93.829127966695111,9007199254740991]}@@ AS JsonDocument));)",
            R"(UPSERT INTO `/Root/Table` (key, uuid_value) VALUES (19, CAST("65df1ec1-a97d-47b2-ae56-3c023da6ee8c" AS Uuid));)",
            R"(UPSERT INTO `/Root/Table` (key, date32_value) VALUES (20, CAST(18486 AS Date32));)",
            R"(UPSERT INTO `/Root/Table` (key, datetime64_value) VALUES (21, CAST(1597235696 AS Datetime64));)",
            R"(UPSERT INTO `/Root/Table` (key, timestamp64_value) VALUES (22, CAST(1597235696123456 AS Timestamp64));)",
            R"(UPSERT INTO `/Root/Table` (key, interval64_value) VALUES (23, CAST(-300500 AS Interval64));)",
            R"(UPSERT INTO `/Root/Table` (key, pgint2_value) VALUES (24, -42ps);)",
            R"(UPSERT INTO `/Root/Table` (key, pgint4_value) VALUES (25, -420p);)",
            R"(UPSERT INTO `/Root/Table` (key, pgint8_value) VALUES (26, -4200pb);)",
            R"(UPSERT INTO `/Root/Table` (key, pgfloat4_value) VALUES (27, 3.1415pf4);)",
            R"(UPSERT INTO `/Root/Table` (key, pgfloat8_value) VALUES (28, 2.718pf8);)",
            R"(UPSERT INTO `/Root/Table` (key, pgbytea_value) VALUES (29, 'lorem "ipsum"'pb);)",
            R"(UPSERT INTO `/Root/Table` (key, pgtext_value) VALUES (30, 'lorem "ipsum"'p);)",
            R"(UPSERT INTO `/Root/Table` (key, pgtimestamp_value) VALUES (31, pgtimestamp('2020-01-01T23:30:10Z'));)",
            R"(UPSERT INTO `/Root/Table` (key, pgdate_value) VALUES (32, pgdate('2020-03-01T20:30:10Z'));)",
        }, {
            R"({"key":[1],"update":{"int32_value":-100500}})",
            R"({"key":[2],"update":{"uint32_value":100500}})",
            R"({"key":[3],"update":{"int64_value":-200500}})",
            R"({"key":[4],"update":{"uint64_value":200500}})",
            R"({"key":[5],"update":{"uint8_value":255}})",
            R"({"key":[6],"update":{"bool_value":true}})",
            R"({"key":[7],"update":{"double_value":1.1234}})",
            R"({"key":[8],"update":{"float_value":-1.123}})",
            R"({"key":[9],"update":{"date_value":"2020-08-12T00:00:00.000000Z"}})",
            R"({"key":[10],"update":{"datetime_value":"2020-08-12T12:34:56.000000Z"}})",
            R"({"key":[11],"update":{"timestamp_value":"2020-08-12T12:34:56.123456Z"}})",
            R"({"key":[12],"update":{"interval_value":-300500}})",
            R"({"key":[13],"update":{"decimal_value":"3.321"}})",
            R"({"key":[13],"update":{"decimal35_value":"355555555555555.321"}})",
            R"({"key":[14],"update":{"dynumber_value":".3321e1"}})",
            Sprintf(R"({"key":[15],"update":{"string_value":"%s"}})", Base64Encode("lorem ipsum").c_str()),
            R"({"key":[16],"update":{"utf8_value":"lorem ipsum"}})",
            TJsonString::Raw(R"({"update":{"json_value":{"numbers":[93.829127966695111,9007199254740991.0]}},"key":[17]})"),
            TJsonString::Raw(R"({"update":{"jsondoc_value":{"numbers":[1.0000000000000002,10000000000000002,93.829127966695111,9007199254740991]}},"key":[18]})"),
            R"({"key":[19],"update":{"uuid_value":"65df1ec1-a97d-47b2-ae56-3c023da6ee8c"}})",
            R"({"key":[20],"update":{"date32_value":18486}})",
            R"({"key":[21],"update":{"datetime64_value":1597235696}})",
            R"({"key":[22],"update":{"timestamp64_value":1597235696123456}})",
            R"({"key":[23],"update":{"interval64_value":-300500}})",
            R"({"key":[24],"update":{"pgint2_value":"-42"}})",
            R"({"key":[25],"update":{"pgint4_value":"-420"}})",
            R"({"key":[26],"update":{"pgint8_value":"-4200"}})",
            R"({"key":[27],"update":{"pgfloat4_value":"3.1415"}})",
            R"({"key":[28],"update":{"pgfloat8_value":"2.718"}})",
            R"({"key":[29],"update":{"pgbytea_value":"\\x6c6f72656d2022697073756d22"}})",
            R"({"key":[30],"update":{"pgtext_value":"lorem \"ipsum\""}})",
            R"({"key":[31],"update":{"pgtimestamp_value":"2020-01-01 23:30:10"}})",
            R"({"key":[32],"update":{"pgdate_value":"2020-03-01"}})",
        });
    }

    Y_UNIT_TEST(StringEscaping) {
        const auto table = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Utf8", false, false},
            });

        TopicRunner::Read(table, Updates(NKikimrSchemeOp::ECdcStreamFormatJson), {
            "UPSERT INTO `/Root/Table` (key, value) VALUES (1, '\n \r \t \b \f');",
        }, {
            TJsonString::Raw(R"({"update":{"value":"\n \r \t \b \f"},"key":[1]})"),
        });
    }

    Y_UNIT_TEST(DecimalKey) {
        const auto table = TShardedTableOptions()
            .Columns({
                {"decimal1_key", "Decimal(1, 0)", true, false},
                {"decimal35_key", "Decimal(35, 10)", true, false},
                {"decimal_value", "Decimal", false , false},
            });
        TopicRunner::Read(table, Updates(NKikimrSchemeOp::ECdcStreamFormatJson), {
            R"(
                UPSERT INTO `/Root/Table` (decimal1_key, decimal35_key, decimal_value)
                VALUES (CAST("5.0" AS Decimal(1, 0)), CAST("355555555555555.321" AS Decimal(35, 10)), CAST("4.321" AS Decimal(22, 9)));
            )",
        }, {
            R"({"update":{"decimal_value":"4.321"},"key":["5","355555555555555.321"]})",
        });
    }

    // Schema snapshots
    using TActionFunc = std::function<ui64(TServer::TPtr)>;

    auto GetTopicDescription(TTestActorRuntime& runtime, const TActorId& sender, const TString& path) {
        auto streamDesc = Ls(runtime, sender, path);

        const auto& streamEntry = streamDesc->ResultSet.at(0);
        UNIT_ASSERT(streamEntry.ListNodeEntry);

        const auto& children = streamEntry.ListNodeEntry->Children;
        UNIT_ASSERT_VALUES_EQUAL(children.size(), 1);

        auto topicDesc = Navigate(runtime, sender, JoinPath(ChildPath(SplitPath(path), children.at(0).Name)),
            NSchemeCache::TSchemeCacheNavigate::EOp::OpTopic);

        const auto& topicEntry = topicDesc->ResultSet.at(0);
        UNIT_ASSERT(topicEntry.PQGroupInfo);

        return topicEntry.PQGroupInfo->Description;
    }

    ui64 ResolvePqTablet(TTestActorRuntime& runtime, const TActorId& sender, const TString& path, ui32 partitionId) {
        const auto& pqDesc = GetTopicDescription(runtime, sender, path);
        for (const auto& partition : pqDesc.GetPartitions()) {
            if (partitionId == partition.GetPartitionId()) {
                return partition.GetTabletId();
            }
        }

        UNIT_ASSERT_C(false, "Cannot find partition: " << partitionId);
        return 0;
    }

    auto GetRecords(TTestActorRuntime& runtime, const TActorId& sender, const TString& path, ui32 partitionId) {
        Cerr << ">>>>> GetRecords path=" << path << " partitionId=" << partitionId << Endl << Flush;
        NKikimrClient::TPersQueueRequest request;
        request.MutablePartitionRequest()->SetTopic(path);
        request.MutablePartitionRequest()->SetPartition(partitionId);

        auto& cmd = *request.MutablePartitionRequest()->MutableCmdRead();
        cmd.SetClientId(NKikimr::NPQ::CLIENTID_WITHOUT_CONSUMER);
        cmd.SetCount(10000);
        cmd.SetOffset(0);
        cmd.SetReadTimestampMs(0);
        cmd.SetExternalOperation(true);

        auto req = MakeHolder<TEvPersQueue::TEvRequest>();
        req->Record = std::move(request);
        ForwardToTablet(runtime, ResolvePqTablet(runtime, sender, path, partitionId), sender, req.Release());

        auto resp = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(sender);
        UNIT_ASSERT(resp);

        TVector<std::pair<TString, TString>> result;
        for (const auto& r : resp->Get()->Record.GetPartitionResponse().GetCmdReadResult().GetResult()) {
            const auto data = NKikimr::GetDeserializedData(r.GetData());
            result.emplace_back(r.GetPartitionKey(), data.GetData());
        }

        return result;
    }

    TVector<NJson::TJsonValue> WaitForContent(TServer::TPtr server, const TActorId& sender, const TString& path, const TVector<TString>& expected) {
        const auto& pqDesc = GetTopicDescription(*server->GetRuntime(), sender, path);
        size_t partitionCount = pqDesc.GetPartitions().size();

        while (true) {
            TVector<std::pair<TString, TString>> result;
            for (size_t p = 0; p < partitionCount; ++p) {
                const auto records = GetRecords(*server->GetRuntime(), sender, path, p);
                result.insert(result.end(), records.begin(), records.end());
            }

            if (result.size() >= expected.size()) {
                for (ui32 i = 0; i < std::min(result.size(), expected.size()); ++i) {
                    AssertJsonsEqual(result.at(i).second, expected.at(i));
                }

                UNIT_ASSERT_VALUES_EQUAL_C(result.size(), expected.size(),
                    "Unexpected record: " << result.at(expected.size()).second);
                TVector<NJson::TJsonValue> values;
                for (const auto& pr : result) {
                    bool ok = NJson::ReadJsonTree(pr.second, &values.emplace_back());
                    Y_ENSURE(ok);
                }
                return values;
            }

            SimulateSleep(server, TDuration::Seconds(1));
        }
    }

    // Records from different shards or topic partitions may interleave.
    static void WaitForUnorderedRecords(TTestActorRuntime& runtime, const TActorId& edgeActor, const TVector<TString>& expected) {
        for (ui32 attempt = 0; attempt < 100; ++attempt) {
            auto remaining = expected;
            const auto topic = GetTopicDescription(runtime, edgeActor, "/Root/Table/Stream");
            for (const auto& partition : topic.GetPartitions()) {
                for (const auto& [_, body] : GetRecords(runtime, edgeActor, "/Root/Table/Stream", partition.GetPartitionId())) {
                    auto it = std::find_if(remaining.begin(), remaining.end(), [&](const auto& record) {
                        return AreJsonsEqual(body, record);
                    });
                    UNIT_ASSERT_C(it != remaining.end(), "Unexpected or duplicated CDC record: " << body);
                    remaining.erase(it);
                }
            }
            if (remaining.empty()) {
                return;
            }
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("CDC records did not arrive across topic partitions");
    }

    static TActorId SendCdcVisibilityUpsert(TTestActorRuntime& runtime, ui64 shard, const TTableId& tableId, ui32 value) {
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeWriteRequest(std::nullopt,
            NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            tableId, std::vector<ui32>{1, 2},
            std::vector<TCell>{TCell::Make(ui32(1)), TCell::Make(value)});
        runtime.SendToPipe(shard, sender, request.release());
        return sender;
    }

    static TVector<ui32> ReadCdcVisibilityValues(TTestActorRuntime& runtime, const TActorId& sender,
            const TString& path = "/Root/Table/Stream") {
        TVector<ui32> values;
        for (const auto& [_, body] : GetRecords(runtime, sender, path, 0)) {
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(body, &json));
            UNIT_ASSERT_VALUES_EQUAL(json["key"][0].GetUIntegerSafe(), 1);
            values.push_back(json["update"]["value"].GetUIntegerSafe());
        }
        return values;
    }

    static TVector<ui32> WaitForCdcVisibilityValues(TTestActorRuntime& runtime, const TActorId& sender, size_t count,
            const TString& path = "/Root/Table/Stream") {
        for (ui32 attempt = 0; attempt < 30; ++attempt) {
            auto values = ReadCdcVisibilityValues(runtime, sender, path);
            if (values.size() >= count) {
                UNIT_ASSERT_VALUES_EQUAL(values.size(), count);
                return values;
            }
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_FAIL("Timed out waiting for " << count << " CDC records in " << path);
        return {};
    }

    Y_UNIT_TEST(CdcVisibilityWaitDoesNotBlockAnotherStream) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);
        auto server = env.GetServer();
        auto& runtime = *server->GetRuntime();
        const auto sender = env.GetEdgeActor();
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream2")));
        const auto tableId = ResolveTableId(server, sender, "/Root/Table");
        const auto shard = GetTableShards(server, sender, "/Root/Table").at(0);
        const auto shardActor = ResolveTablet(runtime, shard);
        const TString secondTopic = "/Root/Table/Stream2";
        const auto secondStreamId = Ls(runtime, sender, secondTopic)->ResultSet.at(0).TableId.PathId;

        // Hold only the second stream's forwarded enqueues. The first stream
        // continues normally, while the second retains the initial row change.
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> secondEnqueues(runtime,
            [&](const auto& ev) {
                return ev->Sender != shardActor && AnyOf(ev->Get()->Records, [&](const auto& record) {
                    return record.PathId == secondStreamId;
                });
            });
        THashSet<TActorId> requestingSenders;
        TActorId firstStreamSender;
        bool updateRequested = false;
        auto observeRequests = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRequestRecords>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == shardActor) {
                requestingSenders.insert(ev->Sender);
                if (ev->Sender == firstStreamSender) {
                    updateRequested = true;
                }
            }
        });

        WaitForWriteCompleted(runtime, SendCdcVisibilityUpsert(runtime, shard, tableId, 1));
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1).front(), 1);
        runtime.WaitFor("second stream initial enqueue", [&] { return !secondEnqueues.empty(); }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(requestingSenders.size(), 1);
        firstStreamSender = *requestingSenders.begin();
        UNIT_ASSERT(GetRecords(runtime, sender, secondTopic, 0).empty());

        TBlockEvents<TEvMediatorTimecast::TEvUpdate> updates(runtime);
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> granular(runtime);
        NTxHelpers::TTransactionState snapshotReader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        UNIT_ASSERT_VALUES_EQUAL(snapshotReader.ReadKey(tableId, shard, 1), "1, 1\n");
        const auto writeSender = SendCdcVisibilityUpsert(runtime, shard, tableId, 2);
        runtime.WaitFor("first stream future body request", [&] { return updateRequested; }, TDuration::Seconds(5));
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
            writeSender, TDuration::Seconds(1)));
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1).front(), 1);
        auto* source = dynamic_cast<TDataShard*>(runtime.FindActor(shardActor));
        UNIT_ASSERT(source);
        UNIT_ASSERT_C(source->GetSnapshotManager().GetImmediateWriteEdge().Step > source->GetMaxObservedStep(),
            "The updated row must remain ahead of the observed step");

        // The first sender is now parked. The second must still load and
        // deliver the initial value, then wait for the same future update.
        secondEnqueues.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1, secondTopic).front(), 1);
        UNIT_ASSERT_VALUES_EQUAL(requestingSenders.size(), 2);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
            writeSender, TDuration::Seconds(1)));
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1).front(), 1);
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1, secondTopic).front(), 1);

        updates.Stop().Unblock();
        granular.Stop().Unblock();
        WaitForWriteCompleted(runtime, writeSender);
        for (const TString& path : {TString("/Root/Table/Stream"), secondTopic}) {
            const auto values = WaitForCdcVisibilityValues(runtime, sender, 2, path);
            UNIT_ASSERT_VALUES_EQUAL(values[0], 1);
            UNIT_ASSERT_VALUES_EQUAL(values[1], 2);
        }
    }

    static void TestCdcVisibilityWaitQueueChanges(bool removeWaitingRecord) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);
        auto server = env.GetServer();
        auto& runtime = *server->GetRuntime();
        const auto sender = env.GetEdgeActor();
        const auto tableId = ResolveTableId(server, sender, "/Root/Table");
        const auto shard = GetTableShards(server, sender, "/Root/Table").at(0);
        const auto shardActor = ResolveTablet(runtime, shard);

        // Retain the first body so a sender can request it again after a
        // delivery failure, while a later body is waiting for visibility.
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvRemoveRecords> keepRecords(runtime);
        std::optional<NChangeExchange::TEvChangeExchange::TEvRequestRecords::TRecordInfo> firstRecord;
        TActorId cdcSender;
        ui32 firstRecordDeliveries = 0;
        ui32 futureRecordDeliveries = 0;
        auto observeBodies = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRecords>([&](auto& ev) {
            if (ev->Sender != shardActor) {
                return;
            }
            for (const auto& record : ev->Get()->Records) {
                if (record->GetKind() != NChangeExchange::IChangeRecord::EKind::CdcDataChange) {
                    continue;
                }
                if (!firstRecord) {
                    firstRecord.emplace(record->GetOrder(), record->GetBodySize());
                    cdcSender = ev->Recipient;
                }
                if (record->GetOrder() == firstRecord->Order) {
                    ++firstRecordDeliveries;
                } else {
                    ++futureRecordDeliveries;
                }
            }
        });

        WaitForWriteCompleted(runtime, SendCdcVisibilityUpsert(runtime, shard, tableId, 1));
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1).front(), 1);
        UNIT_ASSERT(firstRecord);
        UNIT_ASSERT_VALUES_EQUAL(firstRecordDeliveries, 1);

        TBlockEvents<TEvMediatorTimecast::TEvUpdate> updates(runtime);
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> granular(runtime);
        NTxHelpers::TTransactionState snapshotReader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        UNIT_ASSERT_VALUES_EQUAL(snapshotReader.ReadKey(tableId, shard, 1), "1, 1\n");
        std::optional<ui64> waitingOrder;
        auto observeRequests = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRequestRecords>([&](auto& ev) {
            if (ev->Sender == cdcSender && ev->GetRecipientRewrite() == shardActor) {
                for (const auto& record : ev->Get()->Records) {
                    if (record.Order != firstRecord->Order) {
                        waitingOrder = record.Order;
                    }
                }
            }
        });
        const auto writeSender = SendCdcVisibilityUpsert(runtime, shard, tableId, 2);
        runtime.WaitFor("future CDC body request", [&] { return waitingOrder.has_value(); }, TDuration::Seconds(5));
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
            writeSender, TDuration::Seconds(1)));
        UNIT_ASSERT_VALUES_EQUAL(futureRecordDeliveries, 0);

        bool forgotten = false;
        auto observeForget = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvForgetRecords>([&](auto& ev) {
            if (ev->Sender == shardActor && Find(ev->Get()->Records, *waitingOrder) != ev->Get()->Records.end()) {
                forgotten = true;
            }
        });
        if (removeWaitingRecord) {
            keepRecords.Stop().Unblock();
            runtime.Send(IEventHandle::Create(shardActor, cdcSender,
                NActors::NewEvent<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>(TVector<ui64>{*waitingOrder})), 0, true);
            runtime.WaitFor("forget removed body without waiting for visibility", [&] {
                return forgotten;
            }, TDuration::Seconds(5));
        } else {
            runtime.Send(IEventHandle::Create(shardActor, cdcSender,
                NActors::NewEvent<NChangeExchange::TEvChangeExchange::TEvRequestRecords>(
                    TVector<NChangeExchange::TEvChangeExchange::TEvRequestRecords::TRecordInfo>{*firstRecord})),
                0, true);
            runtime.WaitFor("earlier body while later CDC is waiting", [&] {
                return firstRecordDeliveries == 2;
            }, TDuration::Seconds(5));
        }
        UNIT_ASSERT_VALUES_EQUAL(futureRecordDeliveries, 0);

        updates.Stop().Unblock();
        granular.Stop().Unblock();
        WaitForWriteCompleted(runtime, writeSender);
        const auto values = WaitForCdcVisibilityValues(runtime, sender, removeWaitingRecord ? 1 : 2);
        UNIT_ASSERT_VALUES_EQUAL(values[0], 1);
        if (!removeWaitingRecord) {
            UNIT_ASSERT_VALUES_EQUAL(values[1], 2);
        }
        UNIT_ASSERT_VALUES_EQUAL(snapshotReader.ReadKey(tableId, shard, 1), "1, 1\n");
        keepRecords.Stop().Unblock();
    }

    Y_UNIT_TEST(CdcVisibilityWaitAllowsEarlierRequest) {
        TestCdcVisibilityWaitQueueChanges(false);
    }

    Y_UNIT_TEST(CdcVisibilityWaitClearedAfterRecordRemoval) {
        TestCdcVisibilityWaitQueueChanges(true);
    }

    Y_UNIT_TEST(CdcPublicationSurvivesMigrationBeforeWriteReply) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134), {}, DefaultPQConfig());
        settings.SetUseRealThreads(false).SetDomainName("Root").SetNodeCount(2);
        settings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(true);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        // Keep GC from persisting the CDC read floor before migration: this
        // test specifically exercises transfer of the in-memory replied edge.
        for (ui32 nodeIndex = 0; nodeIndex < 2; ++nodeIndex) {
            runtime.GetAppData(nodeIndex).DataShardConfig.SetCleanupSnapshotPeriod(TDuration::Hours(1).MilliSeconds());
        }
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        std::optional<NKikimrHive::TEvCreateTablet> createShard;
        auto pinShard = runtime.AddObserver<TEvHive::TEvCreateTablet>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTabletType() == TTabletTypes::DataShard) {
                record.ClearAllowedNodeIDs();
                record.AddAllowedNodeIDs(runtime.GetNodeId(0));
                createShard = record;
            }
        });
        CreateShardedTable(server, sender, "/Root", "Table", SimpleTable());
        pinShard.Remove();
        UNIT_ASSERT(createShard);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));
        const auto tableId = ResolveTableId(server, sender, "/Root/Table");
        const auto shard = GetTableShards(server, sender, "/Root/Table").at(0);
        const ui64 hive = ChangeStateStorage(Hive, settings.Domain);
        const auto sourceActor = ResolveTablet(runtime, shard);
        UNIT_ASSERT_VALUES_EQUAL(sourceActor.NodeId(), runtime.GetNodeId(0));

        WaitForWriteCompleted(runtime, SendCdcVisibilityUpsert(runtime, shard, tableId, 1));
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1).front(), 1);

        TBlockEvents<TEvMediatorTimecast::TEvUpdate> destinationUpdates(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(1);
        });
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> destinationGranular(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(1);
        });
        TBlockEvents<TEvMediatorTimecast::TEvUpdate> sourceUpdates(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(0);
        });
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> sourceGranular(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(0);
        });
        NTxHelpers::TTransactionState snapshotReader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        UNIT_ASSERT_VALUES_EQUAL(snapshotReader.ReadKey(tableId, shard, 1), "1, 1\n");

        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvRequestRecords> bodyRequests(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == sourceActor;
        });
        TBlockEvents<TEvMediatorTimecast::TEvNotifyPlanStep> notifications(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == sourceActor;
        });
        const auto writeSender = SendCdcVisibilityUpsert(runtime, shard, tableId, 2);
        runtime.WaitFor("CDC body request", [&] { return !bodyRequests.empty(); }, TDuration::Seconds(5));
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
            writeSender, TDuration::Seconds(1)));
        auto* source = dynamic_cast<TDataShard*>(runtime.FindActor(sourceActor));
        UNIT_ASSERT(source);
        const auto writeVersion = source->GetSnapshotManager().GetImmediateWriteEdge();
        UNIT_ASSERT(source->GetSnapshotManager().GetImmediateWriteEdgeReplied() < writeVersion);

        // Advance the shared timecast, but keep the DataShard notification
        // blocked so SendImmediateWriteResult cannot acknowledge this write.
        sourceUpdates.Stop().Unblock();
        sourceGranular.Stop().Unblock();
        runtime.WaitFor("timecast reaches the write version", [&] {
            return AnyOf(notifications, [&](const auto& ev) {
                return ev->Get()->PlanStep >= writeVersion.Step;
            });
        }, TDuration::Seconds(5));
        bodyRequests.Stop().Unblock();
        const auto values = WaitForCdcVisibilityValues(runtime, sender, 2);
        UNIT_ASSERT_VALUES_EQUAL(values[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(values[1], 2);
        UNIT_ASSERT(source->GetSnapshotManager().GetImmediateWriteEdgeReplied() >= writeVersion);
        UNIT_ASSERT(source->GetSnapshotManager().GetCompleteEdge().Step < writeVersion.Step);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(
            writeSender, TDuration::MilliSeconds(100)));

        bool migrated = false;
        auto observeMigration = runtime.AddObserver<TEvDataShard::TEvInMemoryStateRequest>([&](auto&) {
            migrated = true;
        });
        // Update the existing tablet's placement constraints, preserving its
        // owner and channel bindings, then restart it on the only allowed node.
        auto moveShard = MakeHolder<TEvHive::TEvCreateTablet>();
        moveShard->Record = *createShard;
        moveShard->Record.ClearAllowedNodeIDs();
        moveShard->Record.AddAllowedNodeIDs(runtime.GetNodeId(1));
        const auto moveSender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hive, moveSender, moveShard.Release());
        auto moved = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(moveSender, TDuration::Seconds(5));
        UNIT_ASSERT(moved);
        UNIT_ASSERT_VALUES_EQUAL(moved->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(moved->Get()->Record.GetTabletID(), shard);
        RebootTablet(runtime, shard, sender);
        const auto destinationActor = ResolveTablet(runtime, shard);
        UNIT_ASSERT_VALUES_EQUAL(destinationActor.NodeId(), runtime.GetNodeId(1));
        runtime.WaitFor("in-memory state migration", [&] { return migrated; }, TDuration::Seconds(5));
        auto* destination = dynamic_cast<TDataShard*>(runtime.FindActor(destinationActor));
        UNIT_ASSERT(destination);
        runtime.WaitFor("CDC read floor restored by migration", [&] {
            return destination->GetSnapshotManager().GetImmediateWriteEdgeReplied() >= writeVersion;
        }, TDuration::Seconds(5));

        auto request = MakeHolder<TEvDataShard::TEvRead>();
        request->Record.SetReadId(1);
        request->Record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
        request->Record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
        request->Record.AddColumns(1);
        request->Record.AddColumns(2);
        request->Record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
        request->Keys.emplace_back(TVector<TCell>{TCell::Make(ui32(1))});
        // Inject a local request on node 1. A remote sender would require the
        // interconnect session normally attached when crossing the network.
        const auto readSender = runtime.AllocateEdgeActor(1);
        runtime.Send(new IEventHandle(destinationActor, readSender, request.Release()), 1, true);
        auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(readSender, TDuration::Seconds(5));
        UNIT_ASSERT_C(result, "HEAD read must finish despite the destination timecast lag");
        UNIT_ASSERT_C(destination->GetMaxObservedStep() < writeVersion.Step,
            "The test must preserve the destination timecast lag");
        UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(result->Get()), "1, 2\n");
        destinationUpdates.Stop().Unblock();
        destinationGranular.Stop().Unblock();
    }

    static void TestCdcVisibilityHandoff(bool reboot, bool split, bool migrateState = true) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134), {}, DefaultPQConfig());
        settings.SetUseRealThreads(false).SetDomainName("Root").SetNodeCount(2);
        settings.FeatureFlags.SetEnableDataShardInMemoryStateMigration(migrateState);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        ui32 tabletNode = runtime.GetNodeId(0);
        auto pinTablets = runtime.AddObserver<TEvHive::TEvCreateTablet>([&](auto& ev) {
            ev->Get()->Record.ClearAllowedNodeIDs();
            ev->Get()->Record.AddAllowedNodeIDs(tabletNode);
        });
        CreateShardedTable(server, sender, "/Root", "Table", SimpleTable().Indexes({
            {"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync},
        }));
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));
        const auto tableId = ResolveTableId(server, sender, "/Root/Table");
        const auto shard = GetTableShards(server, sender, "/Root/Table").at(0);

        WaitForWriteCompleted(runtime, SendCdcVisibilityUpsert(runtime, shard, tableId, 1));
        UNIT_ASSERT_VALUES_EQUAL(WaitForCdcVisibilityValues(runtime, sender, 1).front(), 1);

        NTxHelpers::TTransactionState snapshotReader(runtime, NKikimrDataEvents::PESSIMISTIC_NONE);
        TBlockEvents<TEvMediatorTimecast::TEvUpdate> sourceUpdates(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(0);
        });
        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> sourceGranular(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(0);
        });
        UNIT_ASSERT_VALUES_EQUAL(snapshotReader.ReadKey(tableId, shard, 1), "1, 1\n");

        ui32 requestTransactions = 0;
        auto observeRequestTransactions = runtime.AddObserver<IEventHandle>([&](auto& ev) {
            if (ev->GetTypeName().Contains("TEvRequestChangeRecords")) {
                ++requestTransactions;
            }
        });
        const auto write2 = SendCdcVisibilityUpsert(runtime, shard, tableId, 2);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(write2, TDuration::Seconds(1)));
        const auto write3 = SendCdcVisibilityUpsert(runtime, shard, tableId, 3);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<NEvents::TDataEvents::TEvWriteResult>(write3, TDuration::Seconds(1)));

        // A parked CDC body must not stall the independent async-index sender.
        const TString indexPath = "/Root/Table/by_value/indexImplTable";
        TString indexContent;
        for (ui32 attempt = 0; attempt < 30; ++attempt) {
            indexContent = StripString(ReadShardedTable(server, indexPath));
            if (indexContent == "value = 3, key = 1") {
                break;
            }
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL_C(indexContent, "value = 3, key = 1", indexPath);
        UNIT_ASSERT_VALUES_EQUAL(ReadCdcVisibilityValues(runtime, sender).size(), 1);
        const ui32 requestsBefore = requestTransactions;
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL_C(requestTransactions, requestsBefore,
            "Waiting for CDC visibility must not busy-loop change-record requests");

        if (reboot) {
            RebootTablet(runtime, shard, sender);
            runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(ReadCdcVisibilityValues(runtime, sender).size(), 1);
        }

        THolder<TBlockEvents<TEvMediatorTimecast::TEvUpdate>> destinationUpdates;
        THolder<TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate>> destinationGranular;
        ui64 splitTxId = 0;
        if (split) {
            tabletNode = runtime.GetNodeId(1);
            destinationUpdates = MakeHolder<TBlockEvents<TEvMediatorTimecast::TEvUpdate>>(runtime,
                [&](const auto& ev) { return ev->GetRecipientRewrite().NodeId() == tabletNode; });
            destinationGranular = MakeHolder<TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate>>(runtime,
                [&](const auto& ev) { return ev->GetRecipientRewrite().NodeId() == tabletNode; });
            SetSplitMergePartCountLimit(&runtime, -1);
            splitTxId = AsyncSplitTable(server, sender, "/Root/Table", shard, 10);
        }

        sourceUpdates.Stop().Unblock();
        sourceGranular.Stop().Unblock();
        if (!reboot) {
            WaitForWriteCompleted(runtime, write2);
            WaitForWriteCompleted(runtime, write3);
        }
        const auto values = WaitForCdcVisibilityValues(runtime, sender, 3);
        UNIT_ASSERT_VALUES_EQUAL(values[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(values[1], 2);
        UNIT_ASSERT_VALUES_EQUAL(values[2], 3);

        if (split) {
            WaitTxNotification(server, sender, splitTxId);
            const auto destination = GetTableShards(server, sender, "/Root/Table").at(0);
            auto request = MakeHolder<TEvDataShard::TEvRead>();
            request->Record.SetReadId(1);
            request->Record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
            request->Record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
            request->Record.AddColumns(1);
            request->Record.AddColumns(2);
            request->Record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
            request->Keys.emplace_back(TVector<TCell>{TCell::Make(ui32(1))});
            const auto readSender = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, destination, readSender, request.Release());
            auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(readSender, TDuration::Seconds(1));
            if (result) {
                UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(result->Get()), "1, 3\n");
            }
            destinationUpdates->Stop().Unblock();
            destinationGranular->Stop().Unblock();
            if (!result) {
                result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(readSender);
                UNIT_ASSERT_VALUES_EQUAL(FormatIntReadResult(result->Get()), "1, 3\n");
            }
        }
    }

    Y_UNIT_TEST(CdcVisibilityWaitDoesNotBlockAsyncIndex) {
        TestCdcVisibilityHandoff(false, false);
    }

    Y_UNIT_TEST_TWIN(CdcVisibilityWaitSurvivesRestart, MigrateState) {
        TestCdcVisibilityHandoff(true, false, MigrateState);
    }

    Y_UNIT_TEST(CdcVisibilityWaitSurvivesSplit) {
        TestCdcVisibilityHandoff(false, true);
    }

    void AssertColumn(const NJson::TJsonValue& table, const TString& name,
            const TString& type, const TString& family)
    {
        const auto& columns = table["columns"];
        UNIT_ASSERT_C(columns.Has(name), "Missing column: " << name);
        const auto& column = columns[name];
        UNIT_ASSERT_VALUES_EQUAL(column["type"].GetString(), type);
        UNIT_ASSERT_VALUES_EQUAL(column["family"].GetString(), family);
        UNIT_ASSERT_C(table["columnFamilies"].Has(family),
            "Missing family " << family << " for column " << name);
    }

    void AssertFamily(const NJson::TJsonValue& table, const TString& name,
            const TString& compression, const TString& cacheMode, const TString& media = {})
    {
        const auto& families = table["columnFamilies"];
        UNIT_ASSERT_C(families.Has(name), "Missing family: " << name);
        const auto& family = families[name];
        UNIT_ASSERT_VALUES_EQUAL(family["compression"].GetString(), compression);
        UNIT_ASSERT_VALUES_EQUAL(family["cacheMode"].GetString(), cacheMode);
        if (media) {
            UNIT_ASSERT_VALUES_EQUAL(family["data"]["media"].GetString(), media);
        } else {
            UNIT_ASSERT(!family.Has("data"));
        }
    }

    void ShouldDeliverChanges(const TShardedTableOptions& tableDesc, const TCdcStream& streamDesc, TActionFunc action,
            const TVector<TString>& queriesBefore, const TVector<TString>& queriesAfter, const TVector<TString>& records)
    {
        TTestPqEnv env(tableDesc, streamDesc, false);

        bool preventEnqueueing = true;
        TVector<THolder<IEventHandle>> enqueued;

        env.GetServer()->GetRuntime()->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                if (preventEnqueueing) {
                    enqueued.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto sendEnqueued = [&]() {
            preventEnqueueing = false;
            for (auto& ev : std::exchange(enqueued, TVector<THolder<IEventHandle>>())) {
                env.GetServer()->GetRuntime()->Send(ev.Release(), 0, true);
            }
        };

        for (const auto& query : queriesBefore) {
            ExecSQL(env.GetServer(), env.GetEdgeActor(), query);
        }

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), action(env.GetServer()));

        for (const auto& query : queriesAfter) {
            ExecSQL(env.GetServer(), env.GetEdgeActor(), query);
        }

        sendEnqueued();
        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", records);
    }

    TShardedTableOptions WithExtraColumn() {
        return TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false},
                {"extra", "Uint32", false, false},
            });
    }

    TShardedTableOptions::TIndex SimpleIndex() {
        return TShardedTableOptions::TIndex{
            "by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobal
        };
    }

    TShardedTableOptions WithSimpleIndex() {
        return SimpleTable()
            .Indexes({
                SimpleIndex()
            });
    }

    void AddColumnTest(bool topicAutoPartitioning) {
        auto action = [](TServer::TPtr server) {
            return AsyncAlterAddExtraColumn(server, "/Root", "Table");
        };

        ShouldDeliverChanges(SimpleTable(), WithTopicAutoPartitioning(topicAutoPartitioning, Updates(NKikimrSchemeOp::ECdcStreamFormatJson)), action, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value, extra) VALUES (2, 20, 200);)",
        }, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"extra":200,"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(AddColumn) {
        AddColumnTest(false);
    }

    Y_UNIT_TEST(AddColumn_TopicAutoPartitioning) {
        AddColumnTest(true);
    }

    Y_UNIT_TEST(SplitTopicPartition_TopicAutoPartitioning) {
        auto streamDesc = WithTopicAutoPartitioning(true, Updates(NKikimrSchemeOp::ECdcStreamFormatJson));
        auto action = [&](TServer::TPtr server) {
            server->GetRuntime()->SimulateSleep(TDuration::Seconds(1));

            ui64 txId = 100;

            AsyncSend(*server->GetRuntime(), 72057594046644480ull, InternalTransaction(AlterPQGroupRequest(++txId, "/Root/Table/Stream", R"(
                Name: "streamImpl"
                Split {
                    Partition: 0
                    SplitBoundary: 'a'
                }
            )")));
            TestModificationResults(*server->GetRuntime(), txId, {NKikimrScheme::StatusAccepted});

            return txId;
        };

        ShouldDeliverChanges(SimpleTable(), streamDesc, action, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);)",
        }, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(DropColumn) {
        auto action = [](TServer::TPtr server) {
            return AsyncAlterDropColumn(server, "/Root", "Table", "extra");
        };

        ShouldDeliverChanges(WithExtraColumn(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), action, {
            R"(UPSERT INTO `/Root/Table` (key, value, extra) VALUES (1, 10, 100);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);)",
        }, {
            R"({"update":{"extra":100,"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(AddIndex) {
        auto action = [](TServer::TPtr server) {
            return AsyncAlterAddIndex(server, "/Root", "/Root/Table", SimpleIndex());
        };

        ShouldDeliverChanges(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), action, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);)",
        }, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(DropIndex) {
        auto action = [](TServer::TPtr server) {
            return AsyncAlterDropIndex(server, "/Root", "Table", SimpleIndex().Name);
        };

        ShouldDeliverChanges(WithSimpleIndex(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), action, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);)",
        }, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(AddStream) {
        auto action = [](TServer::TPtr server) {
            return AsyncAlterAddStream(server, "/Root", "Table",
                KeysOnly(NKikimrSchemeOp::ECdcStreamFormatJson, "AnotherStream"));
        };

        ShouldDeliverChanges(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), action, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);)",
        }, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(DisableStream) {
        auto action = [](TServer::TPtr server) {
            return AsyncAlterDisableStream(server, "/Root", "Table", "Stream");
        };

        ShouldDeliverChanges(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), action, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);)",
        }, {
            R"(UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);)",
        }, {
            R"({"update":{"value":10},"key":[1]})",
        });
    }

    Y_UNIT_TEST(RacyRebootAndSplitWithTxInflight) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);
        auto& runtime = *env.GetServer()->GetRuntime();

        CreateShardedTable(env.GetServer(), env.GetEdgeActor(), "/Root", "TableAux", SimpleTable());
        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/TableAux` (key, value)
            VALUES (1, 10);
        )");

        SetSplitMergePartCountLimit(&runtime, -1);
        const auto tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        ui32 readSets = 0;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvTxProcessing::EvReadSet:
                ++readSets;
                return TTestActorRuntime::EEventAction::DROP;
            default:
                return TTestActorRuntime::EEventAction::PROCESS;
            }
        });

        SendSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value)
            SELECT key, value FROM `/Root/TableAux` WHERE key = 1;
        )");
        if (readSets < 1) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&readSets](IEventHandle&) {
                return readSets >= 1;
            });
            runtime.DispatchEvents(opts);
        }

        const auto splitTxId = AsyncSplitTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds.at(0), 2);
        SimulateSleep(env.GetServer(), TDuration::Seconds(1));

        THolder<IEventHandle> getOwnership;
        bool txCompleted = false;
        bool splitStarted = false;
        bool splitAcked = false;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvPersQueue::EvRequest:
                if (auto* msg = ev->Get<TEvPersQueue::TEvRequest>()) {
                    if (msg->Record.GetPartitionRequest().HasCmdGetOwnership()) {
                        getOwnership.Reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    } else if (msg->Record.GetPartitionRequest().HasCmdSplitMessageGroup()) {
                        splitStarted = true;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;

            case TEvDataShard::EvProposeTransactionResult:
                if (auto* msg = ev->Get<TEvDataShard::TEvProposeTransactionResult>()) {
                    if (msg->GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE) {
                        txCompleted = true;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;

            case NKikimr::NEvents::TDataEvents::EvWriteResult:
                if (auto* msg = ev->Get<NKikimr::NEvents::TDataEvents::TEvWriteResult>()) {
                    if (msg->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                        txCompleted = true;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;

            case TEvChangeExchange::EvSplitAck:
                splitAcked = true;
                return TTestActorRuntime::EEventAction::PROCESS;

            default:
                return TTestActorRuntime::EEventAction::PROCESS;
            }
        });

        RebootTablet(runtime, tabletIds.at(0), env.GetEdgeActor());

        if (!txCompleted) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&txCompleted](IEventHandle&) {
                return txCompleted;
            });
            runtime.DispatchEvents(opts);
        }

        if (splitStarted && !splitAcked) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&splitAcked](IEventHandle&) {
                return splitAcked;
            });
            runtime.DispatchEvents(opts);
        }

        runtime.SetObserverFunc(prevObserver);
        runtime.Send(getOwnership.Release(), 0, true);

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), splitTxId);
        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
        });
    }

    // Split/merge
    Y_UNIT_TEST(ShouldDeliverChangesOnSplitMerge) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);

        bool preventEnqueueing = true;
        TVector<THolder<IEventHandle>> enqueued;
        THashMap<ui64, ui32> splitAcks;

        env.GetServer()->GetRuntime()->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                if (preventEnqueueing) {
                    enqueued.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

            case TEvDataShard::EvSplitAck:
                ++splitAcks[ev->Get<TEvDataShard::TEvSplitAck>()->Record.GetOperationCookie()];
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto waitForSplitAcks = [&](ui64 txId, ui32 count) {
            if (splitAcks[txId] != count) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return splitAcks[txId] == count;
                });
                env.GetServer()->GetRuntime()->DispatchEvents(opts);
            }
        };

        auto sendEnqueued = [&]() {
            preventEnqueueing = false;
            for (auto& ev : std::exchange(enqueued, TVector<THolder<IEventHandle>>())) {
                env.GetServer()->GetRuntime()->Send(ev.Release(), 0, true);
            }
        };

        SetSplitMergePartCountLimit(env.GetServer()->GetRuntime(), -1);

        // split
        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20);
        )");

        auto tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        auto txId = AsyncSplitTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds.at(0), 4);
        waitForSplitAcks(txId, 1);
        sendEnqueued();

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), txId);
        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });

        // reboot original shard
        RebootTablet(*env.GetServer()->GetRuntime(), tabletIds.at(0), env.GetEdgeActor());

        // merge
        preventEnqueueing = true;
        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 11),
            (2, 21);
        )");

        tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 2);

        txId = AsyncMergeTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds);
        waitForSplitAcks(txId, 2);

        ExecSQL(env.GetServer(), env.GetEdgeActor(), "UPSERT INTO `/Root/Table` (key, value) VALUES (3, 32);");
        sendEnqueued();

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), txId);
        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":11},"key":[1]})",
            R"({"update":{"value":21},"key":[2]})",
            R"({"update":{"value":32},"key":[3]})",
        });
    }

    Y_UNIT_TEST(RacyActivateAndEnqueue) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);

        TMaybe<TActorId> preventEnqueueingOnSpecificSender;
        bool preventEnqueueing = true;
        TVector<THolder<IEventHandle>> enqueued;
        bool preventActivation = false;
        TVector<THolder<IEventHandle>> activations;
        THashMap<ui64, ui32> splitAcks;

        env.GetServer()->GetRuntime()->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                if (preventEnqueueing || (preventEnqueueingOnSpecificSender && *preventEnqueueingOnSpecificSender == ev->Recipient)) {
                    enqueued.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

            case TEvChangeExchange::EvActivateSender:
                if (preventActivation && !ev->Get<TEvChangeExchange::TEvActivateSender>()->Record.HasOrigin()) {
                    // local activation event
                    activations.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                } else {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }

            case TEvDataShard::EvSplitAck:
                ++splitAcks[ev->Get<TEvDataShard::TEvSplitAck>()->Record.GetOperationCookie()];
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto waitForSplitAcks = [&](ui64 txId, ui32 count) {
            if (splitAcks[txId] != count) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&](IEventHandle&) {
                    return splitAcks[txId] == count;
                });
                env.GetServer()->GetRuntime()->DispatchEvents(opts);
            }
        };

        auto sendDelayed = [&](bool& toggleFlag, TVector<THolder<IEventHandle>>& delayed) {
            toggleFlag = false;
            for (auto& ev : std::exchange(delayed, TVector<THolder<IEventHandle>>())) {
                env.GetServer()->GetRuntime()->Send(ev.Release(), 0, true);
            }
        };

        SetSplitMergePartCountLimit(env.GetServer()->GetRuntime(), -1);

        // split
        auto tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(),
            AsyncSplitTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds.at(0), 4));

        // execute on old partitions
        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20);
        )");

        // merge
        tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 2);

        auto txId = AsyncMergeTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds);
        waitForSplitAcks(txId, 2);

        // execute on new partition & enqueue on inactive sender
        preventEnqueueing = false;
        ExecSQL(env.GetServer(), env.GetEdgeActor(), "UPSERT INTO `/Root/Table` (key, value) VALUES (3, 31);");

        // send previously enqueued records & wait for activation msg
        preventActivation = true;
        sendDelayed(preventEnqueueing, enqueued);
        {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&activations](IEventHandle&) {
                return !activations.empty();
            });
            env.GetServer()->GetRuntime()->DispatchEvents(opts);
        }

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), txId);
        UNIT_ASSERT_VALUES_EQUAL(activations.size(), 1);
        preventEnqueueingOnSpecificSender = activations[0]->Recipient;

        // generate one more record
        ExecSQL(env.GetServer(), env.GetEdgeActor(), "UPSERT INTO `/Root/Table` (key, value) VALUES (4, 42);");

        // activate
        sendDelayed(preventActivation, activations);
        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":31},"key":[3]})",
        });

        UNIT_ASSERT_VALUES_EQUAL(enqueued.size(), 1);
        preventEnqueueingOnSpecificSender.Clear();

        sendDelayed(preventEnqueueing, enqueued);
        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":31},"key":[3]})",
            R"({"update":{"value":42},"key":[4]})",
        });
    }

    Y_UNIT_TEST(RacyCreateAndSend) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        bool added = false;
        TVector<THolder<IEventHandle>> delayed;

        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvChangeExchange::EvAddSender:
                added = true;
                break;

            case TSchemeBoardEvents::EvUpdate:
                if (auto* msg = ev->Get<NSchemeBoard::NInternalEvents::TEvUpdate>()) {
                    NKikimrScheme::TEvDescribeSchemeResult desc;
                    Y_ENSURE(ParseFromStringNoSizeLimit(desc, *msg->GetRecord().GetDescribeSchemeResultSerialized().begin()));
                    if (desc.GetPath() == "/Root/Table/Stream" && desc.GetPathDescription().GetSelf().GetCreateFinished()) {
                        delayed.emplace_back(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
                break;

            default:
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const auto txId = AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson));

        if (!added) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&added](IEventHandle&) {
                return added;
            });
            runtime.DispatchEvents(opts);
        }

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        if (!delayed.size() || delayed.size() % 3) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return delayed.size() && (delayed.size() % 3 == 0);
            });
            runtime.DispatchEvents(opts);
        }

        runtime.SetObserverFunc(prevObserver);
        for (auto& ev : delayed) {
            runtime.Send(ev.Release(), 0, true);
        }

        WaitTxNotification(server, edgeActor, txId);
        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
        });
    }

    Y_UNIT_TEST(RacySplitAndDropTable) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);
        auto& runtime = *env.GetServer()->GetRuntime();

        TVector<THolder<IEventHandle>> enqueued;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NChangeExchange::TEvChangeExchange::EvEnqueueRecords) {
                enqueued.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value)
            VALUES (1, 10);
        )");

        SetSplitMergePartCountLimit(&runtime, -1);
        const auto tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);
        AsyncSplitTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds.at(0), 2);

        const auto dropTxId = AsyncDropTable(env.GetServer(), env.GetEdgeActor(), "/Root", "Table");

        runtime.SetObserverFunc(prevObserver);
        for (auto& ev : std::exchange(enqueued, {})) {
            runtime.Send(ev.Release(), 0, true);
        }

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), dropTxId);
    }

    Y_UNIT_TEST(RenameTable) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);

        THashSet<ui64> enqueued;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NChangeExchange::TEvChangeExchange::EvEnqueueRecords) {
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>()->Records) {
                    enqueued.insert(record.Order);
                }

                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        if (!enqueued) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&enqueued](IEventHandle&) {
                return bool(enqueued);
            });
            runtime.DispatchEvents(opts);
        }

        THashSet<ui64> removed;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NChangeExchange::TEvChangeExchange::EvRemoveRecords) {
                for (const auto& record : ev->Get<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>()->Records) {
                    removed.insert(record);
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterDropStream(server, "/Root", "Table", "Stream"));
        WaitTxNotification(server, edgeActor, AsyncMoveTable(server, "/Root/Table", "/Root/MovedTable"));

        if (enqueued != removed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&enqueued, &removed](IEventHandle&) {
                return enqueued == removed;
            });
            runtime.DispatchEvents(opts);
        }
    }

    void InitialScanTest(bool topicAutoPartitioning) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        auto streamDescr = WithTopicAutoPartitioning(topicAutoPartitioning, WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table", streamDescr));

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
        });

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )");

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"update":{"value":100},"key":[1]})",
            R"({"update":{"value":200},"key":[2]})",
            R"({"update":{"value":300},"key":[3]})",
        });
    }

    Y_UNIT_TEST(InitialScan_WithTopicSchemeTx) {
        InitialScanTest(false);
    }

    Y_UNIT_TEST(InitialScan_TopicAutoPartitioning) {
        InitialScanTest(true);
    }

    void IndexStream(NKikimrSchemeOp::EIndexType type, bool initialScan) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();
        InitRoot(server, edgeActor);

        const auto table = WithExtraColumn().Indexes({
            {"by_value", {"value"}, {"extra"}, type},
        });
        CreateShardedTable(server, edgeActor, "/Root", "Table", table);
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value, extra) VALUES
                (1, 10, 100), (2, 20, 200);
        )");

        auto stream = Updates(NKikimrSchemeOp::ECdcStreamFormatJson);
        if (initialScan) {
            stream = WithInitialScan(stream);
        }

        ui64 readyTxId = 0;
        auto observeReady = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.HasAlterCdcStream() && tx.GetAlterCdcStream().HasGetReady()) {
                    readyTxId = ev->Get()->Record.GetTxId();
                }
            }
        });

        const auto txId = AsyncAlterAddStream(server, "/Root/Table/by_value", "indexImplTable", stream);
        WaitTxNotification(server, edgeActor, txId);

        const TString streamPath = "/Root/Table/by_value/indexImplTable/Stream";
        TVector<TString> expected;
        if (initialScan) {
            expected = {
                R"({"update":{"extra":100},"key":[10,1]})",
                R"({"update":{"extra":200},"key":[20,2]})",
            };
            WaitForContent(server, edgeActor, streamPath, expected);
            WaitFor(runtime, [&] { return readyTxId != 0; }, "automatic index scan completion");
            WaitTxNotification(server, edgeActor, readyTxId);
        }

        const auto schemeShard = ResolveTableId(server, edgeActor, "/Root/Table").PathId.OwnerId;
        TestDescribeResult(DescribePrivatePath(runtime, schemeShard, streamPath), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        ExecSQL(server, edgeActor, "UPDATE `/Root/Table` SET extra = 101 WHERE key = 1;");
        ExecSQL(server, edgeActor, "UPDATE `/Root/Table` SET value = 100 WHERE key = 1;");
        ExecSQL(server, edgeActor, "DELETE FROM `/Root/Table` WHERE key = 2;");
        ExecSQL(server, edgeActor, "INSERT INTO `/Root/Table` (key, value, extra) VALUES (3, 30, 300);");

        // Ordinary CDC emits only changes after stream creation; the scan adds
        // the two snapshot records before these same updates and erases.
        // Updating a covered column replaces the index row with an erase/upsert.
        expected.insert(expected.end(), {
            R"({"erase":{},"key":[10,1]})",
            R"({"update":{"extra":101},"key":[10,1]})",
            R"({"erase":{},"key":[10,1]})",
            R"({"update":{"extra":101},"key":[100,1]})",
            R"({"erase":{},"key":[20,2]})",
            R"({"update":{"extra":300},"key":[30,3]})",
        });
        WaitForContent(server, edgeActor, streamPath, expected);
    }

    Y_UNIT_TEST_TWIN(GlobalIndexStream, InitialScan) {
        IndexStream(NKikimrSchemeOp::EIndexTypeGlobal, InitialScan);
    }

    Y_UNIT_TEST_TWIN(UniqueIndexStream, InitialScan) {
        IndexStream(NKikimrSchemeOp::EIndexTypeGlobalUnique, InitialScan);
    }

    void InitialScanTopicSplitRecovery(bool topicAutoPartitioning, bool rebootPq, bool pauseAutoPartitioning = false, bool delayedPrepared = false) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );
        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10), (2, 20), (3, 30);
        )");

        std::vector<std::unique_ptr<IEventHandle>> scans;
        auto blockScans = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanRequest>([&](auto& ev) {
            scans.emplace_back(ev.Release());
        });
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithTopicAutoPartitioning(topicAutoPartitioning,
                WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson)))));
        WaitFor(runtime, [&]{ return !scans.empty(); }, "initial scan request");
        const auto schemeShard = scans.front()->Get<TEvDataShard::TEvCdcStreamScanRequest>()
            ->Record.GetTablePathId().GetOwnerId();

        if (pauseAutoPartitioning) {
            constexpr ui64 pauseTxId = 99999;
            AsyncSend(runtime, schemeShard, InternalTransaction(AlterPQGroupRequest(pauseTxId, "/Root/Table/Stream", R"(
                Name: "streamImpl"
                PQTabletConfig {
                    PartitionConfig {}
                    PartitionStrategy { PartitionStrategyType: PAUSED }
                }
            )")));
            TestModificationResults(runtime, pauseTxId, {NKikimrScheme::StatusAccepted});
            WaitTxNotification(server, edgeActor, pauseTxId);
        }

        auto checkDisabledScaling = [&] {
            const auto topic = GetTopicDescription(runtime, edgeActor, "/Root/Table/Stream");
            auto request = MakeHolder<TEvPQ::TEvPartitionScaleStatusChanged>(0, NKikimrPQ::EScaleStatus::NEED_SPLIT);
            request->Record.SetSplitBoundary("a");
            runtime.SendToPipe(topic.GetBalancerTabletID(), edgeActor, request.Release(), 0, GetPipeConfigWithRetries());
            runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(GetTopicDescription(runtime, edgeActor, "/Root/Table/Stream").PartitionsSize(), 1);
        };
        if (!topicAutoPartitioning) {
            checkDisabledScaling();
        }

        constexpr ui64 splitTxId = 100000;
        THashSet<ui64> preparedTablets;
        ui64 minStep = 0;
        TActorId schemeShardActor;
        std::unique_ptr<IEventHandle> duplicatePrepared;
        auto observePrepared = runtime.AddObserver<TEvPersQueue::TEvProposeTransactionResult>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxId() == splitTxId && record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::PREPARED) {
                preparedTablets.insert(record.GetOrigin());
                minStep = Max(minStep, record.GetMinStep());
                schemeShardActor = ev->Recipient;
                if (delayedPrepared && !duplicatePrepared) {
                    auto duplicate = MakeHolder<TEvPersQueue::TEvProposeTransactionResult>();
                    duplicate->Record.CopyFrom(record);
                    duplicatePrepared = std::make_unique<IEventHandle>(ev->Recipient, ev->Sender, duplicate.Release());
                }
            }
        });
        std::vector<std::unique_ptr<IEventHandle>> plans;
        TActorId initialProposer;
        auto blockPlans = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>([&](auto& ev) {
            if (ev->Get()->Record.GetTransaction().GetTxId() == splitTxId) {
                if (!initialProposer) {
                    initialProposer = ev->Sender;
                }
                plans.emplace_back(ev.Release());
            }
        });

        std::unique_ptr<IEventHandle> proposeProgress;
        bool heldProposeProgress = false;
        auto delayProgress = runtime.AddObserver<NSchemeShard::TEvPrivate::TEvProgressOperation>([&](auto& ev) {
            if (delayedPrepared && !heldProposeProgress && schemeShardActor
                    && ev->Recipient == schemeShardActor && ev->Get()->TxId == splitTxId) {
                heldProposeProgress = true;
                proposeProgress.reset(ev.Release());
            }
        });
        bool splitCompleted = false;
        auto observeCompletion = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == splitTxId) {
                splitCompleted = true;
            }
        });

        AsyncSend(runtime, schemeShard, InternalTransaction(AlterPQGroupRequest(splitTxId, "/Root/Table/Stream", R"(
            Name: "streamImpl"
            Split {
                Partition: 0
                SplitBoundary: 'a'
            }
        )")));
        TestModificationResults(runtime, splitTxId, {topicAutoPartitioning
            ? NKikimrScheme::StatusAccepted : NKikimrScheme::StatusInvalidParameter});

        if (delayedPrepared) {
            WaitFor(runtime, [&]{ return bool(proposeProgress); }, "Propose state before its first progress event");
            UNIT_ASSERT(duplicatePrepared);
            UNIT_ASSERT(plans.empty());
            const auto notifyEdge = runtime.AllocateEdgeActor();
            runtime.SendToPipe(schemeShard, notifyEdge,
                new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(splitTxId), 0, GetPipeConfigWithRetries());
            runtime.Send(duplicatePrepared.release(), 0, true);
            runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT_C(!splitCompleted, "Split completed after a duplicate PREPARED, before any coordinator proposal");
            UNIT_ASSERT(plans.empty());
            delayProgress.Remove();
            runtime.Send(proposeProgress.release(), 0, true);
        }
        delayProgress.Remove();

        if (topicAutoPartitioning) {
            WaitFor(runtime, [&]{ return !plans.empty(); }, "split waiting for coordinator");
            UNIT_ASSERT_C(!preparedTablets.empty(), "The split must prepare real PQ config transactions");
            UNIT_ASSERT_C(minStep > 0, "Prepared PQ participants must constrain the plan step");
        } else {
            UNIT_ASSERT(preparedTablets.empty());
            UNIT_ASSERT(plans.empty());
            UNIT_ASSERT_VALUES_EQUAL(GetTopicDescription(runtime, edgeActor, "/Root/Table/Stream").PartitionsSize(), 1);
        }

        ui32 enqueued = 0;
        auto observeEnqueued = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>([&](auto&) {
            ++enqueued;
        });
        blockScans.Remove();
        for (auto& ev : scans) {
            runtime.Send(ev.release(), 0, true);
        }
        WaitFor(runtime, [&]{ return enqueued > 0; }, "scan produces CDC records");

        // Lose the outgoing proposal and recover from persisted SchemeShard state.
        plans.clear();
        if (rebootPq) {
            const auto participants = preparedTablets;
            for (ui64 tablet : participants) {
                RebootTablet(runtime, tablet, edgeActor);
            }
        }
        RebootTablet(runtime, schemeShard, edgeActor);
        IEventHandle* recoveredPlan = nullptr;
        if (topicAutoPartitioning) {
            WaitFor(runtime, [&] {
                for (const auto& plan : plans) {
                    if (plan->Sender != initialProposer) {
                        recoveredPlan = plan.get();
                        return true;
                    }
                }
                return false;
            }, "split proposal from the recovered SchemeShard actor");
            const auto& proposal = recoveredPlan->Get<TEvTxProxy::TEvProposeTransaction>()->Record.GetTransaction();
            UNIT_ASSERT_C(proposal.GetMinStep() >= minStep, "Recovery must preserve the prepared minimum step");
            THashSet<ui64> affected;
            for (const auto& entry : proposal.GetAffectedSet()) {
                affected.insert(entry.GetTabletId());
            }
            UNIT_ASSERT(affected.contains(schemeShard));
            for (ui64 tablet : preparedTablets) {
                UNIT_ASSERT_C(affected.contains(tablet), "A prepared PQ tablet was omitted from the recovered plan");
            }
        }
        blockPlans.Remove();
        for (auto& ev : plans) {
            // An old actor's delayed proposal must not rescue a broken recovery path.
            if (ev->Sender != initialProposer) {
                runtime.Send(ev.release(), 0, true);
            }
        }
        if (topicAutoPartitioning) {
            WaitTxNotification(server, edgeActor, splitTxId);
        }

        WaitForUnorderedRecords(runtime, edgeActor, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
        });
        // CDC hashes the JSON key, then the topic chooser hashes that partition key.
        // These updates route to opposite children of the 'a' boundary.
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, 11), (8, 80);
        )");
        WaitForUnorderedRecords(runtime, edgeActor, {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"update":{"value":11},"key":[1]})",
            R"({"update":{"value":80},"key":[8]})",
        });
        UNIT_ASSERT_VALUES_EQUAL(GetTopicDescription(runtime, edgeActor, "/Root/Table/Stream").PartitionsSize(),
            topicAutoPartitioning ? 3 : 1);
        if (topicAutoPartitioning) {
            UNIT_ASSERT_C(!GetRecords(runtime, edgeActor, "/Root/Table/Stream", 1).empty(), "Left child must serve CDC records");
            UNIT_ASSERT_C(!GetRecords(runtime, edgeActor, "/Root/Table/Stream", 2).empty(), "Right child must serve CDC records");
        }
        if (!topicAutoPartitioning) {
            checkDisabledScaling();
        }
        for (ui32 attempt = 0; attempt < 100; ++attempt) {
            const auto describe = DescribePrivatePath(runtime, schemeShard, "/Root/Table/Stream");
            UNIT_ASSERT_VALUES_EQUAL(describe.GetStatus(), NKikimrScheme::StatusSuccess);
            UNIT_ASSERT(describe.GetPathDescription().HasCdcStreamDescription());
            if (describe.GetPathDescription().GetCdcStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady) {
                return;
            }
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Initial scan did not complete after recovery");
    }

    Y_UNIT_TEST(InitialScanTopicSplitAfterSchemeShardRecovery) {
        InitialScanTopicSplitRecovery(true, false);
    }

    Y_UNIT_TEST(InitialScanTopicSplitAfterParticipantRecovery) {
        InitialScanTopicSplitRecovery(true, true);
    }

    Y_UNIT_TEST(InitialScanTopicSplitDisabledAfterRecovery) {
        InitialScanTopicSplitRecovery(false, false);
    }

    Y_UNIT_TEST(InitialScanTopicSplitPausedAfterRecovery) {
        InitialScanTopicSplitRecovery(true, true, true);
    }

    Y_UNIT_TEST(InitialScanTopicSplitDelayedPreparedBeforePropose) {
        InitialScanTopicSplitRecovery(true, false, false, true);
    }

    Y_UNIT_TEST(InitialScanDebezium) {
        TTestTopicEnv env(SimpleTable(), KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson, "UnusedStream"));
        auto& client = env.GetClient();

        // Populate data
        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        // add a stream with initial scan
        WaitTxNotification(env.GetServer(), env.GetEdgeActor(), AsyncAlterAddStream(env.GetServer(), "/Root", "Table",
            WithInitialScan(NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatDebeziumJson))));

        // add consumer
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .BeginAddConsumer("user").EndAddConsumer()).ExtractValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }

        // create reader
        auto reader = client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .AppendTopics(std::string{"/Root/Table/Stream"})
            .ConsumerName("user")
        );

        // Wait for initial scan records
        TopicRunner::WaitForContent(reader.get(), {
            {DebeziumBody("r", nullptr, R"({"key":1,"value":10})", true), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("r", nullptr, R"({"key":2,"value":20})", true), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("r", nullptr, R"({"key":3,"value":30})", true), {{"__key", R"({"payload":{"key":3}})"}}},
        });

        // Perform update after initial scan
        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300),
            (4, 400);
        )");

        // Wait for update records
        TopicRunner::WaitForContent(reader.get(), {
            {DebeziumBody("u", R"({"key":1,"value":10})", R"({"key":1,"value":100})"), {{"__key", R"({"payload":{"key":1}})"}}},
            {DebeziumBody("u", R"({"key":2,"value":20})", R"({"key":2,"value":200})"), {{"__key", R"({"payload":{"key":2}})"}}},
            {DebeziumBody("u", R"({"key":3,"value":30})", R"({"key":3,"value":300})"), {{"__key", R"({"payload":{"key":3}})"}}},
            {DebeziumBody("c", nullptr, R"({"key":4,"value":400})"), {{"__key", R"({"payload":{"key":4}})"}}},
        });
    }

    Y_UNIT_TEST(InitialScanRacyCompleteAndRequest) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        std::unique_ptr<IEventHandle> doneResponse;
        auto blockDone = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanResponse>(
            [&](TEvDataShard::TEvCdcStreamScanResponse::TPtr& ev) {
                if (ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                    doneResponse.reset(ev.Release());
                }
            }
        );

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));
        WaitFor(runtime, [&]{ return bool(doneResponse); }, "doneResponse");
        blockDone.Remove();

        bool done = false;
        auto waitDone = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanResponse>(
            [&](TEvDataShard::TEvCdcStreamScanResponse::TPtr& ev) {
                if (ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                    done = true;
                }
            }
        );

        const auto& record = doneResponse->Get<TEvDataShard::TEvCdcStreamScanResponse>()->Record;
        RebootTablet(runtime, record.GetTablePathId().GetOwnerId(), edgeActor);
        WaitFor(runtime, [&]{ return done; }, "done");
    }

    void InitialScanRetry(bool queued) {
        using TEvResourceBroker = NResourceBroker::TEvResourceBroker;

        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10), (2, 20);");
        const auto shard = GetTableShards(server, edgeActor, "/Root/Table").at(0);
        const auto schemeShard = ResolveTableId(server, edgeActor, "/Root/Table").PathId.OwnerId;

        ui64 scanTaskId = 0;
        TActorId scanExecutor;
        auto observeTask = runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](auto& ev) {
            if (ev->Get()->Task.Type == runtime.GetAppData().DataShardConfig.GetCdcInitialScanTaskName()) {
                scanTaskId = ev->Get()->Task.TaskId;
                scanExecutor = ev->Sender;
            }
        });
        THolder<IEventHandle> blockedStart;
        auto blockStart = runtime.AddObserver<TEvResourceBroker::TEvResourceAllocated>([&](auto& ev) {
            if (queued && scanTaskId && ev->Get()->TaskId == scanTaskId && ev->GetRecipientRewrite() == scanExecutor) {
                blockedStart.Reset(ev.Release());
            }
        });
        TBlockEvents<NTabletFlatExecutor::NOps::TEvResult> blockFinish(runtime, [&](auto& ev) {
            // Client scan serials are even; system scans (e.g. compactions) are odd.
            return !queued && !(ev->Get()->Serial & 1) && ev->GetRecipientRewrite() == scanExecutor;
        });
        // The obsolete SchemeShard must not finalize the stream before its restart.
        TBlockEvents<TEvDataShard::TEvCdcStreamScanResponse> blockDone(runtime, [&](auto& ev) {
            return ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));
        runtime.WaitFor("paused initial scan", [&] {
            return queued ? bool(blockedStart) : !blockFinish.empty();
        });

        TestDescribeResult(DescribePrivatePath(runtime, schemeShard, "/Root/Table/Stream"), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateScan),
            NLs::StreamInitialScanProgress(1, 0),
        });

        bool retrySeen = false;
        TActorId requester;
        auto observeRetry = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanRequest>([&](auto& ev) {
            retrySeen = true;
            requester = ev->Sender;
        });
        RebootTablet(runtime, schemeShard, edgeActor);
        runtime.WaitFor("initial scan retry after SchemeShard restart", [&] { return retrySeen; });
        // A request handled while queued or after scanner exit must update the subscriber.
        // The counter request is a mailbox barrier before releasing the held scan event.
        GetAppCounters(runtime, shard);
        observeRetry.Remove();

        ui64 readyTxId = 0;
        auto observeReady = runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            for (const auto& tx : ev->Get()->Record.GetTransaction()) {
                if (tx.HasAlterCdcStream() && tx.GetAlterCdcStream().HasGetReady()) {
                    readyTxId = ev->Get()->Record.GetTxId();
                }
            }
        });
        bool done = false;
        auto observeDone = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanResponse>([&](auto& ev) {
            if (ev->Recipient == requester &&
                ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE)
            {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStats().GetRowsProcessed(), 2);
                UNIT_ASSERT(ev->Get()->Record.GetStats().GetBytesProcessed() > 0);
                done = true;
            }
        });
        blockDone.Stop(); // discard any response addressed to the old SchemeShard
        blockStart.Remove();
        if (blockedStart) {
            runtime.Send(blockedStart.Release(), 0, true);
        }
        blockFinish.Stop().Unblock();
        runtime.WaitFor("completion addressed to restarted SchemeShard", [&] { return done; }, TDuration::Seconds(10));

        runtime.WaitFor("initial scan finalization", [&] { return readyTxId; }, TDuration::Seconds(10));
        WaitTxNotification(server, edgeActor, readyTxId);
        TestDescribeResult(DescribePrivatePath(runtime, schemeShard, "/Root/Table/Stream"), {
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });
        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(InitialScanRetryWhileQueued) {
        InitialScanRetry(true);
    }

    Y_UNIT_TEST(InitialScanRetryAfterScannerExit) {
        InitialScanRetry(false);
    }

    // https://github.com/ydb-platform/ydb/issues/18806
    // A storage error inside the initial scan must not be reported as a completed scan.
    Y_UNIT_TEST(InitialScanStorageError) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        // move rows out of the memtable, so the scan has to load pages
        const auto shards = GetTableShards(server, edgeActor, "/Root/Table");
        CompactTable(runtime, shards.at(0), ResolveTableId(server, edgeActor, "/Root/Table"), false);

        bool scanStarted = false;
        ui32 failedLoads = 0;
        TVector<NKikimrTxDataShard::TEvCdcStreamScanResponse::EStatus> responses;
        auto observer = runtime.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TEvDataShard::EvCdcStreamScanRequest:
                scanStarted = true;
                break;
            case TEvDataShard::EvCdcStreamScanResponse:
                responses.push_back(ev->Get<TEvDataShard::TEvCdcStreamScanResponse>()->Record.GetStatus());
                break;
            case NSharedCache::TEvResult::EventType:
                // fail the first page load of the scan (e.g. NODATA from a degraded group)
                if (scanStarted && !failedLoads && runtime.FindActorName(ev->GetRecipientRewrite()) == "TABLET_OPS_HOST_A") {
                    auto* msg = ev->Get<NSharedCache::TEvResult>();
                    ev = IEventHandle::Create(ev->Recipient, ev->Sender,
                        NActors::NewEvent<NSharedCache::TEvResult>(msg->PageCollection, NKikimrProto::NODATA, msg->Cookie),
                        0, ev->Cookie);
                    ++failedLoads;
                }
                break;
            }
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));
        WaitFor(runtime, [&]{
            return failedLoads && Find(responses, NKikimrTxDataShard::TEvCdcStreamScanResponse::ABORTED) != responses.end();
        }, "aborted scan");
        observer.Remove();

        // a marker row written after the changefeed is ready
        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (4, 40);");

        // the resumed scan and the marker can be written in any order
        TVector<TString> records;
        for (int i = 0; i < 60; ++i) {
            records.clear();
            for (const auto& [_, data] : GetRecords(runtime, edgeActor, "/Root/Table/Stream", 0)) {
                records.push_back(data);
            }
            if (records.size() >= 4) {
                break;
            }
            SimulateSleep(server, TDuration::Seconds(1));
        }

        UNIT_ASSERT_VALUES_EQUAL_C(records.size(), 4, "initial scan rows lost: " << JoinSeq(" ", records));
        for (const auto* key : {"[1]", "[2]", "[3]", "[4]"}) {
            UNIT_ASSERT_C(AnyOf(records, [&](const auto& r) { return r.Contains(key); }),
                "missing key " << key << ": " << JoinSeq(" ", records));
        }
    }

    Y_UNIT_TEST(InitialScanUpdatedRows) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        TVector<THolder<IEventHandle>> delayed;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::EvCdcStreamScanRequest) {
                delayed.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        if (delayed.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return !delayed.empty();
            });
            runtime.DispatchEvents(opts);
        }

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (4, 40);
        )");

        ExecSQL(server, edgeActor, R"(
            DELETE FROM `/Root/Table` WHERE key = 2;
        )");

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":100},"key":[1]})",
            R"({"update":{"value":40},"key":[4]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"erase":{},"key":[2]})",
        });

        runtime.SetObserverFunc(prevObserver);
        for (auto& ev : std::exchange(delayed, TVector<THolder<IEventHandle>>())) {
            runtime.Send(ev.Release(), 0, true);
        }

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":100},"key":[1]})",
            R"({"update":{"value":40},"key":[4]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"erase":{},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
        });
    }

    class TConcurrentScanQueries {
    public:
        explicit TConcurrentScanQueries(TServer::TPtr server)
            : Runtime(*server->GetRuntime())
            , Session(CreateSessionRPC(Runtime, "/Root"))
            , QueryEdge(Runtime.AllocateEdgeActor())
        {
            const TVector<TString> views = {"", " VIEW by_value", " VIEW by_other", " VIEW by_both"};
            for (const auto& view : views) {
                const TString sql = "SELECT key, value, other FROM `/Root/Table`" + view + " ORDER BY key;";
                auto query = PrepareQuery(sql);
                Reads.push_back(std::move(query));
            }

            for (const auto operation : WriteOrder) {
                const auto sql = WriteSql(operation);
                auto query = PrepareQuery(sql);
                Writes.push_back({operation, std::move(query)});
            }
        }

        void CheckReads() {
            for (auto& query : Reads) {
                for (const bool cached : {true, false}) {
                    const auto result = Execute(query, cached);
                    CheckResult(result);
                }
            }
        }

        void CheckWritesAndReads() {
            const bool cached = ++WriteRound % 2;

            for (auto& write : Writes) {
                Execute(write.Query, cached);
                ApplyExpectedWrite(write.Operation);
                CheckReads();
            }
        }

    private:
        enum class EWrite {
            Insert,
            Upsert,
            ChangeIndexedKeys,
            DeleteOriginalRow,
            DeleteInsertedRow,
        };

        static constexpr std::array<EWrite, 5> WriteOrder = {
            EWrite::Insert,
            EWrite::Upsert,
            EWrite::ChangeIndexedKeys,
            EWrite::DeleteOriginalRow,
            EWrite::DeleteInsertedRow,
        };

        struct TQuery {
            TString Sql;
            TString PreparedId;
        };

        struct TWriteQuery {
            EWrite Operation;
            TQuery Query;
        };

        struct TRow {
            ui32 Value;
            ui32 Other;
        };

        static TString WriteSql(EWrite operation) {
            switch (operation) {
            case EWrite::Insert:
                return "INSERT INTO `/Root/Table` (key, value, other) VALUES (4, 40, 400);";
            case EWrite::Upsert:
                return "UPSERT INTO `/Root/Table` (key, value, other) VALUES (1, 100, 1000);";
            case EWrite::ChangeIndexedKeys:
                return "UPDATE `/Root/Table` SET value = value + 1u, other = other + 1u WHERE key = 3;";
            case EWrite::DeleteOriginalRow:
                return "DELETE FROM `/Root/Table` WHERE key = 2;";
            case EWrite::DeleteInsertedRow:
                return "DELETE FROM `/Root/Table` WHERE key = 4;";
            }

            Y_ABORT("Unexpected write operation");
        }

        void ApplyExpectedWrite(EWrite operation) {
            switch (operation) {
            case EWrite::Insert:
                Expected[4] = {40, 400};
                break;
            case EWrite::Upsert:
                Expected[1] = {100, 1000};
                break;
            case EWrite::ChangeIndexedKeys:
                ++Expected[3].Value;
                ++Expected[3].Other;
                break;
            case EWrite::DeleteOriginalRow:
                Expected.erase(2);
                break;
            case EWrite::DeleteInsertedRow:
                Expected.erase(4);
                break;
            }
        }

        TQuery PrepareQuery(const TString& sql) {
            auto request = THolder(NActors::NewEvent<NKqp::TEvKqp::TEvQueryRequest>());
            auto& query = *request->Record.MutableRequest();
            query.SetSessionId(Session);
            query.SetDatabase("/Root");
            query.SetAction(NKikimrKqp::QUERY_ACTION_PREPARE);
            query.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
            query.SetQuery(sql);

            const auto response = ExecRequest(Runtime, QueryEdge, std::move(request));
            const auto& record = response->Get()->Record;
            const auto status = record.GetYdbStatus();
            UNIT_ASSERT_VALUES_EQUAL_C(status, Ydb::StatusIds::SUCCESS, record);

            const auto& id = record.GetResponse().GetPreparedQuery();
            UNIT_ASSERT(!id.empty());

            const TString preparedId = NOperationId::FormatPreparedQueryIdCompat(id);
            return {sql, preparedId};
        }

        Ydb::Table::ExecuteDataQueryResponse Submit(const TString& sql, const TString& preparedId) {
            auto request = MakeSimpleRequestRPC(sql, Session, {}, true);
            if (!preparedId.empty()) {
                request.mutable_query()->set_id(preparedId);
            }

            auto future = SendRequest(Runtime, std::move(request), "/Root");
            return AwaitResponse(Runtime, std::move(future));
        }

        Ydb::Table::ExecuteQueryResult Execute(TQuery& query, bool cached) {
            TString sql = query.Sql;
            TString preparedId;
            if (cached) {
                preparedId = query.PreparedId;
            } else {
                sql += TStringBuilder() << " -- fresh compilation " << ++QueryRound;
            }

            auto response = Submit(sql, preparedId);
            const bool staleId = response.operation().status() == Ydb::StatusIds::NOT_FOUND;
            if (cached && staleId) {
                // Reprepare invalidated ids once, as an ordinary client does.
                query = PrepareQuery(query.Sql);
                response = Submit(query.Sql, query.PreparedId);
            }

            const auto status = response.operation().status();
            const TString message = TStringBuilder() << sql << ": " << response.operation().issues();
            UNIT_ASSERT_VALUES_EQUAL_C(status, Ydb::StatusIds::SUCCESS, message);

            Ydb::Table::ExecuteQueryResult result;
            UNIT_ASSERT(response.operation().result().UnpackTo(&result));

            return result;
        }

        void CheckResult(const Ydb::Table::ExecuteQueryResult& result) const {
            UNIT_ASSERT_VALUES_EQUAL(result.result_sets_size(), 1);

            const auto& rows = result.result_sets(0).rows();
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), Expected.size());

            size_t rowIndex = 0;
            for (const auto& [key, expected] : Expected) {
                const auto& actual = rows[rowIndex++];
                UNIT_ASSERT_VALUES_EQUAL(actual.items(0).uint32_value(), key);
                UNIT_ASSERT_VALUES_EQUAL(actual.items(1).uint32_value(), expected.Value);
                UNIT_ASSERT_VALUES_EQUAL(actual.items(2).uint32_value(), expected.Other);
            }
        }

        TTestActorRuntime& Runtime;
        const TString Session;
        const TActorId QueryEdge;
        TVector<TQuery> Reads;
        TVector<TWriteQuery> Writes;
        TMap<ui32, TRow> Expected = {
            {1, {10, 100}},
            {2, {20, 200}},
            {3, {30, 300}},
            {9, {90, 900}},
        };
        ui32 QueryRound = 0;
        ui32 WriteRound = 0;
    };

    class TConcurrentCdcScans {
    public:
        enum class EScan {
            Base,
            ByValue,
            ByOther,
            ByBoth,
        };

        TConcurrentCdcScans()
            : Server(CreateServer(PortManager))
            , Runtime(*Server->GetRuntime())
            , Edge(Runtime.AllocateEdgeActor())
        {
            InitRoot(Server, Edge);
            CreateTable();
            ResolveScans();
            ObserveScans();
        }

        TServer::TPtr GetServer() const {
            return Server;
        }

        void StartAll(bool indexesFirst) {
            const std::array<EScan, 4> indexesFirstOrder = {
                EScan::ByValue,
                EScan::ByOther,
                EScan::ByBoth,
                EScan::Base,
            };
            const auto& order = indexesFirst ? indexesFirstOrder : AllScans;

            for (const auto which : order) {
                Start(which);
            }
        }

        void RunAllToFirstBatch() {
            for (auto& scan : Scans) {
                ReleaseRequests(scan);
            }

            for (auto& scan : Scans) {
                WaitPartialProgress(scan);
            }
        }

        void RecreatePaused(EScan which) {
            Start(which);

            auto& scan = GetScan(which);
            ReleaseRequests(scan);
            WaitPartialProgress(scan);
            AssertAllScanning();
        }

        void RebootSchemeShard() {
            RebootTablet(Runtime, SchemeShard(), Edge);
        }

        void RebootDataShards() {
            for (auto& scan : Scans) {
                const auto rowsBeforeReboot = scan.RowsProcessed;
                scan.Continuation.Reset();

                RebootTablet(Runtime, scan.Shard, Edge);
                WaitPartialProgress(scan);

                UNIT_ASSERT_GT(scan.RowsProcessed, rowsBeforeReboot);
            }
        }

        void Drop(EScan which) {
            auto& scan = GetScan(which);
            const auto [parent, name] = ParentAndName(scan);
            const auto txId = AsyncAlterDropStream(Server, parent, name, "Stream");
            WaitTxNotification(Server, Edge, txId);

            scan.HoldRequests = false;
            scan.Requests.clear();
            scan.Continuation.Reset();

            const auto description = Describe(scan);
            TestDescribeResult(description, {NLs::PathNotExist});
        }

        void AssertScanning(std::initializer_list<EScan> scans) {
            for (const auto which : scans) {
                const auto& scan = GetScan(which);
                AssertScanning(scan);
            }
        }

        void AssertAllScanning() {
            for (auto& scan : Scans) {
                AssertScanning(scan);
            }
        }

        void Finish(EScan which) {
            auto& scan = GetScan(which);
            scan.PauseProgress = false;
            Runtime.Send(scan.Continuation.Release(), 0, true);

            const auto hasDoneResponse = [&] { return scan.Done; };
            WaitFor(Runtime, hasDoneResponse, "scan DONE response");

            const auto isReady = [&] {
                const auto description = Describe(scan);
                const auto state = description.GetPathDescription().GetCdcStreamDescription().GetState();
                return state == NKikimrSchemeOp::ECdcStreamStateReady;
            };
            WaitFor(Runtime, isReady, "independent GetReady");

            CheckRecords(which);
        }

    private:
        static constexpr std::array<EScan, 4> AllScans = {
            EScan::Base,
            EScan::ByValue,
            EScan::ByOther,
            EScan::ByBoth,
        };

        struct TScan {
            explicit TScan(const TString& path)
                : Path(path)
            {}

            TString Path;
            TPathId TableId;
            TPathId StreamId;
            ui64 Shard = 0;
            ui64 RowsProcessed = 0;
            bool HoldRequests = true;
            bool PauseProgress = true;
            bool Done = false;
            TVector<THolder<IEventHandle>> Requests;
            THolder<IEventHandle> Continuation;
        };

        struct TRequiredRecord {
            TString Key;
            TString Action;

            bool Matches(const TString& data) const {
                const bool hasKey = data.Contains(Key);
                const bool hasAction = data.Contains(Action);
                return hasKey && hasAction;
            }
        };

        static TServer::TPtr CreateServer(TPortManager& portManager) {
            const auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetEnableChangefeedInitialScan(true)
                .SetEnableChangefeedsOnIndexTables(true);

            // The default broker admits two CDC scanners per node. Four slots
            // let this test pause all four after actual persisted progress.
            auto& broker = *settings.AppConfig->MutableResourceBrokerConfig();
            broker = NResourceBroker::MakeDefaultConfig();
            for (auto& queue : *broker.MutableQueues()) {
                if (queue.GetName() == "queue_cdc_initial_scan") {
                    queue.MutableLimit()->SetCpu(AllScans.size());
                }
            }

            return new TServer(settings);
        }

        void CreateTable() {
            const auto options = TShardedTableOptions()
                .Columns({
                    {"key", "Uint32", true, false},
                    {"value", "Uint32", false, false},
                    {"other", "Uint32", false, false},
                })
                .Indexes({
                    {"by_value", {"value"}},
                    {"by_other", {"other"}},
                    {"by_both", {"value", "other"}},
                });
            CreateShardedTable(Server, Edge, "/Root", "Table", options);

            const TString initialData = R"(
                UPSERT INTO `/Root/Table` (key, value, other) VALUES
                    (1, 10, 100), (2, 20, 200), (3, 30, 300), (9, 90, 900);
            )";
            ExecSQL(Server, Edge, initialData);
        }

        void ResolveScans() {
            const TVector<TString> paths = {
                "/Root/Table",
                "/Root/Table/by_value/indexImplTable",
                "/Root/Table/by_other/indexImplTable",
                "/Root/Table/by_both/indexImplTable",
            };

            for (const auto& path : paths) {
                auto& scan = Scans.emplace_back(path);
                scan.TableId = ResolveTableId(Server, Edge, path).PathId;

                const auto shards = GetTableShards(Server, Edge, path);
                UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
                scan.Shard = shards.front();
            }
        }

        void ObserveScans() {
            using TScanRequest = TEvDataShard::TEvCdcStreamScanRequest;
            using TScanResponse = TEvDataShard::TEvCdcStreamScanResponse;

            RequestObserver = Runtime.AddObserver<TScanRequest>([this](auto& ev) {
                HandleScanRequest(ev);
            });

            ContinuationObserver = Runtime.AddObserver([this](IEventHandle::TPtr& ev) {
                HandleScanContinuation(ev);
            });

            ResponseObserver = Runtime.AddObserver<TScanResponse>([this](auto& ev) {
                HandleScanResponse(ev);
            });
        }

        void HandleScanRequest(TEvDataShard::TEvCdcStreamScanRequest::TPtr& ev) {
            auto& record = ev->Get()->Record;
            record.MutableLimits()->SetBatchMaxRows(1);
            const auto tableId = TPathId::FromProto(record.GetTablePathId());
            auto& scan = FindScan(tableId);
            scan.StreamId = TPathId::FromProto(record.GetStreamPathId());
            ShardActors[ev->GetRecipientRewrite()] = tableId;

            if (scan.HoldRequests) {
                scan.Requests.emplace_back(ev.Release());
            }
        }

        void HandleScanContinuation(IEventHandle::TPtr& ev) {
            // Observe the private event without exposing DataShard internals.
            if (!ev->GetTypeName().EndsWith("::TEvCdcStreamScanContinue")) {
                return;
            }

            const auto actor = ShardActors.find(ev->Sender);
            if (actor == ShardActors.end()) {
                return;
            }

            auto& scan = FindScan(actor->second);
            auto* shard = dynamic_cast<TDataShard*>(Runtime.FindActor(ev->Sender));
            UNIT_ASSERT(shard);

            const auto* progress = shard->GetCdcStreamScanManager().Get(scan.StreamId);
            if (!progress || progress->ActorId != ev->Recipient) {
                return;
            }

            UNIT_ASSERT(progress->LastKey);
            scan.RowsProcessed = progress->Stats.RowsProcessed;

            if (scan.PauseProgress) {
                scan.Continuation.Reset(ev.Release());
            }
        }

        void HandleScanResponse(TEvDataShard::TEvCdcStreamScanResponse::TPtr& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                const auto tableId = TPathId::FromProto(record.GetTablePathId());
                FindScan(tableId).Done = true;
            }
        }

        TScan& GetScan(EScan which) {
            return Scans.at(static_cast<size_t>(which));
        }

        TScan& FindScan(const TPathId& tableId) {
            for (auto& scan : Scans) {
                if (scan.TableId == tableId) {
                    return scan;
                }
            }

            Y_ABORT("Unknown scan table");
        }

        ui64 SchemeShard() const {
            return Scans.front().TableId.OwnerId;
        }

        static std::pair<TString, TString> ParentAndName(const TScan& scan) {
            const auto slash = scan.Path.rfind('/');
            return {scan.Path.substr(0, slash), scan.Path.substr(slash + 1)};
        }

        NKikimrScheme::TEvDescribeSchemeResult Describe(const TScan& scan) {
            const TString path = scan.Path + "/Stream";
            return DescribePrivatePath(Runtime, SchemeShard(), path);
        }

        void AssertScanning(const TScan& scan) {
            const auto description = Describe(scan);
            const auto state = NKikimrSchemeOp::ECdcStreamStateScan;
            const auto expectedState = NLs::StreamState(state);
            const auto expectedProgress = NLs::StreamInitialScanProgress(1, 0);

            TestDescribeResult(description, {expectedState, expectedProgress});
        }

        void Start(EScan which) {
            auto& scan = GetScan(which);
            scan.HoldRequests = true;
            scan.Done = false;
            scan.Requests.clear();
            scan.Continuation.Reset();
            scan.RowsProcessed = 0;

            const auto [parent, name] = ParentAndName(scan);
            const auto updates = Updates(NKikimrSchemeOp::ECdcStreamFormatJson);
            const auto stream = WithInitialScan(updates);
            const auto txId = AsyncAlterAddStream(Server, parent, name, stream);
            WaitTxNotification(Server, Edge, txId);

            const auto hasRequest = [&] { return !scan.Requests.empty(); };
            WaitFor(Runtime, hasRequest, "scan request");
            AssertScanning(scan);
        }

        void ReleaseRequests(TScan& scan) {
            scan.HoldRequests = false;

            for (auto& ev : std::exchange(scan.Requests, {})) {
                Runtime.Send(ev.Release(), 0, true);
            }
        }

        void WaitPartialProgress(TScan& scan) {
            const TString message = TStringBuilder() << "persisted scan batch: " << scan.Path;
            const auto hasContinuation = [&] { return bool(scan.Continuation); };
            WaitFor(Runtime, hasContinuation, message);

            UNIT_ASSERT_GT(scan.RowsProcessed, 0);
            UNIT_ASSERT(!scan.Done);
            AssertScanning(scan);
        }

        static TVector<TRequiredRecord> RequiredRecords(EScan which) {
            switch (which) {
            case EScan::Base:
                return {
                    {"\"key\":[9]", "\"value\":90"},
                    {"\"key\":[1]", "\"value\":10"},
                    {"\"key\":[1]", "\"value\":100"},
                    {"\"key\":[2]", "\"erase\":{}"},
                    {"\"key\":[3]", "\"value\":31"},
                };
            case EScan::ByValue:
                return {
                    {"\"key\":[90,9]", "\"update\":"},
                    {"\"key\":[10,1]", "\"erase\":{}"},
                    {"\"key\":[100,1]", "\"update\":"},
                    {"\"key\":[20,2]", "\"erase\":{}"},
                    {"\"key\":[31,3]", "\"update\":"},
                };
            case EScan::ByOther:
                return {{"\"key\":[900,9]", "\"update\":"}};
            case EScan::ByBoth:
                return {
                    {"\"key\":[90,900,9]", "\"update\":"},
                    {"\"key\":[10,100,1]", "\"erase\":{}"},
                    {"\"key\":[100,1000,1]", "\"update\":"},
                    {"\"key\":[20,200,2]", "\"erase\":{}"},
                    {"\"key\":[31,301,3]", "\"update\":"},
                };
            }

            Y_ABORT("Unexpected scan");
        }

        static bool ContainsRecords(
            const TVector<std::pair<TString, TString>>& records,
            const TVector<TRequiredRecord>& required)
        {
            for (const auto& expected : required) {
                bool found = false;
                for (const auto& record : records) {
                    if (expected.Matches(record.second)) {
                        found = true;
                        break;
                    }
                }

                if (!found) {
                    return false;
                }
            }

            return true;
        }

        void CheckRecords(EScan which) {
            const auto& scan = GetScan(which);
            const TString path = scan.Path + "/Stream";
            const auto required = RequiredRecords(which);
            const auto hasRecords = [&] {
                const auto records = GetRecords(Runtime, Edge, path, 0);
                return ContainsRecords(records, required);
            };

            // Check the snapshot, old/new index keys, and erases made while paused.
            WaitFor(Runtime, hasRecords, "snapshot, indexed-key changes and deletes in stream");
        }

        TPortManager PortManager;
        TServer::TPtr Server;
        TTestActorRuntime& Runtime;
        const TActorId Edge;
        TVector<TScan> Scans;
        THashMap<TActorId, TPathId> ShardActors;
        TTestActorRuntime::TEventObserverHolder RequestObserver;
        TTestActorRuntime::TEventObserverHolder ContinuationObserver;
        TTestActorRuntime::TEventObserverHolder ResponseObserver;
    };

    Y_UNIT_TEST_TWIN(InitialScanConcurrentIndexes, BaseFinishesFirst) {
        using EScan = TConcurrentCdcScans::EScan;

        TConcurrentCdcScans scans;
        TConcurrentScanQueries queries(scans.GetServer());
        queries.CheckReads();

        // Exercise starting the base scan both before and after the indexes.
        const bool indexesStartFirst = BaseFinishesFirst;
        scans.StartAll(indexesStartFirst);
        scans.RunAllToFirstBatch();
        queries.CheckWritesAndReads();

        // Recover all four snapshots and require each scanner to advance again.
        scans.RebootSchemeShard();
        scans.RebootDataShards();
        queries.CheckWritesAndReads();

        scans.Drop(EScan::ByOther);
        scans.AssertScanning({EScan::Base, EScan::ByValue, EScan::ByBoth});
        queries.CheckWritesAndReads();

        // Reuse the dropped scan's lock/snapshot while the others stay paused.
        scans.RecreatePaused(EScan::ByOther);
        scans.RebootSchemeShard();
        scans.AssertAllScanning();
        queries.CheckWritesAndReads();

        const EScan first = BaseFinishesFirst ? EScan::Base : EScan::ByValue;
        const EScan second = BaseFinishesFirst ? EScan::ByValue : EScan::Base;

        scans.Finish(first);
        scans.AssertScanning({second, EScan::ByBoth});
        queries.CheckWritesAndReads();

        scans.Finish(second);
        scans.AssertScanning({EScan::ByBoth});
        queries.CheckWritesAndReads();

        scans.Finish(EScan::ByBoth);
        queries.CheckWritesAndReads();

        scans.Finish(EScan::ByOther);
        scans.RebootSchemeShard();
        queries.CheckWritesAndReads();
    }

    using TOperation = NKikimrDataEvents::TEvWrite::TOperation;

    void CheckImagePrechargeColumnFamily(TOperation::EOperationType operation, bool separateFamily, bool limitMemory = false) {
        const bool erase = operation == TOperation::OPERATION_DELETE;
        const bool replace = operation == TOperation::OPERATION_REPLACE;
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableDataShardVolatileTransactions(erase);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        InitRoot(server, sender);

        // One row per page in each family. Only the placement of metadata differs.
        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        const auto opts = SimpleTable()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false},
                {"metadata", "Json", false, false, separateFamily ? "compressed" : "default"},
            })
            .Families({
                {.Name = "default", .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4},
                {.Name = "compressed", .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4},
            })
            .Policy(policy.Get())
            .ExecutorCacheSize(1);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "Table", opts);
        const ui64 shard = shards.at(0);

        constexpr TStringBuf metadata = R"({"v":1})";
        const TStringBuf newMetadata = replace ? "null" : metadata;
        std::vector<TCell> initialCells;
        std::vector<TCell> updatedCells;
        TVector<TString> expected;
        for (ui32 key = 1; key <= 32; ++key) {
            initialCells.push_back(TCell::Make(key));
            initialCells.push_back(TCell::Make(key * 10));
            initialCells.emplace_back(metadata.data(), metadata.size());
            updatedCells.push_back(TCell::Make(key));
            if (erase) {
                expected.push_back(TStringBuilder()
                    << R"({"key":[)" << key << R"(],"erase":{},"ts":"***",)"
                    << R"("oldImage":{"value":)" << key * 10 << R"(,"metadata":)" << metadata << "}}");
            } else {
                updatedCells.push_back(TCell::Make(key * 100));
                expected.push_back(TStringBuilder()
                    << R"({"key":[)" << key << R"(],")" << (replace ? "reset" : "update") << R"(":{},"ts":"***",)"
                    << R"("oldImage":{"value":)" << key * 10 << R"(,"metadata":)" << metadata << "},"
                    << R"("newImage":{"value":)" << key * 100 << R"(,"metadata":)" << newMetadata << "}}");
            }
        }
        if (operation == TOperation::OPERATION_UPDATE) {
            // A missing key after the first image fault must not produce a change record.
            updatedCells.push_back(TCell::Make(33u));
            updatedCells.push_back(TCell::Make(3300u));
        }
        Upsert(runtime, sender, shard, tableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            {1, 2, 3}, initialCells);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, tableId).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            WithVirtualTimestamps(NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", false, false))));
        const auto currentTableId = ResolveTableId(server, sender, "/Root/Table");
        // The tablet gets its effective resource profile in the boot event.
        auto configureLimit = runtime.AddObserver<TEvTablet::TEvBoot>([&](auto& ev) {
            if (!limitMemory || ev->Get()->TabletID != shard) {
                return;
            }
            TResourceProfiles::TResourceProfile profile;
            profile.SetTabletType(NKikimrTabletBase::TTabletTypes::DataShard);
            profile.SetName("default");
            profile.SetTxMemoryLimit(12 << 20);
            auto& profiles = ev->Get()->ResourceProfiles;
            profiles = new TResourceProfiles;
            profiles->AddProfile(profile);
        });
        RebootTablet(runtime, shard, sender);

        // The write omits metadata, but the old image must include it.
        using TWrite = NKikimrDataEvents::TEvWrite;
        const auto mode = erase ? TWrite::MODE_VOLATILE_PREPARE : TWrite::MODE_PREPARE;
        const auto columns = erase ? std::vector<ui32>{1} : std::vector<ui32>{1, 2};
        auto request = MakeWriteRequest(100, mode, operation, currentTableId, columns, updatedCells);
        const auto prepared = NKikimr::Write(runtime, sender, shard, std::move(request));
        const ui64 before = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady");
        SendProposeToCoordinator(runtime, sender, shards, {
            .TxId = prepared.GetTxId(),
            .Coordinator = prepared.GetDomainCoordinators(0),
            .MinStep = prepared.GetMinStep(),
            .MaxStep = prepared.GetMaxStep(),
            .Volatile = erase,
        });
        WaitForWriteCompleted(runtime, sender);
        const ui64 retries = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady") - before;
        WaitForContent(server, sender, "/Root/Table/Stream", expected);

        UNIT_ASSERT_C(retries > 0, "The write must encounter cold pages");
        if (limitMemory) {
            // With a hard limit we must not pin the whole value family on a retry.
            UNIT_ASSERT_C(retries > 4, "Expected demand reads under a memory limit, got " << retries << " retries");
            return;
        }
        // Allow one index and one data page round per family, independent of row count.
        UNIT_ASSERT_C(retries <= 4, "Expected batch precharge for CDC images, got " << retries << " retries");
    }

    Y_UNIT_TEST_TWIN(ImagePrechargeColumnFamily, SeparateFamily) {
        CheckImagePrechargeColumnFamily(TOperation::OPERATION_UPSERT, SeparateFamily);
    }

    Y_UNIT_TEST_TWIN(ImagePrechargeUpdate, SeparateFamily) {
        CheckImagePrechargeColumnFamily(TOperation::OPERATION_UPDATE, SeparateFamily);
    }

    Y_UNIT_TEST_TWIN(ImagePrechargeReplace, SeparateFamily) {
        CheckImagePrechargeColumnFamily(TOperation::OPERATION_REPLACE, SeparateFamily);
    }

    Y_UNIT_TEST_TWIN(ImagePrechargeDelete, SeparateFamily) {
        CheckImagePrechargeColumnFamily(TOperation::OPERATION_DELETE, SeparateFamily);
    }

    Y_UNIT_TEST(ImagePrechargeWithMemoryLimit) {
        CheckImagePrechargeColumnFamily(TOperation::OPERATION_UPSERT, /*separateFamily*/ true, /*limitMemory*/ true);
    }

    Y_UNIT_TEST(ImagePrechargeMemoryLimitOnRetry) {
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root");
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(256 << 20);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        InitRoot(server, sender);

        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        const auto opts = SimpleTable()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false},
                {"metadata", "Utf8", false, false, "extra"},
            })
            .Families({{.Name = "default"}, {.Name = "extra", .ColumnCodec = NKikimrSchemeOp::ColumnCodecPlain}})
            .Policy(policy.Get())
            .ExecutorCacheSize(16 << 20);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "Table", opts);
        const ui64 shard = shards.at(0);

        const TString metadata(4096, 'z');
        std::vector<TCell> initial, updates;
        for (ui32 key = 1; key <= 32; ++key) {
            initial.push_back(TCell::Make(key));
            initial.push_back(TCell::Make(key * 10));
            initial.emplace_back(metadata.data(), metadata.size());
            updates.push_back(TCell::Make(key));
            updates.push_back(TCell::Make(key * 100));
        }
        using TWrite = NKikimrDataEvents::TEvWrite;
        Upsert(runtime, sender, shard, tableId, {}, TWrite::MODE_IMMEDIATE, {1, 2, 3}, initial);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, tableId).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", false, false)));
        const auto currentTableId = ResolveTableId(server, sender, "/Root/Table");
        RebootTablet(runtime, shard, sender);

        // Key 1 is cold. Probing the other rows pins 31 warm metadata pages.
        ExecSQL(server, sender, "SELECT metadata FROM `/Root/Table` WHERE key >= 2u");
        TBlockEvents<NSharedCache::TEvRequest> pages(runtime, [&](const auto& ev) {
            return ev->Get()->PageCollection->Label().TabletID() == shard &&
                ev->Cookie == static_cast<ui64>(NSharedCache::ERequestTypeCookie::Transaction);
        });
        auto request = MakeWriteRequest({}, TWrite::MODE_IMMEDIATE, TOperation::OPERATION_UPSERT,
            currentTableId, {1, 2}, updates);
        runtime.SendToPipe(shard, sender, request.release());
        runtime.WaitFor("first key page", [&] { return !pages.empty(); }, TDuration::Seconds(5));

        // Leave room for the first row above the initial 4 MiB allowance.
        // The next miss must not be charged for the speculative pins.
        TResourceProfilesPtr profiles = new TResourceProfiles;
        profiles->GetProfile(NKikimrTabletBase::TTabletTypes::DataShard, "default")
            ->SetTxMemoryLimit((4 << 20) + (32 << 10));
        bool updated = false;
        auto observeConfig = runtime.AddObserver<TEvTablet::TEvUpdateConfig>([&](auto& ev) {
            updated |= ev->Get()->ResourceProfiles == profiles;
        });
        ForwardToTablet(runtime, shard, sender, NActors::NewEvent<TEvTablet::TEvUpdateConfig>(profiles));
        runtime.WaitFor("transaction memory limit", [&] { return updated; }, TDuration::Seconds(5));
        pages.Stop().Unblock();
        WaitForWriteCompleted(runtime, sender);
    }

    Y_UNIT_TEST_TWIN(IndexedInsertDeleteImagePrecharge, EnableIndexStreamWrite) {
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .AddStoragePool("ssd")
            .AddStoragePool("hdd")
            .SetEnableDataShardVolatileTransactions(true);
        settings.AppConfig->MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        const auto opts = SimpleTable()
            .Shards(2)
            .Columns({
                {"puid_hash", "Uint64", true, false},
                {"puid", "Uint64", true, false},
                {"reaction_type_id", "Uint32", true, false},
                {"entity_type_id", "Uint32", true, false},
                {"entity_id", "Uint64", true, false},
                {"value", "Uint32", false, false},
                {"metadata", "Json", false, false, "compressed"},
                {"updated_at", "Timestamp", false, false},
                {"deleted_at", "Timestamp", false, false},
            })
            .Indexes({{"idx_entity_to_puid", {"reaction_type_id", "entity_type_id", "entity_id", "puid"}}})
            .Families({
                {.Name = "default", .LogPoolKind = "ssd", .SysLogPoolKind = "ssd", .DataPoolKind = "ssd"},
                {.Name = "compressed", .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4, .DataPoolKind = "hdd"},
            })
            .Policy(policy.Get())
            .ExecutorCacheSize(1);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "Table", opts);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);

        constexpr ui32 rowsPerShard = 16;
        TVector<TString> expected;
        TStringBuilder seed;
        seed << "UPSERT INTO `/Root/Table` (puid_hash, puid, reaction_type_id, entity_type_id, entity_id, value, metadata) VALUES ";
        for (ui32 i = 0; i < 2 * rowsPerShard; ++i) {
            const ui64 hash = i < rowsPerShard ? 1 : (ui64(1) << 63);
            seed << (i ? ", " : "") << "(" << hash << "ul, " << i << "ul, 11u, 1u, 2ul, " << i
                 << "u, CAST(@@{\"v\":" << i << "}@@ AS Json))";
            const TString image = TStringBuilder() << R"({"value":)" << i << R"(,"metadata":{"v":)" << i
                << R"(},"updated_at":null,"deleted_at":null})";
            expected.push_back(TStringBuilder() << R"({"key":[)" << hash << "," << i
                << R"(,8,1,2],"update":{},"ts":"***","newImage":)" << image << "}");
            expected.push_back(TStringBuilder() << R"({"key":[)" << hash << "," << i
                << R"(,11,1,2],"erase":{},"ts":"***","oldImage":)" << image << "}");
        }
        ExecSQL(server, sender, seed);
        for (const auto shard : shards) {
            UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, tableId).GetStatus(),
                NKikimrTxDataShard::TEvCompactTableResult::OK);
        }
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            WithVirtualTimestamps(NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", false, false))));

        struct TShardStats {
            TActorId Actor;
            ui64 RetriesBefore = 0;
            ui32 MetadataPages = 0;
            ui32 MetadataRequests = 0;
            bool LockedCopy = false;
            bool PreparedDelete = false;
        };
        THashMap<ui64, TShardStats> stats;
        for (const auto shard : shards) {
            RebootTablet(runtime, shard, sender);
            stats[shard].Actor = ResolveTablet(runtime, shard);
            stats[shard].RetriesBefore = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady");
        }

        using TWrite = NKikimrDataEvents::TEvWrite;
        const auto copyType = EnableIndexStreamWrite
            ? TWrite::TOperation::OPERATION_INSERT : TWrite::TOperation::OPERATION_UPSERT;
        const auto sharedCache = runtime.GetLocalServiceId(NSharedCache::MakeSharedPageCacheId());
        auto observeWrites = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([&](auto& ev) {
            for (auto& [shard, shardStats] : stats) {
                if (ev->GetRecipientRewrite() != shardStats.Actor) {
                    continue;
                }
                const auto& record = ev->Get()->Record;
                for (const auto& op : record.GetOperations()) {
                    if (op.GetType() == TWrite::TOperation::OPERATION_DELETE) {
                        UNIT_ASSERT_C(shardStats.LockedCopy && !record.GetLockTxId(), shard);
                        UNIT_ASSERT_VALUES_EQUAL(record.GetTxMode(), TWrite::MODE_VOLATILE_PREPARE);
                        // Even with a zero cache limit, the SELECT's pages can be reused until GC.
                        // Deliver the wakeup directly to the cache actor before dispatching DELETE.
                        runtime.Send(sharedCache, sender, NActors::NewEvent<TKikimrEvents::TEvWakeup>(
                            static_cast<ui64>(NSharedCache::EWakeupTag::DoGCManual)));
                        shardStats.PreparedDelete = true;
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(op.GetType(), copyType);
                        UNIT_ASSERT_C(record.GetLockTxId() && !shardStats.PreparedDelete, shard);
                        shardStats.LockedCopy = true;
                    }
                }
            }
        });
        // The index lookup reads metadata too. Only count data pages on the compressed
        // family's channel (hdd) after the DELETE reaches this shard.
        auto observePages = runtime.AddObserver<NSharedCache::TEvRequest>([&](auto& ev) {
            const auto& label = ev->Get()->PageCollection->Label();
            auto* shardStats = stats.FindPtr(label.TabletID());
            if (shardStats && shardStats->PreparedDelete && label.Channel() == 2 &&
                ev->Cookie == static_cast<ui64>(NSharedCache::ERequestTypeCookie::Transaction))
            {
                ui32 pages = 0;
                for (const auto& page : ev->Get()->Pages) {
                    pages += page.Type == NTable::NPage::EPage::DataPage;
                }
                shardStats->MetadataPages += pages;
                shardStats->MetadataRequests += pages != 0;
            }
        });

        ExecSQL(server, sender, R"(
            $batch = SELECT puid_hash, puid, reaction_type_id, entity_type_id, entity_id, value, metadata, updated_at, deleted_at
                FROM `/Root/Table` VIEW idx_entity_to_puid
                WHERE reaction_type_id = 11u
                ORDER BY entity_type_id, entity_id, puid, puid_hash
                LIMIT 100000;
            INSERT INTO `/Root/Table`
            SELECT puid_hash, puid, 8u AS reaction_type_id, entity_type_id, entity_id, value, metadata, updated_at, deleted_at
            FROM $batch;
            DELETE FROM `/Root/Table` ON
            SELECT puid_hash, puid, reaction_type_id, entity_type_id, entity_id FROM $batch;
        )");
        for (const auto& [shard, shardStats] : stats) {
            UNIT_ASSERT_C(shardStats.PreparedDelete, "Missing DELETE on " << shard);
            UNIT_ASSERT_VALUES_EQUAL(shardStats.MetadataPages, rowsPerShard);
            UNIT_ASSERT_C(shardStats.MetadataRequests <= 2,
                "Unbatched metadata reads on " << shard << ": " << shardStats.MetadataRequests);
            // Allow one index and one data page round per family for each of the two writes.
            const auto retries = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady") - shardStats.RetriesBefore;
            UNIT_ASSERT_C(retries > 0 && retries <= 4 + 4, "Unexpected retry count on " << shard << ": " << retries);
        }
        WaitForUnorderedRecords(runtime, sender, expected);
    }

    Y_UNIT_TEST(ImagePrechargeSkipsReplacedRows) {
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root");
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        InitRoot(server, sender);

        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        const auto opts = SimpleTable()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false, "extra"},
            })
            .Families({{.Name = "default"}, {.Name = "extra"}})
            .Policy(policy.Get())
            .ExecutorCacheSize(1);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "Table", opts);
        const ui64 shard = shards.at(0);

        constexpr ui32 rowCount = 8;
        std::vector<TCell> cells;
        for (ui32 key = 1; key <= rowCount; ++key) {
            cells.push_back(TCell::Make(key));
            cells.push_back(TCell::Make(key * 10));
        }
        Upsert(runtime, sender, shard, tableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, {1, 2}, cells);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, tableId).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);

        // All but the first row now have a complete replacement in memory.
        auto replace = MakeWriteRequest({}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE, tableId,
            {1, 2}, std::vector<TCell>(cells.begin() + 2, cells.end()));
        NKikimr::Write(runtime, sender, shard, std::move(replace), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        WaitTxNotification(server, sender, AsyncAlterAddStream(server, "/Root", "Table",
            NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", false, false)));
        const auto currentTableId = ResolveTableId(server, sender, "/Root/Table");
        RebootTablet(runtime, shard, sender);

        ui32 dataPages = 0;
        auto observePages = runtime.AddObserver<NSharedCache::TEvRequest>([&](auto& ev) {
            if (ev->Get()->PageCollection->Label().TabletID() == shard &&
                ev->Cookie == static_cast<ui64>(NSharedCache::ERequestTypeCookie::Transaction))
            {
                for (const auto& page : ev->Get()->Pages) {
                    dataPages += page.Type == NTable::NPage::EPage::DataPage;
                }
            }
        });
        Upsert(runtime, sender, shard, currentTableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE, {1, 2}, cells);
        // Only the first row needs a key page and a value page from disk.
        UNIT_ASSERT_VALUES_EQUAL(dataPages, 1 + 1);
    }

    Y_UNIT_TEST_TWIN(InitialScanPrecharge, KeysOnly) {
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetEnableDataShardVolatileTransactions(false);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        TServer::TPtr server = new TServer(settings);

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        InitRoot(server, edgeActor);

        // Each row has its own page. All values are inline in the primary
        // family, so key precharge is sufficient once scan reads are detected.
        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        auto opts = SimpleTable()
            .Policy(policy.Get())
            .ExecutorCacheSize(1);
        const auto [shards, tableId] = CreateShardedTable(server, edgeActor, "/Root", "Table", opts);
        const ui64 shard = shards.at(0);

        constexpr ui32 rowCount = 32;
        const std::vector<ui32> columnIds = {1, 2};
        std::vector<TCell> initialCells;
        std::vector<TCell> updatedCells;
        TVector<TString> expectedRecords;
        TStringBuilder expectedTable;
        for (ui32 key = 1; key <= rowCount; ++key) {
            initialCells.push_back(TCell::Make(key));
            initialCells.push_back(TCell::Make(key * 10));
            updatedCells.push_back(TCell::Make(key));
            updatedCells.push_back(TCell::Make(key * 100));
            if constexpr (KeysOnly) {
                expectedRecords.push_back(TStringBuilder() << "{\"update\":{},\"key\":[" << key << "]}");
                expectedRecords.push_back(TStringBuilder() << "{\"update\":{},\"key\":[" << key << "]}");
            } else {
                expectedRecords.push_back(TStringBuilder()
                    << "{\"update\":{\"value\":" << key * 10 << "},\"key\":[" << key << "]}");
                expectedRecords.push_back(TStringBuilder()
                    << "{\"update\":{\"value\":" << key * 100 << "},\"key\":[" << key << "]}");
            }
            expectedTable << "key = " << key << ", value = " << key * 100 << "\n";
        }

        Upsert(runtime, edgeActor, shard, tableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, initialCells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, tableId).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);

        TBlockEvents<TEvDataShard::TEvCdcStreamScanRequest> blockScanRequest(runtime);
        const auto stream = TCdcStream{
            .Name = "Stream",
            .Mode = KeysOnly ? NKikimrSchemeOp::ECdcStreamModeKeysOnly : NKikimrSchemeOp::ECdcStreamModeUpdate,
            .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
            .InitialState = NKikimrSchemeOp::ECdcStreamStateScan,
        };
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table", stream));
        runtime.WaitFor("blocked initial scan", [&]{ return !blockScanRequest.empty(); });
        const auto currentTableId = ResolveTableId(server, edgeActor, "/Root/Table");

        // The scan snapshot sees the only stored version. Reboot with a tiny
        // executor cache and no shared cache so the batch needs cold data pages.
        RebootTablet(runtime, shard, edgeActor);
        const ui64 notReadyBefore = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady");

        // Neither stream mode normally reads before an upsert. The pending
        // initial scan must nevertheless cause all batch keys to be precharged.
        Upsert(runtime, edgeActor, shard, currentTableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, updatedCells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        const ui64 pageFaults = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady") - notReadyBefore;

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, currentTableId), expectedTable);
        WaitForContent(server, edgeActor, "/Root/Table/Stream", expectedRecords);

        bool scanDone = false;
        auto observeScanDone = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanResponse>([&](auto& ev) {
            if (ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                scanDone = true;
            }
        });
        blockScanRequest.Unblock().Stop();
        runtime.WaitFor("initial scan completion", [&]{ return scanDone; });
        WaitForContent(server, edgeActor, "/Root/Table/Stream", expectedRecords);

        UNIT_ASSERT_C(pageFaults > 0, "The write must encounter cold data pages");
        UNIT_ASSERT_C(pageFaults <= 2, "Initial scan reads must precharge the batch, got " << pageFaults << " retries");
    }

    Y_UNIT_TEST(InitialScanHistoricalPrecharge) {
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetEnableDataShardVolatileTransactions(false);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        TServer::TPtr server = new TServer(settings);

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        InitRoot(server, edgeActor);

        // Keep both current and historical rows on separate small pages, with
        // inline values in a single family to isolate history precharge.
        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        const auto opts = SimpleTable()
            .Policy(policy.Get())
            .ExecutorCacheSize(1);
        const auto [shards, tableId] = CreateShardedTable(server, edgeActor, "/Root", "Table", opts);
        const ui64 shard = shards.at(0);

        constexpr ui32 rowCount = 32;
        const std::vector<ui32> columnIds = {1, 2};
        std::vector<TCell> initialCells;
        std::vector<TCell> updatedCells;
        std::vector<TCell> finalCells;
        TVector<TString> expectedUpdates;
        TVector<TString> expectedImages;
        for (ui32 key = 1; key <= rowCount; ++key) {
            initialCells.push_back(TCell::Make(key));
            initialCells.push_back(TCell::Make(key * 10));
            updatedCells.push_back(TCell::Make(key));
            updatedCells.push_back(TCell::Make(key * 100));
            finalCells.push_back(TCell::Make(key));
            finalCells.push_back(TCell::Make(key * 1000));
            expectedUpdates.push_back(TStringBuilder()
                << "{\"update\":{\"value\":" << key * 10 << "},\"key\":[" << key << "]}");
            expectedUpdates.push_back(TStringBuilder()
                << "{\"update\":{\"value\":" << key * 100 << "},\"key\":[" << key << "]}");
            expectedImages.push_back(TStringBuilder()
                << "{\"update\":{},\"newImage\":{\"value\":" << key * 100 << "},\"key\":[" << key << "]}");
        }

        Upsert(runtime, edgeActor, shard, tableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, initialCells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);

        // The ready image stream already requires precharge independently of
        // initial-scan detection, matching the mixed-stream configuration.
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            NewImage(NKikimrSchemeOp::ECdcStreamFormatJson, "Images")));
        TBlockEvents<TEvDataShard::TEvCdcStreamScanRequest> blockScanRequest(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson, "Updates"))));
        runtime.WaitFor("blocked initial scan", [&]{ return !blockScanRequest.empty(); });
        const auto currentTableId = ResolveTableId(server, edgeActor, "/Root/Table");

        // Move every row past the protected scan snapshot, then compact both
        // versions into the same part so snapshot reads need history pages.
        Upsert(runtime, edgeActor, shard, currentTableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, updatedCells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        WaitForContent(server, edgeActor, "/Root/Table/Updates", expectedUpdates);
        WaitForContent(server, edgeActor, "/Root/Table/Images", expectedImages);
        UNIT_ASSERT_VALUES_EQUAL(CompactTable(runtime, shard, currentTableId).GetStatus(),
            NKikimrTxDataShard::TEvCompactTableResult::OK);
        RebootTablet(runtime, shard, edgeActor);

        TStringBuilder expectedTable;
        for (ui32 key = 1; key <= rowCount; ++key) {
            expectedUpdates.push_back(TStringBuilder()
                << "{\"update\":{\"value\":" << key * 1000 << "},\"key\":[" << key << "]}");
            expectedImages.push_back(TStringBuilder()
                << "{\"update\":{},\"newImage\":{\"value\":" << key * 1000 << "},\"key\":[" << key << "]}");
            expectedTable << "key = " << key << ", value = " << key * 1000 << "\n";
        }

        const ui64 notReadyBefore = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady");
        Upsert(runtime, edgeActor, shard, currentTableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, finalCells, NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        const ui64 pageFaults = GetCumulativeCounter(runtime, shard, "DataShard/TxTabletNotReady") - notReadyBefore;

        UNIT_ASSERT_VALUES_EQUAL(ReadTable(server, shards, currentTableId), expectedTable);
        WaitForContent(server, edgeActor, "/Root/Table/Updates", expectedUpdates);
        WaitForContent(server, edgeActor, "/Root/Table/Images", expectedImages);

        bool scanDone = false;
        auto observeScanDone = runtime.AddObserver<TEvDataShard::TEvCdcStreamScanResponse>([&](auto& ev) {
            if (ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE) {
                scanDone = true;
            }
        });
        blockScanRequest.Unblock().Stop();
        runtime.WaitFor("initial scan completion", [&]{ return scanDone; });
        WaitForContent(server, edgeActor, "/Root/Table/Updates", expectedUpdates);
        WaitForContent(server, edgeActor, "/Root/Table/Images", expectedImages);

        UNIT_ASSERT_C(pageFaults > 0, "The write must encounter cold data pages");
        UNIT_ASSERT_C(pageFaults <= 3, "CDC reads must precharge history for the batch, got " << pageFaults << " retries");
    }

    Y_UNIT_TEST_TWIN(InitialScanPrechargeCompletedPrefix, Images) {
        TPortManager portManager;
        auto settings = TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetEnableDataShardVolatileTransactions(false);
        settings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(0);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();
        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        InitRoot(server, edgeActor);

        auto policy = NLocalDb::CreateDefaultTablePolicy();
        policy->MinDataPageSize = 1;
        const auto opts = SimpleTable().Policy(policy.Get()).ExecutorCacheSize(1 << 20);
        const auto [shards, tableId] = CreateShardedTable(server, edgeActor, "/Root", "Table", opts);
        const ui64 shard = shards.at(0);
        constexpr ui32 rowCount = 32;
        constexpr ui32 lastKey = 16;
        const std::vector<ui32> columnIds = {1, 2};
        std::vector<TCell> initialCells;
        std::vector<TCell> updatedCells;
        std::vector<TCell> finalCells;
        for (ui32 key = 1; key <= rowCount; ++key) {
            initialCells.push_back(TCell::Make(key));
            initialCells.push_back(TCell::Make(key * 10));
            updatedCells.push_back(TCell::Make(key));
            updatedCells.push_back(TCell::Make(key * 100));
            if (key <= lastKey || key == rowCount) {
                finalCells.push_back(TCell::Make(key));
                finalCells.push_back(TCell::Make(key * 1000));
            }
        }
        Upsert(runtime, edgeActor, shard, tableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, initialCells);
        TBlockEvents<TEvDataShard::TEvCdcStreamScanRequest> blockScanRequest(runtime);
        const auto stream = TCdcStream{
            .Name = "Stream",
            .Mode = Images ? NKikimrSchemeOp::ECdcStreamModeNewAndOldImages : NKikimrSchemeOp::ECdcStreamModeUpdate,
            .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
            .InitialState = NKikimrSchemeOp::ECdcStreamStateScan,
        };
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table", stream));
        runtime.WaitFor("blocked initial scan", [&]{ return !blockScanRequest.empty(); });
        const auto currentTableId = ResolveTableId(server, edgeActor, "/Root/Table");
        Upsert(runtime, edgeActor, shard, currentTableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, updatedCells);
        CompactTable(runtime, shard, currentTableId);
        RebootTablet(runtime, shard, edgeActor);

        // Warm only current pages for the completed prefix. Keep the last
        // batch key cold so its snapshot read triggers batch precharge.
        auto warmRequest = MakeHolder<TEvTablet::TEvLocalMKQL>();
        warmRequest->Record.MutableProgram()->MutableProgram()->SetText(R"((
            (let range '( '('key (Uint32 '1) (Uint32 '17)) ))
            (let result (SelectRange '__user__Table range '('key 'value) '()))
            (return (AsList (SetResult 'Result result)))
        ))");
        runtime.SendToPipe(shard, edgeActor, warmRequest.Release(), 0, GetPipeConfigWithRetries());
        auto warmResult = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(edgeActor);
        UNIT_ASSERT_VALUES_EQUAL(warmResult->Get()->Record.GetStatus(), NKikimrProto::OK);

        bool progressSet = false;
        auto setProgress = runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([&](auto& ev) {
            if (!progressSet) {
                auto* dataShard = dynamic_cast<TDataShard*>(runtime.FindActor(ev->GetRecipientRewrite()));
                UNIT_ASSERT(dataShard);
                const auto& streams = dataShard->GetUserTables().at(currentTableId.PathId.LocalPathId)->CdcStreams;
                const TVector<TCell> key{TCell::Make(lastKey)};
                dataShard->GetCdcStreamScanManager().Get(streams.begin()->first)->LastKey = TSerializedCellVec(key);
                progressSet = true;
            }
        });
        ui32 dataPages = 0;
        auto observePages = runtime.AddObserver<NSharedCache::TEvRequest>([&](auto& ev) {
            if (ev->Get()->PageCollection->Label().TabletID() == shard &&
                ev->Cookie == static_cast<ui64>(NSharedCache::ERequestTypeCookie::Transaction))
            {
                for (const auto& page : ev->Get()->Pages) {
                    dataPages += page.Type == NTable::NPage::EPage::DataPage;
                }
            }
        });
        Upsert(runtime, edgeActor, shard, currentTableId, {}, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE,
            columnIds, finalCells);
        UNIT_ASSERT(progressSet);
        // The cold key may request its current/history pages across retries.
        // Completed-prefix keys must not add a history request per warm row,
        // even when the stream also reads ordinary old/new images.
        UNIT_ASSERT_C(dataPages > 0 && dataPages <= 3, "Unexpected data page requests: " << dataPages);
    }

    Y_UNIT_TEST(InitialScanAndLimits) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetChangesQueueItemsLimit(1)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        TVector<THolder<IEventHandle>> delayed;
        ui32 progressCount = 0;

        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            static constexpr ui32 EvCdcStreamScanProgress = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 24;

            switch (ev->GetTypeRewrite()) {
            case TEvDataShard::EvCdcStreamScanRequest:
                if (auto* msg = ev->Get<TEvDataShard::TEvCdcStreamScanRequest>()) {
                    msg->Record.MutableLimits()->SetBatchMaxRows(1);
                } else {
                    UNIT_ASSERT(false);
                }
                break;

            case NChangeExchange::TEvChangeExchange::EvEnqueueRecords:
                delayed.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;

            case EvCdcStreamScanProgress:
                ++progressCount;
                break;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        if (delayed.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed, &progressCount](IEventHandle&) {
                return !delayed.empty() && progressCount >= 2;
            });
            runtime.DispatchEvents(opts);
        }

        runtime.SetObserverFunc(prevObserver);
        for (auto& ev : std::exchange(delayed, TVector<THolder<IEventHandle>>())) {
            runtime.Send(ev.Release(), 0, true);
        }

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
        });
    }

    Y_UNIT_TEST(InitialScanComplete) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20);
        )");

        THolder<IEventHandle> delayed;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvModifySchemeTransaction) {
                auto* msg = ev->Get<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
                const auto& tx = msg->Record.GetTransaction(0);
                if (tx.HasAlterCdcStream() && tx.GetAlterCdcStream().HasGetReady()) {
                    delayed.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return bool(delayed);
            });
            runtime.DispatchEvents(opts);
        }

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (3, 30),
            (4, 40);
        )");

        runtime.SetObserverFunc(prevObserver);
        runtime.Send(delayed.Release(), 0, true);

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"update":{"value":40},"key":[4]})",
        });
    }

    Y_UNIT_TEST(InitialScanEnqueuesZeroRecords) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetChangesQueueItemsLimit(2)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30),
            (4, 40);
        )");

        TBlockEvents<TEvDataShard::TEvCdcStreamScanRequest> blockScanRequest(runtime, [&](auto& ev) {
            ev->Get()->Record.MutableLimits()->SetBatchMaxRows(1);
            return true;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        runtime.WaitFor("Scan request", [&]{ return blockScanRequest.size(); });
        runtime.AddObserver<TEvDataShard::TEvCdcStreamScanRequest>([&](auto& ev) {
            ev->Get()->Record.MutableLimits()->SetBatchMaxRows(1);
        });

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 100),
            (2, 200),
            (3, 300);
        )");

        blockScanRequest.Unblock().Stop();

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":100},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":200},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"update":{"value":300},"key":[3]})",
            R"({"update":{"value":40},"key":[4]})",
        });
    }

    Y_UNIT_TEST(InitialScanRacyProgressAndDrop) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetChangesQueueItemsLimit(1)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        bool delayProgress = true;
        ui32 progressCount = 0;
        TVector<THolder<IEventHandle>> delayed;

        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            static constexpr ui32 EvCdcStreamScanProgress = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 24;
            if (ev->GetTypeRewrite() == EvCdcStreamScanProgress) {
                ++progressCount;
                if (delayProgress) {
                    delayed.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto waitProgress = [&](ui32 count) {
            if (progressCount != count) {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back([&progressCount, count](IEventHandle&) {
                    return progressCount == count;
                });
                runtime.DispatchEvents(opts);
            }
        };

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        waitProgress(1);
        WaitTxNotification(server, edgeActor, AsyncAlterDropStream(server, "/Root", "Table", "Stream"));

        delayProgress = false;
        for (auto& ev : std::exchange(delayed, TVector<THolder<IEventHandle>>())) {
            runtime.Send(ev.Release(), 0, true);
        }

        waitProgress(2);
    }

    Y_UNIT_TEST(EnqueueRequestProcessSend) {
        // Disable workload manager because it's also used events from ES_PRIVATE
        // which squash with event NChangeExchange::TEvChangeExchangePrivate::EvReady in test
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableResourcePools(false);

        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableResourcePools(false)
            .SetAppConfig(config)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Utf8", false, false},
            })
        );

        bool ready = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NChangeExchange::TEvChangeExchangePrivate::EvReady) {
                ready = true;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        if (!ready) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&ready](IEventHandle&) {
                return ready;
            });
            server->GetRuntime()->DispatchEvents(opts);
        }

        runtime.SetObserverFunc(prevObserver);

        THolder<IEventHandle> delayed;
        prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NChangeExchange::TEvChangeExchangePrivate::EvReady) {
                delayed.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const auto value = TString(200_KB, 'A');
        // make sender busy
        ExecSQL(server, edgeActor, Sprintf(R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, "%s");
        )", value.c_str()));

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return bool(delayed);
            });
            server->GetRuntime()->DispatchEvents(opts);
        }

        ExecSQL(server, edgeActor, Sprintf(R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (2, "%s"),
            (3, "%s");
        )", value.c_str(), value.c_str()));

        runtime.SetObserverFunc(prevObserver);
        runtime.Send(delayed.Release(), 0, true);

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            Sprintf(R"({"update":{"value":"%s"},"key":[1]})", value.c_str()),
            Sprintf(R"({"update":{"value":"%s"},"key":[2]})", value.c_str()),
            Sprintf(R"({"update":{"value":"%s"},"key":[3]})", value.c_str()),
        });
    }

    class TBroadcastSenderFixture: public TTestPqEnv {
    public:
        TBroadcastSenderFixture()
            : TTestPqEnv(SimpleTable(), MakeStream(), false)
            , Runtime(*GetServer()->GetRuntime())
            , Edge(GetEdgeActor())
            , StreamId(Ls(Runtime, Edge, "/Root/Table/Stream")->ResultSet.at(0).TableId.PathId)
        {
            const auto shard = GetTableShards(GetServer(), Edge, "/Root/Table").at(0);
            // Use the edge actor as the change server so tests can observe body requests.
            Sender = Runtime.Register(CreateCdcStreamChangeSender({ shard, 1, Edge }, StreamId, {}));

            ReadyObserver = Runtime.AddObserver<NChangeExchange::TEvChangeExchangePrivate::TEvReady>([this](auto& ev) {
                if (ev->Recipient != Sender) {
                    return;
                }
                if (ev->Get()->PartitionId == 0) {
                    Fast = ev->Sender;
                    ++FastReady;
                } else if (!Stalled) {
                    Stalled = ev->Sender;
                    ev.Reset();
                }
            });
        }

        void DisconnectStalledPartition() {
            UNIT_ASSERT(Stalled);
            using TWriter = NPQ::TEvPartitionWriter;
            Runtime.Send(IEventHandle::Create(Stalled, Edge,
                NActors::NewEvent<TWriter::TEvDisconnected>(TWriter::TEvWriteResponse::EErrorCode::PartitionDisconnected)), 0, true);
        }

        TTestActorRuntime& Runtime;
        const TActorId Edge;
        const TPathId StreamId;
        TActorId Sender;
        TActorId Fast;
        TActorId Stalled;
        size_t FastReady = 0;

    private:
        static TCdcStream MakeStream() {
            auto stream = Updates(NKikimrSchemeOp::ECdcStreamFormatJson);
            stream.TopicPartitions = 2;
            return stream;
        }

        TTestActorRuntime::TEventObserverHolder ReadyObserver;
    };

    Y_UNIT_TEST(BroadcastBodiesCountOnceUntilLastPartitionIsReady) {
        using TExchange = NChangeExchange::TEvChangeExchange;
        TBroadcastSenderFixture fixture;
        auto& runtime = fixture.Runtime;
        const auto edge = fixture.Edge;
        const auto streamId = fixture.StreamId;
        const auto sender = fixture.Sender;

        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> firstAck(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == fixture.Fast;
        });

        // Pad the heartbeat so two broadcast bodies fit in the 192 KiB budget and a third must wait.
        NKikimrChangeExchange::TCdcHeartbeat heartbeat;
        heartbeat.mutable_unknown_fields()->AddLengthDelimited(1, TString(80_KB, 'x'));
        const auto body = heartbeat.SerializeAsString();
        auto enqueue = [&](ui64 order) {
            runtime.Send(IEventHandle::Create(sender, edge, NActors::NewEvent<TExchange::TEvEnqueueRecords>(TVector<TExchange::TEvEnqueueRecords::TRecordInfo>{ { order, streamId, body.size() } })), 0, true);
        };
        auto supplyBody = [&](ui64 order) {
            auto request = runtime.GrabEdgeEventRethrow<TExchange::TEvRequestRecords>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(request);
            UNIT_ASSERT_VALUES_EQUAL(request->Get()->Records.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(request->Get()->Records.front().Order, order);
            auto record = TChangeRecordBuilder(TChangeRecord::EKind::CdcHeartbeat).WithOrder(order).WithStep(order).WithBody(body).Build();
            runtime.Send(IEventHandle::Create(sender, edge, NActors::NewEvent<TExchange::TEvRecords>(TVector<NKikimr::NChangeExchange::IChangeRecord::TPtr>{ record })), 0, true);
        };

        enqueue(1);
        supplyBody(1);
        runtime.WaitFor("first heartbeat acknowledgement held for the fast partition", [&] {
            return fixture.Stalled && !firstAck.empty();
        }, TDuration::Seconds(10));
        UNIT_ASSERT(firstAck.front()->Get()->IsSuccess());

        // Both bodies must fit before either partition acknowledges the first heartbeat.
        // Charging each destination separately would prevent requesting the second body.
        enqueue(2);
        supplyBody(2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.FastReady, 1);
        firstAck.Stop().Unblock();
        runtime.WaitFor("second heartbeat acknowledged by the fast partition", [&] {
            return fixture.FastReady == 3;
        }, TDuration::Seconds(10));

        enqueue(3);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TExchange::TEvRequestRecords>(edge, TDuration::Seconds(1)));

        fixture.DisconnectStalledPartition();
        // The replacement replays both retained bodies and frees the budget for the third.
        supplyBody(3);
        TVector<ui64> removed;
        while (removed.size() < 3) {
            auto ack = runtime.GrabEdgeEventRethrow<TExchange::TEvRemoveRecords>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(ack);
            const auto& orders = ack->Get()->Records;
            removed.insert(removed.end(), orders.begin(), orders.end());
        }
        UNIT_ASSERT_VALUES_EQUAL(removed, (TVector<ui64>{ 1, 2, 3 }));
    }

    Y_UNIT_TEST(EmptyBroadcastsCountUntilLastPartitionIsReady) {
        using TExchange = NChangeExchange::TEvChangeExchange;
        TBroadcastSenderFixture fixture;
        auto& runtime = fixture.Runtime;
        const auto edge = fixture.Edge;
        const auto streamId = fixture.StreamId;
        const auto sender = fixture.Sender;

        // Empty heartbeats still retain records and delivery state. Enqueue enough
        // to exceed the budget even though their total body size is zero.
        constexpr ui64 heartbeatCount = 4096;
        TVector<TExchange::TEvEnqueueRecords::TRecordInfo> enqueued;
        for (ui64 order = 1; order <= heartbeatCount; ++order) {
            enqueued.emplace_back(order, streamId, 0);
        }
        runtime.Send(IEventHandle::Create(sender, edge, NActors::NewEvent<TExchange::TEvEnqueueRecords>(std::move(enqueued))), 0, true);

        ui64 supplied = 0;
        auto supplyBodies = [&] {
            auto request = runtime.GrabEdgeEventRethrow<TExchange::TEvRequestRecords>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(request);
            UNIT_ASSERT(!request->Get()->Records.empty());
            TVector<NChangeExchange::IChangeRecord::TPtr> records;
            for (const auto& info : request->Get()->Records) {
                // Reconnected partitions must replay retained records without refetching.
                UNIT_ASSERT_VALUES_EQUAL(info.Order, ++supplied);
                UNIT_ASSERT_VALUES_EQUAL(info.BodySize, 0);
                records.push_back(TChangeRecordBuilder(TChangeRecord::EKind::CdcHeartbeat)
                    .WithOrder(info.Order).WithStep(info.Order).Build());
            }
            runtime.Send(IEventHandle::Create(sender, edge, NActors::NewEvent<TExchange::TEvRecords>(std::move(records))), 0, true);
        };

        supplyBodies();
        UNIT_ASSERT_LT(supplied, heartbeatCount);
        runtime.WaitFor("empty heartbeats acknowledged by the fast partition", [&] {
            return fixture.Stalled && fixture.FastReady == 2;
        }, TDuration::Seconds(10));
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TExchange::TEvRequestRecords>(edge, TDuration::Seconds(1)));
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TExchange::TEvRemoveRecords>(edge, TDuration::Seconds(1)));

        fixture.DisconnectStalledPartition();
        // Completion must release the minimum charge so every remaining batch can proceed.
        while (supplied < heartbeatCount) {
            supplyBodies();
        }
        UNIT_ASSERT_VALUES_EQUAL(supplied, heartbeatCount);

        ui64 removed = 0;
        while (removed < heartbeatCount) {
            auto ack = runtime.GrabEdgeEventRethrow<TExchange::TEvRemoveRecords>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(ack);
            for (const auto order : ack->Get()->Records) {
                UNIT_ASSERT_VALUES_EQUAL(order, ++removed);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(removed, heartbeatCount);
    }

    Y_UNIT_TEST(AwsRegion) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetAwsRegion("defaultRegion")
            .SetEnableChangefeedDynamoDBStreamsFormat(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", DocApiTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson, "Stream1")));
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithAwsRegion("customRegion", KeysOnly(NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson, "Stream2"))));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (__Hash, id_shard, id_sort, __RowData) VALUES (
                1, "10", "100", JsonDocument('{"M":{"color":{"S":"pink"},"weight":{"N":"4.5"}}}')
            );
        )");

        auto checkAwsRegion = [&](const TString& path, const char* awsRegion) {
            while (true) {
                const auto records = GetRecords(runtime, edgeActor, path, 0);
                if (records.size() >= 1) {
                    for (const auto& [_, record] : records) {
                        UNIT_ASSERT_STRING_CONTAINS(record, Sprintf(R"("awsRegion":"%s")", awsRegion));
                    }

                    break;
                }

                SimulateSleep(server, TDuration::Seconds(1));
            }
        };

        checkAwsRegion("/Root/Table/Stream1", "defaultRegion");
        checkAwsRegion("/Root/Table/Stream2", "customRegion");
    }

    Y_UNIT_TEST(ResolvedTimestamps) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
        });

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"resolved":"***"})",
        });

        // split table
        const auto tabletIds = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        SetSplitMergePartCountLimit(&runtime, -1);
        WaitTxNotification(server, edgeActor, AsyncSplitTable(server, edgeActor, "/Root/Table", tabletIds.at(0), 2));

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"resolved":"***"})",
            R"({"resolved":"***"})",
        });

        // disable stream
        WaitTxNotification(server, edgeActor, AsyncAlterDisableStream(server, "/Root", "Table", "Stream"));
        SimulateSleep(server, TDuration::Seconds(5));

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"resolved":"***"})",
            R"({"resolved":"***"})",
        });
    }

    Y_UNIT_TEST(ResolvedTimestampsMultiplePartitions) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions().Shards(2));

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        TVector<TVector<std::pair<TString, TString>>> records(2); // partition to records
        while (true) {
            for (ui32 i = 0; i < records.size(); ++i) {
                records[i] = GetRecords(*server->GetRuntime(), edgeActor, "/Root/Table/Stream", i);
            }

            if (AllOf(records, [](const auto& x) { return !x.empty(); })) {
                break;
            }

            SimulateSleep(server, TDuration::Seconds(1));
        }

        UNIT_ASSERT(records.size() > 1);
        UNIT_ASSERT(!records[0].empty());
        AssertJsonsEqual(records[0][0].second, R"({"resolved":"***"})");

        for (ui32 i = 1; i < records.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(records[i][0].second, records[0][0].second);
        }
    }

    auto ForceKeyRangePartitioningMode(TTestActorRuntime& runtime) {
        return runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([](auto& ev) {
            if (!ev->Get()->Request) {
                return;
            }
            for (auto& entry : ev->Get()->Request->ResultSet) {
                if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindCdcStream || !entry.CdcStreamInfo) {
                    continue;
                }
                auto info = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TCdcStreamInfo>(*entry.CdcStreamInfo);
                info->Description.SetPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange);
                entry.CdcStreamInfo = info;
            }
        });
    }

    bool HasKey(const TVector<std::pair<TString, TString>>& records, const TString& key) {
        return AnyOf(records, [&](const auto& record) {
            return record.second.Contains("\"key\":[" + key + "]");
        });
    }

    Y_UNIT_TEST(ShouldDeliverChangesAndHeartbeatsOnlyToOwnPartitionWhenKeyRangePartitioning) {
        // given
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions().Shards(2));

        THashMap<ui32, THashSet<TString>> partitionToHeartbeatSources;
        auto observeHeartbeats = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& request = ev->Get()->Record.GetPartitionRequest();
            for (const auto& write : request.GetCmdWrite()) {
                if (write.HasHeartbeat()) {
                    partitionToHeartbeatSources[request.GetPartition()].insert(write.GetSourceId());
                }
            }
        });

        auto forceKeyRangePartitioningMode = ForceKeyRangePartitioningMode(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        // when
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (3000000000, 20);
        )");

        // then
        TVector<TVector<std::pair<TString, TString>>> records(2);
        for (ui32 attempt = 0; attempt < 60 && !(HasKey(records[0], "1") && HasKey(records[1], "3000000000") && partitionToHeartbeatSources.size() == 2); ++attempt) {
            SimulateSleep(server, TDuration::Seconds(1));
            for (ui32 i = 0; i < records.size(); ++i) {
                records[i] = GetRecords(runtime, edgeActor, "/Root/Table/Stream", i);
            }
        }

        UNIT_ASSERT(HasKey(records[0], "1"));
        UNIT_ASSERT(!HasKey(records[0], "3000000000"));
        UNIT_ASSERT(HasKey(records[1], "3000000000"));
        UNIT_ASSERT(!HasKey(records[1], "1"));
        UNIT_ASSERT_VALUES_EQUAL(partitionToHeartbeatSources.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(partitionToHeartbeatSources[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(partitionToHeartbeatSources[1].size(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(*partitionToHeartbeatSources[0].begin(), *partitionToHeartbeatSources[1].begin());
    }

    Y_UNIT_TEST(ShouldDeliverChangesOnlyToOwnPartitionWhenKeyRangePartitioningUsesCompositeKey) {
        // given
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions()
            .Shards(2)
            .Columns({
                {"id", "Uint32", true, false},
                {"name", "Utf8", true, false},
                {"value", "Uint32", false, false},
            }));

        auto forceKeyRangePartitioningMode = ForceKeyRangePartitioningMode(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        // when
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (id, name, value) VALUES
            (1u, "b"u, 10u),
            (2147483646u, "zz"u, 15u),
            (2147483647u, "zz"u, 20u),
            (3000000000u, "a"u, 30u);
        )");

        // then
        TVector<TVector<std::pair<TString, TString>>> records(2);
        for (ui32 attempt = 0; attempt < 60 && !(HasKey(records[0], R"(2147483646,"zz")") && HasKey(records[1], R"(2147483647,"zz")") && HasKey(records[1], R"(3000000000,"a")")); ++attempt) {
            SimulateSleep(server, TDuration::Seconds(1));
            for (ui32 i = 0; i < records.size(); ++i) {
                records[i] = GetRecords(runtime, edgeActor, "/Root/Table/Stream", i);
            }
        }

        UNIT_ASSERT(HasKey(records[0], R"(1,"b")"));
        UNIT_ASSERT(HasKey(records[0], R"(2147483646,"zz")"));
        UNIT_ASSERT(!HasKey(records[0], R"(2147483647,"zz")"));
        UNIT_ASSERT(!HasKey(records[0], R"(3000000000,"a")"));
        UNIT_ASSERT(HasKey(records[1], R"(2147483647,"zz")"));
        UNIT_ASSERT(HasKey(records[1], R"(3000000000,"a")"));
        UNIT_ASSERT(!HasKey(records[1], R"(1,"b")"));
        UNIT_ASSERT(!HasKey(records[1], R"(2147483646,"zz")"));
    }

    TString SerializeUint32Key(ui32 value) {
        const TVector<TCell> cells = {TCell::Make<ui32>(value)};
        return TSerializedCellVec::Serialize(cells);
    }

    Y_UNIT_TEST(ShouldPassRowKeyToTopicWhenKeyRangePartitioning) {
        // given
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions());

        TVector<TString> rowKeys;
        bool heartbeatSent = false;
        bool heartbeatHasRowKey = false;
        auto observeWrites = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            for (const auto& write : ev->Get()->Record.GetPartitionRequest().GetCmdWrite()) {
                if (write.HasHeartbeat()) {
                    heartbeatSent = true;
                    heartbeatHasRowKey |= write.HasChoosePartitionKey();
                } else if (write.HasData()) {
                    rowKeys.push_back(write.GetChoosePartitionKey());
                }
            }
        });

        auto forceKeyRangePartitioningMode = ForceKeyRangePartitioningMode(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        // when
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20);
        )");

        // then
        for (ui32 attempt = 0; attempt < 60 && rowKeys.size() < 2; ++attempt) {
            SimulateSleep(server, TDuration::Seconds(1));
        }
        for (ui32 attempt = 0; attempt < 10; ++attempt) {
            SimulateSleep(server, TDuration::Seconds(1));
        }

        Sort(rowKeys);
        UNIT_ASSERT_VALUES_EQUAL(rowKeys, TVector<TString>({SerializeUint32Key(1), SerializeUint32Key(2)}));
        UNIT_ASSERT(heartbeatSent);
        UNIT_ASSERT(!heartbeatHasRowKey);
    }

    NKikimrPQ::TMessageGroupInfo::EState GetSourceState(TTestActorRuntime& runtime, const TActorId& sender, ui32 partitionId, ui64 dataShardId) {
        auto request = MakeHolder<TEvPersQueue::TEvRequest>();
        auto& record = *request->Record.MutablePartitionRequest();
        record.SetPartition(partitionId);
        record.MutableCmdGetMaxSeqNo()->AddSourceId(NPQ::NSourceIdEncoding::EncodeSimple(ToString(dataShardId)));
        ForwardToTablet(runtime, ResolvePqTablet(runtime, sender, "/Root/Table/Stream", partitionId), sender, request.Release());

        auto response = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(sender);
        const auto& result = response->Get()->Record.GetPartitionResponse().GetCmdGetMaxSeqNoResult().GetSourceIdInfo();
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
        return result.Get(0).GetState();
    }

    TString GetSourceStateName(TTestActorRuntime& runtime, const TActorId& sender, ui32 partitionId, ui64 dataShardId) {
        return NKikimrPQ::TMessageGroupInfo::EState_Name(GetSourceState(runtime, sender, partitionId, dataShardId));
    }

    Y_UNIT_TEST(ShouldRegisterSplitChildrenOnlyInPartitionsOfTheirRangeWhenKeyRangePartitioning) {
        // given
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions().Shards(2));

        auto forceKeyRangePartitioningMode = ForceKeyRangePartitioningMode(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        const auto shards = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        SetSplitMergePartCountLimit(&runtime, -1);

        // when
        WaitTxNotification(server, edgeActor, AsyncSplitTable(server, edgeActor, "/Root/Table", shards.at(1), 3000000000u));

        // then
        TVector<ui64> children;
        for (const auto shard : GetTableShards(server, edgeActor, "/Root/Table")) {
            if (Find(shards, shard) == shards.end()) {
                children.push_back(shard);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(children.size(), 2);

        for (const auto child : children) {
            for (ui32 attempt = 0; attempt < 60 && GetSourceState(runtime, edgeActor, 1, child) != NKikimrPQ::TMessageGroupInfo::STATE_PENDING_REGISTRATION; ++attempt) {
                SimulateSleep(server, TDuration::Seconds(1));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(GetSourceStateName(runtime, edgeActor, 1, child), "STATE_PENDING_REGISTRATION", child);
            UNIT_ASSERT_VALUES_EQUAL_C(GetSourceStateName(runtime, edgeActor, 0, child), "STATE_UNKNOWN", child);
        }
    }

    Y_UNIT_TEST(ShouldRegisterMergeChildOnlyByParentOfEachPartitionWhenKeyRangePartitioning) {
        // given
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        SetSplitMergePartCountLimit(&runtime, -1);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions());

        const auto initialShards = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(initialShards.size(), 1);
        WaitTxNotification(server, edgeActor, AsyncSplitTable(server, edgeActor, "/Root/Table", initialShards.at(0), 2147483648u));

        auto forceKeyRangePartitioningMode = ForceKeyRangePartitioningMode(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        const auto parents = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(parents.size(), 2);

        THashMap<TString, THashSet<ui32>> parentToPartitions;
        bool childRegisteredWithoutKeyRange = false;
        auto observeSplitCommands = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            const auto& request = ev->Get()->Record.GetPartitionRequest();
            if (!request.HasCmdSplitMessageGroup()) {
                return;
            }
            const auto& cmd = request.GetCmdSplitMessageGroup();
            for (const auto& group : cmd.GetDeregisterGroups()) {
                parentToPartitions[group.GetId()].insert(request.GetPartition());
            }
            for (const auto& group : cmd.GetRegisterGroups()) {
                childRegisteredWithoutKeyRange |= !group.HasPartitionKeyRange();
            }
        });

        // when
        WaitTxNotification(server, edgeActor, AsyncMergeTable(server, edgeActor, "/Root/Table", parents));

        // then
        const auto children = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(children.size(), 1);
        const auto child = children.at(0);

        for (ui32 partitionId : {0u, 1u}) {
            for (ui32 attempt = 0; attempt < 60 && GetSourceState(runtime, edgeActor, partitionId, child) != NKikimrPQ::TMessageGroupInfo::STATE_PENDING_REGISTRATION; ++attempt) {
                SimulateSleep(server, TDuration::Seconds(1));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(GetSourceStateName(runtime, edgeActor, partitionId, child), "STATE_PENDING_REGISTRATION", partitionId);
        }

        UNIT_ASSERT_EQUAL(parentToPartitions[NPQ::NSourceIdEncoding::EncodeSimple(ToString(parents.at(0)))], THashSet<ui32>({0}));
        UNIT_ASSERT_EQUAL(parentToPartitions[NPQ::NSourceIdEncoding::EncodeSimple(ToString(parents.at(1)))], THashSet<ui32>({1}));
        UNIT_ASSERT(!childRegisteredWithoutKeyRange);
    }

    Y_UNIT_TEST(RepeatedWriterFailureBacksOffOnUnchangedLayout) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);
        auto server = env.GetServer();
        auto& runtime = *server->GetRuntime();
        const auto edge = env.GetEdgeActor();
        const auto shard = ResolveTablet(runtime, GetTableShards(server, edge, "/Root/Table").at(0));
        TActorId sender;
        TVector<TMonotonic> failures;
        TVector<TMonotonic> refreshes;

        auto deliveries = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRecords>([&](auto& ev) {
            if (ev->Sender == shard) {
                sender = ev->Recipient;
            } else if (ev->Sender == sender && failures.size() < 2) {
                // Disconnect two consecutive writers before they can send the same record.
                failures.push_back(runtime.GetCurrentMonotonicTime());
                using TWriter = NPQ::TEvPartitionWriter;
                runtime.Send(IEventHandle::Create(ev->Recipient, edge,
                    NActors::NewEvent<TWriter::TEvDisconnected>(TWriter::TEvWriteResponse::EErrorCode::PartitionDisconnected)), 0, true);
                ev.Reset();
            }
        });
        auto lookups = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
            if (ev->Sender == sender && ev->Get()->Request->ResultSet.at(0).Operation == NSchemeCache::TSchemeCacheNavigate::OpList) {
                refreshes.push_back(runtime.GetCurrentMonotonicTime());
            }
        });
        using TTopicReply = TEvTxProxySchemeCache::TEvNavigateKeySetResult;
        TBlockEvents<TTopicReply> topicReply(runtime, [&](const auto& ev) {
            return failures.size() == 1 && ev->GetRecipientRewrite() == sender
                && ev->Get()->Request->ResultSet.at(0).Operation == NSchemeCache::TSchemeCacheNavigate::OpTopic;
        });

        ExecSQL(server, edge, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");
        runtime.WaitFor("topic reply after the first disconnect", [&] { return !topicReply.empty(); }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(refreshes.size(), 1);
        UNIT_ASSERT_LT(refreshes.front() - failures.front(), TDuration::Seconds(1));

        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        const auto replyAt = runtime.GetCurrentMonotonicTime();
        topicReply.Stop().Unblock();

        runtime.SimulateSleep(TDuration::MilliSeconds(999));
        UNIT_ASSERT_VALUES_EQUAL(failures.size(), 2);
        UNIT_ASSERT_GE(failures[1], replyAt);
        UNIT_ASSERT_LT(failures[1] - replyAt, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(refreshes.size(), 1);
        runtime.WaitFor("layout lookup when the cooldown expires", [&] { return refreshes.size() >= 2; }, TDuration::MilliSeconds(20));
        const auto retryDelay = refreshes[1] - replyAt;
        UNIT_ASSERT_GE(retryDelay, TDuration::Seconds(1));
        UNIT_ASSERT_LE(retryDelay, TDuration::MilliSeconds(1020));

        WaitForContent(server, edge, "/Root/Table/Stream", { R"({"update":{"value":10},"key":[1]})" });
        UNIT_ASSERT_VALUES_EQUAL(refreshes.size(), 2);
    }

    Y_UNIT_TEST(ShouldDeliverChangesAfterPartitionWriterFailsWhenKeyRangePartitioning) {
        // given
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions());

        auto forceKeyRangePartitioningMode = ForceKeyRangePartitioningMode(runtime);
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");
        for (ui32 attempt = 0; attempt < 60 && !HasKey(GetRecords(runtime, edgeActor, "/Root/Table/Stream", 0), "1"); ++attempt) {
            SimulateSleep(server, TDuration::Seconds(1));
        }

        // when
        RebootTablet(runtime, ResolvePqTablet(runtime, edgeActor, "/Root/Table/Stream", 0), edgeActor);
        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);");

        // then
        bool delivered = false;
        for (ui32 attempt = 0; attempt < 60 && !delivered; ++attempt) {
            SimulateSleep(server, TDuration::Seconds(1));
            delivered = HasKey(GetRecords(runtime, edgeActor, "/Root/Table/Stream", 0), "2");
        }

        UNIT_ASSERT(delivered);
    }

    Y_UNIT_TEST(InitialScanAndResolvedTimestamps) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        THolder<IEventHandle> delayed;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::EvCdcStreamScanRequest) {
                delayed.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3),
                WithInitialScan(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))
            )
        ));

        if (!delayed) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayed](IEventHandle&) {
                return bool(delayed);
            });
            runtime.DispatchEvents(opts);
        }

        SimulateSleep(server, TDuration::Seconds(5));
        runtime.SetObserverFunc(prevObserver);
        runtime.Send(delayed.Release(), 0, true);

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
            R"({"resolved":"***"})",
        });
    }

    Y_UNIT_TEST(ResolvedTimestampsVolatileOutOfOrder) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableDataShardVolatileTransactions(true)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table1", SimpleTable());
        CreateShardedTable(server, edgeActor, "/Root", "Table2", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table1",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table2",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        WaitForContent(server, edgeActor, "/Root/Table1/Stream", {
            R"({"resolved":"***"})",
        });
        WaitForContent(server, edgeActor, "/Root/Table2/Stream", {
            R"({"resolved":"***"})",
        });

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table1` (key, value) VALUES (1, 10);
            UPSERT INTO `/Root/Table2` (key, value) VALUES (2, 20);
        )");

        WaitForContent(server, edgeActor, "/Root/Table1/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":10},"key":[1]})",
            R"({"resolved":"***"})",
        });
        WaitForContent(server, edgeActor, "/Root/Table2/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"resolved":"***"})",
        });

        // Block readset exchange
        std::vector<std::unique_ptr<IEventHandle>> readSets;
        auto blockReadSets = runtime.AddObserver<TEvTxProcessing::TEvReadSet>([&](TEvTxProcessing::TEvReadSet::TPtr& ev) {
            readSets.emplace_back(ev.Release());
        });

        // Start a distributed write to both tables
        TString sessionId = CreateSessionRPC(runtime, "/Root");
        auto upsertResult = SendRequest(
            runtime,
            MakeSimpleRequestRPC(R"(
                UPSERT INTO `/Root/Table1` (key, value) VALUES (3, 30);
                UPSERT INTO `/Root/Table2` (key, value) VALUES (4, 40);
                )", sessionId, /* txId */ "", /* commitTx */ true),
            "/Root");
        WaitFor(runtime, [&]{ return readSets.size() >= 4; }, "readsets");

        // Stop blocking further readsets
        blockReadSets.Remove();

        // Start another distributed write to both tables, it should succeed
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table1` (key, value) VALUES (5, 50);
            UPSERT INTO `/Root/Table2` (key, value) VALUES (6, 60);
        )");

        runtime.SimulateSleep(TDuration::Seconds(10));

        // Unblock readsets
        for (auto& ev : readSets) {
            runtime.Send(ev.release(), 0, true);
        }
        readSets.clear();

        // There should be only one resolved timestamp after out of order writes
        WaitForContent(server, edgeActor, "/Root/Table1/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":10},"key":[1]})",
            R"({"resolved":"***"})",
            R"({"update":{"value":50},"key":[5]})",
            R"({"user":"<anonymous>","update":{"value":30},"key":[3]})",
            R"({"resolved":"***"})",
        });
        WaitForContent(server, edgeActor, "/Root/Table2/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"resolved":"***"})",
            R"({"update":{"value":60},"key":[6]})",
            R"({"user":"<anonymous>","update":{"value":40},"key":[4]})",
            R"({"resolved":"***"})",
        });
    }

    Y_UNIT_TEST(SequentialSplitMerge) {
        TTestPqEnv env(SimpleTable(), Updates(NKikimrSchemeOp::ECdcStreamFormatJson), false);
        SetSplitMergePartCountLimit(env.GetServer()->GetRuntime(), -1);

        // split
        auto tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(),
            AsyncSplitTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds.at(0), 4));

        // merge
        tabletIds = GetTableShards(env.GetServer(), env.GetEdgeActor(), "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 2);

        WaitTxNotification(env.GetServer(), env.GetEdgeActor(),
            AsyncMergeTable(env.GetServer(), env.GetEdgeActor(), "/Root/Table", tabletIds));

        ExecSQL(env.GetServer(), env.GetEdgeActor(), R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES
            (1, 10),
            (2, 20),
            (3, 30);
        )");

        WaitForContent(env.GetServer(), env.GetEdgeActor(), "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"update":{"value":30},"key":[3]})",
        });
    }

    void MustNotLoseSchemaSnapshot(bool enableVolatileTx) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableDataShardVolatileTransactions(enableVolatileTx)
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        auto tabletIds = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

        std::vector<std::unique_ptr<IEventHandle>> blockedRemoveRecords;
        auto blockRemoveRecords = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>([&](auto& ev) {
            Cerr << "... blocked remove record" << Endl;
            blockedRemoveRecords.emplace_back(ev.Release());
        });

        Cerr << "... execute first query" << Endl;
        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);
        )");

        WaitFor(runtime, [&]{ return blockedRemoveRecords.size() == 1; }, "blocked remove records");
        blockRemoveRecords.Remove();

        std::vector<std::unique_ptr<IEventHandle>> blockedPlans;
        auto blockPlans = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>([&](auto& ev) {
            blockedPlans.emplace_back(ev.Release());
        });

        Cerr << "... execute scheme query" << Endl;
        const auto alterTxId = AsyncAlterAddExtraColumn(server, "/Root", "Table");

        WaitFor(runtime, [&]{ return blockedPlans.size() > 0; }, "blocked plans");
        blockPlans.Remove();

        std::vector<std::unique_ptr<IEventHandle>> blockedPutResponses;
        auto blockPutResponses = runtime.AddObserver<TEvBlobStorage::TEvPutResult>([&](auto& ev) {
            auto* msg = ev->Get();
            if (msg->Id.TabletID() == tabletIds[0]) {
                Cerr << "... blocked put response:" << msg->Id << Endl;
                blockedPutResponses.emplace_back(ev.Release());
            }
        });

        Cerr << "... execute second query" << Endl;
        SendSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);
        )");

        WaitFor(runtime, [&]{ return blockedPutResponses.size() > 0; }, "blocked put responses");
        auto wasBlockedPutResponses = blockedPutResponses.size();

        Cerr << "... release blocked plans" << Endl;
        for (auto& ev : std::exchange(blockedPlans, {})) {
            runtime.Send(ev.release(), 0, true);
        }

        WaitFor(runtime, [&]{ return blockedPutResponses.size() > wasBlockedPutResponses; }, "blocked put responses");
        wasBlockedPutResponses = blockedPutResponses.size();

        Cerr << "... release blocked remove records" << Endl;
        for (auto& ev : std::exchange(blockedRemoveRecords, {})) {
            runtime.Send(ev.release(), 0, true);
        }

        WaitFor(runtime, [&]{ return blockedPutResponses.size() > wasBlockedPutResponses; }, "blocked put responses");
        blockPutResponses.Remove();

        Cerr << "... release blocked put responses" << Endl;
        for (auto& ev : std::exchange(blockedPutResponses, {})) {
            runtime.Send(ev.release(), 0, true);
        }

        Cerr << "... finalize" << Endl;
        WaitTxNotification(server, edgeActor, alterTxId);
        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"update":{"value":20},"key":[2]})",
        });
    }

    Y_UNIT_TEST(MustNotLoseSchemaSnapshot) {
        MustNotLoseSchemaSnapshot(false);
    }

    Y_UNIT_TEST(MustNotLoseSchemaSnapshotWithVolatileTx) {
        MustNotLoseSchemaSnapshot(true);
    }

    void RunInternalAlterTable(TServer::TPtr server,
            const std::function<void(NKikimrSchemeOp::TTableDescription&)>& fillAlter)
    {
        auto& runtime = *server->GetRuntime();
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetWorkingDir("/Root");
        tx.SetInternal(true);
        auto& desc = *tx.MutableAlterTable();
        desc.SetName("Table");
        fillAlter(desc);
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        const auto proposed = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL(proposed->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
        WaitTxNotification(server, sender, proposed->Get()->Record.GetTxId());
    }

    Y_UNIT_TEST(ShouldNotSendReplicatedChangesToChangefeedWhenTableHasAsyncIndex) {
        // given
        TPortManager portManager;
        TServerSettings settings(portManager.GetPort(2134), {}, DefaultPQConfig());
        settings.SetUseRealThreads(false).SetDomainName("Root");
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();
        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable()
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}}));
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));
        RunInternalAlterTable(server, [](NKikimrSchemeOp::TTableDescription& desc) {
            auto& config = *desc.MutableReplicationConfig();
            config.SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
            config.SetConsistencyLevel(NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW);
        });
        const auto shard = GetTableShards(server, edgeActor, "/Root/Table").at(0);
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> enqueues(runtime);

        // when
        ApplyChanges(server, shard, ResolveTableId(server, edgeActor, "/Root/Table"), "source", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 10},
        });

        // then
        UNIT_ASSERT_VALUES_EQUAL(enqueues.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(enqueues.front()->Get()->Records.size(), 1u);
    }

    template <typename TPrepareFunc, typename TTestFunc>
    void ShouldBreakLocksOnConcurrentSchemeTx(TPrepareFunc prepare, TTestFunc test, Ydb::StatusIds::StatusCode finalCode = Ydb::StatusIds::ABORTED) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        prepare(server, edgeActor);

        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");

        TString sessionId;
        TString txId;
        KqpSimpleBegin(runtime, sessionId, txId, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 11);");

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleContinue(runtime, sessionId, txId, "SELECT key, value FROM `/Root/Table`;"),
            "{ items { uint32_value: 1 } items { uint32_value: 11 } }");

        test(server, edgeActor);

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, "SELECT 1;"),
            Sprintf("ERROR: %s", Ydb::StatusIds::StatusCode_Name(finalCode).c_str()));

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
        });
    }

    void Nop(TServer::TPtr, const TActorId&) {
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentAlterTable) {
        ShouldBreakLocksOnConcurrentSchemeTx(&Nop, [](TServer::TPtr server, const TActorId& edgeActor) {
            WaitTxNotification(server, edgeActor, AsyncAlterAddExtraColumn(server, "/Root", "Table"));
        });
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentMoveTable) {
        // nop: "Cannot move table with cdc streams"
    }

    void AddIndex(TServer::TPtr server, const TActorId& edgeActor) {
        WaitTxNotification(server, edgeActor, AsyncAlterAddIndex(server, "/Root", "/Root/Table",
            TShardedTableOptions::TIndex{"Index", {"value"}}));
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentAddIndex) {
        ShouldBreakLocksOnConcurrentSchemeTx(&Nop, &AddIndex);
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentMoveIndex) {
        ShouldBreakLocksOnConcurrentSchemeTx(&AddIndex, [](TServer::TPtr server, const TActorId& edgeActor) {
            WaitTxNotification(server, edgeActor, AsyncMoveIndex(server, "/Root/Table", "Index", "MovedIndex"));
        });
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentDropIndex) {
        ShouldBreakLocksOnConcurrentSchemeTx(&AddIndex, [](TServer::TPtr server, const TActorId& edgeActor) {
            WaitTxNotification(server, edgeActor, AsyncAlterDropIndex(server, "/Root", "Table", "Index"));
        }, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentCancelBuildIndex) {
        ui64 buildIndexId = 0;
        auto addIndexWithBlock = [&buildIndexId](TServer::TPtr server, const TActorId&) {
            auto& runtime = *server->GetRuntime();
            TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> blockProgress(runtime);
            buildIndexId = AsyncAlterAddIndex(server, "/Root", "/Root/Table", TShardedTableOptions::TIndex{"Index", {"value"}});
            runtime.WaitFor("Progress", [&]{ return blockProgress.size(); });
            blockProgress.Stop();
        };
        auto cancelBuildIndex = [&buildIndexId](TServer::TPtr server, const TActorId& edgeActor) {
            UNIT_ASSERT(buildIndexId != 0);
            CancelAddIndex(server, "/Root", buildIndexId);
            WaitTxNotification(server, edgeActor, buildIndexId);
        };
        ShouldBreakLocksOnConcurrentSchemeTx(addIndexWithBlock, cancelBuildIndex, Ydb::StatusIds::UNAVAILABLE);
    }

    void AddStream(TServer::TPtr server, const TActorId& edgeActor) {
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream2")));
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentAddStream) {
        ShouldBreakLocksOnConcurrentSchemeTx(&Nop, &AddStream);
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentAlterStream) {
        ShouldBreakLocksOnConcurrentSchemeTx(&AddStream, [](TServer::TPtr server, const TActorId& edgeActor) {
            WaitTxNotification(server, edgeActor, AsyncAlterDisableStream(server, "/Root", "Table", "Stream2"));
        });
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentDropStream) {
        ShouldBreakLocksOnConcurrentSchemeTx(&AddStream, [](TServer::TPtr server, const TActorId& edgeActor) {
            WaitTxNotification(server, edgeActor, AsyncAlterDropStream(server, "/Root", "Table", "Stream2"));
        });
    }

    template <typename TPrepareFunc>
    void ShouldBreakLocksOnFinalizingIndex(TPrepareFunc prepare) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false},
                {"value2", "Uint32", false, false}});
        CreateShardedTable(server, edgeActor, "/Root", "Table", opts);

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            Updates(NKikimrSchemeOp::ECdcStreamFormatJson)));

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> blockProgress(runtime);
        ui64 buildIndexId = prepare(server);
        runtime.WaitFor("Progress", [&]{ return blockProgress.size(); });

        TString sessionId;
        TString txId;
        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");
        KqpSimpleBegin(runtime, sessionId, txId, "UPDATE `/Root/Table` ON (key, value2) VALUES (1, 11);");
        KqpSimpleContinue(runtime, sessionId, txId, "SELECT key, value FROM `/Root/Table`;");

        blockProgress.Unblock().Stop();
        WaitTxNotification(server, edgeActor, buildIndexId);

        auto commitResult = KqpSimpleCommit(runtime, sessionId, txId, "SELECT 1;");

        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
        });

        UNIT_ASSERT_VALUES_EQUAL(
            commitResult,
            Sprintf("ERROR: %s", Ydb::StatusIds::StatusCode_Name(Ydb::StatusIds::ABORTED).c_str()));
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentFinalizeBuildSyncIndex) {
        auto addSyncIndexWithBlock = [](TServer::TPtr server) {
            return AsyncAlterAddIndex(server, "/Root", "/Root/Table", TShardedTableOptions::TIndex{"Index", {"value"}});
        };
        ShouldBreakLocksOnFinalizingIndex(addSyncIndexWithBlock);
    }

    Y_UNIT_TEST(ShouldBreakLocksOnConcurrentFinalizeBuildAsyncIndex) {
        auto addAsyncIndexWithBlock = [](TServer::TPtr server) {
            return AsyncAlterAddIndex(server, "/Root", "/Root/Table", TShardedTableOptions::TIndex{"Index", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync});
        };
        ShouldBreakLocksOnFinalizingIndex(addAsyncIndexWithBlock);
    }

    Y_UNIT_TEST(ResolvedTimestampsContinueAfterMerge) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        SetSplitMergePartCountLimit(&runtime, -1);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithResolvedTimestamps(TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        Cerr << "... prepare" << Endl;
        {
            WaitForContent(server, edgeActor, "/Root/Table/Stream", {
                R"({"resolved":"***"})",
            });

            auto tabletIds = GetTableShards(server, edgeActor, "/Root/Table");
            UNIT_ASSERT_VALUES_EQUAL(tabletIds.size(), 1);

            WaitTxNotification(server, edgeActor, AsyncSplitTable(server, edgeActor, "/Root/Table", tabletIds.at(0), 2));
            WaitForContent(server, edgeActor, "/Root/Table/Stream", {
                R"({"resolved":"***"})",
                R"({"resolved":"***"})",
            });
        }

        auto initialTabletIds = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(initialTabletIds.size(), 2);

        std::vector<std::unique_ptr<IEventHandle>> blockedSplitRequests;
        auto blockSplitRequests = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            if (ev->Get()->Record.GetPartitionRequest().HasCmdSplitMessageGroup()) {
                blockedSplitRequests.emplace_back(ev.Release());
            }
        });

        Cerr << "... merge table" << Endl;
        const auto mergeTxId = AsyncMergeTable(server, edgeActor, "/Root/Table", initialTabletIds);
        WaitFor(runtime, [&]{ return blockedSplitRequests.size() == initialTabletIds.size(); }, "blocked split requests");
        blockSplitRequests.Remove();

        std::vector<std::unique_ptr<IEventHandle>> blockedRegisterRequests;
        auto blockRegisterRequests = runtime.AddObserver<TEvPersQueue::TEvRequest>([&](auto& ev) {
            if (ev->Get()->Record.GetPartitionRequest().HasCmdRegisterMessageGroup()) {
                blockedRegisterRequests.emplace_back(ev.Release());
            }
        });

        ui32 splitResponses = 0;
        auto countSplitResponses = runtime.AddObserver<TEvPersQueue::TEvResponse>([&](auto&) {
            ++splitResponses;
        });

        Cerr << "... release split requests" << Endl;
        for (auto& ev : std::exchange(blockedSplitRequests, {})) {
            runtime.Send(ev.release(), 0, true);
            WaitFor(runtime, [prev = splitResponses, &splitResponses]{ return splitResponses > prev; }, "split response");
        }

        Cerr << "... reboot pq tablet" << Endl;
        RebootTablet(runtime, ResolvePqTablet(runtime, edgeActor, "/Root/Table/Stream", 0), edgeActor);
        countSplitResponses.Remove();

        Cerr << "... release register requests" << Endl;
        blockRegisterRequests.Remove();
        for (auto& ev : std::exchange(blockedRegisterRequests, {})) {
            runtime.Send(ev.release(), 0, true);
        }

        Cerr << "... wait for merge tx notification" << Endl;
        WaitTxNotification(server, edgeActor, mergeTxId);

        Cerr << "... wait for final heartbeat" << Endl;
        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
            R"({"resolved":"***"})",
            R"({"resolved":"***"})",
        });
    }

    Y_UNIT_TEST(ResolvedTimestampForDisplacedUpsert) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        TDisableDataShardLogBatching disableDataShardLogBatching;

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        SetSplitMergePartCountLimit(&runtime, -1);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithVirtualTimestamps(WithResolvedTimestamps(
                TDuration::Seconds(3), Updates(NKikimrSchemeOp::ECdcStreamFormatJson)))));

        Cerr << "... prepare" << Endl;
        WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
        });

        KqpSimpleExec(runtime, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);
            )");

        auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
            R"({"user":"<anonymous>","update":{"value":10},"key":[1],"ts":"***"})",
            R"({"resolved":"***"})",
        });

        // Take the final step
        ui64 lastStep = records.back()["resolved"][0].GetUInteger();
        Cerr << "... last heartbeat at " << lastStep << Endl;

        const auto tableId = ResolveTableId(server, edgeActor, "/Root/Table");
        const auto shards = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        ui64 coordinator = ChangeStateStorage(Coordinator, server->GetSettings().Domain);
        ui64 snapshotStep = lastStep + 3000 - 1;
        ForwardToTablet(runtime, coordinator, edgeActor, new TEvTxProxy::TEvRequirePlanSteps(coordinator, snapshotStep));

        TBlockEvents<TEvMediatorTimecast::TEvGranularUpdate> blockedGranularUpdates(runtime,
            [&](auto& ev) {
                return ev->Get()->Record.GetLatestStep() > snapshotStep;
            });
        TBlockEvents<TEvMediatorTimecast::TEvUpdate> blockedUpdates(runtime,
            [&](auto& ev) {
                return ev->Get()->Record.GetTimeBarrier() > snapshotStep;
            });

        Cerr << "... performing a read from snapshot just before the next heartbeat" << Endl;
        {
            auto req = std::make_unique<TEvDataShard::TEvRead>();
            {
                auto& record = req->Record;
                record.SetReadId(1);
                record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
                record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
                record.AddColumns(1);
                record.AddColumns(2);
                record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
                ui32 key = 1;
                TVector<TCell> keys;
                keys.push_back(TCell::Make(key));
                req->Keys.push_back(TSerializedCellVec(TSerializedCellVec::Serialize(keys)));
                record.MutableSnapshot()->SetStep(snapshotStep);
                record.MutableSnapshot()->SetTxId(Max<ui64>());
            }
            ForwardToTablet(runtime, shards.at(0), edgeActor, req.release());
            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(edgeActor);
            auto* res = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetFinished(), true);
            Cerr << "... read finished" << Endl;
        }
        for (int i = 0; i < 10; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        Cerr << "... starting upsert 1 (expected to displace)" << Endl;
        auto upsert1 = KqpSimpleSend(runtime, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);
            )");
        for (int i = 0; i < 10; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        Cerr << "... starting upsert 2 (expected to displace)" << Endl;
        auto upsert2 = KqpSimpleSend(runtime, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (3, 30);
            )");
        for (int i = 0; i < 10; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        Cerr << "... unblocking updates" << Endl;
        blockedGranularUpdates.Unblock().Stop();
        blockedUpdates.Unblock().Stop();
        for (int i = 0; i < 10; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        Cerr << "... checking the update is logged before the new resolved timestamp" << Endl;
        records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"resolved":"***"})",
            R"({"user":"<anonymous>","update":{"value":10},"key":[1],"ts":"***"})",
            R"({"resolved":"***"})",
            R"({"user":"<anonymous>","update":{"value":20},"key":[2],"ts":"***"})",
            R"({"user":"<anonymous>","update":{"value":30},"key":[3],"ts":"***"})",
            R"({"resolved":"***"})",
        });

        TRowVersion resolved(0, 0);
        for (auto& record : records) {
            if (record.Has("resolved")) {
                resolved.Step = record["resolved"][0].GetUInteger();
                resolved.TxId = record["resolved"][1].GetUInteger();
            }
            if (record.Has("ts")) {
                TRowVersion ts(
                    record["ts"][0].GetUInteger(),
                    record["ts"][1].GetUInteger());
                UNIT_ASSERT_C(resolved < ts,
                    "Record with ts " << ts << " after resolved " << resolved);
            }
        }
    }

    Y_UNIT_TEST(SchemaChanges) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);
        )");

        WaitTxNotification(server, edgeActor, AsyncAlterAddExtraColumn(server, "/Root", "Table"));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value, extra) VALUES (2, 20, 200);
        )");

        WaitTxNotification(server, edgeActor, AsyncAlterDropColumn(server, "/Root", "Table", "extra"));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (3, 30);
        )");

        auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"update":{"extra":200,"value":20},"key":[2]})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"update":{"value":30},"key":[3]})",
        });

        const auto& table = records[1]["tableChanges"][0]["table"];
        UNIT_ASSERT(table.Has("schemaVersion"));
        const auto& pk = table["primaryKeyColumnNames"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(pk.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pk[0].GetString(), "key");
        UNIT_ASSERT_VALUES_EQUAL(table["columns"].GetMap().size(), 3);
        AssertColumn(table, "key", "Uint32", "default");
        AssertColumn(table, "value", "Uint32", "default");
        AssertColumn(table, "extra", "Uint32", "default");

        const auto& droppedTable = records[3]["tableChanges"][0]["table"];
        UNIT_ASSERT(droppedTable["schemaVersion"].GetUInteger() > table["schemaVersion"].GetUInteger());
        UNIT_ASSERT_VALUES_EQUAL(droppedTable["primaryKeyColumnNames"][0].GetString(), "key");
        UNIT_ASSERT_VALUES_EQUAL(droppedTable["columns"].GetMap().size(), 2);
        AssertColumn(droppedTable, "key", "Uint32", "default");
        AssertColumn(droppedTable, "value", "Uint32", "default");
    }

    Ydb::TypedValue Uint32Default(ui32 value) {
        Ydb::TypedValue literal;
        literal.mutable_type()->set_type_id(Ydb::Type::UINT32);
        literal.mutable_value()->set_uint32_value(value);
        return literal;
    }

    Ydb::TypedValue Utf8Default(const TString& value) {
        Ydb::TypedValue literal;
        literal.mutable_type()->set_type_id(Ydb::Type::UTF8);
        literal.mutable_value()->set_text_value(value);
        return literal;
    }

    void AddColumnToBuild(NKikimrIndexBuilder::TColumnBuildSettings& columns, const TString& name,
            const Ydb::TypedValue& defaultValue, const TString& family = {})
    {
        auto* column = columns.add_column();
        column->SetColumnName(name);
        column->mutable_default_from_literal()->CopyFrom(defaultValue);
        if (!family.empty()) {
            column->SetFamily(family);
        }
    }

    ui64 AsyncBuildDefaultColumns(TServer::TPtr server, const TActorId& sender, const TTableId& tableId,
            const NKikimrIndexBuilder::TColumnBuildSettings& columns)
    {
        UNIT_ASSERT(!columns.column().empty());
        auto& runtime = *server->GetRuntime();
        runtime.Send(IEventHandle::Create(MakeTxProxyID(), sender, NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>()));
        const auto buildId = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvAllocateTxIdResult>(sender)->Get()->TxId;
        const auto& first = columns.column(0);
        auto request = CreateBuildColumnRequest(buildId, "/Root", "/Root/Table",
            first.GetColumnName(), first.default_from_literal());
        request->Record.MutableSettings()->mutable_column_build_operation()->CopyFrom(columns);
        runtime.SendToPipe(tableId.PathId.OwnerId, sender, request.release(), 0, GetPipeConfigWithRetries());
        const auto created = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(created->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            created->Get()->Record.DebugString());
        return buildId;
    }

    void CheckColumnBuildRecordFormats(const TChangeRecord& record, const TString& oldValue, const TString& newValue, bool ready)
    {
        const auto formats = {
            NKikimrSchemeOp::ECdcStreamFormatProto,
            NKikimrSchemeOp::ECdcStreamFormatJson,
            NKikimrSchemeOp::ECdcStreamFormatDebeziumJson,
            NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson,
        };

        for (const auto format : formats) {
            THolder<IChangeRecordSerializer> serializer(CreateChangeRecordSerializer({
                .StreamFormat = format,
                .StreamMode = NKikimrSchemeOp::ECdcStreamModeNewAndOldImages,
            }));

            NKikimrClient::TPersQueuePartitionRequest::TCmdWrite cmd;
            serializer->Serialize(cmd, record);
            NKikimrPQClient::TDataChunk chunk;
            UNIT_ASSERT(chunk.ParseFromString(cmd.GetData()));

            if (format == NKikimrSchemeOp::ECdcStreamFormatProto) {
                NKikimrChangeExchange::TChangeRecord proto;
                UNIT_ASSERT(proto.ParseFromString(chunk.GetData()));
                UNIT_ASSERT(proto.HasCdcDataChange());

                const auto checkImage = [&](const auto& image, const TString& value) {
                    UNIT_ASSERT_VALUES_EQUAL(image.TagsSize(), ready ? 2 : 1);
                    UNIT_ASSERT_VALUES_EQUAL(image.GetTags(0), 2);

                    TSerializedCellVec cells;
                    UNIT_ASSERT(TSerializedCellVec::TryParse(image.GetData(), cells));
                    UNIT_ASSERT_VALUES_EQUAL(cells.GetCells().size(), ready ? 2 : 1);
                    UNIT_ASSERT_VALUES_EQUAL(cells.GetCells()[0].AsBuf(), value);

                    if (ready) {
                        UNIT_ASSERT_VALUES_EQUAL(image.GetTags(1), 3);
                        UNIT_ASSERT_VALUES_EQUAL(cells.GetCells()[1].AsBuf(), "built");
                    }
                };

                checkImage(proto.GetCdcDataChange().GetOldImage(), oldValue);
                checkImage(proto.GetCdcDataChange().GetNewImage(), newValue);
                continue;
            }

            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetData(), &json));

            const bool dynamo = format == NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson;
            const auto attribute = [&](const TString& value) -> NJson::TJsonValue {
                return dynamo ? NJson::TJsonMap{{"S", value}} : NJson::TJsonValue(value);
            };

            NJson::TJsonValue expectedOld = NJson::TJsonMap{{"value", attribute(oldValue)}};
            NJson::TJsonValue expectedNew = NJson::TJsonMap{{"value", attribute(newValue)}};

            if (ready) {
                expectedOld["extra"] = attribute("built");
                expectedNew["extra"] = attribute("built");
            }

            const NJson::TJsonValue* oldImage;
            const NJson::TJsonValue* newImage;

            if (format == NKikimrSchemeOp::ECdcStreamFormatJson) {
                oldImage = &json["oldImage"];
                newImage = &json["newImage"];
            } else {
                expectedOld["key"] = attribute("k");
                expectedNew["key"] = attribute("k");
                oldImage = dynamo ? &json["dynamodb"]["OldImage"] : &json["payload"]["before"];
                newImage = dynamo ? &json["dynamodb"]["NewImage"] : &json["payload"]["after"];
            }

            UNIT_ASSERT_C(*oldImage == expectedOld, "format# " << format << ": " << NJson::WriteJson(json));
            UNIT_ASSERT_C(*newImage == expectedNew, "format# " << format << ": " << NJson::WriteJson(json));
        }
    }

    Y_UNIT_TEST(BuildingDefaultColumnVisibilityInAllFormats) {
        TTestPqEnv env(TShardedTableOptions().Columns({
            {"key", "Utf8", true, false},
            {"value", "Utf8", false, false},
        }), NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson), false);

        auto server = env.GetServer();
        auto& runtime = *server->GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableAddColumsWithDefaults(true);

        const auto sender = env.GetEdgeActor();
        const auto tableId = ResolveTableId(server, sender, "/Root/Table");

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (key, value) VALUES ('k', 'old');");
        WaitForContent(server, sender, "/Root/Table/Stream", {
            R"({"update":{},"key":["k"],"newImage":{"value":"old"}})",
        });

        TBlockEvents<TEvDataShard::TEvUploadRowsResponse> backfill(runtime);

        NKikimrIndexBuilder::TColumnBuildSettings columns;
        AddColumnToBuild(columns, "extra", Utf8Default("built"));

        const auto buildId = AsyncBuildDefaultColumns(server, sender, tableId, columns);
        runtime.WaitFor("pending column backfill", [&] { return !backfill.empty(); });

        TMap<ui64, TChangeRecord> records;
        auto observeRecords = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRecords>([&](auto& ev) {
            for (const auto& record : ev->Get()->Records) {
                if (record->GetKind() == TChangeRecord::EKind::CdcDataChange) {
                    const auto* change = dynamic_cast<const TChangeRecord*>(record.Get());
                    UNIT_ASSERT(change);
                    records.emplace(change->GetOrder(), *change);
                }
            }
        });

        ExecSQL(server, sender, "UPDATE `/Root/Table` SET value = 'during' WHERE key = 'k';");
        runtime.WaitFor("CDC record during column build", [&] { return !records.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(records.size(), 1);
        CheckColumnBuildRecordFormats(records.begin()->second, "old", "during", false);

        backfill.Stop().Unblock();
        WaitTxNotification(server, sender, buildId);
        ExecSQL(server, sender, "UPDATE `/Root/Table` SET value = 'after' WHERE key = 'k';");
        runtime.WaitFor("CDC record after column build", [&] { return records.size() >= 2; });

        UNIT_ASSERT_VALUES_EQUAL(records.size(), 2);
        CheckColumnBuildRecordFormats(records.rbegin()->second, "during", "after", true);
    }

    class TColumnBuildCdcFixture {
    private:
        TPortManager PortManager;

    public:
        explicit TColumnBuildCdcFixture(const TShardedTableOptions& options = SimpleTable())
            : Server(new TServer(TServerSettings(PortManager.GetPort(2134), {}, DefaultPQConfig())
                .SetUseRealThreads(false)
                .SetDomainName("Root")))
            , Runtime(*Server->GetRuntime())
            , Sender(Runtime.AllocateEdgeActor())
        {
            Runtime.GetAppData().FeatureFlags.SetEnableAddColumsWithDefaults(true);
            SetupLogging(Runtime);
            InitRoot(Server, Sender);

            const auto [shards, tableId] = CreateShardedTable(Server, Sender, "/Root", "Table", options);
            Shard = shards.at(0);
            TableId = tableId;
        }

        void AddStream(const TCdcStream& stream) {
            WaitTxNotification(Server, Sender, AsyncAlterAddStream(Server, "/Root", "Table", WithSchemaChanges(stream)));
        }

        void Write(const TString& sql) {
            ExecSQL(Server, Sender, sql);
        }

        ui64 BuildColumns(const NKikimrIndexBuilder::TColumnBuildSettings& columns) {
            return AsyncBuildDefaultColumns(Server, Sender, TableId, columns);
        }

        NKikimrSchemeOp::TTableDescription CheckColumns(const TSet<TString>& columns, const TSet<TString>& building = {})
        {
            const auto description = DescribePath(Runtime, TableId.PathId.OwnerId, "/Root/Table");
            TestDescribeResult(description, {
                NLs::CheckColumns("Table", columns, {}, {"key"}, true),
            });

            const auto& table = description.GetPathDescription().GetTable();
            for (const auto& column : table.GetColumns()) {
                UNIT_ASSERT_VALUES_EQUAL_C(column.GetIsBuildInProgress(), building.contains(column.GetName()), column.GetName());
            }
            return table;
        }

        void CheckRows(const TString& expected) {
            UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(Server, "/Root/Table"), expected);
        }

        TVector<NJson::TJsonValue> CheckStream(const TString& name, const TVector<TString>& expected) {
            return WaitForContent(Server, Sender, "/Root/Table/" + name, expected);
        }

        void RebootDataShard() {
            RebootTablet(Runtime, Shard, Sender);
        }

        void RebootSchemeShard() {
            RebootTablet(Runtime, TableId.PathId.OwnerId, Sender);
        }

        TServer::TPtr Server;
        TTestActorRuntime& Runtime;
        TActorId Sender;
        TTableId TableId;
        ui64 Shard;
    };

    Y_UNIT_TEST(BuildSequenceAndPgLiteral) {
        TColumnBuildCdcFixture fixture;
        auto& flags = fixture.Runtime.GetAppData().FeatureFlags;
        flags.SetEnableTablePgTypes(true);
        flags.SetDisablePgCompatibility(false);
        fixture.Write("UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");

        const TString text(80, 'x');
        Ydb::TypedValue literal;
        literal.mutable_type()->mutable_pg_type()->set_type_name("pgtext");
        literal.mutable_value()->set_bytes_value(text);

        NKikimrIndexBuilder::TColumnBuildSettings columns;
        AddColumnToBuild(columns, "label", literal);
        auto* sequence = columns.add_column();
        sequence->SetColumnName("id");
        sequence->set_default_from_sequence("seq");
        sequence->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT64);

        const auto buildId = fixture.BuildColumns(columns);
        WaitTxNotification(fixture.Server, fixture.Sender, buildId);
        fixture.CheckRows(TStringBuilder() << "key = 1, value = 10, label = " << text.Quote() << ", id = 1\n");
    }

    struct TColumnBuildStreamExpectation {
        TCdcStream Stream;
        TVector<TString> Records;
    };

    TVector<TColumnBuildStreamExpectation> ColumnBuildStreamExpectations() {
        return {
            {Updates(NKikimrSchemeOp::ECdcStreamFormatJson, "Updates"), {
                R"({"update":{"value":11},"key":[1]})",
                R"({"update":{"value":30},"key":[3]})",
                R"({"update":{"value":40},"key":[4]})",
                R"({"reset":{"value":12},"key":[1]})",
                R"({"erase":{},"key":[2]})",
            }},

            {NewImage(NKikimrSchemeOp::ECdcStreamFormatJson, "NewImage"), {
                R"({"update":{},"key":[1],"newImage":{"value":11}})",
                R"({"update":{},"key":[3],"newImage":{"value":30}})",
                R"({"update":{},"key":[4],"newImage":{"value":40}})",
                R"({"reset":{},"key":[1],"newImage":{"value":12}})",
                R"({"erase":{},"key":[2]})",
            }},

            {OldImage(NKikimrSchemeOp::ECdcStreamFormatJson, "OldImage"), {
                R"({"update":{},"key":[1],"oldImage":{"value":10}})",
                R"({"update":{},"key":[3]})",
                R"({"update":{},"key":[4]})",
                R"({"reset":{},"key":[1],"oldImage":{"value":11}})",
                R"({"erase":{},"key":[2],"oldImage":{"value":20}})",
            }},

            {NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Images", false, false), {
                R"({"update":{},"key":[1],"oldImage":{"value":10},"newImage":{"value":11}})",
                R"({"update":{},"key":[3],"newImage":{"value":30}})",
                R"({"update":{},"key":[4],"newImage":{"value":40}})",
                R"({"reset":{},"key":[1],"oldImage":{"value":11},"newImage":{"value":12}})",
                R"({"erase":{},"key":[2],"oldImage":{"value":20}})",
            }},
        };
    }

    TString DefaultColumnsSchemaChange(ui64 schemaVersion) {
        NJson::TJsonValue change;
        NJson::ReadJsonTree(R"({"tableChanges":[{"table":{
            "columns":{"key":{"type":"Uint32","family":"default"},
                "value":{"type":"Uint32","family":"default"},
                "extra":{"type":"Uint32","family":"default"},
                "label":{"type":"Utf8","family":"archive"}},
            "columnFamilies":{"default":{"compression":"off","cacheMode":"regular"},
                "archive":{"compression":"lz4","cacheMode":"in_memory"}},
            "primaryKeyColumnNames":["key"],"indexes":{}}}],"ts":"***"})", &change, true);
        change["tableChanges"][0]["table"]["schemaVersion"] = schemaVersion;
        return NJson::WriteJson(change, false);
    }

    TVector<TString> RecordsAfterColumnBuild(NKikimrSchemeOp::ECdcStreamMode mode, bool columnsReady) {
        NJson::TJsonValue update, insert, backfilled;
        NJson::ReadJsonTree(R"({"update":{},"key":[1]})", &update, true);
        NJson::ReadJsonTree(R"({"update":{},"key":[5]})", &insert, true);
        NJson::ReadJsonTree(R"({"update":{},"key":[0]})", &backfilled, true);

        const auto setValues = [&](NJson::TJsonValue& values, ui32 value, bool changed = false) {
            values["value"] = value;
            if (columnsReady) {
                values["extra"] = changed ? 43 : 42;
                values["label"] = changed ? "changed" : "backfilled";
            }
        };
        if (mode == NKikimrSchemeOp::ECdcStreamModeUpdate) {
            setValues(update["update"], 13, true);
            setValues(insert["update"], 50);
            backfilled["update"]["value"] = 1;
        }
        if (mode == NKikimrSchemeOp::ECdcStreamModeOldImage || mode == NKikimrSchemeOp::ECdcStreamModeNewAndOldImages) {
            setValues(update["oldImage"], 12);
            setValues(backfilled["oldImage"], 0);
        }
        if (mode == NKikimrSchemeOp::ECdcStreamModeNewImage || mode == NKikimrSchemeOp::ECdcStreamModeNewAndOldImages) {
            setValues(update["newImage"], 13, true);
            setValues(insert["newImage"], 50);
            setValues(backfilled["newImage"], 1);
        }

        return {
            NJson::WriteJson(update, false),
            NJson::WriteJson(insert, false),
            NJson::WriteJson(backfilled, false),
        };
    }

    class TDefaultColumnsCdcFixture: public TColumnBuildCdcFixture {
    public:
        explicit TDefaultColumnsCdcFixture(bool delayedDelivery)
            : TColumnBuildCdcFixture(SimpleTable().Families({
                {.Name = "default"},
                {.Name = "archive", .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4,
                    .ColumnCacheMode = NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory},
            }))
            , DelayedDelivery(delayedDelivery)
            , Backfill(Runtime)
            , Delivery(Runtime, [this](const auto& ev) {
                return DelayedDelivery && AnyOf(ev->Get()->Records, [](const auto& record) {
                    return record->GetKind() == TChangeRecord::EKind::CdcDataChange;
                });
            })
        {
            Write("UPSERT INTO `/Root/Table` (key, value) VALUES (0, 0), (1, 10), (2, 20);");
            for (const auto& stream : Streams) {
                AddStream(stream.Stream);
            }
        }

        void StartBuild() {
            NKikimrIndexBuilder::TColumnBuildSettings columns;
            AddColumnToBuild(columns, "extra", Uint32Default(42));
            AddColumnToBuild(columns, "label", Utf8Default("backfilled"), "archive");

            // Hold a committed batch's acknowledgement: defaults are already
            // stored in row 0, but the build has not finished.
            BuildId = BuildColumns(columns);
            Runtime.WaitFor("committed column backfill batch", [&] { return !Backfill.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(Backfill.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));

            const auto table = CheckColumns({"key", "value", "extra", "label"}, {"extra", "label"});
            BuildingSchemaVersion = table.GetTableSchemaVersion();
        }

        void CheckBuildingColumns() {
            const auto table = CheckColumns({"key", "value", "extra", "label"}, {"extra", "label"});
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableSchemaVersion(), BuildingSchemaVersion);
        }

        void WriteDuringBuild() {
            Write("UPDATE `/Root/Table` SET value = 11 WHERE key = 1;");
            Write("UPSERT INTO `/Root/Table` (key, value) VALUES (3, 30);");
            Write("INSERT INTO `/Root/Table` (key, value) VALUES (4, 40);");
            Write("REPLACE INTO `/Root/Table` (key, value) VALUES (1, 12);");
            Write("DELETE FROM `/Root/Table` WHERE key = 2;");
        }

        void CheckRecordsDuringBuild() {
            if (!DelayedDelivery) {
                CheckStreams();
                return;
            }

            Runtime.WaitFor("CDC bodies for every stream", [&] { return Delivery.size() >= Streams.size(); });
            for (const auto& ev : Delivery) {
                for (const auto& record : ev->Get()->Records) {
                    const auto* change = dynamic_cast<const TChangeRecord*>(record.Get());
                    UNIT_ASSERT(change);
                    QueuedSchemas.push_back(change->GetSchema());
                    UNIT_ASSERT_VALUES_EQUAL(change->GetSchemaVersion(), BuildingSchemaVersion);
                }
            }
            for (const auto& stream : Streams) {
                UNIT_ASSERT(GetRecords(Runtime, Sender, "/Root/Table/" + stream.Stream.Name, 0).empty());
            }
        }

        void CompleteBuild() {
            Backfill.Stop().Unblock();
            WaitTxNotification(Server, Sender, BuildId);
            ColumnsReady = true;
            FinishedSchemaVersion = CheckColumns({"key", "value", "extra", "label"}).GetTableSchemaVersion();
        }

        void CancelBuild() {
            CancelAddIndex(Server, "/Root", BuildId);
            WaitTxNotification(Server, Sender, BuildId);
            Backfill.Stop();
            FinishedSchemaVersion = CheckColumns({"key", "value"}).GetTableSchemaVersion();
        }

        void DeliverRecords() {
            // Queued records retain the building schema after it is replaced
            // by finalization, including when cancellation removes the columns.
            for (const auto& schema : QueuedSchemas) {
                TSet<TString> building;
                for (const auto& [tag, column] : schema->Columns) {
                    if (column.IsBuildInProgress) {
                        building.insert(column.Name);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(building, (TSet<TString>{"extra", "label"}));
            }

            if (ColumnsReady) {
                const auto schemaChange = DefaultColumnsSchemaChange(FinishedSchemaVersion);
                for (auto& stream : Streams) {
                    stream.Records.push_back(schemaChange);
                }
            }
            Delivery.Stop().Unblock();
            CheckStreams();
        }

        void CheckFinishedColumns() {
            TSet<TString> columns{"key", "value"};
            if (ColumnsReady) {
                columns.insert("extra");
                columns.insert("label");
            }
            const auto table = CheckColumns(columns);
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableSchemaVersion(), FinishedSchemaVersion);
        }

        void CheckBackfilledRows() {
            TStringBuilder expected;
            for (const auto [key, value] : {std::pair{0, 0}, {1, 12}, {3, 30}, {4, 40}}) {
                expected << "key = " << key << ", value = " << value;
                if (ColumnsReady) {
                    expected << ", extra = 42, label = backfilled";
                }
                expected << '\n';
            }

            // Row 0 was backfilled and never touched; the other rows were written during the build.
            CheckRows(expected);
        }

        void WriteAfterBuild() {
            if (ColumnsReady) {
                Write("UPDATE `/Root/Table` SET value = 13, extra = 43, label = 'changed' WHERE key = 1;");
            } else {
                Write("UPDATE `/Root/Table` SET value = 13 WHERE key = 1;");
            }
            Write("INSERT INTO `/Root/Table` (key, value) VALUES (5, 50);");
            Write("UPDATE `/Root/Table` SET value = 1 WHERE key = 0;");
        }

        void CheckRecordsAfterBuild() {
            constexpr size_t changesDuringBuild = 5;
            for (auto& stream : Streams) {
                const auto afterBuild = RecordsAfterColumnBuild(stream.Stream.Mode, ColumnsReady);
                stream.Records.insert(stream.Records.end(), afterBuild.begin(), afterBuild.end());
                const auto records = CheckStream(stream.Stream.Name, stream.Records);

                size_t schemaEvents = 0;
                for (size_t pos = 0; pos < records.size(); ++pos) {
                    if (records[pos].Has("tableChanges")) {
                        ++schemaEvents;
                        UNIT_ASSERT_VALUES_EQUAL(pos, changesDuringBuild);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(schemaEvents, ColumnsReady ? 1 : 0);
            }
        }

    private:
        void CheckStreams() {
            for (const auto& stream : Streams) {
                CheckStream(stream.Stream.Name, stream.Records);
            }
        }

        const bool DelayedDelivery;
        bool ColumnsReady = false;
        ui64 BuildId = 0;
        ui64 BuildingSchemaVersion = 0;
        ui64 FinishedSchemaVersion = 0;
        TVector<TColumnBuildStreamExpectation> Streams = ColumnBuildStreamExpectations();
        TVector<TUserTable::TCPtr> QueuedSchemas;
        TBlockEvents<TEvDataShard::TEvUploadRowsResponse> Backfill;
        TBlockEvents<NChangeExchange::TEvChangeExchange::TEvRecords> Delivery;
    };

    Y_UNIT_TEST_QUAD(BuildingDefaultColumnsComplete, Reboot, DelayedDelivery) {
        TDefaultColumnsCdcFixture fixture(DelayedDelivery);
        fixture.StartBuild();
        if (Reboot) {
            fixture.RebootDataShard();
            fixture.CheckBuildingColumns();
        }

        fixture.WriteDuringBuild();
        fixture.CheckRecordsDuringBuild();
        if (Reboot) {
            fixture.RebootSchemeShard();
            fixture.CheckBuildingColumns();
        }

        fixture.CompleteBuild();
        fixture.DeliverRecords();
        if (Reboot) {
            fixture.RebootDataShard();
            fixture.RebootSchemeShard();
            fixture.CheckFinishedColumns();
        }

        fixture.CheckBackfilledRows();
        fixture.WriteAfterBuild();
        fixture.CheckRecordsAfterBuild();
    }

    Y_UNIT_TEST_QUAD(BuildingDefaultColumnsCancel, Reboot, DelayedDelivery) {
        TDefaultColumnsCdcFixture fixture(DelayedDelivery);
        fixture.StartBuild();
        if (Reboot) {
            fixture.RebootDataShard();
            fixture.CheckBuildingColumns();
        }

        fixture.WriteDuringBuild();
        fixture.CheckRecordsDuringBuild();
        if (Reboot) {
            fixture.RebootSchemeShard();
            fixture.CheckBuildingColumns();
        }

        fixture.CancelBuild();
        fixture.DeliverRecords();
        if (Reboot) {
            fixture.RebootDataShard();
            fixture.RebootSchemeShard();
            fixture.CheckFinishedColumns();
        }

        fixture.CheckBackfilledRows();
        fixture.WriteAfterBuild();
        fixture.CheckRecordsAfterBuild();
    }

    TString FirstDefaultColumnSchemaChange(ui64 schemaVersion) {
        NJson::TJsonValue change;
        NJson::ReadJsonTree(R"({"tableChanges":[{"table":{
            "columns":{"key":{"type":"Uint32","family":"default"},
                "value":{"type":"Uint32","family":"default"},
                "a":{"type":"Uint32","family":"default"}},
            "columnFamilies":{"default":{"compression":"off","cacheMode":"regular"}},
            "primaryKeyColumnNames":["key"],"indexes":{}}}],"ts":"***"})", &change, true);
        change["tableChanges"][0]["table"]["schemaVersion"] = schemaVersion;
        return NJson::WriteJson(change, false);
    }

    class TSequentialColumnBuildCdcFixture: public TColumnBuildCdcFixture {
    public:
        TSequentialColumnBuildCdcFixture() {
            AddStream(NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormatJson, "Stream", false, false));
            Write("UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");
        }

        void BuildFirstColumn() {
            NKikimrIndexBuilder::TColumnBuildSettings columns;
            AddColumnToBuild(columns, "a", Uint32Default(42));
            WaitTxNotification(Server, Sender, BuildColumns(columns));

            const auto table = CheckColumns({"key", "value", "a"});
            Write("UPDATE `/Root/Table` SET value = 11, a = 43 WHERE key = 1;");
            Expected = {
                R"({"update":{},"key":[1],"newImage":{"value":10}})",
                FirstDefaultColumnSchemaChange(table.GetTableSchemaVersion()),
                R"({"update":{},"key":[1],"oldImage":{"value":10,"a":42},"newImage":{"value":11,"a":43}})",
            };
            CheckStream("Stream", Expected);
        }

        void StartSecondBuild() {
            Backfill = MakeHolder<TBlockEvents<TEvDataShard::TEvUploadRowsResponse>>(Runtime);
            NKikimrIndexBuilder::TColumnBuildSettings columns;
            AddColumnToBuild(columns, "b", Utf8Default("cancelled"));
            SecondBuildId = BuildColumns(columns);

            Runtime.WaitFor("committed B backfill batch", [&] { return !Backfill->empty(); });
            UNIT_ASSERT_VALUES_EQUAL(Backfill->front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
        }

        void CheckSecondBuild() {
            CheckColumns({"key", "value", "a", "b"}, {"b"});
        }

        void WriteDuringSecondBuild() {
            Write("UPDATE `/Root/Table` SET value = 12 WHERE key = 1;");
            Write("INSERT INTO `/Root/Table` (key, value) VALUES (2, 20);");
            Write("REPLACE INTO `/Root/Table` (key, value, a) VALUES (1, 13, 44);");

            Expected.insert(Expected.end(), {
                R"({"update":{},"key":[1],"oldImage":{"value":11,"a":43},"newImage":{"value":12,"a":43}})",
                R"({"update":{},"key":[2],"newImage":{"value":20,"a":42}})",
                R"({"reset":{},"key":[1],"oldImage":{"value":12,"a":43},"newImage":{"value":13,"a":44}})",
            });
            CheckStream("Stream", Expected);
        }

        void CancelSecondBuild() {
            CancelAddIndex(Server, "/Root", SecondBuildId);
            WaitTxNotification(Server, Sender, SecondBuildId);
            Backfill->Stop();
        }

        void CheckCancelledBuild() {
            CheckColumns({"key", "value", "a"});
            CheckRows("key = 1, value = 13, a = 44\nkey = 2, value = 20, a = 42\n");
        }

        void WriteAfterCancellation() {
            Write("UPDATE `/Root/Table` SET value = 14, a = 45 WHERE key = 1;");
            Write("INSERT INTO `/Root/Table` (key, value) VALUES (3, 30);");
            Write("DELETE FROM `/Root/Table` WHERE key = 2;");

            Expected.insert(Expected.end(), {
                R"({"update":{},"key":[1],"oldImage":{"value":13,"a":44},"newImage":{"value":14,"a":45}})",
                R"({"update":{},"key":[3],"newImage":{"value":30,"a":42}})",
                R"({"erase":{},"key":[2],"oldImage":{"value":20,"a":42}})",
            });
            const auto records = CheckStream("Stream", Expected);
            UNIT_ASSERT_VALUES_EQUAL(CountIf(records, [](const auto& record) { return record.Has("tableChanges"); }), 1);
            CheckRows("key = 1, value = 14, a = 45\nkey = 3, value = 30, a = 42\n");
        }

    private:
        ui64 SecondBuildId = 0;
        TVector<TString> Expected;
        THolder<TBlockEvents<TEvDataShard::TEvUploadRowsResponse>> Backfill;
    };

    Y_UNIT_TEST_TWIN(BuildingDefaultColumnThenCancel, Reboot) {
        TSequentialColumnBuildCdcFixture fixture;
        fixture.BuildFirstColumn();
        if (Reboot) {
            fixture.RebootDataShard();
        }

        // Building B must preserve the visibility of the completed column A.
        fixture.StartSecondBuild();
        if (Reboot) {
            fixture.RebootSchemeShard();
        }
        fixture.CheckSecondBuild();
        fixture.WriteDuringSecondBuild();

        fixture.CancelSecondBuild();
        if (Reboot) {
            fixture.RebootDataShard();
            fixture.RebootSchemeShard();
        }
        fixture.CheckCancelledBuild();
        fixture.WriteAfterCancellation();
    }

    Y_UNIT_TEST(SchemaChangesIndexes) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        WaitTxNotification(server, edgeActor, AsyncAlterAddIndex(server, "/Root", "/Root/Table",
            TShardedTableOptions::TIndex{"by_value", {"value"}}));

        auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"tableChanges":"***","ts":"***"})",
        });
        const auto& added = records[0]["tableChanges"][0]["table"];
        UNIT_ASSERT(added.Has("schemaVersion"));
        UNIT_ASSERT_VALUES_EQUAL(added["columns"].GetMap().size(), 2);
        const auto& index = added["indexes"]["by_value"];
        UNIT_ASSERT_VALUES_EQUAL(added["indexes"].GetMap().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(index["type"].GetString(), "GlobalSync");
        UNIT_ASSERT_VALUES_EQUAL(index["indexColumns"][0].GetString(), "value");
        UNIT_ASSERT_VALUES_EQUAL(index["dataColumns"].GetArray().size(), 0);

        WaitTxNotification(server, edgeActor, AsyncAlterAddExtraColumn(server, "/Root", "Table"));
        WaitTxNotification(server, edgeActor, AsyncAlterDropIndex(server, "/Root", "Table", "by_value"));

        records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
        });
        const auto& altered = records[1]["tableChanges"][0]["table"];
        UNIT_ASSERT(altered["columns"].Has("extra"));
        UNIT_ASSERT_VALUES_EQUAL(altered["indexes"]["by_value"]["type"].GetString(), "GlobalSync");

        const auto& dropped = records[2]["tableChanges"][0]["table"];
        UNIT_ASSERT(dropped.Has("indexes"));
        UNIT_ASSERT_VALUES_EQUAL(dropped["indexes"].GetMap().size(), 0);
        UNIT_ASSERT(dropped["schemaVersion"].GetUInteger() > altered["schemaVersion"].GetUInteger());
    }

    Y_UNIT_TEST(SchemaChangesAsyncIndex) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        WaitTxNotification(server, edgeActor, AsyncAlterAddIndex(server, "/Root", "/Root/Table",
            TShardedTableOptions::TIndex{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}));

        auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"tableChanges":"***","ts":"***"})",
        });
        const auto& index = records[0]["tableChanges"][0]["table"]["indexes"]["by_value"];
        UNIT_ASSERT_VALUES_EQUAL(index["type"].GetString(), "GlobalAsync");
        UNIT_ASSERT_VALUES_EQUAL(index["indexColumns"][0].GetString(), "value");
        UNIT_ASSERT_VALUES_EQUAL(index["dataColumns"].GetArray().size(), 0);

        WaitTxNotification(server, edgeActor, AsyncAlterDropIndex(server, "/Root", "Table", "by_value"));

        records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
        });
        const auto& dropped = records[1]["tableChanges"][0]["table"];
        UNIT_ASSERT(dropped.Has("indexes"));
        UNIT_ASSERT_VALUES_EQUAL(dropped["indexes"].GetMap().size(), 0);
        UNIT_ASSERT(dropped["schemaVersion"].GetUInteger()
            > records[0]["tableChanges"][0]["table"]["schemaVersion"].GetUInteger());
    }

    Y_UNIT_TEST(SchemaChangesCanceledIndexBuild) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> blockBuild(runtime);
        const auto buildIndexId = AsyncAlterAddIndex(server, "/Root", "/Root/Table",
            TShardedTableOptions::TIndex{"by_value", {"value"}});
        runtime.WaitFor("Build index request", [&]{ return blockBuild.size(); });
        CancelAddIndex(server, "/Root", buildIndexId);
        WaitTxNotification(server, edgeActor, buildIndexId);
        blockBuild.Stop();

        WaitTxNotification(server, edgeActor, AsyncAlterAddExtraColumn(server, "/Root", "Table"));
        const auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"tableChanges":"***","ts":"***"})",
        });
        const auto& table = records[0]["tableChanges"][0]["table"];
        UNIT_ASSERT(table["columns"].Has("extra"));
        UNIT_ASSERT(table.Has("indexes"));
        UNIT_ASSERT_VALUES_EQUAL(table["indexes"].GetMap().size(), 0);
    }

    Y_UNIT_TEST(UnnamedColumnFamilyAlter) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        const auto edgeActor = server->GetRuntime()->AllocateEdgeActor();
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable().Families({
            {.Name = "default", .DataPoolKind = "hdd"},
        }));

        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Id = 1, .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4}));
        WaitTxNotification(server, edgeActor, AsyncSetEnableFilterByKey(server, "/Root", "Table", true));
    }

    Y_UNIT_TEST_TWIN(SchemaChangesColumnFamilies, Zstd) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableRowTableZstdCompression(Zstd);
        const auto edgeActor = runtime.AllocateEdgeActor();
        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable());
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10);");
        WaitTxNotification(server, edgeActor, AsyncSetColumnFamily(server, "/Root", "Table", "value",
            {.Name = "archive",
                .ColumnCodec = Zstd ? NKikimrSchemeOp::ColumnCodecZSTD : NKikimrSchemeOp::ColumnCodecLZ4,
                .ColumnCodecLevel = Zstd ? TMaybe<i32>(7) : TMaybe<i32>(),
                .DataPoolKind = "hdd"}));
        ExecSQL(server, edgeActor, "UPSERT INTO `/Root/Table` (key, value) VALUES (2, 20);");
        const auto shards = GetTableShards(server, edgeActor, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        RebootTablet(runtime, shards.front(), edgeActor);
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "archive", .ColumnCodec = NKikimrSchemeOp::ColumnCodecPlain}));
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "empty", .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4}));
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "archive", .DataPoolKind = "test", .AllowOtherDataPoolKinds = false}));
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "archive", .ResetDataPoolKind = true}));
        RebootTablet(runtime, shards.front(), edgeActor);
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "archive", .ColumnCacheMode = NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory}));
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "archive", .ColumnCacheMode = NKikimrSchemeOp::ColumnCacheModeRegular}));
        WaitTxNotification(server, edgeActor, AsyncAlterAddColumnToFamily(server, "/Root", "Table", "extra", "archive"));
        WaitTxNotification(server, edgeActor, AsyncSetColumnFamily(server, "/Root", "Table", "value",
            {.Name = "default"}));
        WaitTxNotification(server, edgeActor, AsyncAlterDropColumn(server, "/Root", "Table", "extra"));
        WaitTxNotification(server, edgeActor, AsyncSetEnableFilterByKey(server, "/Root", "Table", true));

        const auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":10},"key":[1]})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
        });

        const auto tableAt = [&](size_t index) -> const NJson::TJsonValue& {
            return records[index]["tableChanges"][0]["table"];
        };

        const auto& added = tableAt(1);
        AssertColumn(added, "key", "Uint32", "default");
        AssertColumn(added, "value", "Uint32", "archive");
        UNIT_ASSERT_VALUES_EQUAL(added["columnFamilies"].GetMap().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(added["columnFamilies"]["default"]["compression"].GetString(), "off");
        AssertFamily(added, "archive", Zstd ? "zstd" : "lz4", "regular");
        if (Zstd) {
            UNIT_ASSERT_VALUES_EQUAL(added["columnFamilies"]["archive"]["compressionLevel"].GetInteger(), 7);
        } else {
            UNIT_ASSERT(!added["columnFamilies"]["archive"].Has("compressionLevel"));
        }

        const auto& modified = tableAt(3);
        AssertFamily(modified, "archive", "off", "regular");
        UNIT_ASSERT(!modified["columnFamilies"]["archive"].Has("compressionLevel"));
        AssertColumn(modified, "value", "Uint32", "archive");

        const auto& empty = tableAt(4);
        UNIT_ASSERT_VALUES_EQUAL(empty["columnFamilies"].GetMap().size(), 3);
        AssertFamily(empty, "empty", "lz4", "regular");
        AssertFamily(empty, "archive", "off", "regular");

        AssertFamily(tableAt(5), "archive", "off", "regular", "test");
        AssertFamily(tableAt(6), "archive", "off", "regular");
        AssertFamily(tableAt(7), "archive", "off", "in_memory");
        AssertFamily(tableAt(8), "archive", "off", "regular");
        AssertColumn(tableAt(9), "extra", "Uint32", "archive");
        AssertColumn(tableAt(10), "value", "Uint32", "default");
        AssertColumn(tableAt(10), "extra", "Uint32", "archive");

        const auto& droppedColumn = tableAt(11);
        UNIT_ASSERT(!droppedColumn["columns"].Has("extra"));
        AssertFamily(droppedColumn, "empty", "lz4", "regular");
    }

    Y_UNIT_TEST(SchemaChangesColumnFamilyCompressionLevel) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );
        auto& runtime = *server->GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableRowTableZstdCompression(true);
        const auto edgeActor = runtime.AllocateEdgeActor();
        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", SimpleTable()
            .Families({{.Name = "default", .ColumnCodec = NKikimrSchemeOp::ColumnCodecZSTD}}));
        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        // The effective default is already 1, so specifying it does not change the schema.
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "default", .ColumnCodecLevel = 1}));
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "default", .ColumnCodecLevel = 0}));
        const auto shards = GetTableShards(server, edgeActor, "/Root/Table");
        RebootTablet(runtime, shards.at(0), edgeActor);
        WaitTxNotification(server, edgeActor, AsyncAlterColumnFamily(server, "/Root", "Table",
            {.Name = "default", .ColumnCodecLevel = 7}));

        const auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"tableChanges":"***","ts":"***"})",
            R"({"tableChanges":"***","ts":"***"})",
        });
        for (size_t index = 0; index < records.size(); ++index) {
            const auto& table = records[index]["tableChanges"][0]["table"];
            AssertFamily(table, "default", "zstd", "regular");
            UNIT_ASSERT_VALUES_EQUAL(table["columnFamilies"]["default"]["compressionLevel"].GetUIntegerRobust(),
                index == 0 ? 0 : 7);
        }
    }

    Y_UNIT_TEST(SchemaChangesCompositePrimaryKey) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions()
            .Columns({
                {"key1", "Uint32", true, false},
                {"key2", "Uint32", true, false},
                {"value", "Uint32", false, false},
            }));

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key1, key2, value) VALUES (1, 10, 100);
        )");

        WaitTxNotification(server, edgeActor, AsyncAlterAddExtraColumn(server, "/Root", "Table"));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key1, key2, value, extra) VALUES (2, 20, 200, 2000);
        )");

        auto records = WaitForContent(server, edgeActor, "/Root/Table/Stream", {
            R"({"update":{"value":100},"key":[1,10]})",
            R"({"tableChanges":"***","ts":"***"})",
            R"({"update":{"extra":2000,"value":200},"key":[2,20]})",
        });

        const auto& table = records[1]["tableChanges"][0]["table"];
        UNIT_ASSERT(table.Has("schemaVersion"));
        const auto& pk = table["primaryKeyColumnNames"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(pk.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(pk[0].GetString(), "key1");
        UNIT_ASSERT_VALUES_EQUAL(pk[1].GetString(), "key2");
        UNIT_ASSERT_VALUES_EQUAL(table["columns"].GetMap().size(), 4);
        AssertColumn(table, "key1", "Uint32", "default");
        AssertColumn(table, "key2", "Uint32", "default");
        AssertColumn(table, "value", "Uint32", "default");
        AssertColumn(table, "extra", "Uint32", "default");
    }

    Y_UNIT_TEST(SchemaChangesMultipleShards) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
        );

        auto& runtime = *server->GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();

        SetupLogging(runtime);
        InitRoot(server, edgeActor);
        CreateShardedTable(server, edgeActor, "/Root", "Table", TShardedTableOptions().Shards(2));

        WaitTxNotification(server, edgeActor, AsyncAlterAddStream(server, "/Root", "Table",
            WithSchemaChanges(Updates(NKikimrSchemeOp::ECdcStreamFormatJson))));

        ExecSQL(server, edgeActor, R"(
            UPSERT INTO `/Root/Table` (key, value) VALUES (1, 10), (2, 20);
        )");

        WaitTxNotification(server, edgeActor, AsyncAlterAddExtraColumn(server, "/Root", "Table"));
        WaitTxNotification(server, edgeActor, AsyncSetColumnFamily(server, "/Root", "Table", "value",
            {.Name = "archive", .ColumnCodec = NKikimrSchemeOp::ColumnCodecLZ4}));

        const auto& pqDesc = GetTopicDescription(runtime, edgeActor, "/Root/Table/Stream");
        const size_t partitionCount = pqDesc.GetPartitions().size();
        UNIT_ASSERT_C(partitionCount >= 1, "CDC stream must have at least one partition");

        TVector<TVector<std::pair<TString, TString>>> records(partitionCount);
        for (ui32 iteration = 0; ; ++iteration) {
            UNIT_ASSERT_C(iteration < 60, "Timed out waiting for schema change records in all partitions");

            bool allHaveSchemaChanges = true;
            for (ui32 i = 0; i < records.size(); ++i) {
                records[i] = GetRecords(runtime, edgeActor, "/Root/Table/Stream", i);
                const size_t schemaChanges = CountIf(records[i], [](const auto& rec) {
                    return rec.second.Contains("tableChanges");
                });
                allHaveSchemaChanges = allHaveSchemaChanges && schemaChanges >= 2;
            }
            if (allHaveSchemaChanges) {
                break;
            }
            SimulateSleep(server, TDuration::Seconds(1));
        }

        TVector<TString> schemaChangeBodies;
        for (const auto& partitionRecords : records) {
            TVector<TString> partitionSchemaChanges;
            for (const auto& rec : partitionRecords) {
                if (rec.second.Contains("tableChanges")) {
                    partitionSchemaChanges.push_back(rec.second);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(partitionSchemaChanges.size(), 2);
            if (schemaChangeBodies.empty()) {
                schemaChangeBodies = std::move(partitionSchemaChanges);
            } else {
                for (size_t i = 0; i < schemaChangeBodies.size(); ++i) {
                    AssertJsonsEqual(partitionSchemaChanges[i], schemaChangeBodies[i]);
                }
            }
        }

        AssertJsonsEqual(schemaChangeBodies[0], R"({"tableChanges":"***","ts":"***"})");
        AssertJsonsEqual(schemaChangeBodies[1], R"({"tableChanges":"***","ts":"***"})");

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(schemaChangeBodies[0], &json));
        const auto& table = json["tableChanges"][0]["table"];
        UNIT_ASSERT(table.Has("schemaVersion"));
        const auto& pk = table["primaryKeyColumnNames"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(pk.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pk[0].GetString(), "key");
        UNIT_ASSERT_VALUES_EQUAL(table["columns"].GetMap().size(), 3);
        AssertColumn(table, "key", "Uint32", "default");
        AssertColumn(table, "value", "Uint32", "default");
        AssertColumn(table, "extra", "Uint32", "default");

        NJson::TJsonValue familyJson;
        UNIT_ASSERT(NJson::ReadJsonTree(schemaChangeBodies[1], &familyJson));
        const auto& familyTable = familyJson["tableChanges"][0]["table"];
        AssertColumn(familyTable, "value", "Uint32", "archive");
        AssertFamily(familyTable, "archive", "lz4", "regular");
    }

} // Cdc

} // NKikimr

template <>
void Out<std::pair<TString, TString>>(IOutputStream& output, const std::pair<TString, TString>& x) {
    output << x.first << ":" << x.second;
}

template <>
void Out<std::pair<std::string, std::string>>(IOutputStream& output, const std::pair<std::string, std::string>& x) {
    output << x.first << ":" << x.second;
}

void AppendToString(TString& dst, const std::pair<TString, TString>& x) {
    TStringOutput output(dst);
    output << x;
}
