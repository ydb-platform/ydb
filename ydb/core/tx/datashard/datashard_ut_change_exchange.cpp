#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include "datashard_ut_common_kqp.h"

#include <ydb/core/base/hive.h>
#include <ydb/core/base/path.h>
#include <ydb/core/change_exchange/change_sender.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/events_internal.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/datastreams/datastreams.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/persqueue.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/string/strip.h>

#include <optional>

namespace NKikimr {

using namespace NDataShard;
using namespace NDataShard::NKqpHelpers;
using namespace Tests;
using namespace NSchemeShardUT_Private;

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

        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (1, 10);");
        ExecSQL(server, sender, "UPSERT INTO `/Root/Table` (pkey, ikey) VALUES (2, 20);", true, Ydb::StatusIds::OVERLOADED);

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
                .SetEnableTopicMessageMeta(true)
                .SetEnableChangefeedInitialScan(true)
                .SetEnableUuidAsPrimaryKey(true)
                .SetEnableTablePgTypes(true)
                .SetEnableTableDatetime64(true)
                .SetEnableParameterizedDecimal(true)
                .SetEnablePgSyntax(true)
                .SetEnableTopicSplitMerge(true)
                .SetEnablePQConfigTransactionsAtSchemeShard(true)
                .SetEnableTopicAutopartitioningForCDC(true);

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

    TCdcStream KeysOnly(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream") {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeKeysOnly,
            .Format = format,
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

    TCdcStream NewAndOldImages(NKikimrSchemeOp::ECdcStreamFormat format, const TString& name = "Stream") {
        return TCdcStream{
            .Name = name,
            .Mode = NKikimrSchemeOp::ECdcStreamModeNewAndOldImages,
            .Format = format,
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
                const TVector<TString>& queries, const TVector<TString>& records, bool checkKey = true)
        {
            TTestPqEnv env(tableDesc, streamDesc);

            for (const auto& query : queries) {
                ExecSQL(env.GetServer(), env.GetEdgeActor(), query);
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
                const TVector<TString>& queries, const TVector<TString>& records, bool checkKey = true)
        {
            TTestYdsEnv env(tableDesc, streamDesc);

            for (const auto& query : queries) {
                ExecSQL(env.GetServer(), env.GetEdgeActor(), query);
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
        static void WaitForContent(NYdb::NTopic::IReadSession* reader, const TVector<std::pair<TString, TMessageMeta>>& records) {
            ui32 reads = 0;
            while (reads < records.size()) {
                auto ev = reader->GetEvent(true);
                UNIT_ASSERT(ev);

                NYdb::NTopic::TPartitionSession::TPtr pStream;
                if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev)) {
                    pStream = data->GetPartitionSession();
                    for (const auto& item : data->GetMessages()) {
                        const auto& [body, meta] = records.at(reads++);
                        AssertJsonsEqual(TString{item.GetData()}, body);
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
                const TVector<TString>& queries, const TVector<std::pair<TString, TMessageMeta>>& records)
        {
            TTestTopicEnv env(tableDesc, streamDesc);

            for (const auto& query : queries) {
                ExecSQL(env.GetServer(), env.GetEdgeActor(), query);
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
                const TVector<TString>& queries, const TVector<TString>& records, bool checkKey = true)
        {
            Y_UNUSED(checkKey);

            TVector<std::pair<TString, TMessageMeta>> recordsWithMetadata(Reserve(records.size()));
            for (const auto& record : records) {
                recordsWithMetadata.emplace_back(record, TMessageMeta());
            }

            Read(tableDesc, streamDesc, queries, recordsWithMetadata);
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

    static TString FormatCdcVisibilityReadResult(const TEvDataShard::TEvReadResult& result) {
        UNIT_ASSERT_VALUES_EQUAL_C(result.Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS,
            result.Record.DebugString());
        TStringBuilder text;
        for (size_t row = 0; row < result.GetRowsCount(); ++row) {
            const auto cells = result.GetCells(row);
            for (size_t column = 0; column < cells.size(); ++column) {
                if (column) {
                    text << ", ";
                }
                UNIT_ASSERT(!cells[column].IsNull());
                text << cells[column].AsValue<ui32>();
            }
            text << "\n";
        }
        return text;
    }

    class TCdcVisibilitySnapshotReader {
    public:
        explicit TCdcVisibilitySnapshotReader(TTestActorRuntime& runtime)
            : Runtime(runtime)
        {}

        TString ReadKey(const TTableId& tableId, ui64 shard, ui32 key) {
            if (!Snapshot) {
                Snapshot = AcquireReadSnapshot(Runtime, "/Root");
            }

            const auto sender = Runtime.AllocateEdgeActor();
            auto request = MakeHolder<TEvDataShard::TEvRead>();
            request->Record.SetReadId(1);
            request->Record.MutableTableId()->SetOwnerId(tableId.PathId.OwnerId);
            request->Record.MutableTableId()->SetTableId(tableId.PathId.LocalPathId);
            request->Record.MutableTableId()->SetSchemaVersion(tableId.SchemaVersion);
            Snapshot->ToProto(request->Record.MutableSnapshot());
            request->Record.AddColumns(1);
            request->Record.AddColumns(2);
            request->Record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
            request->Keys.emplace_back(TVector<TCell>{TCell::Make(key)});
            // An explicit snapshot protects this version from later immediate
            // writes without requiring the newer transaction/lock test helpers.
            Runtime.SendToPipe(shard, sender, request.Release());
            auto result = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(sender);
            UNIT_ASSERT(result);
            UNIT_ASSERT(result->Get()->Record.GetFinished());
            return FormatCdcVisibilityReadResult(*result->Get());
        }

    private:
        TTestActorRuntime& Runtime;
        std::optional<TRowVersion> Snapshot;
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

        TCdcVisibilitySnapshotReader snapshotReader(runtime);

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

    static TString DebeziumBody(const char* op, const char* before, const char* after, bool snapshot = false) {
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
                    .WriteKey("snapshot").WriteBool(snapshot)
                .EndObject();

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

        // try to update retention storage
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .SetRetentionStorageMb(1)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }

        // try to update speed
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .SetPartitionWriteSpeedBytesPerSecond(1_MB)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }

        // try to update write burst
        {
            auto res = client.AlterTopic("/Root/Table/Stream", NYdb::NTopic::TAlterTopicSettings()
                .SetPartitionWriteBurstBytes(1_MB)).ExtractValueSync();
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
            R"(UPSERT INTO `/Root/Table` (key, json_value) VALUES (17, CAST(@@{"key": "value"}@@ AS Json));)",
            R"(UPSERT INTO `/Root/Table` (key, jsondoc_value) VALUES (18, CAST(@@{"key": "value"}@@ AS JsonDocument));)",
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
            R"({"key":[17],"update":{"json_value":{"key": "value"}}})",
            R"({"key":[18],"update":{"jsondoc_value":{"key": "value"}}})",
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
        TCdcVisibilitySnapshotReader snapshotReader(runtime);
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
                    firstRecord.emplace(record->GetOrder(), record->GetBody().size());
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
        TCdcVisibilitySnapshotReader snapshotReader(runtime);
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
            runtime.Send(new IEventHandle(shardActor, cdcSender,
                new NChangeExchange::TEvChangeExchange::TEvRemoveRecords(TVector<ui64>{*waitingOrder})), 0, true);
            runtime.WaitFor("forget removed body without waiting for visibility", [&] {
                return forgotten;
            }, TDuration::Seconds(5));
        } else {
            runtime.Send(new IEventHandle(shardActor, cdcSender,
                new NChangeExchange::TEvChangeExchange::TEvRequestRecords(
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
        TCdcVisibilitySnapshotReader snapshotReader(runtime);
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
        UNIT_ASSERT_VALUES_EQUAL(FormatCdcVisibilityReadResult(*result->Get()), "1, 2\n");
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

        TCdcVisibilitySnapshotReader snapshotReader(runtime);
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
                UNIT_ASSERT_VALUES_EQUAL(FormatCdcVisibilityReadResult(*result->Get()), "1, 3\n");
            }
            destinationUpdates->Stop().Unblock();
            destinationGranular->Stop().Unblock();
            if (!result) {
                result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(readSender);
                UNIT_ASSERT_VALUES_EQUAL(FormatCdcVisibilityReadResult(*result->Get()), "1, 3\n");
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

    void InitialScanTest(bool withTopicSchemeTx, bool topicAutoPartitioning) {
        TPortManager portManager;
        TServer::TPtr server = new TServer(TServerSettings(portManager.GetPort(2134), {}, DefaultPQConfig())
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetEnableChangefeedInitialScan(true)
            .SetEnablePQConfigTransactionsAtSchemeShard(withTopicSchemeTx)
            .SetEnableTopicSplitMerge(topicAutoPartitioning)
            .SetEnableTopicAutopartitioningForCDC(true)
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

    Y_UNIT_TEST(InitialScan) {
        InitialScanTest(false, false);
    }

    Y_UNIT_TEST(InitialScan_WithTopicSchemeTx) {
        InitialScanTest(true, false);
    }

    Y_UNIT_TEST(InitialScan_TopicAutoPartitioning) {
        InitialScanTest(true, true);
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
            R"({"update":{"value":30},"key":[3]})",
            R"({"resolved":"***"})",
        });
        WaitForContent(server, edgeActor, "/Root/Table2/Stream", {
            R"({"resolved":"***"})",
            R"({"update":{"value":20},"key":[2]})",
            R"({"resolved":"***"})",
            R"({"update":{"value":60},"key":[6]})",
            R"({"update":{"value":40},"key":[4]})",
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
            R"({"update":{"value":10},"key":[1],"ts":"***"})",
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
            R"({"update":{"value":10},"key":[1],"ts":"***"})",
            R"({"resolved":"***"})",
            R"({"update":{"value":20},"key":[2],"ts":"***"})",
            R"({"update":{"value":30},"key":[3],"ts":"***"})",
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
