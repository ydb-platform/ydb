#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <google/protobuf/text_format.h>
#include <util/generic/algorithm.h>

namespace NKikimr {

using namespace NKikimr::NDataShard;
using namespace NSchemeShard;
using namespace Tests;

Y_UNIT_TEST_SUITE(DataShardBorrowedCompaction) {
    Y_UNIT_TEST(BorrowedPartDataGroupAfterSplitAndReboot) {
        TPortManager pm;
        // The part-count gate reads the boot-baked snapshot: bake -1 so split proposals are not rejected
        NKikimrConfig::TImmediateControlsConfig controls;
        controls.MutableSchemeShardControls()->SetSplitMergePartCountLimit(-1);
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false).AddStoragePool("cold")
            .SetControls(controls);
        settings.FeatureFlags.SetEnableDataTiering(true);
        settings.FeatureFlags.SetEnableBorrowedSplitCompaction(false);
        settings.FeatureFlags.SetEnableBackgroundCompaction(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        // Both rows match the absolute rule, independently of the test clock.
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
        tx.SetWorkingDir("/Root");
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            Name: "table-1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: "key"
            PartitionConfig {
                ColumnFamilies { Id: 0 StorageConfig {
                    SysLog { PreferredPoolKind: "test" }
                    Log { PreferredPoolKind: "test" }
                    Data { PreferredPoolKind: "test" AllowOtherKinds: false }
                } }
                Tiers { Family {
                    Name: "cold"
                    StorageConfig { Data { PreferredPoolKind: "cold" AllowOtherKinds: false } }
                } }
                TieringPolicy {
                    ColumnName: "value" Unit: UNIT_SECONDS
                    Rules { TierName: "cold" Ranges { To { AbsoluteMicros: 500000000 } } }
                }
            }
        )", tx.MutableCreateTable()));
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        const auto created = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(created->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress, created->Get()->Record.GetIssues());
        WaitTxNotification(server, sender, created->Get()->Record.GetTxId());
        const TString path = "/Root/table-1";
        const auto original = GetTableShards(server, sender, path);
        UNIT_ASSERT_VALUES_EQUAL(original.size(), 1u);
        const ui64 owner = original.front();

        THashMap<TLogoBlobID, ui32> writtenGroups;
        auto puts = runtime.AddObserver<TEvBlobStorage::TEvPutResult>([&](auto& ev) {
            const auto& result = *ev->Get();
            if (result.Status == NKikimrProto::OK && result.Id.TabletID() == owner) {
                writtenGroups.emplace(result.Id, result.GroupId);
            }
        });
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100), (4, 400)");
        const auto compaction = CompactTable(runtime, owner, ResolveTableId(server, sender, path));
        UNIT_ASSERT_VALUES_EQUAL(compaction.GetStatus(), NKikimrTxDataShard::TEvCompactTableResult::OK);

        const auto txId = AsyncSplitTable(server, sender, path, owner, 3);
        WaitTxNotification(server, sender, txId);
        const auto children = GetTableShards(server, sender, path);
        UNIT_ASSERT_VALUES_EQUAL(children.size(), 2u);
        const ui64 child = children.front();
        UNIT_ASSERT_UNEQUAL(child, owner);
        const auto oldActor = ResolveTablet(runtime, child);

        // Compare both parts of the borrowed page collection with the parent's actual PUTs.
        struct TBorrowedCollection {
            TLogoBlobID Label;
            NPageCollection::TGlobId Payload;
        };
        THashMap<TActorId, TVector<TBorrowedCollection>> attached;
        auto observeAttach = runtime.AddObserver<NSharedCache::TEvAttach>([&](auto& ev) {
            const auto& collection = ev->Get()->PageCollection;
            if (collection->Label().TabletID() == owner && collection->BackingSize()) {
                attached[ev->Sender].push_back({collection->Label(), collection->Glob(0)});
            }
        });
        RebootTablet(runtime, child, sender);
        UNIT_ASSERT(GetTables(server, child).first.contains("table-1"));
        const auto actor = ResolveTablet(runtime, child);
        UNIT_ASSERT_UNEQUAL(actor, oldActor);
        const auto* tablet = dynamic_cast<NTabletFlatExecutor::NFlatExecutorSetup::ITablet*>(runtime.FindActor(actor));
        UNIT_ASSERT(tablet);
        const auto executor = tablet->ExecutorID();
        // The descriptor may attach before the collection with cold data.
        runtime.WaitFor("borrowed page collection with cold payload after reboot", [&] {
            return AnyOf(attached[executor], [](const auto& collection) {
                return collection.Label.Channel() != collection.Payload.Logo.Channel();
            });
        }, TDuration::Seconds(10));
        bool hasSeparateDataGroup = false;
        for (const auto& [label, blob] : attached.at(executor)) {
            UNIT_ASSERT_VALUES_EQUAL(blob.Logo.TabletID(), owner);
            const auto* metaGroup = writtenGroups.FindPtr(label);
            UNIT_ASSERT_C(metaGroup, "No successful BlobStorage PUT observed for " << label);
            const auto* writtenGroup = writtenGroups.FindPtr(blob.Logo);
            UNIT_ASSERT_C(writtenGroup, "No successful BlobStorage PUT observed for " << blob.Logo);
            UNIT_ASSERT_VALUES_EQUAL(blob.Group, *writtenGroup);
            hasSeparateDataGroup |= blob.Group != *metaGroup;
        }
        UNIT_ASSERT_C(hasSeparateDataGroup, "All borrowed page collections have metadata and payload in the same group");
    }

    Y_UNIT_TEST(CompactBorrowed) {
        TPortManager pm;
        // The part-count gate reads the boot-baked snapshot: bake -1 so split proposals are not rejected
        NKikimrConfig::TImmediateControlsConfig controls;
        controls.MutableSchemeShardControls()->SetSplitMergePartCountLimit(-1);
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetControls(controls);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        // runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::TX_PROXY, NLog::PRI_DEBUG);

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", 1);
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100), (2, 200), (3, 300), (4, 400);");

        auto shards1 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards1.size(), 1u);

        auto senderSplit = runtime.AllocateEdgeActor();
        ui64 txId = AsyncSplitTable(server, senderSplit, "/Root/table-1", shards1.at(0), 3);
        WaitTxNotification(server, senderSplit, txId);

        auto shards2 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards2.size(), 2u);

        {
            auto stats = WaitTableStats(runtime, shards2.at(0));
            Cerr << "Received shard stats:" << Endl << stats.DebugString();
            const auto& ownersProto = stats.GetUserTablePartOwners();
            THashSet<ui64> owners(ownersProto.begin(), ownersProto.end());
            // NOTE: datashard always adds current shard to part owners, even if there are no parts
            UNIT_ASSERT_VALUES_EQUAL(owners.size(), 2u);
            UNIT_ASSERT(owners.contains(shards1.at(0)));
            UNIT_ASSERT(owners.contains(shards2.at(0)));
        }

        {
            auto tableId = ResolveTableId(server, sender, "/Root/table-1");
            auto result = CompactBorrowed(runtime, shards2.at(0), tableId);
            Cerr << "Compact result " << result.DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(result.GetTabletId(), shards2.at(0));
            UNIT_ASSERT_VALUES_EQUAL(result.GetPathId().GetOwnerId(), tableId.PathId.OwnerId);
            UNIT_ASSERT_VALUES_EQUAL(result.GetPathId().GetLocalId(), tableId.PathId.LocalPathId);
        }

        for (int i = 0; i < 5; ++i) {
            auto stats = WaitTableStats(runtime, shards2.at(0));
            // Cerr << "Received shard stats:" << Endl << stats.DebugString() << Endl;
            const auto& ownersProto = stats.GetUserTablePartOwners();
            THashSet<ui64> owners(ownersProto.begin(), ownersProto.end());
            if (i < 4) {
                if (owners.size() > 1) {
                    continue;
                }
                if (owners.contains(shards1.at(0))) {
                    continue;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(owners.size(), 1u);
            UNIT_ASSERT(owners.contains(shards2.at(0)));
        }

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 100\n"
                "key = 2, value = 200\n"
                "key = 3, value = 300\n"
                "key = 4, value = 400\n");
        }
    }

    Y_UNIT_TEST(CompactBorrowedTxStatus) {
        TPortManager pm;
        // The part-count gate reads the boot-baked snapshot: bake -1 so split proposals are not rejected
        NKikimrConfig::TImmediateControlsConfig controls;
        controls.MutableSchemeShardControls()->SetSplitMergePartCountLimit(-1);
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetControls(controls);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        // runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::TX_PROXY, NLog::PRI_DEBUG);

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
        );

        auto shards1 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards1.size(), 1u);

        auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        // We make some uncommitted changes first
        ApplyChanges(server, shards1.at(0), tableId, "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 100 },
            TChange{ .Offset = 1, .WriteTxId = 123, .Key = 2, .Value = 200 },
            TChange{ .Offset = 2, .WriteTxId = 123, .Key = 3, .Value = 300 },
            TChange{ .Offset = 3, .WriteTxId = 123, .Key = 4, .Value = 400 },
        });

        // Redundant split, so we get an sst with uncommitted changes
        auto senderSplit = runtime.AllocateEdgeActor();
        ui64 txId = AsyncSplitTable(server, senderSplit, "/Root/table-1", shards1.at(0), 10);
        WaitTxNotification(server, senderSplit, txId);

        auto shards2 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards2.size(), 2u);

        // Now we commit changes and split again, making borrowed sst + tx status
        CommitWrites(server, { "/Root/table-1" }, 123);
        txId = AsyncSplitTable(server, senderSplit, "/Root/table-1", shards2.at(0), 3);
        WaitTxNotification(server, senderSplit, txId);

        auto shards3 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards3.size(), 3u);

        // Check stats on the first table, it would have borrowed parts from two shards
        {
            auto stats = WaitTableStats(runtime, shards3.at(0));
            // Cerr << "Received shard stats:" << Endl << stats.DebugString();
            const auto& ownersProto = stats.GetUserTablePartOwners();
            THashSet<ui64> owners(ownersProto.begin(), ownersProto.end());
            // NOTE: datashard always adds current shard to part owners, even if there are no parts
            UNIT_ASSERT_VALUES_EQUAL(owners.size(), 3u);
            UNIT_ASSERT(owners.contains(shards1.at(0)));
            UNIT_ASSERT(owners.contains(shards2.at(0)));
            UNIT_ASSERT(owners.contains(shards3.at(0)));
        }

        CompactBorrowed(runtime, shards3.at(0), tableId);

        for (int i = 0; i < 5; ++i) {
            auto stats = WaitTableStats(runtime, shards3.at(0));
            // Cerr << "Received shard stats:" << Endl << stats.DebugString();
            const auto& ownersProto = stats.GetUserTablePartOwners();
            THashSet<ui64> owners(ownersProto.begin(), ownersProto.end());
            if (i < 4) {
                if (owners.size() > 1) {
                    continue;
                }
                if (owners.contains(shards1.at(0)) || owners.contains(shards2.at(0))) {
                    continue;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(owners.size(), 1u);
            UNIT_ASSERT(owners.contains(shards3.at(0)));
        }

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 100\n"
                "key = 2, value = 200\n"
                "key = 3, value = 300\n"
                "key = 4, value = 400\n");
        }
    }
}

} // namespace NKikimr
