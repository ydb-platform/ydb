#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include "const.h"
#include "datashard_active_transaction.h"
#include "datashard_impl.h"
#include "datashard_ut_common_kqp.h"
#include "datashard_user_table.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tablet_flat/flat_table_observer.h>
#include <ydb/core/tx/sequenceproxy/public/events.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <util/string/join.h>
#include <util/string/strip.h>

#include <algorithm>
#include <functional>

namespace NKikimr {

using namespace NKikimr::NDataShard;
using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NSchemeShard;
using namespace Tests;

namespace {

    // A single-row batch applying `value` to the column with the given tag of a replicated table.
    template <typename T>
    THolder<TEvDataShard::TEvApplyReplicationChanges> MakeApplyRequest(
            const TTableId& tableId, ui64 sourceOffset, ui32 tag, T value)
    {
        auto request = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>(tableId.PathId, tableId.SchemaVersion);
        request->Record.SetSource("source");
        request->Record.SetDatabaseName("/Root");

        auto* change = request->Record.AddChanges();
        change->SetSourceOffset(sourceOffset);
        TCell keyCell = TCell::Make<ui32>(1);
        change->SetKey(TSerializedCellVec::Serialize({&keyCell, 1}));

        auto* upsert = change->MutableUpsert();
        upsert->AddTags(tag);
        TCell valueCell = TCell::Make<T>(value);
        upsert->SetData(TSerializedCellVec::Serialize({&valueCell, 1}));

        return request;
    }

    void ApplyCompositeKeyChange(
            const Tests::TServer::TPtr& server, ui64 shard, const TTableId& tableId,
            i64 sourceOffset, ui64 writeTxId, ui32 user, ui64 ts, ui32 value)
    {
        auto& runtime = *server->GetRuntime();
        auto request = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>(tableId.PathId, tableId.SchemaVersion);
        request->Record.SetSource("source");
        auto* change = request->Record.AddChanges();
        change->SetSourceOffset(sourceOffset);
        change->SetWriteTxId(writeTxId);
        const TVector<TCell> keyCells{TCell::Make<ui32>(user), TCell::Make<ui64>(ts)};
        change->SetKey(TSerializedCellVec::Serialize(keyCells));
        auto* upsert = change->MutableUpsert();
        upsert->AddTags(3);
        const TCell valueCell = TCell::Make<ui32>(value);
        upsert->SetData(TSerializedCellVec::Serialize({&valueCell, 1}));

        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shard, sender, request.Release(), 0, GetPipeConfigWithRetries());
        const auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(result->Get()->Record.GetStatus()),
            static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK));
    }

    TString ReadCompositeKey(const TString& body) {
        NKikimrChangeExchange::TDataChange change;
        UNIT_ASSERT(change.ParseFromString(body));
        const TSerializedCellVec cells(change.GetKey().GetData());
        const auto& tags = change.GetKey().GetTags();
        const auto user = std::find(tags.begin(), tags.end(), 1u);
        const auto ts = std::find(tags.begin(), tags.end(), 2u);
        UNIT_ASSERT(user != tags.end() && ts != tags.end());
        return TStringBuilder()
            << cells.GetCells()[user - tags.begin()].AsValue<ui32>() << ":"
            << cells.GetCells()[ts - tags.begin()].AsValue<ui64>();
    }

    // Table with `value` defaulting from the table-local sequence `seq`.
    TShardedTableOptions SequenceTableOptions(const TString& valueType = "Uint32") {
        return TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", valueType, false, false, {}, "seq"},
            })
            .Sequences(true)
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row);
    }

    class TReplicationSetupTx : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    public:
        using TCallback = std::function<void(NTabletFlatExecutor::TTransactionContext&)>;

        TReplicationSetupTx(TDataShard* shard, TCallback callback, bool& done)
            : TBase(shard)
            , Callback(std::move(callback))
            , Done(done)
        {}

        bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
            Callback(txc);
            return true;
        }

        void Complete(const TActorContext&) override { Done = true; }

    private:
        TCallback Callback;
        bool& Done;
    };

    class TSubmitReplicationSetupTx : public TActorBootstrapped<TSubmitReplicationSetupTx> {
    public:
        TSubmitReplicationSetupTx(NTabletFlatExecutor::NFlatExecutorSetup::IExecutor* executor,
                TAutoPtr<NTabletFlatExecutor::ITransaction> tx)
            : Executor(executor)
            , Tx(std::move(tx))
        {}

        void Bootstrap() {
            Executor->Enqueue(Tx);
            PassAway();
        }

    private:
        NTabletFlatExecutor::NFlatExecutorSetup::IExecutor* Executor;
        TAutoPtr<NTabletFlatExecutor::ITransaction> Tx;
    };

    class TAdvanceMediatorOnOffset : public NTable::ITableObserver {
    public:
        TAdvanceMediatorOnOffset(TMediatorTimecastSharedEntry::TPtr step, ui64 nextStep)
            : Step(std::move(step))
            , NextStep(nextStep)
        {}

        void OnUpdate(NTable::ERowOp, TArrayRef<const TRawTypeValue>,
                TArrayRef<const NTable::TUpdateOp>, TRowVersion) override
        {
            ++Updates;
            Step->Set(NextStep);
        }

        void OnUpdateTx(NTable::ERowOp, TArrayRef<const TRawTypeValue>,
                TArrayRef<const NTable::TUpdateOp>, ui64) override
        {
            UNIT_FAIL("Unexpected uncommitted replication offset");
        }

        void OnLockRowTx(NTable::ELockMode, TArrayRef<const TRawTypeValue>, ui64) override {
            UNIT_FAIL("Unexpected replication offset lock");
        }

        ui32 Updates = 0;

    private:
        TMediatorTimecastSharedEntry::TPtr Step;
        const ui64 NextStep;
    };

    ui32 ReadLockChangeRecordKey(const TString& body) {
        NKikimrChangeExchange::TDataChange change;
        UNIT_ASSERT(change.ParseFromString(body));
        const TSerializedCellVec cells(change.GetKey().GetData());
        const auto& tags = change.GetKey().GetTags();
        const auto it = std::find(tags.begin(), tags.end(), 1u);
        UNIT_ASSERT(it != tags.end());
        return cells.GetCells()[it - tags.begin()].AsValue<ui32>();
    }

    TShardedTableOptions AsyncIndexReplicaOptions() {
        return TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}});
    }

    struct TAsyncIndexReplicaEnv {
        TPortManager PortManager;
        Tests::TServer::TPtr Server;
        TTestActorRuntime& Runtime;
        const TActorId Sender;
        const TActorId SplitSender;
        ui64 Shard = 0;
        TTableId TableId;

        explicit TAsyncIndexReplicaEnv(const TShardedTableOptions& options = AsyncIndexReplicaOptions())
            : Server(CreateServer(PortManager.GetPort(2134)))
            , Runtime(*Server->GetRuntime())
            , Sender(Runtime.AllocateEdgeActor())
            , SplitSender(Runtime.AllocateEdgeActor())
        {
            InitRoot(Server, Sender);
            CreateShardedTable(Server, Sender, "/Root", "table-1", options);
            Shard = GetTableShards(Server, Sender, "/Root/table-1").at(0);
            TableId = ResolveTableId(Server, Sender, "/Root/table-1");
            SetSplitMergePartCountLimit(Server->GetRuntime(), -1);
        }

        void SplitShard(ui32 splitKey) {
            WaitTxNotification(Server, SplitSender, AsyncSplitTable(Server, SplitSender, "/Root/table-1", Shard, splitKey));
        }

    private:
        static Tests::TServer::TPtr CreateServer(ui16 port) {
            TServerSettings settings(port);
            settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(true);
            settings.SetDomainName("Root").SetUseRealThreads(false);
            return new TServer(settings);
        }
    };

    template <typename TKeys>
    class TTransferredRecordKeys {
    public:
        using TReadKey = typename TKeys::value_type (*)(const TString&);

        TTransferredRecordKeys(TTestActorRuntime& runtime, TReadKey readKey)
            : ReadKey(readKey)
            , Requests(runtime.AddObserver<TEvDataShard::TEvGetLockChangeRecords>([this](auto& ev) {
                DstActorToTabletId[ev->Sender] = ev->Get()->Record.GetDstTabletId();
            }))
            , Replies(runtime.AddObserver<TEvDataShard::TEvLockChangeRecords>([this](auto& ev) {
                const auto dstTabletId = DstActorToTabletId.find(ev->Recipient);
                UNIT_ASSERT(dstTabletId != DstActorToTabletId.end());
                auto& keys = DstTabletIdToKeys[dstTabletId->second];
                for (const auto& record : ev->Get()->Record.GetPage().GetRecords()) {
                    keys.insert(keys.end(), ReadKey(record.GetBody()));
                }
            }))
        {}

        TString JoinKeys(ui64 dstTabletId) {
            return JoinSeq(",", DstTabletIdToKeys[dstTabletId]);
        }

    private:
        const TReadKey ReadKey;
        THashMap<TActorId, ui64> DstActorToTabletId;
        THashMap<ui64, TKeys> DstTabletIdToKeys;
        TTestActorRuntime::TEventObserverHolder Requests;
        TTestActorRuntime::TEventObserverHolder Replies;
    };

} // anonymous namespace

Y_UNIT_TEST_SUITE(DataShardReplication) {

    Y_UNIT_TEST_TWIN(IncrementalRestoreConfigSurvivesSchemaAlter, WeakConsistency) {
        NKikimrSchemeOp::TTableDescription schema;
        schema.SetName("table-1");
        schema.SetPath("/Root/table-1");
        auto& config = *schema.MutableIncrementalBackupConfig();
        config.SetMode(NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP);
        config.SetConsistency(WeakConsistency
            ? NKikimrSchemeOp::TTableIncrementalBackupConfig::CONSISTENCY_WEAK
            : NKikimrSchemeOp::TTableIncrementalBackupConfig::CONSISTENCY_STRONG);
        const TUserTable original(1, schema, 0);

        NKikimrSchemeOp::TTableDescription delta;
        delta.SetName("table-1");
        delta.MutableIncrementalBackupConfig()->CopyFrom(config);
        const TUserTable altered(original, delta);
        NKikimrSchemeOp::TTableDescription persisted;
        altered.GetSchema(persisted);
        UNIT_ASSERT(persisted.HasIncrementalBackupConfig());
        UNIT_ASSERT(!persisted.HasReplicationConfig());

        const TUserTable restored(1, persisted, 0);
        UNIT_ASSERT(restored.IsIncrementalRestore());
        UNIT_ASSERT(!restored.IsReplicated());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(restored.IncrementalBackupConfig.Consistency),
            static_cast<ui32>(config.GetConsistency()));
    }

    Y_UNIT_TEST_TWIN(AttachedReplicationSurvivesRestart, GlobalConsistency) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1");
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 10);");

        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetWorkingDir("/Root");
        tx.SetInternal(true);
        auto& desc = *tx.MutableAlterTable();
        desc.SetName("table-1");
        auto& config = *desc.MutableReplicationConfig();
        config.SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        config.SetConsistencyLevel(GlobalConsistency
            ? NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL
            : NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW);
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        const auto altered = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL(altered->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
        WaitTxNotification(server, sender, altered->Get()->Record.GetTxId());

        const auto shards = GetTableShards(server, sender, "/Root/table-1");
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        UNIT_ASSERT(tableId.SchemaVersion);
        const auto apply = [&](i64 offset, ui32 value) {
            const ui64 writeTxId = GlobalConsistency ? 123 + offset : 0;
            ApplyChanges(server, shards.at(0), tableId, "my-source", {
                TChange{ .Offset = offset, .WriteTxId = writeTxId,
                    .Key = 1, .Value = value },
            });
            if (GlobalConsistency) {
                CommitWrites(server, {"/Root/table-1"}, writeTxId);
            }
            UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"),
                TStringBuilder() << "key = 1, value = " << value << "\n");
        };
        apply(0, 11);
        RebootTablet(runtime, shards.at(0), sender);
        apply(1, 12);

        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        RebootTablet(runtime, shards.at(0), sender);
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 13);");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 13\n");
        ApplyChanges(server, shards.at(0), ResolveTableId(server, sender, "/Root/table-1"), "my-source", {
            TChange{ .Offset = 2, .WriteTxId = 0, .Key = 1, .Value = 14 },
        }, NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_REJECTED,
            NKikimrTxDataShard::TEvApplyReplicationChangesResult::REASON_BAD_REQUEST);
    }

    Y_UNIT_TEST(SimpleApplyChanges) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TX_PROXY, NLog::PRI_DEBUG);

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
        );
        CreateShardedTable(server, sender, "/Root", "table-2", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
        );

        auto shards1 = GetTableShards(server, sender, "/Root/table-1");
        auto shards2 = GetTableShards(server, sender, "/Root/table-2");
        auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");
        auto tableId2 = ResolveTableId(server, sender, "/Root/table-2");

        ApplyChanges(server, shards1.at(0), tableId1, "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11 },
            TChange{ .Offset = 1, .WriteTxId = 234, .Key = 2, .Value = 22 },
            TChange{ .Offset = 2, .WriteTxId = 345, .Key = 2, .Value = 33 },
        });

        ApplyChanges(server, shards1.at(0), tableId1, "my-source", {
            TChange{ .Offset = 1, .WriteTxId = 234, .Key = 2, .Value = 22 },
        });

        ApplyChanges(server, shards2.at(0), tableId2, "my-source", {
            TChange{ .Offset = 3, .WriteTxId = 345, .Key = 4, .Value = 44 },
        });

        CommitWrites(server, { "/Root/table-1" }, 123);

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 11\n");
        }

        CommitWrites(server, { "/Root/table-1" }, 234);

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 11\n"
                "key = 2, value = 22\n");
        }

        CommitWrites(server, { "/Root/table-1", "/Root/table-2" }, 345);

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 11\n"
                "key = 2, value = 33\n");
        }

        {
            auto result = ReadShardedTable(server, "/Root/table-2");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 4, value = 44\n");
        }
    }

    Y_UNIT_TEST_TWIN(RejectedChangeDoesNotAdvanceOffset, Reboot) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        using TChangeProto = NKikimrTxDataShard::TEvApplyReplicationChanges::TChange;
        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;
        const auto makeChange = [](i64 offset, ui32 key, ui32 value) {
            TChangeProto change;
            change.SetSourceOffset(offset);
            const TCell keyCell = TCell::Make(key);
            change.SetKey(TSerializedCellVec::Serialize({&keyCell, 1}));
            auto* upsert = change.MutableUpsert();
            upsert->AddTags(2);
            const TCell valueCell = TCell::Make(value);
            upsert->SetData(TSerializedCellVec::Serialize({&valueCell, 1}));
            return change;
        };
        const auto apply = [&](const TVector<TChangeProto>& changes, TEvResult::EStatus status,
                TEvResult::EReason reason = TEvResult::REASON_NONE) {
            auto request = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>(tableId.PathId, tableId.SchemaVersion);
            request->Record.SetSource("source");
            for (const auto& change : changes) {
                request->Record.AddChanges()->CopyFrom(change);
            }
            const auto replyTo = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, replyTo, request.Release(), 0, GetPipeConfigWithRetries());
            const auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(replyTo);
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_C(record.GetStatus() == status,
                record.ShortDebugString() << ", expected " << TEvResult::EStatus_Name(status));
            UNIT_ASSERT_C(record.GetReason() == reason,
                record.ShortDebugString() << ", expected " << TEvResult::EReason_Name(reason));
        };

        TVector<std::pair<TString, TChangeProto>> invalidChanges;
        for (bool reset : {false, true}) {
            const TString operation = reset ? "reset" : "upsert";
            auto change = makeChange(1, 2, 22);
            if (reset) {
                const auto updates = change.GetUpsert();
                change.MutableReset()->CopyFrom(updates);
            }
            auto* updates = reset ? change.MutableReset() : change.MutableUpsert();
            updates->SetTags(0, 3);
            invalidChanges.emplace_back(operation + " unknown column", change);
            updates->SetTags(0, 1);
            invalidChanges.emplace_back(operation + " primary key column", change);
            updates->SetTags(0, 2);
            updates->AddTags(2);
            invalidChanges.emplace_back(operation + " tag count mismatch", change);
            updates->ClearTags();
            updates->AddTags(2);
            updates->SetData("\x01");
            invalidChanges.emplace_back(operation + " malformed data", change);
        }
        auto missingOperation = makeChange(1, 2, 22);
        missingOperation.ClearUpsert();
        invalidChanges.emplace_back("missing operation", missingOperation);

        TString expected;
        ui32 firstKey = 1;
        for (auto& [name, invalid] : invalidChanges) {
            const i64 firstOffset = firstKey - 1;
            const auto prefix = makeChange(firstOffset, firstKey, 11);
            const auto corrected = makeChange(firstOffset + 1, firstKey + 1, 22);
            const auto suffix = makeChange(firstOffset + 2, firstKey + 2, 33);
            invalid.SetSourceOffset(corrected.GetSourceOffset());
            invalid.SetKey(corrected.GetKey());

            // A rejected record commits the valid prefix, but neither itself nor the suffix.
            const auto reason = invalid.RowOperation_case() == TChangeProto::ROWOPERATION_NOT_SET
                ? TEvResult::REASON_UNEXPECTED_ROW_OPERATION : TEvResult::REASON_BAD_REQUEST;
            apply({prefix, invalid, suffix}, TEvResult::STATUS_REJECTED, reason);
            expected += TStringBuilder() << "key = " << firstKey << ", value = 11\n";
            UNIT_ASSERT_VALUES_EQUAL_C(ReadShardedTable(server, "/Root/table-1"), expected, name);

            if (Reboot) {
                RebootTablet(runtime, shard, sender);
            }

            // Reuse the rejected offset and replay the prefix with a different value.
            apply({makeChange(firstOffset, firstKey, 99), corrected, suffix}, TEvResult::STATUS_OK);
            expected += TStringBuilder() << "key = " << firstKey + 1 << ", value = 22\n"
                << "key = " << firstKey + 2 << ", value = 33\n";
            UNIT_ASSERT_VALUES_EQUAL_C(ReadShardedTable(server, "/Root/table-1"), expected, name);

            // Previously accepted offsets remain duplicates, even with invalid payloads.
            apply({invalid}, TEvResult::STATUS_OK);
            UNIT_ASSERT_VALUES_EQUAL_C(ReadShardedTable(server, "/Root/table-1"), expected, name);
            firstKey += 3;
        }
    }

    Y_UNIT_TEST_TWIN(SplitReplicationSourceOffsets, RebootSrc) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        NKikimrConfig::TAppConfig app;
        app.MutableFeatureFlags()->SetEnableTabletRestartOnUnhandledExceptions(true);
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetAppConfig(app);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
        );

        auto shards = GetTableShards(server, sender, "/Root/table-1");
        auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const ui64 srcShard = shards.at(0);

        ApplyChanges(server, srcShard, tableId, "source-a", {
            TChange{ .Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11 },
            TChange{ .Offset = 1, .WriteTxId = 0, .Key = 5, .Value = 55 },
        });
        ApplyChanges(server, srcShard, tableId, "source-b", {
            TChange{ .Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11 },
            TChange{ .Offset = 1, .WriteTxId = 0, .Key = 5, .Value = 55 },
        });

        SetSplitMergePartCountLimit(server->GetRuntime(), -1);

        auto senderSplit = runtime.AllocateEdgeActor();
        ui64 txId = AsyncSplitTable(server, senderSplit, "/Root/table-1", srcShard, 5);
        WaitTxNotification(server, senderSplit, txId);

        shards = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        const ui64 leftShard = shards.at(0);
        const ui64 rightShard = shards.at(1);

        ApplyChanges(server, leftShard, tableId, "source-a", {
            TChange{ .Offset = 10, .WriteTxId = 0, .Key = 1, .Value = 111 },
        });
        ApplyChanges(server, leftShard, tableId, "source-b", {
            TChange{ .Offset = 10, .WriteTxId = 0, .Key = 1, .Value = 111 },
        });
        ApplyChanges(server, rightShard, tableId, "source-a", {
            TChange{ .Offset = 20, .WriteTxId = 0, .Key = 5, .Value = 555 },
        });
        ApplyChanges(server, rightShard, tableId, "source-b", {
            TChange{ .Offset = 20, .WriteTxId = 0, .Key = 5, .Value = 555 },
        });

        for (ui64 shardId : shards) {
            CompactTable(runtime, shardId, tableId, true);
        }

        txId = AsyncMergeTable(server, senderSplit, "/Root/table-1", shards);
        WaitTxNotification(server, senderSplit, txId);

        shards = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
        const ui64 mergedShard = shards.at(0);

        // Force src to chunk after each split key.
        auto forceSmallWindow = runtime.AddObserver<TEvDataShard::TEvGetReplicationSourceOffsets>(
            [&](TEvDataShard::TEvGetReplicationSourceOffsets::TPtr& ev) {
                ev->Get()->Record.SetWindowSize(1);
            });

        TTestActorRuntime::TEventObserverHolder rebootObserver;
        bool rebooted = false;
        if (RebootSrc) {
            // Reboot src during offset fetch.
            rebootObserver = runtime.AddObserver<TEvDataShard::TEvGetReplicationSourceOffsets>(
                [&](TEvDataShard::TEvGetReplicationSourceOffsets::TPtr& /*ev*/) {
                    if (!rebooted) {
                        rebooted = true;
                        RebootTablet(runtime, mergedShard, sender);
                    }
                });
        }

        AsyncSplitTable(server, senderSplit, "/Root/table-1", mergedShard, 5);

        // Split stays on 1 shard if dst crashes in a restart loop.
        for (int i = 0; i < 30 && GetTableShards(server, sender, "/Root/table-1").size() < 2; ++i) {
            TDispatchOptions opts;
            runtime.DispatchEvents(opts, TDuration::Seconds(1));
        }

        shards = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        auto result = ReadShardedTable(server, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(result,
            "key = 1, value = 111\n"
            "key = 5, value = 555\n");
    }

    Y_UNIT_TEST_QUAD(SplitMergeChanges, WithReboots, IncrementalRestore) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);
        serverSettings.FeatureFlags.SetEnableDataShardLocksTransferOnSplit(true);
        serverSettings.FeatureFlags.SetEnableDataShardUncommittedWriteSeqNum(true);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TX_PROXY, NLog::PRI_DEBUG);

        InitRoot(server, sender);

        if (IncrementalRestore) {
            auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            auto& modify = *request->Record.MutableTransaction()->MutableModifyScheme();
            modify.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
            modify.SetWorkingDir("/Root");
            modify.SetInternal(true);
            auto& desc = *modify.MutableCreateTable();
            desc.SetName("table-1");
            for (const TString name : {"key", "value"}) {
                auto* column = desc.AddColumns();
                column->SetName(name);
                column->SetType("Uint32");
            }
            desc.AddKeyColumnNames("key");
            auto* config = desc.MutableIncrementalBackupConfig();
            config->SetMode(NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP);
            config->SetConsistency(NKikimrSchemeOp::TTableIncrementalBackupConfig::CONSISTENCY_STRONG);
            runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
            auto result = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(),
                TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
            WaitTxNotification(server, sender, result->Get()->Record.GetTxId());
        } else {
            CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
                .Replicated(true)
                .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            );
        }
        CreateShardedTable(server, sender, "/Root", "table-2", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
        );

        auto shards1 = GetTableShards(server, sender, "/Root/table-1");
        auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        ApplyChanges(server, shards1.at(0), tableId1, "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11 },
            TChange{ .Offset = 1, .WriteTxId = 123, .Key = 1, .Value = 22 },
            TChange{ .Offset = 2, .WriteTxId = 123, .Key = 5, .Value = 33 },
            TChange{ .Offset = 3, .WriteTxId = 123, .Key = 5, .Value = 44 },
        });

        // Split would fail otherwise :(
        SetSplitMergePartCountLimit(server->GetRuntime(), -1);

        auto snapshotObserver = runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshot>([&](auto& ev) {
            auto& snapshot = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(snapshot.LocksSize(), 0);
            const auto& schema = snapshot.GetUserTableScheme();
            if (IncrementalRestore) {
                UNIT_ASSERT(schema.HasIncrementalBackupConfig());
            } else {
                UNIT_ASSERT(schema.HasReplicationConfig());
            }
        });

        auto senderSplit = runtime.AllocateEdgeActor();
        ui64 txId = AsyncSplitTable(server, senderSplit, "/Root/table-1", shards1.at(0), 5);
        WaitTxNotification(server, senderSplit, txId);

        shards1 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards1.size(), 2u);

        txId = AsyncSplitTable(server, senderSplit, "/Root/table-1", shards1.at(1), 10);
        WaitTxNotification(server, senderSplit, txId);

        shards1 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards1.size(), 3u);

        // Compact tables so we can merge them later
        for (ui64 shardId : shards1) {
            CompactTable(runtime, shardId, tableId1, true);
        }

        if (WithReboots) {
            for (ui64 shardId : shards1) {
                RebootTablet(runtime, shardId, sender);
            }
        }

        // We expect this change to be ignored (let's pretend this was from some very old worker)
        ApplyChanges(server, shards1.at(1), tableId1, "my-source", {
            TChange{ .Offset = 2, .WriteTxId = 123, .Key = 5, .Value = 33 },
        });

        // Apply some newer changes that are specific to the right shard
        ApplyChanges(server, shards1.at(1), tableId1, "my-source", {
            TChange{ .Offset = 8, .WriteTxId = 123, .Key = 6, .Value = 77 },
            TChange{ .Offset = 9, .WriteTxId = 123, .Key = 6, .Value = 88 },
        });

        CommitWrites(server, { "/Root/table-1" }, 123);

        if (WithReboots) {
            for (ui64 shardId : shards1) {
                RebootTablet(runtime, shardId, sender);
            }
        }

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 22\n"
                "key = 5, value = 44\n"
                "key = 6, value = 88\n");
        }

        if (WithReboots) {
            for (ui64 shardId : shards1) {
                RebootTablet(runtime, shardId, sender);
            }
        }

        // Merge shards back into a single shard
        txId = AsyncMergeTable(server, senderSplit, "/Root/table-1", shards1);
        WaitTxNotification(server, senderSplit, txId);

        shards1 = GetTableShards(server, sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards1.size(), 1u);

        if (WithReboots) {
            for (ui64 shardId : shards1) {
                RebootTablet(runtime, shardId, sender);
            }
        }

        // We expect changes 4-7 to be applied, but change 8 to be ignored, then 10 applied
        ApplyChanges(server, shards1.at(0), tableId1, "my-source", {
            TChange{ .Offset = 4, .WriteTxId = 234, .Key = 2, .Value = 91 },
            TChange{ .Offset = 5, .WriteTxId = 234, .Key = 2, .Value = 92 },
            TChange{ .Offset = 6, .WriteTxId = 234, .Key = 10, .Value = 93 },
            TChange{ .Offset = 7, .WriteTxId = 234, .Key = 10, .Value = 94 },
            TChange{ .Offset = 8, .WriteTxId = 234, .Key = 6, .Value = 77 },
            TChange{ .Offset = 10, .WriteTxId = 234, .Key = 7, .Value = 95 },
        });

        CommitWrites(server, { "/Root/table-1" }, 234);

        {
            auto result = ReadShardedTable(server, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(result,
                "key = 1, value = 22\n"
                "key = 2, value = 92\n"
                "key = 5, value = 44\n"
                "key = 6, value = 88\n"
                "key = 7, value = 95\n"
                "key = 10, value = 94\n");
        }
    }

    Y_UNIT_TEST_TWIN(UncommittedChangesSurviveColumnAlter, DropColumn) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        const auto options = TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global);
        CreateShardedTable(server, sender, "/Root", "table-1", options);
        CreateShardedTable(server, sender, "/Root", "table-2", options);
        const auto shards1 = GetTableShards(server, sender, "/Root/table-1");
        const auto shards2 = GetTableShards(server, sender, "/Root/table-2");

        ApplyChanges(server, shards1.at(0), ResolveTableId(server, sender, "/Root/table-1"), "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11 },
        });
        ApplyChanges(server, shards2.at(0), ResolveTableId(server, sender, "/Root/table-2"), "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 123, .Key = 2, .Value = 22 },
        });

        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetWorkingDir("/Root");
        tx.SetInternal(true);
        auto& desc = *tx.MutableAlterTable();
        desc.SetName("table-1");
        if (DropColumn) {
            desc.AddDropColumns()->SetName("value");
        } else {
            auto& column = *desc.AddColumns();
            column.SetName("extra");
            column.SetType("Uint32");
        }
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        const auto altered = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL(altered->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
        WaitTxNotification(server, sender, altered->Get()->Record.GetTxId());
        RebootTablet(runtime, shards1.at(0), sender);

        if (!DropColumn) {
            const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
            ApplyChanges(server, shards1.at(0), tableId, "my-source", {
                TChange{ .Offset = 1, .WriteTxId = 123, .Key = 3, .Value = 33 },
            });
            auto request = MakeApplyRequest(tableId, 0, 3, ui32(44));
            request->Record.MutableChanges(0)->SetWriteTxId(123);
            runtime.SendToPipe(shards1.at(0), sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto applied = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(applied->Get()->Record.GetStatus()),
                static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK));
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-2"), "");

        CommitWrites(server, { "/Root/table-1", "/Root/table-2" }, 123);

        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), DropColumn
            ? "key = 1\n"
            : "key = 1, value = 11, extra = 44\n"
              "key = 3, value = 33, extra = (empty maybe)\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-2"), "key = 2, value = 22\n");
    }

    Y_UNIT_TEST(ReplicatedTable) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        NKikimrConfig::TAppConfig app;
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetAppConfig(app);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions().Replicated(true));

        ExecSQL(server, sender, "SELECT * FROM `/Root/table-1`");
        ExecSQL(server, sender, "INSERT INTO `/Root/table-1` (key, value) VALUES (1, 10);", true,
            Ydb::StatusIds::BAD_REQUEST);

        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        ExecSQL(server, sender, "INSERT INTO `/Root/table-1` (key, value) VALUES (1, 10);");
    }


    namespace {

    ui64 CountPersistedReplicationMetadata(TTestActorRuntime& runtime, ui64 shard, bool offsets,
            std::function<void()> beforeWait = {}) {
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<TEvTablet::TEvLocalMKQL>();
        const TString table = offsets ? "ReplicationSourceOffsets" : "ReplicationSources";
        const TString extraKey = offsets ? "'('SplitKeyId (Uint64 '0) (Void))" : "";
        const TString query = TStringBuilder() << R"((
            (let range '('IncFrom
                '('PathOwnerId (Uint64 '0) (Void))
                '('TablePathId (Uint64 '0) (Void))
                '('SourceId (Uint64 '0) (Void))
                )" << extraKey << R"())
            (let rows (Member (SelectRange ')" << table << R"( range '('SourceId) '()) 'List))
            (return (AsList (SetResult 'count (Length rows))))
        ))";
        request->Record.MutableProgram()->MutableProgram()->SetText(query);
        runtime.SendToPipe(shard, sender, request.Release(), 0, GetPipeConfigWithRetries());
        if (beforeWait) {
            beforeWait();
        }
        auto response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), 0, response->Get()->Record.DebugString());
        return response->Get()->Record.GetExecutionEngineEvaluatedResponse()
            .GetValue().GetStruct(0).GetOptional().GetUint64();
    }

    ui64 CountReplicationSourceOffsets(TTestActorRuntime& runtime, ui64 shard, const TPathId& pathId) {
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shard, sender,
            new TEvDataShard::TEvGetReplicationSourceOffsets(1, pathId), 0, GetPipeConfigWithRetries());
        ui64 count = 0;
        for (;;) {
            auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReplicationSourceOffsets>(sender);
            const auto& record = response->Get()->Record;
            count += record.ResultSize();
            runtime.SendToPipe(shard, sender,
                new TEvDataShard::TEvReplicationSourceOffsetsAck(record.GetReadId(), record.GetSeqNo()),
                0, GetPipeConfigWithRetries());
            if (record.GetEndOfStream()) {
                return count;
            }
        }
    }

    void EnableReplication(Tests::TServer::TPtr server,
            NKikimrSchemeOp::TTableReplicationConfig::EConsistencyLevel consistencyLevel) {
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
        tx.SetWorkingDir("/Root");
        tx.SetInternal(true);
        auto& table = *tx.MutableAlterTable();
        table.SetName("table-1");
        table.MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY);
        table.MutableReplicationConfig()->SetConsistencyLevel(consistencyLevel);
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        auto response = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress,
            response->Get()->Record.DebugString());
        WaitTxNotification(server, sender, response->Get()->Record.GetTxId());
    }

    } // namespace

    Y_UNIT_TEST_TWIN(DisableReplicationClearsOffsets, Reboot) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true).ReplicationConsistencyLevel(EConsistencyLevel::Row));
        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        ApplyChanges(server, shard, tableId, "source-a", {
            TChange{.Offset = 100, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        ApplyChanges(server, shard, tableId, "source-b", {
            TChange{.Offset = 200, .WriteTxId = 0, .Key = 2, .Value = 22},
        });
        constexpr ui64 sourceCount = 1500;
        for (ui64 i = 2; i < sourceCount; ++i) {
            ApplyChanges(server, shard, tableId, TStringBuilder() << "source-" << i, {
                TChange{.Offset = 100, .WriteTxId = 0, .Key = 1, .Value = 11},
            });
        }
        UNIT_ASSERT_VALUES_EQUAL(CountPersistedReplicationMetadata(runtime, shard, false), sourceCount);
        UNIT_ASSERT_VALUES_EQUAL(CountPersistedReplicationMetadata(runtime, shard, true), sourceCount);
        UNIT_ASSERT_VALUES_EQUAL(CountReplicationSourceOffsets(runtime, shard, tableId.PathId), sourceCount);

        auto* dataShard = dynamic_cast<TDataShard*>(runtime.FindActor(ResolveTablet(runtime, shard)));
        UNIT_ASSERT(dataShard);
        const auto executor = dataShard->ExecutorID();
        TBlockEvents<IEventHandle> activations(runtime, [executor](const IEventHandle::TPtr& ev) {
            return ev->GetRecipientRewrite() == executor
                && ev->GetTypeName().Contains("TEvActivateExecution");
        });

        const ui64 alterTxId = AsyncAlterDropReplicationConfig(server, "/Root", "table-1");
        bool schemaChanged = false;
        auto schemaObserver = runtime.AddObserver<TEvDataShard::TEvSchemaChanged>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == alterTxId && ev->Get()->Record.GetOrigin() == shard) {
                schemaChanged = true;
            }
        });
        bool alterCompleted = false;
        auto completionObserver = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == alterTxId) {
                alterCompleted = true;
            }
        });
        const auto completionSender = runtime.AllocateEdgeActor();
        auto notification = MakeHolder<TEvSchemeShard::TEvNotifyTxCompletion>();
        notification->Record.SetTxId(alterTxId);
        runtime.SendToPipe(ChangeStateStorage(SchemeRoot, server->GetSettings().Domain), completionSender,
            notification.Release(), 0, GetPipeConfigWithRetries());

        ui64 remainingOffsets = sourceCount;
        for (ui32 attempt = 0; remainingOffsets == sourceCount && attempt < 32; ++attempt) {
            runtime.WaitFor("paused ALTER execution", [&] { return !activations.empty() || schemaChanged; });
            UNIT_ASSERT_C(!schemaChanged, "DataShard notified SchemeShard before cleanup finished");
            // Queue the metadata read behind one pending transaction. Release that
            // transaction and the read, leaving the next cleanup batch paused.
            remainingOffsets = CountPersistedReplicationMetadata(runtime, shard, true, [&] {
                runtime.WaitFor("queued metadata read", [&] { return activations.size() >= 2; });
                activations.Unblock(2);
            });
        }
        UNIT_ASSERT_C(remainingOffsets > 0 && remainingOffsets < sourceCount,
            "Expected partially committed cleanup, remaining offsets: " << remainingOffsets);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(!schemaChanged, "DataShard notified SchemeShard with offsets still present");
        UNIT_ASSERT_C(!alterCompleted, "SchemeShard completed ALTER with offsets still present");

        if (Reboot) {
            // Keep the old executor paused while it is killed. The replacement
            // executor has another actor id and resumes the pending ALTER.
            RebootTablet(runtime, shard, sender);
            activations.Stop();
        } else {
            activations.Stop().Unblock();
        }
        auto completed = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvNotifyTxCompletionResult>(completionSender);
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Record.GetTxId(), alterTxId);
        UNIT_ASSERT(schemaChanged);

        // Disabling replication must preserve user rows and reject late writes.
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"),
            "key = 1, value = 11\nkey = 2, value = 22\n");
        ApplyChanges(server, shard, tableId, "source-a", {
            TChange{.Offset = 101, .WriteTxId = 0, .Key = 1, .Value = 99},
        }, NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_REJECTED);

        const auto sources = CountPersistedReplicationMetadata(runtime, shard, false);
        const auto offsets = CountPersistedReplicationMetadata(runtime, shard, true);
        const auto streamed = CountReplicationSourceOffsets(runtime, shard, tableId.PathId);
        UNIT_ASSERT_C(sources == 0 && offsets == 0 && streamed == 0,
            "Replication metadata survived disable: sources=" << sources
            << ", offsets=" << offsets << ", streamed=" << streamed << ", reboot=" << Reboot);
    }

    void WaitForContent(TServer::TPtr server, const TString& tablePath, const TString& expected);

    Y_UNIT_TEST_QUAD(ReenableReplicationAcceptsFreshOffsets, Reboot, Global) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(true);
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true).ReplicationConsistencyLevel(Global ? EConsistencyLevel::Global : EConsistencyLevel::Row)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}}));
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";
        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        ApplyChanges(server, shard, tableId, "reused-source", {
            TChange{.Offset = 100, .WriteTxId = Global ? 123u : 0u, .Key = 1, .Value = 11},
        });
        if (Global) {
            CommitWrites(server, {"/Root/table-1"}, 123);
            ApplyChanges(server, shard, tableId, "reused-source", {
                TChange{.Offset = 101, .WriteTxId = 234, .Key = 1, .Value = 22},
            });
        }

        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        if (Reboot) {
            RebootTablet(runtime, shard, sender);
        }
        EnableReplication(server, Global
            ? NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL
            : NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW);
        tableId = ResolveTableId(server, sender, "/Root/table-1");

        // when
        ApplyChanges(server, shard, tableId, "reused-source", {
            TChange{.Offset = 0, .WriteTxId = Global ? 345u : 0u, .Key = 1, .Value = 33},
        });
        if (Global) {
            CommitWrites(server, {"/Root/table-1"}, 345);
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 33\n");
        WaitForContent(server, indexPath, "value = 33, key = 1");
    }

    Y_UNIT_TEST_TWIN(ShouldRejectRemovedCommitWhenReplicationIsReenabled, Reboot) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(true);
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";
        ApplyChanges(server, shards.at(0), tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
        });
        CommitWrites(server, {"/Root/table-1"}, 123);
        WaitForContent(server, indexPath, "value = 11, key = 1");
        ApplyChanges(server, shards.at(0), tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 234, .Key = 1, .Value = 22},
        });
        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        EnableReplication(server, NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_GLOBAL);
        if (Reboot) {
            RebootTablet(runtime, shards.at(0), sender);
        }

        // when
        CommitWrites(server, {"/Root/table-1"}, 234, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 11\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, indexPath), "value = 11, key = 1\n");
    }


    Y_UNIT_TEST(AttachReplicationClearsLegacySplitOffsets) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1");
        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        // Emulate an old version disabling replication without removing metadata.
        // Source 1 has a nonzero split key, as after merging replication shards.
        const ui32 splitKey = 10;
        const auto cell = TCell::Make(splitKey);
        const auto serialized = TSerializedCellVec::Serialize({&cell, 1});
        TString escaped;
        constexpr char hex[] = "0123456789abcdef";
        for (unsigned char byte : serialized) {
            escaped += "\\x";
            escaped += hex[byte >> 4];
            escaped += hex[byte & 15];
        }
        auto request = MakeHolder<TEvTablet::TEvLocalMKQL>();
        const TString query = TStringBuilder() << R"((
            (let owner (Uint64 ')" << tableId.PathId.OwnerId << R"())
            (let table (Uint64 ')" << tableId.PathId.LocalPathId << R"())
            (let sourceKey '('('PathOwnerId owner) '('TablePathId table) '('SourceId (Uint64 '1))))
            (let firstKey '('('PathOwnerId owner) '('TablePathId table) '('SourceId (Uint64 '1)) '('SplitKeyId (Uint64 '0))))
            (let splitKey '('('PathOwnerId owner) '('TablePathId table) '('SourceId (Uint64 '1)) '('SplitKeyId (Uint64 '1))))
            (return (AsList
                (UpdateRow 'ReplicationSources sourceKey '('('SourceName (String 'old-source))))
                (UpdateRow 'ReplicationSourceOffsets firstKey '('('SplitKey (String '"")) '('MaxOffset (Int64 '100))))
                (UpdateRow 'ReplicationSourceOffsets splitKey '('('SplitKey (String '")"
                    << escaped << R"(")) '('MaxOffset (Int64 '200))))
            ))
        ))";
        request->Record.MutableProgram()->MutableProgram()->SetText(query);
        runtime.SendToPipe(shard, sender, request.Release(), 0, GetPipeConfigWithRetries());
        auto response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), 0, response->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(CountPersistedReplicationMetadata(runtime, shard, false), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPersistedReplicationMetadata(runtime, shard, true), 2);
        RebootTablet(runtime, shard, sender);

        EnableReplication(server, NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_ROW);
        tableId = ResolveTableId(server, sender, "/Root/table-1");
        ApplyChanges(server, shard, tableId, "new-source", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 20, .Value = 11},
        });
        RebootTablet(runtime, shard, sender);
        ApplyChanges(server, shard, tableId, "new-source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 20, .Value = 22},
        });
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 20, value = 22\n");
        UNIT_ASSERT_VALUES_EQUAL(CountPersistedReplicationMetadata(runtime, shard, false), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPersistedReplicationMetadata(runtime, shard, true), 1);
    }

    Y_UNIT_TEST(ApplyChangesToReplicatedTable) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
        );

        auto shards = GetTableShards(server, sender, "/Root/table-1");
        auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        ApplyChanges(server, shards.at(0), tableId, "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11 },
            TChange{ .Offset = 1, .WriteTxId = 0, .Key = 2, .Value = 22 },
            TChange{ .Offset = 2, .WriteTxId = 0, .Key = 3, .Value = 33 },
        });

        auto result = ReadShardedTable(server, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(result,
            "key = 1, value = 11\n"
            "key = 2, value = 22\n"
            "key = 3, value = 33\n"
        );
    }

    Y_UNIT_TEST(ApplyChangesToCommonTable) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions());

        auto shards = GetTableShards(server, sender, "/Root/table-1");
        auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        ApplyChanges(server, shards.at(0), tableId, "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11 },
        }, NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_REJECTED);
    }

    Y_UNIT_TEST(ApplyChangesWithConcurrentTx) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
        );

        auto shards = GetTableShards(server, sender, "/Root/table-1");
        auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        ApplyChanges(server, shards.at(0), tableId, "my-source", {
            TChange{ .Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11 },
        });

        TString sessionId;
        TString txId;
        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleBegin(runtime, sessionId, txId, "SELECT key, value FROM `/Root/table-1`;"),
            "{ items { uint32_value: 1 } items { uint32_value: 11 } }");

        ApplyChanges(server, shards.at(0), tableId, "my-source", {
            TChange{ .Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 21 },
        });

        UNIT_ASSERT_VALUES_EQUAL(
            KqpSimpleCommit(runtime, sessionId, txId, "SELECT key, value FROM `/Root/table-1`;"),
            "{ items { uint32_value: 1 } items { uint32_value: 11 } }");
    }

    void WaitForContent(TServer::TPtr server, const TString& tablePath, const TString& expected) {
        for (ui32 attempt = 0; attempt < 30; ++attempt) {
            auto content = ReadShardedTable(server, tablePath);
            if (StripInPlace(content) == expected) {
                return;
            }
            SimulateSleep(server, TDuration::Seconds(1));
        }

        UNIT_ASSERT_VALUES_EQUAL(StripString(ReadShardedTable(server, tablePath)), expected);
    }

    Y_UNIT_TEST(AsyncIndexFromRowConsistentBase) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto sender = server->GetRuntime()->AllocateEdgeActor();
        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        WaitForContent(server, indexPath, "value = 11, key = 1");

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 22},
        });
        WaitForContent(server, indexPath, "value = 22, key = 1");

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, indexPath), "value = 22, key = 1\n");

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 2, .WriteTxId = 0, .Key = 1, .Value = 0, .Operation = TChange::EOperation::Erase},
        });
        WaitForContent(server, indexPath, "");

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 3, .WriteTxId = 0, .Key = 1, .Value = 33, .Operation = TChange::EOperation::Reset},
        });
        WaitForContent(server, indexPath, "value = 33, key = 1");
    }

    enum class EAsyncIndexBatch {
        EmptyUpsert,
        NonIndexedUpdate,
        CompositeIndexUpdate,
    };

    void CheckAsyncIndexAfterMediatorProgress(EAsyncIndexBatch scenario) {
        const bool compositeIndex = scenario == EAsyncIndexBatch::CompositeIndexUpdate;
        const bool emptyUpsert = scenario == EAsyncIndexBatch::EmptyUpsert;
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        TVector<TString> indexColumns = {"value"};
        if (compositeIndex) {
            indexColumns.push_back("value2");
        }
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false},
                {"value2", "Uint32", false, false},
            })
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .Indexes({{"by_value", std::move(indexColumns), {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}}));
        const ui64 tabletId = shards.at(0);

        using TUpdates = TVector<std::pair<ui32, ui32>>;
        const auto apply = [&](i64 offset, const TVector<TUpdates>& batch) {
            auto request = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>(tableId.PathId, tableId.SchemaVersion);
            request->Record.SetSource("source");
            request->Record.SetDatabaseName("/Root");
            const TCell key = TCell::Make<ui32>(1);
            const auto serializedKey = TSerializedCellVec::Serialize({&key, 1});
            for (const auto& updates : batch) {
                auto* change = request->Record.AddChanges();
                change->SetSourceOffset(offset++);
                change->SetKey(serializedKey);
                auto* upsert = change->MutableUpsert();
                TVector<TCell> cells;
                for (const auto& [tag, value] : updates) {
                    upsert->AddTags(tag);
                    cells.push_back(TCell::Make(value));
                }
                upsert->SetData(TSerializedCellVec::Serialize(cells));
            }
            runtime.SendToPipe(tabletId, sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(sender);
            UNIT_ASSERT_C(result->Get()->Record.GetStatus() ==
                NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK,
                result->Get()->Record.ShortDebugString());
        };

        // Create the source before observing offsets so the observer sees only batch updates.
        if (compositeIndex) {
            apply(0, {{{2, 10}, {3, 20}}});
            WaitForContent(server, indexPath, "value = 10, value2 = 20, key = 1");
        } else {
            apply(0, {});
        }

        const auto shardActor = ResolveTablet(runtime, tabletId);
        auto* shard = dynamic_cast<TDataShard*>(runtime.FindActor(shardActor));
        UNIT_ASSERT(shard);
        auto* executor = dynamic_cast<NTabletFlatExecutor::NFlatExecutorSetup::IExecutor*>(
            runtime.FindActor(shard->ExecutorID()));
        UNIT_ASSERT(executor);

        // Use the normal registration result to give this shard a controllable
        // shared mediator step, above its existing read/write edges.
        constexpr ui64 initialStepAdvance = 10000;
        constexpr ui64 concurrentStepAdvance = 100;
        const ui64 initialStep = shard->GetMvccVersion().Step + initialStepAdvance;
        auto step = MakeIntrusive<TMediatorTimecastSharedEntry>();
        step->Set(initialStep);
        auto entry = MakeIntrusive<TMediatorTimecastEntry>(step, step);
        runtime.Send(new IEventHandle(shardActor, sender,
            new TEvMediatorTimecast::TEvRegisterTabletResult(tabletId, entry)));

        const auto runTx = [&](TReplicationSetupTx::TCallback callback) {
            bool done = false;
            runtime.Register(new TSubmitReplicationSetupTx(executor,
                new TReplicationSetupTx(shard, std::move(callback), done)));
            runtime.WaitFor("replication setup transaction", [&] { return done; });
        };
        auto advance = MakeIntrusive<TAdvanceMediatorOnOffset>(step, initialStep + concurrentStepAdvance);
        runTx([&](auto& txc) {
            UNIT_ASSERT_VALUES_EQUAL(shard->GetMvccVersion().Step, initialStep);
            txc.DB.SetTableObserver(txc.DB.GetScheme().TableNames.at("ReplicationSourceOffsets"), advance);
        });

        THashSet<ui64> enqueued, removed;
        auto enqueueObserver = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords>([&](auto& ev) {
            if (ev->Sender == shardActor) {
                for (const auto& record : ev->Get()->Records) {
                    enqueued.insert(record.Order);
                }
            }
        });
        auto removeObserver = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRemoveRecords>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == shardActor) {
                for (ui64 order : ev->Get()->Records) {
                    if (enqueued.contains(order)) {
                        removed.insert(order);
                    }
                }
            }
        });

        const TUpdates secondUpdate = emptyUpsert ? TUpdates{} : TUpdates{{3, 21}};
        apply(compositeIndex ? 1 : 0, {{{2, 11}}, secondUpdate});
        UNIT_ASSERT_VALUES_EQUAL(advance->Updates, 2);
        UNIT_ASSERT_VALUES_EQUAL(step->Get(), initialStep + concurrentStepAdvance);
        runTx([&](auto& txc) {
            txc.DB.SetTableObserver(txc.DB.GetScheme().TableNames.at("ReplicationSourceOffsets"), nullptr);
        });

        // Wait for the entire batch before checking the final index contents.
        runtime.WaitFor("all replication index records delivered", [&] {
            return !enqueued.empty() && enqueued == removed;
        });
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), emptyUpsert
            ? "key = 1, value = 11, value2 = (empty maybe)\n"
            : "key = 1, value = 11, value2 = 21\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, indexPath), compositeIndex
            ? "value = 11, value2 = 21, key = 1\n"
            : "value = 11, key = 1\n");
    }

    Y_UNIT_TEST_TWIN(AsyncIndexReadsOwnBatchWritesAfterMediatorProgress, EmptyUpsert) {
        CheckAsyncIndexAfterMediatorProgress(EmptyUpsert ? EAsyncIndexBatch::EmptyUpsert : EAsyncIndexBatch::NonIndexedUpdate);
    }

    Y_UNIT_TEST(AsyncIndexReadsOwnBatchWritesAfterMediatorProgressCompositeIndex) {
        CheckAsyncIndexAfterMediatorProgress(EAsyncIndexBatch::CompositeIndexUpdate);
    }

    Y_UNIT_TEST(AsyncIndexRejectsOversizedKeyAtomically) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "String", false, false},
            })
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;
        auto apply = [&](const TVector<TString>& values, TEvResult::EStatus expectedStatus, TEvResult::EReason expectedReason) {
            auto request = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>(tableId.PathId, tableId.SchemaVersion);
            request->Record.SetSource("source");
            for (ui32 i = 0; i < values.size(); ++i) {
                auto* change = request->Record.AddChanges();
                change->SetSourceOffset(i);
                const TCell keyCell = TCell::Make(i + 1);
                change->SetKey(TSerializedCellVec::Serialize({&keyCell, 1}));
                auto* upsert = change->MutableUpsert();
                upsert->AddTags(2);
                const TCell valueCell(values[i].data(), values[i].size());
                upsert->SetData(TSerializedCellVec::Serialize({&valueCell, 1}));
            }

            auto replyTo = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, replyTo, request.Release(), 0, GetPipeConfigWithRetries());
            auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(replyTo);
            const auto status = result->Get()->Record.GetStatus();
            UNIT_ASSERT_C(status == expectedStatus,
                "Unexpected status " << TEvResult::EStatus_Name(status)
                << ", expected " << TEvResult::EStatus_Name(expectedStatus));
            const auto reason = result->Get()->Record.GetReason();
            UNIT_ASSERT_C(reason == expectedReason,
                "Unexpected reason " << TEvResult::EReason_Name(reason)
                << ", expected " << TEvResult::EReason_Name(expectedReason));
        };

        apply({"ok", TString(NLimits::MaxWriteKeySize + 1, 'x')}, TEvResult::STATUS_REJECTED, TEvResult::REASON_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, indexPath), "");

        RebootTablet(runtime, shard, sender);
        apply({"ok"}, TEvResult::STATUS_OK, TEvResult::REASON_NONE);
        UNIT_ASSERT_C(!ReadShardedTable(server, "/Root/table-1").empty(), "The rejected batch advanced the source offset");
    }

    Y_UNIT_TEST_QUAD(AsyncIndexOversizedSnapshotReplay, GlobalConsistency, Reboot) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"a", "String", false, false},
                {"b", "String", false, false},
                {"payload", "String", false, false},
            })
            .Replicated(true)
            .ReplicationConsistencyLevel(GlobalConsistency ? EConsistencyLevel::Global : EConsistencyLevel::Row)
            .Indexes({
                {"by_ab", {"a", "b"}, {"payload"}, NKikimrSchemeOp::EIndexTypeGlobalAsync},
                {"by_payload", {"payload"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync},
            })
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const TString indexPath = "/Root/table-1/by_ab/indexImplTable";
        const TString otherIndexPath = "/Root/table-1/by_payload/indexImplTable";
        const TString large(630000, 'L');
        using TChangeProto = NKikimrTxDataShard::TEvApplyReplicationChanges::TChange;
        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;

        const auto makeChange = [&](i64 offset, ui32 key, const TVector<std::pair<ui32, TString>>& values, bool erase = false) {
            TChangeProto change;
            change.SetSourceOffset(offset);
            change.SetWriteTxId(GlobalConsistency ? 100 + offset : 0);
            const TCell keyCell = TCell::Make(key);
            change.SetKey(TSerializedCellVec::Serialize({&keyCell, 1}));
            if (erase) {
                change.MutableErase();
            } else {
                auto* upsert = change.MutableUpsert();
                TVector<TCell> cells;
                for (const auto& [tag, value] : values) {
                    upsert->AddTags(tag);
                    cells.emplace_back(value.data(), value.size());
                }
                upsert->SetData(TSerializedCellVec::Serialize(cells));
            }
            return change;
        };
        const auto apply = [&](const TVector<TChangeProto>& changes, bool reject = false) {
            auto request = MakeHolder<TEvDataShard::TEvApplyReplicationChanges>(tableId.PathId, tableId.SchemaVersion);
            request->Record.SetSource("source");
            for (const auto& change : changes) {
                request->Record.AddChanges()->CopyFrom(change);
            }
            const auto replyTo = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, replyTo, request.Release(), 0, GetPipeConfigWithRetries());
            const auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(replyTo);
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_C(record.GetStatus() == (reject ? TEvResult::STATUS_REJECTED : TEvResult::STATUS_OK),
                record.ShortDebugString());
            UNIT_ASSERT_C(record.GetReason() == (reject ? TEvResult::REASON_BAD_REQUEST : TEvResult::REASON_NONE),
                record.ShortDebugString());
        };
        const auto commit = [&](i64 offset) {
            if (GlobalConsistency) {
                CommitWrites(server, {"/Root/table-1"}, 100 + offset);
            }
        };
        const auto reboot = [&] {
            if (Reboot) {
                RebootTablet(runtime, shard, sender);
            }
        };

        // The restored snapshot already contains the later source state (S, L).
        apply({makeChange(0, 1, {{2, "S"}, {3, large}, {4, "snapshot"}})});
        commit(0);
        const TString snapshotIndex = TStringBuilder() << "a = S, b = " << large << ", key = 1, payload = snapshot";
        WaitForContent(server, indexPath, snapshotIndex);

        // Explicit oversized keys must still reject the entire batch, including
        // its valid prefix and source offsets, even with an existing pre-image.
        apply({makeChange(1, 1, {{4, "rejected"}}), makeChange(2, 1, {{2, large}, {3, large}})}, true);
        apply({makeChange(1, 1, {{2, TString(NLimits::MaxWriteKeySize + 1, 'X')}})}, true);
        reboot();
        WaitForContent(server, indexPath, snapshotIndex);
        WaitForContent(server, otherIndexPath, "payload = snapshot, key = 1");

        // An older partial update creates (L, L) only on the destination.
        apply({makeChange(1, 1, {{2, large}})});
        WaitForContent(server, indexPath, "");
        reboot();

        // Covered-column changes and other indexes must continue to work while
        // this key is omitted. GLOBAL writes are still uncommitted at this point.
        apply({makeChange(2, 1, {{4, "intermediate"}})});
        WaitForContent(server, otherIndexPath, "payload = intermediate, key = 1");
        WaitForContent(server, indexPath, "");
        if (!GlobalConsistency) {
            UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"),
                TStringBuilder() << "key = 1, a = " << large << ", b = " << large << ", payload = intermediate\n");
        }
        reboot();

        // A partial update restores a valid key without deleting the oversized
        // one. Duplicate delivery must not revert the covered columns.
        apply({makeChange(3, 1, {{2, "S"}, {4, "recovered"}})});
        apply({makeChange(2, 1, {{4, "duplicate"}})});
        const TString recoveredIndex = TStringBuilder() << "a = S, b = " << large << ", key = 1, payload = recovered";
        WaitForContent(server, indexPath, recoveredIndex);
        WaitForContent(server, otherIndexPath, "payload = recovered, key = 1");
        for (i64 offset = 1; offset <= 3; ++offset) {
            commit(offset);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"),
            TStringBuilder() << "key = 1, a = S, b = " << large << ", payload = recovered\n");

        // Deleting an omitted key must also work after restart. A following row
        // proves that no oversized deletion has blocked the index sender.
        apply({makeChange(4, 1, {{2, large}})});
        WaitForContent(server, indexPath, "");
        reboot();
        apply({makeChange(5, 1, {}, true), makeChange(6, 2, {{2, "M"}, {3, "M"}, {4, "marker"}})});
        WaitForContent(server, indexPath, "a = M, b = M, key = 2, payload = marker");
        WaitForContent(server, otherIndexPath, "payload = marker, key = 2");
        for (i64 offset = 4; offset <= 6; ++offset) {
            commit(offset);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"),
            "key = 2, a = M, b = M, payload = marker\n");
    }

    Y_UNIT_TEST_TWIN(AsyncIndexFromGloballyConsistentBase, DeferAsyncIndex) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(DeferAsyncIndex);
        settings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto sender = server->GetRuntime()->AllocateEdgeActor();
        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
        });
        if (!DeferAsyncIndex) {
            WaitForContent(server, indexPath, "value = 11, key = 1");
        }
        server->GetRuntime()->GetAppData(0).FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(false);
        RebootTablet(*server->GetRuntime(), shard, sender);

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 234, .Key = 1, .Value = 22},
        });
        if (DeferAsyncIndex) {
            SimulateSleep(server, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, indexPath), "");
        } else {
            WaitForContent(server, indexPath, "value = 22, key = 1");
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");

        CommitWrites(server, {"/Root/table-1"}, 123);
        if (DeferAsyncIndex) {
            WaitForContent(server, indexPath, "value = 11, key = 1");
        }
        CommitWrites(server, {"/Root/table-1"}, 234);
        WaitForContent(server, indexPath, "value = 22, key = 1");
    }

    Y_UNIT_TEST_QUAD(ShouldIndexOnlyCommittedRowsWhenReplicationStops, CommitLastWrite, UpdatePayload) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(true);
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", false, false},
                {"payload", "Uint32", false, false},
            })
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );
        const auto shard = shards.at(0);
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
        });
        CommitWrites(server, {"/Root/table-1"}, 123);
        WaitForContent(server, indexPath, "value = 11, key = 1");

        auto request = MakeApplyRequest(tableId, 1, UpdatePayload ? 3 : 2, ui32(22));
        request->Record.MutableChanges(0)->SetWriteTxId(234);
        runtime.SendToPipe(shard, sender, request.Release(), 0, GetPipeConfigWithRetries());
        const auto applied = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(applied->Get()->Record.GetStatus()),
            static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK));
        if (CommitLastWrite) {
            RebootTablet(runtime, shard, sender);
            CommitWrites(server, {"/Root/table-1"}, 234);
        }

        // when
        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        RebootTablet(runtime, shard, sender);
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (2, 33);");

        // then
        const ui32 expectedValue = CommitLastWrite && !UpdatePayload ? 22 : 11;
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), TStringBuilder()
            << "key = 1, value = " << expectedValue << ", payload = "
            << (CommitLastWrite && UpdatePayload ? "22" : "(empty maybe)") << "\n"
            << "key = 2, value = 33, payload = (empty maybe)\n");
        WaitForContent(server, indexPath, TStringBuilder()
            << "value = " << expectedValue << ", key = 1\nvalue = 33, key = 2");
    }

    Y_UNIT_TEST(ShouldCommitWritesWhenTableIsUnderIncrementalRestore) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto& modify = *request->Record.MutableTransaction()->MutableModifyScheme();
        modify.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
        modify.SetWorkingDir("/Root");
        modify.SetInternal(true);
        auto& desc = *modify.MutableCreateTable();
        desc.SetName("table-1");
        for (const TString name : {"key", "value"}) {
            auto* column = desc.AddColumns();
            column->SetName(name);
            column->SetType("Uint32");
        }
        desc.AddKeyColumnNames("key");
        auto* config = desc.MutableIncrementalBackupConfig();
        config->SetMode(NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP);
        config->SetConsistency(NKikimrSchemeOp::TTableIncrementalBackupConfig::CONSISTENCY_STRONG);
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        const auto created = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Record.GetStatus(),
            TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
        WaitTxNotification(server, sender, created->Get()->Record.GetTxId());
        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
        });
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");

        // when
        CommitWrites(server, {"/Root/table-1"}, 123);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 11\n");
    }

    Y_UNIT_TEST(ShouldRejectCommitWhenTableIsWrittenAfterReplicationStops) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(true);
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";
        ApplyChanges(server, shards.at(0), tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 22},
        });
        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 33);");
        WaitForContent(server, indexPath, "value = 33, key = 1");

        // when
        CommitWrites(server, {"/Root/table-1"}, 123, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 33\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, indexPath), "value = 33, key = 1\n");
    }

    Y_UNIT_TEST(ShouldRejectCommitWhenShardRestartsAfterReplicationStops) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.FeatureFlags.SetEnableGlobalReplicationAsyncIndexCommit(true);
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );
        ApplyChanges(server, shards.at(0), tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 22},
        });
        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));
        RebootTablet(runtime, shards.at(0), sender);

        // when
        CommitWrites(server, {"/Root/table-1"}, 123, TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1/by_value/indexImplTable"), "");
    }

    ui64 CreateReplicaWithUncommittedRow(Tests::TServer::TPtr server, const TString& name, ui32 value) {
        const auto sender = server->GetRuntime()->AllocateEdgeActor();
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", name, TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Global));
        ApplyChanges(server, shards.at(0), tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = value},
        });
        return shards.at(0);
    }

    TActorId SendCommitWrites(TTestActorRuntime& runtime, const TVector<TString>& tables, ui64 writeTxId) {
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto* tx = request->Record.MutableTransaction()->MutableCommitWrites();
        for (const auto& path : tables) {
            tx->AddTables()->SetTablePath(path);
        }
        tx->SetWriteTxId(writeTxId);
        runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()));
        return sender;
    }

    Y_UNIT_TEST_TWIN(ShouldKeepGroupWholeWhenReplicationStopsBeforeItsCommitIsPlanned, PlanLost) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto first = CreateReplicaWithUncommittedRow(server, "table-1", 11);
        const auto second = CreateReplicaWithUncommittedRow(server, "table-2", 22);
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& ev) {
            const auto& affectedSet = ev->Get()->Record.GetTransaction().GetAffectedSet();
            return std::all_of(affectedSet.begin(), affectedSet.end(), [&](const auto& item) {
                return item.GetTabletId() == first || item.GetTabletId() == second;
            });
        });
        const auto committer = SendCommitWrites(runtime, {"/Root/table-1", "/Root/table-2"}, 123);
        runtime.WaitFor("commit prepared in both tables", [&] { return plans.size() == 1; });

        // when
        const auto alterTxId = AsyncAlterDropReplicationConfig(server, "/Root", "table-1");
        SimulateSleep(server, TDuration::Seconds(1));
        plans.Stop();
        if (PlanLost) {
            plans.clear();
        } else {
            plans.Unblock();
        }
        WaitTxNotification(server, sender, alterTxId);

        // then
        if (!PlanLost) {
            const auto status = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(committer);
            UNIT_ASSERT_VALUES_EQUAL(status->Get()->Record.GetStatus(),
                static_cast<ui32>(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete));
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), PlanLost ? "" : "key = 1, value = 11\n");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-2"), PlanLost ? "" : "key = 1, value = 22\n");
    }

    Y_UNIT_TEST(ShouldRejectCommitInAllTablesWhenReplicationOfOneTableStopsBeforeItIsPrepared) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);
        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto stoppedShard = CreateReplicaWithUncommittedRow(server, "table-1", 11);
        CreateReplicaWithUncommittedRow(server, "table-2", 22);
        const auto stoppedShardActor = ResolveTablet(runtime, stoppedShard);
        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == stoppedShardActor
                && ev->Get()->GetTxKind() == NKikimrTxDataShard::TX_KIND_COMMIT_WRITES;
        });
        const auto committer = SendCommitWrites(runtime, {"/Root/table-1", "/Root/table-2"}, 123);
        runtime.WaitFor("commit proposal to the stopped table", [&] { return proposals.size() == 1; });
        WaitTxNotification(server, sender, AsyncAlterDropReplicationConfig(server, "/Root", "table-1"));

        // when
        proposals.Stop().Unblock();

        // then
        const auto status = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(committer);
        UNIT_ASSERT_VALUES_EQUAL(status->Get()->Record.GetStatus(),
            static_cast<ui32>(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ProxyShardNotAvailable));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-2"), "");
    }

    Y_UNIT_TEST_QUAD(ShouldIndexGlobalWritesWhenShardSplitsBeforeCommit, Merge, Reboot) {
        // given
        TAsyncIndexReplicaEnv env;
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 123, .Key = 5, .Value = 55},
        });
        TTransferredRecordKeys<TSet<ui32>> transferred(env.Runtime, ReadLockChangeRecordKey);
        ui64 restarted = 0;
        bool resumed = false;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvGetLockChangeRecords>([&](auto& ev) {
            auto& request = ev->Get()->Record;
            request.SetMaxBytes(1);
            if (Reboot && !restarted && request.GetCursor().GetRecordIndex() == 1) {
                restarted = request.GetDstTabletId();
                RebootTablet(env.Runtime, restarted, env.Sender);
            } else if (restarted && request.GetDstTabletId() == restarted) {
                UNIT_ASSERT_VALUES_EQUAL(request.GetCursor().GetRecordIndex(), 1u);
                resumed = true;
            }
        });
        env.SplitShard(5);
        const auto shards = GetTableShards(env.Server, env.Sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(resumed, Reboot);
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(0)), "1");
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(1)), "5");
        ApplyChanges(env.Server, shards.at(0), env.TableId, "source", {
            TChange{.Offset = 2, .WriteTxId = 123, .Key = 2, .Value = 22},
        });
        ApplyChanges(env.Server, shards.at(1), env.TableId, "source", {
            TChange{.Offset = 3, .WriteTxId = 123, .Key = 6, .Value = 66},
        });
        if (Merge) {
            for (ui64 child : shards) {
                CompactTable(env.Runtime, child, env.TableId, true);
            }
            WaitTxNotification(env.Server, env.SplitSender, AsyncMergeTable(env.Server, env.SplitSender, "/Root/table-1", shards));
            const auto merged = GetTableShards(env.Server, env.Sender, "/Root/table-1");
            UNIT_ASSERT_VALUES_EQUAL(merged.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(merged.at(0)), "1,2,5,6");
        }
        if (Reboot) {
            for (ui64 child : GetTableShards(env.Server, env.Sender, "/Root/table-1")) {
                RebootTablet(env.Runtime, child, env.Sender);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(env.Server, indexPath), "");

        // when
        CommitWrites(env.Server, {"/Root/table-1"}, 123);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(env.Server, "/Root/table-1"),
            "key = 1, value = 11\nkey = 2, value = 22\nkey = 5, value = 55\nkey = 6, value = 66\n");
        WaitForContent(env.Server, indexPath,
            "value = 11, key = 1\nvalue = 22, key = 2\nvalue = 55, key = 5\nvalue = 66, key = 6");
    }

    Y_UNIT_TEST(ShouldSendEachRecordToItsShardWhenShardSplitsIntoThree) {
        // given
        TAsyncIndexReplicaEnv env;
        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 123, .Key = 5, .Value = 55},
            TChange{.Offset = 2, .WriteTxId = 123, .Key = 9, .Value = 99},
        });
        TTransferredRecordKeys<TSet<ui32>> transferred(env.Runtime, ReadLockChangeRecordKey);

        // when
        WaitTxNotification(env.Server, env.SplitSender, AsyncSplitTableAtKeys(env.Server, env.SplitSender, "/Root/table-1", env.Shard, {4, 8}));

        // then
        const auto shards = GetTableShards(env.Server, env.Sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(0)), "1");
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(1)), "5");
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(2)), "9");
    }

    Y_UNIT_TEST(ShouldSendEachCompositeKeyRecordToOneShardWhenSplitBorderIsPrefix) {
        // given
        TAsyncIndexReplicaEnv env(AsyncIndexReplicaOptions()
            .Columns({
                {"user", "Uint32", true, false},
                {"ts", "Uint64", true, false},
                {"value", "Uint32", false, false},
            })
        );
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        ApplyCompositeKeyChange(env.Server, env.Shard, env.TableId, 0, 123, 4, 1, 11);
        ApplyCompositeKeyChange(env.Server, env.Shard, env.TableId, 1, 123, 5, 100, 22);
        ApplyCompositeKeyChange(env.Server, env.Shard, env.TableId, 2, 123, 6, 1, 33);
        TTransferredRecordKeys<TVector<TString>> transferred(env.Runtime, ReadCompositeKey);
        env.SplitShard(5);
        const auto shards = GetTableShards(env.Server, env.Sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(0)), "4:1");
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(1)), "5:100,6:1");

        // when
        CommitWrites(env.Server, {"/Root/table-1"}, 123);

        // then
        WaitForContent(env.Server, indexPath,
            "value = 11, user = 4, ts = 1\nvalue = 22, user = 5, ts = 100\nvalue = 33, user = 6, ts = 1");
    }

    Y_UNIT_TEST(ShouldTransferLockChangeRecordsWhenSourceRepliesAfterTimeout) {
        // given
        TAsyncIndexReplicaEnv env;
        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 123, .Key = 5, .Value = 55},
        });
        THashMap<TActorId, std::unique_ptr<IEventHandle>> heldReplies;
        THashSet<IEventHandle*> releasedReplies;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvGetLockChangeRecords>([&](auto& ev) {
            ev->Get()->Record.SetMaxBytes(1);
            if (auto held = heldReplies.find(ev->Sender); held != heldReplies.end()) {
                releasedReplies.insert(held->second.get());
                env.Runtime.Send(held->second.release(), 0, true);
                heldReplies.erase(held);
            }
        });
        auto replies = env.Runtime.AddObserver<TEvDataShard::TEvLockChangeRecords>([&](auto& ev) {
            IEventHandle* reply = ev.Get();
            if (!releasedReplies.erase(reply)) {
                const TActorId recipient = ev->Recipient;
                heldReplies[recipient].reset(ev.Release());
            }
        });

        // when
        env.SplitShard(5);
        CommitWrites(env.Server, {"/Root/table-1"}, 123);

        // then
        WaitForContent(env.Server, "/Root/table-1/by_value/indexImplTable", "value = 11, key = 1\nvalue = 55, key = 5");
    }

    Y_UNIT_TEST(ShouldNotTransferLockChangeRecordsOfCommittedWriteWhenShardSplits) {
        // given
        TAsyncIndexReplicaEnv env;
        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 124, .Key = 5, .Value = 55},
        });
        NActors::TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedEnqueueRecords(env.Runtime);
        CommitWrites(env.Server, {"/Root/table-1"}, 123);
        env.Runtime.WaitFor("committed index records", [&] { return !blockedEnqueueRecords.empty(); });
        TSet<ui32> transferredKeys;
        auto replies = env.Runtime.AddObserver<TEvDataShard::TEvLockChangeRecords>([&](auto& ev) {
            for (const auto& record : ev->Get()->Record.GetPage().GetRecords()) {
                transferredKeys.insert(ReadLockChangeRecordKey(record.GetBody()));
            }
        });
        THashSet<ui64> ackedDstTabletIds;
        auto acks = env.Runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshotAck>([&](auto& ev) {
            ackedDstTabletIds.insert(ev->Get()->Record.GetTabletId());
        });

        // when
        AsyncSplitTable(env.Server, env.SplitSender, "/Root/table-1", env.Shard, 5);
        env.Runtime.WaitFor("split snapshots applied", [&] { return ackedDstTabletIds.size() >= 2; });

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", transferredKeys), "5");
    }

    Y_UNIT_TEST_TWIN(ShouldRetryLockChangeRecordsRequestWhenSourceIsNotReady, UnknownStatus) {
        // given
        TAsyncIndexReplicaEnv env;
        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 123, .Key = 5, .Value = 55},
        });
        bool rejected = false;
        TSet<ui32> transferredKeys;
        auto replies = env.Runtime.AddObserver<TEvDataShard::TEvLockChangeRecords>([&](auto& ev) {
            auto& reply = ev->Get()->Record;
            if (!rejected) {
                rejected = true;
                if (UnknownStatus) {
                    reply.ClearStatus();
                } else {
                    reply.SetStatus(NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE);
                }
                reply.ClearPage();
            }
            for (const auto& record : reply.GetPage().GetRecords()) {
                transferredKeys.insert(ReadLockChangeRecordKey(record.GetBody()));
            }
        });

        // when
        env.SplitShard(5);

        // then
        UNIT_ASSERT(rejected);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", transferredKeys), "1,5");
    }

    Y_UNIT_TEST(ShouldTransferLockChangeRecordsOfAllWriteTxsWhenEachPageHoldsOneRecord) {
        // given
        TAsyncIndexReplicaEnv env;
        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 900, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 17, .Key = 2, .Value = 22},
            TChange{.Offset = 2, .WriteTxId = 410, .Key = 5, .Value = 55},
            TChange{.Offset = 3, .WriteTxId = 17, .Key = 6, .Value = 66},
            TChange{.Offset = 4, .WriteTxId = 58, .Key = 3, .Value = 33},
            TChange{.Offset = 5, .WriteTxId = 233, .Key = 7, .Value = 77},
            TChange{.Offset = 6, .WriteTxId = 17, .Key = 4, .Value = 44},
        });
        TTransferredRecordKeys<TVector<ui32>> transferred(env.Runtime, ReadLockChangeRecordKey);
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvGetLockChangeRecords>([&](auto& ev) {
            ev->Get()->Record.SetMaxBytes(1);
        });

        // when
        env.SplitShard(5);

        // then
        const auto shards = GetTableShards(env.Server, env.Sender, "/Root/table-1");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(0)), "2,4,3,1");
        UNIT_ASSERT_VALUES_EQUAL(transferred.JoinKeys(shards.at(1)), "6,7,5");
    }

    Y_UNIT_TEST(ShouldRejectLockChangeRecordsRequestWhenDestinationHasAckedSnapshot) {
        // given
        TAsyncIndexReplicaEnv env;
        ApplyChanges(env.Server, env.Shard, env.TableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 123, .Key = 1, .Value = 11},
            TChange{.Offset = 1, .WriteTxId = 123, .Key = 5, .Value = 55},
        });
        THashMap<TActorId, ui64> dstActorToTabletId;
        ui64 servedDstTabletId = 0;
        auto requests = env.Runtime.AddObserver<TEvDataShard::TEvGetLockChangeRecords>([&](auto& ev) {
            dstActorToTabletId[ev->Sender] = ev->Get()->Record.GetDstTabletId();
        });
        auto replies = env.Runtime.AddObserver<TEvDataShard::TEvLockChangeRecords>([&](auto& ev) {
            const ui64 dstTabletId = dstActorToTabletId.at(ev->Recipient);
            if (!servedDstTabletId) {
                servedDstTabletId = dstTabletId;
            }
            if (dstTabletId != servedDstTabletId) {
                ev.Reset();
            }
        });
        ui64 ackedDstTabletId = 0;
        auto acks = env.Runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshotAck>([&](auto& ev) {
            ackedDstTabletId = ev->Get()->Record.GetTabletId();
        });
        AsyncSplitTable(env.Server, env.SplitSender, "/Root/table-1", env.Shard, 5);
        env.Runtime.WaitFor("snapshot ack of the served destination", [&] { return ackedDstTabletId != 0; });
        UNIT_ASSERT_VALUES_EQUAL(ackedDstTabletId, servedDstTabletId);
        SimulateSleep(env.Server, TDuration::Seconds(1));

        // when
        auto request = MakeHolder<TEvDataShard::TEvGetLockChangeRecords>();
        request->Record.SetDstTabletId(ackedDstTabletId);
        env.Runtime.SendToPipe(env.Shard, env.Sender, request.Release(), 0, GetPipeConfigWithRetries());

        // then
        const auto reply = env.Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvLockChangeRecords>(env.Sender);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(reply->Get()->Record.GetStatus()),
            static_cast<ui32>(NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE));
    }

    Y_UNIT_TEST(AsyncIndexNewSourceAfterPageFault) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto sender = server->GetRuntime()->AllocateEdgeActor();
        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .ExecutorCacheSize(1)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        ApplyChanges(server, shard, tableId, "first", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        WaitForContent(server, indexPath, "value = 11, key = 1");

        CompactTable(*server->GetRuntime(), shard, tableId, false);
        RebootTablet(*server->GetRuntime(), shard, sender);
        ApplyChanges(server, shard, tableId, "second", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 22},
        });
        WaitForContent(server, indexPath, "value = 22, key = 1");

        RebootTablet(*server->GetRuntime(), shard, sender);
        ApplyChanges(server, shard, tableId, "second", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 33},
        });
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 22\n");
        WaitForContent(server, indexPath, "value = 22, key = 1");
    }

    Y_UNIT_TEST(AsyncIndexRejectsChangeQueueOverflow) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetChangesQueueItemsLimit(1);

        Tests::TServer::TPtr server = new TServer(settings);
        auto &runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");
        const TString indexPath = "/Root/table-1/by_value/indexImplTable";

        NActors::TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedEnqueueRecords(runtime);

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        UNIT_ASSERT_VALUES_EQUAL(blockedEnqueueRecords.size(), 1u);

        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;
        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 22},
        }, TEvResult::STATUS_REJECTED, TEvResult::REASON_OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 11\n");

        blockedEnqueueRecords.Stop().Unblock();
        WaitForContent(server, indexPath, "value = 11, key = 1");
        SimulateSleep(server, TDuration::Seconds(1));

        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 22},
        });
        WaitForContent(server, indexPath, "value = 22, key = 1");
    }

    Y_UNIT_TEST(ShouldRejectReplicationChangesWhenChangesQueueItemsLimitIsLoweredAtRuntime) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        NActors::TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedEnqueueRecords(runtime);
        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        UNIT_ASSERT_VALUES_EQUAL(blockedEnqueueRecords.size(), 1u);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->DataShardControls.ChangesQueueItemsLimit);
        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;

        // when
        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 22},
        }, TEvResult::STATUS_REJECTED, TEvResult::REASON_OVERLOADED);

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 11\n");
    }

    Y_UNIT_TEST(ShouldApplyReplicationChangesWhenChangesQueueItemsLimitIsRaisedAtRuntime) {
        // given
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetChangesQueueItemsLimit(1);

        Tests::TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);
        CreateShardedTable(server, sender, "/Root", "table-1", TShardedTableOptions()
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row)
            .Indexes({{"by_value", {"value"}, {}, NKikimrSchemeOp::EIndexTypeGlobalAsync}})
        );

        const auto shard = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId = ResolveTableId(server, sender, "/Root/table-1");

        NActors::TBlockEvents<NChangeExchange::TEvChangeExchange::TEvEnqueueRecords> blockedEnqueueRecords(runtime);
        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 0, .WriteTxId = 0, .Key = 1, .Value = 11},
        });
        UNIT_ASSERT_VALUES_EQUAL(blockedEnqueueRecords.size(), 1u);
        TControlBoard::SetValue(2, runtime.GetAppData().Icb->DataShardControls.ChangesQueueItemsLimit);

        // when
        ApplyChanges(server, shard, tableId, "source", {
            TChange{.Offset = 1, .WriteTxId = 0, .Key = 1, .Value = 22},
        });

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 22\n");
    }

    struct TIndexBacklogEnv: public TAsyncIndexReplicaEnv {
        using TEvEnqueueRecords = NChangeExchange::TEvChangeExchange::TEvEnqueueRecords;

        static constexpr ui32 RowsCount = 10;
        static constexpr ui64 QueueItemsLimit = 4;
        static constexpr ui64 PageItemsLimit = QueueItemsLimit / 2;

        TString IndexPath = "/Root/table-1/by_value/indexImplTable";
        TMap<ui32, ui32> KeyToValue;
        size_t MaxEnqueuedRecords = 0;
        TTestActorRuntime::TEventObserverHolder EnqueuedRecords;
        NActors::TBlockEvents<TEvEnqueueRecords> BlockedEnqueueRecords;

        TIndexBacklogEnv()
            : EnqueuedRecords(Runtime.AddObserver<TEvEnqueueRecords>([this](auto& ev) {
                MaxEnqueuedRecords = Max(MaxEnqueuedRecords, ev->Get()->Records.size());
            }))
            , BlockedEnqueueRecords(Runtime)
        {
            TVector<TChange> changes;
            for (ui32 key = 1; key <= RowsCount; ++key) {
                changes.push_back(TChange{.Offset = key, .WriteTxId = 123, .Key = key, .Value = key * 10});
                KeyToValue[key] = key * 10;
            }
            ApplyChanges(Server, Shard, TableId, "source", changes);
            TControlBoard::SetValue(QueueItemsLimit, Runtime.GetAppData().Icb->DataShardControls.ChangesQueueItemsLimit);
        }

        void CommitRows() {
            CommitWrites(Server, {"/Root/table-1"}, 123);
        }

        void ResumeIndexDelivery() {
            BlockedEnqueueRecords.Stop().Unblock();
        }

        void ApplyNextRow(
                NKikimrTxDataShard::TEvApplyReplicationChangesResult::EStatus status,
                NKikimrTxDataShard::TEvApplyReplicationChangesResult::EReason reason)
        {
            ApplyChanges(Server, Shard, TableId, "source", {
                TChange{.Offset = RowsCount + 1, .WriteTxId = 234, .Key = RowsCount + 1, .Value = 1000},
            }, status, reason);
        }

        void WaitForIndex() {
            TMap<ui32, ui32> valueToKey;
            for (const auto& [key, value] : KeyToValue) {
                valueToKey[value] = key;
            }
            TVector<TString> rows;
            for (const auto& [value, key] : valueToKey) {
                rows.push_back(TStringBuilder() << "value = " << value << ", key = " << key);
            }
            WaitForContent(Server, IndexPath, JoinSeq("\n", rows));
        }
    };

    Y_UNIT_TEST(ShouldPublishIndexChangesByPagesWhenCommitExceedsQueueLimit) {
        // given
        TIndexBacklogEnv env;
        env.CommitRows();

        // when
        env.ResumeIndexDelivery();

        // then
        env.WaitForIndex();
        UNIT_ASSERT_LE(env.MaxEnqueuedRecords, env.PageItemsLimit);
    }

    Y_UNIT_TEST(ShouldAcceptReplicationChangesWhenCommittedIndexChangesAreNotDelivered) {
        // given
        TIndexBacklogEnv env;
        env.CommitRows();
        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;

        // when
        env.ApplyNextRow(TEvResult::STATUS_OK, TEvResult::REASON_NONE);

        // then
        env.ResumeIndexDelivery();
        CommitWrites(env.Server, {"/Root/table-1"}, 234);
        env.KeyToValue[env.RowsCount + 1] = 1000;
        env.WaitForIndex();
    }

    Y_UNIT_TEST(ShouldRejectReplicationChangesUntilBacklogIsBelowLimit) {
        // given
        TIndexBacklogEnv env;
        TControlBoard::SetValue(1, env.Runtime.GetAppData().Icb->DataShardControls.ChangesQueueBacklogItemsLimit);
        env.CommitRows();
        using TEvResult = NKikimrTxDataShard::TEvApplyReplicationChangesResult;
        env.ApplyNextRow(TEvResult::STATUS_REJECTED, TEvResult::REASON_OVERLOADED);

        // when
        env.ResumeIndexDelivery();
        env.WaitForIndex();

        // then
        env.ApplyNextRow(TEvResult::STATUS_OK, TEvResult::REASON_NONE);
    }

    Y_UNIT_TEST(ShouldPublishIndexChangesByPagesWhenShardRestartsBeforeDelivery) {
        // given
        TIndexBacklogEnv env;
        env.CommitRows();

        // when
        RebootTablet(env.Runtime, env.Shard, env.Sender);
        env.ResumeIndexDelivery();

        // then
        env.WaitForIndex();
        UNIT_ASSERT_LE(env.MaxEnqueuedRecords, env.PageItemsLimit);
    }

    Y_UNIT_TEST(ShouldPublishCommittedIndexChangesWhenShardSplitsBeforeDelivery) {
        // given
        TIndexBacklogEnv env;
        env.CommitRows();
        THashSet<ui64> ackedDstTabletIds;
        auto acks = env.Runtime.AddObserver<TEvDataShard::TEvSplitTransferSnapshotAck>([&](auto& ev) {
            ackedDstTabletIds.insert(ev->Get()->Record.GetTabletId());
        });

        // when
        const auto splitTxId = AsyncSplitTable(env.Server, env.SplitSender, "/Root/table-1", env.Shard, 5);
        env.Runtime.WaitFor("split snapshots applied", [&] { return ackedDstTabletIds.size() >= 2; });
        env.ResumeIndexDelivery();
        WaitTxNotification(env.Server, env.SplitSender, splitTxId);

        // then
        env.WaitForIndex();
    }

    Y_UNIT_TEST(ShouldPublishCommittedIndexChangesWhenTableIsRenamedBeforeDelivery) {
        // given
        TIndexBacklogEnv env;
        env.CommitRows();
        WaitTxNotification(env.Server, env.Sender, AsyncAlterDropReplicationConfig(env.Server, "/Root", "table-1"));

        // when
        WaitTxNotification(env.Server, env.Sender, AsyncMoveTable(env.Server, "/Root/table-1", "/Root/table-2"));
        env.ResumeIndexDelivery();

        // then
        env.IndexPath = "/Root/table-2/by_value/indexImplTable";
        env.WaitForIndex();
    }

    Y_UNIT_TEST_TWIN(ShouldIndexLocalWriteAfterCommittedChangesWhenReplicationStops, Reboot) {
        // given
        TIndexBacklogEnv env;
        env.CommitRows();
        WaitTxNotification(env.Server, env.Sender, AsyncAlterDropReplicationConfig(env.Server, "/Root", "table-1"));

        // when
        ExecSQL(env.Server, env.Sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (5, 555);");
        if (Reboot) {
            RebootTablet(env.Runtime, env.Shard, env.Sender);
        }

        // then
        env.ResumeIndexDelivery();
        env.KeyToValue[5] = 555;
        env.WaitForIndex();
    }

    // The batch must not be applied until the sequence has been advanced past its values: the
    // data shard sends the advance first and waits for the result.
    Y_UNIT_TEST(ApplyWaitsForSequenceAdvance) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", SequenceTableOptions());

        TBlockEvents<NSequenceProxy::TEvSequenceProxy::TEvAdvanceSequence> blocked(runtime);

        const auto requester = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shards.at(0), requester,
            MakeApplyRequest(tableId, 1, 2, ui32(42)).Release(), 0, GetPipeConfigWithRetries());

        SimulateSleep(server, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1u);
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvDataShard::TEvApplyReplicationChangesResult>(
            requester, TDuration::Seconds(1)));

        const auto advance = blocked.front();
        const auto advancePath = std::get<TString>(advance->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(advancePath, "/Root/table-1/seq");
        UNIT_ASSERT_VALUES_EQUAL(advance->Get()->ObservedMin, 42);
        UNIT_ASSERT_VALUES_EQUAL(advance->Get()->ObservedMax, 42);

        const auto advanceSender = advance->Sender;
        const auto advanceCookie = advance->Cookie;

        blocked.Stop();
        blocked.clear();

        runtime.Send(new IEventHandle(advanceSender, requester,
            new NSequenceProxy::TEvSequenceProxy::TEvAdvanceSequenceResult(tableId.PathId, 42, true),
            0, advanceCookie));

        auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(requester);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(result->Get()->Record.GetStatus()),
            static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 42\n");
    }

    void DoTestApplyAdvancesSequence(const TString& type) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", SequenceTableOptions(type));

        const auto requester = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shards.at(0), requester, (type == "Uint32"
            ? MakeApplyRequest(tableId, 1, 2, ui32(42)).Release()
            : MakeApplyRequest(tableId, 1, 2, i16(42)).Release()), 0, GetPipeConfigWithRetries());

        auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(requester);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(result->Get()->Record.GetStatus()),
            static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_OK));
        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "key = 1, value = 42\n");

        const auto nextValSender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(NSequenceProxy::MakeSequenceProxyServiceID(0), nextValSender,
            new NSequenceProxy::TEvSequenceProxy::TEvNextVal("/Root", "/Root/table-1/seq")));

        auto nextVal = runtime.GrabEdgeEventRethrow<NSequenceProxy::TEvSequenceProxy::TEvNextValResult>(nextValSender);
        UNIT_ASSERT_VALUES_EQUAL(nextVal->Get()->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(nextVal->Get()->Value, 43);
    }

    Y_UNIT_TEST(ApplyAdvancesSequence) {
        DoTestApplyAdvancesSequence("Uint32");
    }

    Y_UNIT_TEST(ApplyAdvancesSmallSerialSequence) {
        DoTestApplyAdvancesSequence("Int16");
    }

    // If the advance does not complete in time, the batch is rejected (and retried by the
    // replication service later) instead of being applied with a lagging sequence.
    Y_UNIT_TEST(ApplyFailsOnSequenceAdvanceTimeout) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", SequenceTableOptions());

        TBlockEvents<NSequenceProxy::TEvSequenceProxy::TEvAdvanceSequence> blocked(runtime);

        const auto requester = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shards.at(0), requester,
            MakeApplyRequest(tableId, 1, 2, ui32(42)).Release(), 0, GetPipeConfigWithRetries());

        SimulateSleep(server, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1u);
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvDataShard::TEvApplyReplicationChangesResult>(
            requester, TDuration::Seconds(1)));

        SimulateSleep(server, TDuration::Seconds(11));

        auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvApplyReplicationChangesResult>(requester);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(result->Get()->Record.GetStatus()),
            static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::STATUS_REJECTED));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(result->Get()->Record.GetReason()),
            static_cast<ui32>(NKikimrTxDataShard::TEvApplyReplicationChangesResult::REASON_OVERLOADED));

        UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(server, "/Root/table-1"), "");
    }

    // `__ydb_row_id` is always stored with the spread layout (the query compiler applies it by column
    // name), so the backing sequence must be advanced in the dense seq space rather than in the row-id
    // space.
    Y_UNIT_TEST(ApplyAdvancesRowIdSequenceInSeqSpace) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root").SetUseRealThreads(false);

        Tests::TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);

        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"__ydb_row_id", "Uint64", false, false, {}, "_seq___ydb_row_id"},
            })
            .Sequences(true)
            .AllowSystemColumnNames(true)
            .Replicated(true)
            .ReplicationConsistencyLevel(EConsistencyLevel::Row);
        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", opts);

        TBlockEvents<NSequenceProxy::TEvSequenceProxy::TEvAdvanceSequence> blocked(runtime);

        const ui64 seq = 7;
        const auto rowId = NTableIndex::NFulltext::RowIdFromSeq(seq);

        const auto requester = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shards.at(0), requester,
            MakeApplyRequest(tableId, 1, /*tag=*/2, ui64(rowId)).Release(), 0, GetPipeConfigWithRetries());

        SimulateSleep(server, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1u);

        const auto advance = blocked.front();
        UNIT_ASSERT_VALUES_EQUAL(std::get<TString>(advance->Get()->Path), "/Root/table-1/_seq___ydb_row_id");
        UNIT_ASSERT_VALUES_EQUAL(advance->Get()->ObservedMin, static_cast<i64>(seq));
        UNIT_ASSERT_VALUES_EQUAL(advance->Get()->ObservedMax, static_cast<i64>(seq));

        blocked.Stop();
        blocked.clear();
    }

}

} // namespace NKikimr
