#include <ydb/core/tx/schemeshard/schemeshard__operation_copy_table.h> // for TShardProposal and TShardProposalInputs
#include <ydb/core/tx/schemeshard/schemeshard__operation.h> // for TOperation::TPreSerializedMessage

#include <benchmark/benchmark.h>
#include <ydb/core/scheme/scheme_tablecell.h> // for TCell, TSerializedCellVec
#include <ydb/library/actors/core/event_pb.h> // for TAllocChunkSerializer

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

using namespace NKikimr;
using namespace NSchemeShard;

namespace {

// Helpers to fabricate TTableInfo objects without a live SchemeShard.

TVector<TTableShardInfo> MakeShards(ui32 n, ui64 ownerId = 1) {
    TVector<TTableShardInfo> v;
    v.reserve(n);
    for (ui32 i = 0; i < n; ++i) {
        TString range = (i + 1 < n) ? TString(1, char(i + 1)) : TString{};
        v.emplace_back(TShardIdx(ownerId, i), range);
    }
    return v;
}

// state.range(0) = partition count, state.range(1) = value column count.
TTableInfo::TPtr MakeBenchTable(::benchmark::State& state, ui64 ownerId) {
    const ui32 numPartitions = static_cast<ui32>(state.range(0));
    const ui32 numValueCols  = static_cast<ui32>(state.range(1));

    auto info = MakeIntrusive<TTableInfo>();

    info->Columns.emplace(1, TTableInfo::TColumn("key", 1, NScheme::NTypeIds::Int64, "", true));
    info->Columns[1].KeyOrder = 0;
    // KeyColumnIds must be maintained as a real SchemeShard would:
    // FillDescriptionCache relies on it.
    info->KeyColumnIds = {1};

    for (ui32 c = 0; c < numValueCols; ++c) {
        const TString colName = TStringBuilder() << "col_" << c;
        info->Columns.emplace(2 + c, TTableInfo::TColumn(colName, 2 + c, NScheme::NTypeIds::Uint64, "", false));
    }

    info->SetPartitioning(MakeShards(numPartitions, ownerId));
    return info;
}

struct TCopyTableBenchFixture : public benchmark::Fixture {
    TTableInfo::TPtr SrcTable;
    TTableInfo::TPtr DstTable;
    THashMap<TShardIdx, TTabletId> ShardToTabletMap;
    NKikimrSchemeOp::TTableDescription EmptyChildren;
    NKikimrSchemeOp::TTableDescription EmptyPatch;
    TVector<TPathId> EmptyStreams;
    NKikimrTxDataShard::TCreateCdcStreamNotice EmptyCdcNotice;
    NKikimrSubDomains::TProcessingParams ProcessingParams;
    // Placement-new storage: TShardProposalInputs has reference members, so
    // copy assignment is deleted; must live across benchmark iterations.
    NCopyTable::TShardProposalInputs* Inputs = nullptr;

    alignas(NCopyTable::TShardProposalInputs) char InputsStorage[sizeof(NCopyTable::TShardProposalInputs)];

    void SetUp(::benchmark::State& state) override {
        SrcTable = MakeBenchTable(state, /*ownerId=*/1);
        DstTable = MakeBenchTable(state, /*ownerId=*/2);

        const ui32 n = static_cast<ui32>(state.range(0));
        ShardToTabletMap.reserve(n * 2);
        for (ui32 i = 0; i < n; ++i) {
            TShardIdx srcIdx(1, i);
            TShardIdx dstIdx(2, i);
            ShardToTabletMap[srcIdx] = TTabletId(1000 + i);
            ShardToTabletMap[dstIdx] = TTabletId(2000 + i);
        }

        auto shardResolver = [this](TShardIdx idx) -> TTabletId {
            return ShardToTabletMap.at(idx);
        };

        Inputs = new (InputsStorage) NCopyTable::TShardProposalInputs{
            .SrcTable = *SrcTable,
            .DstTable = *DstTable,
            .ShardToTablet = shardResolver,
            .SourcePathId = TPathId(1, 10),
            .TargetPathId = TPathId(1, 20),
            .CdcPathId = TPathId(),  // InvalidPathId — no incremental backup
            .DstSubDomainPathId = 0,
            .DstProcessingParams = ProcessingParams,
            .SelfTabletId = 72057594046678944ull,
            .SelfId = TActorId(),
            .SeqNo = TMessageSeqNo{1, 0},
            .DstSchemaVersion = 1,
            .TxId = TTxId(42),
            .DstPath = "/Root/dst",
            .DstName = "dst",
            .DstChildrenTemplate = EmptyChildren,
            .DstDescriptionPatch = EmptyPatch,
            .DstIsAsyncIndexImpl = false,
            .UseIncrementalBackup = false,
            .StreamsToDrop = EmptyStreams,
            .CoordVersion = 0,
            .CreateCdcNotice = EmptyCdcNotice,
        };
    }

    void TearDown(::benchmark::State&) override {
        if (Inputs) {
            Inputs->~TShardProposalInputs();
            Inputs = nullptr;
        }
    }
};

BENCHMARK_DEFINE_F(TCopyTableBenchFixture, BuildConfigureParts)(benchmark::State& state) {
    for (auto _ : state) {
        auto proposals = NCopyTable::BuildConfigurePartsProposals(*Inputs);
        benchmark::DoNotOptimize(proposals);
    }

    // Staged wire accounting over one round: logical bytes (fragment sizes
    // summed over all messages) vs unique payload bytes (shared parts counted
    // once). Keyed by pointer IDENTITY as uintptr_t: THashSet<const char*>
    // would hash the string content at the address, not the address.
    auto proposals = NCopyTable::BuildConfigurePartsProposals(*Inputs);
    i64 wireBytes = 0;
    i64 uniqueBytes = 0;
    THashSet<size_t> seen;
    for (const auto& p : proposals) {
        for (const auto& fragment : p.Fragments.Items) {
            wireBytes += static_cast<i64>(fragment.GetSize());
            if (fragment.GetSize() && seen.insert(reinterpret_cast<uintptr_t>(fragment.GetData())).second) {
                uniqueBytes += static_cast<i64>(fragment.GetSize());
            }
        }
    }
    state.counters["wireBytes"] = wireBytes;
    state.counters["uniqueBytes"] = uniqueBytes;
}

// Partition axis mirrors the describe bench (up to 100k partitions).
const auto ArgPartitionCols = [](::benchmark::Benchmark* b) {
    for (int64_t partitions : {1, 4, 16, 64, 256, 1'024, 4'096, 16'384, 65'536, 100'000}) {
        for (int64_t cols : {4, 16, 64}) {
            b->Args({partitions, cols});
        }
    }
};

// The full staged round, production-shaped: build the staged proposals, move
// each fragment list into a TPreSerializedMessage (as BindMsgToPipe does) and
// materialize it (as DoBindMsg does) — no per-message copies. The delivery-only
// share is the difference against the BuildConfigureParts row of the same shape.
BENCHMARK_DEFINE_F(TCopyTableBenchFixture, BuildStageMaterialize)(benchmark::State& state) {
    const TOperationId opId(TTxId(42), 0);
    for (auto _ : state) {
        auto proposals = NCopyTable::BuildConfigurePartsProposals(*Inputs);
        for (auto& p : proposals) {
            TOperation::TPreSerializedMessage msg(
                TEvDataShard::TEvProposeTransaction::EventType,
                std::move(p.Fragments),
                opId
            );
            benchmark::DoNotOptimize(msg.Materialize());
        }
    }
}

// The delivery-side cost of the pre-fragments form: the full event (SetTxBody
// copy + ProcessingParams copy) serialized eagerly by TAllocChunkSerializer —
// what DoBindMsg did per message before the fragments staging. The bodies are
// precomputed once (the builder side of the old form is a separate measurement,
// recorded in plans/copy_table_proposal_optimization.md).
BENCHMARK_DEFINE_F(TCopyTableBenchFixture, LegacyBuildAndSerialize)(benchmark::State& state) {
    struct TMsg {
        TString Body;
    };
    TVector<TMsg> msgs;
    {
        auto proposals = NCopyTable::BuildConfigurePartsProposals(*Inputs);
        msgs.reserve(proposals.size());
        for (auto& p : proposals) {
            TString wire;
            for (const auto& fragment : p.Fragments.Items) {
                wire.append(TStringBuf(fragment.GetData(), fragment.GetSize()));
            }
            NKikimrTxDataShard::TEvProposeTransaction rec;
            Y_ABORT_UNLESS(rec.ParseFromString(wire));
            msgs.push_back({TString(rec.GetTxBody())});
        }
    }

    for (auto _ : state) {
        for (const auto& m : msgs) {
            auto ev = MakeHolder<TEvDataShard::TEvProposeTransaction>(
                NKikimrTxDataShard::TX_KIND_SCHEME, Inputs->SelfTabletId, Inputs->SelfId,
                ui64(TTxId(42)), m.Body, Inputs->DstProcessingParams
            );
            TAllocChunkSerializer serializer;
            const bool ok = ev->SerializeToArcadiaStream(&serializer);
            Y_ABORT_UNLESS(ok);
            benchmark::DoNotOptimize(serializer.Release(ev->CreateSerializationInfo(false)));
        }
    }
}

// The pre-fragments "before" state, reconstructed end to end: per-partition
// deep CopyFrom of the description cache, an O(columns) TMap rescan for the
// key column ids (the old FillDescriptionCache behavior), a full
// SerializeAsString of the whole TFlatSchemeTransaction, and the eager
// ctor+TAllocChunkSerializer delivery. The HNSW/children member services are
// no-ops for the fabricated tables, matching the old code.
BENCHMARK_DEFINE_F(TCopyTableBenchFixture, BeforeFullBuild)(benchmark::State& state) {
    // Prime the dst description cache once (the old code filled it lazily on
    // the first partition; steady-state iterations start from a warm cache).
    {
        NKikimrSchemeOp::TTableDescription scratch;
        NCopyTable::FillTableDescription(
            Inputs->DstTable, 0, Inputs->DstSchemaVersion,
            Inputs->DstPath, Inputs->DstName, Inputs->TargetPathId, &scratch
        );
    }

    const TMessageSeqNo seqNo = Inputs->SeqNo;
    for (auto _ : state) {
        const auto& srcPartitions = Inputs->SrcTable.GetPartitions();
        const auto& dstPartitions = Inputs->DstTable.GetPartitions();

        for (ui32 i = 0; i < dstPartitions.size(); ++i) {
            const TTabletId srcDatashardId = Inputs->ShardToTablet(srcPartitions[i]->ShardIdx);
            const TTabletId dstDatashardId = Inputs->ShardToTablet(dstPartitions[i]->ShardIdx);

            // The old FillDescriptionCache: O(columns) TMap rescan per call.
            TVector<ui32> keyColumnIds;
            for (const auto& col : Inputs->DstTable.Columns) {
                const ui32 keyOrder = col.second.KeyOrder;
                if (keyOrder != (ui32)-1) {
                    keyColumnIds.resize(std::max<ui32>(keyColumnIds.size(), keyOrder + 1));
                    keyColumnIds[keyOrder] = col.second.Id;
                }
            }

            // dst tx: deep CopyFrom of the description cache + per-partition fields.
            NKikimrTxDataShard::TFlatSchemeTransaction newShardTx;
            // TSchemeShard::FillSeqNo equivalent (the class is only
            // forward-declared here).
            newShardTx.MutableSeqNo()->SetGeneration(seqNo.Generation);
            newShardTx.MutableSeqNo()->SetRound(seqNo.Round);
            auto* createTable = newShardTx.MutableCreateTable();
            createTable->CopyFrom(Inputs->DstTable.TableDescription);
            TString rangeBegin = (i != 0) ? dstPartitions[i - 1]->EndOfRange : TString();
            if (rangeBegin.empty()) {
                TVector<TCell> nullKey(keyColumnIds.size());
                rangeBegin = TSerializedCellVec::Serialize(nullKey);
            }
            createTable->SetPartitionRangeBegin(std::move(rangeBegin));
            createTable->SetPartitionRangeEnd(dstPartitions[i]->EndOfRange);
            createTable->SetPartitionRangeBeginIsInclusive(true);
            createTable->SetPartitionRangeEndIsInclusive(false);
            createTable->SetTableSchemaVersion(Inputs->DstSchemaVersion);
            if (const auto* patch = Inputs->DstTable.PerShardPartitionConfig.FindPtr(dstPartitions[i]->ShardIdx)) {
                ApplyPartitionConfigStoragePatch(*createTable->MutablePartitionConfig(), *patch);
            }
            if (Inputs->DstTable.IsBackup) {
                createTable->SetIsBackup(true);
            }
            if (Inputs->DstTable.IsRestore) {
                createTable->SetIsRestore(true);
            }
            if (Inputs->DstTable.HasReplicationConfig()) {
                createTable->MutableReplicationConfig()->CopyFrom(Inputs->DstTable.ReplicationConfig());
            }
            if (Inputs->DstTable.HasIncrementalBackupConfig()) {
                createTable->MutableIncrementalBackupConfig()->CopyFrom(Inputs->DstTable.IncrementalBackupConfig());
            }

            newShardTx.MutableReceiveSnapshot()->SetTableId_Deprecated(Inputs->TargetPathId.LocalPathId);
            newShardTx.MutableReceiveSnapshot()->MutableTableId()->SetOwnerId(Inputs->TargetPathId.OwnerId);
            newShardTx.MutableReceiveSnapshot()->MutableTableId()->SetTableId(Inputs->TargetPathId.LocalPathId);
            newShardTx.MutableReceiveSnapshot()->AddReceiveFrom()->SetShard(ui64(srcDatashardId));

            // src tx.
            NKikimrTxDataShard::TFlatSchemeTransaction oldShardTx;
            oldShardTx.MutableSeqNo()->SetGeneration(seqNo.Generation);
            oldShardTx.MutableSeqNo()->SetRound(seqNo.Round);
            auto& snapshot = *oldShardTx.MutableSendSnapshot();
            snapshot.SetTableId_Deprecated(Inputs->SourcePathId.LocalPathId);
            snapshot.MutableTableId()->SetOwnerId(Inputs->SourcePathId.OwnerId);
            snapshot.MutableTableId()->SetTableId(Inputs->SourcePathId.LocalPathId);
            snapshot.AddSendTo()->SetShard(ui64(dstDatashardId));
            oldShardTx.SetReadOnly(true);

            // Eager delivery: full body serialize + ctor copy + chunk-serialize.
            auto dstEvent = MakeHolder<TEvDataShard::TEvProposeTransaction>(
                NKikimrTxDataShard::TX_KIND_SCHEME, Inputs->SelfTabletId, Inputs->SelfId,
                ui64(TTxId(42)), newShardTx.SerializeAsString(), Inputs->DstProcessingParams
            );
            if (Inputs->DstSubDomainPathId) {
                dstEvent->Record.SetSubDomainPathId(Inputs->DstSubDomainPathId);
            }
            auto srcEvent = MakeHolder<TEvDataShard::TEvProposeTransaction>(
                NKikimrTxDataShard::TX_KIND_SCHEME, Inputs->SelfTabletId, Inputs->SelfId,
                ui64(TTxId(42)), oldShardTx.SerializeAsString(), Inputs->DstProcessingParams
            );
            for (auto* ev : {dstEvent.Get(), srcEvent.Get()}) {
                TAllocChunkSerializer serializer;
                const bool ok = ev->SerializeToArcadiaStream(&serializer);
                Y_ABORT_UNLESS(ok);
                benchmark::DoNotOptimize(serializer.Release(ev->CreateSerializationInfo(false)));
            }
        }
    }
}

BENCHMARK_REGISTER_F(TCopyTableBenchFixture, BuildConfigureParts)
    ->Apply(ArgPartitionCols)
    ->Unit(benchmark::kMicrosecond);
BENCHMARK_REGISTER_F(TCopyTableBenchFixture, BuildStageMaterialize)
    ->Apply(ArgPartitionCols)
    ->Unit(benchmark::kMicrosecond);
BENCHMARK_REGISTER_F(TCopyTableBenchFixture, BeforeFullBuild)
    ->Apply(ArgPartitionCols)
    ->Unit(benchmark::kMicrosecond);
BENCHMARK_REGISTER_F(TCopyTableBenchFixture, LegacyBuildAndSerialize)
    ->Apply(ArgPartitionCols)
    ->Unit(benchmark::kMicrosecond);

} // namespace
