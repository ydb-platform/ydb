#include <ydb/core/tx/schemeshard/schemeshard__operation_copy_table.h> // for TShardProposal and TShardProposalInputs
#include <ydb/core/tx/schemeshard/schemeshard__operation.h> // for TOperation::TPreSerializedMessage

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/text_format.h>
#include <ydb/library/actors/core/event_load.h> // for TEventSerializedData
#include <ydb/library/actors/core/event_pb.h> // for TRopeStream
#include <util/generic/yexception.h>

#include <library/cpp/testing/unittest/registar.h>

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

namespace pb = google::protobuf;

TVector<TTableShardInfo> MakeShards(ui32 n, ui64 ownerId = 1) {
    TVector<TTableShardInfo> v;
    v.reserve(n);
    for (ui32 i = 0; i < n; ++i) {
        TString range = (i + 1 < n) ? TString(1, char(i + 1)) : TString{};
        v.emplace_back(TShardIdx(ownerId, i), range);
    }
    return v;
}

struct TTestInputs {
    TTableInfo::TPtr SrcTable;
    TTableInfo::TPtr DstTable;
    THashMap<TShardIdx, TTabletId> ShardToTabletMap;
    NKikimrSchemeOp::TTableDescription EmptyChildren;
    NKikimrSchemeOp::TTableDescription EmptyPatch;
    TVector<TPathId> StreamsToDrop;
    NKikimrTxDataShard::TCreateCdcStreamNotice CreateCdcNotice;
    NKikimrSubDomains::TProcessingParams ProcessingParams;

    NCopyTable::TShardProposalInputs MakeInputs(
        bool useIncrementalBackup = false,
        ui64 coordVersion = 0,
        TPathId cdcPathId = TPathId()
    )
    {
        return NCopyTable::TShardProposalInputs{
            .SrcTable = *SrcTable,
            .DstTable = *DstTable,
            .ShardToTablet = [this](TShardIdx idx) -> TTabletId {
                return ShardToTabletMap.at(idx);
            },
            .SourcePathId = TPathId(1, 10),
            .TargetPathId = TPathId(1, 20),
            .CdcPathId = cdcPathId,
            .DstSubDomainPathId = 77,
            .DstProcessingParams = ProcessingParams,
            .SelfTabletId = 72057594046678944ull,
            .SelfId = TActorId(),
            .SeqNo = TMessageSeqNo{3, 5},
            .DstSchemaVersion = 1,
            .TxId = TTxId(42),
            .DstPath = "/Root/dst",
            .DstName = "dst",
            .DstChildrenTemplate = EmptyChildren,
            .DstDescriptionPatch = EmptyPatch,
            .DstIsAsyncIndexImpl = false,
            .UseIncrementalBackup = useIncrementalBackup,
            .StreamsToDrop = StreamsToDrop,
            .CoordVersion = coordVersion,
            .CreateCdcNotice = CreateCdcNotice,
        };
    }
};

// A fabricated table matching what a real SchemeShard feeds into the builders:
// key + value columns, maintained KeyColumnIds, optional per-shard config patches.
TTableInfo::TPtr MakeTestTable(ui32 numPartitions, bool withPerShardPatch, ui64 ownerId) {
    auto info = MakeIntrusive<TTableInfo>();
    info->Columns.emplace(1, TTableInfo::TColumn("key", 1, NScheme::NTypeIds::Int64, "", true));
    info->Columns[1].KeyOrder = 0;
    info->KeyColumnIds = {1};
    for (ui32 c = 0; c < 3; ++c) {
        const TString colName = TStringBuilder() << "col_" << c;
        info->Columns.emplace(2 + c, TTableInfo::TColumn(colName, 2 + c, NScheme::NTypeIds::Uint64, "", false));
    }
    info->SetPartitioning(MakeShards(numPartitions, ownerId));

    if (withPerShardPatch) {
        for (ui32 i = 0; i < numPartitions; ++i) {
            auto& patch = info->PerShardPartitionConfig[TShardIdx(2, i)];
            auto* family = patch.AddColumnFamilies();
            family->SetId(0);
            family->SetRoom(i % 2);
            auto* room = patch.AddStorageRooms();
            room->SetRoomId(i % 2);
        }
    }
    return info;
}

TTestInputs MakeTestInputs(ui32 numPartitions, bool withPerShardPatch) {
    TTestInputs in;
    in.SrcTable = MakeTestTable(numPartitions, false, /*ownerId=*/1);
    in.DstTable = MakeTestTable(numPartitions, withPerShardPatch, /*ownerId=*/2);
    for (ui32 i = 0; i < numPartitions; ++i) {
        in.ShardToTabletMap[TShardIdx(1, i)] = TTabletId(1000 + i);
        in.ShardToTabletMap[TShardIdx(2, i)] = TTabletId(2000 + i);
    }
    return in;
}

// Reference implementation: the straightforward full-build path.
// BuildConfigurePartsProposals must produce semantically identical bodies,
// however it assembles them internally (full build or piece concatenation).

void RefFillSeqNo(NKikimrTxDataShard::TFlatSchemeTransaction& tx, TMessageSeqNo seqNo) {
    tx.MutableSeqNo()->SetGeneration(seqNo.Generation);
    tx.MutableSeqNo()->SetRound(seqNo.Round);
}

THolder<TEvDataShard::TEvProposeTransaction> RefMakeProposal(
    ui64 tabletId, const TActorId& selfId, TTxId txId,
    const TString& body, const NKikimrSubDomains::TProcessingParams& params
)
{
    return MakeHolder<TEvDataShard::TEvProposeTransaction>(
        NKikimrTxDataShard::TX_KIND_SCHEME, tabletId, selfId,
        ui64(txId), body, params
    );
}

struct TRefProposal {
    TTabletId TabletId;
    TShardIdx ShardIdx;
    TString Body;  // full serialized TEvProposeTransaction record
};

TVector<TRefProposal> RefBuildProposals(const NCopyTable::TShardProposalInputs& in) {
    const auto& srcPartitions = in.SrcTable.GetPartitions();
    const auto& dstPartitions = in.DstTable.GetPartitions();

    TVector<TRefProposal> proposals;
    proposals.reserve(dstPartitions.size() * 2);

    for (ui32 i = 0; i < dstPartitions.size(); ++i) {
        const TShardIdx srcShardIdx = srcPartitions[i]->ShardIdx;
        const TTabletId srcDatashardId = in.ShardToTablet(srcShardIdx);
        const TShardIdx dstShardIdx = dstPartitions[i]->ShardIdx;
        const TTabletId dstDatashardId = in.ShardToTablet(dstShardIdx);

        // --- dst proposal: CreateTable + ReceiveSnapshot ---
        {
            NKikimrTxDataShard::TFlatSchemeTransaction newShardTx;
            RefFillSeqNo(newShardTx, in.SeqNo);

            auto* createTable = newShardTx.MutableCreateTable();
            NCopyTable::FillTableDescription(
                in.DstTable, i, in.DstSchemaVersion,
                in.DstPath, in.DstName, in.TargetPathId, createTable,
                &in.DstDescriptionPatch, &in.DstChildrenTemplate
            );
            // The impl-table copy's tx must tell the datashard its role.
            if (in.DstIsAsyncIndexImpl) {
                newShardTx.MutableAsyncIndexInfo();
            }

            newShardTx.MutableReceiveSnapshot()->SetTableId_Deprecated(in.TargetPathId.LocalPathId);
            newShardTx.MutableReceiveSnapshot()->MutableTableId()->SetOwnerId(in.TargetPathId.OwnerId);
            newShardTx.MutableReceiveSnapshot()->MutableTableId()->SetTableId(in.TargetPathId.LocalPathId);
            newShardTx.MutableReceiveSnapshot()->AddReceiveFrom()->SetShard(ui64(srcDatashardId));

            auto ev = RefMakeProposal(in.SelfTabletId, in.SelfId, in.TxId,
                newShardTx.SerializeAsString(), in.DstProcessingParams
            );
            if (in.DstSubDomainPathId) {
                ev->Record.SetSubDomainPathId(in.DstSubDomainPathId);
            }
            proposals.push_back({dstDatashardId, dstShardIdx, ev->Record.SerializeAsString()});
        }

        // --- src proposal: SendSnapshot / CreateIncrementalBackupSrc ---
        {
            NKikimrTxDataShard::TFlatSchemeTransaction oldShardTx;
            RefFillSeqNo(oldShardTx, in.SeqNo);

            if (in.UseIncrementalBackup) {
                auto& combined = *oldShardTx.MutableCreateIncrementalBackupSrc();
                auto& snapshot = *combined.MutableSendSnapshot();
                snapshot.SetTableId_Deprecated(in.SourcePathId.LocalPathId);
                snapshot.MutableTableId()->SetOwnerId(in.SourcePathId.OwnerId);
                snapshot.MutableTableId()->SetTableId(in.SourcePathId.LocalPathId);
                snapshot.AddSendTo()->SetShard(ui64(dstDatashardId));

                const bool hasDrop = !in.StreamsToDrop.empty();
                const bool hasCreate = (in.CdcPathId != InvalidPathId);

                if (hasDrop) {
                    auto& dropNotice = *combined.MutableDropCdcStreamNotice();
                    in.SourcePathId.ToProto(dropNotice.MutablePathId());
                    dropNotice.SetTableSchemaVersion(in.CoordVersion);
                    for (const auto& id : in.StreamsToDrop) {
                        id.ToProto(dropNotice.AddStreamPathId());
                    }
                }
                if (hasCreate) {
                    *combined.MutableCreateCdcStreamNotice() = in.CreateCdcNotice;
                    combined.MutableCreateCdcStreamNotice()->SetTableSchemaVersion(in.CoordVersion);
                }
            } else {
                auto& snapshot = *oldShardTx.MutableSendSnapshot();
                snapshot.SetTableId_Deprecated(in.SourcePathId.LocalPathId);
                snapshot.MutableTableId()->SetOwnerId(in.SourcePathId.OwnerId);
                snapshot.MutableTableId()->SetTableId(in.SourcePathId.LocalPathId);
                snapshot.AddSendTo()->SetShard(ui64(dstDatashardId));
                oldShardTx.SetReadOnly(true);
            }

            auto ev = RefMakeProposal(in.SelfTabletId, in.SelfId, in.TxId,
                oldShardTx.SerializeAsString(), in.DstProcessingParams
            );
            proposals.push_back({srcDatashardId, srcShardIdx, ev->Record.SerializeAsString()});
        }
    }

    return proposals;
}

// Chain the staged fragments into the full wire bytes of the proposal event.
TString ChainFragments(const NCopyTable::TShardProposal& proposal) {
    TString wire;
    for (const auto& fragment : proposal.Fragments.Items) {
        wire.append(TStringBuf(fragment.GetData(), fragment.GetSize()));
    }
    return wire;
}

// Field-content comparison for the checklist: scalar values by reflection,
// messages by serialization, repeated fields element-wise. Only fields the
// checklist actually populates reach the unhandled-type branches; a new
// populated kind must be added there explicitly.
bool FieldContentEqual(const pb::Message& a, const pb::Message& b, const pb::FieldDescriptor* f) {
    const auto* ra = a.GetReflection();
    const auto* rb = b.GetReflection();

    if (f->is_repeated()) {
        const int na = ra->FieldSize(a, f);
        if (na != rb->FieldSize(b, f)) {
            return false;
        }
        for (int i = 0; i < na; ++i) {
            switch (f->type()) {
                case pb::FieldDescriptor::TYPE_MESSAGE:
                    if (ra->GetRepeatedMessage(a, f, i).SerializeAsString()
                            != rb->GetRepeatedMessage(b, f, i).SerializeAsString()) {
                        return false;
                    }
                    break;
                case pb::FieldDescriptor::TYPE_STRING:
                case pb::FieldDescriptor::TYPE_BYTES:
                    if (ra->GetRepeatedString(a, f, i) != rb->GetRepeatedString(b, f, i)) {
                        return false;
                    }
                    break;
                case pb::FieldDescriptor::TYPE_UINT32:
                    if (ra->GetRepeatedUInt32(a, f, i) != rb->GetRepeatedUInt32(b, f, i)) {
                        return false;
                    }
                    break;
                case pb::FieldDescriptor::TYPE_UINT64:
                    if (ra->GetRepeatedUInt64(a, f, i) != rb->GetRepeatedUInt64(b, f, i)) {
                        return false;
                    }
                    break;
                default:
                    ythrow yexception() << "unsupported repeated field type: " << f->type_name();
            }
        }
        return true;
    }

    switch (f->type()) {
        case pb::FieldDescriptor::TYPE_MESSAGE:
            return ra->GetMessage(a, f).SerializeAsString() == rb->GetMessage(b, f).SerializeAsString();
        case pb::FieldDescriptor::TYPE_STRING:
        case pb::FieldDescriptor::TYPE_BYTES:
            return ra->GetString(a, f) == rb->GetString(b, f);
        case pb::FieldDescriptor::TYPE_BOOL:
            return ra->GetBool(a, f) == rb->GetBool(b, f);
        case pb::FieldDescriptor::TYPE_UINT32:
            return ra->GetUInt32(a, f) == rb->GetUInt32(b, f);
        case pb::FieldDescriptor::TYPE_UINT64:
            return ra->GetUInt64(a, f) == rb->GetUInt64(b, f);
        case pb::FieldDescriptor::TYPE_ENUM:
            return ra->GetEnum(a, f)->number() == rb->GetEnum(b, f)->number();
        default:
            ythrow yexception() << "unsupported field type: " << f->type_name();
    }
}

TString FieldDebugString(const pb::Message& msg, const pb::FieldDescriptor* f) {
    // Type-safe formatting for any field kind: wrong reflection getters
    // would abort while formatting the diagnostic and mask the assertion.
    TString out;
    if (f->is_repeated()) {
        const int n = msg.GetReflection()->FieldSize(msg, f);
        for (int i = 0; i < n; ++i) {
            if (i) {
                out += ",";
            }
            pb::TextFormat::PrintFieldValueToString(msg, f, i, &out);
        }
    } else {
        pb::TextFormat::PrintFieldValueToString(msg, f, -1, &out);
    }
    return out.empty() ? TString("<empty>") : out;
}

// Read the wire bytes back from a chunked event form, chunk by chunk.
static TString ReadChunks(TRope::TConstIterator it) {
    TString out;
    for (; it.Valid(); it.AdvanceToNextContiguousBlock()) {
        out.append(it.ContiguousData(), it.ContiguousSize());
    }
    return out;
}

// Whole-message equivalence: the chained staged fragments must parse to the same
// event the full-build reference produces. TxBody is compared at the
// TFlatSchemeTransaction level (the staged common+delta concat is not canonical),
// the envelope after clearing TxBody. The staged bytes are additionally checked
// through their chunked forms: the production materialization (one rope chunk per
// fragment) and a re-chunking into 3-byte pieces (transport-style small chunks).
void AssertProposalsEquivalent(
    const TVector<NCopyTable::TShardProposal>& actual,
    const TVector<TRefProposal>& expected
)
{
    UNIT_ASSERT_VALUES_EQUAL(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(ui64(actual[i].TabletId), ui64(expected[i].TabletId));
        UNIT_ASSERT_VALUES_EQUAL(actual[i].ShardIdx, expected[i].ShardIdx);

        TString actualWire = ChainFragments(actual[i]);

        NKikimrTxDataShard::TEvProposeTransaction expectedRec;
        UNIT_ASSERT(expectedRec.ParseFromString(expected[i].Body));
        NKikimrTxDataShard::TFlatSchemeTransaction expectedBody;
        UNIT_ASSERT(expectedBody.ParseFromString(expectedRec.GetTxBody()));
        const TString expectedBodyCanonical = expectedBody.SerializeAsString();
        NKikimrTxDataShard::TEvProposeTransaction expectedEnvelope = expectedRec;
        expectedEnvelope.ClearTxBody();
        const TString expectedEnvelopeCanonical = expectedEnvelope.SerializeAsString();

        // Canonical equivalence of one decoded event against the reference.
        auto checkParsed = [&](const NKikimrTxDataShard::TEvProposeTransaction& rec) {
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
            UNIT_ASSERT_VALUES_EQUAL(body.SerializeAsString(), expectedBodyCanonical);
            NKikimrTxDataShard::TEvProposeTransaction envelope = rec;
            envelope.ClearTxBody();
            UNIT_ASSERT_VALUES_EQUAL(envelope.SerializeAsString(), expectedEnvelopeCanonical);
        };

        // Plain chain: the fragments back to back in one buffer.
        {
            NKikimrTxDataShard::TEvProposeTransaction actualRec;
            UNIT_ASSERT(actualRec.ParseFromString(actualWire));
            checkParsed(actualRec);
        }

        // Production chunking: materialize the staged fragment list the way
        // TPreSerializedMessage::Materialize() does; the bytes must survive the
        // rope round-trip and decode through the production zero-copy stream
        // (chunk-boundary-sensitive).
        TOperation::TPreSerializedMessage msg(
            TEvDataShard::TEvProposeTransaction::EventType,
            TPipeMessageFragments(actual[i].Fragments),
            TOperationId(TTxId(42), 0)
        );
        auto materialized = msg.Materialize();
        UNIT_ASSERT_VALUES_EQUAL(ReadChunks(materialized->GetBeginIter()), actualWire);
        {
            NKikimrTxDataShard::TEvProposeTransaction rec;
            TRopeStream stream(materialized->GetBeginIter(), materialized->GetSize());
            UNIT_ASSERT(rec.ParseFromZeroCopyStream(&stream));
            checkParsed(rec);
        }

        // Small-chunk stress: re-chunk the wire into 3-byte pieces.
        {
            TRope rope;
            for (size_t j = 0; j < actualWire.size(); j += 3) {
                rope.Insert(rope.End(), TRope(TRcBuf(TString(actualWire.substr(j, 3)))));
            }
            NActors::TEventSerializedData chunked(std::move(rope), NActors::TEventSerializationInfo{});
            UNIT_ASSERT_VALUES_EQUAL(ReadChunks(chunked.GetBeginIter()), actualWire);
            NKikimrTxDataShard::TEvProposeTransaction rec;
            TRopeStream stream(chunked.GetBeginIter(), chunked.GetSize());
            UNIT_ASSERT(rec.ParseFromZeroCopyStream(&stream));
            checkParsed(rec);
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TCopyTableProposalsEquivalence) {

    Y_UNIT_TEST(Basic) {
        for (ui32 n : {1u, 4u, 16u, 64u, 256u}) {
            for (bool withPatch : {false, true}) {
                auto in = MakeTestInputs(n, withPatch);
                auto inputs = in.MakeInputs();
                auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);
                auto expected = RefBuildProposals(inputs);
                AssertProposalsEquivalent(actual, expected);

                // The patch must reach the wire: the base config has no rooms,
                // so each dst proposal's PartitionConfig carries the patched
                // StorageRooms.
                if (withPatch) {
                    for (size_t p = 0; p < n; ++p) {
                        const auto& proposal = actual[2 * p];
                        NKikimrTxDataShard::TEvProposeTransaction rec;
                        UNIT_ASSERT(rec.ParseFromString(ChainFragments(proposal)));
                        NKikimrTxDataShard::TFlatSchemeTransaction tx;
                        UNIT_ASSERT(tx.ParseFromString(rec.GetTxBody()));
                        UNIT_ASSERT_C(tx.GetCreateTable().HasPartitionConfig(),
                            "patched proposal must carry PartitionConfig"
                        );
                        UNIT_ASSERT_VALUES_EQUAL(
                            tx.GetCreateTable().GetPartitionConfig().StorageRoomsSize(), 1
                        );
                        UNIT_ASSERT_VALUES_EQUAL(
                            tx.GetCreateTable().GetPartitionConfig().GetStorageRooms(0).GetRoomId(),
                            p % 2
                        );
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(BackupRestoreFlags) {
        auto in = MakeTestInputs(4, false);
        in.DstTable->IsBackup = true;
        in.DstTable->IsRestore = true;
        auto inputs = in.MakeInputs();
        auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);
        auto expected = RefBuildProposals(inputs);
        AssertProposalsEquivalent(actual, expected);

        // The flags must reach the wire on every dst proposal.
        for (size_t p = 0; p < 4; ++p) {
            NKikimrTxDataShard::TEvProposeTransaction rec;
            UNIT_ASSERT(rec.ParseFromString(ChainFragments(actual[2 * p])));
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
            UNIT_ASSERT(body.GetCreateTable().GetIsBackup());
            UNIT_ASSERT(body.GetCreateTable().GetIsRestore());
        }
    }

    Y_UNIT_TEST(ReplicationConfig) {
        auto in = MakeTestInputs(4, false);
        in.DstTable->MutableReplicationConfig().SetMode(
            NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
        );
        auto inputs = in.MakeInputs();
        AssertProposalsEquivalent(
            NCopyTable::BuildConfigurePartsProposals(inputs),
            RefBuildProposals(inputs)
        );
    }

    Y_UNIT_TEST(IncrementalBackupConfig) {
        auto in = MakeTestInputs(4, false);
        in.DstTable->MutableIncrementalBackupConfig().SetMode(
            NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP
        );
        auto inputs = in.MakeInputs();
        AssertProposalsEquivalent(
            NCopyTable::BuildConfigurePartsProposals(inputs),
            RefBuildProposals(inputs)
        );
    }

    Y_UNIT_TEST(IncrementalBackupSrcPath) {
        // Drop + create notices: exercises the CreateIncrementalBackupSrc branch.
        auto in = MakeTestInputs(4, true);
        in.StreamsToDrop = {TPathId(1, 11), TPathId(1, 12)};
        in.CreateCdcNotice.MutablePathId()->SetOwnerId(1);
        in.CreateCdcNotice.MutablePathId()->SetLocalId(13);
        auto inputs = in.MakeInputs(
            /*useIncrementalBackup=*/true,
            /*coordVersion=*/99,
            /*cdcPathId=*/TPathId(1, 13)
        );
        AssertProposalsEquivalent(
            NCopyTable::BuildConfigurePartsProposals(inputs),
            RefBuildProposals(inputs)
        );
    }

    Y_UNIT_TEST(ChildrenTemplate) {
        auto in = MakeTestInputs(4, false);
        // Non-empty children template: indexes/cdc/sequences merge into CreateTable.
        in.EmptyChildren.AddTableIndexes()->SetName("idx");
        in.EmptyChildren.AddCdcStreams()->SetName("stream");
        in.EmptyChildren.AddSequences()->SetName("seq");
        auto inputs = in.MakeInputs();
        AssertProposalsEquivalent(
            NCopyTable::BuildConfigurePartsProposals(inputs),
            RefBuildProposals(inputs)
        );
    }

    Y_UNIT_TEST(ChildrenWireContent) {
        // Content, not just counts: the copied children must reach the wire
        // byte-identically to the children template (a degenerate index
        // description would still bump TableIndexesSize()).
        auto in = MakeTestInputs(2, false);
        auto* idx = in.EmptyChildren.AddTableIndexes();
        idx->SetName("byValue");
        idx->AddKeyColumnNames("value");
        idx->SetType(NKikimrSchemeOp::EIndexTypeGlobalAsync);
        auto inputs = in.MakeInputs();
        auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);
        AssertProposalsEquivalent(actual, RefBuildProposals(inputs));

        for (size_t p = 0; p < 2; ++p) {
            NKikimrTxDataShard::TEvProposeTransaction rec;
            UNIT_ASSERT(rec.ParseFromString(ChainFragments(actual[2 * p])));
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
            const auto& createTable = body.GetCreateTable();
            UNIT_ASSERT_VALUES_EQUAL(createTable.TableIndexesSize(), 1);
            UNIT_ASSERT_C(
                createTable.GetTableIndexes(0).SerializeAsString()
                    == in.EmptyChildren.GetTableIndexes(0).SerializeAsString(),
                "the copied index description must reach the wire unmodified"
            );
        }
    }

    Y_UNIT_TEST(AsyncIndexImplRole) {
        // The impl-table copy's tx must carry AsyncIndexInfo: the datashard
        // applies the collected index calls only when it knows its role.
        auto in = MakeTestInputs(2, false);
        auto inputs = in.MakeInputs();
        inputs.DstIsAsyncIndexImpl = true;
        auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);
        AssertProposalsEquivalent(actual, RefBuildProposals(inputs));

        for (size_t p = 0; p < 2; ++p) {
            NKikimrTxDataShard::TEvProposeTransaction rec;
            UNIT_ASSERT(rec.ParseFromString(ChainFragments(actual[2 * p])));
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
            UNIT_ASSERT_C(
                body.HasAsyncIndexInfo(),
                "the impl-table copy tx must carry AsyncIndexInfo"
            );
        }
    }

    Y_UNIT_TEST(HnswPostingTable) {
        // A copied HNSW posting table must carry the destination index's graph
        // identity, not the source's.
        auto in = MakeTestInputs(4, false);
        auto* hnsw = in.EmptyPatch.MutableLocalHnswIndex();
        hnsw->MutableIndexId()->SetOwnerId(5);
        hnsw->MutableIndexId()->SetLocalId(777);
        hnsw->SetSchemaVersion(3);
        auto inputs = in.MakeInputs();
        auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);
        auto expected = RefBuildProposals(inputs);
        AssertProposalsEquivalent(actual, expected);

        // Absolute check: the dst CreateTable carries exactly the dst index id.
        for (size_t p = 0; p < 4; ++p) {
            NKikimrTxDataShard::TEvProposeTransaction rec;
            UNIT_ASSERT(rec.ParseFromString(ChainFragments(actual[2 * p])));
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
            const auto& createTable = body.GetCreateTable();
            UNIT_ASSERT_C(
                createTable.HasLocalHnswIndex(),
                "copied posting table must carry LocalHnswIndex"
            );
            UNIT_ASSERT_VALUES_EQUAL(
                createTable.GetLocalHnswIndex().GetIndexId().GetOwnerId(), 5
            );
            UNIT_ASSERT_VALUES_EQUAL(
                createTable.GetLocalHnswIndex().GetIndexId().GetLocalId(), 777
            );
            UNIT_ASSERT_VALUES_EQUAL(
                createTable.GetLocalHnswIndex().GetSchemaVersion(), 3
            );
            UNIT_ASSERT_C(
                !createTable.HasHnswInitialBuildId(),
                "build-transient fields must be cleared"
            );
        }
    }

    Y_UNIT_TEST(TierProjection) {
        // The dst partition config carries the tier model as-is; the builders
        // must project the tiers into datashard-visible column families (the
        // member FillTableDescriptionForShardIdx does the same), otherwise the
        // datashard rejects the proposal: the policy references a family id
        // that only the projection creates.
        auto in = MakeTestInputs(4, false);
        auto* config = in.DstTable->TableDescription.MutablePartitionConfig();
        auto* tier = config->AddTiers();
        auto* family = tier->MutableFamily();
        family->SetId(7);
        family->SetRoom(1);
        family->SetName("archive");
        config->MutableTieringPolicy()->AddRules()->SetTierId(7);
        auto inputs = in.MakeInputs();
        auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);
        auto expected = RefBuildProposals(inputs);
        AssertProposalsEquivalent(actual, expected);

        // Absolute check: the dst CreateTable partition config has the tier's
        // family projected in and no tier list left.
        for (size_t p = 0; p < 4; ++p) {
            NKikimrTxDataShard::TEvProposeTransaction rec;
            UNIT_ASSERT(rec.ParseFromString(ChainFragments(actual[2 * p])));
            NKikimrTxDataShard::TFlatSchemeTransaction body;
            UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
            const auto& partitionConfig = body.GetCreateTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(partitionConfig.TiersSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(partitionConfig.ColumnFamiliesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(partitionConfig.GetColumnFamilies(0).GetId(), 7);
            UNIT_ASSERT_VALUES_EQUAL(partitionConfig.GetColumnFamilies(0).GetRoom(), 1);
            UNIT_ASSERT_VALUES_EQUAL(partitionConfig.GetColumnFamilies(0).GetName(), "");
            UNIT_ASSERT_VALUES_EQUAL(
                partitionConfig.GetTieringPolicy().GetRules(0).GetTierId(), 7
            );
        }
    }

    Y_UNIT_TEST(WireCarriesSourceFields) {
        // Field-completeness checklist: every field of the cached destination
        // description must survive into the wire CreateTable, unless the
        // builders deliberately transform it. A field silently dropped here
        // is a copy-table bug that no per-field test may notice.
        auto in = MakeTestInputs(2, false);
        auto& desc = in.DstTable->TableDescription;
        auto* col = desc.AddColumns();
        col->SetName("extra");
        col->SetId(9);
        col->SetTypeId(NScheme::NTypeIds::Uint64);
        desc.AddKeyColumnNames("key");
        desc.AddKeyColumnIds(1);
        desc.MutableTTLSettings()->MutableEnabled();
        desc.MutableDetailedMetricsSettings()->MutableConfigured()->SetMetricsLevel(
            NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition);
        desc.SetCoordinatedSchemaVersion(7);
        desc.SetOmitFollowers(true);
        desc.SetTemporary(true);
        desc.SetSystemColumnNamesAllowed(true);
        desc.SetAllowUnderSameOperation(true);
        desc.SetIsBackup(true);
        desc.SetIsRestore(true);

        auto inputs = in.MakeInputs();
        auto actual = NCopyTable::BuildConfigurePartsProposals(inputs);

        NKikimrTxDataShard::TEvProposeTransaction rec;
        UNIT_ASSERT(rec.ParseFromString(ChainFragments(actual[0])));
        NKikimrTxDataShard::TFlatSchemeTransaction body;
        UNIT_ASSERT(body.ParseFromString(rec.GetTxBody()));
        const auto& createTable = body.GetCreateTable();

        // Fields the builders deliberately transform for the dst table.
        static const THashSet<TString> Transformed = {
            // dst-specific identity
            "Name",
            "Path",
            // the dst schema version is a builder input, not the cached
            // description's
            "TableSchemaVersion",
            // partition config and ranges are re-derived per partition
            "PartitionConfig",
            "PartitionRangeBegin",
            "PartitionRangeEnd",
            "PartitionRangeBeginIsInclusive",
            "PartitionRangeEndIsInclusive",
            // HNSW identity comes from the dst DescriptionPatch
            "LocalHnswIndex",
            "HnswInitialBuildId",
            "HnswInitialBuildDeadlineUs",
        };

        const auto* d = desc.GetDescriptor();
        const auto* r = desc.GetReflection();
        for (int i = 0; i < d->field_count(); ++i) {
            const auto* f = d->field(i);
            if (Transformed.contains(f->name())) {
                continue;
            }
            const bool srcHas = f->is_repeated()
                ? r->FieldSize(desc, f) > 0
                : r->HasField(desc, f);
            if (!srcHas) {
                continue;
            }
            const bool wireHas = f->is_repeated()
                ? r->FieldSize(createTable, f) > 0
                : r->HasField(createTable, f);
            UNIT_ASSERT_C(wireHas,
                "the dst CreateTable silently dropped the field "
                    << f->name());
            // The builders pass the field through unchanged: the wire value
            // must equal the cached description's value element-wise.
            UNIT_ASSERT_C(FieldContentEqual(desc, createTable, f),
                "the dst CreateTable changed the field "
                    << f->name()
                    << ": src=" << FieldDebugString(desc, f)
                    << " wire=" << FieldDebugString(createTable, f));
        }
    }

    Y_UNIT_TEST(TxBodyOpener) {
        // The hand-composed opener must parse as the TxBody field header for
        // bodies of every varint width.
        for (ui64 size : {0ull, 127ull, 128ull, 16383ull, 16384ull, 2097151ull, 2097152ull}) {
            const TString body(size, 'x');
            const auto opener = NCopyTable::MakeTxBodyOpener(body.size());
            TString wire = TString(opener.GetData(), opener.GetSize());
            wire += body;

            NKikimrTxDataShard::TEvProposeTransaction rec;
            UNIT_ASSERT_C(rec.ParseFromString(wire), "bodySize=" << size);
            UNIT_ASSERT_VALUES_EQUAL_C(rec.GetTxBody(), body, "bodySize=" << size);
        }
    }

} // Y_UNIT_TEST_SUITE(TCopyTableProposalsEquivalence)
