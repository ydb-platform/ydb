#include "schemeshard_path_describer.h"
#include "schemeshard_table_scheme_snapshot.h"

#include "index/index_build_info.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/annotations/sensitive.pb.h>

#include <ydb/core/backup/common/index_metadata_scheme.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>

#include <util/generic/hash_set.h>
#include <util/stream/format.h>
#include <util/string/cast.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SCHEMESHARD_DESCRIBE

namespace {

void FillPartitionConfig(const NKikimrSchemeOp::TPartitionConfig& in, NKikimrSchemeOp::TPartitionConfig& out) {
    out.CopyFrom(in);
    NKikimr::NSchemeShard::TPartitionConfigMerger::DeduplicateColumnFamiliesById(out);
    out.MutableStorageRooms()->Clear();
}

}

namespace NKikimr {
namespace NSchemeShard {

// Entries per describe cache chunk: ~1000 entries keep the per-string overhead
// negligible (~26 KB payload blocks) while a dirty chunk rebuild stays ~0.3 ms
// (partitions) / ~1.7 ms (stats-shaped sections at K=1000)
ui32 DescribeChunkEntries = 1000;

static void FillAggregatedStats(NKikimrSchemeOp::TPathDescription& pathDescription, const TAggregatedStats& stats) {
    FillTableStats(pathDescription.MutableTableStats(), stats.Aggregated);
    FillTableMetrics(pathDescription.MutableTabletMetrics(), stats.Aggregated);
}

static void FillTableStatsAndMetrics(NKikimrSchemeOp::TPathDescription& pathDescription, const TPartitionStats& stats) {
    FillTableStats(pathDescription.MutableTableStats(), stats);
    FillTableMetrics(pathDescription.MutableTabletMetrics(), stats);
}

static void FillColumns(
    const TTableInfo& tableInfo,
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription>& out
) {
    bool familyNamesBuilt = false;
    THashMap<ui32, TString> familyNames;

    out.Reserve(tableInfo.Columns.size());
    for (const auto& col : tableInfo.Columns) {
        const auto& cinfo = col.second;
        if (cinfo.IsDropped())
            continue;

        auto* colDescr = out.Add();
        colDescr->SetName(cinfo.Name);
        colDescr->SetType(NScheme::TypeName(cinfo.PType, cinfo.PTypeMod));
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(cinfo.PType, cinfo.PTypeMod);
        colDescr->SetTypeId(columnType.TypeId);
        if (columnType.TypeInfo) {
            *colDescr->MutableTypeInfo() = *columnType.TypeInfo;
        }
        colDescr->SetId(cinfo.Id);
        colDescr->SetNotNull(cinfo.NotNull);
        colDescr->SetSetNotNullInProgress(cinfo.SetNotNullInProgress);

        if (cinfo.Family != 0) {
            colDescr->SetFamily(cinfo.Family);

            if (!familyNamesBuilt) {
                for (const auto& family : tableInfo.PartitionConfig().GetColumnFamilies()) {
                    if (family.HasName() && family.HasId()) {
                        familyNames[family.GetId()] = family.GetName();
                    }
                }
                familyNamesBuilt = true;
            }

            auto it = familyNames.find(cinfo.Family);
            if (it != familyNames.end() && !it->second.empty()) {
                colDescr->SetFamilyName(it->second);
            }
        }

        colDescr->SetIsBuildInProgress(cinfo.IsBuildInProgress);

        switch (cinfo.DefaultKind) {
            case ETableColumnDefaultKind::None:
                break;
            case ETableColumnDefaultKind::FromSequence:
                colDescr->SetDefaultFromSequence(cinfo.DefaultValue);
                break;
            case ETableColumnDefaultKind::FromLiteral:
                Y_ABORT_UNLESS(colDescr->MutableDefaultFromLiteral()->ParseFromString(
                    cinfo.DefaultValue));
                break;
            case ETableColumnDefaultKind::FromExpression:
                Y_ABORT_UNLESS(colDescr->MutableDefaultFromExpression()->ParseFromString(
                    cinfo.DefaultValue));
                break;
        }
    }
}

static void FillKeyColumns(
    const TTableInfo& tableInfo,
    google::protobuf::RepeatedPtrField<TProtoStringType>& names,
    google::protobuf::RepeatedField<ui32>& ids
) {
    Y_ABORT_UNLESS(!tableInfo.KeyColumnIds.empty());
    names.Reserve(tableInfo.KeyColumnIds.size());
    ids.Reserve(tableInfo.KeyColumnIds.size());
    for (ui32 keyColId : tableInfo.KeyColumnIds) {
        *names.Add() = tableInfo.Columns.at(keyColId).Name;
        *ids.Add() = keyColId;
    }

}

void TPathDescriber::FillPathDescr(NKikimrSchemeOp::TDirEntry* descr, TPathElement::TPtr pathEl, TPathElement::EPathSubType subType) {
    FillChildDescr(descr, pathEl);

    descr->SetACL(pathEl->ACL);
    descr->SetPathSubType(subType);
}

void TPathDescriber::FillChildDescr(NKikimrSchemeOp::TDirEntry* descr, TPathElement::TPtr pathEl) {
    bool createFinished = pathEl->IsCreateFinished();

    descr->SetName(pathEl->Name);

    descr->SetSchemeshardId(pathEl->PathId.OwnerId);
    descr->SetPathId(pathEl->PathId.LocalPathId);

    descr->SetParentPathId(pathEl->ParentPathId.LocalPathId); //???? ParentPathOwnerId

    descr->SetPathType(pathEl->PathType);
    descr->SetOwner(pathEl->Owner);

    descr->SetPathState(pathEl->PathState); // ???? can't be consistent KIKIMR-8861
    descr->SetCreateFinished(createFinished); // use this instead of PathState

    descr->SetCreateTxId(ui64(pathEl->CreateTxId));
    if (createFinished) {
        descr->SetCreateStep(ui64(pathEl->StepCreated));
    }

    if (pathEl->PathType != NKikimrSchemeOp::EPathTypeSubDomain
        && pathEl->PathType != NKikimrSchemeOp::EPathTypeExtSubDomain) {
        descr->SetChildrenExist(pathEl->GetAliveChildren() > 0);
    }

    if (pathEl->PathType != NKikimrSchemeOp::EPathTypePersQueueGroup) {
        descr->SetACL(pathEl->ACL); // YDBOPS-1328
    }
}

TPathElement::EPathSubType TPathDescriber::CalcPathSubType(const TPath& path) {
    if (!path.IsResolved()) {
        return TPathElement::EPathSubType::EPathSubTypeEmpty;
    }

    // Local indexes have no impl tables, so resolve their subtype early.
    // Global indexes fall through to the logic below that inspects impl table children.
    if (path.Base()->IsTableIndex()) {
        const auto& pathId = path.Base()->PathId;
        if (auto it = Self->Indexes.find(pathId); it != Self->Indexes.end()) {
            auto indexInfo = it->second;
            switch (indexInfo->Type) {
                case NKikimrSchemeOp::EIndexTypeLocalBloomFilter:
                    return TPathElement::EPathSubType::EPathSubTypeLocalBloomFilterIndex;
                case NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter:
                    return TPathElement::EPathSubType::EPathSubTypeLocalBloomNgramFilterIndex;
                case NKikimrSchemeOp::EIndexTypeLocalMinMax:
                    return TPathElement::EPathSubType::EPathSubTypeLocalMinMaxIndex;
                case NKikimrSchemeOp::EIndexTypeLocalCountMinSketch:
                    return TPathElement::EPathSubType::EPathSubTypeLocalCountMinSketchIndex;
                case NKikimrSchemeOp::EIndexTypeInvalid:
                case NKikimrSchemeOp::EIndexTypeGlobal:
                case NKikimrSchemeOp::EIndexTypeGlobalAsync:
                case NKikimrSchemeOp::EIndexTypeGlobalUnique:
                case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
                case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
                case NKikimrSchemeOp::EIndexTypeGlobalJson:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
                case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
                    break;
            }
        }
    }

    if (path.IsCommonSensePath()) {
        return TPathElement::EPathSubType::EPathSubTypeEmpty;
    }

    const auto parentPath = path.Parent();
    Y_ABORT_UNLESS(parentPath.IsResolved());

    if (parentPath.IsTableIndex()) {
        const auto& pathId = parentPath.Base()->PathId;
        Y_ABORT_UNLESS(Self->Indexes.contains(pathId));
        auto indexInfo = Self->Indexes.at(pathId);

        switch (indexInfo->Type) {
            case NKikimrSchemeOp::EIndexTypeGlobalAsync:
                return TPathElement::EPathSubType::EPathSubTypeAsyncIndexImplTable;
            case NKikimrSchemeOp::EIndexTypeGlobal:
            case NKikimrSchemeOp::EIndexTypeGlobalUnique:
                return TPathElement::EPathSubType::EPathSubTypeSyncIndexImplTable;
            case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
                return TPathElement::EPathSubType::EPathSubTypeVectorKmeansTreeIndexImplTable;
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
                return TPathElement::EPathSubType::EPathSubTypeFulltextIndexImplTable;
            case NKikimrSchemeOp::EIndexTypeGlobalJson:
            case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
                return TPathElement::EPathSubType::EPathSubTypeJsonIndexImplTable;
            case NKikimrSchemeOp::EIndexTypeInvalid:
                return TPathElement::EPathSubType::EPathSubTypeEmpty;
            default:
                Y_DEBUG_ABORT_S(NTableIndex::InvalidIndexType(indexInfo->Type));
                return TPathElement::EPathSubType::EPathSubTypeEmpty;
        }
    } else if (parentPath.IsCdcStream()) {
        return TPathElement::EPathSubType::EPathSubTypeStreamImpl;
    }

    return TPathElement::EPathSubType::EPathSubTypeEmpty;
}

void TPathDescriber::FillPathDescr(NKikimrSchemeOp::TDirEntry* descr, const TPath& path) {
    FillPathDescr(descr, path.Base(), CalcPathSubType(path));
}

void TPathDescriber::BuildEffectiveACL(NKikimrSchemeOp::TDirEntry* descr, const TPath& path) {
    descr->SetEffectiveACL(path.GetEffectiveACL());
}

void TPathDescriber::FillLastExistedPrefixDescr(const TPath& path) {
    if (path.IsEmpty()) {
        return;
    }
    Y_ABORT_UNLESS(path.IsResolved());
    Y_ABORT_UNLESS(!path.IsDeleted());

    Result->Record.SetLastExistedPrefixPathId(path.Base()->PathId.LocalPathId);
    Result->Record.SetLastExistedPrefixPath(path.PathString());

    Y_VERIFY_S(Self->PathsById.contains(path.Base()->PathId), "Unknown pathId " <<  path.Base()->PathId);
    auto descr = Result->Record.MutableLastExistedPrefixDescription()->MutableSelf();
    FillPathDescr(descr, path);
    BuildEffectiveACL(descr, path);
}

void TPathDescriber::DescribeChildren(const TPath& path) {
    auto pathEl = path.Base();

    if (!Params.GetOptions().GetReturnChildren()) {
        return;
    }

    if (pathEl->IsTable()) {
        return;
    }

    if (pathEl->PreSerializedChildrenListing.empty()) {
        NKikimrScheme::TEvDescribeSchemeResult preSerializedResult;
        auto pathDescription = preSerializedResult.MutablePathDescription();
        pathDescription->MutableChildren()->Reserve(pathEl->GetAliveChildren());
        for (const auto& child : pathEl->GetChildren()) {
            TPathId childId = child.second;
            const auto* childElPtr = Self->PathsById.FindPtr(childId);
            Y_ASSERT(childElPtr);
            TPathElement::TPtr childEl = *childElPtr;
            if (childEl->Dropped() || childEl->IsMigrated()) {
                continue;
            }
            if (pathEl->IsColumnTable() && childEl->IsSystemDirectory()) {
                // .sys directory is not included in the children listing
                continue;
            }
            // Filter out local index children when EnableLocalIndexAsSchemeObject is disabled
            if (pathEl->IsColumnTable() && childEl->IsTableIndex()) {
                const auto* indexInfo = Self->Indexes.FindPtr(childId);
                if (indexInfo && *indexInfo &&
                    TTableIndexInfo::IsLocalIndex((*indexInfo)->Type) &&
                    !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject()) {
                    continue;
                }
            }
            auto entry = pathDescription->AddChildren();

            if (pathEl->IsTableIndex()) {
                // we put version of child here in addition
                auto childPath = path.Child(child.first);
                FillPathDescr(entry, childEl, CalcPathSubType(childPath));
                const auto version = Self->GetPathVersion(childPath);
                entry->MutableVersion()->CopyFrom(version);
            } else if (pathEl->IsCdcStream()) {
                auto childPath = path.Child(child.first);
                FillPathDescr(entry, childEl, CalcPathSubType(childPath));
            } else {
                FillChildDescr(entry, childEl);
            }
        }
        Y_PROTOBUF_SUPPRESS_NODISCARD preSerializedResult.SerializeToString(&pathEl->PreSerializedChildrenListing);
    }
    Result->PreSerializedData += pathEl->PreSerializedChildrenListing;

    if (!pathEl->IsCreateFinished()) {
        pathEl->PreSerializedChildrenListing.clear();
    }
}


void TPathDescriber::DescribeDir(const TPath& path) {
   DescribeChildren(path);
}

static void FillBoundaryKeyPrefix(
    const TTableInfo& tableInfo,
    const TTableShardInfo& p,
    NKikimrMiniKQL::TValue* boundary
) {
    // Zero copy: cells point into p.EndOfRange
    TVector<TCell> cells;
    Y_ABORT_UNLESS(TSerializedCellVec::TryParseCells(p.EndOfRange, cells));
    TString errStr;
    for (ui32 ki = 0; ki < cells.size(); ++ki) {
        auto type = tableInfo.Columns.at(tableInfo.KeyColumnIds[ki]).PType;
        bool ok = NMiniKQL::CellToValue(type, cells[ki], *boundary->AddTuple(), errStr);
        Y_ABORT_UNLESS(ok, "Failed to build key tuple at position %" PRIu32 " error: %s", ki, errStr.data());
    }
}

void FillTableBoundaries(
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TSplitBoundary>* result,
    const TTableInfo& tableInfo
) {
    // Number of split boundaries equals to number of partitions - 1
    result->Reserve(tableInfo.GetPartitions().size() - 1);
    for (ui32 pi = 0; pi < tableInfo.GetPartitions().size() - 1; ++pi) {
        FillBoundaryKeyPrefix(tableInfo, *tableInfo.GetPartitions()[pi], result->Add()->MutableKeyPrefix());
    }
}

// Tiling for a fresh (or recomposed) chunk vector: all dirty. Balanced:
// every piece is ceil(left / remaining pieces), so no piece is a tiny
// remainder tail (e.g. 2001 entries -> [667, 667, 667], not [1000, 1000, 1])
static void TileChunks(TVector<TDescribeChunk>& chunks, ui64 entryCount) {
    chunks.clear();
    ui64 pieces = (entryCount + DescribeChunkEntries - 1) / DescribeChunkEntries;
    for (ui64 left = entryCount; left;) {
        TDescribeChunk chunk;
        chunk.Count = ui32((left + pieces - 1) / pieces);
        chunks.push_back(std::move(chunk));
        left -= chunks.back().Count;
        --pieces;
    }
}

// Replace a dirty chunk that grew past DescribeChunkEntries (split/merge
// events at the same positions add one entry per event) with fresh dirty
// pieces,
// balanced the same way TileChunks is: there are no bytes to preserve (the
// chunk is dirty), so the rebuild loop then rebuilds each piece normally -
// no wire walking needed. Chunk sizes converge back to <= K.
static void DecomposeChunk(TVector<TDescribeChunk>& chunks, size_t idx) {
    TVector<TDescribeChunk> pieces;
    const ui32 total = chunks[idx].Count;
    ui64 pieceCount = (ui64(total) + DescribeChunkEntries - 1) / DescribeChunkEntries;
    ui64 left = total;
    for (ui64 piecesLeft = pieceCount; left;) {
        TDescribeChunk piece;
        piece.Count = ui32((left + piecesLeft - 1) / piecesLeft);
        pieces.push_back(std::move(piece));
        left -= piece.Count;
        --piecesLeft;
    }
    chunks.erase(chunks.begin() + idx);
    chunks.insert(chunks.begin() + idx, pieces.begin(), pieces.end());
}

// The chunk Counts must sum to the section's entry count; any other sum
// means the chunk vector is stale and gets rebuilt from scratch
static ui64 ChunkCountSum(const TVector<TDescribeChunk>& chunks) {
    ui64 total = 0;
    for (const auto& chunk : chunks) {
        total += chunk.Count;
    }
    return total;
}

// The per-section pass of the describe: ensure the chunks tile entryCount
// (stale tiling -> fresh balanced dirty tiling), rebuild every dirty chunk
// (decomposing oversized ones first - the first piece is rebuilt in the same
// pass), return the section's total byte size
template <typename TRebuildChunk>
static ui64 RebuildChunks(
    TVector<TDescribeChunk>& chunks,
    ui64 entryCount,
    TRebuildChunk rebuildChunk
) {
    if (ChunkCountSum(chunks) != entryCount) {
        TileChunks(chunks, entryCount);
    }
    ui64 size = 0;
    ui64 firstPos = 0;
    for (size_t ci = 0; ci < chunks.size(); ++ci) {
        if (chunks[ci].Bytes.empty() && chunks[ci].Count > DescribeChunkEntries) {
            DecomposeChunk(chunks, ci);
        }
        auto& chunk = chunks[ci];
        if (chunk.Bytes.empty()) {
            rebuildChunk(chunk, firstPos);
        }
        size += chunk.Bytes.size();
        firstPos += chunk.Count;
    }
    return size;
}

static void RebuildBoundaryChunk(
    const TTableInfo& tableInfo,
    NKikimrSchemeOp::TTableDescription& wrap,
    TDescribeChunk& chunk,
    ui64 firstPos
) {
    // Re-serialize the chunk's SplitBoundary entries: boundary i is the end
    // of range key of partition i (one-element wrapper serializations
    // appended one after another)
    wrap.Clear();
    chunk.Bytes.clear();
    chunk.Bytes.reserve(chunk.Count * 24);
    const auto* partitions = tableInfo.GetPartitions().data();
    for (ui32 i = 0; i < chunk.Count; ++i) {
        FillBoundaryKeyPrefix(tableInfo, *partitions[firstPos + i], wrap.AddSplitBoundary()->MutableKeyPrefix());
        Y_PROTOBUF_SUPPRESS_NODISCARD wrap.AppendToString(&chunk.Bytes);
        wrap.Clear();
    }
}

static void FillTablePartition(
    const TTableShardInfo& p,
    const THashMap<TShardIdx, TShardInfo>& shardInfos,
    bool includeKeys,
    bool allowMissingTabletId,
    NKikimrSchemeOp::TTablePartition* part
) {
    const TShardInfo& shardInfo = shardInfos.at(p.ShardIdx);
    if (allowMissingTabletId) {
        // In-flux table (create/copy in flight): shards may not have tablet ids
        // yet - the old code served the InvalidTabletId sentinel here, and the
        // describe self-clears its caches, so nothing pins the placeholder
    } else {
        // The validity tokens cannot see tablet-id assignment; a cached element
        // would pin InvalidTabletId forever (ids are assigned in schemeshard__operation_common.cpp)
        Y_ABORT_UNLESS(
            shardInfo.TabletID != InvalidTabletId,
            "Describing a finished table whose datashard has no tablet id"
        );
    }
    const ui64 tabletId = ui64(shardInfo.TabletID);

    part->SetDatashardId(tabletId);
    if (includeKeys) {
        // Currently we only support uniform partitioning where each range is [start, end)
        // +inf as the end of the last range is represented by empty TCell vector
        part->SetIsPoint(false);
        part->SetIsInclusive(false);
        part->SetEndOfRangeKeyPrefix(p.EndOfRange);
    }
}

void FillTablePartitions(
    google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TTablePartition>* result,
    const TTableInfo& tableInfo,
    const THashMap<TShardIdx, TShardInfo>& shardInfos,
    bool includeKeys,
    bool allowMissingTabletId
) {
    result->Reserve(tableInfo.GetPartitions().size());
    for (const auto* p : tableInfo.GetPartitions()) {
        FillTablePartition(*p, shardInfos, includeKeys, allowMissingTabletId, result->Add());
    }
}

static void RebuildPartitionChunk(
    const TTableInfo& tableInfo,
    const THashMap<TShardIdx, TShardInfo>& shardInfos,
    bool includeKeys,
    bool allowMissingTabletId,
    NKikimrSchemeOp::TPathDescription& wrap,
    TDescribeChunk& chunk,
    ui64 firstPos
) {
    // Re-serialize the chunk's TablePartitions entries (one-element wrapper
    // serializations appended one after another)
    wrap.Clear();
    chunk.Bytes.clear();
    chunk.Bytes.reserve(chunk.Count * 40);
    const auto* partitions = tableInfo.GetPartitions().data();
    for (ui32 i = 0; i < chunk.Count; ++i) {
        FillTablePartition(
            *partitions[firstPos + i], shardInfos, includeKeys, allowMissingTabletId, wrap.AddTablePartitions()
        );
        Y_PROTOBUF_SUPPRESS_NODISCARD wrap.AppendToString(&chunk.Bytes);
        wrap.Clear();
    }
}

// Why hand-assembly at all: a describe would otherwise re-fill and
// re-serialize the whole protobuf response every time, and caching the
// serialized response as a whole does not help: split/merge of a single
// shard re-keys the partitioning and invalidates the entire blob — on every
// step of a split campaign, exactly when clients are polling describes.
// So the response is cached per element, grouped into chunks of ~1000
// entries (DescribeChunkEntries): the describe reuses every untouched
// shard and rebuilds only the dirty chunks. Each entry holds one ready
// wire entry — [tag + length + payload], the exact bytes protobuf writes
// for one repeated-field element. The builders above get these bytes from
// protobuf itself: they serialize a wrapper message containing exactly one
// element, and the wrapper's repeated field is literally the element's
// wire entry.
//
// The describe concatenates the cached entries of all requested sections
// into a single PathDescription part of the response, in field-number order
// as a regular serialization would. The result is byte-identical to
// serializing a complete message after one conventional fill — pinned
// byte-for-byte by the wire UT (ut_base/ut_table_describe_parts.cpp).
//
// The only bytes written without protobuf's help are the section headers
// (tag + total-length varints of PathDescription and of Table). Protobuf
// cannot write them for us: its length prefix is always derived from a
// message object it owns, and the one API that accepts raw bytes,
// UnknownFieldSet::AddLengthDelimited, takes the payload by value — one
// copy into the set, another copy out at serialization. For a
// multi-megabyte PathDescription section that doubles the full-payload
// copying and measured 3.5x slower than appending two short varints by
// hand.

// Wrapper field numbers resolved from the schema: a renumber fails loudly
// on first use instead of corrupting the wire. The assembly emits sections in
// ascending field order, so the numbers must stay strictly increasing for
// byte-exactness with a single fill.
struct TDescribeWireNumbers {
    int ResultPathDescription; // TEvDescribeSchemeResult::PathDescription
    int PdTable;               // TPathDescription::Table
    int PdTablePartitions;     // TPathDescription::TablePartitions
    int PdStats;               // TPathDescription::TablePartitionStats
    int PdMetrics;             // TPathDescription::TablePartitionMetrics
};

const TDescribeWireNumbers& DescribeWireNumbers() {
    static const TDescribeWireNumbers numbers = [] {
        const auto* resultPd = NKikimrScheme::TEvDescribeSchemeResult::descriptor()
            ->FindFieldByName("PathDescription");
        const auto* pdTable = NKikimrSchemeOp::TPathDescription::descriptor()
            ->FindFieldByName("Table");
        const auto* pdPartitions = NKikimrSchemeOp::TPathDescription::descriptor()
            ->FindFieldByName("TablePartitions");
        const auto* pdStats = NKikimrSchemeOp::TPathDescription::descriptor()
            ->FindFieldByName("TablePartitionStats");
        const auto* pdMetrics = NKikimrSchemeOp::TPathDescription::descriptor()
            ->FindFieldByName("TablePartitionMetrics");
        Y_ABORT_UNLESS(resultPd, "TEvDescribeSchemeResult.PathDescription is missing in the schema");
        Y_ABORT_UNLESS(pdTable, "TPathDescription.Table is missing in the schema");
        Y_ABORT_UNLESS(pdPartitions, "TPathDescription.TablePartitions is missing in the schema");
        Y_ABORT_UNLESS(pdStats, "TPathDescription.TablePartitionStats is missing in the schema");
        Y_ABORT_UNLESS(pdMetrics, "TPathDescription.TablePartitionMetrics is missing in the schema");
        TDescribeWireNumbers numbers{
            resultPd->number(), pdTable->number(), pdPartitions->number(),
            pdStats->number(), pdMetrics->number()};
        Y_ABORT_UNLESS(
            numbers.PdTable < numbers.PdTablePartitions
            && numbers.PdTablePartitions < numbers.PdStats
            && numbers.PdStats < numbers.PdMetrics,
            "TPathDescription section numbers are no longer ascending;"
            " the assembly order in BuildTableDescribe must be updated");
        // Protobuf serializes known fields in declaration order, so the numeric
        // ascending order above is only sufficient if the declaration order
        // matches - assert that too
        auto declIndex = [pd = NKikimrSchemeOp::TPathDescription::descriptor()](const void* field) {
            for (int i = 0; i < pd->field_count(); ++i) {
                if (pd->field(i) == field) {
                    return i;
                }
            }
            return -1;
        };
        Y_ABORT_UNLESS(
            declIndex(pdTable) < declIndex(pdPartitions)
            && declIndex(pdPartitions) < declIndex(pdStats)
            && declIndex(pdStats) < declIndex(pdMetrics),
            "TPathDescription sections are no longer declared in ascending"
            " field-number order; the assembly order in BuildTableDescribe"
            " must be updated");
        return numbers;
    }();
    return numbers;
}

static size_t VarintLen(ui64 value) {
    size_t len = 1;
    while (value >= 0x80) {
        ++len;
        value >>= 7;
    }
    return len;
}

// Length-delimited section header: tag + size varints, byte-identical to a
// known-field serialization.
static void AppendSectionHeader(TString& out, int fieldNumber, size_t length) {
    char header[20];
    size_t i = 0;
    ui64 v = (ui64(ui32(fieldNumber)) << 3) | 2;
    while (v >= 0x80) {
        header[i++] = char(0x80 | (v & 0x7F));
        v >>= 7;
    }
    header[i++] = char(v);
    v = length;
    while (v >= 0x80) {
        header[i++] = char(0x80 | (v & 0x7F));
        v >>= 7;
    }
    header[i++] = char(v);
    out.append(header, i);
}

static size_t SectionHeaderLen(int fieldNumber, size_t length) {
    return VarintLen((ui64(ui32(fieldNumber)) << 3) | 2) + VarintLen(length);
}

size_t BuildTableDescribe(
    TEvSchemeShard::TEvDescribeSchemeResultBuilder& result,
    TTableInfo& tableInfo,
    const THashMap<TShardIdx, TShardInfo>& shardInfos,
    const TTableDescribeOptions& opts
) {
    const size_t partitionsCount = tableInfo.GetPartitions().size();
    size_t zeroFilledStatsElements = 0;

    // Pass 1: build missing entries lazily, sum section sizes; a wrong cache
    // size means stale — drop and rebuild.
    size_t tableBlockSize = 0; // framed SplitBoundary entries
    size_t partitionsSize = 0; // framed TablePartitions entries
    size_t statsSize = 0;       // framed TablePartitionStats entries
    size_t metricsSize = 0;     // framed TablePartitionMetrics entries

    if (opts.ReturnBoundaries && partitionsCount >= 2) {
        // split keys without shard tablet-ids, one entry per position
        NKikimrSchemeOp::TTableDescription boundaryWrap;
        tableBlockSize = RebuildChunks(
            tableInfo.PreserializedTableSplitBoundariesChunks,
            partitionsCount - 1,
            [&](TDescribeChunk& chunk, ui64 firstPos) {
                RebuildBoundaryChunk(tableInfo, boundaryWrap, chunk, firstPos);
            }
        );
    }

    if (opts.ReturnPartitioning && partitionsCount) {
        // shard tablet-ids with/without range keys
        auto& chunks = opts.ReturnRangeKey
            ? tableInfo.PreserializedTablePartitionsChunks
            : tableInfo.PreserializedTablePartitionsNoKeysChunks;
        NKikimrSchemeOp::TPathDescription partitionWrap;
        partitionsSize = RebuildChunks(
            chunks,
            partitionsCount,
            [&](TDescribeChunk& chunk, ui64 firstPos) {
                RebuildPartitionChunk(
                    tableInfo, shardInfos, opts.ReturnRangeKey,
                    !opts.CreateFinished, partitionWrap, chunk, firstPos
                );
            }
        );
    }

    if (opts.ReturnPartitionStats && partitionsCount) {
        auto& elems = tableInfo.PreserializedTablePartitionStatsElems;
        if (elems.size() != partitionsCount) {
            elems.clear();
            elems.resize(partitionsCount);
        }
        // Clear() retains one cleared element, so bulk rebuilds do not allocate per element
        NKikimrSchemeOp::TPathDescription wrap;
        for (size_t i = 0; i < partitionsCount; ++i) {
            TShardStatsElems& e = elems[i];
            if (e.Stats.empty() || e.Metrics.empty()) {
                // No stats entry - should not happen: every partitioning
                // change seeds entries. Either half missing rebuilds both,
                // so a slot can never stay half-built.
                const auto* stats = tableInfo.GetStats().PartitionStats.FindPtr(tableInfo.GetPartitions()[i]->ShardIdx);
                if (!stats) {
                    ++zeroFilledStatsElements;
                }
                // lvalue fallback: a ternary with a prvalue arm would copy *stats
                static const TPartitionStats emptyStats;
                const TPartitionStats& s = stats ? *stats : emptyStats;
                e.Stats.clear();
                e.Metrics.clear();
                TString statsEntry, metricsEntry;
                FillTableStats(wrap.AddTablePartitionStats(), s);
                Y_PROTOBUF_SUPPRESS_NODISCARD wrap.SerializeToString(&statsEntry);
                wrap.Clear();
                FillTableMetrics(wrap.AddTablePartitionMetrics(), s);
                Y_PROTOBUF_SUPPRESS_NODISCARD wrap.SerializeToString(&metricsEntry);
                wrap.Clear();
                e.Stats = std::move(statsEntry);
                e.Metrics = std::move(metricsEntry);
            }
            statsSize += e.Stats.size();
            metricsSize += e.Metrics.size();
        }
    }

    // Pass 2: single exact-size buffer; sections in field-number order
    // (ascending order asserted by DescribeWireNumbers), byte-exact with one fill.
    const bool hasTableBlock = tableBlockSize > 0;
    const size_t contentSize = tableBlockSize + partitionsSize + statsSize + metricsSize;
    if (contentSize) {
        const auto& numbers = DescribeWireNumbers();
        const size_t tableHeaderLen = hasTableBlock ? SectionHeaderLen(numbers.PdTable, tableBlockSize) : 0;
        const size_t pdContentSize = tableHeaderLen + contentSize;
        result.PreSerializedData.reserve(
            result.PreSerializedData.size()
            + SectionHeaderLen(numbers.ResultPathDescription, pdContentSize)
            + pdContentSize
        );
        AppendSectionHeader(result.PreSerializedData, numbers.ResultPathDescription, pdContentSize);
        if (hasTableBlock) {
            AppendSectionHeader(result.PreSerializedData, numbers.PdTable, tableBlockSize);
            // chunks are bulk-append units: one memcpy per ~1000 entries
            for (const auto& chunk : tableInfo.PreserializedTableSplitBoundariesChunks) {
                result.PreSerializedData += chunk.Bytes;
            }
        }
        if (partitionsSize) {
            auto& chunks = opts.ReturnRangeKey
                ? tableInfo.PreserializedTablePartitionsChunks
                : tableInfo.PreserializedTablePartitionsNoKeysChunks;
            for (const auto& chunk : chunks) {
                result.PreSerializedData += chunk.Bytes;
            }
        }
        if (statsSize || metricsSize) {
            auto& elems = tableInfo.PreserializedTablePartitionStatsElems;
            for (size_t i = 0; i < partitionsCount; ++i) {
                result.PreSerializedData += elems[i].Stats;
            }
            for (size_t i = 0; i < partitionsCount; ++i) {
                result.PreSerializedData += elems[i].Metrics;
            }
        }
    }

    FillAggregatedStats(*result.Record.MutablePathDescription(), tableInfo.GetStats());

    // KIKIMR-4337: table info is in flux until table is finally created
    if (!opts.CreateFinished) {
        tableInfo.PreserializedTablePartitionsChunks.clear();
        tableInfo.PreserializedTablePartitionsNoKeysChunks.clear();
        tableInfo.PreserializedTableSplitBoundariesChunks.clear();
        tableInfo.PreserializedTablePartitionStatsElems.clear();
    }

    return zeroFilledStatsElements;
}

void TPathDescriber::DescribeTable(const TActorContext& ctx, TPathId pathId, TPathElement::TPtr pathEl) {
    const NScheme::TTypeRegistry* typeRegistry = AppData(ctx)->TypeRegistry;
    const auto* tableInfoPtr = Self->Tables.FindPtr(pathId);
    Y_ASSERT(tableInfoPtr);
    auto& tableInfo = *tableInfoPtr->Get();
    auto pathDescription = Result->Record.MutablePathDescription();
    auto entry = pathDescription->MutableTable();

    bool returnConfig = Params.GetReturnPartitionConfig();
    bool returnPartitioning = Params.GetReturnPartitioningInfo();
    bool returnPartitionStats = Params.GetOptions().GetReturnPartitionStats();
    bool returnBackupInfo = Params.GetBackupInfo();
    bool returnBoundaries = false;
    bool returnRangeKey = true;
    bool returnSetVal = Params.GetOptions().GetReturnSetVal();
    bool returnIndexTableBoundaries = Params.GetOptions().GetReturnIndexTableBoundaries();
    if (Params.HasOptions()) {
        returnConfig = Params.GetOptions().GetReturnPartitionConfig();
        returnPartitioning = Params.GetOptions().GetReturnPartitioningInfo();
        returnBackupInfo = Params.GetOptions().GetBackupInfo();
        returnBoundaries = Params.GetOptions().GetReturnBoundaries();
        returnRangeKey = Params.GetOptions().GetReturnRangeKey();
    }

    Self->DescribeTable(tableInfo, typeRegistry, returnConfig, entry);
    entry->SetName(pathEl->Name);
    entry->SetPartitionCount(tableInfo.GetPartitions().size());

    TTableDescribeOptions describeOpts{
        .CreateFinished = pathEl->IsCreateFinished(),
        .ReturnBoundaries = returnBoundaries,
        .ReturnPartitioning = returnPartitioning,
        .ReturnPartitionStats = returnPartitionStats,
        .ReturnRangeKey = returnRangeKey,
    };
    const size_t zeroFilledStatsElements = BuildTableDescribe(*Result, tableInfo, Self->ShardInfos, describeOpts);
    if (zeroFilledStatsElements) {
        Self->TabletCounters->Cumulative()[COUNTER_DESCRIBE_TABLE_ZERO_FILLED_STATS_ELEMENTS]
            .Increment(zeroFilledStatsElements);
    }

    if (returnBackupInfo) {
        /* Find active backup */
        for (const auto& pair: Self->TxInFlight) {
            const auto& txId = pair.first.GetTxId();
            const auto& txState = pair.second;
            if (txState.TargetPathId != pathId)
                continue;
            if (txState.TxType != TTxState::TxBackup)
                continue;

            ui32 notCompleteYet = txState.ShardsInProgress.size();
            ui32 total = txState.Shards.size();

            auto progress = pathDescription->MutableBackupProgress();
            progress->SetNotCompleteYet(notCompleteYet);
            progress->SetTotal(total);
            progress->SetErrorCount(CountIf(txState.ShardStatuses, [](const auto& kv) {
                return !kv.second.Success;
            }));
            progress->SetStartTime(txState.StartTime.Seconds());
            progress->MutableYTSettings()->CopyFrom(
                tableInfo.BackupSettings.GetYTSettings());
            progress->SetDataTotalSize(txState.DataTotalSize);
            progress->SetTxId(ui64(txId));

            YDB_LOG_TRACE_CTX(ctx, "Add backup process info");
            break;
        }

        /* Get information about last completed backup */
        for (const auto& iter: tableInfo.BackupHistory) {
            YDB_LOG_TRACE_CTX(ctx, "Add last backup info item to history");
            auto protoResult = pathDescription->AddLastBackupResult();
            const auto& txId = iter.first;
            const auto& tInfoResult = iter.second;
            protoResult->SetErrorCount(
                tInfoResult.TotalShardCount - tInfoResult.SuccessShardCount);
            protoResult->SetCompleteTimeStamp(
                tInfoResult.CompletionDateTime);
            protoResult->SetStartTimeStamp(tInfoResult.StartDateTime);
            protoResult->SetDataTotalSize(
                tInfoResult.DataTotalSize);
            protoResult->SetTxId(ui64(txId));

            for (const auto& [shardId, status]: tInfoResult.ShardStatuses) {
                if (status.Success) {
                    continue;
                }

                auto shardError = protoResult->AddErrors();
                shardError->SetShardId(ui64(shardId.GetLocalId()));
                shardError->SetExplain(status.Error);
            }
        }
    }

    for (const auto& child : pathEl->GetChildren()) {
        const auto& childName = child.first;
        const auto& childPathId = child.second;

        Y_ABORT_UNLESS(Self->PathsById.contains(childPathId));
        auto childPath = Self->PathsById.at(childPathId);

        if (childPath->Dropped()) {
            continue;
        }

        if (!childPath->IsCreateFinished()) {
            continue;
        }

        switch (childPath->PathType) {
        case NKikimrSchemeOp::EPathTypeTableIndex:
            Self->DescribeTableIndex(
                childPathId, childName, returnConfig, returnIndexTableBoundaries, *entry->AddTableIndexes()
            );
            break;
        case NKikimrSchemeOp::EPathTypeCdcStream:
            Self->DescribeCdcStream(childPathId, childName, *entry->AddCdcStreams());
            break;
        case NKikimrSchemeOp::EPathTypeSequence:
            Self->DescribeSequence(childPathId, childName, *entry->AddSequences(), returnSetVal);
            break;
        case NKikimrSchemeOp::EPathTypeTable:
            // TODO: move BackupImplTable under special scheme element
            break;
        default:
            Y_FAIL_S("Unexpected table's child"
                << ": tableId# " << pathId
                << ", childId# " << childPathId
                << ", childName# " << childName
                << ", childType# " << static_cast<ui32>(childPath->PathType));
        }
    }

    for (const auto& col : tableInfo.Columns) {
        const auto& cinfo = col.second;
        if (cinfo.IsDropped())
            continue;

        switch (cinfo.DefaultKind) {
            case ETableColumnDefaultKind::None:
                break;
            case ETableColumnDefaultKind::FromSequence:
                if (cinfo.DefaultValue.StartsWith('/')) {
                    NSchemeShard::TPath sequencePath = NSchemeShard::TPath::Resolve(cinfo.DefaultValue, Self);
                    NSchemeShard::TPath::TChecker checks = sequencePath.Check();
                    checks
                        .IsResolved()
                        .NotDeleted();
                    if (checks) {
                        Self->DescribeSequence(sequencePath->PathId, cinfo.DefaultValue, *entry->AddSequences(), returnSetVal);
                    }
                }
                break;
            case ETableColumnDefaultKind::FromLiteral:
                break;
            case ETableColumnDefaultKind::FromExpression:
                break;
        }
    }
}

void TPathDescriber::DescribeOlapStore(TPathId pathId, TPathElement::TPtr pathEl) {
    const auto* storeInfoPtr = Self->OlapStores.FindPtr(pathId);
    Y_ASSERT(storeInfoPtr);
    const TOlapStoreInfo::TPtr storeInfo = *Self->OlapStores.FindPtr(pathId);

    Y_ABORT_UNLESS(storeInfo, "OlapStore not found");
    Y_UNUSED(pathEl);

    auto description = Result->Record.MutablePathDescription()->MutableColumnStoreDescription();
    description->CopyFrom(storeInfo->GetDescription());

    description->ClearColumnShards();
    description->MutableColumnShards()->Reserve(storeInfo->ColumnShards.size());
    for (auto& shard : storeInfo->ColumnShards) {
        auto shardInfo = Self->ShardInfos.FindPtr(shard);
        Y_ABORT_UNLESS(shardInfo, "ColumnShard not found");
        description->AddColumnShards(shardInfo->TabletID.GetValue());
    }

    FillAggregatedStats(*Result->Record.MutablePathDescription(), storeInfo->GetStats());
}

void TPathDescriber::DescribeColumnTable(TPathId pathId, TPathElement::TPtr pathEl) {
    const auto tableInfo = Self->ColumnTables.GetVerified(pathId);
    Y_UNUSED(pathEl);

    auto* pathDescription = Result->Record.MutablePathDescription();
    auto description = pathDescription->MutableColumnTableDescription();
    description->CopyFrom(tableInfo->Description);
    description->MutableSharding()->CopyFrom(tableInfo->Description.GetSharding());

    if (tableInfo->IsStandalone()) {
        FillAggregatedStats(*pathDescription, tableInfo->GetStats());
    } else {
        const auto* storeInfoPtr = Self->OlapStores.FindPtr(tableInfo->GetOlapStorePathIdVerified());
        Y_ASSERT(storeInfoPtr);
        const TOlapStoreInfo::TPtr storeInfo = *storeInfoPtr;
        Y_ABORT_UNLESS(storeInfo, "OlapStore not found");

        auto& preset = storeInfo->SchemaPresets.at(description->GetSchemaPresetId());
        auto& presetProto = storeInfo->GetDescription().GetSchemaPresets(preset.GetProtoIndex());
        *description->MutableSchema() = presetProto.GetSchema();
        if (description->HasSchemaPresetVersionAdj()) {
            description->MutableSchema()->SetVersion(description->GetSchema().GetVersion() + description->GetSchemaPresetVersionAdj());
        }
        if (tableInfo->GetStats().TableStats.contains(pathId)) {
            FillTableStatsAndMetrics(*pathDescription, tableInfo->GetStats().TableStats.at(pathId).Aggregated);
        } else {
            FillTableStatsAndMetrics(*pathDescription, TPartitionStats());
        }
    }

    description->SetIsRestore(tableInfo->IsRestore);

    DescribeChildren(TPath::Init(pathId, Self));
}

void TPathDescriber::DescribeSoleTopicReplication(TPathId topicId) {
    TPathId soleReplication;
    for (const auto& [id, info] : Self->Replications) {
        // CREATE stores the immutable target mappings in AlterData until it commits.
        const auto& description = info->AlterData ? info->AlterData->Description : info->Description;
        for (const auto& target : description.GetConfig().GetSpecific().GetTargets()) {
            const auto dst = TPath::Resolve(target.GetDstPath(), Self);
            if (dst.IsResolved() && dst.Base()->PathId == topicId) {
                if (soleReplication) {
                    return;
                }
                soleReplication = id;
            }
        }
    }

    if (soleReplication) {
        soleReplication.ToProto(Result->Record.MutablePathDescription()->MutableSoleTopicReplication());
    }
}

void TPathDescriber::DescribePersQueueGroup(TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->Topics.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "PersQueueGroup is not found");
    TTopicInfo::TPtr pqGroupInfo = *it;

    if (pqGroupInfo->PreSerializedPathDescription.empty()) {
        NKikimrScheme::TEvDescribeSchemeResult preSerializedResult;
        auto entry = preSerializedResult.MutablePathDescription()->MutablePersQueueGroup();
        entry->SetName(pathEl->Name);
        entry->SetPathId(pathId.LocalPathId);
        entry->SetNextPartitionId(pqGroupInfo->NextPartitionId);
        entry->SetTotalGroupCount(pqGroupInfo->TotalGroupCount);
        entry->SetPartitionPerTablet(pqGroupInfo->MaxPartsPerTablet);
        entry->SetAlterVersion(pqGroupInfo->AlterVersion);
        Y_PROTOBUF_SUPPRESS_NODISCARD entry->MutablePQTabletConfig()->ParseFromString(pqGroupInfo->TabletConfig);

        if (pqGroupInfo->HasBalancer()) {
            entry->SetBalancerTabletID(ui64(pqGroupInfo->BalancerTabletID));
        }

        Y_PROTOBUF_SUPPRESS_NODISCARD preSerializedResult.SerializeToString(&pqGroupInfo->PreSerializedPathDescription);
    }

    Y_DEBUG_ABORT_UNLESS(!pqGroupInfo->PreSerializedPathDescription.empty());
    Result->PreSerializedData += pqGroupInfo->PreSerializedPathDescription;

    bool returnPartitioning = Params.GetReturnPartitioningInfo();
    if (returnPartitioning) {
        if (pqGroupInfo->PreSerializedPartitionsDescription.empty()) {
            NKikimrScheme::TEvDescribeSchemeResult preSerializedResult;
            auto entry = preSerializedResult.MutablePathDescription()->MutablePersQueueGroup();

            struct TPartitionDesc {
                TTabletId TabletId;
                const TTopicTabletInfo::TTopicPartitionInfo* Info = nullptr;
            };

            // Not indexed by PqId: ids may have gaps, so a vector of size NextPartitionId
            // would be sparse. Reserve for the partitions we actually store and sort later.
            TVector<TPartitionDesc> descriptions;
            descriptions.reserve(pqGroupInfo->Partitions.size());

            for (const auto& [shardIdx, pqShard] : pqGroupInfo->Shards) {
                auto it = Self->ShardInfos.find(shardIdx);
                Y_VERIFY_S(it != Self->ShardInfos.end(), "No shard with shardIdx: " << shardIdx);

                for (const auto& partition : pqShard->Partitions) {
                    // Describe the partition set as of the committed topic AlterVersion.
                    //
                    // ReassignIds bumps parent AlterVersion (and sets Inactive) before FinishAlter
                    // bumps topic AlterVersion. Filtering only by partition.AlterVersion would hide
                    // those parents together with new children and leave no open-ended Active range
                    // for TBoundaryChooser / writers.
                    //
                    // CreateVersion is the topic version when the partition was added:
                    // - created in the in-flight alter: CreateVersion > committed → hidden
                    // - existed before: CreateVersion <= committed → visible; if AlterVersion was
                    //   bumped by the in-flight alter, still report Active until FinishAlter
                    // - topic create quirk: CreateVersion may be 1 while AlterVersion is still 0 →
                    //   visible via AlterVersion <= committed
                    if (partition->CreateVersion <= pqGroupInfo->AlterVersion
                            || partition->AlterVersion <= pqGroupInfo->AlterVersion) {
                        descriptions.push_back({it->second.TabletID, partition.Get()});
                    }
                }
            }

            Sort(descriptions, [](const TPartitionDesc& lhs, const TPartitionDesc& rhs) {
                return lhs.Info->PqId < rhs.Info->PqId;
            });

            for (const auto& desc : descriptions) {
                if (desc.Info == nullptr || desc.Info->Status == NKikimrPQ::ETopicPartitionStatus::Deleted) {
                    continue;
                }
                const auto pqId = desc.Info->PqId;
                auto& partition = *entry->AddPartitions();

                Y_VERIFY_S(desc.TabletId, "Unassigned tabletId for partition: " << pqId);

                partition.SetPartitionId(pqId);
                partition.SetTabletId(ui64(desc.TabletId));
                if (desc.Info->KeyRange) {
                    desc.Info->KeyRange->SerializeToProto(*partition.MutableKeyRange());
                }

                // Parents deactivated in the in-flight alter still look Active at committed version.
                partition.SetStatus(desc.Info->AlterVersion > pqGroupInfo->AlterVersion
                    ? NKikimrPQ::ETopicPartitionStatus::Active
                    : desc.Info->Status);
                for (const auto parent : desc.Info->ParentPartitionIds) {
                    partition.AddParentPartitionIds(parent);
                }
                // Do not expose child links created by the in-flight alter while we still
                // present the parent as committed-Active.
                if (desc.Info->AlterVersion <= pqGroupInfo->AlterVersion) {
                    for (const auto child : desc.Info->ChildPartitionIds) {
                        partition.AddChildPartitionIds(child);
                    }
                }
                if (desc.Info->CreationTimestamp) {
                    partition.SetCreationTimestampSeconds(desc.Info->CreationTimestamp.Seconds());
                }
            }

            Y_PROTOBUF_SUPPRESS_NODISCARD preSerializedResult.SerializeToString(&pqGroupInfo->PreSerializedPartitionsDescription);
        }

        Y_DEBUG_ABORT_UNLESS(!pqGroupInfo->PreSerializedPartitionsDescription.empty());
        Result->PreSerializedData += pqGroupInfo->PreSerializedPartitionsDescription;
    }

    if (Self->FillAllocatePQ && pqGroupInfo->TotalGroupCount == pqGroupInfo->TotalPartitionCount) {
        auto allocate = Result->Record.MutablePathDescription()->MutablePersQueueGroup()->MutableAllocate();

        allocate->SetName(pathEl->Name);
        allocate->SetTotalGroupCount(pqGroupInfo->TotalGroupCount);
        allocate->SetNextPartitionId(pqGroupInfo->NextPartitionId);
        allocate->SetPartitionPerTablet(pqGroupInfo->MaxPartsPerTablet);
        Y_PROTOBUF_SUPPRESS_NODISCARD allocate->MutablePQTabletConfig()->ParseFromString(pqGroupInfo->TabletConfig);
        allocate->SetBalancerTabletID(ui64(pqGroupInfo->BalancerTabletID));
        allocate->SetBalancerOwnerId(pqGroupInfo->BalancerShardIdx.GetOwnerId());
        allocate->SetBalancerShardId(ui64(pqGroupInfo->BalancerShardIdx.GetLocalId()));

        for (const auto& [shardIdx, pqShard] : pqGroupInfo->Shards) {
            const auto& shardInfo = Self->ShardInfos.at(shardIdx);
            for (const auto& pq : pqShard->Partitions) {
                if (pq->Status == NKikimrPQ::ETopicPartitionStatus::Deleted) {
                    continue;
                }
                if (pq->CreateVersion <= pqGroupInfo->AlterVersion
                        || pq->AlterVersion <= pqGroupInfo->AlterVersion) {
                    auto partition = allocate->MutablePartitions()->Add();
                    partition->SetPartitionId(pq->PqId);
                    partition->SetGroupId(pq->GroupId);
                    partition->SetTabletId(ui64(shardInfo.TabletID));
                    partition->SetOwnerId(shardIdx.GetOwnerId());
                    partition->SetShardId(ui64(shardIdx.GetLocalId()));
                    partition->SetStatus(pq->AlterVersion > pqGroupInfo->AlterVersion
                        ? NKikimrPQ::ETopicPartitionStatus::Active
                        : pq->Status);
                    for (const auto parent : pq->ParentPartitionIds) {
                        partition->AddParentPartitionIds(parent);
                    }
                    if (pq->KeyRange) {
                        pq->KeyRange->SerializeToProto(*partition->MutableKeyRange());
                    }
                    if (pq->CreationTimestamp) {
                        partition->SetCreationTimestampSeconds(pq->CreationTimestamp.Seconds());
                    }
                }
            }
        }
        allocate->SetAlterVersion(pqGroupInfo->AlterVersion);
    }

    Y_DEBUG_ABORT_UNLESS(!Result->PreSerializedData.empty());
    if (!pathEl->IsCreateFinished()) {
        // Don't cache until create finishes (KIKIMR-4337)
        pqGroupInfo->PreSerializedPathDescription.clear();
        pqGroupInfo->PreSerializedPartitionsDescription.clear();
    }
}

void TPathDescriber::DescribeRtmrVolume(TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->RtmrVolumes.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "RtmrVolume is not found");
    TRtmrVolumeInfo::TPtr rtmrVolumeInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableRtmrVolumeDescription();
    entry->SetName(pathEl->Name);
    entry->SetPathId(pathId.LocalPathId);
    entry->SetPartitionsCount(rtmrVolumeInfo->Partitions.size());

    for (const auto& partition: rtmrVolumeInfo->Partitions) {
        auto part = entry->AddPartitions();
        part->SetPartitionId((const char*)partition.second->Id.dw, sizeof(TGUID));
        part->SetBusKey(partition.second->BusKey);
        part->SetTabletId(ui64(partition.second->TabletId));
    }

    Sort(entry->MutablePartitions()->begin(),
         entry->MutablePartitions()->end(),
         [](const auto& part1, const auto& part2){
             return part1.GetBusKey() < part2.GetBusKey();
         });
}

void TPathDescriber::DescribeTableIndex(const TPath& path) {
    bool returnConfig = Params.GetReturnPartitionConfig();
    bool returnBoundaries = Params.HasOptions() && Params.GetOptions().GetReturnBoundaries();

    Self->DescribeTableIndex(path.Base()->PathId, path.Base()->Name, returnConfig, returnBoundaries,
        *Result->Record.MutablePathDescription()->MutableTableIndex()
    );
    DescribeChildren(path);
}

void TPathDescriber::DescribeCdcStream(const TPath& path) {
    Self->DescribeCdcStream(path.Base()->PathId, path.Base()->Name,
        *Result->Record.MutablePathDescription()->MutableCdcStreamDescription());
    DescribeChildren(path);
}

void TPathDescriber::DescribeSolomonVolume(TPathId pathId, TPathElement::TPtr pathEl, bool returnChannelsBinding) {
    auto it = Self->SolomonVolumes.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "SolomonVolume is not found");
    TSolomonVolumeInfo::TPtr solomonVolumeInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableSolomonDescription();
    entry->SetName(pathEl->Name);
    entry->SetPathId(pathId.LocalPathId);
    entry->SetPartitionCount(solomonVolumeInfo->Partitions.size());

    entry->MutablePartitions()->Reserve(entry->GetPartitionCount());
    for (ui32 idx = 0; idx < entry->GetPartitionCount(); ++idx) {
        entry->AddPartitions();
    }

    for (const auto& partition: solomonVolumeInfo->Partitions) {
        auto shardId = partition.first;
        auto shardInfo = Self->ShardInfos.FindPtr(shardId);
        Y_ABORT_UNLESS(shardInfo);

        auto part = entry->MutablePartitions()->Mutable(partition.second->PartitionId);
        part->SetPartitionId(partition.second->PartitionId);
        part->SetShardIdx(ui64(shardId.GetLocalId()));
        auto tabletId = partition.second->TabletId;
        if (tabletId != InvalidTabletId) {
            part->SetTabletId(ui64(partition.second->TabletId));
        }

        if (returnChannelsBinding) {
            for (const auto& channel : shardInfo->BindedChannels) {
                part->AddBoundChannels()->CopyFrom(channel);
            }
        }
    }

    if (solomonVolumeInfo->Partitions.size() > 0) {
        auto shardId = solomonVolumeInfo->Partitions.begin()->first;
        auto shardInfo = Self->ShardInfos.FindPtr(shardId);
        Y_ABORT_UNLESS(shardInfo);
        for (const auto& channel : shardInfo->BindedChannels) {
            entry->AddBoundChannels()->CopyFrom(channel);
        }
    }

    Sort(entry->MutablePartitions()->begin(),
         entry->MutablePartitions()->end(),
         [] (auto& part1, auto& part2) {
             return part1.GetPartitionId() < part2.GetPartitionId();
         });
}

void TPathDescriber::DescribeUserAttributes(TPathElement::TPtr pathEl) {
    if (!pathEl->UserAttrs->Size() && !pathEl->HasRuntimeAttrs()) {
        return;
    }

    auto* userAttrs = Result->Record.MutablePathDescription()->MutableUserAttributes();
    for (const auto& item: pathEl->UserAttrs->Attrs) {
        auto* attr = userAttrs->Add();
        attr->SetKey(item.first);
        attr->SetValue(item.second);
    }
    pathEl->SerializeRuntimeAttrs(userAttrs);
}

void TPathDescriber::DescribePathVersion(const TPath& path) {
    const auto& version = Self->GetPathVersion(path);
    Result->Record.MutablePathDescription()->MutableSelf()->SetPathVersion(version.GetGeneralVersion());
    Result->Record.MutablePathDescription()->MutableSelf()->MutableVersion()->CopyFrom(version);
}

void TPathDescriber::DescribeDomain(TPathElement::TPtr pathEl) {
    TPathId domainId = Self->ResolvePathIdForDomain(pathEl);

    TPathElement::TPtr domainEl = Self->PathsById.at(domainId);
    Y_ABORT_UNLESS(domainEl);

    DescribeDomainRoot(domainEl);
}

void TPathDescriber::DescribeRevertedMigrations(TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsDomainRoot());

    if (!Self->RevertedMigrations.contains(pathEl->PathId)) {
        return;
    }

    auto list = Result->Record.MutablePathDescription()->MutableAbandonedTenantsSchemeShards();
    for (const TTabletId& abandonedSchemeShardId: Self->RevertedMigrations.at(pathEl->PathId)) {
        list->Add(ui64(abandonedSchemeShardId));
    }
}

void TPathDescriber::DescribeDomainRoot(TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsDomainRoot());
    auto it = Self->SubDomains.FindPtr(pathEl->PathId);
    Y_ABORT_UNLESS(it, "SubDomain not found");
    auto subDomainInfo = *it;

    NKikimrSubDomains::TDomainDescription * entry = Result->Record.MutablePathDescription()->MutableDomainDescription();

    entry->SetSchemeShardId_Depricated(Self->ParentDomainId.OwnerId);
    entry->SetPathId_Depricated(Self->ParentDomainId.LocalPathId);

    auto domainKey = Self->GetDomainKey(pathEl->PathId);
    NKikimrSubDomains::TDomainKey *key = entry->MutableDomainKey();
    key->SetSchemeShard(domainKey.OwnerId);
    key->SetPathId(domainKey.LocalPathId);

    entry->MutableProcessingParams()->CopyFrom(subDomainInfo->GetProcessingParams());

    entry->SetPathsInside(subDomainInfo->GetPathsInside());
    entry->SetPathsLimit(subDomainInfo->GetSchemeLimits().MaxPaths);
    entry->SetShardsInside(subDomainInfo->GetShardsInside());
    entry->SetShardsLimit(subDomainInfo->GetSchemeLimits().MaxShards);
    entry->SetPQPartitionsInside(subDomainInfo->GetPQPartitionsInside());
    entry->SetPQPartitionsLimit(subDomainInfo->GetSchemeLimits().MaxPQPartitions);
    entry->SetPQGroupsInside(subDomainInfo->GetPQGroupsInside());
    *entry->MutableSchemeLimits() = subDomainInfo->GetSchemeLimits().AsProto();

    NKikimrSubDomains::TDomainKey *resourcesKey = entry->MutableResourcesDomainKey();
    resourcesKey->SetSchemeShard(subDomainInfo->GetResourcesDomainId().OwnerId);
    resourcesKey->SetPathId(subDomainInfo->GetResourcesDomainId().LocalPathId);

    NKikimrSubDomains::TDiskSpaceUsage *diskSpaceUsage = entry->MutableDiskSpaceUsage();
    diskSpaceUsage->MutableTables()->SetTotalSize(subDomainInfo->GetDiskSpaceUsage().Tables.TotalSize);
    diskSpaceUsage->MutableTables()->SetDataSize(subDomainInfo->GetDiskSpaceUsage().Tables.DataSize);
    diskSpaceUsage->MutableTables()->SetIndexSize(subDomainInfo->GetDiskSpaceUsage().Tables.IndexSize);
    diskSpaceUsage->MutableTopics()->SetReserveSize(subDomainInfo->GetPQReservedStorage());
    diskSpaceUsage->MutableTopics()->SetAccountSize(subDomainInfo->GetPQAccountStorage());
    diskSpaceUsage->MutableTopics()->SetDataSize(subDomainInfo->GetDiskSpaceUsage().Topics.DataSize);
    diskSpaceUsage->MutableTopics()->SetUsedReserveSize(subDomainInfo->GetDiskSpaceUsage().Topics.UsedReserveSize);
    auto* storagePoolsUsage = diskSpaceUsage->MutableStoragePoolsUsage();
    for (const auto& [poolKind, usage] : subDomainInfo->GetDiskSpaceUsage().StoragePoolsUsage) {
        auto* storagePoolUsage = storagePoolsUsage->Add();
        storagePoolUsage->SetPoolKind(poolKind);
        storagePoolUsage->SetDataSize(usage.DataSize);
        storagePoolUsage->SetIndexSize(usage.IndexSize);
        storagePoolUsage->SetTotalSize(usage.DataSize + usage.IndexSize);
    }

    if (subDomainInfo->GetDeclaredSchemeQuotas()) {
        entry->MutableDeclaredSchemeQuotas()->CopyFrom(*subDomainInfo->GetDeclaredSchemeQuotas());
    }

    if (const auto& databaseQuotas = subDomainInfo->GetDatabaseQuotas()) {
        entry->MutableDatabaseQuotas()->CopyFrom(*databaseQuotas);
    }

    const bool exhausted = subDomainInfo->GetStorageSpaceExhausted();
    const bool separate = subDomainInfo->GetSeparateStorageSpaceErrors();
    // Enable separate reporting on the controller only after DataShard, ColumnShard,
    // Topics and the gRPC proxy all enforce StorageSpaceExhausted independently.
    if (subDomainInfo->GetDiskQuotaExceeded() || (exhausted && !separate)) {
        entry->MutableDomainState()->SetDiskQuotaExceeded(true);
    }

    if (exhausted) {
        entry->MutableDomainState()->SetStorageSpaceExhausted(true);
        if (separate) {
            entry->MutableDomainState()->SetSeparateStorageSpaceErrors(true);
        }
    }

    if (subDomainInfo->GetSmallBlobsQuotaExceeded()) {
        entry->MutableDomainState()->SetSmallBlobsQuotaExceeded(true);
    }

    // Quotas of an external subdomain are enforced by its tenant schemeshard,
    // the parent schemeshard only keeps a stub without the actual usage and state.
    // The stub is recognized by its path type too: until the tenant schemeshard is allocated,
    // the stub has no SchemeShard in its processing params.
    const bool isExternalSubDomainStub = pathEl->IsExternalSubDomainRoot() && !Self->IsRootPathId(pathEl->PathId);
    const auto tenantSchemeShardId = subDomainInfo->GetTenantSchemeShardID();
    if (!isExternalSubDomainStub
        && (tenantSchemeShardId == InvalidTabletId || tenantSchemeShardId == Self->SelfTabletId()))
    {
        subDomainInfo->FillDiskSpaceQuotaUsage(*entry->MutableDiskSpaceQuotaUsage());
    }

    if (const auto& auditSettings = subDomainInfo->GetAuditSettings()) {
        entry->MutableAuditSettings()->CopyFrom(*auditSettings);
    }

    entry->SetTablesMetricsLevel(subDomainInfo->GetTablesMetricsLevel());

    if (const auto& serverlessComputeResourcesMode = subDomainInfo->GetServerlessComputeResourcesMode()) {
        entry->SetServerlessComputeResourcesMode(*serverlessComputeResourcesMode);
    }

    if (TTabletId sharedHive = subDomainInfo->GetSharedHive()) {
        entry->SetSharedHive(sharedHive.GetValue());
    }
}

void TPathDescriber::DescribeDomainExtra(TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsDomainRoot());
    auto it = Self->SubDomains.FindPtr(pathEl->PathId);
    Y_ABORT_UNLESS(it, "SubDomain not found");
    auto subDomainInfo = *it;

    NKikimrSubDomains::TDomainDescription * entry = Result->Record.MutablePathDescription()->MutableDomainDescription();

    for (auto& pool: subDomainInfo->GetStoragePools()) {
        *entry->AddStoragePools() = pool;
    }
    entry->MutableSecurityState()->CopyFrom(subDomainInfo->GetSecurityState());
}

void TPathDescriber::DescribeBlockStoreVolume(TPathId pathId, TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsBlockStoreVolume());
    auto it = Self->BlockStoreVolumes.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "BlockStore volume is not found");
    TBlockStoreVolumeInfo::TPtr volume = *it;

    auto* entry = Result->Record.MutablePathDescription()->MutableBlockStoreVolumeDescription();
    entry->SetName(pathEl->Name);
    entry->SetPathId(pathId.LocalPathId);
    entry->MutableVolumeConfig()->CopyFrom(volume->VolumeConfig);
    entry->MutableVolumeConfig()->SetVersion(volume->AlterVersion);
    entry->SetVolumeTabletId(ui64(volume->VolumeTabletId));
    entry->SetAlterVersion(volume->AlterVersion);
    entry->SetMountToken(volume->MountToken);
    entry->SetTokenVersion(volume->TokenVersion);

    const auto& tablets = volume->GetTablets(Self->ShardInfos);
    for (ui32 idx = 0; idx < tablets.size(); ++idx) {
        auto* part = entry->AddPartitions();
        part->SetPartitionId(idx);
        part->SetTabletId(ui64(tablets[idx]));
    }
}

void TPathDescriber::DescribeFileStore(TPathId pathId, TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsFileStore());
    auto it = Self->FileStoreInfos.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "FileStore info is not found");
    TFileStoreInfo::TPtr fs = *it;

    auto* entry = Result->Record.MutablePathDescription()->MutableFileStoreDescription();
    entry->SetName(pathEl->Name);
    entry->SetPathId(pathId.LocalPathId);
    if (fs->IndexTabletId) {
        entry->SetIndexTabletId(ui64(fs->IndexTabletId));
    }
    entry->SetVersion(fs->Version);

    auto* config = entry->MutableConfig();
    config->CopyFrom(fs->Config);
    config->SetVersion(fs->Version);
}

void TPathDescriber::DescribeKesus(TPathId pathId, TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsKesus());
    auto it = Self->KesusInfos.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "Kesus info not found");
    TKesusInfo::TPtr kesus = *it;

    auto* entry = Result->Record.MutablePathDescription()->MutableKesus();
    entry->SetName(pathEl->Name);
    entry->SetPathId(pathId.LocalPathId);
    if (kesus->KesusTabletId) {
        entry->SetKesusTabletId(ui64(kesus->KesusTabletId));
    }
    entry->MutableConfig()->CopyFrom(kesus->Config);
    entry->SetVersion(kesus->Version);
}

void TPathDescriber::DescribeSequence(TPathId pathId, TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsSequence());
    Self->DescribeSequence(pathId, pathEl->Name, *Result->Record.MutablePathDescription()->MutableSequenceDescription());
}

void TPathDescriber::DescribeReplication(TPathId pathId, TPathElement::TPtr pathEl) {
    Y_ABORT_UNLESS(pathEl->IsReplication() || pathEl->IsTransfer());
    Self->DescribeReplication(pathId, pathEl->Name, *Result->Record.MutablePathDescription()->MutableReplicationDescription());
}

void TPathDescriber::DescribeBlobDepot(const TPath& path) {
    Y_ABORT_UNLESS(path->IsBlobDepot());
    Self->DescribeBlobDepot(path->PathId, path->Name, *Result->Record.MutablePathDescription()->MutableBlobDepotDescription());
}

void TPathDescriber::DescribeExternalTable(const TActorContext& ctx, TPathId pathId, TPathElement::TPtr pathEl) {
    Y_UNUSED(ctx);

    auto it = Self->ExternalTables.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "ExternalTable is not found");
    TExternalTableInfo::TPtr externalTableInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableExternalTableDescription();
    entry->SetName(pathEl->Name);
    pathId.ToProto(entry->MutablePathId());
    entry->SetSourceType(externalTableInfo->SourceType);
    entry->SetDataSourcePath(externalTableInfo->DataSourcePath);
    entry->SetLocation(externalTableInfo->Location);
    entry->SetVersion(externalTableInfo->AlterVersion);

    entry->MutableColumns()->Reserve(externalTableInfo->Columns.size());
    for (auto col : externalTableInfo->Columns) {
        const auto& cinfo = col.second;
        if (cinfo.IsDropped())
            continue;

        auto colDescr = entry->AddColumns();
        colDescr->SetName(cinfo.Name);
        colDescr->SetType(NScheme::TypeName(cinfo.PType, cinfo.PTypeMod));
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(cinfo.PType, cinfo.PTypeMod);
        colDescr->SetTypeId(columnType.TypeId);
        if (columnType.TypeInfo) {
            *colDescr->MutableTypeInfo() = *columnType.TypeInfo;
        }
        colDescr->SetId(cinfo.Id);
        colDescr->SetNotNull(cinfo.NotNull);
    }
    entry->SetContent(externalTableInfo->Content);
}

void TPathDescriber::DescribeExternalDataSource(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->ExternalDataSources.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "ExternalDataSource is not found");
    TExternalDataSourceInfo::TPtr externalDataSourceInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableExternalDataSourceDescription();
    entry->SetName(pathEl->Name);
    pathId.ToProto(entry->MutablePathId());
    externalDataSourceInfo->FillProto(*entry);
}

void TPathDescriber::DescribeView(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->Views.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "View is not found");
    TViewInfo::TPtr viewInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableViewDescription();
    entry->SetName(pathEl->Name);
    pathId.ToProto(entry->MutablePathId());
    entry->SetVersion(viewInfo->AlterVersion);
    entry->SetQueryText(viewInfo->QueryText);
    *entry->MutableCapturedContext() = viewInfo->CapturedContext;
}

void TPathDescriber::DescribeResourcePool(TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->ResourcePools.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "ResourcePool is not found");
    TResourcePoolInfo::TPtr resourcePoolInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableResourcePoolDescription();
    entry->SetName(pathEl->Name);
    pathId.ToProto(entry->MutablePathId());
    entry->SetVersion(resourcePoolInfo->AlterVersion);
    entry->MutableProperties()->CopyFrom(resourcePoolInfo->Properties);
}

void TPathDescriber::DescribeBackupCollection(TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->BackupCollections.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "BackupCollections is not found");
    TBackupCollectionInfo::TPtr backupCollectionInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableBackupCollectionDescription();
    entry->SetName(pathEl->Name);
    pathId.ToProto(entry->MutablePathId());
    entry->SetVersion(backupCollectionInfo->AlterVersion);
    entry->CopyFrom(backupCollectionInfo->Description);
}

void TPathDescriber::DescribeSysView(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->SysViews.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "SysView is not found");
    TSysViewInfo::TPtr sysViewInfo = *it;

    const TPath sysViewPath = TPath::Init(pathId, Self);
    const TPath sourceObjectPath = sysViewPath.Parent().Parent();

    auto entry = Result->Record.MutablePathDescription()->MutableSysViewDescription();
    entry->SetName(pathEl->Name);
    entry->SetType(sysViewInfo->Type);
    sourceObjectPath.GetPathIdForDomain().ToProto(entry->MutableSourceObject());
}

void TPathDescriber::DescribeSecret(const TActorContext&, TPathId pathId, TPathElement::TPtr pathEl) {
    auto it = Self->Secrets.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "Secret is not found");
    TSecretInfo::TPtr secretInfo = *it;

    auto entry = Result->Record.MutablePathDescription()->MutableSecretDescription();
    entry->SetName(pathEl->Name);
    if (Params.GetOptions().GetReturnSecretValue()) {
        entry->SetValue(secretInfo->Description.GetValue());
    }
    entry->SetVersion(secretInfo->Description.GetVersion());
    entry->SetMode(secretInfo->GetMode());
}

void TPathDescriber::DescribeStreamingQuery(TPathId pathId, TPathElement::TPtr pathEl) {
    const auto it = Self->StreamingQueries.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "StreamingQuery is not found");
    const auto streamingQueryInfo = *it;

    auto& entry = *Result->Record.MutablePathDescription()->MutableStreamingQueryDescription();
    entry.SetName(pathEl->Name);
    *entry.MutableProperties() = streamingQueryInfo->Properties;
    if (streamingQueryInfo->OperationOwnerActorId) {
        ActorIdToProto(streamingQueryInfo->OperationOwnerActorId, entry.MutableOperationOwnerActorId());
    }
}

void TPathDescriber::DescribeTestShardSet(TPathId pathId, TPathElement::TPtr pathEl) {
    const auto it = Self->TestShardSets.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "TestShardSet is not found");
    const auto testShardSetInfo = *it;

    auto& entry = *Result->Record.MutablePathDescription()->MutableTestShardSetDescription();
    entry.SetName(pathEl->Name);
    entry.SetPathId(pathId.LocalPathId);
    entry.SetVersion(testShardSetInfo->AlterVersion);

    TVector<std::pair<TShardIdx, TTabletId>> sortedShards(testShardSetInfo->TestShards.begin(), testShardSetInfo->TestShards.end());
    std::sort(sortedShards.begin(), sortedShards.end(),
              [](const auto& l, const auto& r) { return l.first < r.first; });

    for (const auto& [shardIdx, tabletId] : sortedShards) {
        entry.AddTabletIds(ui64(tabletId));
    }

    if (!sortedShards.empty()) {
        const auto& shardIdx = sortedShards.front().first;
        auto shardInfo = Self->ShardInfos.FindPtr(shardIdx);
        Y_ABORT_UNLESS(shardInfo);
        for (const auto& channel : shardInfo->BindedChannels) {
            entry.AddBoundChannels()->CopyFrom(channel);
        }
    }
}

static bool ConsiderAsDropped(const TPath& path) {
    Y_ABORT_UNLESS(path.IsResolved());

    if (path.Base()->IsTable() || path.Base()->IsTableIndex()) {
        return false;
    }
    if (path.Base()->IsDirectory() || path.Base()->IsDomainRoot()) {
        return false;
    }
    if (path.IsCdcStream()) {
        return false;
    }
    if (path.IsReplication()) {
        return false;
    }

    return true;
}

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> TPathDescriber::Describe(const TActorContext& ctx) {
    TPathId pathId = Params.HasPathId() ? TPathId(Params.GetSchemeshardId(), Params.GetPathId()) : InvalidPathId;
    TString pathStr = Params.GetPath();

    TPath path = Params.HasPathId()
        ? TPath::Init(pathId, Self)
        : TPath::Resolve(pathStr, Self);
    {
        TPath::TChecker checks = path.Check();
        checks
            .NotEmpty(NKikimrScheme::StatusPathDoesNotExist)
            .IsAtLocalSchemeShard()
            .IsResolved();

        if (checks) {
            if (Params.HasPathId()) {
                pathStr = path.PathString();
            } else {
                pathId = path.Base()->PathId;
            }
        }

        checks
            .NotDeleted();

        if (checks && ConsiderAsDropped(path)) {
            // KIKIMR-13173
            // PQ BSV drop their shard before PlanStep
            // If they are being deleted consider them as deleted
            checks.NotUnderDeleting(NKikimrScheme::StatusPathDoesNotExist);
        }

        const bool skipCommonSensePathCheck = Params.GetOptions().GetShowPrivateTable() || path.ShouldSkipCommonPathCheckForIndexImplTable();
        if (!skipCommonSensePathCheck) {
            checks.IsCommonSensePath();
        }

        if (!checks) {
            if (Params.HasPathId()) {
                pathStr = path.PathString();
            }

            Result.Reset(new TEvSchemeShard::TEvDescribeSchemeResultBuilder(pathStr, pathId));
            Result->Record.SetStatus(checks.GetStatus());
            Result->Record.SetReason(checks.GetError());

            TPath firstExisted = path.FirstExistedParent();
            FillLastExistedPrefixDescr(firstExisted);

            if (checks.GetStatus() == NKikimrScheme::StatusRedirectDomain) {
                DescribeDomain(firstExisted.Base());
            }

            return std::move(Result);
        }
    }

    Result = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>(pathStr, pathId);

    auto descr = Result->Record.MutablePathDescription()->MutableSelf();
    FillPathDescr(descr, path);
    BuildEffectiveACL(descr, path);
    auto base = path.Base();
    DescribeDomain(base);
    const bool isDatabaseRoot = base->PathId == Self->RootPathId();
    if (isDatabaseRoot) {
        Result->Record.MutablePathDescription()->MutableDomainDescription()->SetDatabaseSchemaVersion(Self->DatabaseSchemaVersion);
    }
    DescribeUserAttributes(base);
    DescribePathVersion(path);

    if (base->IsCreateFinished()) {
        switch (base->PathType) {
        case NKikimrSchemeOp::EPathTypeDir:
            DescribeDir(path);
            if (base->IsRoot()) {
                DescribeDomainExtra(base);
            }
            break;
        case NKikimrSchemeOp::EPathTypeSubDomain:
        case NKikimrSchemeOp::EPathTypeExtSubDomain:
            DescribeDir(path);
            DescribeDomainExtra(base);
            DescribeRevertedMigrations(base);
            break;
        case NKikimrSchemeOp::EPathTypeTable:
            DescribeTable(ctx, base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeColumnStore:
            DescribeDir(path);
            DescribeOlapStore(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeColumnTable:
            DescribeColumnTable(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypePersQueueGroup:
            DescribePersQueueGroup(base->PathId, base);
            if (Params.GetOptions().GetReturnSoleTopicReplication() && !path.Parent().IsCdcStream()) {
                DescribeSoleTopicReplication(base->PathId);
            }
            break;
        case NKikimrSchemeOp::EPathTypeRtmrVolume:
            DescribeRtmrVolume(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeBlockStoreVolume:
            DescribeBlockStoreVolume(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeFileStore:
            DescribeFileStore(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeKesus:
            DescribeKesus(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeSolomonVolume:
            DescribeSolomonVolume(base->PathId, base, Params.GetOptions().GetReturnChannelsBinding());
            break;
        case NKikimrSchemeOp::EPathTypeTableIndex:
            DescribeTableIndex(path);
            break;
        case NKikimrSchemeOp::EPathTypeCdcStream:
            DescribeCdcStream(path);
            break;
        case NKikimrSchemeOp::EPathTypeSequence:
            DescribeSequence(path.Base()->PathId, path.Base());
            break;
        case NKikimrSchemeOp::EPathTypeReplication:
            DescribeReplication(path.Base()->PathId, path.Base());
            break;
        case NKikimrSchemeOp::EPathTypeTransfer:
            DescribeReplication(path.Base()->PathId, path.Base());
            break;
        case NKikimrSchemeOp::EPathTypeBlobDepot:
            DescribeBlobDepot(path);
            break;
        case NKikimrSchemeOp::EPathTypeExternalTable:
            DescribeExternalTable(ctx, base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeExternalDataSource:
            DescribeExternalDataSource(ctx, base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeView:
            DescribeView(ctx, base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeResourcePool:
            DescribeResourcePool(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeBackupCollection:
            DescribeDir(path);
            DescribeBackupCollection(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeSysView:
            DescribeSysView(ctx, base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeSecret:
            DescribeSecret(ctx, base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeStreamingQuery:
            DescribeStreamingQuery(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeTestShardSet:
            DescribeTestShardSet(base->PathId, base);
            break;
        case NKikimrSchemeOp::EPathTypeInvalid:
            Y_UNREACHABLE();
        }
    } else {
        // here we do not full any object specific information, like table description
        // nevertheless, children list should be set even when dir or children is being created right now
        DescribeChildren(path);
    }

    Result->Record.SetStatus(NKikimrScheme::StatusSuccess);
    return std::move(Result);
}

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    TPathId pathId,
    const NKikimrSchemeOp::TDescribeOptions& opts
) {
    NKikimrSchemeOp::TDescribePath params;
    params.SetSchemeshardId(pathId.OwnerId); // ????
    params.SetPathId(pathId.LocalPathId);
    params.MutableOptions()->CopyFrom(opts);

    return TPathDescriber(self, std::move(params)).Describe(ctx);
}

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    TPathId pathId
) {
    NKikimrSchemeOp::TDescribeOptions options;
    options.SetShowPrivateTable(true);
    return DescribePath(self, ctx, pathId, options);
}

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    const TString& path,
    const NKikimrSchemeOp::TDescribeOptions& opts
) {
    NKikimrSchemeOp::TDescribePath params;
    params.SetPath(path);
    params.MutableOptions()->CopyFrom(opts);

    return TPathDescriber(self, std::move(params)).Describe(ctx);
}

THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribePath(
    TSchemeShard* self,
    const TActorContext& ctx,
    const TString& path
) {
    NKikimrSchemeOp::TDescribeOptions options;
    options.SetShowPrivateTable(true);
    return DescribePath(self, ctx, path, options);
}

static bool IsTemporaryRebuildIndex(const TSchemeShard* ss, const TPathId& tablePathId, const TPathId& indexPathId, TStringBuf indexName) {
    const auto name = indexName;
    ui64 buildId;
    if (!indexName.SkipPrefix("__ydb_rebuild_") || !TryFromString(indexName, buildId) || indexName != ToString(buildId)) {
        return false;
    }

    // A replacement may be Ready while it still has its temporary name.
    const auto* build = ss->IndexBuilds.FindPtr(TIndexBuildId(buildId));
    return build && (*build)->TablePathId == tablePathId && (*build)->RebuildIndexName == name
        && ss->PathsById.at(indexPathId)->CreateTxId == (*build)->InitiateTxId;
}

bool IsIndexReadyForExport(const TSchemeShard* ss, const TPathId& tablePathId, const TPathId& indexPathId, TStringBuf indexName) {
    return ss->Indexes.at(indexPathId)->State == NKikimrSchemeOp::EIndexStateReady
        && !IsTemporaryRebuildIndex(ss, tablePathId, indexPathId, indexName);
}

void FilterExportIndexes(const TSchemeShard* ss, const TPathId& tablePathId, NKikimrSchemeOp::TTableDescription& table, bool includeIndexData) {
    auto& indexes = *table.MutableTableIndexes();
    indexes.erase(std::remove_if(indexes.begin(), indexes.end(), [&](const auto& index) {
        const TPathId indexPathId(index.GetPathOwnerId(), index.GetLocalPathId());
        // Only indexes whose data is exported need a ready implementation table.
        return (includeIndexData && !NBackup::RequiresIndexRebuild(index.GetType())
                && index.GetState() != NKikimrSchemeOp::EIndexStateReady)
            || IsTemporaryRebuildIndex(ss, tablePathId, indexPathId, index.GetName());
    }), indexes.end());
}

static void CompactIndexImplTableDescriptions(NKikimrSchemeOp::TTableDescription& table) {
    for (auto& index : *table.MutableTableIndexes()) {
        for (auto& implTable : *index.MutableIndexImplTableDescriptions()) {
            // Nested descriptions need only the key columns for converting split boundaries.
            auto& columns = *implTable.MutableColumns();
            if (!implTable.SplitBoundarySize()) {
                columns.erase(columns.begin(), columns.end());
                continue;
            }

            const THashSet<ui32> keyIds(implTable.GetKeyColumnIds().begin(), implTable.GetKeyColumnIds().end());
            columns.erase(std::remove_if(columns.begin(), columns.end(), [&](const auto& column) {
                return !keyIds.contains(column.GetId());
            }), columns.end());
        }
    }
}

static bool DescribeSnapshotObject(TSchemeShard* self, const TActorContext& ctx, const TPathId& pathId, TStringBuf object,
        NKikimrSchemeOp::TPathDescription& description, TString& error) {
    NKikimrSchemeOp::TDescribeOptions options;
    options.SetReturnPartitioningInfo(false);
    options.SetReturnPartitionConfig(true);
    options.SetReturnBoundaries(true);
    options.SetReturnIndexTableBoundaries(true);
    options.SetShowPrivateTable(true);

    auto result = DescribePath(self, ctx, pathId, options);
    const auto& record = result->GetRecord();
    if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
        error = TStringBuilder() << "Cannot capture table scheme snapshot: failed to describe " << object << ", pathId: " << pathId
            << ", status: " << NKikimrScheme::EStatus_Name(record.GetStatus()) << ", reason: " << record.GetReason();
        return false;
    }

    description.CopyFrom(record.GetPathDescription());
    return true;
}

static bool CaptureChangefeedTopics(TSchemeShard* self, const TActorContext& ctx, const NKikimrSchemeOp::TTableDescription& table,
        NKikimrSchemeOp::TBackupTask& snapshot, TString& error) {
    for (const auto& stream : table.GetCdcStreams()) {
        NKikimrSchemeOp::TPathDescription streamDescription;
        if (!DescribeSnapshotObject(self, ctx, TPathId::FromProto(stream.GetPathId()), "changefeed", streamDescription, error)) {
            return false;
        }

        const int topicCount = snapshot.GetChangefeedUnderlyingTopics().size();
        for (const auto& child : streamDescription.GetChildren()) {
            if (child.GetPathType() != NKikimrSchemeOp::EPathTypePersQueueGroup) {
                continue;
            }

            const TPathId topicPathId(child.GetSchemeshardId(), child.GetPathId());
            NKikimrSchemeOp::TPathDescription topicDescription;
            if (!DescribeSnapshotObject(self, ctx, topicPathId, "changefeed topic", topicDescription, error)) {
                return false;
            }
            if (!topicDescription.HasPersQueueGroup()) {
                error = "Cannot capture table scheme snapshot: changefeed topic description is missing";
                return false;
            }

            snapshot.AddChangefeedUnderlyingTopics()->Swap(&topicDescription);
        }

        if (snapshot.GetChangefeedUnderlyingTopics().size() != topicCount + 1) {
            error = TStringBuilder() << "Cannot capture table scheme snapshot: expected one topic for changefeed " << stream.GetName();
            return false;
        }
    }

    return true;
}

bool MakeTableSchemeSnapshot(TSchemeShard* self, const TActorContext& ctx, const TPathId& sourcePathId, bool includeIndexData,
        NKikimrSchemeOp::TBackupTask& snapshot, TString& error) {
    snapshot.Clear();
    error.clear();

    const TPath sourcePath = TPath::Init(sourcePathId, self);
    if (!sourcePath.IsResolved() || sourcePath.IsDeleted()) {
        error = TStringBuilder() << "Cannot capture table scheme snapshot: source path is not resolved, pathId: " << sourcePathId;
        return false;
    }

    NKikimrSchemeOp::TPathDescription sourceDescription;
    if (!DescribeSnapshotObject(self, ctx, sourcePathId, "source table", sourceDescription, error)) {
        return false;
    }
    if (!sourceDescription.HasTable() && !sourceDescription.HasColumnTableDescription()) {
        error = "Cannot capture table scheme snapshot: source description does not contain a table";
        return false;
    }

    if (sourceDescription.HasTable()) {
        auto& table = *sourceDescription.MutableTable();
        FilterExportIndexes(self, sourcePathId, table, includeIndexData);
        CompactIndexImplTableDescriptions(table);

        if (!CaptureChangefeedTopics(self, ctx, table, snapshot, error)) {
            return false;
        }
    }

    auto& table = *snapshot.MutableTable();
    table.MutableSelf()->Swap(sourceDescription.MutableSelf());
    table.MutableUserAttributes()->Swap(sourceDescription.MutableUserAttributes());
    if (sourceDescription.HasTable()) {
        table.MutableTable()->Swap(sourceDescription.MutableTable());
    } else {
        table.MutableColumnTableDescription()->Swap(sourceDescription.MutableColumnTableDescription());
    }

    return true;
}

void TSchemeShard::DescribeTable(
        const TTableInfo& tableInfo,
        const NScheme::TTypeRegistry* typeRegistry,
        bool fillConfig,
        NKikimrSchemeOp::TTableDescription* entry
    ) const
{
    Y_UNUSED(typeRegistry);

    entry->SetTableSchemaVersion(tableInfo.AlterVersion);
    FillColumns(tableInfo, *entry->MutableColumns());
    FillKeyColumns(tableInfo, *entry->MutableKeyColumnNames(), *entry->MutableKeyColumnIds());

    if (fillConfig) {
        FillPartitionConfig(tableInfo.PartitionConfig(), *entry->MutablePartitionConfig());
    }

    if (tableInfo.HasTTLSettings()) {
        entry->MutableTTLSettings()->CopyFrom(tableInfo.TTLSettings());
    }

    if (tableInfo.HasDetailedMetricsSettings()) {
        entry->MutableDetailedMetricsSettings()->MutableConfigured()
            ->CopyFrom(tableInfo.GetDetailedMetricsSettings());
    }

    if (tableInfo.HasReplicationConfig()) {
        entry->MutableReplicationConfig()->CopyFrom(tableInfo.ReplicationConfig());
    }

    if (tableInfo.HasIncrementalBackupConfig()) {
        entry->MutableIncrementalBackupConfig()->CopyFrom(tableInfo.IncrementalBackupConfig());
    }

    if (tableInfo.HasMultiColumnStatistics()) {
        entry->MutableMultiColumnStatistics()->CopyFrom(tableInfo.MultiColumnStatistics());
    }

    entry->SetIsBackup(tableInfo.IsBackup);
    entry->SetIsRestore(tableInfo.IsRestore);
}

void TSchemeShard::DescribeTableIndex(const TPathId& pathId, const TString& name,
    bool fillConfig, bool fillBoundaries, NKikimrSchemeOp::TIndexDescription& entry) const
{
    auto it = Indexes.FindPtr(pathId);
    Y_ABORT_UNLESS(it, "TableIndex is not found");
    TTableIndexInfo::TPtr indexInfo = *it;

    DescribeTableIndex(pathId, name, indexInfo, fillConfig, fillBoundaries, entry);
}

void TSchemeShard::DescribeTableIndex(const TPathId& pathId, const TString& name, TTableIndexInfo::TPtr indexInfo,
    bool fillConfig, bool fillBoundaries, NKikimrSchemeOp::TIndexDescription& entry) const
{
    Y_ABORT_UNLESS(indexInfo, "Empty index info");

    entry.SetName(name);
    entry.SetLocalPathId(pathId.LocalPathId);
    entry.SetPathOwnerId(pathId.OwnerId);

    entry.SetType(indexInfo->Type);
    entry.SetState(indexInfo->State);
    entry.SetSchemaVersion(indexInfo->AlterVersion);

    for (const auto& keyName: indexInfo->IndexKeys) {
        *entry.MutableKeyColumnNames()->Add() = keyName;
    }

    for (const auto& dataColumns: indexInfo->IndexDataColumns) {
        *entry.MutableDataColumnNames()->Add() = dataColumns;
    }

    const auto* indexPathPtr = PathsById.FindPtr(pathId);
    Y_ABORT_UNLESS(indexPathPtr);
    const auto& indexPath = *indexPathPtr->Get();

    ui64 dataSize = 0;
    for (const auto& [name, id] : indexPath.GetChildren()) {
        const bool isBuildTable = NTableIndex::IsBuildImplTable(name);
        const auto* tableInfoPtr = Tables.FindPtr(id);
        if (!tableInfoPtr) {
            if (!isBuildTable) {
                // Rebuilding an index temporarily drops its regular implementation tables.
                const auto* path = PathsById.FindPtr(id);
                Y_ABORT_UNLESS(path && ((*path)->PlannedToDrop() || (*path)->Dropped()));
            }
            continue;
        }
        const auto& tableInfo = *tableInfoPtr->Get();

        const auto& tableStats = tableInfo.GetStats().Aggregated;
        dataSize += tableStats.DataSize + tableStats.IndexSize;

        // Build tables contribute to disk usage, but have no slot in the index settings.
        if (isBuildTable) {
            continue;
        }
        auto* tableDescription = entry.AddIndexImplTableDescriptions();
        if (fillConfig) {
            FillPartitionConfig(tableInfo.PartitionConfig(), *tableDescription->MutablePartitionConfig());
        }
        if (fillBoundaries) {
            // column info is necessary for split boundary type conversion
            FillColumns(tableInfo, *tableDescription->MutableColumns());
            FillKeyColumns(tableInfo, *tableDescription->MutableKeyColumnNames(), *tableDescription->MutableKeyColumnIds());
            FillTableBoundaries(tableDescription->MutableSplitBoundary(), tableInfo);
        }
    }
    entry.SetDataSize(dataSize);

    switch (indexInfo->Type) {
        case NKikimrSchemeOp::EIndexTypeGlobal:
        case NKikimrSchemeOp::EIndexTypeGlobalAsync:
        case NKikimrSchemeOp::EIndexTypeGlobalUnique:
        case NKikimrSchemeOp::EIndexTypeLocalMinMax:
        case NKikimrSchemeOp::EIndexTypeLocalCountMinSketch:
            // no specialized index description
            Y_ASSERT(std::holds_alternative<std::monostate>(indexInfo->SpecializedIndexDescription));
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
            // JSON indexes carry a fulltext description only when rowid mode (__ydb_row_id as doc_id)
            // is enabled; otherwise there is no specialized index description.
            if (const auto* ft = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&indexInfo->SpecializedIndexDescription)) {
                *entry.MutableFulltextIndexDescription() = *ft;
            } else {
                Y_ASSERT(std::holds_alternative<std::monostate>(indexInfo->SpecializedIndexDescription));
            }
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            *entry.MutableVectorIndexKmeansTreeDescription() = std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
            *entry.MutableHnswIndexDescription() = std::get<NKikimrSchemeOp::THnswIndexDescription>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
            *entry.MutableFulltextIndexDescription() = std::get<NKikimrSchemeOp::TFulltextIndexDescription>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeLocalBloomFilter:
            *entry.MutableBloomFilterDescription() = std::get<NKikimrSchemeOp::TBloomFilter>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter:
            *entry.MutableBloomNGrammFilterDescription() = std::get<NKikimrSchemeOp::TBloomNGrammFilter>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeInvalid:
            break;
    }
}

void TSchemeShard::DescribeCdcStream(const TPathId& pathId, const TString& name,
        NKikimrSchemeOp::TCdcStreamDescription& desc)
{
    Y_VERIFY_S(CdcStreams.contains(pathId), "Cdc stream not found"
        << ": pathId# " << pathId
        << ", name# " << name);
    DescribeCdcStream(pathId, name, CdcStreams.at(pathId), desc);
}

void TSchemeShard::DescribeCdcStream(const TPathId& pathId, const TString& name, TCdcStreamInfo::TPtr info,
        NKikimrSchemeOp::TCdcStreamDescription& desc)
{
    Y_VERIFY_S(info, "Empty cdc stream info"
        << ": pathId# " << pathId
        << ", name# " << name);

    desc.SetName(name);
    pathId.ToProto(desc.MutablePathId());
    info->Serialize(desc);

    Y_ABORT_UNLESS(PathsById.contains(pathId));
    auto path = PathsById.at(pathId);

    for (const auto& [key, value] : path->UserAttrs->Attrs) {
        auto& attr = *desc.AddUserAttributes();
        attr.SetKey(key);
        attr.SetValue(value);
    }
}

void TSchemeShard::DescribeSequence(const TPathId& pathId, const TString& name,
        NKikimrSchemeOp::TSequenceDescription& desc, bool fillSetVal)
{
    auto it = Sequences.find(pathId);
    Y_VERIFY_S(it != Sequences.end(), "Sequence not found"
        << " pathId# " << pathId
        << " name# " << name);
    DescribeSequence(pathId, name, it->second, desc, fillSetVal);
}

void TSchemeShard::DescribeSequence(const TPathId& pathId, const TString& name, TSequenceInfo::TPtr info,
        NKikimrSchemeOp::TSequenceDescription& desc, bool fillSetVal)
{
    Y_VERIFY_S(info, "Empty sequence info"
        << " pathId# " << pathId
        << " name# " << name);

    desc = info->Description;

    if (!fillSetVal) {
        desc.ClearSetVal();
    }

    desc.SetName(name);
    pathId.ToProto(desc.MutablePathId());
    desc.SetVersion(info->AlterVersion);

    if (info->Sharding.SequenceShardsSize() > 0) {
        auto lastIdx = info->Sharding.SequenceShardsSize() - 1;
        TShardIdx shardIdx = FromProto(info->Sharding.GetSequenceShards(lastIdx));
        const auto& shardInfo = ShardInfos.at(shardIdx);
        if (shardInfo.TabletID != InvalidTabletId) {
            desc.SetSequenceShard(ui64(shardInfo.TabletID));
        }
    }
}

void TSchemeShard::DescribeReplication(const TPathId& pathId, const TString& name,
        NKikimrSchemeOp::TReplicationDescription& desc)
{
    auto it = Replications.find(pathId);
    Y_VERIFY_S(it != Replications.end(), "Replication not found"
        << " pathId# " << pathId
        << " name# " << name);
    DescribeReplication(pathId, name, it->second, desc);
}

static void ClearSensitiveFields(google::protobuf::Message* message) {
    const auto* desc = message->GetDescriptor();
    const auto* self = message->GetReflection();

    for (int i = 0; i < desc->field_count(); ++i) {
        const auto* field = desc->field(i);
        if (field->options().GetExtension(Ydb::sensitive)) {
            self->ClearField(message, field);
        } else if (field->message_type()) {
            if (!field->is_repeated() && self->HasField(*message, field)) {
                ClearSensitiveFields(self->MutableMessage(message, field));
            } else if (field->is_repeated()) {
                for (int j = 0, size = self->FieldSize(*message, field); j < size; ++j) {
                    ClearSensitiveFields(self->MutableRepeatedMessage(message, field, j));
                }
            }
        }
    }
}

void TSchemeShard::DescribeReplication(const TPathId& pathId, const TString& name, TReplicationInfo::TPtr info,
        NKikimrSchemeOp::TReplicationDescription& desc)
{
    Y_VERIFY_S(info, "Empty replication info"
        << " pathId# " << pathId
        << " name# " << name);

    desc = info->Description;
    ClearSensitiveFields(&desc);

    desc.SetName(name);
    pathId.ToProto(desc.MutablePathId());
    desc.SetVersion(info->AlterVersion);

    if (const auto& shardIdx = info->ControllerShardIdx; shardIdx != InvalidShardIdx) {
        // The controller shard may already be deleted if the replication is being dropped
        const auto it = ShardInfos.find(shardIdx);
        if (it != ShardInfos.end() && it->second.TabletID != InvalidTabletId) {
            desc.SetControllerId(ui64(it->second.TabletID));
        }
    }
}

void TSchemeShard::DescribeBlobDepot(const TPathId& pathId, const TString& name, NKikimrSchemeOp::TBlobDepotDescription& desc) {
    auto it = BlobDepots.find(pathId);
    Y_ABORT_UNLESS(it != BlobDepots.end());
    desc = it->second->Description;
    desc.SetName(name);
    pathId.ToProto(desc.MutablePathId());
    desc.SetVersion(it->second->AlterVersion);
    desc.SetTabletId(static_cast<ui64>(it->second->BlobDepotTabletId));
}

} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
