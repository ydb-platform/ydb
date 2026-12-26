#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_info_types.h"
#include "schemeshard_table_scheme_snapshot.h"

#include <ydb/core/backup/common/index_metadata_scheme.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

static bool ShouldOmitAutomaticIndexProcessing(const NKikimrSchemeOp::TCopyTableConfig& descr) {
    if (descr.GetOmitIndexes()) {
        return true;  // User explicitly wants to skip indexes
    }

    if (!descr.GetIndexImplTableCdcStreams().empty()) {
        return true;  // Incremental backup - manual handling required
    }

    return false;  // Regular copy - let CreateCopyTable handle indexes automatically
}

static NKikimrSchemeOp::TModifyScheme CopyAnyTableTask(NKikimr::NSchemeShard::TPath& src, NKikimr::NSchemeShard::TPath& dst, const NKikimrSchemeOp::TCopyTableConfig& descr) {
    using namespace NKikimr::NSchemeShard;

    auto scheme = TransactionTemplate(dst.Parent().PathString(), src->IsTable() ? NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable : NKikimrSchemeOp::EOperationType::ESchemeOpCreateColumnTable);
    scheme.SetFailOnExist(true);
    scheme.SetCaptureTableSchemeSnapshot(descr.GetCaptureTableSchemeSnapshot());

    if (src->IsTable()) {
        auto operation = scheme.MutableCreateTable();
        operation->SetName(dst.LeafName());
        operation->SetCopyFromTable(src.PathString());
        operation->SetOmitFollowers(descr.GetOmitFollowers());
        operation->SetIsBackup(descr.GetIsBackup());
        operation->SetAllowUnderSameOperation(descr.GetAllowUnderSameOperation());
        operation->SetOmitIndexes(ShouldOmitAutomaticIndexProcessing(descr));
        if (descr.HasCreateSrcCdcStream()) {
            auto* coOp = scheme.MutableCreateCdcStream();
            coOp->CopyFrom(descr.GetCreateSrcCdcStream());
        }
        if (descr.HasDropSrcCdcStream()) {
            operation->MutableDropSrcCdcStream()->CopyFrom(descr.GetDropSrcCdcStream());
        }
        if (descr.HasTargetPathTargetState()) {
            operation->SetPathState(descr.GetTargetPathTargetState());
        }
    } else {
        auto operation = scheme.MutableCreateColumnTable();
        operation->SetName(dst.LeafName());
        operation->SetCopyFromTable(src.PathString());
        operation->SetIsBackup(descr.GetIsBackup());
    }

    return scheme;
}

static std::optional<NKikimrSchemeOp::TModifyScheme> CreateIndexTask(NKikimr::NSchemeShard::TTableIndexInfo::TPtr indexInfo, NKikimr::NSchemeShard::TPath& dst) {
    using namespace NKikimr::NSchemeShard;

    auto scheme = TransactionTemplate(dst.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateTableIndex);
    scheme.SetFailOnExist(true);

    auto operation = scheme.MutableCreateTableIndex();
    operation->SetName(dst.LeafName());
    operation->SetType(indexInfo->Type);
    operation->SetState(indexInfo->State);

    for (const auto& keyName: indexInfo->IndexKeys) {
        *operation->MutableKeyColumnNames()->Add() = keyName;
    }

    for (const auto& dataColumn: indexInfo->IndexDataColumns) {
        *operation->MutableDataColumnNames()->Add() = dataColumn;
    }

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
            // JSON indexes carry a fulltext description only in rowid mode (__ydb_row_id as doc_id).
            if (const auto* ft = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&indexInfo->SpecializedIndexDescription)) {
                *operation->MutableFulltextIndexDescription() = *ft;
            } else {
                Y_ASSERT(std::holds_alternative<std::monostate>(indexInfo->SpecializedIndexDescription));
            }
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            *operation->MutableVectorIndexKmeansTreeDescription() =
                std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
            const auto* description = std::get_if<NKikimrSchemeOp::THnswIndexDescription>(
                &indexInfo->SpecializedIndexDescription);
            if (!description) {
                return {}; // Reject inconsistent index metadata.
            }
            *operation->MutableHnswIndexDescription() = *description;
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
            *operation->MutableFulltextIndexDescription() =
                std::get<NKikimrSchemeOp::TFulltextIndexDescription>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeLocalBloomFilter:
            *operation->MutableBloomFilterDescription() =
                std::get<NKikimrSchemeOp::TBloomFilter>(indexInfo->SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter:
            *operation->MutableBloomNGrammFilterDescription() =
                std::get<NKikimrSchemeOp::TBloomNGrammFilter>(indexInfo->SpecializedIndexDescription);
            break;
        default:
            return {}; // reject
    }

    return scheme;
}

static NKikimr::NSchemeShard::ISubOperation::TPtr CreateCopyAnyTable(
        const NKikimr::NSchemeShard::TPath& srcPath, NKikimr::NSchemeShard::TOperationId id, const NKikimr::NSchemeShard::TTxTransaction& tx,
        const THashSet<TString>& localSequences = { }, TMaybe<NKikimr::NSchemeShard::TPathElement::EPathState> targetState = {}) {
    if (srcPath->IsTable()) {
        return NKikimr::NSchemeShard::CreateCopyTable(id, tx, localSequences, targetState);
    }
    return NKikimr::NSchemeShard::CreateReadOnlyCopyColumnTable(id, tx);
}

namespace NKikimr::NSchemeShard {

bool CreateConsistentCopyTables(
    TOperationId nextId,
    const TTxTransaction& tx,
    TOperationContext& context,
    TVector<ISubOperation::TPtr>& result)
{
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateConsistentCopyTables);

    const auto& op = tx.GetCreateConsistentCopyTables();
    const bool isExport = tx.GetInternal() && context.SS->TxIdToExport.contains(nextId.GetTxId());

    if (0 == op.CopyTableDescriptionsSize()) {
        TString msg = TStringBuilder() << "no task to do, empty list CopyTableDescriptions";
        result = {CreateReject(nextId, NKikimrScheme::EStatus::StatusInvalidParameter, msg)};
        return false;
    }

    TPath firstPath = TPath::Resolve(op.GetCopyTableDescriptions(0).GetSrcPath(), context.SS);
    {
        auto checks = TPath::TChecker(firstPath);
        checks
            .NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard();

        if (!checks) {
            result = {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
            return false;
        }
    }

    const auto allForBackup = AllOf(op.GetCopyTableDescriptions(), [](const auto& item) {
        return item.GetIsBackup();
    });

    const auto& limits = firstPath.DomainInfo()->GetSchemeLimits();
    const auto limit = allForBackup
        ? Max(limits.MaxObjectsInBackup, limits.MaxConsistentCopyTargets)
        : limits.MaxConsistentCopyTargets;

    if (op.CopyTableDescriptionsSize() > limit) {
        result = {CreateReject(nextId, NKikimrScheme::EStatus::StatusInvalidParameter, TStringBuilder()
            << "Consistent copy object count limit exceeded"
                << ", limit: " << limit
                << ", objects: " << op.CopyTableDescriptionsSize()
        )};
        return false;
    }

    TString errStr;
    if (!context.SS->CheckApplyIf(tx, errStr)) {
        result = {CreateReject(nextId, NKikimrScheme::EStatus::StatusPreconditionFailed, errStr)};
        return false;
    }

    for (const auto& descr: op.GetCopyTableDescriptions()) {
        const auto& srcStr = descr.GetSrcPath();
        const auto& dstStr = descr.GetDstPath();

        TPath srcPath = TPath::Resolve(srcStr, context.SS);
        if (descr.HasExpectedSourcePathId() && srcPath.IsResolved()) {
            const auto expectedPathId = TPathId::FromProto(descr.GetExpectedSourcePathId());
            if (srcPath.Base()->PathId != expectedPathId) {
                const TString error = TStringBuilder() << "Cannot copy " << srcStr << ": source table path changed from "
                    << expectedPathId << " to " << srcPath.Base()->PathId;
                result = {CreateReject(nextId, NKikimrScheme::EStatus::StatusPreconditionFailed, error)};
                return false;
            }
        }

        {
            TPath::TChecker checks = srcPath.Check();
            checks.IsResolved()
                  .NotDeleted()
                  .NotUnderDeleting()
                  .Or(&TPath::TChecker::IsColumnTable, &TPath::TChecker::IsTable)
                  // Never allow copying a backup table as a source
                  .NotBackupTable();

            // Allow copying index impl tables when feature flag is enabled
            if (!srcPath.ShouldSkipCommonPathCheckForIndexImplTable()) {
                checks.IsCommonSensePath();
            }

            checks.IsTheSameDomain(firstPath);

            // Fail the whole operation before any part is proposed when the source
            // is locked by another in-flight operation (mirrors the check in
            // TCopyTable::Propose, but at parts-building time)
            if (!descr.GetAllowUnderSameOperation()) {
                checks.NotUnderOperation();
            }

            if (!checks) {
                result = {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
                return false;
            }
        }

        TPath dstPath = TPath::Resolve(dstStr, context.SS);
        TPath dstParentPath = dstPath.Parent();

        THashSet<TString> sequences = GetLocalSequences(context, srcPath);

        if (descr.HasTargetPathTargetState()) {
            result.push_back(CreateCopyAnyTable(
                                srcPath,
                                NextPartId(nextId, result),
                                CopyAnyTableTask(srcPath, dstPath, descr),
                                sequences,
                                descr.GetTargetPathTargetState()));
        } else {
            result.push_back(CreateCopyAnyTable(
                                srcPath,
                                NextPartId(nextId, result),
                                CopyAnyTableTask(srcPath, dstPath, descr),
                                sequences));
        }

        // Log information about the table being copied
        YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Processing table",
            {"srcPath", srcPath.PathString()},
            {"dstPath", dstPath.PathString()},
            {"pathId", srcPath.Base()->PathId},
            {"childrenCount", srcPath.Base()->GetChildren().size()},
            {"omitIndexes", descr.GetOmitIndexes()},
        );

        // Log table info if available
        if (context.SS->Tables.contains(srcPath.Base()->PathId)) {
            TTableInfo::TPtr tableInfo = context.SS->Tables.at(srcPath.Base()->PathId);
            const auto& tableDesc = tableInfo->TableDescription;
            YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Table info",
                {"tableIndexesSize", tableDesc.TableIndexesSize()},
                {"isBackup", tableInfo->IsBackup},
            );

            for (size_t i = 0; i < static_cast<size_t>(tableDesc.TableIndexesSize()); ++i) {
                const auto& indexDesc = tableDesc.GetTableIndexes(i);
                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Table has index in description",
                    {"indexName", indexDesc.GetName()},
                    {"indexType", NKikimrSchemeOp::EIndexType_Name(indexDesc.GetType())},
                );
            }
        }

        // Log column table info if available
        if (context.SS->ColumnTables.contains(srcPath.Base()->PathId)) {
            TColumnTableInfo::TPtr tableInfo = context.SS->ColumnTables.at(srcPath.Base()->PathId).GetPtr();
            const auto& tableDesc = tableInfo->Description;
            YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Column Table info",
                {"isBackup", tableDesc.GetIsBackup()},
            );
        }

        // Log all children
        for (const auto& child: srcPath.Base()->GetChildren()) {
            const auto& name = child.first;
            const auto& pathId = child.second;
            TPath childPath = srcPath.Child(name);

            YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Child found",
                {"name", name},
                {"pathId", pathId},
                {"isResolved", childPath.IsResolved()},
                {"isDeleted", childPath.IsDeleted()},
                {"isSequence", childPath.IsSequence()},
                {"isTableIndex", childPath.IsTableIndex()},
            );
        }

        for (const auto& child: srcPath.Base()->GetChildren()) {
            const auto& name = child.first;
            const auto& pathId = child.second;

            TPath srcIndexPath = srcPath.Child(name);
            TPath dstIndexPath = dstPath.Child(name);

            if (srcIndexPath.IsDeleted()) {
                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Skipping deleted child",
                    {"name", name},
                );
                continue;
            }

            if (srcIndexPath.IsSequence()) {
                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Skipping sequence child",
                    {"name", name},
                );
                continue;
            }

            if (descr.GetOmitIndexes()) {
                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Skipping due to OmitIndexes",
                    {"name", name},
                );
                continue;
            }

            if (!srcIndexPath.IsTableIndex()) {
                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Skipping non-index child",
                    {"name", name},
                );
                continue;
            }

            Y_ABORT_UNLESS(srcIndexPath.Base()->PathId == pathId);
            TTableIndexInfo::TPtr indexInfo = context.SS->Indexes.at(pathId);
            const bool indexReady = descr.GetCaptureTableSchemeSnapshot()
                ? IsIndexReadyForExport(context.SS, srcPath.Base()->PathId, pathId, name)
                : indexInfo->State == NKikimrSchemeOp::EIndexState::EIndexStateReady;
            if (!indexReady) {
                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Skipping a non-ready index",
                    {"name", name},
                    {"state", indexInfo->State},
                );
                continue;
            }

            YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Creating index copy operation",
                {"name", name},
            );

            auto scheme = CreateIndexTask(indexInfo, dstIndexPath);
            if (!scheme) {
                result = {CreateReject(nextId, NKikimrScheme::EStatus::StatusInvalidParameter,
                                       TStringBuilder{} << "Consistent copy table doesn't support table with index type " << indexInfo->Type)};
                return false;
            }
            scheme->SetInternal(tx.GetInternal());
            if (TTableIndexInfo::IsLocalIndex(indexInfo->Type)) {
                // Column tables use the OLAP local-index op; row tables use the generic one.
                if (srcPath.Base()->IsColumnTable()) {
                    result.push_back(CreateNewColumnTableLocalIndex(NextPartId(nextId, result), *scheme));
                } else {
                    result.push_back(CreateNewTableIndex(NextPartId(nextId, result), *scheme));
                }
                continue; // local indexes have no impl tables
            } else {
                result.push_back(CreateNewTableIndex(NextPartId(nextId, result), *scheme));
            }

            for (const auto& [srcImplTableName, srcImplTablePathId] : srcIndexPath.Base()->GetChildren()) {
                TPath srcImplTable = srcIndexPath.Child(srcImplTableName);
                if (srcImplTable.IsDeleted() || (descr.GetCaptureTableSchemeSnapshot() && NTableIndex::IsBuildImplTable(srcImplTableName))) {
                    YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Skipping deleted index impl child",
                        {"name", srcImplTableName},
                    );
                    continue;
                }
                Y_ABORT_UNLESS(srcImplTable.Base()->PathId == srcImplTablePathId);
                TPath dstImplTable = dstIndexPath.Child(srcImplTableName);

                YDB_LOG_TRACE_CTX(context.Ctx, "CreateConsistentCopyTables: Creating index impl table copy",
                    {"srcImplTable", srcImplTable.PathString()},
                    {"dstImplTable", dstImplTable.PathString()},
                );

                NKikimrSchemeOp::TCopyTableConfig indexDescr;

                indexDescr.SetOmitFollowers(descr.GetOmitFollowers());
                indexDescr.SetIsBackup(descr.GetIsBackup());
                // Rebuilt indexes keep their definition in the parent snapshot and have no backup task.
                indexDescr.SetCaptureTableSchemeSnapshot(descr.GetCaptureTableSchemeSnapshot()
                    && (!isExport || !NBackup::RequiresIndexRebuild(indexInfo->Type)));
                indexDescr.SetAllowUnderSameOperation(descr.GetAllowUnderSameOperation());

                if (descr.HasTargetPathTargetState()) {
                    indexDescr.SetTargetPathTargetState(descr.GetTargetPathTargetState());
                }

                indexDescr.SetOmitIndexes(true);

                const TString key = TStringBuilder() << name << '/' << srcImplTableName;
                auto itCreate = descr.GetIndexImplTableCdcStreams().find(key);
                if (itCreate != descr.GetIndexImplTableCdcStreams().end()) {
                    indexDescr.MutableCreateSrcCdcStream()->CopyFrom(itCreate->second);
                }

                auto itDrop = descr.GetIndexImplTableDropCdcStreams().find(key);
                if (itDrop != descr.GetIndexImplTableDropCdcStreams().end()) {
                    indexDescr.MutableDropSrcCdcStream()->CopyFrom(itDrop->second);
                }

                result.push_back(CreateCopyAnyTable(srcImplTable, NextPartId(nextId, result),
                    CopyAnyTableTask(srcImplTable, dstImplTable, indexDescr), GetLocalSequences(context, srcImplTable)));
                AddCopySequences(nextId, tx, context, result, srcImplTable, dstImplTable.PathString());
            }
        }

        AddCopySequences(nextId, tx, context, result, srcPath, dstPath.PathString());
    }

    return true;
}

THashSet<TString> GetLocalSequences(TOperationContext& context, const TPath& srcPath) {
    THashSet<TString> sequences;
    for (const auto& [name, pathId] : srcPath.Base()->GetChildren()) {
        TPath childPath = srcPath.Child(name);
        if (!childPath.IsSequence() || childPath.IsDeleted()) {
            continue;
        }

        Y_ABORT_UNLESS(childPath.Base()->PathId == pathId);

        TSequenceInfo::TPtr sequenceInfo = context.SS->Sequences.at(pathId);
        const auto& sequenceDesc = sequenceInfo->Description;
        const auto& sequenceName = sequenceDesc.GetName();

        sequences.emplace(sequenceName);
    }
    return sequences;
}

void AddCopySequences(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context,
    TVector<ISubOperation::TPtr>& result, const TPath& srcTable, const TString& dstPath)
{
    for (const auto& [subName, subPathId] : srcTable.Base()->GetChildren()) {
        TPath subPath = srcTable.Child(subName);
        if (subPath.IsSequence() && !subPath.IsDeleted()) {
            TSequenceInfo::TPtr sequenceInfo = context.SS->Sequences.at(subPathId);
            const auto& sequenceDesc = sequenceInfo->Description;

            auto scheme = TransactionTemplate(dstPath, NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
            scheme.SetFailOnExist(tx.GetFailOnExist());

            auto* copySequence = scheme.MutableCopySequence();
            copySequence->SetCopyFrom(subPath.PathString());
            *scheme.MutableSequence() = sequenceDesc;

            result.push_back(CreateCopySequence(NextPartId(nextId, result), scheme));
        }
    }
}

TVector<ISubOperation::TPtr> CreateConsistentCopyTables(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    TVector<ISubOperation::TPtr> result;

    CreateConsistentCopyTables(nextId, tx, context, result);

    return result;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
