#include "schemeshard__backup_collection_common.h"
#include "schemeshard__op_traits.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_create_cdc_stream.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_cdc_stream_common.h"
#include "schemeshard_impl.h"

#include <ydb/core/backup/common/omit_backup.h>


namespace NKikimr::NSchemeShard {

using TTag = TSchemeTxTraits<NKikimrSchemeOp::EOperationType::ESchemeOpBackupBackupCollection>;

namespace NOperation {

template <>
std::optional<THashMap<TString, THashSet<TString>>> GetRequiredPaths<TTag>(
    TTag,
    const TTxTransaction& tx,
    const TOperationContext& context)
{
    const auto& backupOp = tx.GetBackupBackupCollection();
    return NBackup::GetBackupRequiredPaths(tx, backupOp.GetTargetDir(), backupOp.GetName(), context);
}

template <>
bool Rewrite(TTag, TTxTransaction& tx) {
    auto now = NBackup::ToX509String(TlsActivationContext->AsActorContext().Now());
    tx.MutableBackupBackupCollection()->SetTargetDir(NBackup::FullBackupDirName(now));
    return true;
}

} // namespace NOperation

TVector<ISubOperation::TPtr> CreateBackupBackupCollection(TOperationId opId, const TTxTransaction& tx, TOperationContext& context) {
    TVector<ISubOperation::TPtr> result;

    NKikimrSchemeOp::TModifyScheme modifyScheme;
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables);
    modifyScheme.SetInternal(true);

    auto& cct = *modifyScheme.MutableCreateConsistentCopyTables();
    auto& copyTables = *cct.MutableCopyTableDescriptions();
    const auto workingDirPath = TPath::Resolve(tx.GetWorkingDir(), context.SS);

    TString bcPathStr = JoinPath({tx.GetWorkingDir(), tx.GetBackupBackupCollection().GetName()});

    const TPath& bcPath = TPath::Resolve(bcPathStr, context.SS);
    {
        auto checks = bcPath.Check();
        checks
            .NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotUnderDeleting()
            .NotUnderOperation()
            .IsBackupCollection();

        if (!checks) {
            result = {CreateReject(opId, checks.GetStatus(), checks.GetError())};
            return result;
        }
    }

    Y_ABORT_UNLESS(context.SS->BackupCollections.contains(bcPath->PathId));
    const auto& bc = context.SS->BackupCollections.at(bcPath->PathId);

    // Reject empty collection up-front so no FullBackups row is created.
    if (bc->Description.GetExplicitEntryList().EntriesSize() == 0) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
            "backup collection has no tables")};
    }

    bool incrBackupEnabled = bc->Description.HasIncrementalBackupConfig();

    bool omitIndexes = bc->Description.GetOmitIndexes() ||
                       (incrBackupEnabled && bc->Description.GetIncrementalBackupConfig().GetOmitIndexes());

    TString streamName = NBackup::ToX509String(TlsActivationContext->AsActorContext().Now()) + "_continuousBackupImpl";

    // Count items (base tables + non-omitted index impl tables) to match what
    // CCT will emit. The control op persists this count and uses it to detect
    // completion: all items registered + all items terminal == done.
    ui32 expectedItemCount = 0;
    for (const auto& item : bc->Description.GetExplicitEntryList().GetEntries()) {
        ++expectedItemCount;

        const auto srcTablePath = TPath::Resolve(item.GetPath(), context.SS);
        if (!srcTablePath.IsResolved() || srcTablePath.IsDeleted()) {
            continue;
        }
        if (::NKikimr::NBackup::IsOmittedFromBackup(srcTablePath.Base()->UserAttrs->Attrs)) {
            return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Table " << item.GetPath() << " is marked with " << ::NKikimr::NBackup::OMIT_BACKUP_ATTRIBUTE
                << " and cannot be backed up")};
        }
        if (omitIndexes) {
            continue;
        }
        for (const auto& [childName, childPathId] : srcTablePath.Base()->GetChildren()) {
            Y_UNUSED(childName);
            auto childPath = context.SS->PathsById.at(childPathId);
            if (childPath->PathType != NKikimrSchemeOp::EPathTypeTableIndex) {
                continue;
            }
            if (childPath->Dropped()) {
                continue;
            }
            if (!IsSupportedIndex(childPathId, context)) {
                continue;
            }
            auto indexPath = TPath::Init(childPathId, context.SS);
            for (const auto& [implTableName, implTablePathId] : indexPath.Base()->GetChildren()) {
                Y_UNUSED(implTablePathId);
                // Skip deleted impl tables to keep expectedItemCount in sync
                // with CCT sub-ops -- a counted but not emitted impl table
                // would permanently inflate the completion denominator.
                if (indexPath.Child(implTableName).IsDeleted()) {
                    continue;
                }
                ++expectedItemCount;
            }
        }
    }

    // Control op first: persists the FullBackups row atomically with the
    // decomposition's TxStates. id == ui64(opId.GetTxId()).
    AppendFullBackupOpToBackupBackupCollection(opId, bcPath, result, expectedItemCount);

    for (const auto& item : bc->Description.GetExplicitEntryList().GetEntries()) {
        auto& desc = *copyTables.Add();
        desc.SetSrcPath(item.GetPath());
        std::pair<TString, TString> paths;
        TString err;
        if (!TrySplitPathByDb(item.GetPath(), bcPath.GetDomainPathString(), paths, err)) {
            result = {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, err)};
            return {};
        }
        auto& relativeItemPath = paths.second;
        desc.SetDstPath(JoinPath({tx.GetWorkingDir(), tx.GetBackupBackupCollection().GetName(), tx.GetBackupBackupCollection().GetTargetDir(), relativeItemPath}));
        
        desc.SetOmitIndexes(omitIndexes);
        
        desc.SetOmitFollowers(true);
        desc.SetAllowUnderSameOperation(true);

        if (incrBackupEnabled) {
            NKikimrSchemeOp::TCreateCdcStream createCdcStreamOp;
            const auto sPath = TPath::Resolve(item.GetPath(), context.SS);
            
            {
                auto checks = sPath.Check();
                checks
                    .IsResolved()
                    .NotDeleted()
                    .IsTable();
                
                if (!checks) {
                    result = {CreateReject(opId, checks.GetStatus(), checks.GetError())};
                    return result;
                }
            }

            TString lockErr;
            if (!NCdcStreamAtTable::CheckIndexBaseLock(tx, sPath.Parent(), context, lockErr)) {
                result = {CreateReject(opId, NKikimrScheme::StatusMultipleModifications, lockErr)};
                return result;
            }
            
            createCdcStreamOp.SetTableName(sPath.LeafName());
            auto& streamDescription = *createCdcStreamOp.MutableStreamDescription();
            streamDescription.SetName(streamName);
            streamDescription.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
            streamDescription.SetFormat(NKikimrSchemeOp::ECdcStreamFormatProto);
            createCdcStreamOp.SetTopicAutoPartitioning(false);

            TString oldStreamName;
            for (const auto& [childName, childId] : sPath.Base()->GetChildren()) {
                if (childName.EndsWith("_continuousBackupImpl")) {
                    TPath child = sPath.Child(childName);
                    if (!child.IsDeleted() && child.IsCdcStream()) {
                        if (context.SS->CdcStreams.contains(childId)) {
                            const auto& streamInfo = context.SS->CdcStreams.at(childId);
                            if (streamInfo->Format == NKikimrSchemeOp::ECdcStreamFormatProto) {
                                oldStreamName = childName;
                            }
                        }
                    }
                }
            }

            NCdc::DoCreateStreamImpl(result, createCdcStreamOp, opId, sPath, false, false);
            desc.MutableCreateSrcCdcStream()->CopyFrom(createCdcStreamOp);

            if (!oldStreamName.empty()) {
                auto* dropOp = desc.MutableDropSrcCdcStream();
                dropOp->SetTableName(item.GetPath());
                dropOp->AddStreamName(oldStreamName);
            }
            
            if (incrBackupEnabled && !omitIndexes) {
                const auto tablePath = sPath;
                
                for (const auto& [childName, childPathId] : tablePath.Base()->GetChildren()) {
                    auto childPath = context.SS->PathsById.at(childPathId);
                    
                    if (childPath->PathType != NKikimrSchemeOp::EPathTypeTableIndex) {
                        continue;
                    }
                    
                    if (childPath->Dropped()) {
                        continue;
                    }

                    if (!IsSupportedIndex(childPathId, context)) continue;
                
                    auto indexPath = TPath::Init(childPathId, context.SS);
                    for (const auto& [implTableName, implTablePathId] : indexPath.Base()->GetChildren()) {
                        auto indexTablePath = indexPath.Child(implTableName);

                        TString oldIndexStreamName;
                        for (const auto& [childNameInIndex, childIdInIndex] : indexTablePath.Base()->GetChildren()) {
                            if (childNameInIndex.EndsWith("_continuousBackupImpl")) {
                                TPath child = indexTablePath.Child(childNameInIndex);
                                if (!child.IsDeleted() && child.IsCdcStream()) {
                                    if (context.SS->CdcStreams.contains(childIdInIndex)) {
                                        const auto& streamInfo = context.SS->CdcStreams.at(childIdInIndex);
                                        if (streamInfo->Format == NKikimrSchemeOp::ECdcStreamFormatProto) {
                                            oldIndexStreamName = childNameInIndex;
                                        }
                                    }
                                }
                            }
                        }

                        NKikimrSchemeOp::TCreateCdcStream indexCdcStreamOp;
                        indexCdcStreamOp.SetTableName(implTableName);
                        auto& indexStreamDescription = *indexCdcStreamOp.MutableStreamDescription();
                        indexStreamDescription.SetName(streamName);
                        indexStreamDescription.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
                        indexStreamDescription.SetFormat(NKikimrSchemeOp::ECdcStreamFormatProto);
                        indexCdcStreamOp.SetTopicAutoPartitioning(false);

                        NCdc::DoCreateStreamImpl(result, indexCdcStreamOp, opId, indexTablePath, false, false);
                        const TString key = TStringBuilder() << childName << '/' << implTableName;
                        (*desc.MutableIndexImplTableCdcStreams())[key].CopyFrom(indexCdcStreamOp);

                        if (!oldIndexStreamName.empty()) {
                            auto& dropOp = (*desc.MutableIndexImplTableDropCdcStreams())[key];
                            dropOp.SetTableName(implTableName);
                            dropOp.AddStreamName(oldIndexStreamName);
                        }
                    }
                }
            }
            
            if (incrBackupEnabled && !omitIndexes) {
                // Also invalidate cache for index impl tables
                for (const auto& [childName, childPathId] : sPath.Base()->GetChildren()) {
                    auto childPath = context.SS->PathsById.at(childPathId);
                    if (childPath->PathType == NKikimrSchemeOp::EPathTypeTableIndex && !childPath->Dropped()
                        && IsSupportedIndex(childPathId, context))
                    {
                        auto indexPath = TPath::Init(childPathId, context.SS);
                        for (const auto& [implTableName, implTablePathId] : indexPath.Base()->GetChildren()) {
                            auto implTablePath = context.SS->PathsById.at(implTablePathId);
                            if (implTablePath->IsTable()) {
                                context.SS->ClearDescribePathCaches(implTablePath);
                                context.OnComplete.PublishToSchemeBoard(opId, implTablePathId);
                            }
                        }
                    }
                }
            }
        }
    }

    if (!CreateConsistentCopyTables(opId, modifyScheme, context, result)) {
        return result;
    }

    if (incrBackupEnabled) {
        for (const auto& item : bc->Description.GetExplicitEntryList().GetEntries()) {
            NKikimrSchemeOp::TCreateCdcStream createCdcStreamOp;
            createCdcStreamOp.SetTableName(item.GetPath());
            auto& streamDescription = *createCdcStreamOp.MutableStreamDescription();
            streamDescription.SetName(streamName);
            streamDescription.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
            streamDescription.SetFormat(NKikimrSchemeOp::ECdcStreamFormatProto);
            createCdcStreamOp.SetTopicAutoPartitioning(false);

            const auto sPath = TPath::Resolve(item.GetPath(), context.SS);
            
            {
                auto checks = sPath.Check();
                checks
                    .IsResolved()
                    .NotDeleted()
                    .IsTable();
                
                if (!checks) {
                    result = {CreateReject(opId, checks.GetStatus(), checks.GetError())};
                    return result;
                }
            }
            
            auto table = context.SS->Tables.at(sPath.Base()->PathId);

            TVector<TString> boundaries;
            const auto& partitions = table->GetPartitions();
            boundaries.reserve(partitions.size() - 1);

            for (ui32 i = 0; i < partitions.size(); ++i) {
                const auto* partition = partitions.at(i);
                if (i != partitions.size() - 1) {
                    boundaries.push_back(partition->EndOfRange);
                }
            }

            const auto streamPath = sPath.Child(streamName);

            NCdc::DoCreatePqPart(result, createCdcStreamOp, opId, streamPath, streamName, table, boundaries, false);
        }

        if (incrBackupEnabled && !omitIndexes) {
            for (const auto& item : bc->Description.GetExplicitEntryList().GetEntries()) {
                const auto tablePath = TPath::Resolve(item.GetPath(), context.SS);
                
                // Iterate through table's children to find indexes
                for (const auto& [childName, childPathId] : tablePath.Base()->GetChildren()) {
                    auto childPath = context.SS->PathsById.at(childPathId);
                    
                    // Skip non-index children (CDC streams, etc.)
                    if (childPath->PathType != NKikimrSchemeOp::EPathTypeTableIndex) {
                        continue;
                    }
                    
                    // Skip deleted indexes
                    if (childPath->Dropped()) {
                        continue;
                    }
                    
                    if (!IsSupportedIndex(childPathId, context)) continue;
                
                    // Get index implementation tables
                    auto indexPath = TPath::Init(childPathId, context.SS);
                    for (const auto& [implTableName, implTablePathId] : indexPath.Base()->GetChildren()) {

                        auto indexTablePath = indexPath.Child(implTableName);
                        auto indexTable = context.SS->Tables.at(implTablePathId);

                        NKikimrSchemeOp::TCreateCdcStream indexCdcStreamOp;
                        indexCdcStreamOp.SetTableName(implTableName);
                        auto& indexStreamDescription = *indexCdcStreamOp.MutableStreamDescription();
                        indexStreamDescription.SetName(streamName);
                        indexStreamDescription.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
                        indexStreamDescription.SetFormat(NKikimrSchemeOp::ECdcStreamFormatProto);
                        indexCdcStreamOp.SetTopicAutoPartitioning(false);

                        TVector<TString> indexBoundaries;
                        const auto& indexPartitions = indexTable->GetPartitions();
                        indexBoundaries.reserve(indexPartitions.size() - 1);
                        for (ui32 i = 0; i < indexPartitions.size(); ++i) {
                            const auto* partition = indexPartitions.at(i);
                            if (i != indexPartitions.size() - 1) {
                                indexBoundaries.push_back(partition->EndOfRange);
                            }
                        }

                        const auto indexStreamPath = indexTablePath.Child(streamName);
                        NCdc::DoCreatePqPart(result, indexCdcStreamOp, opId, indexStreamPath, streamName, indexTable, indexBoundaries, false);
                    }
                }
            }
        }
    }

    return result;
}

} // namespace NKikimr::NSchemeShard
