#include "schemeshard__operation.h"

#include "schemeshard__dispatch_op.h"
#include "schemeshard__op_traits.h"
#include "schemeshard__operation_db_changes.h"
#include "schemeshard__operation_memory_changes.h"
#include "schemeshard__operation_part.h"
#include "schemeshard__operation_side_effects.h"
#include "schemeshard_audit_log.h"
#include "schemeshard_impl.h"
#include "schemeshard_operation_factory.h"
#include "schemeshard_operation_registry.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>
#include <ydb/core/tx/schemeshard/generated/dispatch_op.h>
#include <ydb/core/tx/schemeshard/schemeshard_pq_helpers.h>
#include <ydb/core/test_tablet/events.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/protobuf_printer/security_printer.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

using namespace NTabletFlatExecutor;

std::tuple<TMaybe<NACLib::TUserToken>, bool> ParseUserToken(const TString& tokenStr) {
    TMaybe<NACLib::TUserToken> result;
    bool parseError = false;

    if (!tokenStr.empty()) {
        NACLibProto::TUserToken tokenPb;
        if (tokenPb.ParseFromString(tokenStr)) {
            result = NACLib::TUserToken(tokenPb);
        } else {
            parseError = true;
        }
    }

    return std::make_tuple(result, parseError);
}

TString FormatSourceLocationInfo(const NKikimr::NCompat::TSourceLocation& location) {
    TString locationInfo = "";
    if (const char* fileName = location.file_name(); fileName && *fileName && location.line() > 0) {
        locationInfo = TStringBuilder() << " (GetDB first called at " << fileName << ":" << location.line() << ")";
    }
    return locationInfo;
}

struct TSchemeShard::TTxOperationProposeCancelTx: public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TEvSchemeShard::TEvCancelTx::TPtr Ev;

    TSideEffects OnComplete;
    TMemoryChanges MemChanges;
    TStorageChanges DbChanges;

    TTxOperationProposeCancelTx(TSchemeShard* self, TEvSchemeShard::TEvCancelTx::TPtr ev)
        : TBase(self)
        , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_CANCEL_BACKUP_IMPL; }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override {
        const auto& record = Ev->Get()->Record;

        YDB_LOG_DEBUG_CTX(ctx, "TTxOperationProposeCancelTx Execute",
            {"message", record.ShortDebugString()},
            {"schemeshard", Self->TabletID()},
        );

        txc.DB.NoMoreReadsForTx();

        ISubOperation::TPtr part = CreateTxCancelTx(Ev);
        TProposeContext context{Self, txc, ctx, OnComplete, MemChanges, DbChanges};
        auto fakeResponse = part->Propose(TString(), context);
        Y_UNUSED(fakeResponse);

        OnComplete.ApplyOnExecute(Self, txc, ctx);
        DbChanges.Apply(Self, txc, ctx);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxOperationProposeCancelTx Complete",
            {"schemeshard", Self->TabletID()},
        );

        OnComplete.ApplyOnComplete(Self, ctx);
    }
};

bool TSchemeShard::ProcessOperationParts(
    const TVector<ISubOperation::TPtr>& parts,
    const TTxId& txId,
    const NKikimrScheme::TEvModifySchemeTransaction& record,
    bool prevProposeUndoSafe,
    TOperation::TPtr& operation,
    THolder<TEvSchemeShard::TEvModifySchemeTransactionResult>& response,
    TProposeContext& context)
{
    auto selfId = TabletID();
    const TString owner = record.GetOwner().empty() ? BUILTIN_ACL_ROOT : record.GetOwner();

    if (parts.size() > 1) {
        // allow altering impl index tables as part of consistent operation
        context.IsAllowedPrivateTables = true;

        // Suboperations with RequiresSinglePartTransaction have undo-unsafe
        // Propose: on a failed propose in a multi-part transaction the already
        // accepted parts could not be reverted. Forbid them here, at ignite time.
        for (const auto& part : parts) {
            Y_VERIFY_S(!DispatchOp(part->GetModifyScheme(), [](auto traits) { return traits.RequiresSinglePartTransaction; }),
                "IgniteOperation, single-part direct-write suboperation in a multi-part transaction"
                    << ", subop: " << part->Name()
                    << ", subopType: " << NKikimrSchemeOp::EOperationType_Name(part->GetModifyScheme().GetOperationType())
                    << ", total subops count: " << parts.size()
                    << ", txId: " << txId
                    << ", schemeshard: " << selfId
            );
        }
    }

    for (auto& part : parts) {
        TString errStr;
        if (!context.SS->CheckInFlightLimit(part->GetModifyScheme().GetOperationType(), errStr)) {
            response.Reset(new TEvSchemeShard::TEvModifySchemeTransactionResult(NKikimrScheme::StatusResourceExhausted, ui64(txId), selfId));
            response->SetError(NKikimrScheme::StatusResourceExhausted, errStr);

        } else {
            YDB_LOG_CREATE_CONTEXT(
                {"subopId", part->GetId()},
                {"subop", part->Name()},
                {"subopPhase", "Propose"},
                {"schemeshard", TabletID()},
            );
            response = part->Propose(owner, context);
        }

        Y_ABORT_UNLESS(response);

        YDB_LOG_NOTICE_CTX(context.Ctx, "IgniteOperation, suboperation proposed",
            {"subopId", part->GetId()},
            {"subop", part->Name()},
            {"status", NKikimrScheme::EStatus_Name(response->Record.GetStatus())},
            {"reason", response->Record.GetReason()},
            {"schemeshard", TabletID()},
        );

        if (response->IsDone()) {
            operation->AddPart(part); //at ApplyOnExecute parts is erased
            context.OnComplete.DoneOperation(part->GetId()); //mark it here by self for sure
        } else if (response->IsConditionalAccepted()) {
            //happens on retries, we answer like AlreadyExist or StatusSuccess with error message and do nothing in operation
            operation->AddPart(part); //at ApplyOnExecute parts is erased
            context.OnComplete.DoneOperation(part->GetId()); //mark it here by self for sure
        } else if (response->IsAccepted()) {
            operation->AddPart(part);
            //context.OnComplete.ActivateTx(partOpId) ///TODO maybe it is good idea
        } else {
            if (!operation->Parts.empty()) {
                YDB_LOG_NOTICE_CTX(context.Ctx, "IgniteOperation, suboperation propose failed, abort operation",
                    {"subopId", part->GetId()},
                    {"subop", part->Name()},
                    {"status", NKikimrScheme::EStatus_Name(response->Record.GetStatus())},
                    {"reason", response->Record.GetReason()},
                    {"acceptedSubopsCount", operation->Parts.size()},
                    {"totalSubopsCount", parts.size()},
                    {"modifySchemeTx", SecureDebugString(record)},
                );
            }

            auto firstGetDbLocation = context.GetFirstGetDbLocation();
            TString locationInfo = FormatSourceLocationInfo(firstGetDbLocation);

            // A single-part direct-write suboperation failing its own propose
            // is a documented exception: the transaction aborts with zero
            // accepted parts and the direct writes are rolled back by the txc.
            const bool singlePartDirectWrite =
                parts.size() == 1
                && DispatchOp(part->GetModifyScheme(), [](auto traits) { return traits.RequiresSinglePartTransaction; });

            if (!singlePartDirectWrite) {
                Y_VERIFY_S(context.IsUndoChangesSafe(),
                    "IgniteOperation, operation is aborting, changes made by subop proposes should be reverted"
                        << ", but context.IsUndoChangesSafe is false, which means some direct writes have been done"
                        << ", accepted subops count: " << operation->Parts.size()
                        << ", total subops count: " << parts.size()
                        << ", txId: " << txId
                        << ", failed subop: " << operation->GetTxId()
                        << ", failed subop status: " << NKikimrScheme::EStatus_Name(response->Record.GetStatus())
                        << ", fail reason: " << response->Record.GetReason()
                        << ", first GetDB called at: " << locationInfo
                        << ", modifyScheme tx: " << SecureDebugString(record)
                        << ", schemeshard:  " << selfId
                );
            }

            AbortOperationPropose(txId, context);

            return false;
        }

        // Check suboperations for undo safety. Log first unsafe suboperation in the schema transaction.
        // Single-part direct-write suboperations are a documented exception, do not warn about them.
        if (prevProposeUndoSafe && !context.IsUndoChangesSafe()
            && !DispatchOp(part->GetModifyScheme(), [](auto traits) { return traits.RequiresSinglePartTransaction; }))
        {
            prevProposeUndoSafe = false;

            auto firstGetDbLocation = context.GetFirstGetDbLocation();
            TString locationInfo = FormatSourceLocationInfo(firstGetDbLocation);

            YDB_LOG_WARN_CTX(context.Ctx, "IgniteOperation, suboperation propose ok, but propose itself was undo unsafe",
                {"subopType", NKikimrSchemeOp::EOperationType_Name(part->GetModifyScheme().GetOperationType())},
                {"firstGetDBLocation", locationInfo},
            );
        }
    }

    return true;
}

namespace {

bool IsAsyncReplicationFeed(const NKikimrSchemeOp::TCdcStreamDescription& desc) {
    return AnyOf(desc.GetUserAttributes(), [](const auto& attr) {
        return attr.GetKey() == ATTR_ASYNC_REPLICATION;
    });
}

bool IsAsyncReplicationFeed(const TPath& path) {
    return path.IsResolved()
        && path.Base()->PathType == NKikimrSchemeOp::EPathTypeCdcStream
        && path.Base()->UserAttrs->Attrs.contains(ATTR_ASYNC_REPLICATION);
}

// The replication controller's own changefeed operations, which it issues over the public API
// with the replication's credentials. The topic side exempts the same marker when reading and
// committing, in TReadInitAndAuthActor.
bool IsAsyncReplicationOperation(const NKikimrSchemeOp::TModifyScheme& tx, TSchemeShard* ss) {
    const auto workingDir = TPath::Resolve(tx.GetWorkingDir(), ss);
    switch (tx.GetOperationType()) {
    case NKikimrSchemeOp::ESchemeOpCreateCdcStream:
        return IsAsyncReplicationFeed(tx.GetCreateCdcStream().GetStreamDescription());
    case NKikimrSchemeOp::ESchemeOpAlterCdcStream: {
        const auto& op = tx.GetAlterCdcStream();
        return IsAsyncReplicationFeed(workingDir.Child(op.GetTableName()).Child(op.GetStreamName()));
    }
    case NKikimrSchemeOp::ESchemeOpDropCdcStream: {
        const auto& op = tx.GetDropCdcStream();
        const auto table = workingDir.Child(op.GetTableName());
        return op.StreamNameSize() && AllOf(op.GetStreamName(), [&table](const auto& name) {
            return IsAsyncReplicationFeed(table.Child(name));
        });
    }
    case NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup: {
        // The feed's topic lives under the feed itself. Resolve it the way TAlterPQ::Propose
        // does -- a PathId decides the target and the working dir is then ignored.
        const auto& op = tx.GetAlterPersQueueGroup();
        if (!op.HasName() && !op.HasPathId()) {
            return false;
        }
        const auto topic = op.HasPathId()
            ? TPath::Init(ss->MakeLocalId(op.GetPathId()), ss)
            : workingDir.Child(op.GetName());
        return IsAsyncReplicationFeed(topic.Parent());
    }
    default:
        return false;
    }
}

bool IsCompletedDatabaseFreeze(const TPath& path, const TSchemeShard& ss) {
    if (!path.IsResolved() || path->Dropped()) {
        return false;
    }
    const auto* freeze = ss.DatabaseFreezeStates.FindPtr(path.GetPathIdForDomain());
    return freeze && freeze->GetFreeze() && freeze->GetReady()
        && freeze->GetStatus() == Ydb::StatusIds::SUCCESS;
}

bool IsSwitchoverTarget(const TPath& path, const NKikimrProto::TPathID& owner, TSchemeShard& ss) {
    const auto ownerPath = TPath::Init(TPathId::FromProto(owner), &ss);
    if (!ownerPath.IsResolved() || ownerPath->Dropped() || ownerPath->PlannedToDrop()
        || ownerPath.GetPathIdForDomain() != path.GetPathIdForDomain())
    {
        return false;
    }

    const auto* replication = ss.Replications.FindPtr(ownerPath->PathId);
    if (!replication || (*replication)->Description.GetConfig().GetBootstrap()
        != NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER)
    {
        return false;
    }

    const auto targetPath = path->IsTable() && path.IsInsideTableIndexPath() ? path.Parent().Parent() : path;
    return AnyOf((*replication)->Description.GetConfig().GetSpecific().GetTargets(), [&](const auto& target) {
        const auto mapping = TPath::Resolve(target.GetDstPath(), &ss);
        if (!mapping.IsResolved() || mapping->Dropped() || mapping.GetPathIdForDomain() != path.GetPathIdForDomain()) {
            return false;
        }
        // A mapping can name a single object or a directory containing several tables.
        return mapping->PathId == targetPath->PathId
            || ((mapping->IsDirectory() || mapping->IsDomainRoot())
                && targetPath.PathString().StartsWith(mapping.PathString() + '/'));
    });
}

bool IsReplicationConsumerRemoval(const NKikimrPQ::TPQTabletConfig& before, const NKikimrPQ::TPQTabletConfig& after) {
    if (before.ConsumersSize() != after.ConsumersSize() + 1) {
        return false;
    }

    auto expected = before;
    const auto removed = FindIfPtr(before.GetConsumers(), [&](const auto& consumer) {
        return !AnyOf(after.GetConsumers(), [&](const auto& remaining) {
            return remaining.GetName() == consumer.GetName();
        });
    });
    if (!removed || removed->GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
        return false;
    }

    EraseIf(*expected.MutableConsumers(), [&](const auto& consumer) {
        return consumer.GetName() == removed->GetName();
    });
    EraseIf(*expected.MutablePartitionConfig()->MutableReadQuota(), [&](const auto& quota) {
        return quota.GetClientId() == removed->GetName();
    });
    // The topic RPC omits these unchanged partition keys from its alter.
    expected.ClearPartitionKeySchema();
    return google::protobuf::util::MessageDifferencer::Equals(expected, after);
}

bool IsSwitchoverAttachment(const TTxTransaction& tx) {
    if (!tx.GetInternal()) {
        return false;
    }

    switch (tx.GetOperationType()) {
    case NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup:
        return tx.HasExpectedReplicationOwnerPathId()
            && tx.GetAlterPersQueueGroup().GetPQTabletConfig().GetPartitionConfig().HasMirrorFrom();
    case NKikimrSchemeOp::ESchemeOpAlterTable: {
        const auto& config = tx.GetAlterTable().GetReplicationConfig();
        return tx.HasExpectedReplicationOwnerPathId()
            && config.GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
            && config.GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTED;
    }
    default:
        return false;
    }
}

bool TakeReplicationSourceCleanupMarker(TTxTransaction& tx, const TProposeContext& context) {
    if (!tx.GetInternal() || !context.UserToken) {
        return false;
    }

    switch (tx.GetOperationType()) {
    case NKikimrSchemeOp::ESchemeOpDropCdcStream:
        break;
    case NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup:
        // Import uses an internal ALTER on the topic under the changefeed.
        if (tx.HasExpectedReplicationOwnerPathId() || TPath::Resolve(tx.GetWorkingDir(), context.SS).IsCdcStream()) {
            return false;
        }
        break;
    default:
        return false;
    }

    // The RPC uses Internal to carry cleanup intent. The rest of SchemeShard
    // must process this as an ordinary authenticated DDL request.
    tx.ClearInternal();
    return true;
}

bool CanRunReplicationOperationWhileFrozen(const TTxTransaction& tx, TProposeContext& context, bool sourceCleanup) {
    auto& ss = *context.SS;
    const auto workingDir = TPath::Resolve(tx.GetWorkingDir(), &ss);
    const auto* appData = AppData(context.Ctx);
    const bool clusterAdmin = context.UserToken && !appData->AdministrationAllowedSIDs.empty()
        && IsAdministrator(appData, context.UserToken.Get());
    const bool fromController = tx.GetInternal() && !context.UserToken;

    switch (tx.GetOperationType()) {
    case NKikimrSchemeOp::ESchemeOpCreateReplication:
        return clusterAdmin && IsCompletedDatabaseFreeze(workingDir, ss)
            && !tx.GetReplication().GetName().Contains('/')
            && tx.GetReplication().GetConfig().GetBootstrap()
                == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_SWITCHOVER;

    case NKikimrSchemeOp::ESchemeOpDropCdcStream: {
        const auto& drop = tx.GetDropCdcStream();
        const auto table = workingDir.Child(drop.GetTableName());
        return sourceCleanup && drop.StreamNameSize() == 1
            && IsCompletedDatabaseFreeze(table, ss) && IsAsyncReplicationOperation(tx, &ss);
    }

    case NKikimrSchemeOp::ESchemeOpAlterTable: {
        const auto& alter = tx.GetAlterTable();
        if (!fromController || !alter.HasPathId() || !alter.HasReplicationConfig()) {
            return false;
        }
        auto other = alter;
        other.ClearPathId();
        other.ClearReplicationConfig();
        const auto table = TPath::Init(TPathId::FromProto(alter.GetPathId()), &ss);
        const auto& config = alter.GetReplicationConfig();
        using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
        return other.ByteSizeLong() == 0 && IsCompletedDatabaseFreeze(table, ss) && table->IsTable()
            && config.GetMode() == TConfig::REPLICATION_MODE_READ_ONLY
            && config.GetImportState() == TConfig::IMPORTED && config.HasOwnerPathId()
            && tx.HasExpectedReplicationOwnerPathId()
            && TPathId::FromProto(config.GetOwnerPathId()) == TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId())
            && IsSwitchoverTarget(table, config.GetOwnerPathId(), ss);
    }

    case NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup: {
        const auto& alter = tx.GetAlterPersQueueGroup();
        const auto topic = alter.HasPathId()
            ? TPath::Init(ss.MakeLocalId(alter.GetPathId()), &ss)
            : workingDir.Child(alter.GetName());
        if ((!sourceCleanup && !fromController) || !IsCompletedDatabaseFreeze(topic, ss)
            || !topic->IsPQGroup() || topic.Parent().IsCdcStream())
        {
            return false;
        }
        const auto& config = alter.GetPQTabletConfig();
        if (fromController && tx.HasExpectedReplicationOwnerPathId()) {
            const auto& partition = config.GetPartitionConfig();
            return partition.HasMirrorFrom() && !config.GetReplicationSourceConsumer().empty()
                && partition.GetMirrorFrom().GetConsumer() == config.GetReplicationSourceConsumer()
                && IsSwitchoverTarget(topic, tx.GetExpectedReplicationOwnerPathId(), ss);
        }
        return sourceCleanup && IsReplicationConsumerRemoval(ss.Topics.at(topic->PathId)->GetTabletConfig(), config);
    }

    default:
        return false;
    }
}

} // anonymous namespace

THolder<TEvSchemeShard::TEvModifySchemeTransactionResult> TSchemeShard::IgniteOperation(TEvSchemeShard::TEvModifySchemeTransaction& request, TProposeContext& context) {
    using namespace NGenerated;
    THolder<TEvSchemeShard::TEvModifySchemeTransactionResult> response = nullptr;

    auto selfId = SelfTabletId();
    auto& record = request.Record;
    auto txId = TTxId(record.GetTxId());

    if (Operations.contains(txId)) {
        response.Reset(new TEvSchemeShard::TEvModifySchemeTransactionResult(NKikimrScheme::StatusAccepted, ui64(txId), ui64(selfId)));
        response->SetError(NKikimrScheme::StatusAccepted, "An operation with the same txId is already in flight. This should not happen. Note that the transaction body is not guaranteed to be identical — StatusAccepted is simply returned for retries.");
        return response;
    }

    if (!AppData(context.Ctx)->FeatureFlags.GetEnableClientModifications()
        && context.UserToken
        && !context.UserToken->IsSystemUser()
        && !IsAdministrator(AppData(context.Ctx), context.UserToken.Get())
        && !(record.TransactionSize() && AllOf(record.GetTransaction(), [this](const auto& tx) {
            return IsAsyncReplicationOperation(tx, this);
        })))
    {
        return MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusPreconditionFailed, ui64(txId), ui64(selfId),
            "Client schema modifications are disabled for non-administrators");
    }

    TOperation::TPtr operation = new TOperation(txId);

    for (auto& transaction : *record.MutableTransaction()) {
        const bool sourceCleanup = TakeReplicationSourceCleanupMarker(transaction, context);
        const bool blocked = [&] {
            if (IsSwitchoverAttachment(transaction)) {
                // These are newly admitted operations, not continuations of a pre-freeze transaction.
                auto proposal = transaction;
                proposal.ClearInternal();
                return IsDatabaseFreezeBlocking(proposal);
            }
            return IsDatabaseFreezeBlocking(transaction);
        }();
        if (blocked && !(record.TransactionSize() == 1
            && CanRunReplicationOperationWhileFrozen(transaction, context, sourceCleanup)))
        {
            return MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
                NKikimrScheme::StatusPreconditionFailed, ui64(txId), ui64(selfId), "Database is frozen for schema changes");
        }
        auto quotaResult = operation->ConsumeQuota(transaction, context);
        if (quotaResult.Status != NKikimrScheme::StatusSuccess) {
            response.Reset(new TEvSchemeShard::TEvModifySchemeTransactionResult(quotaResult.Status, ui64(txId), ui64(selfId)));
            response->SetError(quotaResult.Status, quotaResult.Reason);
            return response;
        }
    }

    if (record.HasFailOnExist()) {
        // inherit FailOnExist from TEvModifySchemeTransaction into TModifyScheme
        for (auto& transaction : *record.MutableTransaction()) {
            if (!transaction.HasFailOnExist()) {
                transaction.SetFailOnExist(record.GetFailOnExist());
            }
        }
    }

    //

    TVector<TTxTransaction> rewrittenTransactions;

    // # Phase Zero
    // Rewrites transactions.
    // It may fill or clear particular fields based on some runtime SS state.

    for (auto tx : record.GetTransaction()) {
        if (DispatchOp(tx, [&](auto traits) { return traits.NeedRewrite && !Rewrite(traits, tx); })) {
            response.Reset(new TEvSchemeShard::TEvModifySchemeTransactionResult(NKikimrScheme::StatusPreconditionFailed, ui64(txId), ui64(selfId)));
            response->SetError(NKikimrScheme::StatusPreconditionFailed, "Invalid schema rewrite rule.");
            return response;
        }

        rewrittenTransactions.push_back(std::move(tx));
    }

    //

    TVector<TTxTransaction> transactions;
    TVector<TTxTransaction> generatedTransactions;

    // # Phase One
    // Generate MkDir transactions based on object name.

    for (const auto& transaction : rewrittenTransactions) {
        auto splitResult = operation->SplitIntoTransactions(transaction, context);
        if (splitResult.Status != NKikimrScheme::StatusSuccess) {
            response.Reset(new TEvSchemeShard::TEvModifySchemeTransactionResult(splitResult.Status, ui64(txId), ui64(selfId)));
            response->SetError(splitResult.Status, splitResult.Reason);
            return response;
        }

        std::move(splitResult.Transactions.begin(), splitResult.Transactions.end(), std::back_inserter(generatedTransactions));
        if (splitResult.Transaction) {
            transactions.push_back(*splitResult.Transaction);
        }
    }

    //

    Operations[txId] = operation; //record is erased at ApplyOnExecute if all parts are done at propose
    bool prevProposeUndoSafe = true;

    // # Phase Two
    // For generated MkDirs parts are constructed and proposed.
    // It is done to simplify checks in dependent (splitted) transactions

    for (const auto& transaction : generatedTransactions) {
        auto parts = operation->ConstructParts(transaction, context);
        operation->PreparedParts += parts.size();

        if (!ProcessOperationParts(parts, txId, record, prevProposeUndoSafe, operation, response, context)) {
            return response;
        }
    }

    // # Phase Three
    // For all initial transactions parts are constructed and proposed

    for (const auto& transaction : transactions) {
        auto parts = operation->ConstructParts(transaction, context);
        operation->PreparedParts += parts.size();

        if (!ProcessOperationParts(parts, txId, record, prevProposeUndoSafe, operation, response, context)) {
            return response;
        }
    }

    for (const auto& transaction : record.GetTransaction()) {
        switch (transaction.GetOperationType()) {
            case NKikimrSchemeOp::ESchemeOpBackupBackupCollection:
            case NKikimrSchemeOp::ESchemeOpBackupIncrementalBackupCollection:
            case NKikimrSchemeOp::ESchemeOpRestoreBackupCollection:
                response->Record.SetOperationId(ToString(ui64(txId)));
                break;
            default:
                break;
        }
    }

    return response;
}

void TSchemeShard::AbortOperationPropose(const TTxId txId, TProposeContext& context) {
    Y_ABORT_UNLESS(Operations.contains(txId));
    TOperation::TPtr operation = Operations.at(txId);

    // Drop operation side effects, undo memory changes
    // (Local db changes were already applied)
    context.OnComplete = {};
    context.DbChanges = {};

    for (auto& i : operation->Parts) {
        YDB_LOG_CREATE_CONTEXT(
            {"subopId", i->GetId()},
            {"subop", i->Name()},
            {"subopPhase", "AbortPropose"},
            {"schemeshard", TabletID()},
        );
        i->AbortPropose(context);
    }

    context.MemChanges.UnDo(context.SS);

    // Propose-time abort runs before publication (which happens post-plan), so
    // no publication refs should exist yet and UnDo owns the counter rollback.
    Y_VERIFY_DEBUG_S(operation->Publications.empty(),
        "unexpected publication refs on propose abort, tx: " << txId);

    // And remove aborted operation from existence
    Operations.erase(txId);
}

void AbortOperation(TProposeContext& context, const TTxId txId, const TString& reason) {
    YDB_LOG_ERROR_CTX(context.Ctx, "TTxOperationPropose Execute: operation rejected and changes reverted",
        {"txId", txId},
        {"reason", reason},
        {"schemeshard", context.SS->SelfTabletId()},
    );

    context.GetTxc().DB.RollbackChanges();
    context.SS->AbortOperationPropose(txId, context);
}

bool IsCommitRedoSizeOverLimit(TString* reason, TOperationContext& context) {
    // MaxCommitRedoMB is the ICB control shared with NTabletFlatExecutor::TExecutor.
    // We subtract from MaxCommitRedoMB additional 1MB for anything extra
    // that executor/tablet may (or may not) add under the hood
    const ui64 limitBytes = (context.SS->MaxCommitRedoMB - 1) << 20;  // MB to bytes
    const ui64 commitRedoBytes = context.GetTxc().DB.GetCommitRedoBytes();
    if (commitRedoBytes >= limitBytes) {
        *reason = TStringBuilder()
            << "local tx commit redo size generated by IgniteOperation() is more than allowed limit: "
            << "commit redo size " << commitRedoBytes
            << ", limit " << limitBytes
            << ", excess " << (commitRedoBytes - limitBytes)
        ;
        return true;
    }
    return false;
}

struct TSchemeShard::TTxOperationPropose: public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    using TBase = NTabletFlatExecutor::TTransactionBase<TSchemeShard>;

    TEvSchemeShard::TEvModifySchemeTransaction::TPtr Request;
    THolder<TEvSchemeShard::TEvModifySchemeTransactionResult> Response = nullptr;

    TString PeerName;
    TString UserSID;
    TString SanitizedToken;

    TSideEffects OnComplete;

    TTxOperationPropose(TSchemeShard* self, TEvSchemeShard::TEvModifySchemeTransaction::TPtr request)
        : TBase(self)
        , Request(request)
    {}

    TTxType GetTxType() const override { return TXTYPE_PROPOSE; }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override {
        TTabletId selfId = Self->SelfTabletId();
        auto txId = TTxId(Request->Get()->Record.GetTxId());

        YDB_LOG_DEBUG_CTX(ctx, "TTxOperationPropose Execute",
            {"message", SecureDebugString(Request->Get()->Record)},
            {"schemeshard", selfId},
        );

        txc.DB.NoMoreReadsForTx();

        auto [userToken, tokenParseError] = ParseUserToken(Request->Get()->Record.GetUserToken());
        if (tokenParseError) {
            Response = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(NKikimrScheme::StatusInvalidParameter, ui64(txId), ui64(selfId), "Failed to parse user token");
            return true;
        }
        const auto& record = Request->Get()->Record;
        if (userToken) {
            UserSID = userToken->GetUserSID();
            SanitizedToken = userToken->GetSanitizedToken();
        } else {
            UserSID = record.GetUserSID();
            SanitizedToken = record.GetSanitizedToken();
        }
        PeerName = record.GetPeerName();

        TMemoryChanges memChanges;
        TStorageChanges dbChanges;
        TProposeContext context{Self, txc, ctx, OnComplete, memChanges, dbChanges, std::move(userToken)};
        context.PeerName = PeerName;

        //NOTE: Successful IgniteOperation will leave created operation in Self->Operations and accumulated changes in the context.
        // Unsuccessful IgniteOperation will leave no operation and context will also be clean.
        Response = Self->IgniteOperation(*Request->Get(), context);

        //NOTE: Successfully created operation also must be checked for the size of this local tx.
        //
        // Limitation on a commit redo size of local transactions is imposed at the tablet executor level
        // (See ydb/core/tablet_flat/flat_executor.cpp, NTabletFlatExecutor::TExecutor::ExecuteTransaction()).
        // And a tablet violating that limit is considered broken and will be stopped unconditionally and immediately.
        //
        // So even if operation was ignited successfully, it's local tx size still must be checked
        // as a precaution measure to avoid infinite loop of schemeshard restarting, attempting to propose
        // persisted operation again, hitting commit redo size limit and restarting again.
        //
        // On unsuccessful check, local tx should be rolled back, operation should be rejected and
        // all accumulated changes dropped or reverted.
        //

        // Actually build commit redo (dbChanges could be empty)
        dbChanges.Apply(Self, txc, ctx);

        if (Self->Operations.contains(txId)) {
            Y_ABORT_UNLESS(Response->IsDone() || Response->IsAccepted() || Response->IsConditionalAccepted());

            // Check local tx commit redo size
            TString reason;
            if (IsCommitRedoSizeOverLimit(&reason, context)) {
                Response = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(NKikimrScheme::StatusSchemeError, ui64(txId), ui64(selfId), reason);

                AbortOperation(context, txId, reason);

                if (!context.IsUndoChangesSafe()) {
                    YDB_LOG_ERROR_CTX(context.Ctx, "TTxOperationPropose Execute: operation should be rejected but IsUndoChangesSafe is false",
                        {"txId", txId},
                        {"message", SecureDebugString(Request->Get()->Record)},
                        {"schemeshard", context.SS->SelfTabletId()},
                    );
                }
            }
        }

        // Apply accumulated changes (changes could be empty)
        OnComplete.ApplyOnExecute(Self, txc, ctx);

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_ABORT_UNLESS(Response);

        const auto& record = Request->Get()->Record;
        const auto txId = TTxId(record.GetTxId());

        YDB_LOG_DEBUG_CTX(ctx, "TTxOperationPropose Complete",
            {"txId", txId},
            {"response", Response->Record.ShortDebugString()},
            {"schemeshard", Self->TabletID()},
        );

        AuditLogModifySchemeTransaction(record, Response->Record, Self, PeerName, UserSID, SanitizedToken);
        SendTopicCloudEventIfNeeded(record, Response->Record, Self, PeerName, UserSID);

        //NOTE: Double audit output into the common log as a way to ease
        // transition to a new auditlog stream.
        // Should be removed when no longer needed.
        AuditLogModifySchemeTransactionDeprecated(record, Response->Record, Self, UserSID);

        const TActorId sender = Request->Sender;
        const ui64 cookie = Request->Cookie;
        ctx.Send(sender, Response.Release(), 0, cookie);

        OnComplete.ApplyOnComplete(Self, ctx);
    }

};

struct TSchemeShard::TTxOperationProgress: public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TOperationId OpId;
    TSideEffects OnComplete;
    TMemoryChanges MemChanges;
    TStorageChanges DbChanges;

    TTxOperationProgress(TSchemeShard* self, TOperationId id)
        : TBase(self)
        , OpId(id)
    {}

    TTxType GetTxType() const override { return TXTYPE_PROGRESS_OP; }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "TTxOperationProgress Execute",
            {"subopId", OpId},
            {"schemeshard", Self->TabletID()},
        );

        if (!Self->Operations.contains(OpId.GetTxId())) {
            YDB_LOG_WARN_CTX(ctx, "TTxOperationProgress Execute: unknown txId",
                {"txId", OpId.GetTxId()},
            );
            return true;
        }

        TOperation::TPtr operation = Self->Operations.at(OpId.GetTxId());
        if (operation->DoneParts.contains(OpId.GetSubTxId())) {
            YDB_LOG_INFO_CTX(ctx, "TTxOperationProgress Execute: operation already done",
                {"subopId", OpId},
                {"schemeshard", Self->TabletID()},
            );
            return true;
        }

        ISubOperation::TPtr part = operation->Parts.at(ui64(OpId.GetSubTxId()));

        TOperationContext context{Self, txc, ctx, OnComplete, DbChanges};

        {
            YDB_LOG_CREATE_CONTEXT(
                {"subopId", OpId},
                {"subop", part->Name()},
                {"subopPhase", "Run"},
                {"subopState", part->CurrentStateName()},
                {"subopStatePhase", "ProgressState"},
                {"schemeshard", Self->TabletID()},
            );
            part->ProgressState(context);
        }

        OnComplete.ApplyOnExecute(Self, txc, ctx);
        DbChanges.Apply(Self, txc, ctx);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        OnComplete.ApplyOnComplete(Self, ctx);
    }
};


//NOTE: There is certain time frame between initial event handling at TSchemeShard::Handle(*)
// and actual event processing at TTxOperationReply*::Execute() method.
// While TSchemeShard::Handle() tries to determine suboperation/operation part it should
// route event processing to, TTxOperationReply*::Execute() checks if those operation
// and suboperation are still exist and active.
// And it is perfectly ok if (sub)operation will manage to change their state within that
// time frame between TSchemeShard::Handle(*) and TTxOperationReply*::Execute().
// And it is generally ok if in that situation TTxOperationReply*::Execute() will skip
// to do anything with an incoming event.
//
// Generally, but not in all cases.
//
// There could be communication patterns that require other party to receive reaction
// from schemeshard (ack or reply) unconditionally, no matter what, possibly out-of-scope
// of any (sub)operation that initiated communication in the first place.
//
// Right now there is the case with DataShard's TEvDataShard::TEvSchemaChanged event.
// See below.
//
template <class TEvType>
void OutOfScopeEventHandler(const typename TEvType::TPtr&, TOperationContext&) {
    // Do nothing by default
}

// DataShard should receive reply on any single TEvDataShard::TEvSchemaChanged it will send
// to schemeshard even if that particular DataShard goes offline and back online right at
// perfect peculiar moments during (sub)operations.
// Not serving reply to a TEvDataShard::TEvSchemaChanged will leave Datashard
// in some transitional state which, for example, will prevent it from being stopped
// and deleted until schemeshard or datashard restart.
//
template <>
void OutOfScopeEventHandler<TEvDataShard::TEvSchemaChanged>(const TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) {
    const auto txId = ev->Get()->Record.GetTxId();
    YDB_LOG_DEBUG_CTX(context.Ctx,
        TStringBuilder() << "TTxOperationReply<" << ev->GetTypeName() << "> execute: send out-of-scope reply",
        {"schemeshard", context.SS->TabletID()},
        {"txId", txId},
    );
    const TActorId ackTo = ev->Get()->GetSource();

    auto event = MakeHolder<TEvDataShard::TEvSchemaChangedResult>(txId);
    context.OnComplete.Send(ackTo, event.Release());
}

template <class TEvType>
struct TTxTypeFrom;

#define DefineTxTypeFromSpecialization(NS, TEvType, TxTypeValue) \
    template <> \
    struct TTxTypeFrom<::NKikimr::NS::TEvType> { \
        static constexpr TTxType TxType = TxTypeValue; \
    };

    SCHEMESHARD_INCOMING_EVENTS(DefineTxTypeFromSpecialization)
#undef DefineTxTypeFromSpecialization


template <class TEvType>
struct TTxOperationReply : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TOperationId OperationId;
    typename TEvType::TPtr EvReply;
    TSideEffects OnComplete;
    TMemoryChanges MemChanges;
    TStorageChanges DbChanges;

    TTxType GetTxType() const override {
        return TTxTypeFrom<TEvType>::TxType;
    }

    TTxOperationReply(TSchemeShard* self, TOperationId id, typename TEvType::TPtr& ev)
        : TBase(self)
        , OperationId(id)
        , EvReply(ev)
    {
        Y_ABORT_UNLESS(TEvType::EventType != TEvPrivate::TEvOperationPlan::EventType);
        Y_ABORT_UNLESS(TEvType::EventType != TEvTxProcessing::TEvPlanStep::EventType);
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override {

        auto findActiveSubOperation = [this](const TOperationId& operationId) -> ISubOperation::TPtr {
            if (auto found = Self->Operations.find(operationId.GetTxId()); found != Self->Operations.cend()) {
                const auto operation = found->second;
                const auto subOperationId = operationId.GetSubTxId();
                if (!operation->DoneParts.contains(subOperationId)) {
                    return operation->Parts.at(subOperationId);
                }
            }
            return nullptr;
        };

        YDB_LOG_DEBUG_CTX(ctx,
            TStringBuilder() << "TTxOperationReply<" << EvReply->GetTypeName() << "> execute",
            {"message", ISubOperationState::DebugReply(EvReply)},
        );

        ISubOperation::TPtr part = findActiveSubOperation(OperationId);

        {
            TOperationContext context{Self, txc, ctx, OnComplete, DbChanges};

            if (part) {
                YDB_LOG_CREATE_CONTEXT(
                    {"subopId", OperationId},
                    {"subop", part->Name()},
                    {"subopPhase", "Run"},
                    {"subopState", part->CurrentStateName()},
                    {"subopStatePhase", "HandleReply"},
                    {"event", EvReply->GetTypeName()},
                    {"schemeshard", Self->TabletID()},
                );
                part->HandleReply(EvReply, context);

            } else {
                YDB_LOG_WARN_CTX(ctx,
                    TStringBuilder() << "TTxOperationReply<" << EvReply->GetTypeName() << "> execute: unknown operation or suboperation already done",
                    {"opId", OperationId},
                    {"schemeshard", Self->TabletID()},
                );

                OutOfScopeEventHandler<TEvType>(EvReply, context);
            }
        }
        OnComplete.ApplyOnExecute(Self, txc, ctx);
        DbChanges.Apply(Self, txc, ctx);

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX(ctx,
            TStringBuilder() << "TTxOperationReply<" << EvReply->GetTypeName() << "> complete",
            {"opId", OperationId},
            {"schemeshard", Self->TabletID()},
        );
        OnComplete.ApplyOnComplete(Self, ctx);
    }
};


struct TSchemeShard::TTxOperationPlanStep: public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TEvTxProcessing::TEvPlanStep::TPtr Ev;
    TSideEffects OnComplete;
    TMemoryChanges MemChanges;
    TStorageChanges DbChanges;

    TTxOperationPlanStep(TSchemeShard* self, TEvTxProcessing::TEvPlanStep::TPtr ev)
        : TBase(self)
        , Ev(ev)

    {}

    TTxType GetTxType() const override { return TXTYPE_PLAN_STEP; }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx) override {
        const NKikimrTx::TEvMediatorPlanStep& record = Ev->Get()->Record;
        const auto step = TStepId(record.GetStep());
        const size_t txCount = record.TransactionsSize();

        YDB_LOG_NOTICE_CTX(ctx, "TTxOperationPlanStep Execute",
            {"step", step},
            {"transactionsCount", txCount},
            {"schemeshard", Self->TabletID()},
        );
        YDB_LOG_DEBUG_CTX(ctx, "TTxOperationPlanStep Execute",
            {"message", record.ShortDebugString()},
            {"schemeshard", Self->TabletID()},
        );

        for (size_t i = 0; i < txCount; ++i) {
            const auto txId = TTxId(record.GetTransactions(i).GetTxId());
            const auto coordinator = ActorIdFromProto(record.GetTransactions(i).GetAckTo());
            const auto coordinatorId = TTabletId(record.GetTransactions(i).GetCoordinator());

            if (!Self->Operations.contains(txId)) {
                    YDB_LOG_INFO_CTX(ctx, "TTxOperationPlanStep Execute: unknown operation, assumed as already done",
                        {"txId", txId},
                    );

                OnComplete.CoordinatorAck(coordinator, step, txId);
                continue;
            }

            TOperation::TPtr operation = Self->Operations.at(txId);

            for (ui32 partIdx = 0; partIdx < operation->Parts.size(); ++partIdx) {
                auto opId = TOperationId(txId, partIdx);

                if (operation->DoneParts.contains(TSubTxId(partIdx))) {
                    YDB_LOG_DEBUG_CTX(ctx, "TTxOperationPlanStep Execute: operation part already done",
                        {"opId", opId},
                    );
                    continue;
                }

                TOperationContext context{Self, txc, ctx, OnComplete, DbChanges};
                THolder<TEvPrivate::TEvOperationPlan> msg = MakeHolder<TEvPrivate::TEvOperationPlan>(ui64(step), ui64(txId));
                TEvPrivate::TEvOperationPlan::TPtr personalEv = (TEventHandle<TEvPrivate::TEvOperationPlan>*) new IEventHandle(
                            context.SS->SelfId(), context.SS->SelfId(), msg.Release());

                operation->Parts.at(partIdx)->HandleReply(personalEv, context);
            }

            OnComplete.CoordinatorAck(coordinator, step, txId);
            OnComplete.UnbindMsgFromPipe(TOperationId(txId, InvalidSubTxId), coordinatorId, TPipeMessageId(0, txId));
        }

        const TActorId mediator = Ev->Sender;
        OnComplete.MediatorAck(mediator, step);

        OnComplete.ApplyOnExecute(Self, txc, ctx);
        DbChanges.Apply(Self, txc, ctx);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        OnComplete.ApplyOnComplete(Self, ctx);
    }
};


NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxOperationPropose(TEvSchemeShard::TEvCancelTx::TPtr& ev) {
    return new TTxOperationProposeCancelTx(this, ev);
}

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxOperationPropose(TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
    return new TTxOperationPropose(this, ev);
}

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxOperationPlanStep(TEvTxProcessing::TEvPlanStep::TPtr& ev) {
    return new TTxOperationPlanStep(this, ev);
}

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxOperationProgress(TOperationId opId) {
    return new TTxOperationProgress(this, opId);
}

template <EventBasePtr TEvPtr>
NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxOperationReply(TOperationId id, TEvPtr& ev) {
    using TEvType = typename EventTypeFromTEvPtr<TEvPtr>::type;
    return new TTxOperationReply<TEvType>(this, id, ev);
}

#define DefineCreateTxOperationReplyFunc(NS, TEvType, ...) \
    template NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxOperationReply(TOperationId id, ::NKikimr::NS::TEvType ## __HandlePtr& ev);

    SCHEMESHARD_INCOMING_EVENTS(DefineCreateTxOperationReplyFunc)
#undef DefineCreateTxOperationReplyFunc


TString JoinPath(const TString& workingDir, const TString& name) {
    Y_ABORT_UNLESS(!name.StartsWith('/') && !name.EndsWith('/'), "%s", name.c_str());
    return TStringBuilder()
               << workingDir
               << (workingDir.EndsWith('/') ? "" : "/")
               << name;
}

TOperation::TConsumeQuotaResult TOperation::ConsumeQuota(const TTxTransaction& tx, TOperationContext& context) {
    TConsumeQuotaResult result;

    // Internal operations never consume quota
    if (tx.GetInternal()) {
        return result;
    }

    // These operations never consume quota
    switch (tx.GetOperationType()) {
    case NKikimrSchemeOp::EOperationType::ESchemeOpCreateSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpDropSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpForceDropSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpAlterSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpForceDropUnsafe:
    case NKikimrSchemeOp::EOperationType::ESchemeOpCreateExtSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpAlterExtSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpForceDropExtSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpUpgradeSubDomain:
    case NKikimrSchemeOp::EOperationType::ESchemeOpUpgradeSubDomainDecision:
        return result;
    default:
        break;
    }

    const TString workingDir = tx.GetWorkingDir();
    TPath path = TPath::Resolve(workingDir, context.SS);

    // Find the first directory that actually exists
    path.RiseUntilExisted();

    // Don't fail on some completely invalid path
    if (!path.IsResolved()) {
        return result;
    }

    auto domainPathId = path.GetPathIdForDomain();
    auto domainInfo = path.DomainInfo();
    if (!domainInfo->TryConsumeSchemeQuota(context.Ctx.Now())) {
        result.Status = NKikimrScheme::StatusQuotaExceeded;
        result.Reason = "Request exceeded a limit on the number of schema operations, try again later.";
    }

    // Even if operation fails later we want to persist updated/consumed quotas
    NIceDb::TNiceDb db(context.GetTxc().DB); // write quotas directly in db even if operation fails
    context.SS->PersistSubDomainSchemeQuotas(db, domainPathId, *domainInfo);
    return result;
}

bool CreateDirs(const TTxTransaction& tx, const TPath& parentPath, TPath path, THashSet<TString>& createdPaths, TOperation::TSplitTransactionsResult& result) {
    auto initialSize = result.Transactions.size();

    while (path != parentPath) {
        if (createdPaths.contains(path.PathString())) {
            path.Rise();
            continue;
        }

        TPath::TChecker checks = path.Check();
        checks
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard();

        if (path.IsResolved()) {
            checks.IsResolved();

            if (path.IsDeleted()) {
                checks.IsDeleted();
            } else {
                checks
                    .NotDeleted()
                    .NotUnderDeleting()
                    .IsCommonSensePath()
                    .IsLikeDirectory();

                if (checks) {
                    break;
                }
            }
        } else {
            checks
                .NotEmpty()
                .NotResolved();
        }

        if (!checks) {
            result.Status = checks.GetStatus();
            result.Reason = checks.GetError();
            result.Transactions.clear();
            result.Transaction = tx;
            return false;
        }

        createdPaths.emplace(path.PathString());
        const TString name = path.LeafName();
        path.Rise();

        TTxTransaction mkdir;
        mkdir.SetFailOnExist(true);
        mkdir.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
        mkdir.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpMkDir);
        mkdir.SetWorkingDir(path.PathString());
        mkdir.MutableMkDir()->SetName(name);
        result.Transactions.push_back(mkdir);
    }

    Reverse(result.Transactions.begin() + initialSize, result.Transactions.end());

    return true;
}

// # Generates additional MkDirs for transactions
TOperation::TSplitTransactionsResult TOperation::SplitIntoTransactions(const TTxTransaction& tx, const TOperationContext& context) {
    TSplitTransactionsResult result;
    THashSet<TString> createdPaths;

    // # Generates MkDirs based on WorkingDir and path
    //     WorkingDir  |        TxType.ObjectName
    //  /Root/some_dir | other_dir/another_dir/object_name
    //                  ^---------^----------^
    // MkDir('/Root/some_dir', 'other_dir') and MkDir('/Root/some_dir/other_dir', 'another_dir') will be generated
    // tx.WorkingDir will be changed to '/Root/some_dir/other_dir/another_dir'
    // tx.TxType.ObjectName will be changed to 'object_name'
    if (DispatchOp(tx, [&](auto traits) { return traits.CreateDirsFromName; })) {
        TString targetName;

        if (!DispatchOp(tx, [&](auto traits) {
                auto name = GetTargetName(traits, tx);
                if (name) {
                    targetName = *name;
                    return true;
                }
                return false;
            }))
        {
            result.Transaction = tx;
            return result;
        }

        if (!targetName || targetName.StartsWith('/') || targetName.EndsWith('/')) {
            result.Transaction = tx;
            return result;
        }

        const TPath parentPath = TPath::Resolve(tx.GetWorkingDir(), context.SS);
        {
            TPath::TChecker checks = parentPath.Check();
            checks
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsCommonSensePath()
                .IsLikeDirectory();

            if (!checks) {
                result.Transaction = tx;
                return result;
            }
        }

        TPath path = TPath::Resolve(JoinPath(tx.GetWorkingDir(), targetName), context.SS);
        {
            TPath::TChecker checks = path.Check();
            checks.IsAtLocalSchemeShard();

            bool exists = false;
            if (path.IsResolved()) {
                checks.IsResolved();
                exists = !path.IsDeleted();
            } else {
                checks
                    .NotEmpty()
                    .NotResolved();
            }

            if (!checks) {
                result.Status = checks.GetStatus();
                result.Reason = checks.GetError();
                result.Transaction = tx;
                return result;
            }

            const TString name = path.LeafName();
            path.Rise();

            TTxTransaction create(tx);
            create.SetWorkingDir(path.PathString());
            create.SetFailOnExist(tx.GetFailOnExist());

            if (!DispatchOp(tx, [&](auto traits) {
                    return SetName(traits, create, name);
                }))
            {
                Y_ABORT("Invariant violation");
            }

            result.Transaction = create;

            if (exists) {
                return result;
            }
        }

        if (!CreateDirs(tx, parentPath, path, createdPaths, result)) {
            return result;
        }
    }

    // # Generates MkDirs based on transaction-specific requirements
    if (DispatchOp(tx, [&](auto traits) { return traits.CreateAdditionalDirs; })) {
        if (auto requiredPaths = DispatchOp(tx, [&](auto traits) { return GetRequiredPaths(traits, tx, context); }); requiredPaths) {
            for (const auto& [parentPathStr, pathStrs] : *requiredPaths) {
                const TPath parentPath = TPath::Resolve(parentPathStr, context.SS);
                {
                    TPath::TChecker checks = parentPath.Check();
                    checks
                        .NotUnderDomainUpgrade()
                        .IsAtLocalSchemeShard()
                        .IsResolved()
                        .NotDeleted()
                        .NotUnderDeleting()
                        .IsCommonSensePath()
                        .IsLikeDirectory();

                    if (!checks) {
                        result.Transaction = tx;
                        return result;
                    }
                }

                for (const auto& pathStr : pathStrs) {
                    TPath path = TPath::Resolve(JoinPath(parentPathStr, pathStr), context.SS);
                    if (!CreateDirs(tx, parentPath, path, createdPaths, result)) {
                        return result;
                    }
                }
            }
        }
    }

    if (!result.Transaction) {
        result.Transaction = tx;
    }

    return result;
}

ISubOperation::TPtr TOperation::RestorePart(TTxState::ETxType txType, TTxState::ETxState txState, TOperationContext& context) const {
    TTxState* state = context.SS->FindTx(NextPartId());
    switch (txType) {
    case TTxState::TxAlterView:
        AbortUnimplementedSchemeOperation<NKikimrSchemeOp::ESchemeOpAlterView>();
    case TTxState::TxAlterBackupCollection:
        AbortUnimplementedSchemeOperation<NKikimrSchemeOp::ESchemeOpAlterBackupCollection>();
    case TTxState::TxCreateContinuousBackup:
    case TTxState::TxAlterContinuousBackup:
    case TTxState::TxDropContinuousBackup:
        Y_ABORT("Transient operation has no persisted transaction");
    case TTxState::ETxType::TxMkDir:
        return CreateMkDir(NextPartId(), txState);
    case TTxState::ETxType::TxRmDir:
        return CreateRmDir(NextPartId(), txState);
    case TTxState::ETxType::TxModifyACL:
        return CreateModifyACL(NextPartId(), txState);
    case TTxState::ETxType::TxAlterUserAttributes:
        return CreateAlterUserAttrs(NextPartId(), txState);
    case TTxState::ETxType::TxCreateTable:
        return CreateNewTable(NextPartId(), txState);
    case TTxState::ETxType::TxCopyTable:
        return CreateCopyTable(NextPartId(), txState, state);
    case TTxState::ETxType::TxReadOnlyCopyColumnTable:
        return CreateReadOnlyCopyColumnTable(NextPartId(), txState);
    case TTxState::ETxType::TxAlterTable:
        return CreateAlterTable(NextPartId(), txState);
    case TTxState::ETxType::TxSplitTablePartition:
    case TTxState::ETxType::TxMergeTablePartition:
        return CreateSplitMerge(NextPartId(), txState);
    case TTxState::ETxType::TxBackup:
        return CreateBackup(NextPartId(), txState);
    case TTxState::ETxType::TxRestore:
        return CreateRestore(NextPartId(), txState);
    case TTxState::ETxType::TxDropTable:
        return CreateDropTable(NextPartId(), txState);
    case TTxState::ETxType::TxCreateTableIndex:
        return CreateNewTableIndex(NextPartId(), txState);
    case TTxState::ETxType::TxDropTableIndex:
        return CreateDropTableIndex(NextPartId(), txState);
    case TTxState::ETxType::TxCreateRtmrVolume:
        return CreateNewRTMR(NextPartId(), txState);
    case TTxState::ETxType::TxCreateOlapStore:
        return CreateNewOlapStore(NextPartId(), txState);
    case TTxState::ETxType::TxAlterOlapStore:
        return CreateAlterOlapStore(NextPartId(), txState);
    case TTxState::ETxType::TxDropOlapStore:
        return CreateDropOlapStore(NextPartId(), txState);
    case TTxState::ETxType::TxCreateColumnTable:
        return CreateNewColumnTable(NextPartId(), txState);
    case TTxState::ETxType::TxAlterColumnTable:
        return CreateAlterColumnTable(NextPartId(), txState);
    case TTxState::ETxType::TxDropColumnTable:
        return CreateDropColumnTable(NextPartId(), txState);
    case TTxState::ETxType::TxCreateLocalIndex:
        return CreateNewColumnTableLocalIndex(NextPartId(), txState);
    case TTxState::ETxType::TxDropLocalIndex:
        return CreateDropColumnTableLocalIndex(NextPartId(), txState);
    case TTxState::ETxType::TxAlterLocalIndex:
        return CreateAlterColumnTableLocalIndex(NextPartId(), txState);
    case TTxState::ETxType::TxMoveLocalIndex:
        return CreateMoveColumnTableLocalIndex(NextPartId(), txState);

    case TTxState::ETxType::TxCreatePQGroup:
        return CreateNewPQ(NextPartId(), txState);
    case TTxState::ETxType::TxAlterPQGroup:
        return CreateAlterPQ(NextPartId(), txState);
    case TTxState::ETxType::TxDropPQGroup:
        return CreateDropPQ(NextPartId(), txState);
    case TTxState::ETxType::TxAllocatePQ:
        Y_ABORT("deprecated");

    case TTxState::ETxType::TxCreateSolomonVolume:
        return CreateNewSolomon(NextPartId(), txState);
    case TTxState::ETxType::TxDropSolomonVolume:
        return CreateDropSolomon(NextPartId(), txState);
    case TTxState::ETxType::TxCreateSubDomain:
        return CreateSubDomain(NextPartId(), txState);
    case TTxState::ETxType::TxAlterSubDomain:
        return CreateAlterSubDomain(NextPartId(), txState);
    case TTxState::ETxType::TxUpgradeSubDomain:
        return CreateUpgradeSubDomain(NextPartId(), txState);
    case TTxState::ETxType::TxUpgradeSubDomainDecision:
        return CreateUpgradeSubDomainDecision(NextPartId(), txState);
    case TTxState::ETxType::TxDropSubDomain:
        return CreateDropSubdomain(NextPartId(), txState);
    case TTxState::ETxType::TxForceDropSubDomain:
        return CreateForceDropSubDomain(NextPartId(), txState);
    case TTxState::ETxType::TxCreateKesus:
        return CreateNewKesus(NextPartId(), txState);
    case TTxState::ETxType::TxAlterKesus:
        return CreateAlterKesus(NextPartId(), txState);
    case TTxState::ETxType::TxDropKesus:
        return CreateDropKesus(NextPartId(), txState);
    case TTxState::ETxType::TxInitializeBuildIndex:
        return CreateInitializeBuildIndexMainTable(NextPartId(), txState);
    case TTxState::ETxType::TxPrepareIndexValidation:
        return CreatePrepareIndexValidation(NextPartId(), txState);
    case TTxState::ETxType::TxPrepareVectorIndex:
        return CreatePrepareVectorIndex(NextPartId(), txState);
    case TTxState::ETxType::TxFinalizeBuildIndex:
        return CreateFinalizeBuildIndexMainTable(NextPartId(), txState);
    case TTxState::ETxType::TxDropTableIndexAtMainTable:
        return CreateDropTableIndexAtMainTable(NextPartId(), txState);
    case TTxState::ETxType::TxUpdateMainTableOnIndexMove:
        return CreateUpdateMainTableOnIndexMove(NextPartId(), txState);
    case TTxState::ETxType::TxCreateLock:
        return CreateLock(NextPartId(), txState);
    case TTxState::ETxType::TxDropLock:
        return DropLock(NextPartId(), txState);
    case TTxState::ETxType::TxAlterTableIndex:
        return CreateAlterTableIndex(NextPartId(), txState);
    case TTxState::ETxType::TxAlterSolomonVolume:
        return CreateAlterSolomon(NextPartId(), txState);

    // ExtSubDomain
    case TTxState::ETxType::TxCreateExtSubDomain:
        return CreateExtSubDomain(NextPartId(), txState);
    case TTxState::ETxType::TxAlterExtSubDomain:
        return CreateAlterExtSubDomain(NextPartId(), txState);
    case TTxState::ETxType::TxAlterExtSubDomainCreateHive:
        return CreateAlterExtSubDomainCreateHive(NextPartId(), txState);
    case TTxState::ETxType::TxForceDropExtSubDomain:
        return CreateForceDropExtSubDomain(NextPartId(), txState);

    // BlockStore
    case TTxState::ETxType::TxCreateBlockStoreVolume:
        return CreateNewBSV(NextPartId(), txState);
    case TTxState::ETxType::TxAssignBlockStoreVolume:
        return CreateAssignBSV(NextPartId(), txState);
    case TTxState::ETxType::TxAlterBlockStoreVolume:
        return CreateAlterBSV(NextPartId(), txState);
    case TTxState::ETxType::TxDropBlockStoreVolume:
        return CreateDropBSV(NextPartId(), txState);

    // FileStore
    case TTxState::ETxType::TxCreateFileStore:
        return CreateNewFileStore(NextPartId(), txState);
    case TTxState::ETxType::TxAlterFileStore:
        return CreateAlterFileStore(NextPartId(), txState);
    case TTxState::ETxType::TxDropFileStore:
        return CreateDropFileStore(NextPartId(), txState);

    // CDC
    case TTxState::ETxType::TxCreateCdcStream:
        return CreateNewCdcStreamImpl(NextPartId(), txState);
    case TTxState::ETxType::TxCreateCdcStreamAtTable:
        return CreateNewCdcStreamAtTable(NextPartId(), txState, false);
    case TTxState::ETxType::TxCreateCdcStreamAtTableWithInitialScan:
        return CreateNewCdcStreamAtTable(NextPartId(), txState, true);
    case TTxState::ETxType::TxAlterCdcStream:
        return CreateAlterCdcStreamImpl(NextPartId(), txState);
    case TTxState::ETxType::TxAlterCdcStreamAtTable:
        return CreateAlterCdcStreamAtTable(NextPartId(), txState, false);
    case TTxState::ETxType::TxAlterCdcStreamAtTableDropSnapshot:
        return CreateAlterCdcStreamAtTable(NextPartId(), txState, true);
    case TTxState::ETxType::TxDropCdcStream:
        return CreateDropCdcStreamImpl(NextPartId(), txState);
    case TTxState::ETxType::TxDropCdcStreamAtTable:
        return CreateDropCdcStreamAtTable(NextPartId(), txState, false);
    case TTxState::ETxType::TxDropCdcStreamAtTableDropSnapshot:
        return CreateDropCdcStreamAtTable(NextPartId(), txState, true);
    case TTxState::ETxType::TxRotateCdcStream:
        return CreateRotateCdcStreamImpl(NextPartId(), txState);
    case TTxState::ETxType::TxRotateCdcStreamAtTable:
        return CreateRotateCdcStreamAtTable(NextPartId(), txState);

    // Sequences
    case TTxState::ETxType::TxCreateSequence:
        return CreateNewSequence(NextPartId(), txState);
    case TTxState::ETxType::TxAlterSequence:
        return CreateAlterSequence(NextPartId(), txState);
    case TTxState::ETxType::TxDropSequence:
        return CreateDropSequence(NextPartId(), txState);
    case TTxState::ETxType::TxCopySequence:
        return CreateCopySequence(NextPartId(), txState);
    case TTxState::ETxType::TxMoveSequence:
        return CreateMoveSequence(NextPartId(), txState);

    case TTxState::ETxType::TxFillIndex:
        Y_ABORT("deprecated");

    case TTxState::ETxType::TxMoveTable:
        return CreateMoveTable(NextPartId(), txState);
    case TTxState::ETxType::TxMoveTableIndex:
        return CreateMoveTableIndex(NextPartId(), txState);

    // Replication
    case TTxState::ETxType::TxCreateReplication:
        return CreateNewReplication(NextPartId(), txState);
    case TTxState::ETxType::TxAlterReplication:
        return CreateAlterReplication(NextPartId(), txState);
    case TTxState::ETxType::TxDropReplication:
        return CreateDropReplication(NextPartId(), txState, false);
    case TTxState::ETxType::TxDropReplicationCascade:
        return CreateDropReplication(NextPartId(), txState, true);

    // Transfer
    case TTxState::ETxType::TxCreateTransfer:
        return CreateNewTransfer(NextPartId(), txState);
    case TTxState::ETxType::TxAlterTransfer:
        return CreateAlterTransfer(NextPartId(), txState);
    case TTxState::ETxType::TxDropTransfer:
        return CreateDropTransfer(NextPartId(), txState, false);
    case TTxState::ETxType::TxDropTransferCascade:
        return CreateDropTransfer(NextPartId(), txState, true);

    // BlobDepot
    case TTxState::ETxType::TxCreateBlobDepot:
        return CreateNewBlobDepot(NextPartId(), txState);
    case TTxState::ETxType::TxAlterBlobDepot:
        return CreateAlterBlobDepot(NextPartId(), txState);
    case TTxState::ETxType::TxDropBlobDepot:
        return CreateDropBlobDepot(NextPartId(), txState);
    case TTxState::ETxType::TxCreateExternalTable:
        return CreateNewExternalTable(NextPartId(), txState);
    case TTxState::ETxType::TxDropExternalTable:
        return CreateDropExternalTable(NextPartId(), txState);
    case TTxState::ETxType::TxAlterExternalTable:
        return CreateAlterExternalTable(NextPartId(), txState);
    case TTxState::ETxType::TxCreateExternalDataSource:
        return CreateNewExternalDataSource(NextPartId(), txState);
    case TTxState::ETxType::TxDropExternalDataSource:
        return CreateDropExternalDataSource(NextPartId(), txState);
    case TTxState::ETxType::TxAlterExternalDataSource:
        return CreateAlterExternalDataSource(NextPartId(), txState);

    // View
    case TTxState::ETxType::TxCreateView:
        return CreateNewView(NextPartId(), txState);
    case TTxState::ETxType::TxDropView:
        return CreateDropView(NextPartId(), txState);

    // ResourcePool
    case TTxState::ETxType::TxCreateResourcePool:
        return CreateNewResourcePool(NextPartId(), txState);
    case TTxState::ETxType::TxDropResourcePool:
        return CreateDropResourcePool(NextPartId(), txState);
    case TTxState::ETxType::TxAlterResourcePool:
        return CreateAlterResourcePool(NextPartId(), txState);

    case TTxState::ETxType::TxRestoreIncrementalBackupAtTable:
        return CreateRestoreIncrementalBackupAtTable(NextPartId(), txState, context);

    // BackupCollection
    case TTxState::ETxType::TxCreateBackupCollection:
        return CreateNewBackupCollection(NextPartId(), txState);
    case TTxState::ETxType::TxDropBackupCollection:
        return CreateDropBackupCollection(NextPartId(), txState);

    // SysView
    case TTxState::ETxType::TxCreateSysView:
        return CreateNewSysView(NextPartId(), txState);
    case TTxState::ETxType::TxDropSysView:
        return CreateDropSysView(NextPartId(), txState);

    // ChangePathState
    case TTxState::ETxType::TxChangePathState:
        return CreateChangePathState(NextPartId(), txState, context);

    // Incremental Restore Finalization
    case TTxState::ETxType::TxIncrementalRestoreFinalize:
        return CreateIncrementalRestoreFinalize(NextPartId(), txState);

    case TTxState::ETxType::TxCreateLongIncrementalRestoreOp:
        return CreateLongIncrementalRestoreOpControlPlane(NextPartId(), txState);

    case TTxState::ETxType::TxCreateLongIncrementalBackupOp:
        return CreateLongIncrementalBackupOp(NextPartId(), txState);

    case TTxState::ETxType::TxCreateFullBackupOp:
        return CreateNewFullBackupOp(NextPartId(), txState);

    // Secret
    case TTxState::ETxType::TxCreateSecret:
        return CreateNewSecret(NextPartId(), txState);
    case TTxState::ETxType::TxAlterSecret:
        return CreateAlterSecret(NextPartId(), txState);
    case TTxState::ETxType::TxDropSecret:
        return CreateDropSecret(NextPartId(), txState);

    // StreamingQuery
    case TTxState::ETxType::TxCreateStreamingQuery:
        return CreateNewStreamingQuery(NextPartId(), txState);
    case TTxState::ETxType::TxDropStreamingQuery:
        return CreateDropStreamingQuery(NextPartId(), txState);
    case TTxState::ETxType::TxAlterStreamingQuery:
        return CreateAlterStreamingQuery(NextPartId(), txState);

    case TTxState::ETxType::TxTruncateTable:
        return CreateTruncateTable(NextPartId(), txState);

    // TestShardSet
    case TTxState::ETxType::TxCreateTestShardSet:
        return CreateNewTestShardSet(NextPartId(), txState);
    case TTxState::ETxType::TxDropTestShardSet:
        return CreateDropTestShardSet(NextPartId(), txState);

    case TTxState::ETxType::TxInvalid:
        Y_UNREACHABLE();
    }

    Y_UNUSED(context); // TODO(Enjection): will be used by complex operations later

    Y_UNREACHABLE();
}

class TDefaultOperationFactory: public IOperationFactory {
public:
    TVector<ISubOperation::TPtr> MakeOperationParts(
        const TOperation& op,
        const TTxTransaction& tx,
        TOperationContext& context) const override;
};

IOperationFactory* DefaultOperationFactory() {
    return new TDefaultOperationFactory();
}

TVector<ISubOperation::TPtr> TDefaultOperationFactory::MakeOperationParts(
        const TOperation& op,
        const TTxTransaction& tx,
        TOperationContext& context) const
{
    return MakeRegisteredOperationParts(op, tx, context);
}

TVector<ISubOperation::TPtr> TOperation::ConstructParts(const TTxTransaction& tx, TOperationContext& context) const {
    return AppData()->SchemeOperationFactory->MakeOperationParts(*this, tx, context);
}

void TOperation::AddPart(ISubOperation::TPtr part) {
    Parts.push_back(part);
}

bool TOperation::AddPublishingPath(TSchemeShard* ss, TPathId pathId, ui64 version) {
    Y_ABORT_UNLESS(!IsReadyToNotify());
    return Publications.emplace(TPublishPath(pathId, version), TPathDbRef(ss, pathId, "publish path")).second;
}

bool TOperation::IsPublished() const {
    return Publications.empty();
}

void TOperation::ReadyToNotifyPart(TSubTxId partId) {
    ReadyToNotifyParts.insert(partId);
}

bool TOperation::IsReadyToNotify(const TActorContext& ctx) const {
    YDB_LOG_DEBUG_CTX(ctx, "TOperation IsReadyToNotify",
        {"txId", TxId},
        {"readyParts", ReadyToNotifyParts.size()},
        {"totalParts", Parts.size()},
        {"isPublished", IsPublished() ? "true" : "false"},
    );

    return IsReadyToNotify();
}

bool TOperation::IsReadyToNotify() const {
    return IsPublished() && ReadyToNotifyParts.size() == Parts.size();
}

void TOperation::AddNotifySubscriber(const TActorId& actorId) {
    Y_ABORT_UNLESS(!IsReadyToNotify());
    Subscribers.insert(actorId);
}

void TOperation::DoNotify(TSchemeShard*, TSideEffects& sideEffects, const TActorContext& ctx) {
    Y_ABORT_UNLESS(IsReadyToNotify());

    for (auto& subscriber: Subscribers) {
        THolder<TEvSchemeShard::TEvNotifyTxCompletionResult> msg = MakeHolder<TEvSchemeShard::TEvNotifyTxCompletionResult>(ui64(TxId));
        YDB_LOG_DEBUG_CTX(ctx, "TOperation DoNotify: send TEvNotifyTxCompletionResult",
            {"actorId", subscriber},
            {"message", msg->Record.ShortDebugString()},
        );

        sideEffects.Send(subscriber, msg.Release(), ui64(TxId));
    }

    Subscribers.clear();
}

bool TOperation::IsReadyToDone(const TActorContext& ctx) const {
    YDB_LOG_DEBUG_CTX(ctx, "TOperation IsReadyToDone",
        {"txId", TxId},
        {"doneParts", DoneParts.size()},
        {"totalParts", Parts.size()},
    );

    return DoneParts.size() == Parts.size();
}

bool TOperation::IsReadyToPropose(const TActorContext& ctx) const {
    YDB_LOG_DEBUG_CTX(ctx, "TOperation IsReadyToPropose",
        {"txId", TxId},
        {"readyParts", ReadyToProposeParts.size()},
        {"totalParts", Parts.size()},
    );

    return IsReadyToPropose();
}

bool TOperation::IsReadyToPropose() const {
    return ReadyToProposeParts.size() == Parts.size();
}

void TOperation::ProposePart(TSubTxId partId, TPathId pathId, TStepId minStep) {
    Proposes.push_back(TProposeRec(partId, pathId, minStep));
    ReadyToProposeParts.insert(partId);
}

void TOperation::ProposePart(TSubTxId partId, TTabletId tableId) {
    ShardsProposes.push_back(TProposeShards(partId, tableId));
    ReadyToProposeParts.insert(partId);
}

void TOperation::DoPropose(TSchemeShard* ss, TSideEffects& sideEffects, const TActorContext& ctx) const {
    Y_ABORT_UNLESS(IsReadyToPropose());

    //aggregate
    TTabletId selfTabletId = ss->SelfTabletId();
    TTabletId coordinatorId = InvalidTabletId; //common for all parts
    TStepId effectiveMinStep = TStepId(0);

    for (auto [_, pathId, minStep]: Proposes) {
        {
            TTabletId curCoordinatorId = ss->SelectCoordinator(TxId, pathId);
            if (coordinatorId == InvalidTabletId) {
                coordinatorId = curCoordinatorId;
            }
            Y_ABORT_UNLESS(coordinatorId == curCoordinatorId);
        }

        effectiveMinStep = Max<TStepId>(effectiveMinStep, minStep);
    }

    TSet<TTabletId> shards;
    for (auto [partId, shard]: ShardsProposes) {
        shards.insert(shard);

        sideEffects.RouteByTablet(TOperationId(TxId, partId), shard);
    }

    shards.insert(selfTabletId);

    {
        const ui8 execLevel = 0;
        const TStepId maxStep = TStepId(Max<ui64>());
        THolder<TEvTxProxy::TEvProposeTransaction> message(
            new TEvTxProxy::TEvProposeTransaction(ui64(coordinatorId), ui64(TxId), execLevel, ui64(effectiveMinStep), ui64(maxStep)));
        auto* proposal = message->Record.MutableTransaction();
        auto* reqAffectedSet = proposal->MutableAffectedSet();
        reqAffectedSet->Reserve(shards.size());
        for (auto affectedTablet : shards) {
            auto* x = reqAffectedSet->Add();
            x->SetTabletId(ui64(affectedTablet));
            x->SetFlags(2 /*todo: use generic enum*/);
        }

        // TODO: probably want this for drops only
        proposal->SetIgnoreLowDiskSpace(true);

        YDB_LOG_DEBUG_CTX(ctx, "TOperation DoPropose: send propose",
            {"coordinator", coordinatorId},
            {"message", message->Record.ShortDebugString()},
        );

        sideEffects.BindMsgToPipe(TOperationId(TxId, InvalidSubTxId), coordinatorId, TPipeMessageId(0, TxId), message.Release());
    }
}

void TOperation::RegisterRelationByTabletId(TSubTxId partId, TTabletId tablet, const TActorContext& ctx) {
    if (RelationsByTabletId.contains(tablet)) {
        if (RelationsByTabletId.at(tablet) != partId) {
            // it is Ok if Hive otherwise it is error
            TSubTxId prevPartId = RelationsByTabletId.at(tablet);
            YDB_LOG_DEBUG_CTX(ctx, "TOperation RegisterRelationByTabletId: collision in routes found",
                {"txId", TxId},
                {"partId", partId},
                {"prevPartId", prevPartId},
                {"tablet", tablet},
                {"guessDefaultRootHive", tablet == TTabletId(72057594037968897) ? "yes" : "no"},
                {"prevTx", prevPartId < Parts.size() ? Parts[prevPartId]->GetModifyScheme().ShortDebugString() : TString("unknown")},
                {"newTx", partId < Parts.size() ? Parts[partId]->GetModifyScheme().ShortDebugString() : TString("unknown")},
            );

            RelationsByTabletId.erase(tablet);
        }
        return;
    }

    YDB_LOG_DEBUG_CTX(ctx, "TOperation RegisterRelationByTabletId",
        {"txId", TxId},
        {"partId", partId},
        {"tablet", tablet},
    );

    RelationsByTabletId[tablet] = partId;
}

TSubTxId TOperation::FindRelatedPartByTabletId(TTabletId tablet, const TActorContext& ctx) const {
    auto partIdPtr = RelationsByTabletId.FindPtr(tablet);
    auto partId = partIdPtr == nullptr ? InvalidSubTxId : *partIdPtr;

    YDB_LOG_DEBUG_CTX(ctx, "TOperation FindRelatedPartByTabletId",
        {"txId", TxId},
        {"tablet", tablet},
        {"partId", partId},
    );

    return partId;
}

void TOperation::RegisterRelationByShardIdx(TSubTxId partId, TShardIdx shardIdx, const TActorContext& ctx) {
    if (RelationsByShardIdx.contains(shardIdx)) {
        Y_ABORT_UNLESS(RelationsByShardIdx.at(shardIdx) == partId);
        return;
    }

    YDB_LOG_DEBUG_CTX(ctx, "TOperation RegisterRelationByShardIdx",
        {"txId", TxId},
        {"shardIdx", shardIdx},
        {"partId", partId},
    );

    RelationsByShardIdx[shardIdx] = partId;
}


TSubTxId TOperation::FindRelatedPartByShardIdx(TShardIdx shardIdx, const TActorContext& ctx) const {
    auto partIdPtr = RelationsByShardIdx.FindPtr(shardIdx);
    auto partId = partIdPtr == nullptr ? InvalidSubTxId : *partIdPtr;

    YDB_LOG_DEBUG_CTX(ctx, "TOperation FindRelatedPartByShardIdx",
        {"txId", TxId},
        {"shardIdx", shardIdx},
        {"partId", partId},
    );

    return partId;
}

void TOperation::WaitShardCreated(TShardIdx shardIdx, TSubTxId partId) {
    WaitingShardCreatedByShard[shardIdx].insert(partId);
    WaitingShardCreatedByPart[partId].insert(shardIdx);
}

TVector<TSubTxId> TOperation::ActivateShardCreated(TShardIdx shardIdx) {
    TVector<TSubTxId> parts;

    auto it = WaitingShardCreatedByShard.find(shardIdx);
    if (it != WaitingShardCreatedByShard.end()) {
        for (auto partId : it->second) {
            auto itByPart = WaitingShardCreatedByPart.find(partId);
            Y_ABORT_UNLESS(itByPart != WaitingShardCreatedByPart.end());
            itByPart->second.erase(shardIdx);
            if (itByPart->second.empty()) {
                WaitingShardCreatedByPart.erase(itByPart);
                parts.push_back(partId);
            }
        }
        WaitingShardCreatedByShard.erase(it);
    }

    return parts;
}

void TOperation::RegisterWaitPublication(TSubTxId partId, TPathId pathId, ui64 pathVersion) {
    auto publication = TPublishPath(pathId, pathVersion);
    WaitingPublicationsByPart[partId].insert(publication);
    WaitingPublicationsByPath[publication].insert(partId);
}

TSet<TOperationId> TOperation::ActivatePartsWaitPublication(TPathId pathId, ui64 pathVersion) {
    TSet<TOperationId> activateParts;

    auto it = WaitingPublicationsByPath.lower_bound({pathId, 0}); // iterate all path version [0; pathVersion]
    while (it != WaitingPublicationsByPath.end()
           && it->first.first == pathId && it->first.second <= pathVersion)
    {
        auto waitVersion = it->first.second;

        for (const auto& partId: it->second) {
            YDB_LOG_INFO("ActivateWaitPublication: publication confirmed",
                {"opId", TOperationId(TxId, partId)},
                {"pathId", pathId},
                {"version", waitVersion},
            );

            WaitingPublicationsByPart[partId].erase(TPublishPath(pathId, waitVersion));
            if (WaitingPublicationsByPart.at(partId).empty()) {
                WaitingPublicationsByPart.erase(partId);
            }

            activateParts.insert(TOperationId(TxId, partId)); // activate on every path
        }

        it = WaitingPublicationsByPath.erase(it); // move iterator it forward to the next element
    }

    return activateParts;
}

ui64 TOperation::CountWaitPublication(TOperationId opId) const {
    auto it = WaitingPublicationsByPart.find(opId.GetSubTxId());
    if (it == WaitingPublicationsByPart.end()) {
        return 0;
    }

    return it->second.size();
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
