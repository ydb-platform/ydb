#pragma once

#include "schemeshard__operation_db_changes.h"
#include "schemeshard__operation_memory_changes.h"
#include "schemeshard__operation_side_effects.h"
#include "schemeshard_tx_infly.h"
#include "schemeshard_types.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>  // for NKikimrSchemeOp::EOperationType
#include <ydb/core/protos/counters_schemeshard.pb.h>  // for NKikimr::NSchemeShard::ETxTypes, not to be confused with NKikimr::NSchemeShard::ETxType

#include <ydb/core/util/source_location.h>

#include <ydb/library/actors/core/event.h>  // for TEventHandler
#include <ydb/library/actors/core/log.h>

#include <util/generic/ptr.h>
#include <util/generic/set.h>
#include <util/generic/string.h>


#define SCHEMESHARD_INCOMING_EVENTS(action) \
    action(TEvHive, TEvCreateTabletReply,        NSchemeShard::TXTYPE_CREATE_TABLET_REPLY)               \
    action(TEvHive, TEvAdoptTabletReply,         NSchemeShard::TXTYPE_CREATE_TABLET_REPLY)               \
    action(TEvHive, TEvDeleteTabletReply,        NSchemeShard::TXTYPE_FREE_TABLET_RESULT)                \
    action(TEvHive, TEvDeleteOwnerTabletsReply,  NSchemeShard::TXTYPE_FREE_OWNER_TABLETS_RESULT)         \
    action(TEvHive, TEvUpdateTabletsObjectReply, NSchemeShard::TXTYPE_CREATE_TABLET_REPLY)               \
    action(TEvHive, TEvUpdateDomainReply,        NSchemeShard::TXTYPE_UPDATE_DOMAIN_REPLY)               \
\
    action(TEvDataShard, TEvProposeTransactionResult,     NSchemeShard::TXTYPE_DATASHARD_PROPOSE_RESULT)           \
    action(TEvDataShard, TEvSchemaChanged,                NSchemeShard::TXTYPE_DATASHARD_SCHEMA_CHANGED)           \
    action(TEvDataShard, TEvStateChanged,                 NSchemeShard::TXTYPE_DATASHARD_STATE_RESULT)             \
    action(TEvDataShard, TEvInitSplitMergeDestinationAck, NSchemeShard::TXTYPE_INIT_SPLIT_DST_ACK)                 \
    action(TEvDataShard, TEvSplitAck,                     NSchemeShard::TXTYPE_SPLIT_ACK)                          \
    action(TEvDataShard, TEvSplitPartitioningChangedAck,  NSchemeShard::TXTYPE_SPLIT_PARTITIONING_CHANGED_DST_ACK) \
\
    action(TEvColumnShard, TEvProposeTransactionResult,   NSchemeShard::TXTYPE_COLUMNSHARD_PROPOSE_RESULT)              \
    action(TEvColumnShard, TEvNotifyTxCompletionResult,   NSchemeShard::TXTYPE_COLUMNSHARD_NOTIFY_TX_COMPLETION_RESULT) \
\
    action(NSequenceShard::TEvSequenceShard, TEvCreateSequenceResult,   NSchemeShard::TXTYPE_SEQUENCESHARD_CREATE_SEQUENCE_RESULT)   \
    action(NSequenceShard::TEvSequenceShard, TEvDropSequenceResult,     NSchemeShard::TXTYPE_SEQUENCESHARD_DROP_SEQUENCE_RESULT)     \
    action(NSequenceShard::TEvSequenceShard, TEvUpdateSequenceResult,   NSchemeShard::TXTYPE_SEQUENCESHARD_UPDATE_SEQUENCE_RESULT)   \
    action(NSequenceShard::TEvSequenceShard, TEvFreezeSequenceResult,   NSchemeShard::TXTYPE_SEQUENCESHARD_FREEZE_SEQUENCE_RESULT)   \
    action(NSequenceShard::TEvSequenceShard, TEvRestoreSequenceResult,  NSchemeShard::TXTYPE_SEQUENCESHARD_RESTORE_SEQUENCE_RESULT)  \
    action(NSequenceShard::TEvSequenceShard, TEvRedirectSequenceResult, NSchemeShard::TXTYPE_SEQUENCESHARD_REDIRECT_SEQUENCE_RESULT) \
    action(NSequenceShard::TEvSequenceShard, TEvGetSequenceResult,      NSchemeShard::TXTYPE_SEQUENCESHARD_GET_SEQUENCE_RESULT)      \
\
    action(NReplication::TEvController, TEvCreateReplicationResult, NSchemeShard::TXTYPE_CREATE_REPLICATION_RESULT) \
    action(NReplication::TEvController, TEvAlterReplicationResult,  NSchemeShard::TXTYPE_ALTER_REPLICATION_RESULT)  \
    action(NReplication::TEvController, TEvDropReplicationResult,   NSchemeShard::TXTYPE_DROP_REPLICATION_RESULT)   \
\
    action(TEvSubDomain, TEvConfigureStatus,     NSchemeShard::TXTYPE_SUBDOMAIN_CONFIGURE_RESULT) \
\
    action(NSchemeShard::TEvSchemeShard, TEvInitTenantSchemeShardResult,   NSchemeShard::TXTYPE_SUBDOMAIN_CONFIGURE_RESULT)  \
    action(NSchemeShard::TEvSchemeShard, TEvMigrateSchemeShardResult,      NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
    action(NSchemeShard::TEvSchemeShard, TEvPublishTenantAsReadOnlyResult, NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
    action(NSchemeShard::TEvPrivate, TEvCommitTenantUpdate,                NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
    action(NSchemeShard::TEvPrivate, TEvUndoTenantUpdate,                  NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
    action(NSchemeShard::TEvSchemeShard, TEvPublishTenantResult,           NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
    action(NSchemeShard::TEvSchemeShard, TEvRewriteOwnerResult,            NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
    action(TEvDataShard, TEvMigrateSchemeShardResponse,                    NSchemeShard::TXTYPE_SUBDOMAIN_MIGRATE_RESULT)    \
\
    action(TEvBlockStore, TEvUpdateVolumeConfigResponse,  NSchemeShard::TXTYPE_BLOCKSTORE_CONFIG_RESULT) \
    action(TEvFileStore, TEvUpdateConfigResponse,         NSchemeShard::TXTYPE_FILESTORE_CONFIG_RESULT)  \
    action(NKesus::TEvKesus, TEvSetConfigResult,          NSchemeShard::TXTYPE_KESUS_CONFIG_RESULT)      \
    action(TEvPersQueue, TEvDropTabletReply,              NSchemeShard::TXTYPE_DROP_TABLET_RESULT)       \
    action(TEvPersQueue, TEvUpdateConfigResponse,         NSchemeShard::TXTYPE_PERSQUEUE_CONFIG_RESULT)  \
    action(TEvPersQueue, TEvProposeTransactionResult,     NSchemeShard::TXTYPE_PERSQUEUE_PROPOSE_RESULT) \
    action(TEvBlobDepot, TEvApplyConfigResult,            NSchemeShard::TXTYPE_BLOB_DEPOT_CONFIG_RESULT) \
\
    action(NSchemeShard::TEvPrivate, TEvOperationPlan,       NSchemeShard::TXTYPE_PLAN_STEP)                             \
    action(NSchemeShard::TEvPrivate, TEvCompletePublication, NSchemeShard::TXTYPE_NOTIFY_OPERATION_COMPLETE_PUBLICATION) \
    action(NSchemeShard::TEvPrivate, TEvCompleteBarrier,     NSchemeShard::TXTYPE_NOTIFY_OPERATION_COMPLETE_BARRIER)     \
\
    action(TEvDataShard, TEvProposeTransactionAttachResult, NSchemeShard::TXTYPE_PERSQUEUE_PROPOSE_ATTACH_RESULT) \
    action(NTestShard, TEvControlResponse, NSchemeShard::TXTYPE_TEST_SHARD_CONTROL)


//NOTE: Forward declare all events that schemeshard should be able to receive
#define EventForwardDecl(NS, TEvType, ...) \
    namespace NKikimr::NS { \
        struct TEvType; \
        using TEvType ## __HandlePtr = TAutoPtr<TEventHandle<TEvType>>; \
    }

    SCHEMESHARD_INCOMING_EVENTS(EventForwardDecl)
#undef EventForwardDecl


namespace NKikimr {
namespace NSchemeShard {

class TSchemeShard;
class TPath;
struct TOperationContext;

// EnableMergedCreatePartsStep dispatch guard: true while the operation
// still has pending tablet creation in some part, so a part about to run its
// ConfigureParts state must be held back before it sends datashard proposals.
// Defined in schemeshard__operation_part.cpp.
bool DeferConfigurePartsProgress(const TOperationId& operationId, TOperationContext& context);

struct TOperationContext {
public:
    TSchemeShard* SS;
    const TActorContext& Ctx;
    TSideEffects& OnComplete;
    TStorageChanges& DbChanges;

    TMaybe<NACLib::TUserToken> UserToken;
    TString PeerName;
    bool IsAllowedPrivateTables = false;

private:
    NTabletFlatExecutor::TTransactionContext& Txc;
    bool ProtectDB = false;
    bool DirectAccessGranted = false;
    NKikimr::NCompat::TSourceLocation FirstGetDbLocation = NKikimr::NCompat::TSourceLocation::current();  // Track where GetDB was first called

public:
    TOperationContext(
            TSchemeShard* ss,
            NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx,
            TSideEffects& onComplete, TStorageChanges& dbChange,
            TMaybe<NACLib::TUserToken>&& userToken)
        : SS(ss)
        , Ctx(ctx)
        , OnComplete(onComplete)
        , DbChanges(dbChange)
        , UserToken(userToken)
        , Txc(txc)
    {}
    TOperationContext(
            TSchemeShard* ss,
            NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx,
            TSideEffects& onComplete, TStorageChanges& dbChange)
        : TOperationContext(ss, txc, ctx, onComplete, dbChange, Nothing())
    {}

    NTable::TDatabase& GetDB(const NKikimr::NCompat::TSourceLocation& location = NKikimr::NCompat::TSourceLocation::current()) {
        Y_VERIFY_S(ProtectDB == false,
                 "there is attempt to write to the DB when it is protected,"
                 " in that case all writes should be done over TStorageChanges"
                 " in order to maintain revert the changes");

        // Store the location of first GetDB call for better error reporting
        if (!DirectAccessGranted) {
            FirstGetDbLocation = location;
        }

        DirectAccessGranted = true;
        return GetTxc().DB;
    }

    NTabletFlatExecutor::TTransactionContext& GetTxc() const {
        return Txc;
    }

    bool IsUndoChangesSafe() const {
        return !DirectAccessGranted;
    }

    NKikimr::NCompat::TSourceLocation GetFirstGetDbLocation() const {
        return FirstGetDbLocation;
    }

    class TDbGuard {
        bool PrevVal;
        bool& Protect;
    public:
        TDbGuard(TOperationContext& ctx)
            : PrevVal(ctx.ProtectDB)
            , Protect(ctx.ProtectDB)
        {
            Protect = true;
        }

        ~TDbGuard() {
            Protect = PrevVal;
        }
    };

    TDbGuard DbGuard() {
        return TDbGuard(*this);
    }
};

// Propose-phase-only context: the only way to reach TMemoryChanges.
//
// TMemoryChanges::UnDo is wired exclusively to AbortOperationPropose, which runs
// only inside the propose transaction (TTxOperationPropose / IgniteOperation).
// ProgressState and HandleReply execute in separate progress/reply transactions
// where UnDo is never invoked, so a Grab* there is inert. Keeping MemChanges out
// of the base context makes such improper uses a compilation error.
struct TProposeContext : TOperationContext {
    TMemoryChanges& MemChanges;

    TProposeContext(
            TSchemeShard* ss,
            NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx,
            TSideEffects& onComplete, TMemoryChanges& memChanges, TStorageChanges& dbChange,
            TMaybe<NACLib::TUserToken>&& userToken)
        : TOperationContext(ss, txc, ctx, onComplete, dbChange, std::move(userToken))
        , MemChanges(memChanges)
    {}
    TProposeContext(
            TSchemeShard* ss,
            NTabletFlatExecutor::TTransactionContext& txc, const TActorContext& ctx,
            TSideEffects& onComplete, TMemoryChanges& memChanges, TStorageChanges& dbChange)
        : TProposeContext(ss, txc, ctx, onComplete, memChanges, dbChange, Nothing())
    {}
};

// Log context for suboperations and their states.
//
// Every YDB_LOG_* call inside suboperation methods (Propose, AbortPropose,
// ProgressState, HandleReply) automatically inherits a set of attributes
// provided by YDB_LOG_CREATE_CONTEXT at the call sites in schemeshard__operation.cpp.
// These attributes are pushed onto a thread-local log context stack and
// merged into every nested log call — no need to pass them manually.
//
// Provided context attributes:
//
//   subop           Suboperation class name (ISubOperation::Name())
//   subopId         Suboperation id (TOperationId)
//   subopPhase      "Propose" | "AbortPropose" | "Run"
//   subopState      State class name (TSubOperationState::Name()), only for Run
//   subopStatePhase "ProgressState" | "HandleReply", only for Run
//   event           Reply event type name, only for HandleReply
//   schemeshard     Schemeshard tablet id
//
// Name() contract:
//   - ISubOperationState::Name() returns the state class name without namespace
//     (e.g. "TConfigureParts", "TProposedWaitParts", "TDone").
//   - ISubOperation::Name() returns the suboperation class name without namespace
//     (e.g. "TAlterTable", "TCreateTable").
//   - Both use the prototype: const char* Name() const override
//
// Logging rules for wrapped methods:
//   - Do NOT re-log attributes already in the context (schemeshard, subopId,
//     subop, subopState, subopStatePhase, event).
//   - Do NOT repeat subop/subopState/phase/event in the message string.
//   - If after cleanup the message becomes empty, leave it as "" — the
//     context attributes alone are valuable; do NOT remove the log call.
//   - AbortUnsafe is NOT yet wrapped in YDB_LOG_CREATE_CONTEXT and keeps its
//     inline schemeshard/operationId attributes until its context is added.
class ISubOperationState {
public:
    virtual ~ISubOperationState() = default;

    virtual const char* Name() const = 0;

    template <EventBasePtr TEvPtr>
    static TString DebugReply(const TEvPtr& ev);

#define DefaultHandleReply(NS, TEvType, ...) \
    virtual bool HandleReply(::NKikimr::NS::TEvType ## __HandlePtr& ev, TOperationContext& context);

    SCHEMESHARD_INCOMING_EVENTS(DefaultHandleReply)
#undef DefaultHandleReply

    virtual bool ProgressState(TOperationContext& context) = 0;
};

class TSubOperationState: public ISubOperationState {
    TSet<ui32> MsgToIgnore;

public:
    using TPtr = THolder<TSubOperationState>;

#define DefaultHandleReply(NS, TEvType, ...) \
    bool HandleReply(::NKikimr::NS::TEvType ## __HandlePtr& ev, TOperationContext& context) override;

    SCHEMESHARD_INCOMING_EVENTS(DefaultHandleReply)
#undef DefaultHandleReply

    void IgnoreMessages(TSet<ui32> mgsIds);
};

// Simplifications for suboperation writers
using TProposeResponse = NKikimr::NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult;
using TTxTransaction = NKikimrSchemeOp::TModifyScheme;

class ISubOperation: public TSimpleRefCount<ISubOperation>, public ISubOperationState {
public:
    using TPtr = TIntrusivePtr<ISubOperation>;

    virtual const char* Name() const = 0;
    virtual const char* CurrentStateName() const = 0;

    virtual THolder<TProposeResponse> Propose(const TString& owner, TProposeContext& context) = 0;

    // call it inside multipart operations after failed propose
    virtual void AbortPropose(TProposeContext& context) = 0;

    // call it only before execute ForceDrop operation for path
    virtual void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) = 0;

    // getters
    virtual const TOperationId GetId() const = 0;
    virtual const NKikimrSchemeOp::TModifyScheme& GetModifyScheme() const = 0;
};

class TSubOperationBase: public ISubOperation {
protected:
    const TOperationId OperationId;
    const TTxTransaction Transaction;

public:
    explicit TSubOperationBase(const TOperationId& id)
        : OperationId(id)
    {
    }

    explicit TSubOperationBase(const TOperationId& id, const TTxTransaction& tx)
        : OperationId(id)
        , Transaction(tx)
    {
    }

    const TOperationId GetId() const override final {
        return OperationId;
    }

    const NKikimrSchemeOp::TModifyScheme& GetModifyScheme() const override final {
        return Transaction;
    }
};

class TSubOperation: public TSubOperationBase {
    TTxState::ETxState State = TTxState::Invalid;
    TSubOperationState::TPtr StateFunc = nullptr;

protected:
    virtual TTxState::ETxState NextState(TTxState::ETxState state) const = 0;

    virtual TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) = 0;
    virtual TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state, TOperationContext&) {
        return SelectStateFunc(state);
    }

    virtual void StateDone(TOperationContext& context) {
        auto state = NextState(GetState());
        SetState(state);

        if (state != TTxState::Invalid) {
            context.OnComplete.ActivateTx(OperationId);
        }
    }

    virtual const char* CurrentStateName() const override final {
        return (StateFunc ? StateFunc->Name() : "none");
    }

public:
    using TSubOperationBase::TSubOperationBase;

    explicit TSubOperation(const TOperationId& id, TTxState::ETxState state)
        : TSubOperationBase(id)
        , State(state)
    {
    }

    TTxState::ETxState GetState() const {
        return State;
    }

    void SetState(TTxState::ETxState state, TOperationContext& context) {
        State = state;
        StateFunc = SelectStateFunc(state, context);
    }

    void SetState(TTxState::ETxState state) {
        State = state;
        StateFunc = SelectStateFunc(state);
    }

    bool ProgressState(TOperationContext& context) override {
        if (GetState() == TTxState::ConfigureParts && DeferConfigurePartsProgress(OperationId, context)) {
            // Another part of the operation is still creating tablets: park
            // before any datashard proposal. Woken by the gate opener via
            // ActivateTx (FinishCreatePartsState).
            return true;
        }
        return Progress(context, &ISubOperationState::ProgressState);
    }

    #define DefaultHandleReply(NS, TEvType, ...) \
        bool HandleReply(::NKikimr::NS::TEvType ## __HandlePtr& ev, TOperationContext& context) override;

        SCHEMESHARD_INCOMING_EVENTS(DefaultHandleReply)
    #undef DefaultHandleReply

private:
    template <typename... Args>
    using TFunc = bool(ISubOperationState::*)(Args...);

    template <typename... Args>
    bool Progress(TOperationContext& context, TFunc<Args..., TOperationContext&> func, Args&&... args) {
        Y_ABORT_UNLESS(StateFunc);
        const bool isDone = std::invoke(func, StateFunc.Get(), std::forward<Args>(args)..., context);
        if (isDone) {
            StateDone(context);
        }

        return true;
    }
};

template <typename T>
ISubOperation::TPtr MakeSubOperation(const TOperationId& id) {
    return new T(id);
}

template <typename T, typename... Args>
ISubOperation::TPtr MakeSubOperation(const TOperationId& id, const TTxTransaction& tx, Args&&... args) {
    return new T(id, tx, std::forward<Args>(args)...);
}

template <typename T, typename... Args>
ISubOperation::TPtr MakeSubOperation(const TOperationId& id, TTxState::ETxState state, TOperationContext& context, Args&&... args) {
    auto result = MakeHolder<T>(id, state, std::forward<Args>(args)...);
    result->SetState(state, context);
    return result.Release();
}

template <typename T, typename... Args>
ISubOperation::TPtr MakeSubOperation(const TOperationId& id, TTxState::ETxState state, Args&&... args) {
    auto result = MakeHolder<T>(id, state, std::forward<Args>(args)...);
    result->SetState(state);
    return result.Release();
}

ISubOperation::TPtr CreateReject(TOperationId id, THolder<TProposeResponse> response);
ISubOperation::TPtr CreateReject(TOperationId id, NKikimrScheme::EStatus status, const TString& message);

ISubOperation::TPtr CreateMkDir(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateMkDir(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateRmDir(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateRmDir(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateModifyACL(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateModifyACL(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterUserAttrs(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterUserAttrs(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateForceDropUnsafe(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateForceDropUnsafe(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewTable(TOperationId id, const TTxTransaction& tx, const THashSet<TString>& localSequences = {}, bool allowPgForBackup = false);
ISubOperation::TPtr CreateNewTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateCopyTable(TOperationId id, const TTxTransaction& tx,
    const THashSet<TString>& localSequences = { }, TMaybe<TPathElement::EPathState> targetState = {});
ISubOperation::TPtr CreateCopyTable(TOperationId id, TTxState::ETxState txState, TTxState* state);
TVector<ISubOperation::TPtr> CreateCopyTable(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateAlterTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterTable(TOperationId id, TTxState::ETxState state);
TVector<ISubOperation::TPtr> CreateConsistentAlterTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateSplitMerge(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateSplitMerge(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropTable(TOperationId id, TTxState::ETxState state);
bool CreateDropTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context, TVector<ISubOperation::TPtr>& result);

ISubOperation::TPtr CreateBuildColumn(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr DropBuildColumn(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

TVector<ISubOperation::TPtr> CreateBuildIndex(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> ApplyBuildIndex(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CancelBuildIndex(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

TVector<ISubOperation::TPtr> CreateDropIndex(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr AddDropIndex(TVector<ISubOperation::TPtr>& result, const TOperationId &nextId, const TPath& indexPath);
ISubOperation::TPtr CreateDropTableIndexAtMainTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropTableIndexAtMainTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateUpdateMainTableOnIndexMove(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateUpdateMainTableOnIndexMove(TOperationId id, TTxState::ETxState state);


TVector<ISubOperation::TPtr> CreateSetConstraintInitiate(TOperationId, const TTxTransaction&, TOperationContext&);
ISubOperation::TPtr CreateSetConstraintLock(TOperationId, const TTxTransaction&);
ISubOperation::TPtr CreateSetConstraintCheck(TOperationId, const TTxTransaction&);
ISubOperation::TPtr CreateSetConstraintFinalize(TOperationId, const TTxTransaction&);

// External Table
// Create
TVector<ISubOperation::TPtr> CreateNewExternalTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateNewExternalTable(TOperationId id, TTxState::ETxState state);
// Alter
ISubOperation::TPtr CreateAlterExternalTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterExternalTable(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropExternalTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropExternalTable(TOperationId id, TTxState::ETxState state);

// External Data Source
// Create
TVector<ISubOperation::TPtr> CreateNewExternalDataSource(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateNewExternalDataSource(TOperationId id, TTxState::ETxState state);
// Alter
ISubOperation::TPtr CreateAlterExternalDataSource(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterExternalDataSource(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropExternalDataSource(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropExternalDataSource(TOperationId id, TTxState::ETxState state);

// View
// Create
ISubOperation::TPtr CreateNewView(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewView(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropView(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropView(TOperationId id, TTxState::ETxState state);

/// CDC
// Create
TVector<ISubOperation::TPtr> CreateNewCdcStream(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateNewCdcStreamImpl(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewCdcStreamImpl(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateNewCdcStreamAtTable(TOperationId id, const TTxTransaction& tx, bool initialScan);
ISubOperation::TPtr CreateNewCdcStreamAtTable(TOperationId id, TTxState::ETxState state, bool initialScan);
// Alter
TVector<ISubOperation::TPtr> CreateAlterCdcStream(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateAlterCdcStreamImpl(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterCdcStreamImpl(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterCdcStreamAtTable(TOperationId id, const TTxTransaction& tx, bool dropSnapshot);
ISubOperation::TPtr CreateAlterCdcStreamAtTable(TOperationId id, TTxState::ETxState state, bool dropSnapshot);
// Drop
TVector<ISubOperation::TPtr> CreateDropCdcStream(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
bool CreateDropCdcStream(TOperationId id, const TTxTransaction& tx, TOperationContext& context, TVector<ISubOperation::TPtr>& result);
ISubOperation::TPtr CreateDropCdcStreamImpl(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropCdcStreamImpl(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropCdcStreamAtTable(TOperationId id, const TTxTransaction& tx, bool dropSnapshot);
ISubOperation::TPtr CreateDropCdcStreamAtTable(TOperationId id, TTxState::ETxState state, bool dropSnapshot);
// Rotate
TVector<ISubOperation::TPtr> CreateRotateCdcStream(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateRotateCdcStreamImpl(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateRotateCdcStreamImpl(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateRotateCdcStreamAtTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateRotateCdcStreamAtTable(TOperationId id, TTxState::ETxState state);

/// Continuous Backup
// Create
TVector<ISubOperation::TPtr> CreateNewContinuousBackup(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CreateAlterContinuousBackup(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
bool CreateAlterContinuousBackup(TOperationId id, const TTxTransaction& tx, TOperationContext& context, TVector<ISubOperation::TPtr>& result);
// Paths, children, shards and PQ partitions an incremental backup creates; checked before any part is proposed
struct TIncrBackupQuota {
    ui64 Paths = 0;
    ui64 Shards = 0;
    ui64 PqPartitions = 0;
    ui64 MaxPathShards = 0;
    TMap<TString, ui64> NewChildren;

    void Add(const TPath& path, ui64 shards, ui64 pqPartitions);
};
bool CreateAlterContinuousBackup(TOperationId id, const TTxTransaction& tx, TOperationContext& context, TVector<ISubOperation::TPtr>& result, TPathId& outStream, TIncrBackupQuota& quota);
bool CheckIncrBackupQuota(TOperationId id, const TPath& path, const TIncrBackupQuota& quota, TOperationContext& context, TVector<ISubOperation::TPtr>& result);
TVector<ISubOperation::TPtr> CreateDropContinuousBackup(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateBackup(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateBackup(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateRestore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateRestore(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateTxCancelTx(TEvSchemeShard::TEvCancelTx::TPtr ev);

TVector<ISubOperation::TPtr> CreateIndexedTable(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CreateDropIndexedTable(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateNewTableIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewTableIndex(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropTableIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropTableIndex(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterTableIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterTableIndex(TOperationId id, TTxState::ETxState state);

bool CreateConsistentCopyTables(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context,
    TVector<ISubOperation::TPtr>& result);
THashSet<TString> GetLocalSequences(TOperationContext& context, const TPath& srcTable);
void AddCopySequences(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context,
    TVector<ISubOperation::TPtr>& result, const TPath& srcTable, const TString& dstPath);
TVector<ISubOperation::TPtr> CreateConsistentCopyTables(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateNewOlapStore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewOlapStore(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterOlapStore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterOlapStore(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropOlapStore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropOlapStore(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewColumnTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewColumnTable(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterColumnTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterColumnTable(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropColumnTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropColumnTable(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateReadOnlyCopyColumnTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateReadOnlyCopyColumnTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewColumnTableLocalIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewColumnTableLocalIndex(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropColumnTableLocalIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropColumnTableLocalIndex(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterColumnTableLocalIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterColumnTableLocalIndex(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateMoveColumnTableLocalIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateMoveColumnTableLocalIndex(TOperationId id, TTxState::ETxState state);

TVector<ISubOperation::TPtr> CreateColumnTableWithLocalIndexes(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> AlterColumnTableWithLocalIndexes(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> DropColumnTableWithLocalIndexes(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CreateConsistentMoveLocalIndex(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateNewBSV(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewBSV(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterBSV(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterBSV(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAssignBSV(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAssignBSV(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropBSV(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropBSV(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewPQ(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewPQ(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterPQ(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterPQ(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropPQ(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropPQ(TOperationId id, TTxState::ETxState state);
bool CreateDropPQ(TOperationId id, const TTxTransaction& tx, TOperationContext& context, TVector<ISubOperation::TPtr>& result);

ISubOperation::TPtr CreateAllocatePQ(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAllocatePQ(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDeallocatePQ(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDeallocatePQ(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateSubDomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateSubDomain(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterSubDomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterSubDomain(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateCompatibleSubdomainDrop(TSchemeShard* ss, TOperationId id, const TTxTransaction& tx);
TVector<ISubOperation::TPtr> CreateCompatibleSubdomainAlter(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateUpgradeSubDomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateUpgradeSubDomain(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateUpgradeSubDomainDecision(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateUpgradeSubDomainDecision(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropSubdomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropSubdomain(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateForceDropSubDomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateForceDropSubDomain(TOperationId id, TTxState::ETxState state);


/// ExtSubDomain
// Create
ISubOperation::TPtr CreateExtSubDomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateExtSubDomain(TOperationId id, TTxState::ETxState state);

// Alter
TVector<ISubOperation::TPtr> CreateCompatibleAlterExtSubDomain(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateAlterExtSubDomain(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterExtSubDomainCreateHive(TOperationId id, TTxState::ETxState state);
//NOTE: no variants to construct individual suboperations directly from TTxTransaction --
// -- it should be possible only through CreateCompatibleAlterExtSubDomain

// Drop
ISubOperation::TPtr CreateForceDropExtSubDomain(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateForceDropExtSubDomain(TOperationId id, TTxState::ETxState state);


ISubOperation::TPtr CreateNewKesus(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewKesus(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterKesus(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterKesus(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropKesus(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropKesus(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewRTMR(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewRTMR(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewSolomon(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewSolomon(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterSolomon(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterSolomon(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropSolomon(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropSolomon(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateInitializeBuildIndexMainTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateInitializeBuildIndexMainTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateInitializeBuildIndexImplTable(TOperationId id, const TTxTransaction& tx, const THashSet<TString>& localSequences = {});
ISubOperation::TPtr CreateInitializeBuildIndexImplTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreatePrepareIndexValidation(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreatePrepareIndexValidation(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreatePrepareVectorIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreatePrepareVectorIndex(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateFinalizeBuildIndexImplTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateFinalizeBuildIndexImplTable(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateRepairIndexShadowData(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

ISubOperation::TPtr CreateFinalizeBuildIndexMainTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateFinalizeBuildIndexMainTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateLock(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateLock(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr DropLock(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr DropLock(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewFileStore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewFileStore(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterFileStore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterFileStore(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateDropFileStore(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropFileStore(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateAlterLogin(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterLogin(TOperationId id, TTxState::ETxState state);

TVector<ISubOperation::TPtr> CreateConsistentMoveTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CreateConsistentMoveIndex(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
void AddMoveSequences(TOperationId nextId, TVector<ISubOperation::TPtr>& result,
    const TPath& srcTable, const TString& dstPath, const THashSet<TString>& sequences);

ISubOperation::TPtr CreateMoveTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateMoveTable(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateMoveIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateMoveIndex(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateMoveTableIndex(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateMoveTableIndex(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewSequence(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewSequence(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropSequence(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropSequence(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateCopySequence(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateCopySequence(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterSequence(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterSequence(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateMoveSequence(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateMoveSequence(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateNewReplication(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewReplication(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterReplication(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterReplication(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropReplication(TOperationId id, const TTxTransaction& tx, bool cascade);
ISubOperation::TPtr CreateDropReplication(TOperationId id, TTxState::ETxState state, bool cascade);

ISubOperation::TPtr CreateNewTransfer(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewTransfer(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterTransfer(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterTransfer(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropTransfer(TOperationId id, const TTxTransaction& tx, bool cascade);
ISubOperation::TPtr CreateDropTransfer(TOperationId id, TTxState::ETxState state, bool cascade);

ISubOperation::TPtr CreateNewBlobDepot(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewBlobDepot(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateAlterBlobDepot(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterBlobDepot(TOperationId id, TTxState::ETxState state);
ISubOperation::TPtr CreateDropBlobDepot(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropBlobDepot(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateTruncateTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateTruncateTable(TOperationId id, TTxState::ETxState state);
TVector<ISubOperation::TPtr> CreateConsistentTruncateTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context);

// Resource Pool
// Create
ISubOperation::TPtr CreateNewResourcePool(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewResourcePool(TOperationId id, TTxState::ETxState state);
// Alter
ISubOperation::TPtr CreateAlterResourcePool(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterResourcePool(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropResourcePool(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropResourcePool(TOperationId id, TTxState::ETxState state);

ISubOperation::TPtr CreateRestoreIncrementalBackupAtTable(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateRestoreIncrementalBackupAtTable(TOperationId id, TTxState::ETxState state, TOperationContext& context);

// returns Reject in case of error, nullptr otherwise
// byPathId: internal suboperations address children by path id, not by a name that may be reused
ISubOperation::TPtr CascadeDropTableChildren(TVector<ISubOperation::TPtr>& result, const TOperationId& id, const TPath& table, bool byPathId = false);

// Drop target: full path id (internal only), then local id, then working dir + name
TPath ResolveDropTarget(const TTxTransaction& tx, TSchemeShard* ss);

TVector<ISubOperation::TPtr> CreateRestoreIncrementalBackup(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CreateRestoreMultipleIncrementalBackups(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
bool CreateRestoreMultipleIncrementalBackups(TOperationId opId, const TTxTransaction& tx, TOperationContext& context, bool dstCreatedInSameOp, TVector<ISubOperation::TPtr>& result);

// BackupCollection
// Create
ISubOperation::TPtr CreateNewBackupCollection(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewBackupCollection(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropBackupCollection(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropBackupCollection(TOperationId id, TTxState::ETxState state);
TVector<ISubOperation::TPtr> CreateDropBackupCollectionCascade(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context);
// Restore
TVector<ISubOperation::TPtr> CreateRestoreBackupCollection(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateLongIncrementalRestoreOpControlPlane(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateLongIncrementalRestoreOpControlPlane(TOperationId opId, TTxState::ETxState state);

// ChangePathState
TVector<ISubOperation::TPtr> CreateChangePathState(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateChangePathState(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateChangePathState(TOperationId opId, TTxState::ETxState state, TOperationContext& context);

// Incremental restore path-state lock/unlock ops. Propose-only; fan out to TChangePathState sub-ops.
TVector<ISubOperation::TPtr> CreateIncrementalRestoreLockTargets(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateIncrementalRestoreLockTargets(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateIncrementalRestoreLockTargets(TOperationId opId, TTxState::ETxState state);
TVector<ISubOperation::TPtr> CreateIncrementalRestoreUnlockTargets(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateIncrementalRestoreUnlockTargets(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateIncrementalRestoreUnlockTargets(TOperationId opId, TTxState::ETxState state);

// Incremental Restore Finalization
ISubOperation::TPtr CreateIncrementalRestoreFinalize(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateIncrementalRestoreFinalize(TOperationId opId, TTxState::ETxState state);

TVector<ISubOperation::TPtr> CreateBackupBackupCollection(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
TVector<ISubOperation::TPtr> CreateBackupIncrementalBackupCollection(TOperationId opId, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateLongIncrementalBackupOp(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateLongIncrementalBackupOp(TOperationId opId, TTxState::ETxState state);

ISubOperation::TPtr CreateNewFullBackupOp(TOperationId opId, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewFullBackupOp(TOperationId opId, TTxState::ETxState state);
bool AppendFullBackupOpToBackupBackupCollection(TOperationId opId, const TPath& bcPath,
    TVector<ISubOperation::TPtr>& result, ui32 expectedItemCount);

// SysView
// Create
ISubOperation::TPtr CreateNewSysView(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewSysView(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropSysView(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropSysView(TOperationId id, TTxState::ETxState state);

// Secret
// Create
ISubOperation::TPtr CreateNewSecret(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateNewSecret(TOperationId id, TTxState::ETxState state);
// Alter
ISubOperation::TPtr CreateAlterSecret(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterSecret(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropSecret(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropSecret(TOperationId id, TTxState::ETxState state);

// Streaming Query
// Create
ISubOperation::TPtr CreateNewStreamingQuery(TOperationId id, const TTxTransaction& tx, TOperationContext& context);
ISubOperation::TPtr CreateNewStreamingQuery(TOperationId id, TTxState::ETxState state);
// Alter
ISubOperation::TPtr CreateAlterStreamingQuery(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateAlterStreamingQuery(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropStreamingQuery(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropStreamingQuery(TOperationId id, TTxState::ETxState state);

// TestShardSet
// Create
ISubOperation::TPtr CreateNewTestShardSet(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateNewTestShardSet(TOperationId id, TTxState::ETxState state);
// Drop
ISubOperation::TPtr CreateDropTestShardSet(TOperationId id, const TTxTransaction& tx);
ISubOperation::TPtr CreateDropTestShardSet(TOperationId id, TTxState::ETxState state);

inline NKikimrSchemeOp::TModifyScheme TransactionTemplate(const TString& workingDir, NKikimrSchemeOp::EOperationType type) {
    NKikimrSchemeOp::TModifyScheme tx;
    tx.SetWorkingDir(workingDir);
    tx.SetOperationType(type);
    return tx;
}

}
}
