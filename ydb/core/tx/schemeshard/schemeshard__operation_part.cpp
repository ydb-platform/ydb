#include "schemeshard__operation_part.h"

#include "schemeshard_impl.h"
#include "schemeshard_path.h"

#include <ydb/core/base/hive.h>
#include <ydb/core/blob_depot/events.h>
#include <ydb/core/blockstore/core/blockstore.h>
#include <ydb/core/filestore/core/filestore.h>
#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/core/tx/sequenceshard/public/events.h>
#include <ydb/core/test_tablet/events.h>
#include <ydb/core/tx/tx_processing.h>

#include <ydb/library/yverify_stream/yverify_stream.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

bool DeferConfigurePartsProgress(const TOperationId& operationId, TOperationContext& context) {
    const auto operation = context.SS->Operations.FindPtr(operationId.GetTxId());
    if (!operation) {
        return false;
    }

    if (!(*operation)->MergedCreatePartsStep) {
        return false;
    }

    if ((*operation)->HasPendingShardCreation(context.SS)) {
        YDB_LOG_DEBUG_CTX(context.Ctx, "ConfigureParts dispatch guard: hold part, shard creation is pending in the operation");
        return true;
    }

    return false;
}

template <typename T>
struct TDebugEvent {
    static TString ToString(const typename T::TPtr& ev) {
        return ev->Get()->Record.ShortDebugString();
    }
};

template <>
struct TDebugEvent<TEvPrivate::TEvOperationPlan> {
    static TString ToString(const TEvPrivate::TEvOperationPlan::TPtr& ev) {
        return TStringBuilder() << "TEvOperationPlan {"
                                << " StepId: " << ev->Get()->StepId
                                << " TxId: " << ev->Get()->TxId
                                << " }";
    }
};

template <>
struct TDebugEvent<TEvPrivate::TEvCompletePublication> {
    static TString ToString(const TEvPrivate::TEvCompletePublication::TPtr& ev) {
        return ev->Get()->ToString();
    }
};

template <>
struct TDebugEvent<TEvPrivate::TEvCompleteBarrier> {
    static TString ToString(const TEvPrivate::TEvCompleteBarrier::TPtr& ev) {
        return ev->Get()->ToString();
    }
};

template <>
struct TDebugEvent<TEvPrivate::TEvCommitTenantUpdate> {
    static TString ToString(const TEvPrivate::TEvCommitTenantUpdate::TPtr&) {
        return "TEvCommitTenantUpdate { }";
    }
};

template <>
struct TDebugEvent<TEvPrivate::TEvUndoTenantUpdate> {
    static TString ToString(const TEvPrivate::TEvUndoTenantUpdate::TPtr&) {
        return "TEvUndoTenantUpdate { }";
    }
};


template <EventBasePtr TEvPtr>
TString ISubOperationState::DebugReply(const TEvPtr& ev) {
    using TEvType = typename EventTypeFromTEvPtr<TEvPtr>::type;
    return TDebugEvent<TEvType>::ToString(ev);
}


#define DefineDebugReply(NS, TEvType, ...) \
    template TString ISubOperationState::DebugReply(const ::NKikimr::NS::TEvType ## __HandlePtr& ev);

    SCHEMESHARD_INCOMING_EVENTS(DefineDebugReply)
#undef DefineDebugReply


#define DefaultHandleReply(NS, TEvType, ...) \
    bool ISubOperationState::HandleReply(::NKikimr::NS::TEvType ## __HandlePtr& ev, TOperationContext& context) { \
        const TString& msg = "Break on unexpected message " #NS "::" #TEvType;                                    \
        YDB_LOG_CRIT_CTX(context.Ctx, msg,                                                                        \
            {"catchAt", "ISubOperationState"},                                                                    \
            {"message", DebugReply(ev)},                                                                          \
        );                                                                                                        \
        Y_FAIL_S(msg << ", ISubOperationState::HandleReply"                                                       \
            << ", message " << DebugReply(ev)                                                                     \
            << ", schemeshard " << context.SS->TabletID()                                                         \
        );                                                                                                        \
    }                                                                                                             \
                                                                                                                  \
    bool TSubOperationState::HandleReply(::NKikimr::NS::TEvType ## __HandlePtr& ev, TOperationContext& context) { \
        if (MsgToIgnore.contains(NS::TEvType::EventType)) {                                                       \
            YDB_LOG_WARN_CTX(context.Ctx, "Ignore unexpected message " #NS "::" #TEvType,                         \
                {"message", DebugReply(ev)},                                                                      \
                {"catchedAt", "TSubOperationState"},                                                              \
            );                                                                                                    \
            return false;                                                                                         \
                                                                                                                  \
        } else {                                                                                                  \
            const TString& msg = "Break on unexpected message " #NS "::" #TEvType;                                \
            YDB_LOG_CRIT_CTX(context.Ctx, msg,                                                                    \
                {"message", DebugReply(ev)},                                                                      \
                {"catchedAt", "TSubOperationState"},                                                              \
            );                                                                                                    \
            Y_FAIL_S(msg << ", TSubOperationState::HandleReply"                                                   \
                << ", message " << DebugReply(ev)                                                                 \
                << ", schemeshard " << context.SS->TabletID()                                                     \
            );                                                                                                    \
        }                                                                                                         \
    }                                                                                                             \
                                                                                                                  \
    bool TSubOperation::HandleReply(::NKikimr::NS::TEvType ## __HandlePtr& ev, TOperationContext& context) {      \
        return Progress(context, &ISubOperationState::HandleReply, ev);                                           \
    }

    SCHEMESHARD_INCOMING_EVENTS(DefaultHandleReply)
#undef DefaultHandleReply

void TSubOperationState::IgnoreMessages(TSet<ui32> mgsIds) {
    MsgToIgnore.swap(mgsIds);
}

TPath ResolveDropTarget(const TTxTransaction& tx, TSchemeShard* ss) {
    const auto& drop = tx.GetDrop();
    if (tx.GetInternal() && drop.HasPathId()) {
        return TPath::Init(TPathId::FromProto(drop.GetPathId()), ss);
    }
    if (drop.HasId()) {
        return TPath::Init(ss->MakeLocalId(drop.GetId()), ss);
    }
    return TPath::Resolve(tx.GetWorkingDir(), ss).Dive(drop.GetName());
}

ISubOperation::TPtr CascadeDropTableChildren(TVector<ISubOperation::TPtr>& result, const TOperationId& id, const TPath& table, bool byPathId) {
    auto addressById = [byPathId](TTxTransaction& tx, const TPathId& pathId) {
        if (byPathId) {
            tx.SetInternal(true);
            pathId.ToProto(tx.MutableDrop()->MutablePathId());
        }
    };
    for (const auto& [childName, childPathId] : table.Base()->GetChildren()) {
        TPath child = table.Child(childName);
        {
            TPath::TChecker checks = child.Check();
            checks
                .NotEmpty()
                .IsResolved();

            if (checks) {
                if (child.IsDeleted()) {
                    continue;
                }
            }

            if (child.IsTableIndex()) {
                checks.IsTableIndex();
            } else if (child.IsCdcStream()) {
                checks.IsCdcStream();
            } else if (child.IsSequence()) {
                checks.IsSequence();
            }

            checks.NotDeleted()
                .NotUnderDeleting()
                .NotUnderOperation();

            if (!checks) {
                return CreateReject(id, checks.GetStatus(), checks.GetError());
            }
        }
        Y_ABORT_UNLESS(child.Base()->PathId == childPathId);

        if (child.IsSequence()) {
            auto dropSequence = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropSequence);
            dropSequence.MutableDrop()->SetName(ToString(child->Name));
            addressById(dropSequence, childPathId);

            result.push_back(CreateDropSequence(NextPartId(id, result), dropSequence));
            continue;
        } else if (child.IsTableIndex()) {
            auto dropIndex = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTableIndex);
            dropIndex.MutableDrop()->SetName(ToString(child.Base()->Name));
            addressById(dropIndex, childPathId);

            result.push_back(CreateDropTableIndex(NextPartId(id, result), dropIndex));
        } else if (child.IsCdcStream()) {
            auto dropStream = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropCdcStreamImpl);
            dropStream.MutableDrop()->SetName(ToString(child.Base()->Name));
            addressById(dropStream, childPathId);

            result.push_back(CreateDropCdcStreamImpl(NextPartId(id, result), dropStream));
        }

        for (auto& [implName, implPathId] : child.Base()->GetChildren()) {
            Y_ABORT_UNLESS(NTableIndex::IsImplTable(implName)
                        || implName == "streamImpl"
                , "unexpected name %s", implName.c_str());

            TPath implPath = child.Child(implName);
            if (implPath.IsDeleted()) {
                continue;
            }

            {
                TPath::TChecker checks = implPath.Check();
                checks
                    .NotEmpty()
                    .IsResolved()
                    .NotUnderDeleting()
                    .NotUnderOperation();

                if (checks) {
                    if (implPath.Base()->IsTable()) {
                        checks
                            .IsTable()
                            .IsInsideTableIndexPath();
                    } else if (implPath.Base()->IsPQGroup()) {
                        checks
                            .IsPQGroup()
                            .IsInsideCdcStreamPath();
                    }
                }

                if (!checks) {
                    return CreateReject(id, checks.GetStatus(), checks.GetError());
                }
            }
            Y_ABORT_UNLESS(implPath.Base()->PathId == implPathId);

            if (implPath.Base()->IsTable()) {
                auto dropIndexTable = TransactionTemplate(child.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTable);
                dropIndexTable.MutableDrop()->SetName(ToString(implPath.Base()->Name));
                addressById(dropIndexTable, implPathId);

                result.push_back(CreateDropTable(NextPartId(id, result), dropIndexTable));
                if (auto reject = CascadeDropTableChildren(result, id, implPath, byPathId)) {
                    return reject;
                }
            } else if (implPath.Base()->IsPQGroup()) {
                auto dropPQGroup = TransactionTemplate(child.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropPersQueueGroup);
                dropPQGroup.MutableDrop()->SetName(ToString(implPath.Base()->Name));
                addressById(dropPQGroup, implPathId);

                result.push_back(CreateDropPQ(NextPartId(id, result), dropPQGroup));
            }
        }
    }

    return nullptr;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
