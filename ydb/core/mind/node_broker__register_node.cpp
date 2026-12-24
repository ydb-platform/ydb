#include "node_broker_impl.h"
#include "node_broker__scheme.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/counters_node_broker.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::NODE_BROKER

namespace NKikimr {
namespace NNodeBroker {

using namespace NKikimrNodeBroker;

class TNodeBroker::TTxRegisterNode : public TTransactionBase<TNodeBroker> {
public:
    TTxRegisterNode(TNodeBroker *self, TEvPrivate::TEvResolvedRegistrationRequest::TPtr &resolvedEv)
        : TBase(self)
        , Event(resolvedEv->Get()->Request)
        , ScopeId(resolvedEv->Get()->ScopeId)
        , ServicedSubDomain(resolvedEv->Get()->ServicedSubDomain)
        , ResolveError(std::move(resolvedEv->Get()->Error))
        , BridgeInfo(std::move(resolvedEv->Get()->BridgeInfo))
        , NodeId(0)
        , ExtendLease(false)
        , FixNodeId(false)
        , UpdateNodeAuthorizedByCertificate(false)
        , AllocateSlotIndex(false)
        , SlotIndexSubdomainChanged(false)
    {
    }

    TTxType GetTxType() const override { return TXTYPE_REGISTER_NODE; }

    bool Error(TStatus::ECode code,
               const TString &reason,
               const TActorContext &ctx)
    {
        const auto &rec = Event->Get()->Record;
        auto host = rec.GetHost();
        auto port = rec.GetPort();
        YDB_LOG_ERROR_CTX(ctx, "TTxRegisterNode: cannot register node",
            {"host", host},
            {"port", port},
            {"statusCode", code},
            {"reason", reason});

        Response->Record.MutableStatus()->SetCode(code);
        Response->Record.MutableStatus()->SetReason(reason);

        return true;
    }

    bool ShouldUpdateVersion() const
    {
        return Node || ExtendLease || NewLocation || FixNodeId;
    }

    void Reply(const TActorContext &ctx) const
    {
        if (Response->Record.GetStatus().GetCode() == TStatus::OK) {
            auto *node = Response->Record.MutableNode();
            Self->FillNodeInfo(Self->Committed.Nodes.at(NodeId), *node);
            // The node starts interconnect before receiving the pile registry. While preparing or rolling back
            // bridge mode, an unnamed node may still start without BridgeConfig.
            if (BridgeInfo && !BridgeInfo->IsImplicit && BridgeInfo->ImplicitPile &&
                    !node->GetLocation().HasBridgePileName()) {
                node->MutableLocation()->SetBridgePileName(BridgeInfo->ImplicitPile->Name);
            }
        }

        YDB_LOG_INFO_CTX(ctx, "TTxRegisterNode: reply",
            {"response", Response->Record.ShortDebugString()});

        if (ScopeId != NActors::TScopeId()) {
            auto& record = Response->Record;
            record.SetScopeTabletId(ScopeId.first);
            record.SetScopePathId(ScopeId.second);
        }

        ctx.Send(Event->Sender, Response.Release());
    }

    bool Execute(TTransactionContext &txc, const TActorContext &ctx) override
    {
        auto &rec = Event->Get()->Record;
        auto host = rec.GetHost();
        ui16 port = (ui16)rec.GetPort();
        TString addr = rec.GetAddress();

        YDB_LOG_DEBUG_CTX(ctx, "TTxRegisterNode Execute");
        YDB_LOG_INFO_CTX(ctx, "TTxRegisterNode: registration request",
            {"host", host},
            {"port", port},
            {"fixedNodeIdNote", (rec.GetFixedNodeId() ? "(fixed)" : "(not fixed)")},
            {"tenantName", (rec.HasPath() ? rec.GetPath() : "<unspecified>")});

        TNodeLocation loc(rec.GetLocation());
        const bool bridgeMode = AppData()->BridgeModeEnabled;
        auto pileWithoutBridgeMode = [&] {
            return Error(TStatus::WRONG_REQUEST, TStringBuilder() << "Bridge pile specified while bridge mode is"
                " disabled for " << host << ':' << port, ctx);
        };

        Response = new TEvNodeBroker::TEvRegistrationResponse;

        if (ResolveError) {
            return Error(TStatus::WRONG_REQUEST, TStringBuilder() << ResolveError << " for " << host << ':' << port, ctx);
        }

        if (rec.HasPath() && ScopeId == NActors::TScopeId()) {
            return Error(TStatus::ERROR,
                         TStringBuilder() << "Failed to resolve the database by its path. Perhaps the database " << rec.GetPath() << " does not exist",
                         ctx);
        }

        if (Self->EnableStableNodeNames && rec.HasPath() && ServicedSubDomain == InvalidSubDomainKey) {
            return Error(TStatus::ERROR,
                         TStringBuilder() << "Cannot resolve subdomain key for path " << rec.GetPath(),
                         ctx);
        }

        // Already registered?
        auto it = Self->Dirty.Hosts.find(std::make_tuple(host, addr, port));
        if (it != Self->Dirty.Hosts.end()) {
            auto &node = Self->Dirty.Nodes.find(it->second)->second;
            NodeId = node.NodeId;

            if (node.Address != rec.GetAddress() || node.ResolveHost != rec.GetResolveHost()) {
                auto errorText = TStringBuilder() << "Another address is registered for " << host << ":" << port
                    << ", expected (address, resolve host) = (" << node.Address << ", " << node.ResolveHost << ")"
                    << ", got (address, resolve host) = (" << rec.GetAddress() << ", " << rec.GetResolveHost() << ")";

                YDB_LOG_WARN_CTX(ctx, errorText);
                return Error(TStatus::WRONG_REQUEST, errorText, ctx);
            }

            if (!bridgeMode && loc.GetBridgePileName()) {
                if (node.Location.GetBridgePileName() && node.Location.GetBridgePileName() != loc.GetBridgePileName()) {
                    return pileWithoutBridgeMode();
                }
                // the node still runs with the bridge config the cluster was prepared for bridge mode with, and it is
                // being restarted without one; piles are not used without bridge mode, so the node loses its pile; it
                // may be started with the pile name again (e.g. restarted with the same arguments after a crash) after
                // it has lost the name already
                loc = WithBridgePileName(loc, std::nullopt);
            }

            // without bridge mode, the node loses the pile it had while the cluster was prepared for bridge mode; node
            // of the implicit pile may get the name of its pile, or lose it, the pile of the node stays the same then
            TNodeLocation expected = node.Location;
            const auto *implicitPile = BridgeInfo ? BridgeInfo->ImplicitPile : nullptr;
            if (!bridgeMode) {
                expected = WithBridgePileName(expected, std::nullopt);
            } else if (implicitPile && !expected.GetBridgePileName() && loc.GetBridgePileName() == implicitPile->Name) {
                expected = WithBridgePileName(expected, implicitPile->Name);
            } else if (implicitPile && expected.GetBridgePileName() == implicitPile->Name && !loc.GetBridgePileName()) {
                expected = WithBridgePileName(expected, std::nullopt);
            }

            if (expected != loc && node.Location != TNodeLocation()) {
                auto errorText = TStringBuilder() << "Another location is registered for " << host << ":" << port
                    << ", expected = " << node.Location.ToString()
                    << ", got = " << loc.ToString();

                YDB_LOG_WARN_CTX(ctx, errorText);
                return Error(TStatus::WRONG_REQUEST, errorText, ctx);
            } else if (expected.GetBridgePileName() != loc.GetBridgePileName()) {
                return Error(TStatus::WRONG_REQUEST, "Can't change bridge pile for the node", ctx);
            } else if (node.Location != loc) {
                Self->Dirty.UpdateLocation(node, loc);
                Self->Dirty.DbAddNode(node, txc);
                NewLocation = loc;
            }

            if (!node.IsFixed() && rec.GetFixedNodeId()) {
                Self->Dirty.FixNodeId(node);
                Self->Dirty.DbAddNode(node, txc);
                FixNodeId = true;
            } else if (Self->Dirty.IsLeaseExtendable(node)) {
                Self->Dirty.ExtendLease(node);
                Self->Dirty.DbAddNode(node, txc);
                ExtendLease = true;
            }
            if (node.AuthorizedByCertificate != rec.GetAuthorizedByCertificate()) {
                node.AuthorizedByCertificate = rec.GetAuthorizedByCertificate();
                Self->Dirty.DbAddNode(node, txc);
                UpdateNodeAuthorizedByCertificate = true;
            }

            if (Self->EnableStableNodeNames) {
                if (ServicedSubDomain != node.ServicedSubDomain) {
                    if (node.SlotIndex.has_value()) {
                        Self->Dirty.SlotIndexesPools[node.ServicedSubDomain].Release(node.SlotIndex.value());
                    }
                    node.ServicedSubDomain = ServicedSubDomain;
                    node.SlotIndex = Self->Dirty.SlotIndexesPools[node.ServicedSubDomain].AcquireLowestFreeIndex();
                    Self->Dirty.DbAddNode(node, txc);
                    SlotIndexSubdomainChanged = true;
                } else if (!node.SlotIndex.has_value()) {
                    node.SlotIndex = Self->Dirty.SlotIndexesPools[node.ServicedSubDomain].AcquireLowestFreeIndex();
                    Self->Dirty.DbAddNode(node, txc);
                    AllocateSlotIndex = true;
                }
            }
        } else {
            if (!bridgeMode && loc.GetBridgePileName()) {
                return pileWithoutBridgeMode();
            }

            if (Self->Dirty.FreeIds.Empty())
                return Error(TStatus::ERROR_TEMP, "No free node IDs", ctx);

            NodeId = Self->Dirty.FreeIds.FirstNonZeroBit();

            Node = MakeHolder<TNodeInfo>(NodeId, rec.GetAddress(), host, rec.GetResolveHost(), port, loc);
            Node->AuthorizedByCertificate = rec.GetAuthorizedByCertificate();
            Node->Lease = 1;
            if (rec.GetFixedNodeId()) {
                Node->Expire = TInstant::Max();
                Node->ExpireV2 = TInstant::Max();
                Node->AliveUntil = TInstant::Max();
            } else {
                Node->Expire = Self->Dirty.Epoch.NextEnd;
                Node->ExpireV2 = Self->Dirty.Epoch.NextEnd + Self->Dirty.LeaseDuration;
                Node->AliveUntil = Self->Dirty.Epoch.NextEnd;
            }
            Node->Liveness = ENodeLiveness::Alive;
            Node->Version = Self->Dirty.Epoch.Version + 1;
            Node->State = ENodeState::Active;

            if (Self->EnableStableNodeNames) {
                Node->ServicedSubDomain = ServicedSubDomain;
                Node->SlotIndex = Self->Dirty.SlotIndexesPools[Node->ServicedSubDomain].AcquireLowestFreeIndex();
            }

            Self->Dirty.DbAddNode(*Node, txc);
            Self->Dirty.RegisterNewNode(*Node);
        }

        Response->Record.MutableStatus()->SetCode(TStatus::OK);
        if (ShouldUpdateVersion()) {
            Self->Dirty.UpdateEpochVersion();
            Self->Dirty.DbUpdateEpochVersion(Self->Dirty.Epoch.Version, txc);
        }

        return true;
    }

    void Complete(const TActorContext &ctx) override
    {
        YDB_LOG_DEBUG_CTX(ctx, "TTxRegisterNode Complete");

        if (Response->Record.GetStatus().GetCode() != TStatus::OK) {
            return Reply(ctx);
        }

        if (Node) {
            Self->Committed.RegisterNewNode(*Node);
        }

        auto &node = Self->Committed.Nodes.at(NodeId);
        if (NewLocation) {
            Self->Committed.UpdateLocation(node, *NewLocation);
        }

        if (FixNodeId) {
            Self->Committed.FixNodeId(node);
        } else if (ExtendLease) {
            Self->Committed.ExtendLease(node);
        }

        if (UpdateNodeAuthorizedByCertificate) {
            node.AuthorizedByCertificate = Event->Get()->Record.GetAuthorizedByCertificate();
        }

        if (AllocateSlotIndex) {
            node.SlotIndex = Self->Committed.SlotIndexesPools[ServicedSubDomain].AcquireLowestFreeIndex();
        } else if (SlotIndexSubdomainChanged) {
            if (node.SlotIndex.has_value()) {
                Self->Committed.SlotIndexesPools[node.ServicedSubDomain].Release(node.SlotIndex.value());
            }
            node.ServicedSubDomain = ServicedSubDomain;
            node.SlotIndex = Self->Committed.SlotIndexesPools[ServicedSubDomain].AcquireLowestFreeIndex();
        }

        if (ShouldUpdateVersion()) {
            Self->Committed.UpdateEpochVersion();
            Self->AddNodeToEpochCache(node);
            Self->AddNodeToUpdateNodesLog(node);
            Self->ScheduleProcessSubscribersQueue(ctx);
        }

        Reply(ctx);

        Self->UpdateCommittedStateCounters();
    }

private:
    TEvNodeBroker::TEvRegistrationRequest::TPtr Event;
    const NActors::TScopeId ScopeId;
    const TSubDomainKey ServicedSubDomain;
    TString ResolveError;
    TBridgeInfo::TPtr BridgeInfo;
    // the location stored when it changes; it may differ from the requested one in pile name
    std::optional<TNodeLocation> NewLocation;
    TAutoPtr<TEvNodeBroker::TEvRegistrationResponse> Response;
    THolder<TNodeInfo> Node;
    ui32 NodeId;
    bool ExtendLease;
    bool FixNodeId;
    bool UpdateNodeAuthorizedByCertificate;
    bool AllocateSlotIndex;
    bool SlotIndexSubdomainChanged;
};

ITransaction *TNodeBroker::CreateTxRegisterNode(TEvPrivate::TEvResolvedRegistrationRequest::TPtr &ev)
{
    return new TTxRegisterNode(this, ev);
}

} // NNodeBroker
} // NKikimr
