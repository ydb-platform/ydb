#include "agent_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    TRequestInFlight::TRequestInFlight(ui64 id, TRequestSender *sender, TRequestContext::TPtr context,
            TCancelCallback cancelCallback, bool toBlobDepotTablet)
        : Id(id)
        , Sender(sender)
        , Context(std::move(context))
        , CancelCallback(std::move(cancelCallback))
        , ToBlobDepotTablet(toBlobDepotTablet)
    {
        Sender->RegisterRequestInFlight(this);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // TRequestSender class

    TRequestSender::TRequestSender(TBlobDepotAgent& agent)
        : Agent(agent)
    {}

    TRequestSender::~TRequestSender() {
        ClearRequestsInFlight();
    }

    void TRequestSender::ClearRequestsInFlight() {
        RequestsInFlight.ForEach([this](TRequestInFlight *requestInFlight) {
            auto& map = requestInFlight->ToBlobDepotTablet ? Agent.TabletRequestInFlight : Agent.OtherRequestInFlight;
            auto node = map.extract(requestInFlight->Id);
            Y_ABORT_UNLESS(node);

            if (requestInFlight->CancelCallback) {
                requestInFlight->CancelCallback();
            }
        });
    }

    void TRequestSender::OnRequestComplete(TRequestInFlight& requestInFlight, TResponse response,
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay) {
        if (executionRelay) {
            const size_t num = SubrequestRelays.erase(executionRelay);
            Y_ABORT_UNLESS(num);
        }
        if (dynamic_cast<TBridgeGenerationCheck*>(requestInFlight.Context.get())) {
            auto& query = dynamic_cast<TBlobDepotAgent::TQuery&>(*this);
            if (auto *scan = std::get_if<TEvBlobDepot::TEvBridgeScanResult*>(&response)) {
                query.HandleGenerationCheck((*scan)->Record);
            } else {
                query.EndWithError(NKikimrProto::ERROR, "BlobDepot tablet disconnected");
            }
        } else {
            ProcessResponse(requestInFlight.Id, std::move(requestInFlight.Context), std::move(response));
        }
    }

    void TRequestSender::RegisterRequestInFlight(TRequestInFlight *requestInFlight) {
        RequestsInFlight.PushBack(requestInFlight);
    }

    TString TRequestSender::ToString(const TResponse& response) {
        auto printer = [](auto& value) -> TString {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, TTabletDisconnected>) {
                return "TTabletDisconnected";
            } else if constexpr (std::is_same_v<T, TS3PutResult>) {
                return value.Error.value_or("OK");
            } else if constexpr (std::is_same_v<T, TKeyResolved>) {
                return "TKeyResolved";
            } else {
                return value->ToString();
            }
        };
        return std::visit(printer, response);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // TBlobDepotAgent machinery

    void TBlobDepotAgent::RegisterRequest(ui64 id, TRequestSender *sender, TRequestContext::TPtr context,
            TRequestInFlight::TCancelCallback cancelCallback, bool toBlobDepotTablet,
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay) {
        TRequestsInFlight& map = toBlobDepotTablet ? TabletRequestInFlight : OtherRequestInFlight;
        const bool inserted = map.emplace(id, sender, std::move(context), std::move(cancelCallback),
            toBlobDepotTablet).second;
        Y_ABORT_UNLESS(inserted);
        if (executionRelay) {
            sender->SubrequestRelays.emplace(executionRelay);
        }
    }

    template<typename TEvent>
    void TBlobDepotAgent::HandleTabletResponse(TAutoPtr<TEventHandle<TEvent>> ev) {
        YDB_LOG_DEBUG("HandleTabletResponse",
            {"marker", "BDA16"},
            {"agentId", LogId},
            {"id", ev->Cookie},
            {"type", TypeName<TEvent>()},
            {"sender", ev->Sender},
            {"pipeServerId", PipeServerId},
            {"match", ev->Sender == PipeServerId});
        if (ev->Sender == PipeServerId) {
            Y_ABORT_UNLESS(IsConnected || ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult);
            if constexpr (std::is_same_v<TEvent, TEvBlobDepot::TEvCommitBlobSeqResult>) {
                // Credit belongs to the pipe even if the PUT timed out before its reply arrived.
                if (const ui64 granted = ev->Get()->Record.GetGrantedHotWriteBytes()) {
                    HotWriteCreditAvailable += granted;
                    ProcessHotWriteCreditQueue();
                }
            }
            if constexpr (requires { ev->Get()->Record.GetBridgeGroupGeneration(); }) {
                if (auto it = TabletRequestInFlight.find(ev->Cookie); it != TabletRequestInFlight.end()) {
                    if (auto *query = dynamic_cast<TQuery*>(it->Sender)) {
                        if (ev->Get()->Record.HasBridgeGroupGeneration()) {
                            query->RacingGeneration = ev->Get()->Record.GetBridgeGroupGeneration();
                        }
                    }
                }
            }
            OnRequestComplete(ev->Cookie, ev->Get(), TabletRequestInFlight);
        }
    }

    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvRegisterAgentResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvAllocateIdsResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvHotWriteCreditResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvBlockResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvQueryBlocksResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvCollectGarbageResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvCommitBlobSeqResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvBridgeScanResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvResolveResult::TPtr ev);
    template void TBlobDepotAgent::HandleTabletResponse(TEvBlobDepot::TEvPrepareWriteS3Result::TPtr ev);

    template<typename TEvent>
    void TBlobDepotAgent::HandleOtherResponse(TAutoPtr<TEventHandle<TEvent>> ev) {
        YDB_LOG_DEBUG("HandleOtherResponse",
            {"marker", "BDA17"},
            {"agentId", LogId},
            {"id", ev->Cookie},
            {"type", TypeName<TEvent>()},
            {"msg", *ev->Get()});
        Y_ABORT_UNLESS(ev->Get()->ExecutionRelay);
        OnRequestComplete(ev->Cookie, ev->Get(), OtherRequestInFlight, std::move(ev->Get()->ExecutionRelay));
    }

    template void TBlobDepotAgent::HandleOtherResponse(TEvBlobStorage::TEvGetResult::TPtr ev);
    template void TBlobDepotAgent::HandleOtherResponse(TEvBlobStorage::TEvPutResult::TPtr ev);
    template void TBlobDepotAgent::HandleOtherResponse(TEvBlobStorage::TEvCheckIntegrityResult::TPtr ev);

    TBlobDepotAgent::TRequestsInFlight::node_type TBlobDepotAgent::ExtractRequest(ui64 id, TRequestsInFlight& map) {
        auto node = map.extract(id);
        if (node) {
            node.value().Unlink();
        }
        return node;
    }

    void TBlobDepotAgent::OnRequestComplete(ui64 id, TResponse response, TRequestsInFlight& map,
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay) {
        if (auto node = ExtractRequest(id, map)) {
            auto& requestInFlight = node.value();
            requestInFlight.Sender->OnRequestComplete(requestInFlight, std::move(response), std::move(executionRelay));
        }
    }

    void TBlobDepotAgent::DropTabletRequest(ui64 id) {
        const size_t numErased = TabletRequestInFlight.erase(id);
        Y_ABORT_UNLESS(numErased == 1);
    }

} // NKikimr::NBlobDepot
