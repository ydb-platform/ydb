#include "ddisk_actor.h"


#define YDB_LOG_THIS_FILE_COMPONENT BS_DDISK

namespace NKikimr::NDDisk {

    TConnectionToken TDDiskActor::IssueConnectionToken(ui32 connectionIndex, TConnectionInfo& connection) {
        if (++connection.TokenSequenceNo == 0) {
            ++connection.TokenSequenceNo;
        }

        return TConnectionToken::Make(
            connectionIndex,
            connection.TokenSequenceNo,
            static_cast<ui16>(BaseInfo.PDiskActorID.NodeId()),
            static_cast<ui16>(BaseInfo.PDiskId),
            static_cast<ui16>(BaseInfo.VDiskSlotId),
            RandomNumber<ui64>()
        );
    }

    void TDDiskActor::RememberConnectionToken(TConnectionInfo& connection, EConnectionTokenInvalidationReason reason) {
        if (!connection.Token) {
            return;
        }

        ui8 nextIdx = connection.NextPreviousTokenIndex;
        auto& prevTokens = connection.PreviousTokens;
        TPreviousConnectionTokenInfo& previous = prevTokens[nextIdx];
        previous.Token = connection.Token;
        previous.TabletId = connection.TabletId;
        previous.DirectBlockGroupIndex = connection.DirectBlockGroupIndex;
        previous.Generation = connection.Generation;
        previous.DDiskSessionSeqNo = connection.DDiskSessionSeqNo;
        previous.InvalidationReason = reason;
        previous.Valid = true;
        connection.NextPreviousTokenIndex = (nextIdx + 1) % prevTokens.size();
    }

    void TDDiskActor::Handle(TEvConnect::TPtr ev) {
        const auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("TDDiskActor::Handle(TEvConnect)",
            {"marker", "BSDD00"},
            {"DDiskId", DDiskId},
            {"record", record});

        const TQueryCredentials creds(record.GetCredentials());

        using TCreds = NKikimrBlobStorage::NDDisk::TQueryCredentials;
        auto expectedRequestKind = IsPersistentBufferActor
            ? TCreds::REQUEST_KIND_TO_PERSISTENT_BUFFER
            : TCreds::REQUEST_KIND_TO_DDISK;
        if (creds.RequestKind != expectedRequestKind) {
            SendReply(*ev, std::make_unique<TEvConnectResult>(
                NKikimrBlobStorage::NDDisk::TReplyStatus::INCORRECT_REQUEST,
                TString("connection kind does not match recipient")));
            return;
        }

        TConnectionKey connectionKey{
            creds.TabletId,
            creds.DirectBlockGroupIndex
        };
        const auto isObsolete = [&](ui32 generation, ui64 ddiskSessionSeqNo) {
            return creds.Generation < generation ||
                (!IsPersistentBufferActor &&
                 creds.Generation == generation &&
                 creds.DDiskSessionSeqNo < ddiskSessionSeqNo);
        };

        if (const auto lost = LostConnections.find(connectionKey); lost != LostConnections.end()) {
            // there is no connection: it was lost with its interconnect session and not superseded yet
            if (isObsolete(lost->second.Generation, lost->second.DDiskSessionSeqNo)) {
                SendReply(*ev, std::make_unique<TEvConnectResult>(NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED));
                return;
            }
            LostConnections.erase(lost);
        }

        auto [it, inserted] = ConnectionIndexBySession.try_emplace(connectionKey);

        if (inserted) {
            if (!FreeConnectionIndices.empty()) {
                it->second = FreeConnectionIndices.back();
                FreeConnectionIndices.pop_back();
            } else {
                Y_ABORT_UNLESS(Connections.size() < Max<ui32>());
                it->second = Connections.size();
                Connections.emplace_back();
            }
        }

        ui32 connectionIndex = it->second;
        TConnectionInfo& connection = Connections[connectionIndex];
        bool sameSession = false;

        if (!inserted && connection.Active) {
            if (isObsolete(connection.Generation, connection.DDiskSessionSeqNo)) {
                // this is definitely obsolete tablet/session trying to reach us, reject
                SendReply(*ev, std::make_unique<TEvConnectResult>(NKikimrBlobStorage::NDDisk::TReplyStatus::BLOCKED));
                return;
            }
            sameSession =
                creds.Generation == connection.Generation &&
                (IsPersistentBufferActor || creds.DDiskSessionSeqNo == connection.DDiskSessionSeqNo);
        }

        if (!sameSession && connection.Active) {
            RememberConnectionToken( connection, EConnectionTokenInvalidationReason::Reconnect);
        }

        connection.TabletId = creds.TabletId;
        connection.DirectBlockGroupIndex = creds.DirectBlockGroupIndex;
        connection.Generation = creds.Generation;
        connection.DDiskSessionSeqNo = creds.DDiskSessionSeqNo;
        connection.NodeId = ev->Sender.NodeId();
        connection.InterconnectSessionId = ev->InterconnectSession;
        if (!connection.Active && !IsPersistentBufferActor) {
            TabletStats.AddSessions(creds.TabletId, 1, TActivationContext::Monotonic());
            NotifyTabletStats();
        }
        connection.Active = true;
        if (!sameSession) {
            connection.Token = IssueConnectionToken(connectionIndex, connection);
        }

        YDB_LOG_DEBUG("TDDiskActor::Handle(TEvConnect) sending OK",
            {"marker", "BSDD11"},
            {"DDiskId", DDiskId},
            {"recipient", ev->Sender},
            {"ICSession", ev->InterconnectSession});
        auto result = std::make_unique<TEvConnectResult>(NKikimrBlobStorage::NDDisk::TReplyStatus::OK, std::nullopt,
                DDiskInstanceGuid, connection.Token);
        SendReply(*ev, std::move(result));

        if (ev->InterconnectSession && SubscribedInterconnectSessions.insert(ev->InterconnectSession).second) {
            // the session reports its loss with TEvNodeDisconnected, or the subscription comes back undelivered
            Send(ev->InterconnectSession, NActors::NewEvent<TEvents::TEvSubscribe>(), IEventHandle::FlagTrackDelivery);
        }
    }

    void TDDiskActor::Handle(TEvDisconnect::TPtr ev) {
        if (!CheckQuery(*ev, nullptr)) {
            return;
        }

        const auto& record = ev->Get()->Record;
        TQueryCredentials creds(record.GetCredentials());
        TConnectionKey connectionKey{
            creds.TabletId,
            creds.DirectBlockGroupIndex
        };
        auto &connectionDict = ConnectionIndexBySession;

        if (auto it = connectionDict.find(connectionKey); it != connectionDict.end()) {
            DeactivateConnection(it, EConnectionTokenInvalidationReason::Disconnect);
        }
        SendReply(*ev, std::make_unique<TEvDisconnectResult>(NKikimrBlobStorage::NDDisk::TReplyStatus::OK));
    }

    void TDDiskActor::DeactivateConnection(THashMap<TConnectionKey, ui32>::iterator it, EConnectionTokenInvalidationReason reason) {
        TConnectionInfo& connection = Connections[it->second];
        RememberConnectionToken(connection, reason);
        if (!IsPersistentBufferActor) {
            TabletStats.AddSessions(connection.TabletId, -1, TActivationContext::Monotonic());
            NotifyTabletStats();
        }
        connection.Active = false;
        connection.Token = {};
        FreeConnectionIndices.push_back(it->second);
        ConnectionIndexBySession.erase(it);
    }

    void TDDiskActor::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev) {
        HandleInterconnectSessionLost(ev->Sender);
    }

    void TDDiskActor::HandleInterconnectSessionLost(const TActorId& sessionId) {
        SubscribedInterconnectSessions.erase(sessionId);

        // A connection that has already moved to another session keeps working.
        ui32 deactivated = 0;
        for (auto it = ConnectionIndexBySession.begin(); it != ConnectionIndexBySession.end(); ) {
            const auto current = it++;
            const TConnectionInfo& connection = Connections[current->second];
            if (connection.InterconnectSessionId == sessionId) {
                LostConnections[current->first] = {connection.Generation, connection.DDiskSessionSeqNo};
                DeactivateConnection(current, EConnectionTokenInvalidationReason::InterconnectSessionLost);
                ++deactivated;
            }
        }

        YDB_LOG_DEBUG("TDDiskActor: interconnect session lost",
            {"marker", "BSDD12"},
            {"DDiskId", DDiskId},
            {"ICSession", sessionId},
            {"deactivatedConnections", deactivated});
    }

    void TDDiskActor::DropTabletConnections(ui64 tabletId, ui32 generation, EConnectionTokenInvalidationReason reason,
            std::optional<ui32> directBlockGroupIndex) {
        const auto matches = [&](const TConnectionKey& key) {
            return key.first == tabletId && (!directBlockGroupIndex || key.second == *directBlockGroupIndex);
        };

        for (auto it = LostConnections.begin(); it != LostConnections.end(); ) {
            const auto current = it++;
            if (matches(current->first) && current->second.Generation <= generation) {
                LostConnections.erase(current);
            }
        }

        for (auto it = ConnectionIndexBySession.begin(); it != ConnectionIndexBySession.end(); ) {
            const auto current = it++;
            // a newer generation may have connected while the deletion was in flight
            if (matches(current->first) && Connections[current->second].Generation <= generation) {
                DeactivateConnection(current, reason);
            }
        }
    }

    TDDiskActor::EConnectionResolution TDDiskActor::ResolveConnection(const TQueryCredentials& requestCreds, TQueryCredentials* resolvedCreds) const {
        if (requestCreds.ConnectionToken) {
            ui32 index = requestCreds.ConnectionToken->GetConnectionIndex();
            if (index >= Connections.size()) {
                return EConnectionResolution::InvalidToken;
            }

            const TConnectionInfo* connection = &Connections[index];
            if (!connection->Active || connection->Token != *requestCreds.ConnectionToken) {
                for (const auto& previous : connection->PreviousTokens) {
                    if (previous.Valid && previous.Token == *requestCreds.ConnectionToken) {
                        return EConnectionResolution::StaleToken;
                    }
                }

                return EConnectionResolution::InvalidToken;
            }

            using TCreds = NKikimrBlobStorage::NDDisk::TQueryCredentials;
            auto requestKind = IsPersistentBufferActor
                ? TCreds::REQUEST_KIND_TO_PERSISTENT_BUFFER
                : TCreds::REQUEST_KIND_TO_DDISK;

            *resolvedCreds = TQueryCredentials(
                connection->TabletId,
                connection->Generation,
                connection->DDiskSessionSeqNo,
                DDiskInstanceGuid,
                requestKind,
                connection->DirectBlockGroupIndex
            );
            resolvedCreds->ConnectionToken = requestCreds.ConnectionToken;
            return EConnectionResolution::Resolved;
        }

        if (requestCreds.HasServerContext()) {
            TConnectionKey connectionKey{
                requestCreds.TabletId,
                requestCreds.DirectBlockGroupIndex
            };
            auto it = ConnectionIndexBySession.find(connectionKey);

            if (requestCreds.IsInternal()) {
                // Cross-DDisk fanout may target an actor without a client
                // connection. If the slot exists, preserve the old generation
                // and instance checks.
                if (it != ConnectionIndexBySession.end()) {
                    const TConnectionInfo& connection = Connections[it->second];
                    bool isValid = connection.Active &&
                        connection.Generation == requestCreds.Generation &&
                        (!requestCreds.DDiskInstanceGuid || requestCreds.DDiskInstanceGuid == DDiskInstanceGuid);

                    if (!isValid) {
                        return EConnectionResolution::InvalidToken;
                    }
                } else if (const auto lost = LostConnections.find(connectionKey); lost != LostConnections.end()) {
                    // the connection was lost with its interconnect session; an older generation, or a request
                    // meant for another instance, stays fenced as it was while the connection was active
                    if (requestCreds.Generation < lost->second.Generation ||
                            (requestCreds.DDiskInstanceGuid && requestCreds.DDiskInstanceGuid != DDiskInstanceGuid)) {
                        return EConnectionResolution::InvalidToken;
                    }
                }
            } else {
                // A token-resolved request may re-enter the production
                // executor. Accept its server context only for the exact slot
                // from which it was restored.

                using TCreds = NKikimrBlobStorage::NDDisk::TQueryCredentials;
                auto expectedRequestKind = IsPersistentBufferActor
                    ? TCreds::REQUEST_KIND_TO_PERSISTENT_BUFFER
                    : TCreds::REQUEST_KIND_TO_DDISK;

                if (requestCreds.RequestKind != expectedRequestKind || it == ConnectionIndexBySession.end()) {
                    return EConnectionResolution::InvalidToken;
                }

                const TConnectionInfo& connection = Connections[it->second];
                bool isValid = connection.Active &&
                    connection.Generation == requestCreds.Generation &&
                    connection.DDiskSessionSeqNo == requestCreds.DDiskSessionSeqNo &&
                    (!requestCreds.DDiskInstanceGuid || requestCreds.DDiskInstanceGuid == DDiskInstanceGuid);

                if (!isValid) {
                    return EConnectionResolution::InvalidToken;
                }
            }

            *resolvedCreds = requestCreds;
            return EConnectionResolution::Resolved;
        }

        return EConnectionResolution::InvalidToken;
    }

    TStringBuf TDDiskActor::ConnectionErrorReason(EConnectionResolution resolution) {
        switch (resolution) {
            case EConnectionResolution::Resolved:
                return {};
            case EConnectionResolution::StaleToken:
                return "stale connection token";
            case EConnectionResolution::InvalidToken:
                return "invalid connection token";
        }
        Y_UNREACHABLE();
    }

    TStringBuf TDDiskActor::ConnectionInvalidationReason(EConnectionTokenInvalidationReason reason) {
        switch (reason) {
            case EConnectionTokenInvalidationReason::Reconnect:
                return "reconnect";
            case EConnectionTokenInvalidationReason::Disconnect:
                return "disconnect";
            case EConnectionTokenInvalidationReason::InterconnectSessionLost:
                return "interconnect session lost";
            case EConnectionTokenInvalidationReason::TabletChunksDeleted:
                return "tablet chunks deleted";
            case EConnectionTokenInvalidationReason::GroupChunksDeleted:
                return "direct block group chunks deleted";
            case EConnectionTokenInvalidationReason::PersistentBufferUnregistered:
                return "persistent buffer unregistered";
        }
        Y_UNREACHABLE();
    }

    TString TDDiskActor::DescribeConnectionFailure(const TQueryCredentials& requestCreds, EConnectionResolution resolution) const {
        TStringBuilder reason;
        reason << ConnectionErrorReason(resolution);

        if (!requestCreds.ConnectionToken) {
            return reason;
        }

        const TConnectionToken& token = *requestCreds.ConnectionToken;
        const ui32 index = token.GetConnectionIndex();
        reason
            << " claimedConnectionIndex# " << index
            << " claimedSequenceNo# " << static_cast<ui32>(token.GetSequenceNo())
            << " claimedNodeId# " << token.GetNodeId()
            << " claimedPDiskId# " << token.GetPDiskId()
            << " claimedVSlotId# " << token.GetVSlotId();
        if (index >= Connections.size()) {
            reason << " slot# out-of-range";
            return reason;
        }

        const TConnectionInfo& connection = Connections[index];
        reason
            << " slotActive# " << connection.Active
            << " slotTabletId# " << connection.TabletId
            << " slotDirectBlockGroupIndex# " << connection.DirectBlockGroupIndex
            << " slotGeneration# " << connection.Generation
            << " slotDDiskSessionSeqNo# " << connection.DDiskSessionSeqNo
            << " slotTokenSequenceNo# " << static_cast<ui32>(connection.TokenSequenceNo)
            << " slotNodeId# " << connection.NodeId
            << " slotICSession# " << connection.InterconnectSessionId;

        if (resolution == EConnectionResolution::StaleToken) {
            for (const TPreviousConnectionTokenInfo& previous : connection.PreviousTokens) {
                if (previous.Valid && previous.Token == token) {
                    reason
                        << " previousTabletId# " << previous.TabletId
                        << " previousDirectBlockGroupIndex# " << previous.DirectBlockGroupIndex
                        << " previousGeneration# " << previous.Generation
                        << " previousDDiskSessionSeqNo# " << previous.DDiskSessionSeqNo
                        << " invalidatedBy# " << ConnectionInvalidationReason(previous.InvalidationReason);

                    break;
                }
            }
        }

        return reason;
    }

    void TDDiskActor::SendReply(const IEventHandle& queryEv, std::unique_ptr<IEventBase> replyEv) const {
        SendReply(queryEv.Sender, queryEv.Cookie, queryEv.InterconnectSession, std::move(replyEv));
    }

    void TDDiskActor::SendReply(const TActorId& recipient, ui64 cookie, const TActorId& session,
            std::unique_ptr<IEventBase> replyEv) const {
        auto handle = IEventHandle::CreateUnique(recipient, SelfId(), replyEv.release(), 0, cookie);
        if (session) {
            handle->Rewrite(TEvInterconnect::EvForward, session);
        }
        TActivationContext::Send(std::move(handle));
    }

} // NKikimr::NDDisk
