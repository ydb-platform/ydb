#pragma once

#include "defs.h"

#include "ddisk.h"

#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/wilson_ids/wilson.h>

#include <set>

namespace NKikimr::NDDisk {
    class TWritePersistentBuffersRequestActor : public TActor<TWritePersistentBuffersRequestActor> {
        struct TReadInflight {
            TActorId Sender;
            ui64 Cookie;
            ui64 TabletId;
            ui32 TabletGeneration;
            ui32 DirectBlockGroupIndex;
            ui32 RequestGeneration;
            ui64 Lsn;
            ui32 Timeout;
            std::vector<std::tuple<ui32, ui32, ui32>> PersistentBufferIds;
        };

        struct TInflight {
            struct TPersistentBufferInflight {
                ui32 NodeId;
                ui32 PDiskId;
                ui32 DDiskSlotId;
                bool Received;
                bool Replied;
                NKikimrBlobStorage::NDDisk::TReplyStatus::E Status;
                TString ErrorReason;
                double FreeSpace;
                double PDiskNormalizedOccupancy;
            };

            TActorId Sender;
            ui64 Cookie;
            std::unordered_map<ui64, TPersistentBufferInflight> Inflights;
            ui32 Received = 0;
            NWilson::TSpan Span;
        };

        struct TNodeSubscription {
            // A live session stays subscribed after its last pending part completes.
            ui64 LastPartCookie = 0;
            std::set<ui64> PendingParts;
        };

        std::unordered_map<ui64, ui64> InflightParts;
        std::unordered_map<ui64, TInflight> Inflights;
        std::unordered_map<ui64, TReadInflight> ReadInflights;
        std::unordered_map<ui32, TNodeSubscription> Subscriptions;
        ui64 NextCookie = 0;
        TActorId ParentId;

        void PassAway() override;
        void Timeout(TEvents::TEvWakeup::TPtr &ev);
        void CheckReply(ui64 cookie);
        void Reply(ui64 cookie);
        void ReplyAndFinish(ui64 cookie);
        void CompletePart(
            ui64 partCookie,
            NKikimrBlobStorage::NDDisk::TReplyStatus::E status,
            TString errorReason,
            double freeSpace,
            double pdiskNormalizedOccupancy);
        void Handle(TEvReadPersistentBufferResult::TPtr ev);
        void Handle(TEvWritePersistentBufferResult::TPtr ev);
        void Handle(TEvWritePersistentBuffers::TPtr ev);
        void Handle(TEvReadThenWritePersistentBuffers::TPtr ev);
        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev);
        void Handle(TEvents::TEvUndelivered::TPtr ev);

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_PERSISTENT_BUFFER_RA;
        }

        TWritePersistentBuffersRequestActor(TActorId parentId);

        STFUNC(StateFunc);
    };

} // NKikimr::NDDisk
