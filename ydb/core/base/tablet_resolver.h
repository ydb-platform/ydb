#pragma once
#include "defs.h"
#include "events.h"

#include <ydb/core/protos/base.pb.h>
#include <ydb/library/actors/core/event_local.h>
#include <util/generic/vector.h>
#include <util/stream/str.h>
#include <util/string/builder.h>

namespace NKikimr {

struct TEvTabletResolver {
    enum EEv {
        EvForward = EventSpaceBegin(TKikimrEvents::ES_TABLETRESOLVER),
        EvTabletProblem,
        EvNodeProblem,

        EvForwardResult = EvForward + 1 * 512,

        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_TABLETRESOLVER), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_TABLETRESOLVER)");

    struct TEvForward : public TEventLocal<TEvForward, EvForward> {
        ///
        enum class EResolvePrio : ui8 {
            ResPrioDisallow,
            ResPrioAllow,
            ResPrioPrefer,
            ResPrioForce,
        };

        ///
        struct TResolveFlags {
            EResolvePrio LocalNodePrio;
            EResolvePrio LocalDcPrio;
            EResolvePrio FollowerPrio;

            /**
             * The specific follower ID to connect to.
             *
             * @note Specifying followerId == 0 here implies connecting to the leader.
             *       In this case SetAllowFollower(false) should also be called.
             *       To connect to a specific follower, call the SetForceFollower(true)
             *       and set this field to the follower ID to connect to.
             *
             * @warning If this field is specified and the follower with the given follower ID
             *          does not exist, the request will fail with an error.
             */
            std::optional<ui32> FollowerId;

            TResolveFlags()
                : LocalNodePrio(EResolvePrio::ResPrioAllow)
                , LocalDcPrio(EResolvePrio::ResPrioPrefer)
                , FollowerPrio(EResolvePrio::ResPrioDisallow)
            {}

            static constexpr ui32 MaxTabletPriority() { return 4; }

            ui32 GetTabletPriority(bool isLocalNode, bool isLocalDc, bool isFollower) const {
                if (isLocalNode && (LocalNodePrio == EResolvePrio::ResPrioDisallow) ||
                    isLocalDc && (LocalDcPrio == EResolvePrio::ResPrioDisallow) ||
                    isFollower && (FollowerPrio == EResolvePrio::ResPrioDisallow) ||
                    !isLocalNode && (LocalNodePrio == EResolvePrio::ResPrioForce) ||
                    !isLocalDc && (LocalDcPrio == EResolvePrio::ResPrioForce) ||
                    !isFollower && (FollowerPrio == EResolvePrio::ResPrioForce))
                {
                    return 0;
                }

                ui32 prio = 1;
                if (isLocalNode && (LocalNodePrio == EResolvePrio::ResPrioPrefer))
                    prio |= 2;
                if (isLocalDc && (LocalDcPrio == EResolvePrio::ResPrioPrefer))
                    prio |= 8;
                if (isFollower && (FollowerPrio == EResolvePrio::ResPrioPrefer))
                    prio |= 4;
                return prio;
            }

            bool AllowFollower() const { return FollowerPrio != EResolvePrio::ResPrioDisallow; }

            void SetAllowFollower(bool flag, bool allowMeansPrefer = true) {
                FollowerPrio = EResolvePrio::ResPrioDisallow;
                if (flag)
                    FollowerPrio = (allowMeansPrefer ? EResolvePrio::ResPrioPrefer : EResolvePrio::ResPrioAllow);
            }

            void SetForceFollower(bool flag) {
                if (flag)
                    FollowerPrio = EResolvePrio::ResPrioForce;
            }

            /**
             * Configure the Tablet Resolver to select a specific follower ID.
             *
             * @note If the followerId argument is set to 0, the Tablet Resolver
             *       will be configured to select only the tablet leader,
             *       which is equivalent to calling SetAllowFollower(false).
             *
             * @note If the followerId argument is set to a non-zero value,
             *       the Tablet Resolver will be configured to select only
             *       the specific tablet follower, which implies calling
             *       SetForceFollower(true).
             *
             * @warning If a specific follower ID is requested and the given follower ID
             *          does not exist, the request will fail with an error.
             *
             * @param followerId The follower ID to select
             */
            void SetFollowerId(ui32 followerId) {
                FollowerId = followerId;
                SetAllowFollower(followerId != 0);
            }

            void SetPreferLocal(bool flag) {
                if (flag && LocalNodePrio < EResolvePrio::ResPrioPrefer)
                    LocalNodePrio = EResolvePrio::ResPrioPrefer;
            }

            void SetForceLocal(bool flag) {
                if (flag)
                    LocalNodePrio = EResolvePrio::ResPrioForce;
            }

            TString ToString() const {
                TStringStream str;
                str << (ui32) LocalNodePrio << ':'
                    << (ui32) LocalDcPrio << ':'
                    << (ui32) FollowerPrio << ':'
                    << ((FollowerId) ? ::ToString(*FollowerId) : TString("(undefined)"));
                return str.Str();
            }
        };

        ///
        enum class EActor : ui8 {
            Tablet,
            SysTablet,
        };

        const ui64 TabletID;
        THolder<IEventHandle> Ev;
        TResolveFlags ResolveFlags;
        EActor Actor;
        // Local discovery requests can ask for more endpoints from the same
        // priority group. Prefer these existing pipes within that group.
        ui32 MaxEndpoints = 1;
        TVector<TActorId> PreferredTablets;
        // Prefer other eligible system tablet actors if a handshake timed out.
        TVector<TActorId> AvoidTablets;
        // Return these routes only if there are no other eligible endpoints.
        TVector<TActorId> UnavailableTablets;

        TEvForward(ui64 tabletId, IEventHandle *ev, TResolveFlags flags = TResolveFlags(), EActor actor = EActor::Tablet)
            : TabletID(tabletId)
            , Ev(ev)
            , ResolveFlags(flags)
            , Actor(actor)
        {}

        TString ToString() const {
            TStringStream str;
            str << "{EvForward TabletID: " << TabletID;
            str << " Ev: " << (Ev ? Ev->ToString() : "nullptr");
            str << " Flags: " << ResolveFlags.ToString();
            str << "}";
            return str.Str();
        }

        TActorId SelectActor(const TActorId& tablet, const TActorId& sysTablet) const {
            switch (Actor) {
                case EActor::Tablet:
                    return tablet;
                case EActor::SysTablet:
                    return sysTablet;
            }
        }
    };

    struct TEvTabletProblem : public TEventLocal<TEvTabletProblem, EvTabletProblem> {
        enum class EReason { Unavailable, FollowerPromoted, ActorGone };

        const ui64 TabletID;
        const TActorId Actor;
        const EReason Reason;

        TEvTabletProblem(ui64 tabletId, const TActorId& actor, EReason reason = EReason::Unavailable)
            : TabletID(tabletId)
            , Actor(actor)
            , Reason(reason)
        {}

        TString ToString() const {
            TStringStream str;
            str << "{EvTabletProblem TabletID: " << TabletID;
            str << " Actor: " << Actor;
            if (Reason == EReason::FollowerPromoted) {
                str << " FollowerPromoted";
            } else if (Reason == EReason::ActorGone) {
                str << " ActorGone";
            }
            str << "}";
            return str.Str();
        }
    };

    struct TEvNodeProblem : public TEventLocal<TEvNodeProblem, EvNodeProblem> {
        const ui32 NodeId;
        const ui64 CacheEpoch;

        TEvNodeProblem(ui32 nodeId, ui64 cacheEpoch)
            : NodeId(nodeId)
            , CacheEpoch(cacheEpoch)
        {}

        TString ToString() const {
            return TStringBuilder()
                << "{EvNodeProblem NodeId: " << NodeId
                << " CacheEpoch: " << CacheEpoch
                << "}";
        }
    };

    struct TEvForwardResult : public TEventLocal<TEvForwardResult, EvForwardResult> {
        struct TEndpoint {
            TActorId Tablet;
            TActorId TabletActor;
            bool Leader;
        };

        const NKikimrProto::EReplyStatus Status;

        ui64 TabletID;
        TActorId TabletActor;
        TActorId Tablet;
        ui64 CacheEpoch;
        TVector<TEndpoint> Endpoints;

        TEvForwardResult(NKikimrProto::EReplyStatus status, ui64 tabletId)
            : Status(status)
            , TabletID(tabletId)
            , CacheEpoch(0)
        {}

        TEvForwardResult(ui64 tabletId, const TActorId &tabletActor, const TActorId &tablet, ui64 cacheEpoch)
            : Status(NKikimrProto::OK)
            , TabletID(tabletId)
            , TabletActor(tabletActor)
            , Tablet(tablet)
            , CacheEpoch(cacheEpoch)
        {}

        TString ToString() const {
            TStringStream str;
            str << "{EvForwardResult Status: " << (ui32)Status;
            str << " TabletID: " << TabletID;
            str << " TabletActor: " << TabletActor.ToString();
            str << " Tablet: " << Tablet.ToString();
            str << " CacheEpoch: " << CacheEpoch;
            str << "}";
            return str.Str();
        }
    };
};

struct TTabletResolverConfig : public TThrRefBase {
    ui64 TabletCacheLimit;

    TTabletResolverConfig()
        : TabletCacheLimit(500000)
    {}
};

IActor* CreateTabletResolver(const TIntrusivePtr<TTabletResolverConfig> &config);
TActorId MakeTabletResolverID();

}
