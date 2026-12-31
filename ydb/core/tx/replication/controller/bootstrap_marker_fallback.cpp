#include "bootstrap_marker.h"
#include "private_events.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NReplication::NController {

namespace {

// The S3 wrapper is not built on Windows.
class TBootstrapMarkerVerifierFallback: public TActorBootstrapped<TBootstrapMarkerVerifierFallback> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER;
    }

    explicit TBootstrapMarkerVerifierFallback(const TActorId& parent, ui64 rid)
        : Parent(parent)
        , ReplicationId(rid)
    {
    }

    void Bootstrap() {
        Send(Parent, new TEvPrivate::TEvBootstrapMarkerVerified(ReplicationId,
            "Verifying a bootstrap snapshot in S3 is not supported on Windows"));
        PassAway();
    }

private:
    const TActorId Parent;
    const ui64 ReplicationId;

}; // TBootstrapMarkerVerifierFallback

} // anonymous namespace

IActor* CreateBootstrapMarkerVerifier(const TActorId& parent, ui64 rid,
        const TBootstrapStorage&, const TString&, ui64, TVector<TString>&&)
{
    return new TBootstrapMarkerVerifierFallback(parent, rid);
}

}
