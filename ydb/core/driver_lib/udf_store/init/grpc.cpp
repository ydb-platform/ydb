#include "initializers.h"
#include "ydb_udf.h"

#include <ydb/core/base/grpc_service_factory.h>

namespace NKikimr {

void RegisterUdfGrpcService(TGrpcServiceFactory& factory) {
    factory.Register("udf", [](NActors::TActorSystem* actorSystem, TIntrusivePtr<::NMonitoring::TDynamicCounters> counters,
                                NActors::TActorId requestProxy, bool rlAllowed)
        {
            return MakeIntrusive<NGRpcService::TGRpcYdbUdfService>(actorSystem, counters, requestProxy, rlAllowed);
        });
}

}   // namespace NKikimr
