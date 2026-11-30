#pragma once

#include <ydb/library/actors/core/actorsystem_fwd.h>

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>

#include <ydb/library/grpc/server/grpc_server.h>

#include <ydb/core/grpc_services/base/base_service.h>


namespace NKikimr {
namespace NGRpcService {

 class IRequestOpCtx;
 class IFacilityProvider;

 class TGRpcDiscoveryService
     : public TGrpcServiceBase<Ydb::Discovery::V1::DiscoveryService>
 {
  public:
     using TGrpcServiceBase<Ydb::Discovery::V1::DiscoveryService>::TGrpcServiceBase;

     void SetServerOptions(const NYdbGrpc::TServerOptions& options) override {
         TGrpcServiceBase::SetServerOptions(options);
         MaxInFlight_ = options.MaxGlobalRequestInFlight;
     }

     void SetGlobalLimiterHandle(NYdbGrpc::TGlobalLimiter* limiter) override {
         TGrpcServiceBase::SetGlobalLimiterHandle(limiter);
         ListenerLimiter_ = limiter;
     }

  private:
     void SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) override;

     bool HasLongPollCapacity() const {
         // Keep half of this listener's slots available for ordinary RPCs.
         return !ListenerLimiter_ || !MaxInFlight_ || ListenerLimiter_->GetCurrentInFlight() <= MaxInFlight_ / 2;
     }

     const NYdbGrpc::TGlobalLimiter* ListenerLimiter_ = nullptr;
     i64 MaxInFlight_ = 0;
 };

} // namespace NGRpcService
} // namespace NKikimr
