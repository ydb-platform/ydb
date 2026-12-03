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

  private:
     void SetServerOptions(const NYdbGrpc::TServerOptions& options) override {
         TGrpcServiceBase::SetServerOptions(options);
         MaxInFlight_ = options.MaxGlobalRequestInFlight;
     }

     size_t MaxInFlight_ = 0;
     void SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) override;
 };

} // namespace NGRpcService
} // namespace NKikimr
