#pragma once

#include <ydb/library/grpc/server/grpc_server.h>
#include <ydb/public/api/grpc/draft/ydb_database_management_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/core/grpc_services/base/base_service.h>

namespace NKikimr {
namespace NGRpcService {

class TGRpcCmsService
    : public TGrpcServiceBase<Ydb::Cms::V1::CmsService>
{
public:
    using TGrpcServiceBase<Ydb::Cms::V1::CmsService>::TGrpcServiceBase;
private:
    void SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger);
};

class TGRpcDatabaseManagementService final : public TGrpcServiceBase<Ydb::DatabaseManagement::V1::DatabaseManagementService> {
public:
    using TGrpcServiceBase::TGrpcServiceBase;

private:
    void SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) override;
};

} // namespace NGRpcService
} // namespace NKikimr
