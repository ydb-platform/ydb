#pragma once

#include <ydb/public/api/grpc/ydb_scheme_v1.grpc.pb.h>

namespace NYdb::NDump {

class TRestoreSchemeService : public Ydb::Scheme::V1::SchemeService::Service {
public:
    grpc::Status DescribePath(grpc::ServerContext*, const Ydb::Scheme::DescribePathRequest* request,
        Ydb::Scheme::DescribePathResponse* response) override
    {
        Ydb::Scheme::DescribePathResult result;
        result.mutable_self()->set_name(request->path());
        result.mutable_self()->set_type(Ydb::Scheme::Entry::DATABASE);
        auto& operation = *response->mutable_operation();
        operation.set_ready(true);
        operation.set_status(Ydb::StatusIds::SUCCESS);
        operation.mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status ListDirectory(grpc::ServerContext*, const Ydb::Scheme::ListDirectoryRequest* request,
        Ydb::Scheme::ListDirectoryResponse* response) override
    {
        Ydb::Scheme::ListDirectoryResult result;
        result.mutable_self()->set_name(request->path());
        result.mutable_self()->set_type(Ydb::Scheme::Entry::DATABASE);
        auto& operation = *response->mutable_operation();
        operation.set_ready(true);
        operation.set_status(Ydb::StatusIds::SUCCESS);
        operation.mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }
};

} // namespace NYdb::NDump
