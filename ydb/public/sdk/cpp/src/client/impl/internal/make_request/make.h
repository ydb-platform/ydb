#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>
#include <ydb/public/api/protos/ydb_common.pb.h>

#include <util/datetime/base.h>

#include <google/protobuf/duration.pb.h>

namespace NYdb::inline Dev {

void SetDuration(const TDuration& duration, google::protobuf::Duration& protoValue);

template <typename TRequestSettings, typename TProtoRequest>
void FillOperationParams(const TRequestSettings& settings, TProtoRequest& params) {
    auto& operationParams = *params.mutable_operation_params();

    if (settings.CancelAfter_) {
        SetDuration(settings.CancelAfter_, *operationParams.mutable_cancel_after());
    }

    if (settings.ForgetAfter_) {
        SetDuration(settings.ForgetAfter_, *operationParams.mutable_forget_after());
    }

    if (settings.OperationTimeout_) {
        SetDuration(settings.OperationTimeout_, *operationParams.mutable_operation_timeout());
    } else if (settings.ClientTimeout_ && settings.ClientTimeout_ != TDuration::Max() && settings.UseClientTimeoutForOperation_) {
        SetDuration(settings.ClientTimeout_, *operationParams.mutable_operation_timeout());
    }

    if (settings.ReportCostInfo_) {
        operationParams.set_report_cost_info(Ydb::FeatureFlag::ENABLED);
    }

    for (const auto& [key, value] : settings.Labels_) {
        (*operationParams.mutable_labels())[key] = value;
    }
}

template <typename TProtoRequest>
TProtoRequest MakeRequest() {
    return TProtoRequest();
}

template <typename TProtoRequest, typename TRequestSettings>
TProtoRequest MakeOperationRequest(const TRequestSettings& settings) {
    auto request = MakeRequest<TProtoRequest>();
    FillOperationParams(settings, request);
    return request;
}


template <typename TProtoRequest>
TProtoRequest* MakeRequestOnArena(google::protobuf::Arena* arena) {
    return google::protobuf::Arena::CreateMessage<TProtoRequest>(arena);
}

template <typename TProtoRequest, typename TRequestSettings>
TProtoRequest* MakeOperationRequestOnArena(const TRequestSettings& settings, google::protobuf::Arena* arena) {
    Y_ASSERT(arena != nullptr);
    auto request = MakeRequestOnArena<TProtoRequest>(arena);
    FillOperationParams(settings, *request);
    return request;
}

} // namespace NYdb
