#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_tablet.h>

#include <ydb/public/api/grpc/draft/ydb_tablet_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/src/client/operation/impl.h>

namespace NYdb::inline Dev::NTablet {

    namespace {

        using TService = Ydb::Tablet::V1::TabletService;

        // Unlike ReassignTablets, these RPCs put status and issues directly in the response.
        template <class TResponse>
        TStatus ReadTabletStatus(const TResponse* response, TPlainStatus status) {
            const auto& reply = response ? *response : TResponse::default_instance();
            if (status.Ok()) {
                NIssue::IssuesFromMessage(reply.issues(), status.Issues);
                if (reply.status() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
                    status.Status = EStatus::CLIENT_INTERNAL_ERROR;
                    status.Issues.AddIssue(NIssue::TIssue("Missing status in tablet service response"));
                } else {
                    status.Status = static_cast<EStatus>(reply.status());
                }
            }
            return TStatus(std::move(status));
        }

    } // namespace

    TExecuteTabletMiniKQLResult::TExecuteTabletMiniKQLResult(TStatus&& status, std::optional<TValue> result)
        : TStatus(std::move(status))
        , Result_(std::move(result))
    {
    }

    const std::optional<TValue>& TExecuteTabletMiniKQLResult::GetResult() const {
        return Result_;
    }

    TReassignTabletsOperation::TReassignTabletsOperation(TStatus&& status, Ydb::Operations::Operation&& operation)
        : TOperation(std::move(status), std::move(operation))
    {
        Ydb::Tablet::ReassignTabletsMetadata metadata;
        GetProto().metadata().UnpackTo(&metadata);
        Metadata_.SelectedTablets = metadata.selected_tablets();
        Metadata_.CompletedTablets = metadata.completed_tablets();
    }

    const TReassignTabletsOperation::TMetadata& TReassignTabletsOperation::Metadata() const {
        return Metadata_;
    }

    class TTabletClient::TImpl: public TClientImplCommon<TTabletClient::TImpl> {
    public:
        TImpl(std::shared_ptr<TGRpcConnectionsImpl>&& connections, const TCommonClientSettings& settings)
            : TClientImplCommon(std::move(connections), settings)
        {
        }

        TAsyncStatus RestartTablet(std::uint64_t tabletId, const TRestartTabletSettings& settings) {
            auto request = MakeRequest<Ydb::Tablet::RestartTabletRequest>();
            request.set_tablet_id(tabletId);
            auto promise = NThreading::NewPromise<TStatus>();
            auto extract = [promise](Ydb::Tablet::RestartTabletResponse* response, TPlainStatus status) mutable {
                promise.SetValue(ReadTabletStatus(response, std::move(status)));
            };
            Connections_->Run<TService, Ydb::Tablet::RestartTabletRequest, Ydb::Tablet::RestartTabletResponse>(
                std::move(request), std::move(extract), &TService::Stub::AsyncRestartTablet, DbDriverState_,
                TRpcRequestSettings::Make(settings, {}, TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint));
            return promise.GetFuture();
        }

        TAsyncExecuteTabletMiniKQLResult ExecuteTabletMiniKQL(std::uint64_t tabletId, const std::string& program,
            const TExecuteTabletMiniKQLSettings& settings)
        {
            auto request = MakeRequest<Ydb::Tablet::ExecuteTabletMiniKQLRequest>();
            request.set_tablet_id(tabletId);
            request.set_program(TStringType{program});
            request.set_dry_run(settings.DryRun_);
            if (settings.Parameters_) {
                *request.mutable_parameters() = TProtoAccessor::GetProtoMap(*settings.Parameters_);
            }

            auto promise = NThreading::NewPromise<TExecuteTabletMiniKQLResult>();
            auto extract = [promise](Ydb::Tablet::ExecuteTabletMiniKQLResponse* response, TPlainStatus status) mutable {
                auto resultStatus = ReadTabletStatus(response, std::move(status));
                std::optional<TValue> result;
                if (response && resultStatus.IsSuccess() && response->has_result()) {
                    auto& value = *response->mutable_result();
                    result.emplace(TType(std::move(*value.mutable_type())), std::move(*value.mutable_value()));
                }
                promise.SetValue(TExecuteTabletMiniKQLResult(std::move(resultStatus), std::move(result)));
            };
            Connections_->Run<TService, Ydb::Tablet::ExecuteTabletMiniKQLRequest, Ydb::Tablet::ExecuteTabletMiniKQLResponse>(
                std::move(request), std::move(extract), &TService::Stub::AsyncExecuteTabletMiniKQL, DbDriverState_,
                TRpcRequestSettings::Make(settings, {}, TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint));
            return promise.GetFuture();
        }

        TAsyncReassignTabletsOperation ReassignTablets(const TReassignTabletsSettings& settings) {
            auto request = MakeRequest<Ydb::Tablet::ReassignTabletsRequest>();
            request.set_storage_pool(TStringType{settings.StoragePool_});
            request.set_group(settings.Group_);
            if (settings.MaxInFlight_) {
                request.set_max_in_flight(*settings.MaxInFlight_);
            }
            if (settings.Percent_) {
                request.set_percent(*settings.Percent_);
            }
            request.set_async(settings.Async_);

            return RunOperation<Ydb::Tablet::V1::TabletService,
                                Ydb::Tablet::ReassignTabletsRequest, Ydb::Tablet::ReassignTabletsResponse,
                                TReassignTabletsOperation>(
                std::move(request),
                &Ydb::Tablet::V1::TabletService::Stub::AsyncReassignTablets,
                TRpcRequestSettings::Make(settings));
        }
    };

    TTabletClient::TTabletClient(const TDriver& driver, const TCommonClientSettings& settings)
        : Impl_(std::make_shared<TImpl>(CreateInternalInterface(driver), settings))
    {
    }

    TAsyncStatus TTabletClient::RestartTablet(std::uint64_t tabletId, const TRestartTabletSettings& settings) {
        return Impl_->RestartTablet(tabletId, settings);
    }

    TAsyncExecuteTabletMiniKQLResult TTabletClient::ExecuteTabletMiniKQL(std::uint64_t tabletId, const std::string& program,
        const TExecuteTabletMiniKQLSettings& settings)
    {
        return Impl_->ExecuteTabletMiniKQL(tabletId, program, settings);
    }

    TAsyncReassignTabletsOperation TTabletClient::ReassignTablets(const TReassignTabletsSettings& settings) {
        return Impl_->ReassignTablets(settings);
    }

} // namespace NYdb::inline Dev::NTablet

namespace NYdb::inline Dev::NOperation {

    template NThreading::TFuture<NTablet::TReassignTabletsOperation> TOperationClient::Get(const TOperation::TOperationId& id);
    template NThreading::TFuture<NTablet::TReassignTabletsOperation> TOperationClient::Get(const TOperation::TOperationId& id, const TGetOperationSettings& settings);

} // namespace NYdb::inline Dev::NOperation
