#include "external_table_validation.h"

#include <library/cpp/threading/future/core/coroutine_traits.h>

namespace NYql {
namespace {

TExternalTableValidationResult GuardVersion(const TKikimrTableMetadata& metadata) {
    // The checked path may have been dropped or replaced while listing S3.
    TExternalTableValidationResult result;
    result.Guard.SetPathOwnerId(metadata.PathId.OwnerId());
    result.Guard.SetPathId(metadata.PathId.TableId());
    result.Guard.SetPathVersion(metadata.SchemaVersion);
    result.Guard.SetCheckEntityVersion(true);
    result.SetSuccess();
    return result;
}

} // namespace

NThreading::TFuture<TExternalTableValidationResult> ValidateExternalTable(
    TString ifNotExistsPath, TString dataSource, TString location, TString partitionedBy,
    NKikimr::NExternalSource::IExternalSourceFactory::TPtr factory, TLoadExternalTableMetadata loadMetadata,
    NKikimr::NExternalSource::TValidationContext context)
{
    using namespace NKikimr::NExternalSource;
    using TResult = TExternalTableValidationResult;
    try {
        auto checkDeadline = [&] {
            if (context.Cancellation.stop_requested() || TInstant::Now() >= context.Deadline) {
                throw TValidationTimeout() << "External table validation cancelled or timed out";
            }
        };
        IKikimrGateway::TLoadTableMetadataSettings settings;
        settings.WithExternalDatasources(true);
        if (ifNotExistsPath) {
            auto existing = co_await loadMetadata(ifNotExistsPath, settings.WithAuthInfo(false));
            checkDeadline();
            if (existing.Success() && existing.Metadata && existing.Metadata->DoesExist && existing.Metadata->IsExternalTable()) {
                // Still submit the DDL for ACL and existence checks. Never create an unchecked table after a concurrent DROP.
                co_return GuardVersion(*existing.Metadata);
            }
        }

        auto result = co_await loadMetadata(dataSource, settings.WithAuthInfo(true));
        if (!result.Success()) {
            TResult error;
            error.SetStatus(result.Status());
            error.AddIssues(result.Issues());
            co_return error;
        }
        if (!result.Metadata || !result.Metadata->IsExternalDataSource()) {
            throw yexception() << "DATA_SOURCE '" << dataSource << "' must refer to an existing external data source";
        }
        const auto& sourceMetadata = result.Metadata->ExternalDataSource();
        const auto& type = sourceMetadata.GetDatabaseType();
        if (!factory || !type || *type != EDatabaseType::ObjectStorage) {
            throw yexception() << "LOCATION validation is only supported for ObjectStorage";
        }
        auto source = factory->GetOrCreate(*type);
        auto metadata = sourceMetadata.MakeExternalSourceMetadata();
        metadata.TableLocation = std::move(location);
        if (partitionedBy) {
            metadata.Attributes["partitioned_by"] = std::move(partitionedBy);
        }
        co_await source->ValidateExternalTable(std::move(metadata), context);
        checkDeadline();
        co_return GuardVersion(*result.Metadata);
    } catch (const TValidationTimeout& e) {
        co_return NCommon::ResultFromIssues<TResult>(TIssuesIds::KIKIMR_TIMEOUT, e.what(), {});
    } catch (const TValidationUnavailable& e) {
        co_return NCommon::ResultFromIssues<TResult>(TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE, e.what(), {});
    } catch (const std::exception& e) {
        co_return NCommon::ResultFromIssues<TResult>(TIssuesIds::KIKIMR_BAD_REQUEST, e.what(), {});
    }
}

} // namespace NYql
