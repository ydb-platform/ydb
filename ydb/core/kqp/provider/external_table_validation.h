#pragma once

#include "yql_kikimr_gateway.h"

namespace NYql {

struct TExternalTableValidationResult : IKikimrGateway::TGenericResult {
    NKikimrSchemeOp::TApplyIf Guard;
};

using TLoadExternalTableMetadata = std::function<NThreading::TFuture<IKikimrGateway::TTableMetadataResult>(
    const TString&, const IKikimrGateway::TLoadTableMetadataSettings&)>;

NThreading::TFuture<TExternalTableValidationResult> ValidateExternalTable(
    TString ifNotExistsPath, TString dataSource, TString location, TString partitionedBy,
    NKikimr::NExternalSource::IExternalSourceFactory::TPtr factory, TLoadExternalTableMetadata loadMetadata,
    NKikimr::NExternalSource::TValidationContext context);

} // namespace NYql
