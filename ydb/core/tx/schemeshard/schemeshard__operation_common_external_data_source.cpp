#include "schemeshard__operation_common_external_data_source.h"

#include <ydb/core/util/s3_uri/s3_uri.h>

#include <utility>

namespace NKikimr::NSchemeShard::NExternalDataSource {

constexpr uint32_t MAX_FIELD_SIZE    = 1000;
constexpr uint32_t MAX_PROTOBUF_SIZE = 2 * 1024 * 1024; // 2 MiB

bool ValidateLocationAndInstallation(const TString& location,
                                     const TString& installation,
                                     TString& errStr) {
    if (location.size() > MAX_FIELD_SIZE) {
        errStr =
            Sprintf("Maximum length of location must be less or equal equal to %u but got %lu",
                    MAX_FIELD_SIZE,
                    location.size());
        return false;
    }
    if (installation.size() > MAX_FIELD_SIZE) {
        errStr = Sprintf(
            "Maximum length of installation must be less or equal equal to %u but got %lu",
            MAX_FIELD_SIZE,
            installation.size());
        return false;
    }
    return true;
}

bool CheckAuth(const TString& authMethod,
               const TVector<TString>& availableAuthMethods,
               TString& errStr) {
    if (Find(availableAuthMethods, authMethod) == availableAuthMethods.end()) {
        errStr = TStringBuilder{} << authMethod << " isn't supported for this source type";
        return false;
    }

    return true;
}

bool ValidateProperties(const NKikimrSchemeOp::TExternalDataSourceProperties& properties,
                        TString& errStr) {
    if (properties.ByteSizeLong() > MAX_PROTOBUF_SIZE) {
        errStr =
            Sprintf("Maximum size of properties must be less or equal equal to %u but got %lu",
                    MAX_PROTOBUF_SIZE,
                    properties.ByteSizeLong());
        return false;
    }
    return true;
}

bool ValidateAuth(const NKikimrSchemeOp::TAuth& auth,
                  const NExternalSource::IExternalSource::TPtr& source,
                  TString& errStr) {
    if (auth.ByteSizeLong() > MAX_PROTOBUF_SIZE) {
        errStr = Sprintf(
            "Maximum size of authorization information must be less or equal equal to %u but got %lu",
            MAX_PROTOBUF_SIZE,
            auth.ByteSizeLong());
        return false;
    }
    const auto availableAuthMethods = source->GetAuthMethods();
    switch (auth.identity_case()) {
        case NKikimrSchemeOp::TAuth::IDENTITY_NOT_SET: {
            errStr = "Authorization method isn't specified";
            return false;
        }
        case NKikimrSchemeOp::TAuth::kServiceAccount:
            return CheckAuth("SERVICE_ACCOUNT", availableAuthMethods, errStr);
        case NKikimrSchemeOp::TAuth::kMdbBasic:
            return CheckAuth("MDB_BASIC", availableAuthMethods, errStr);
        case NKikimrSchemeOp::TAuth::kBasic:
            return CheckAuth("BASIC", availableAuthMethods, errStr);
        case NKikimrSchemeOp::TAuth::kAws:
            return CheckAuth("AWS", availableAuthMethods, errStr);
        case NKikimrSchemeOp::TAuth::kToken:
            return CheckAuth("TOKEN", availableAuthMethods, errStr);
        case NKikimrSchemeOp::TAuth::kIam:
            return CheckAuth("IAM", availableAuthMethods, errStr);
        case NKikimrSchemeOp::TAuth::kNone:
            return CheckAuth("NONE", availableAuthMethods, errStr);
    }
    return false;
}

bool Validate(const NKikimrSchemeOp::TExternalDataSourceDescription& desc,
              const NExternalSource::IExternalSourceFactory::TPtr& factory,
              TString& errStr) {

    if (!factory) {
        errStr = "Internal error. External source factory is not set, please contact internal support";
        return false;
    }

    const auto databaseType = NYql::DatabaseTypeFromString(desc.GetSourceType());
    if (!databaseType) {
        errStr = TStringBuilder() << "Unknown source type: " << desc.GetSourceType();
        return false;
    }

    try {
        const auto source = factory->GetOrCreate(*databaseType);
        source->ValidateExternalDataSource(desc.SerializeAsString());
        return ValidateLocationAndInstallation(desc.GetLocation(),
                                               desc.GetInstallation(),
                                               errStr) &&
               ValidateAuth(desc.GetAuth(), source, errStr) &&
               ValidateProperties(desc.GetProperties(), errStr);
    } catch (...) {
        errStr = CurrentExceptionMessage();
        return false;
    }
}

TExternalDataSourceInfo::TPtr CreateExternalDataSource(const NKikimrSchemeOp::TExternalDataSourceDescription& desc, ui64 alterVersion) {
    auto externalDataSourceInfo = MakeIntrusive<TExternalDataSourceInfo>();
    externalDataSourceInfo->SourceType = desc.GetSourceType();
    externalDataSourceInfo->Location = desc.GetLocation();
    externalDataSourceInfo->Installation = desc.GetInstallation();
    externalDataSourceInfo->AlterVersion = alterVersion;
    externalDataSourceInfo->Auth = desc.GetAuth();
    externalDataSourceInfo->Properties = desc.GetProperties();
    return externalDataSourceInfo;
}

bool ParseObjectStorageLocation(const TString& location, TObjectStorageLocation& out, TString& error) {
    auto uri = NS3::TS3Uri::ParseUri(location);
    if (uri.IsFail()) {
        error = uri.GetErrorMessage();
        return false;
    }
    if (const auto& folder = uri->GetFolder(); folder && *folder) {
        error = "LOCATION must be scheme://host[:port]/bucket with no further path";
        return false;
    }
    out.Endpoint = uri->GetHost();
    if (const auto port = uri->GetPort()) {
        out.Endpoint += TStringBuilder() << ':' << *port;
    }
    out.Bucket = uri->GetBucket();
    out.UseHttps = uri->GetScheme() != NKikimrSchemeOp::TS3Settings::HTTP;
    NKikimrSchemeOp::TS3Settings addressing;
    uri->FillSettings(addressing);
    out.UseVirtualAddressing = addressing.GetUseVirtualAddressing();
    return true;
}

} // namespace NKikimr::NSchemeShard::NExternalDataSource
