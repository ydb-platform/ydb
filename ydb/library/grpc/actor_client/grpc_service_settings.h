#pragma once
#include <util/generic/string.h>
#include <util/system/types.h>
#include <unordered_map>

namespace NGrpcActorClient {

enum class EGrpcRetries { ServiceConfig, Disabled };
enum class EGrpcResponseLog { Payload, StatusCode };

struct TGrpcClientSettings {
    TString Endpoint;
    TString CertificateRootCA; // root CA certificate PEM/x509
    ui32 GrpcKeepAliveTimeMs = 10000;
    ui32 GrpcKeepAliveTimeoutMs = 1000;
    ui32 GrpcKeepAlivePingInterval = 5000;
    bool EnableSsl = false;
    ui64 RequestTimeoutMs = 10000; // 10 seconds
    std::unordered_map<TString, TString> Headers;
    TString SslTargetNameOverride;
    TString UserAgentPrefix;
    EGrpcRetries Retries = EGrpcRetries::ServiceConfig;
    EGrpcResponseLog ResponseLog = EGrpcResponseLog::Payload;
};

} // namespace NGrpcActorClient
