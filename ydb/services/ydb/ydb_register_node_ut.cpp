#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>

#include <ydb/core/base/storage_pools.h>
#include <ydb/core/base/location.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/core/driver_lib/cli_config_base/config_base.h>

#include <ydb/public/api/grpc/ydb_scheme_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/api/grpc/draft/dummy.grpc.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <google/protobuf/any.h>

#include <yql/essentials/core/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/discovery/discovery.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>

#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/public/lib/deprecated/kicli/kicli.h>

#include "ydb_common_ut.h"

#include <util/generic/ymath.h>

namespace NKikimr {

using namespace Tests;
using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NScheme;

namespace {

struct TKikimrServerForTestNodeRegistration : TBasicKikimrWithGrpcAndRootSchema<TKikimrTestWithAuthAndSsl> {
    using TBase = TBasicKikimrWithGrpcAndRootSchema<TKikimrTestWithAuthAndSsl>;

    struct TServerInitialization {
        bool EnforceUserToken = false;
        bool EnforceCheckUserToken = false; // Takes effect when EnforceUserToken = false
        bool EnableDynamicNodeAuth = false;
        bool EnableClientCertificateRequired = false;
        bool EnableWrongIdentity = false;
        bool SetNodeAuthValues = false;
        std::vector<TString> RegisterNodeAllowedSids = {"DefaultClientAuth@cert", BUILTIN_ACL_ROOT};
        bool EnableRelativePaths = false;
    };

    TKikimrServerForTestNodeRegistration(const TServerInitialization& serverInitialization)
        : TBase(GetAppConfig(serverInitialization))
    {}

private:
    static NKikimrConfig::TAppConfig GetAppConfig(const TServerInitialization& serverInitialization) {
        auto config = NKikimrConfig::TAppConfig();
        config.MutableFeatureFlags()->SetEnableRelativePaths(serverInitialization.EnableRelativePaths);

        auto& securityConfig = *config.MutableDomainsConfig()->MutableSecurityConfig();
        if (serverInitialization.EnforceUserToken) {
            securityConfig.SetEnforceUserTokenRequirement(true);
        }
        if (serverInitialization.EnforceCheckUserToken) {
            securityConfig.SetEnforceUserTokenCheckRequirement(true);
        }
        if (serverInitialization.EnableDynamicNodeAuth) {
            config.MutableClientCertificateAuthorization()->SetRequestClientCertificate(true);
            // config.MutableFeatureFlags()->SetEnableDynamicNodeAuthorization(true);
        }
        if (serverInitialization.EnableClientCertificateRequired) {
            auto* clientCertificateAuthorization = config.MutableClientCertificateAuthorization();
            clientCertificateAuthorization->SetRequestClientCertificate(true);
            clientCertificateAuthorization->SetClientCertificateRequired(true);
        }

        std::vector<TString> tmpRegisterNodeAllowedSids(serverInitialization.RegisterNodeAllowedSids);
        for (auto& sid : tmpRegisterNodeAllowedSids) {
            securityConfig.MutableRegisterDynamicNodeAllowedSIDs()->Add(std::move(sid));
        }

        if (serverInitialization.SetNodeAuthValues) {
            auto& clientCertDefinitions = *config.MutableClientCertificateAuthorization()->MutableClientCertificateDefinitions();
            auto& certDef = *clientCertDefinitions.Add();
            if (serverInitialization.EnableWrongIdentity) {
                *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"WRONG"});
            } else {
                *certDef.AddSubjectTerms() = MakeSubjectTerm("C", {"RU"});
            }
            *certDef.AddSubjectTerms() = MakeSubjectTerm("ST", {"MSK"});
            *certDef.AddSubjectTerms() = MakeSubjectTerm("L", {"MSK"});
            *certDef.AddSubjectTerms() = MakeSubjectTerm("O", {"YA"});
            *certDef.AddSubjectTerms() = MakeSubjectTerm("OU", {"UtTest"});
            *certDef.AddSubjectTerms() = MakeSubjectTerm("CN", {"localhost"}, {".yandex.ru"});
        }

        return config;
    }
};

bool IsNodeAuthorizedByCertificate(TKikimrServerForTestNodeRegistration& server, ui32 nodeId) {
    const TString query = Sprintf(R"((
        (let key '('('ID (Uint32 '%u))))
        (let select '('AuthorizedByCertificate))
        (return (AsList (SetResult 'Node (SelectRow 'Nodes key select))))
    ))", nodeId);

    NKikimrMiniKQL::TResult result;
    UNIT_ASSERT_VALUES_EQUAL(LocalQuery(*server.GetRuntime(), MakeNodeBrokerID(), query, result), NKikimrProto::OK);

    const auto node = NClient::TValue::Create(result)["Node"];
    UNIT_ASSERT_C(node.HaveValue(), "Node " << nodeId << " is not found");
    return node["AuthorizedByCertificate"];
}

} // namespace

Y_UNIT_TEST_SUITE(TRegisterNodeOverDiscoveryService) {

NDiscovery::TNodeRegistrationSettings GetNodeRegistrationSettings() {
    NDiscovery::TNodeRegistrationSettings settings;
    settings.Host("localhost");
    settings.Port(GetRandomPort());
    settings.ResolveHost("localhost");
    settings.Address("localhost");
    settings.DomainPath("Root");
    settings.FixedNodeId(false);

    NYdb::NDiscovery::TNodeLocation loc;
    loc.DataCenterNum = DataCenterFromString("DataCenter");
    loc.RoomNum = 0;
    loc.RackNum = RackFromString("Rack");
    loc.BodyNum = 2;
    loc.DataCenter = "DataCenter";
    loc.Rack = "Rack";
    loc.Unit = "Body";

    settings.Location(loc);
    return settings;
}

void SetLogPriority(TKikimrServerForTestNodeRegistration& server) {
    server.GetRuntime()->SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);
    server.GetRuntime()->SetLogPriority(NKikimrServices::GRPC_CLIENT, NLog::PRI_TRACE);
}

NDiscovery::TNodeRegistrationResult RegisterNode(const TDriverConfig& config, const TMaybe<TDuration>& clientTimeout = Nothing()) {
    auto connection = NYdb::TDriver(config);
    NYdb::NDiscovery::TDiscoveryClient discoveryClient = NYdb::NDiscovery::TDiscoveryClient(connection);
    auto settings = GetNodeRegistrationSettings();
    if (clientTimeout.Defined()) {
        settings.ClientTimeout(*clientTimeout);
    }
    const auto result = discoveryClient.NodeRegistration(settings).GetValueSync();
    connection.Stop(true);
    return result;
}

void CheckGood(const NDiscovery::TNodeRegistrationResult& result) {
    UNIT_ASSERT_C(!result.IsTransportError(), result.GetIssues().ToOneLineString());
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
}

void CheckAccessDenied(const NDiscovery::TNodeRegistrationResult& result, const TString& expectedError) {
    UNIT_ASSERT_C(result.IsTransportError(), result.GetIssues().ToOneLineString());
    UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToOneLineString());
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), expectedError);
}

void CheckAccessDenied(const NDiscovery::TNodeRegistrationResult& result, const EStatus& expectedStatus) {
    UNIT_ASSERT_C(result.IsTransportError(), result.GetIssues().ToOneLineString());
    UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToOneLineString());
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, result.GetIssues().ToOneLineString());
}

void CheckAccessDeniedRegisterNode(const NDiscovery::TNodeRegistrationResult& result, const TString& expectedError) {
    UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToOneLineString());
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), expectedError);
}

Y_UNIT_TEST_TWIN(DatabasePathKeepsLegacySemantics, enableRelativePaths) {
    TKikimrServerForTestNodeRegistration server({.EnableRelativePaths = enableRelativePaths});
    TDriverConfig config;
    config.UseSecureConnection(TKikimrTestWithAuthAndSsl::GetCACertAndKey().Certificate.c_str())
        .SetDatabase("Root")
        .SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort())
        .SetAuthToken(BUILTIN_ACL_ROOT);
    TDriver driver(config);
    NDiscovery::TDiscoveryClient client(driver);

    auto absoluteSettings = GetNodeRegistrationSettings();
    absoluteSettings.Path("/Root");
    auto absolute = client.NodeRegistration(absoluteSettings).GetValueSync();
    CheckGood(absolute);
    UNIT_ASSERT_VALUES_EQUAL(absolute.GetDomainPath(), "Root");

    auto relativeSettings = GetNodeRegistrationSettings();
    relativeSettings.Path("Root");
    auto relative = client.NodeRegistration(relativeSettings).GetValueSync();
    CheckGood(relative);
    UNIT_ASSERT_VALUES_EQUAL(relative.GetScopeTabletId(), absolute.GetScopeTabletId());
    UNIT_ASSERT_VALUES_EQUAL(relative.GetScopePathId(), absolute.GetScopePathId());
    UNIT_ASSERT_VALUES_EQUAL(relative.GetDomainPath(), "Root");
    CheckGood(client.NodeRegistration(GetNodeRegistrationSettings()).GetValueSync());
    CheckGood(RegisterNode(config.SetDatabase("/Root")));
    driver.Stop(true);
}

Y_UNIT_TEST(ServerWithCertVerification_ClientWithCorrectCerts_EmptyAllowedSids) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true,
            .RegisterNodeAllowedSids = {}
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true,
            .RegisterNodeAllowedSids = {}
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckGood(RegisterNode(config.SetAuthToken("wrong_token")));
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientWithCorrectCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true,
            .RegisterNodeAllowedSids = {}
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true,
            .RegisterNodeAllowedSids = {}
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckGood(RegisterNode(config.SetAuthToken("wrong_token")));
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientWithCorrectCerts_AllowOnlyDefaultGroup) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true,
            .RegisterNodeAllowedSids = {"DefaultClientAuth@cert"}
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), "Cannot authorize node. Access denied");
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true,
            .RegisterNodeAllowedSids = {"DefaultClientAuth@cert"}
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), "Cannot authorize node. Access denied");
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithIssuerVerification_ClientWithSameIssuer) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = false
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = false
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckGood(RegisterNode(config));
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvidesEmptyClientCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey noCert;
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(noCert.Certificate.c_str(),noCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Access denied without user token");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(noCert.Certificate.c_str(),noCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithoutCertVerification_ClientProvidesCorrectCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Access denied without user token");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithoutCertVerification_ClientProvidesEmptyClientCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey noCert;
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(noCert.Certificate.c_str(),noCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Access denied without user token");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(noCert.Certificate.c_str(),noCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvideIncorrectCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .EnableWrongIdentity = true,
            .SetNodeAuthValues = true,
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Cannot create token from certificate. Client certificate failed verification");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableDynamicNodeAuth = true,
            .EnableWrongIdentity = true,
            .SetNodeAuthValues = true,
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientDoesNotProvideAnyCerts) {
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.SetDatabase(database)
            .SetEndpoint(location);

        const TString expectedError = "connections to all backends failing";
        CheckAccessDenied(RegisterNode(config), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedError);
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.SetDatabase(database)
            .SetEndpoint(location);

        const TString expectedError = "connections to all backends failing";
        CheckAccessDenied(RegisterNode(config), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedError);
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvidesServerCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey& serverCert = GenerateSignedCert(caCert, TProps::AsServer()); // client or client-server is allowed, not just server
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(serverCert.Certificate.c_str(),serverCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        const TString expectedError = "connections to all backends failing";
        CheckAccessDenied(RegisterNode(config), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedError);
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(serverCert.Certificate.c_str(),serverCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        const TString expectedError = "connections to all backends failing";
        CheckAccessDenied(RegisterNode(config), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedError);
    }
}

void TestCorruptedClientAuthData(const TCertAndKey& caCert, const TCertAndKey& clientServerCert) {
    const auto expectedStatus = EStatus::TRANSPORT_UNAVAILABLE;

    for (bool enforceUserToken : {true, false}) {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = enforceUserToken,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), expectedStatus);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedStatus);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedStatus);
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvidesCorruptedCert) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    if (clientServerCert.Certificate[50] != 'a') {
        clientServerCert.Certificate[50] = 'a';
    } else {
        clientServerCert.Certificate[50] = 'b';
    }

    TestCorruptedClientAuthData(caCert, clientServerCert);
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvidesCorruptedPrivatekey) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    if (clientServerCert.PrivateKey[20] != 'a') {
        clientServerCert.PrivateKey[20] = 'a';
    } else {
        clientServerCert.PrivateKey[20] = 'b';
    }

    TestCorruptedClientAuthData(caCert, clientServerCert);
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvidesExpiredCert) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer().WithValid(TDuration::Seconds(2)));
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        // wait until cert expires
        Sleep(TDuration::Seconds(10));

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        const TString expectedError = "connections to all backends failing";
        CheckAccessDenied(RegisterNode(config), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedError);
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        // wait until cert expires
        Sleep(TDuration::Seconds(10));

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        const TString expectedError = "connections to all backends failing";
        CheckAccessDenied(RegisterNode(config), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedError);
    }
}

Y_UNIT_TEST(ServerWithOutCertVerification_ClientProvidesExpiredCert) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer().WithValid(TDuration::Seconds(2)));
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        // wait until cert expires
        Sleep(TDuration::Seconds(10));

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Access denied without user token");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        // wait until cert expires
        Sleep(TDuration::Seconds(10));

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientDoesNotProvideClientCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Access denied without user token");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableDynamicNodeAuth = true,
            .SetNodeAuthValues = true
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");
    }
}

Y_UNIT_TEST(ServerWithoutCertVerification_ClientDoesNotProvideClientCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), "Access denied without user token");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), "Could not find correct token validator");
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDeniedRegisterNode(RegisterNode(config), "Cannot authorize node. Access denied");
        CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
        CheckAccessDeniedRegisterNode(RegisterNode(config.SetAuthToken("wrong_token")), "Cannot authorize node. Access denied");

    }
}

Y_UNIT_TEST(ServerWithClientCertificateRequired_ClientDoesNotProvideClientCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TString expectedTransportError = "connections to all backends failing";
    {
        TKikimrServerForTestNodeRegistration server({
            .EnforceUserToken = true,
            .EnableClientCertificateRequired = true,
        });
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + server.ServerSettings->DomainName;

        SetLogPriority(server);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), expectedTransportError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedTransportError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedTransportError);
    }
    {
        TKikimrServerForTestNodeRegistration serverDoesNotRequireToken({
            .EnforceUserToken = false,
            .EnableClientCertificateRequired = true,
        });
        ui16 grpc = serverDoesNotRequireToken.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        const TString database = "/" + serverDoesNotRequireToken.ServerSettings->DomainName;

        SetLogPriority(serverDoesNotRequireToken);

        TDriverConfig config;
        config.UseSecureConnection(caCert.Certificate.c_str())
            .SetDatabase(database)
            .SetEndpoint(location);

        CheckAccessDenied(RegisterNode(config), expectedTransportError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)), expectedTransportError);
        CheckAccessDenied(RegisterNode(config.SetAuthToken("wrong_token")), expectedTransportError);
    }
}

Y_UNIT_TEST(ServerWithClientCertificateRequired_ClientProvidesClientCerts) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    TKikimrServerForTestNodeRegistration server({
        .EnableClientCertificateRequired = true,
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;
    const TString database = "/" + server.ServerSettings->DomainName;

    SetLogPriority(server);

    TDriverConfig config;
    config.UseSecureConnection(caCert.Certificate.c_str())
        .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
        .SetDatabase(database)
        .SetEndpoint(location);

    CheckGood(RegisterNode(config));
    CheckGood(RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT)));
}

Y_UNIT_TEST(ServerWithCertVerification_AuthNotRequired) {
    // Scenario when we want to turn on secure node registration, but to check it in safe way
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    TProps props = TProps::AsClientServer();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, props);

    props.Organization = "Enemy Org";
    const TCertAndKey clientServerEnemyCert = GenerateSignedCert(caCert, props);

    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = false, // still allow not secure way
        .EnforceCheckUserToken = true, // when attempt to register with cert arrives, check it as if EnforceUserToken was switched on
        .EnableDynamicNodeAuth = true,
        .SetNodeAuthValues = true,
        .RegisterNodeAllowedSids = {"DefaultClientAuth@cert"}
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;
    const TString database = "/" + server.ServerSettings->DomainName;

    SetLogPriority(server);

    TDriverConfig secureConnectionConfig;
    secureConnectionConfig.UseSecureConnection(caCert.Certificate.c_str())
        .UseClientCertificate(clientServerCert.Certificate.c_str(),clientServerCert.PrivateKey.c_str())
        .SetDatabase(database)
        .SetEndpoint(location);

    TDriverConfig insecureConnectionConfig;
    insecureConnectionConfig.UseSecureConnection(caCert.Certificate.c_str())
        .SetDatabase(database)
        .SetEndpoint(location);

    TDriverConfig enemyConnectionConfig;
    enemyConnectionConfig.UseSecureConnection(caCert.Certificate.c_str())
        .UseClientCertificate(clientServerEnemyCert.Certificate.c_str(),clientServerEnemyCert.PrivateKey.c_str())
        .SetDatabase(database)
        .SetEndpoint(location);

    CheckGood(RegisterNode(secureConnectionConfig));
    CheckAccessDeniedRegisterNode(RegisterNode(insecureConnectionConfig), "Cannot authorize node. Access denied"); // without token and cert // EnforceUserToken = false
    CheckAccessDenied(RegisterNode(insecureConnectionConfig.SetAuthToken("invalid token")), "Unknown token");
    CheckAccessDeniedRegisterNode(RegisterNode(enemyConnectionConfig), "Client certificate failed verification");
}

Y_UNIT_TEST(AuthorizedByCertificateFlag) {
    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true,
        .SetNodeAuthValues = true
    });

    TDriverConfig config;
    config.UseSecureConnection(caCert.Certificate.c_str())
        .UseClientCertificate(clientServerCert.Certificate.c_str(), clientServerCert.PrivateKey.c_str())
        .SetDatabase("/" + server.ServerSettings->DomainName)
        .SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort());

    const auto byCertificate = RegisterNode(config);
    CheckGood(byCertificate);
    UNIT_ASSERT(IsNodeAuthorizedByCertificate(server, byCertificate.GetNodeId()));

    // The token takes priority over the certificate of the same connection
    const auto byToken = RegisterNode(config.SetAuthToken(BUILTIN_ACL_ROOT));
    CheckGood(byToken);
    UNIT_ASSERT(!IsNodeAuthorizedByCertificate(server, byToken.GetNodeId()));
}

}

namespace {

NClient::TKikimr GetKikimr(const TString& addr, const TCertAndKey& caCert, const TCertAndKey& clientServerCert) {
    NYdbGrpc::TGRpcClientConfig grpcConfig(addr, TDuration::Seconds(15));
    grpcConfig.EnableSsl = true;
    grpcConfig.SslCredentials = {.pem_root_certs = caCert.Certificate.c_str(),
                                 .pem_private_key = clientServerCert.PrivateKey.c_str(),
                                 .pem_cert_chain = clientServerCert.Certificate.c_str()};
    grpcConfig.LoadBalancingPolicy = "round_robin";

    return NClient::TKikimr(grpcConfig);
}

THolder<NClient::TRegistrationResult> TryToRegisterDynamicNode(
        NClient::TKikimr& kikimr,
        const TString &domainName,
        const TString &nodeHost,
        const TString &nodeAddress,
        const TString &nodeResolveHost,
        ui16 interconnectPort)
{
    auto registrant = kikimr.GetNodeRegistrant();

    NActorsInterconnect::TNodeLocation location;
    location.SetDataCenter("DataCenter");
    location.SetRack("Rack");
    location.SetUnit("Body");
    TNodeLocation loc(location);

    NActorsInterconnect::TNodeLocation legacy;
    legacy.SetDataCenterNum(DataCenterFromString("DataCenter"));
    legacy.SetRoomNum(0);
    legacy.SetRackNum(RackFromString("Rack"));
    legacy.SetBodyNum(2);
    loc.InheritLegacyValue(TNodeLocation(legacy));

    return MakeHolder<NClient::TRegistrationResult>
        (registrant.SyncRegisterNode(ToString(domainName),
                                     nodeHost,
                                     interconnectPort,
                                     nodeAddress,
                                     nodeResolveHost,
                                     std::move(loc),
                                     false));
}

} // namespace

Y_UNIT_TEST_SUITE(TRegisterNodeOverLegacyService) {

Y_UNIT_TEST(ServerWithCertVerification_ClientWithCorrectCerts) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true,
        .SetNodeAuthValues = true
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());

    NClient::TKikimr kikimr = GetKikimr(location, caCert, clientServerCert);

    Cerr << "Trying to register node" << Endl;

    auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
    UNIT_ASSERT_C(resp->IsSuccess(), resp->GetErrorMessage());

    Cerr << "Register node result " << resp->Record().ShortUtf8DebugString() << Endl;
}

Y_UNIT_TEST(ServerWithCertVerification_ClientWithCorrectCerts_AccessDenied) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true,
        .SetNodeAuthValues = true,
        .RegisterNodeAllowedSids = {BUILTIN_ACL_ROOT}
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());

    NClient::TKikimr kikimr = GetKikimr(location, caCert, clientServerCert);

    Cerr << "Trying to register node" << Endl;

    auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
    UNIT_ASSERT_C(!resp->IsSuccess(), resp->GetErrorMessage());
    UNIT_ASSERT_STRINGS_EQUAL(resp->GetErrorMessage(), "Cannot authorize node. Access denied");

    Cerr << "Register node result " << resp->Record().ShortUtf8DebugString() << Endl;
}

Y_UNIT_TEST(ServerWithCertVerification_ClientProvidesEmptyClientCerts) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true,
        .SetNodeAuthValues = true
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey noCert;

    NClient::TKikimr kikimr = GetKikimr(location, caCert, noCert);

    Cerr << "Trying to register node" << Endl;

    {
        auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
        UNIT_ASSERT_C(!resp->IsSuccess(), resp->GetErrorMessage());
        UNIT_ASSERT_STRINGS_EQUAL(resp->GetErrorMessage(), "unauthenticated, unauthenticated: { <main>: Error: Access denied without user token }");
    }

    {
        kikimr.SetSecurityToken(BUILTIN_ACL_ROOT);
        auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
        UNIT_ASSERT_C(resp->IsSuccess(), resp->GetErrorMessage());

        Cerr << "Register node result " << resp->Record().ShortUtf8DebugString() << Endl;
    }
}

Y_UNIT_TEST(ServerWithoutCertVerification_ClientProvidesCorrectCerts) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());

    NClient::TKikimr kikimr = GetKikimr(location, caCert, clientServerCert);

    Cerr << "Trying to register node" << Endl;

    auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
    UNIT_ASSERT_C(resp->IsSuccess(), resp->GetErrorMessage());

    Cerr << "Register node result " << resp->Record().ShortUtf8DebugString() << Endl;
}

Y_UNIT_TEST(ServerWithoutCertVerification_ClientProvidesEmptyClientCerts) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey noCert;

    NClient::TKikimr kikimr = GetKikimr(location, caCert, noCert);

    Cerr << "Trying to register node" << Endl;

    {
        auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
        UNIT_ASSERT_C(!resp->IsSuccess(), resp->GetErrorMessage());
        UNIT_ASSERT_STRINGS_EQUAL(resp->GetErrorMessage(), "unauthenticated, unauthenticated: { <main>: Error: Access denied without user token }");
    }

    {
        kikimr.SetSecurityToken(BUILTIN_ACL_ROOT);
        auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
        UNIT_ASSERT_C(resp->IsSuccess(), resp->GetErrorMessage());

        Cerr << "Register node result " << resp->Record().ShortUtf8DebugString() << Endl;
    }

    {
        kikimr.SetSecurityToken("wrong_token");
        auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
        UNIT_ASSERT_C(!resp->IsSuccess(), resp->GetErrorMessage());
        UNIT_ASSERT_STRINGS_EQUAL(resp->GetErrorMessage(), "unauthenticated, unauthenticated: { <main>: Error: Could not find correct token validator }");
    }
}

Y_UNIT_TEST(ServerWithCertVerification_ClientDoesNotProvideCorrectCerts) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true,
        .EnableWrongIdentity = true,
        .SetNodeAuthValues = true
    });
    ui16 grpc = server.GetPort();
    TString location = TStringBuilder() << "localhost:" << grpc;

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());

    NClient::TKikimr kikimr = GetKikimr(location, caCert, clientServerCert);

    Cerr << "Trying to register node" << Endl;

    auto resp = TryToRegisterDynamicNode(kikimr, "Root", "localhost", "localhost", "localhost", GetRandomPort());
    UNIT_ASSERT_C(!resp->IsSuccess(), resp->GetErrorMessage());
    UNIT_ASSERT_STRINGS_EQUAL(resp->GetErrorMessage(), "unauthenticated, unauthenticated: { <main>: Error: Cannot create token from certificate. Client certificate failed verification }");

    if (resp->GetTransportStatus() == NBus::MESSAGE_OK) {
        Cerr << "Register node result " << resp->Record().ShortUtf8DebugString() << Endl;
    }
}

Y_UNIT_TEST(AuthorizedByCertificateFlag) {
    TKikimrServerForTestNodeRegistration server({
        .EnforceUserToken = true,
        .EnableDynamicNodeAuth = true,
        .SetNodeAuthValues = true
    });
    const TString location = TStringBuilder() << "localhost:" << server.GetPort();

    const TCertAndKey& caCert = TKikimrTestWithAuthAndSsl::GetCACertAndKey();
    const TCertAndKey clientServerCert = GenerateSignedCert(caCert, TProps::AsClientServer());
    const TCertAndKey noCert;

    NClient::TKikimr kikimrWithCert = GetKikimr(location, caCert, clientServerCert);
    const auto byCertificate = TryToRegisterDynamicNode(kikimrWithCert, "Root", "localhost", "localhost", "localhost", GetRandomPort());
    UNIT_ASSERT_C(byCertificate->IsSuccess(), byCertificate->GetErrorMessage());
    UNIT_ASSERT(IsNodeAuthorizedByCertificate(server, byCertificate->GetNodeId()));

    NClient::TKikimr kikimrWithToken = GetKikimr(location, caCert, noCert);
    kikimrWithToken.SetSecurityToken(BUILTIN_ACL_ROOT);
    const auto byToken = TryToRegisterDynamicNode(kikimrWithToken, "Root", "localhost", "localhost", "localhost", GetRandomPort());
    UNIT_ASSERT_C(byToken->IsSuccess(), byToken->GetErrorMessage());
    UNIT_ASSERT(!IsNodeAuthorizedByCertificate(server, byToken->GetNodeId()));
}

}

} // namespace NKikimr
