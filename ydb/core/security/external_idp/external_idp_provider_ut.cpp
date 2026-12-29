#include <ydb/core/security/external_idp/external_idp_provider.h>
#include <ydb/core/security/external_idp/test_utils/rsa_key_pair.h>

#include <ydb/core/protos/auth.pb.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/http/http.h>
#include <ydb/library/actors/http/http_proxy.h>
#include <ydb/library/security/util.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/monlib/service/pages/mon_page.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>

#include <contrib/libs/jwt-cpp/include/jwt-cpp/jwt.h>

#include <util/generic/scope.h>

#include <openssl/bio.h>
#include <openssl/bn.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <chrono>

namespace NKikimr {

namespace {

using NExternalIdpTestUtils::GenerateRsaKeyPair;
using TRsaKeyPair = NExternalIdpTestUtils::TRsaKeyPair;

template <typename HttpType>
void EatWholeString(TIntrusivePtr<HttpType>& request, const TString& data) {
    request->EnsureEnoughSpaceAvailable(data.size());
    const auto size = std::min(request->Avail(), data.size());
    memcpy(request->Pos(), data.data(), size);
    request->Advance(size);
}

void ReplyHttp(
    TTestActorSystem* rt, ui32 node, const TActorId& proxy,
    std::unique_ptr<TEventHandle<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>>& req,
    const TString& code, const TString& msg, const TString& body)
{
    NHttp::THttpIncomingResponsePtr resp = new NHttp::THttpIncomingResponse(req->Get()->Request);
    EatWholeString(
        resp,
        TStringBuilder() << "HTTP/1.1 " << code << " " << msg << "\r\n"
            << "Connection: close\r\n"
            << "Content-Type: application/json\r\n"
            << "Content-Length: " << ToString(body.length()) << "\r\n\r\n"
            << body);
    rt->Send(
        IEventHandle::Create(
            req->Sender, proxy,
            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(req->Get()->Request, resp)),
        node);
}

void ReplyHttpError(
    TTestActorSystem* rt, ui32 node, const TActorId& proxy,
    std::unique_ptr<TEventHandle<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>>& req,
    const TString& err)
{
    rt->Send(
        IEventHandle::Create(
            req->Sender, proxy,
            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(req->Get()->Request, nullptr, err)),
        node);
}

TString BuildDiscoveryJson(const TString& issuer, const TString& jwksUri) {
    NJson::TJsonValue json;
    json["issuer"] = issuer;
    json["jwks_uri"] = jwksUri;
    return NJson::WriteJson(json, false);
}

TString BuildJwksJson(const TString& kid, const TString& x5c) {
    NJson::TJsonValue json;
    NJson::TJsonValue keys(NJson::JSON_ARRAY);
    NJson::TJsonValue key;
    key["kid"] = kid;
    key["kty"] = "RSA";
    key["alg"] = "RS256";

    NJson::TJsonValue x5cArr(NJson::JSON_ARRAY);
    x5cArr.AppendValue(x5c);
    key["x5c"] = x5cArr;
    keys.AppendValue(key);
    json["keys"] = keys;
    return NJson::WriteJson(json, false);
}

TString BuildMultiKeyJwksJson(const TVector<std::pair<TString, TString>>& kidX5cPairs) {
    NJson::TJsonValue json;
    NJson::TJsonValue keys(NJson::JSON_ARRAY);
    for (const auto& [kid, x5c] : kidX5cPairs) {
        NJson::TJsonValue key;
        key["kid"] = kid;
        key["kty"] = "RSA";
        key["alg"] = "RS256";
        NJson::TJsonValue x5cArr(NJson::JSON_ARRAY);
        x5cArr.AppendValue(x5c);
        key["x5c"] = x5cArr;
        keys.AppendValue(key);
    }
    json["keys"] = keys;
    return NJson::WriteJson(json, false);
}

TString BuildUnsupportedJwksJsonWithoutX5c(const TString& kid) {
    NJson::TJsonValue json;
    NJson::TJsonValue keys(NJson::JSON_ARRAY);
    NJson::TJsonValue key;
    key["kid"] = kid;
    key["kty"] = "oct";
    key["alg"] = "HS256";
    key["k"] = "some-shared-secret";
    keys.AppendValue(key);
    json["keys"] = keys;
    return NJson::WriteJson(json, false);
}

enum class EJwtSigningAlgorithm {
    RS256,
    PS256,
    HS256,
};

struct TJwtSettings {
    TMaybe<TString> Kid;
    TString Issuer;
    TString Subject;
    std::set<std::string> Audience;
    std::chrono::seconds IssuedAtOffset = std::chrono::seconds(0);
    std::chrono::seconds ExpiresAtOffset = std::chrono::seconds(3600);
};

TJwtSettings MakeJwtSettings(
    TMaybe<TString> kid,
    const TString& issuer,
    const TString& subject,
    const std::set<std::string>& audience,
    std::chrono::seconds issuedAtOffset = std::chrono::seconds(0),
    std::chrono::seconds expiresAtOffset = std::chrono::seconds(3600))
{
    return {std::move(kid), issuer, subject, audience, issuedAtOffset, expiresAtOffset};
}

auto MakeJwtBuilder(const TJwtSettings& settings) {
    const auto now = std::chrono::system_clock::now();
    auto token = jwt::create()
        .set_issuer(std::string(settings.Issuer))
        .set_subject(std::string(settings.Subject))
        .set_issued_at(now + settings.IssuedAtOffset)
        .set_expires_at(now + settings.ExpiresAtOffset)
        .set_audience(settings.Audience);

    if (settings.Kid) {
        token.set_key_id(std::string(*settings.Kid));
    }

    return token;
}

struct TNoopJwtCustomizer {
    template <typename TBuilder>
    void operator()(TBuilder&) const {}
};

template <typename TCustomize>
TString CreateSignedJwt(
    const TRsaKeyPair& keys,
    const TJwtSettings& settings,
    EJwtSigningAlgorithm algorithm,
    TCustomize customize)
{
    auto token = MakeJwtBuilder(settings);
    customize(token);

    switch (algorithm) {
        case EJwtSigningAlgorithm::RS256:
            return TString(token.sign(jwt::algorithm::rs256("", std::string(keys.PrivateKeyPem), "", "")));
        case EJwtSigningAlgorithm::PS256:
            return TString(token.sign(jwt::algorithm::ps256("", std::string(keys.PrivateKeyPem), "", "")));
        case EJwtSigningAlgorithm::HS256:
            return TString(token.sign(jwt::algorithm::hs256("some-secret")));
    }
}

TString CreateSignedJwt(
    const TRsaKeyPair& keys,
    const TJwtSettings& settings,
    EJwtSigningAlgorithm algorithm = EJwtSigningAlgorithm::RS256)
{
    return CreateSignedJwt(keys, settings, algorithm, TNoopJwtCustomizer{});
}

TString CreateJwt(
    const TRsaKeyPair& keys, const TString& kid, const TString& issuer,
    const TString& subject, const std::set<std::string>& aud,
    const std::vector<std::string>& groups = {},
    const TString& subClaimName = "", const TString& grpClaimName = "",
    std::chrono::seconds exp = std::chrono::seconds(3600))
{
    return CreateSignedJwt(
        keys,
        MakeJwtSettings(MakeMaybe(kid), issuer, subject, aud, std::chrono::seconds(0), exp),
        EJwtSigningAlgorithm::RS256,
        [&](auto& token) {
            if (!subClaimName.empty()) {
                token.set_payload_claim(
                    std::string(subClaimName),
                    jwt::claim(std::string(subject + "_custom-claim")));
            }

            if (!grpClaimName.empty() && !groups.empty()) {
                std::vector<picojson::value> groupValues;
                for (const auto& group : groups) {
                    groupValues.emplace_back(group);
                }
                token.set_payload_claim(std::string(grpClaimName), jwt::claim(picojson::value(groupValues)));
            }
        });
}

TString CreatePs256Jwt(
    const TRsaKeyPair& keys, const TString& kid, const TString& issuer,
    const TString& subject, const std::set<std::string>& aud)
{
    return CreateSignedJwt(keys, MakeJwtSettings(MakeMaybe(kid), issuer, subject, aud), EJwtSigningAlgorithm::PS256);
}

TString CreateExpiredJwt(
    const TRsaKeyPair& keys, const TString& kid,
    const TString& issuer, const TString& subject,
    const std::set<std::string>& aud)
{
    return CreateSignedJwt(
        keys,
        MakeJwtSettings(MakeMaybe(kid), issuer, subject, aud,
            -std::chrono::seconds(7200), -std::chrono::seconds(3600)));
}

TString CreateJwtWithoutKid(
    const TRsaKeyPair& keys, const TString& issuer,
    const TString& subject, const std::set<std::string>& aud)
{
    return CreateSignedJwt(keys, MakeJwtSettings(Nothing(), issuer, subject, aud));
}

TString CreateJwtWithEmptySubject(
    const TRsaKeyPair& keys, const TString& kid,
    const TString& issuer, const std::set<std::string>& aud)
{
    return CreateJwt(keys, kid, issuer, "", aud);
}

TString CreateJwtWithIntSubjectClaim(
    const TRsaKeyPair& keys, const TString& kid,
    const TString& issuer, const TString& subject,
    const std::set<std::string>& aud,
    const TString& subClaimName)
{
    return CreateSignedJwt(
        keys,
        MakeJwtSettings(MakeMaybe(kid), issuer, subject, aud),
        EJwtSigningAlgorithm::RS256,
        [&](auto& token) {
            token.set_payload_claim(std::string(subClaimName), jwt::claim(picojson::value(static_cast<double>(42))));
        });
}

TString CreateJwtWithMixedGroups(
    const TRsaKeyPair& keys, const TString& kid,
    const TString& issuer, const TString& subject,
    const std::set<std::string>& aud,
    const TString& grpClaimName)
{
    return CreateSignedJwt(
        keys,
        MakeJwtSettings(MakeMaybe(kid), issuer, subject, aud),
        EJwtSigningAlgorithm::RS256,
        [&](auto& token) {
            std::vector<picojson::value> groupValues;
            groupValues.emplace_back("admin");
            groupValues.emplace_back(static_cast<double>(42));
            groupValues.emplace_back("dev");
            groupValues.emplace_back(true);
            token.set_payload_claim(std::string(grpClaimName), jwt::claim(picojson::value(groupValues)));
        });
}

NKikimrProto::TExternalIdpConfig MakeConfig(
    const TString& issuer,
    const TString& audience = "",
    const TString& subClaim = "sub", const TString& grpClaim = "groups")
{
    NKikimrProto::TExternalIdpConfig c;
    c.SetIssuer(issuer);
    if (!audience.empty()) {
        c.SetAudience(audience);
    }
    c.SetSubjectClaimName(subClaim);
    c.SetGroupsClaimName(grpClaim);
    c.MutableDiscoveryPeriodicSettings()->SetSuccessRefreshPeriod("1h");
    c.MutableJwksPeriodicSettings()->SetSuccessRefreshPeriod("30m");
    c.SetAllowedClockSkew("30s");
    return c;
}

struct TSetup : public NUnitTest::TBaseFixture {
    std::unique_ptr<TTestActorSystem> Rt;
    TActorId Proxy;
    TActorId Edge;
    ui32 Node = 1;

    THashSet<TActorId> RegisteredActors;

    void SetUp(NUnitTest::TTestContext& /* ctx */) override {
        Rt = std::make_unique<TTestActorSystem>(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        Rt->Start();
        Rt->GetNode(1)->AppData->DomainsInfo->AddDomain(
            TDomainsInfo::TDomain::ConstructEmptyDomain("dom", 1).Release());
        Rt->SetLogPriority(NKikimrServices::EXTERNAL_IDP_PROVIDER, NLog::PRI_TRACE);
        Proxy = Rt->AllocateEdgeActor(Node);
        Edge = Rt->AllocateEdgeActor(Node);
    }

    void TearDown(NUnitTest::TTestContext& /* ctx */) override {
        for (const TActorId& actorId : RegisteredActors) {
            Rt->Send(new IEventHandle(actorId, Edge, new TEvents::TEvPoisonPill()), Node);
        }
    }

    TActorId RegProvider(const NKikimrProto::TExternalIdpConfig& c) {
        auto instance = Rt->Register(CreateExternalIdpProvider(c, Proxy), Node);
        RegisteredActors.insert(instance);
        return instance;
    }

    auto WaitHttp() {
        return Rt->WaitForEdgeActorEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(Proxy, false);
    }

    void DoDiscoveryAndJwks(const TString& iss, const TString& jwksUri, const TString& kid, const TString& x5c) {
        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(iss, jwksUri));
        auto j = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK", BuildJwksJson(kid, x5c));
    }

    void SendAuth(const TActorId& to, const TString& key, const TString& token) {
        Rt->Send(IEventHandle::Create(to, Edge, NActors::NewEvent<TEvExternalIdpProvider::TEvAuthenticateRequest>(key, token)), Node);
    }

    auto WaitAuth() {
        return Rt->WaitForEdgeActorEvent<TEvExternalIdpProvider::TEvAuthenticateResponse>(Edge, false);
    }
};

const TString ISS = "https://idp.example.com";
const TString JWKS = "https://idp.example.com/jwks.json";
const TString KID = "test-key-1";

void CheckJwkKeyOperations(TSetup& setup, const TString& operations, TEvExternalIdpProvider::EStatus expected) {
    const auto keys = GenerateRsaKeyPair();
    NJson::TJsonValue jwks;
    NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
    NJson::ReadJsonTree(operations, &jwks["keys"][0]["key_ops"], true);
    const auto id = setup.RegProvider(MakeConfig(ISS));
    auto discovery = setup.WaitHttp();
    ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
    auto request = setup.WaitHttp();
    ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
    setup.SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
    const auto response = setup.WaitAuth();
    UNIT_ASSERT_EQUAL(response->Get()->Status, expected);
}

TString RsaPssCertificate(const TRsaKeyPair& keys) {
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(
        BIO_new_mem_buf(keys.PrivateKeyPem.data(), keys.PrivateKeyPem.size()), BIO_free);
    UNIT_ASSERT(bio != nullptr);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
        PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr), EVP_PKEY_free);
    UNIT_ASSERT(key != nullptr);
    std::unique_ptr<RSA, decltype(&RSA_free)> rsa(
        RSAPrivateKey_dup(EVP_PKEY_get0_RSA(key.get())), RSA_free);
    UNIT_ASSERT(rsa != nullptr);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> pss(EVP_PKEY_new(), EVP_PKEY_free);
    UNIT_ASSERT(pss != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(EVP_PKEY_assign(pss.get(), EVP_PKEY_RSA_PSS, rsa.get()), 1);
    rsa.release();

    const auto der = Base64Decode(keys.X5cBase64);
    const auto* cursor = reinterpret_cast<const unsigned char*>(der.data());
    std::unique_ptr<X509, decltype(&X509_free)> cert(d2i_X509(nullptr, &cursor, der.size()), X509_free);
    UNIT_ASSERT(cert != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(X509_set_pubkey(cert.get(), pss.get()), 1);
    UNIT_ASSERT(X509_sign(cert.get(), pss.get(), EVP_sha256()) > 0);
    const auto size = i2d_X509(cert.get(), nullptr);
    UNIT_ASSERT(size > 0);
    std::string encoded(size, '\0');
    auto* output = reinterpret_cast<unsigned char*>(encoded.data());
    UNIT_ASSERT_VALUES_EQUAL(i2d_X509(cert.get(), &output), size);
    return Base64Encode(encoded);
}

TString CertificateWithKeyUsage(const TRsaKeyPair& keys, const char* usage) {
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(
        BIO_new_mem_buf(keys.PrivateKeyPem.data(), keys.PrivateKeyPem.size()), BIO_free);
    UNIT_ASSERT(bio != nullptr);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
        PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr), EVP_PKEY_free);
    UNIT_ASSERT(key != nullptr);
    const auto der = Base64Decode(keys.X5cBase64);
    const auto* cursor = reinterpret_cast<const unsigned char*>(der.data());
    std::unique_ptr<X509, decltype(&X509_free)> cert(d2i_X509(nullptr, &cursor, der.size()), X509_free);
    UNIT_ASSERT(cert != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(X509_set_version(cert.get(), 2), 1);
    std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> extension(
        X509V3_EXT_conf_nid(nullptr, nullptr, NID_key_usage, usage), X509_EXTENSION_free);
    UNIT_ASSERT(extension != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(X509_add_ext(cert.get(), extension.get(), -1), 1);
    UNIT_ASSERT(X509_sign(cert.get(), key.get(), EVP_sha256()) > 0);
    const auto size = i2d_X509(cert.get(), nullptr);
    UNIT_ASSERT(size > 0);
    std::string encoded(size, '\0');
    auto* output = reinterpret_cast<unsigned char*>(encoded.data());
    UNIT_ASSERT_VALUES_EQUAL(i2d_X509(cert.get(), &output), size);
    return Base64Encode(encoded);
}

} // namespace

Y_UNIT_TEST_SUITE(TExternalIdpProviderTest) {

    Y_UNIT_TEST_F(ExpiredCacheDoesNotKeepResettingBackoff, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        auto config = MakeConfig(ISS);
        config.MutableJwksCacheSettings()->SetTimeout("2s");
        config.MutableDiscoveryPeriodicSettings()->SetSuccessRefreshPeriod("2h");
        config.MutableJwksPeriodicSettings()->SetSuccessRefreshPeriod("1s");
        for (auto* settings : {config.MutableDiscoveryPeriodicSettings(), config.MutableJwksPeriodicSettings()}) {
            settings->SetMinErrorRefreshPeriod("1h");
            settings->SetMaxErrorRefreshPeriod("1h");
        }
        std::ignore = RegProvider(config);
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto populatedAt = Rt->GetClock();

        auto renewal = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, renewal, "Connection refused");

        // Cache expiry permits an early recovery request to both endpoints.
        auto recovery = WaitHttp();
        const auto recoveryAt = Rt->GetClock();
        UNIT_ASSERT_C(recoveryAt - populatedAt < TDuration::Seconds(10),
            "Cache expiry must still permit an early recovery attempt");
        ReplyHttpError(Rt.get(), Node, Proxy, recovery, "Connection refused");
        recovery = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, recovery, "Connection refused");

        const auto retry = WaitHttp();
        const auto elapsed = Rt->GetClock() - recoveryAt;
        // Downward jitter permits [50%, 100%] of the configured hour.
        UNIT_ASSERT_C(elapsed >= TDuration::Minutes(30),
            TStringBuilder() << "An empty expired cache must not reset backoff on every tick; retry after " << elapsed);
    }

    Y_UNIT_TEST_F(DiscoveryFetchOnBootstrap, TSetup) {
        std::ignore = RegProvider(MakeConfig(ISS));
        const auto req = WaitHttp();
        UNIT_ASSERT(req);
        UNIT_ASSERT_STRING_CONTAINS(TString{req->Get()->Request->URL}, ".well-known/openid-configuration");
    }

    Y_UNIT_TEST_F(DiscoveryInvalidResponse, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", "not-json{{{");

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);
        const auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);

        auto d2 = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d2, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto j = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK", BuildJwksJson(KID, keys.X5cBase64));

        const auto token2 = CreateJwt(keys, KID, ISS, "u2", {});
        SendAuth(id, "k2", token2);
        const auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(DiscoveryRepeatsIfNoJwksUri, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        auto d = WaitHttp();
        NJson::TJsonValue noJwks;
        noJwks["issuer"] = ISS;
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", NJson::WriteJson(noJwks, false));

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);
        const auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);

        auto d2 = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d2, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto j = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK", BuildJwksJson(KID, keys.X5cBase64));

        const auto token2 = CreateJwt(keys, KID, ISS, "u2", {});
        SendAuth(id, "k2", token2);
        const auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(JwksFetchAfterDiscovery, TSetup) {
        std::ignore = RegProvider(MakeConfig(ISS));
        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        const auto j = WaitHttp();
        UNIT_ASSERT(j);
        UNIT_ASSERT_STRING_CONTAINS(TString{j->Get()->Request->URL}, "jwks.json");
    }

    Y_UNIT_TEST_F(JwksKeysPopulated, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "user1", {});
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "user1");
    }

    Y_UNIT_TEST_F(JwksRsaParametersWithoutCertificate, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        std::unique_ptr<BIO, decltype(&BIO_free)> bio(
            BIO_new_mem_buf(keys.PublicKeyPem.data(), keys.PublicKeyPem.size()), BIO_free);
        UNIT_ASSERT(bio != nullptr);
        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
            PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr), EVP_PKEY_free);
        UNIT_ASSERT(key != nullptr);
        const auto* rsa = EVP_PKEY_get0_RSA(key.get());
        const auto encode = [](const BIGNUM* number) {
            std::string bytes(BN_num_bytes(number), '\0');
            UNIT_ASSERT_VALUES_EQUAL(BN_bn2bin(number,
                reinterpret_cast<unsigned char*>(bytes.data())), bytes.size());
            return Base64EncodeUrlNoPadding(bytes);
        };
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
        auto& jwk = jwks["keys"][0];
        jwk.EraseValue("x5c");
        jwk["n"] = encode(RSA_get0_n(rsa));
        jwk["e"] = encode(RSA_get0_e(rsa));

        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->User, "user1");
    }

    Y_UNIT_TEST_F(JweKeysCannotVerifySignatures, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
        jwks["keys"][0]["alg"] = "RSA-OAEP-256";
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(JweKeyCannotOverwriteSigningKey, TSetup) {
        const auto signingKeys = GenerateRsaKeyPair();
        const auto encryptionKeys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildMultiKeyJwksJson({
            {KID, signingKeys.X5cBase64}, {KID, encryptionKeys.X5cBase64}}), &jwks, true);
        jwks["keys"][1]["alg"] = "RSA-OAEP";
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "k1", CreateJwt(signingKeys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(NonSigningJwkUsageCannotVerifySignatures, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
        auto& jwk = jwks["keys"][0];
        jwk.EraseValue("alg");
        jwk["use"] = "enc";
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(NonSigningJwkKeyOpsCannotVerifySignatures, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
        auto& jwk = jwks["keys"][0];
        jwk.EraseValue("alg");
        jwk["key_ops"] = NJson::TJsonValue(NJson::JSON_ARRAY);
        jwk["key_ops"].AppendValue("decrypt");
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(EmptyKeyOpsCannotVerifySignatures, TSetup) {
        CheckJwkKeyOperations(*this, "[]", TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(UnknownKeyOpsCannotVerifySignatures, TSetup) {
        CheckJwkKeyOperations(*this, R"(["extension"])", TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(MalformedKeyOpsCannotVerifySignatures, TSetup) {
        CheckJwkKeyOperations(*this, R"("verify")", TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(DuplicateKeyOpsCannotVerifySignatures, TSetup) {
        CheckJwkKeyOperations(*this, R"(["verify", "verify"])", TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(VerifyKeyOpsAllowsSignatures, TSetup) {
        CheckJwkKeyOperations(*this, R"(["verify"])", TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(VerifyKeyOpsWithExtensionAllowsSignatures, TSetup) {
        CheckJwkKeyOperations(*this, R"(["extension", "verify"])", TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(SigningCertificateWithMixedKeyOpsAllowsVerification, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, CertificateWithKeyUsage(keys, "critical,digitalSignature")), &jwks, true);
        NJson::ReadJsonTree(R"(["verify", "encrypt"])", &jwks["keys"][0]["key_ops"], true);
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(JwkAlgorithmMustMatchToken, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        SendAuth(id, "k1", CreatePs256Jwt(keys, KID, ISS, "user1", {}));
        const auto response = WaitAuth();
        UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
    }

    Y_UNIT_TEST(DuplicateKidWithDifferentAlgorithms) {
        const auto keys = GenerateRsaKeyPair();
        for (const bool reverse : {false, true}) {
            TSetup setup;
            NUnitTest::TTestContext context;
            setup.SetUp(context);
            Y_DEFER { setup.TearDown(context); };
            NJson::TJsonValue jwks;
            NJson::ReadJsonTree(BuildMultiKeyJwksJson({
                {KID, keys.X5cBase64}, {KID, keys.X5cBase64}}), &jwks, true);
            jwks["keys"][reverse ? 0 : 1]["alg"] = "PS256";
            const auto id = setup.RegProvider(MakeConfig(ISS));
            auto discovery = setup.WaitHttp();
            ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
            auto request = setup.WaitHttp();
            ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
            for (const auto algorithm : {EJwtSigningAlgorithm::RS256, EJwtSigningAlgorithm::PS256}) {
                setup.SendAuth(id, "k1", CreateSignedJwt(keys,
                    MakeJwtSettings(MakeMaybe(KID), ISS, "user1", {}), algorithm));
                const auto response = setup.WaitAuth();
                UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->User, "user1");
            }
        }
    }

    Y_UNIT_TEST(DuplicateKidWithDifferentKeys) {
        const auto first = GenerateRsaKeyPair();
        const auto second = GenerateRsaKeyPair();
        const auto unknown = GenerateRsaKeyPair();
        for (const bool withoutAlgorithm : {false, true}) {
            TSetup setup;
            NUnitTest::TTestContext context;
            setup.SetUp(context);
            Y_DEFER { setup.TearDown(context); };
            NJson::TJsonValue jwks;
            NJson::ReadJsonTree(BuildMultiKeyJwksJson({
                {KID, first.X5cBase64}, {KID, second.X5cBase64}}), &jwks, true);
            if (withoutAlgorithm) {
                jwks["keys"][0].EraseValue("alg");
            }
            const auto id = setup.RegProvider(MakeConfig(ISS));
            auto discovery = setup.WaitHttp();
            ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
            auto request = setup.WaitHttp();
            ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
            for (const auto* keys : {&first, &second, &unknown}) {
                setup.SendAuth(id, "k1", CreateJwt(*keys, KID, ISS, "user1", {}));
                const auto response = setup.WaitAuth();
                UNIT_ASSERT_EQUAL(response->Get()->Status, keys == &unknown
                    ? TEvExternalIdpProvider::EStatus::UNAUTHORIZED : TEvExternalIdpProvider::EStatus::SUCCESS);
            }
            setup.SendAuth(id, "pss", CreatePs256Jwt(second, KID, ISS, "user1", {}));
            const auto response = setup.WaitAuth();
            UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
        }
    }

    Y_UNIT_TEST(CertificateKeyUsageWithoutJwkMetadata) {
        const auto keys = GenerateRsaKeyPair();
        for (const auto* usage : {"critical,keyEncipherment", "critical,digitalSignature"}) {
            TSetup setup;
            NUnitTest::TTestContext context;
            setup.SetUp(context);
            Y_DEFER { setup.TearDown(context); };
            NJson::TJsonValue jwks;
            NJson::ReadJsonTree(BuildJwksJson(KID, CertificateWithKeyUsage(keys, usage)), &jwks, true);
            jwks["keys"][0].EraseValue("alg");
            const auto id = setup.RegProvider(MakeConfig(ISS));
            auto discovery = setup.WaitHttp();
            ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
            auto request = setup.WaitHttp();
            ReplyHttp(setup.Rt.get(), setup.Node, setup.Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
            setup.SendAuth(id, "k1", CreateJwt(keys, KID, ISS, "user1", {}));
            const auto response = setup.WaitAuth();
            UNIT_ASSERT_EQUAL(response->Get()->Status, TStringBuf(usage) == "critical,digitalSignature"
                ? TEvExternalIdpProvider::EStatus::SUCCESS : TEvExternalIdpProvider::EStatus::UNAVAILABLE);
        }
    }

    Y_UNIT_TEST_F(RsaPssCertificateAuthenticatesOnlyPssTokens, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, RsaPssCertificate(keys)), &jwks, true);
        jwks["keys"][0]["alg"] = "PS256";
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "pss", CreatePs256Jwt(keys, KID, ISS, "user1", {}));
        const auto success = WaitAuth();
        UNIT_ASSERT_EQUAL(success->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        SendAuth(id, "pkcs1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto rejected = WaitAuth();
        UNIT_ASSERT_EQUAL(rejected->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
    }

    Y_UNIT_TEST_F(JwkWithoutAlgorithmAllowsSupportedSignatures, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
        jwks["keys"][0].EraseValue("alg");
        const auto id = RegProvider(MakeConfig(ISS));
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));
        SendAuth(id, "pss", CreatePs256Jwt(keys, KID, ISS, "user1", {}));
        const auto pss = WaitAuth();
        UNIT_ASSERT_EQUAL(pss->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        SendAuth(id, "pkcs1", CreateJwt(keys, KID, ISS, "user1", {}));
        const auto pkcs1 = WaitAuth();
        UNIT_ASSERT_EQUAL(pkcs1->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(JwksInvalidResponse, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto j = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK", "bad{{{");

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);
        const auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);

        auto j2 = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j2, "200", "OK", BuildJwksJson(KID, keys.X5cBase64));

        const auto token2 = CreateJwt(keys, KID, ISS, "u2", {});
        SendAuth(id, "k2", token2);
        const auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(ValidTokenOk, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "sub", "groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "testuser", {},
            {"g1", "g2"}, "", "groups");
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "testuser");
        UNIT_ASSERT(r->Get()->ExpiresAt > TInstant::Now());
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups[0], "g1");
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups[1], "g2");
    }

    Y_UNIT_TEST_F(NoMatchingJwk, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, "other-key", keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(InvalidTokenErrors, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto expired = CreateExpiredJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k-exp", expired);
        const auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);

        const auto other = GenerateRsaKeyPair();
        const auto wrongSig = CreateJwt(other, KID, ISS, "u1", {});
        SendAuth(id, "k-sig", wrongSig);
        const auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
    }

    Y_UNIT_TEST_F(PreferredSubjectClaim, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "preferred_username", "groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "custom-user", {},
                                     {}, "preferred_username", "");
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "custom-user_custom-claim");
    }

    Y_UNIT_TEST_F(PreferredGroupsClaim, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "sub", "custom_groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "u1", {},
                                     {"admins", "devs"}, "", "custom_groups");
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups[0], "admins");
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups[1], "devs");
    }

    Y_UNIT_TEST_F(InvalidSubjectClaimFallsBackToSub, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "nonexistent_claim", "groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "real-user", {});
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "real-user");
    }

    Y_UNIT_TEST_F(InvalidGroupsClaimResultsInEmptyGroups, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "sub", "nonexistent_groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);
        const auto token = CreateJwt(keys, KID, ISS, "u1", {},
                                     {"g1"}, "", "actual_groups");
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups.size(), 0);
    }

    Y_UNIT_TEST_F(AuthBeforeJwksReturnsError, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();

        const auto t1 = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", t1);

        const auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);

        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto j = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK", BuildJwksJson(KID, keys.X5cBase64));

        const auto t2 = CreateJwt(keys, KID, ISS, "u2", {});
        SendAuth(id, "k2", t2);
        const auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
    }

    Y_UNIT_TEST_F(AuthBeforeDiscoveryReturnsError, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);

        ReplyHttpError(Rt.get(), Node, Proxy, d, "Network unreachable");
    }

    Y_UNIT_TEST_F(WrongIssuerRejected, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwt(keys, KID, "https://wrong-issuer.com", "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
    }

    Y_UNIT_TEST_F(NonHttpsIssuerDisablesFetches, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const TString httpIss = "http://idp.example.com";
        const auto id = RegProvider(MakeConfig(httpIss));

        const auto token = CreateJwt(keys, KID, httpIss, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(NonHttpsJwksUriRejected, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        const TString httpJwks = "http://idp.example.com/jwks.json";
        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, httpJwks));

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(ConfiguredAudienceAccepted, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "my-client-id"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwt(keys, KID, ISS, "u1", {"my-client-id"});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "u1");
    }

    Y_UNIT_TEST_F(AudienceMismatchRejected, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "my-client-id"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwt(keys, KID, ISS, "u1", {"wrong-audience"});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
    }

    Y_UNIT_TEST_F(NoConfiguredAudienceDoesNotVerifyTokenAudience, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwt(keys, KID, ISS, "u1", {"some-random-audience"});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "u1");
    }

    Y_UNIT_TEST_F(NoKidInTokenRejected, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwtWithoutKid(keys, ISS, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST_F(JwksFetchNetworkError, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, JWKS));

        auto j = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, j, "Connection refused");

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(DiscoveryIssuerMismatch, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();
        NJson::TJsonValue discoveryJson;
        discoveryJson["issuer"] = "https://wrong-issuer.com";
        discoveryJson["jwks_uri"] = JWKS;
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", NJson::WriteJson(discoveryJson, false));

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(DiscoveryHttp500Error, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, d, "HTTP 500 Internal Server Error");

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);

        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(PeriodicJwksRefresh, TSetup) {
        const auto keys1 = GenerateRsaKeyPair();
        const auto keys2 = GenerateRsaKeyPair();

        auto config = MakeConfig(ISS);
        config.MutableJwksPeriodicSettings()->SetSuccessRefreshPeriod("1s");
        config.MutableDiscoveryPeriodicSettings()->SetSuccessRefreshPeriod("2h");
        const auto id = RegProvider(config);

        DoDiscoveryAndJwks(ISS, JWKS, KID, keys1.X5cBase64);

        auto token1 = CreateJwt(keys1, KID, ISS, "u1", {});
        SendAuth(id, "k1", token1);
        auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);

        auto jwksReq = WaitHttp();
        UNIT_ASSERT_STRING_CONTAINS(TString{jwksReq->Get()->Request->URL}, "jwks");
        ReplyHttp(Rt.get(), Node, Proxy, jwksReq, "200", "OK", BuildJwksJson("key-2", keys2.X5cBase64));

        auto token2 = CreateJwt(keys2, "key-2", ISS, "u2", {});
        SendAuth(id, "k2", token2);
        auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r2->Get()->User, "u2");
    }

    Y_UNIT_TEST_F(PeriodicDiscoveryRefresh, TSetup) {
        const auto initialKeys = GenerateRsaKeyPair();
        const auto fallbackKeys = GenerateRsaKeyPair();

        auto config = MakeConfig(ISS);
        config.MutableDiscoveryPeriodicSettings()->SetSuccessRefreshPeriod("1s");
        config.MutableJwksPeriodicSettings()->SetSuccessRefreshPeriod("2h");
        std::ignore = RegProvider(config);

        DoDiscoveryAndJwks(ISS, JWKS, KID, initialKeys.X5cBase64);

        bool sawDiscovery = false;
        for (int i = 0; i < 3; ++i) {
            auto req = WaitHttp();
            TString url(req->Get()->Request->URL);
            if (url.Contains("openid-configuration")) {
                sawDiscovery = true;
                ReplyHttp(Rt.get(), Node, Proxy, req, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
                break;
            }
            ReplyHttp(Rt.get(), Node, Proxy, req, "200", "OK", BuildJwksJson(KID, fallbackKeys.X5cBase64));
        }
        UNIT_ASSERT_C(sawDiscovery, "Expected at least one periodic discovery request");
    }

    Y_UNIT_TEST_F(MalformedTokenReturnsBadRequest, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        SendAuth(id, "k1", "this-is-not-a-jwt-token");
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST_F(UnsupportedAlgorithmReturnsBadRequest, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateSignedJwt(
            keys,
            MakeJwtSettings(MakeMaybe(KID), ISS, "u1", {}),
            EJwtSigningAlgorithm::HS256);

        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST_F(JweTokenAlgorithmReturnsBadRequestBeforeKeyLookup, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, "other-key", keys.X5cBase64);
        const auto signedToken = CreateJwt(keys, KID, ISS, "user1", {});
        for (const auto* algorithm : {"RSA-OAEP-256", "ECDH-ES"}) {
            NJson::TJsonValue header;
            header["alg"] = algorithm;
            header["kid"] = KID;
            const TString token = Base64EncodeUrlNoPadding(NJson::WriteJson(header, false))
                + "." + TStringBuf(signedToken).After('.');
            SendAuth(id, "k1", token);
            const auto response = WaitAuth();
            UNIT_ASSERT_EQUAL(response->Get()->Status, TEvExternalIdpProvider::EStatus::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST_F(Ps256TokenAuthenticates, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        NJson::TJsonValue jwks;
        NJson::ReadJsonTree(BuildJwksJson(KID, keys.X5cBase64), &jwks, true);
        jwks["keys"][0]["alg"] = "PS256";
        auto discovery = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, discovery, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto request = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, request, "200", "OK", NJson::WriteJson(jwks, false));

        const auto token = CreatePs256Jwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "u1");
    }

    Y_UNIT_TEST_F(UnsupportedJwksWithoutX5cLeavesEmptyCache, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, JWKS));

        auto j = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK",
            BuildUnsupportedJwksJsonWithoutX5c(KID));

        const auto token = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

    Y_UNIT_TEST_F(AllowedClockSkewAcceptsRecentlyExpired, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        auto config = MakeConfig(ISS);
        config.SetAllowedClockSkew("60s");
        const auto id = RegProvider(config);
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        // Create a token that expired 30 seconds ago (within 60s skew)
        const auto token = CreateSignedJwt(
            keys,
            MakeJwtSettings(MakeMaybe(KID), ISS, "u1", {},
                -std::chrono::seconds(3600), -std::chrono::seconds(30)));

        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "u1");
    }

    Y_UNIT_TEST_F(MultipleJwksKeysBothUsable, TSetup) {
        const auto keys1 = GenerateRsaKeyPair();
        const auto keys2 = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));

        auto d = WaitHttp();
        ReplyHttp(Rt.get(), Node, Proxy, d, "200", "OK", BuildDiscoveryJson(ISS, JWKS));
        auto j = WaitHttp();
        TVector<std::pair<TString, TString>> kidX5cPairs = {
            {"key-1", keys1.X5cBase64},
            {"key-2", keys2.X5cBase64}
        };
        ReplyHttp(Rt.get(), Node, Proxy, j, "200", "OK", BuildMultiKeyJwksJson(kidX5cPairs));

        // Token signed with key-1
        const auto token1 = CreateJwt(keys1, "key-1", ISS, "u1", {});
        SendAuth(id, "k1", token1);
        const auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r1->Get()->User, "u1");

        // Token signed with key-2
        const auto token2 = CreateJwt(keys2, "key-2", ISS, "u2", {});
        SendAuth(id, "k2", token2);
        const auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r2->Get()->User, "u2");
    }

    Y_UNIT_TEST_F(EmptySubjectReturnsUnauthorized, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwtWithEmptySubject(keys, KID, ISS, {});
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::UNAUTHORIZED);
    }

    Y_UNIT_TEST_F(NonStringSubjectClaimFallsBackToSub, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "int_claim", "groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwtWithIntSubjectClaim(keys, KID, ISS, "fallback-sub",
            {}, "int_claim");
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->User, "fallback-sub");
    }

    Y_UNIT_TEST_F(GroupsClaimMixedTypesExtractsStringsOnly, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        const auto id = RegProvider(MakeConfig(ISS, "", "sub", "mixed_groups"));
        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        const auto token = CreateJwtWithMixedGroups(keys, KID, ISS, "u1",
                                                    {}, "mixed_groups");
        SendAuth(id, "k1", token);
        const auto r = WaitAuth();
        UNIT_ASSERT_EQUAL(r->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);
        // Only string values should be extracted from the mixed array
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups[0], "admin");
        UNIT_ASSERT_VALUES_EQUAL(r->Get()->Groups[1], "dev");
    }

    Y_UNIT_TEST_F(JwksCacheStalenessClears, TSetup) {
        const auto keys = GenerateRsaKeyPair();
        auto config = MakeConfig(ISS);
        config.MutableJwksCacheSettings()->SetTimeout("2s");
        config.MutableJwksPeriodicSettings()->SetSuccessRefreshPeriod("1s");
        config.MutableDiscoveryPeriodicSettings()->SetSuccessRefreshPeriod("2h");
        const auto id = RegProvider(config);

        DoDiscoveryAndJwks(ISS, JWKS, KID, keys.X5cBase64);

        // Auth should succeed initially
        auto token1 = CreateJwt(keys, KID, ISS, "u1", {});
        SendAuth(id, "k1", token1);
        auto r1 = WaitAuth();
        UNIT_ASSERT_EQUAL(r1->Get()->Status, TEvExternalIdpProvider::EStatus::SUCCESS);

        // JWKS refresh fails -- reply with error
        auto jwksReq = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, jwksReq, "Connection refused");

        // After the staleness period the cache is cleared and the backoffs of both
        // the discovery and the JWKS refresh are reset, so two more requests
        // (discovery and JWKS) arrive; fail both of them
        auto req2 = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, req2, "Connection refused");
        auto req3 = WaitHttp();
        ReplyHttpError(Rt.get(), Node, Proxy, req3, "Connection refused");

        // Auth should now fail because cache was cleared due to staleness
        auto token2 = CreateJwt(keys, KID, ISS, "u2", {});
        SendAuth(id, "k2", token2);
        auto r2 = WaitAuth();
        UNIT_ASSERT_EQUAL(r2->Get()->Status, TEvExternalIdpProvider::EStatus::UNAVAILABLE);
    }

}

} // namespace NKikimr
