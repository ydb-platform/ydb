#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_lazy_udf_secure_params_provider.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/core/yql_udf_resolver.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/provider/yql_data_provider_impl.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/cast.h>

namespace NYql {
namespace {

class TTokenDataSource final: public TDataProviderBase {
public:
    TStringBuf GetName() const override {
        return "test";
    }

    const THashSet<TString>& GetValidClusters() override {
        return ValidClusters_;
    }

    TMaybe<TString> ResolveClusterToken(const TString& cluster) override {
        Requests.push_back(cluster);
        if (cluster == "unused") {
            ythrow yexception() << "Unused cluster must not be resolved";
        }
        if (const auto* token = Tokens.FindPtr(cluster)) {
            return *token;
        }
        return {};
    }

    TVector<TString> Requests;
    THashMap<TString, TString> Tokens = {{"used", "resolved-used"}};

private:
    const THashSet<TString> ValidClusters_ = {"used", "unused", "missing"};
};

class TTokenModule final: public NUdf::IUdfModule {
public:
    void GetAllFunctions(NUdf::IFunctionsSink& sink) const override {
        sink.Add(NUdf::TStringRef::Of("Plain"));
        sink.Add(NUdf::TStringRef::Of("WithToken"))->SetTypeAwareness();
    }

    void BuildFunctionTypeInfo(const NUdf::TStringRef& name, NUdf::TType*, const NUdf::TStringRef& typeConfig,
                               ui32, NUdf::IFunctionTypeInfoBuilder& builder) const override {
        if (name == NUdf::TStringRef::Of("WithToken")) {
            NUdf::TStringRef value;
            if (!builder.GetSecureParam(typeConfig, value)) {
                builder.SetError("Missing secure parameter");
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(value), "resolved-used");
        }
        builder.Args(0)->Done();
        builder.Returns<char*>();
    }

    void CleanupOnTerminate() const override {
    }
};

struct TFixture: public NUnitTest::TBaseFixture {
    void SetUp(NUnitTest::TTestContext&) override {
        Registry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry())->Clone();
        Registry->AddModule("", "TokenTest", NUdf::TUniquePtr<NUdf::IUdfModule>(new TTokenModule));
        Types.UdfResolver = NCommon::CreateSimpleUdfResolver(Registry.Get());
        Types.UserDataStorage = MakeIntrusive<TUserDataStorage>(TFileStoragePtr{}, TUserDataTable{}, Types.UdfResolver, TUdfIndex::TPtr{});
        Types.AddDataSource("test", Source);
        UNIT_ASSERT(Types.Initialize(Ctx));
    }

    bool Annotate(TStringBuf function, TStringBuf key = {}) {
        // clang-format off
        auto node = Ctx.Builder(TPositionHandle())
            .Callable("Udf")
                .Atom(0, function)
                .Callable(1, "Void").Seal()
                .Callable(2, "Void").Seal()
                .Atom(3, key)
            .Seal()
            .Build();
        // clang-format on
        return InstantAnnotateTypes(node, Ctx, /*wholeProgram=*/false, Types);
    }

    TIntrusivePtr<NKikimr::NMiniKQL::IMutableFunctionRegistry> Registry;
    TTypeAnnotationContext Types;
    TExprContext Ctx;
    const TIntrusivePtr<TTokenDataSource> Source = MakeIntrusive<TTokenDataSource>();
};

void CheckParam(const NUdf::ISecureParamsProvider& provider, TStringBuf key, TStringBuf expected) {
    NUdf::TStringRef value;
    UNIT_ASSERT_C(provider.GetSecureParam(key, value), key);
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(value), expected);
}

} // namespace

Y_UNIT_TEST_SUITE(TLazyUdfSecureParams) {

Y_UNIT_TEST_F(PlainUdfDoesNotResolveTokens, TFixture) {
    UNIT_ASSERT_C(Annotate("TokenTest.Plain"), Ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT(Source->Requests.empty());
}

Y_UNIT_TEST_F(UdfResolvesOnlyTheRequestedCluster, TFixture) {
    UNIT_ASSERT_C(Annotate("TokenTest.WithToken", "cluster:default_used"), Ctx.IssueManager.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(Source->Requests, (TVector<TString>{"used"}));
}

Y_UNIT_TEST_F(MissingUdfTokenIsReported, TFixture) {
    UNIT_ASSERT(!Annotate("TokenTest.WithToken", "cluster:default_missing"));
    UNIT_ASSERT_STRING_CONTAINS(Ctx.IssueManager.GetIssues().ToString(), "Missing secure parameter");
    UNIT_ASSERT_VALUES_EQUAL(Source->Requests, (TVector<TString>{"missing"}));
}

Y_UNIT_TEST(CredentialsTakePriorityOverClusterTokens) {
    TTypeAnnotationContext types;
    auto source = MakeIntrusive<TTokenDataSource>();
    types.AddDataSource("test", source);
    const auto provider = MakeLazyUdfSecureParamsProvider(types);
    types.Credentials = MakeIntrusive<TCredentials>();
    types.Credentials->AddCredential("default_used", TCredential("test", "", "explicit"));
    types.Credentials->AddCredential("named", TCredential("test", "", "named-token"));

    CheckParam(*provider, "cluster:default_used", "explicit");
    CheckParam(*provider, "token:default_used", "explicit");
    CheckParam(*provider, "token:named", "named-token");
    UNIT_ASSERT(source->Requests.empty());
}

Y_UNIT_TEST(ApiTokensAndUnknownKeys) {
    TTypeAnnotationContext types;
    const auto provider = MakeLazyUdfSecureParamsProvider(types);
    NUdf::TStringRef value;
    UNIT_ASSERT(!provider->GetSecureParam("api:oauth", value));
    UNIT_ASSERT(!provider->GetSecureParam("api:cookie", value));

    TUserCredentials credentials;
    credentials.OauthToken = "oauth";
    credentials.BlackboxSessionIdCookie = "cookie";
    types.Credentials->SetUserCredentials(credentials);
    CheckParam(*provider, "api:oauth", "oauth");
    CheckParam(*provider, "api:cookie", "cookie");
    for (const TStringBuf key : {"api:unknown", "unknown", "token:missing", "cluster:default_unknown"}) {
        UNIT_ASSERT_C(!provider->GetSecureParam(key, value), key);
    }
}

Y_UNIT_TEST(ReturnedValuesRemainValidAfterTokenChanges) {
    TTypeAnnotationContext types;
    auto source = MakeIntrusive<TTokenDataSource>();
    types.AddDataSource("test", source);
    const auto provider = MakeLazyUdfSecureParamsProvider(types);

    NUdf::TStringRef savedValue;
    UNIT_ASSERT(provider->GetSecureParam("cluster:default_used", savedValue));

    TVector<NUdf::TStringRef> savedValues;
    for (size_t i = 0; i < 100; ++i) {
        source->Tokens["used"] = ToString(i);
        NUdf::TStringRef value;
        UNIT_ASSERT(provider->GetSecureParam("cluster:default_used", value));
        savedValues.push_back(value);
    }
    for (size_t i = 0; i < savedValues.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(savedValues[i]), ToString(i));
    }
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(savedValue), "resolved-used");
}

} // Y_UNIT_TEST_SUITE(TLazyUdfSecureParams)
} // namespace NYql
