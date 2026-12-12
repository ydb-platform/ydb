#include <ydb/core/mon/audit/audit.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

using namespace NMonitoring::NAudit;

namespace {

NHttp::THttpIncomingRequestPtr MakeRequest(TString method, TString url) {
    static TVector<TString> Storage;

    auto request = MakeIntrusive<NHttp::THttpIncomingRequest>();
    Storage.emplace_back(std::move(method));
    request->Method = Storage.back();
    Storage.emplace_back(std::move(url));
    request->URL = Storage.back();

    return request;
}

TString LoginAuditBody(TStringBuf body) {
    return ExtractAuditBody({.Method = "POST", .URL = "/login", .Headers = "Content-Type: application/json\r\n", .Body = body});
}

} // namespace

Y_UNIT_TEST_SUITE(TAuditTest) {
    Y_UNIT_TEST(MaskPasswordInJsonAuditBody) {
        const TStringBuf body = R"({"user":"password","password" : "test-password","database":"/Root/Admin","request_id":1234567890.25})";
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(LoginAuditBody(body), &json));
        UNIT_ASSERT_VALUES_EQUAL(json["password"].GetStringSafe(), "<obfuscated>");
        UNIT_ASSERT_VALUES_EQUAL(json["user"].GetStringSafe(), "password");
        UNIT_ASSERT_VALUES_EQUAL(json["database"].GetStringSafe(), "/Root/Admin");
        UNIT_ASSERT_VALUES_EQUAL(json["request_id"].GetDoubleSafe(), 1234567890.25);
    }

    Y_UNIT_TEST(MaskingPreservesOriginalRequestBody) {
        constexpr TStringBuf expectedBody = R"({ "user": "test_user", "password": "test-password", "database": "/Root" })";
        TString body(expectedBody);
        NHttp::THttpRequest request{.Method = "POST", .URL = "/login", .Headers = "Content-Type: application/json; charset=utf-8\r\n", .Body = body};

        const TString auditBody = ExtractAuditBody(request);
        UNIT_ASSERT_VALUES_EQUAL(request.Body, expectedBody);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(auditBody, &json));
        UNIT_ASSERT_VALUES_EQUAL(json["password"].GetStringSafe(), "<obfuscated>");
    }

    Y_UNIT_TEST(AuditDisabledWithoutAppData) {
        UNIT_ASSERT(!TAuditCtx::AuditEnabled(NKikimrConfig::TAuditConfig::TLogClassConfig::Completed, NACLibProto::SUBJECT_TYPE_ANONYMOUS));
    }

    Y_UNIT_TEST(ModifyingMethodsAlwaysAuditable) {
        TAuditCtx ctx;
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("POST", "/path")));
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("PUT", "/path")));
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("DELETE", "/path")));

        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("POST", "/counters")));
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("PUT", "/counters")));
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("DELETE", "/counters")));
    }

    Y_UNIT_TEST(OptionsRequestsAreNotAudited) {
        TAuditCtx ctx;
        UNIT_ASSERT(!ctx.AuditableRequest(MakeRequest("OPTIONS", "/path")));
    }

    Y_UNIT_TEST(DeniedPathsAreNotAudited) {
        TAuditCtx ctx;
        UNIT_ASSERT(!ctx.AuditableRequest(MakeRequest("GET", "/counters")));
        UNIT_ASSERT(!ctx.AuditableRequest(MakeRequest("GET", "/viewer/subpage")));
        UNIT_ASSERT(!ctx.AuditableRequest(MakeRequest("GET", "/viewer?mode=overview")));
        UNIT_ASSERT(!ctx.AuditableRequest(MakeRequest("GET", "/monitoring/cluster/static/js/24615.12b53f26.chunk.js")));
    }

    Y_UNIT_TEST(OtherGetRequestsAreAudited) {
        TAuditCtx ctx;
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("GET", "/other")));
        UNIT_ASSERT(ctx.AuditableRequest(MakeRequest("GET", "/viewerstats?mode=overview")));
    }
}
