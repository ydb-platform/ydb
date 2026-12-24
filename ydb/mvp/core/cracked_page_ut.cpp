#include <ydb/mvp/core/cracked_page.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NMVP;

Y_UNIT_TEST_SUITE(TCrackedPage) {
    Y_UNIT_TEST(ParseFieldsFromUrl) {
        const TCrackedPage page("grpcs://token.endpoint:443/some/path");

        UNIT_ASSERT(page.IsParsed());
        UNIT_ASSERT_VALUES_EQUAL(page.Url, "grpcs://token.endpoint:443/some/path");
        UNIT_ASSERT_VALUES_EQUAL(page.Scheme, "grpcs");
        UNIT_ASSERT_VALUES_EQUAL(page.Host, "token.endpoint:443");
        UNIT_ASSERT_VALUES_EQUAL(page.Uri, "/some/path");
    }

    Y_UNIT_TEST(SchemeChecks) {
        const TCrackedPage noScheme("token.endpoint:443");
        UNIT_ASSERT(noScheme.IsGrpcSchemeAllowed());
        UNIT_ASSERT(noScheme.IsHttpSchemeAllowed());

        const TCrackedPage grpc("grpc://token.endpoint:443");
        UNIT_ASSERT(grpc.IsGrpcSchemeAllowed());
        UNIT_ASSERT(!grpc.IsHttpSchemeAllowed());

        const TCrackedPage http("http://token.endpoint:80");
        UNIT_ASSERT(!http.IsGrpcSchemeAllowed());
        UNIT_ASSERT(http.IsHttpSchemeAllowed());

        const TCrackedPage unknown("ftp://token.endpoint:21");
        UNIT_ASSERT(!unknown.IsGrpcSchemeAllowed());
        UNIT_ASSERT(!unknown.IsHttpSchemeAllowed());
    }

    Y_UNIT_TEST(PolicyChecksViaMethods) {
        const TCrackedPage grpcSecure("grpcs://token.endpoint:443");
        UNIT_ASSERT(grpcSecure.IsGrpcSchemeAllowed());
        UNIT_ASSERT(grpcSecure.IsSecureScheme());

        const TCrackedPage grpcInsecureRejected("grpc://token.endpoint:443");
        UNIT_ASSERT(grpcInsecureRejected.IsGrpcSchemeAllowed());
        UNIT_ASSERT(!grpcInsecureRejected.IsSecureScheme());

        const TCrackedPage httpInsecure("http://token.endpoint:80");
        UNIT_ASSERT(httpInsecure.IsHttpSchemeAllowed());
        UNIT_ASSERT(!httpInsecure.IsSecureScheme());

        const TCrackedPage httpsSecure("https://token.endpoint:443");
        UNIT_ASSERT(httpsSecure.IsHttpSchemeAllowed());
        UNIT_ASSERT(httpsSecure.IsSecureScheme());
    }

    Y_UNIT_TEST(RequestedHostAllowedByWildcard) {
        const TCrackedPage page("https://service.host.net/api");

        UNIT_ASSERT(page.IsRequestedHostAllowed({"*.host.net"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"service.host.net"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"*.other.net"}));
    }

    Y_UNIT_TEST(RequestedHostMustMatchWholeName) {
        for (TStringBuf url : {
            "https://service.host.net.other.net/api",
            "https://service.host.network/api",
            "https://service.host.net.other.net:443/api",
        }) {
            const TCrackedPage page(url);
            UNIT_ASSERT_C(!page.IsRequestedHostAllowed({"*.host.net"}), url);
            UNIT_ASSERT_C(!page.IsRequestedHostAllowed({"service.host.net"}), url);
        }
        UNIT_ASSERT(!TCrackedPage("https://other.host.net/api").IsRequestedHostAllowed({"service.host.net"}));
        UNIT_ASSERT(!TCrackedPage("https://service.host.net/api").IsRequestedHostAllowed({}));
        UNIT_ASSERT(!TCrackedPage("https://service.host.net/api").IsRequestedHostAllowed({""}));
    }

    Y_UNIT_TEST(HostOnlyRulesAllowExplicitPorts) {
        for (TStringBuf url : {
            "https://service.host.net/api",
            "https://service.host.net:443/api",
            "http://service.host.net:80/api",
            "service.host.net:8765/api",
            "https://service.host.net:65535/api",
        }) {
            const TCrackedPage page(url);
            UNIT_ASSERT_C(page.IsRequestedHostAllowed({"*.host.net"}), url);
            UNIT_ASSERT_C(page.IsRequestedHostAllowed({"service.host.net"}), url);
        }
    }

    Y_UNIT_TEST(ExplicitPortRulesMatchWholePort) {
        const std::vector<TString> allowedHosts = {"*.host.net:443"};
        UNIT_ASSERT(TCrackedPage("https://service.host.net:443/api").IsRequestedHostAllowed(allowedHosts));
        UNIT_ASSERT(!TCrackedPage("https://service.host.net:4430/api").IsRequestedHostAllowed(allowedHosts));
        UNIT_ASSERT(!TCrackedPage("https://service.host.net:8765/api").IsRequestedHostAllowed(allowedHosts));
        UNIT_ASSERT(!TCrackedPage("https://service.host.net/api").IsRequestedHostAllowed(allowedHosts));
        UNIT_ASSERT(TCrackedPage("https://service.host.net:8765/api").IsRequestedHostAllowed({"*.host.net:*"}));
        UNIT_ASSERT(TCrackedPage("https://service.host.net:8765/api").IsRequestedHostAllowed({"*.host.net:8???"}));
        UNIT_ASSERT(!TCrackedPage("https://service.host.net/api").IsRequestedHostAllowed({"*.host.net:*"}));
    }

    Y_UNIT_TEST(HostWildcardsMatchRepeatedParts) {
        const TCrackedPage repeated("https://one.host.net.two.host.net:8765/api");
        UNIT_ASSERT(repeated.IsRequestedHostAllowed({"*.host.net"}));
        UNIT_ASSERT(repeated.IsRequestedHostAllowed({"*.host.net:8765"}));

        const TCrackedPage page("https://service.host.net/api");
        UNIT_ASSERT(page.IsRequestedHostAllowed({"**.host.net"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"*?.host.net"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"serv?ce.host.net"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"*?.other.net"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"**.other.net"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"serv?.host.net"}));
    }

    Y_UNIT_TEST(HostPatternsEscapeRegexMetacharacters) {
        const TCrackedPage page("https://service.host.net/api");
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"(service|other)*.host.net"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"[a-z]*.host.net"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"service+*.host.net"}));
        UNIT_ASSERT(!TCrackedPage("https://service.otherhost.net/api").IsRequestedHostAllowed({"*.host.net"}));
    }

    Y_UNIT_TEST(HostRulesIgnoreAsciiCase) {
        const TCrackedPage page("https://Service.HOST.net:8765/api");
        UNIT_ASSERT(page.IsRequestedHostAllowed({"service.host.NET"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"*.host.NET:8765"}));
    }

    Y_UNIT_TEST(IPv6HostRulesPreservePorts) {
        const TCrackedPage page("https://[2001:db8::1]:8765/api");
        UNIT_ASSERT(page.IsRequestedHostAllowed({"[2001:DB8::1]"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"[2001:db8::1]:8765"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"[2001:db8::1]:*"}));
        UNIT_ASSERT(page.IsRequestedHostAllowed({"*"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"[2001:db8::2]"}));
        UNIT_ASSERT(!page.IsRequestedHostAllowed({"[2001:db8::1]:876"}));
        UNIT_ASSERT(TCrackedPage("https://[2001:db8::1]/api").IsRequestedHostAllowed({"[2001:db8::1]"}));
        UNIT_ASSERT(!TCrackedPage("https://[2001:db8::1]/api").IsRequestedHostAllowed({"[2001:db8::1]:*"}));
    }

    Y_UNIT_TEST(InvalidProxyAuthoritiesAreRejected) {
        for (TStringBuf url : {
            "https:///api",
            "https://:443/api",
            "https://service.host.net:/api",
            "https://service.host.net:0/api",
            "https://service.host.net:65536/api",
            "https://service.host.net:+443/api",
            "https://service.host.net:443suffix/api",
            "https://service.host.net:443:80/api",
            "https://user@service.host.net/api",
            "https://service.host.net%00.other.net/api",
            "https://service.host.net\\other.net/api",
            "https://service.host.net\n/api",
            "https://*.host.net/api",
            "https://service?.host.net/api",
            "https://[2001:db8::1/api",
            "https://[2001:db8::1]other/api",
            "https://[invalid]:443/api",
            "https://2001:db8::1/api",
        }) {
            UNIT_ASSERT_C(!TCrackedPage(url).IsRequestedHostAllowed({"*"}), url);
        }
        const TString embeddedNull = TString("https://service.host.net") + '\0' + ".other.net/api";
        UNIT_ASSERT(!TCrackedPage(embeddedNull).IsRequestedHostAllowed({"*"}));
    }

    Y_UNIT_TEST(TryGetHostAndPort) {
        TStringBuf scheme;
        TStringBuf host;
        ui16 port = 0;

        const TCrackedPage grpc("grpcs://token.endpoint:443");
        UNIT_ASSERT(grpc.TryGetHostAndPort(scheme, host, port));
        UNIT_ASSERT_VALUES_EQUAL(scheme, "grpcs://");
        UNIT_ASSERT_VALUES_EQUAL(host, "token.endpoint");
        UNIT_ASSERT_VALUES_EQUAL(port, 443);

        scheme = "";
        host = "";
        port = 0;
        const TCrackedPage noScheme("token.endpoint:2135");
        UNIT_ASSERT(noScheme.TryGetHostAndPort(scheme, host, port));
        UNIT_ASSERT_VALUES_EQUAL(scheme, "");
        UNIT_ASSERT_VALUES_EQUAL(host, "token.endpoint");
        UNIT_ASSERT_VALUES_EQUAL(port, 2135);
    }

    Y_UNIT_TEST(TryGetHostAndPortInvalidPort) {
        TStringBuf scheme;
        TStringBuf host;
        ui16 port = 0;

        const TCrackedPage badPort("grpc://token.endpoint:70000");
        UNIT_ASSERT(!badPort.TryGetHostAndPort(scheme, host, port));
    }
}
