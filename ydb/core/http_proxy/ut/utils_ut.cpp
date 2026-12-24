#include <ydb/core/http_proxy/http_req.h>
#include <ydb/core/http_proxy/utils.h>
#include <ydb/core/base/path.h>

#include <ydb/library/actors/http/http.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/ptr.h>
#include <util/string/builder.h>

using namespace NKikimr::NHttpProxy;

Y_UNIT_TEST_SUITE(SqsRequestEndpoint) {
    Y_UNIT_TEST(EmptyHostWithoutForwardedHost) {
        UNIT_ASSERT_VALUES_EQUAL(MakeSqsRequestEndpoint("", "", false), "");
        UNIT_ASSERT_VALUES_EQUAL(MakeSqsRequestEndpoint("", "X-Forwarded-Proto: https\r\n", false), "");
    }

    Y_UNIT_TEST(UsesHostAndPlainHttp) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint("sqs.ydb.test:8443", "", false),
            "http://sqs.ydb.test:8443");
    }

    Y_UNIT_TEST(UsesTlsWhenEndpointIsSecure) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint("sqs.ydb.test:8443", "", true),
            "https://sqs.ydb.test:8443");
    }

    Y_UNIT_TEST(PrefersForwardedHostAndProto) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "vla5-2135.lbkx.example.net:8771",
                "X-Forwarded-Host: lbkx.example.net:8443\r\n"
                "X-Forwarded-Proto: HTTPS\r\n",
                false),
            "https://lbkx.example.net:8443");
    }

    Y_UNIT_TEST(TakesFirstForwardedTokenAndLowercasesProto) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "backend:8771",
                "X-Forwarded-Host: lbkx.example.net:8443, backend:8771\r\n"
                "X-Forwarded-Proto: HTTPS, http\r\n",
                false),
            "https://lbkx.example.net:8443");
    }

    Y_UNIT_TEST(IgnoresInvalidForwardedHostAndUsesRequestHost) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Host: evil.com/phishing#\r\n",
                false),
            "http://sqs.ydb.test:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Host: evil.com?next=1\r\n",
                true),
            "https://sqs.ydb.test:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "evil.com/phishing#",
                "X-Forwarded-Host: evil.com/phishing#\r\n",
                false),
            "");
    }

    Y_UNIT_TEST(IgnoresUnknownForwardedProtoAndUsesConnectionScheme) {
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Proto: ftp\r\n",
                false),
            "http://sqs.ydb.test:8443");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(
                "sqs.ydb.test:8443",
                "X-Forwarded-Proto: FTP, https\r\n",
                true),
            "https://sqs.ydb.test:8443");
    }

    Y_UNIT_TEST(ParsedHttpRequestWithTlsEndpoint) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        endpoint->Secure = true;
        const TString raw =
            "POST / HTTP/1.1\r\n"
            "Host: vla5-2135.lbkx.example.net:8771\r\n"
            "X-Forwarded-Host: lbkx.example.net:8443\r\n"
            "X-Forwarded-Proto: HTTPS, http\r\n"
            "\r\n";
        auto request = MakeIntrusive<NHttp::THttpIncomingRequest>(
            raw, endpoint, NHttp::THttpConfig::SocketAddressType{});
        const bool tlsSecure = request->Endpoint && request->Endpoint->Secure;
        UNIT_ASSERT(tlsSecure);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeSqsRequestEndpoint(request->Host, request->Headers, tlsSecure),
            "https://lbkx.example.net:8443");
    }
}

Y_UNIT_TEST_SUITE(DatabasePathFromRequestUrl) {
    Y_UNIT_TEST(EmptyAndRoot) {
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(""), "");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/"), "");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/?folderId=abc"), "");
    }

    Y_UNIT_TEST(StripsTrailingSlash) {
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/Root"), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/Root/"), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl("/Root/?folderId=abc"), "/Root");
    }

    Y_UNIT_TEST(FederationEndpoint) {
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/Root/logbroker-federation/thist"),
            "/Root/logbroker-federation/thist");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/Root/logbroker-federation/thist/"),
            "/Root/logbroker-federation/thist");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/Root/federation/"),
            "/Root/federation");
    }

    Y_UNIT_TEST(QueueUrlPath) {
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer"),
            "/Root");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer?Action=SendMessage"),
            "/Root");
        // /Root/federation is 16 bytes, so the length prefix is followed by "//".
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/16//Root/federation/5/topic/8/consumer"),
            "/Root/federation");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/not-a-queue"),
            "/v1/not-a-queue");
    }

    Y_UNIT_TEST(PercentEncodedDatabaseSlash) {
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/5/%2FRoot/16/ExampleQueueName/16/ydb-sqs-consumer"),
            "/Root");
        // The SDK rewrites only "//", so the slash inside "/Root/federation" stays.
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl("/v1/16/%2FRoot/federation/5/topic/8/consumer?Action=SendMessage"),
            "/Root/federation");
        UNIT_ASSERT_VALUES_EQUAL(
            QueueUrlPathFromRequestTarget("/v1/5/%2FRoot/16/ExampleQueueName/16/ydb-sqs-consumer?Action=SendMessage"),
            "/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer");
        // "%252F" is not the SDK rewrite of "//", so it is not a queue target.
        const TStringBuf doubleEncoded = "/v1/5/%252FRoot/16/ExampleQueueName/16/ydb-sqs-consumer";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(doubleEncoded), doubleEncoded);
        UNIT_ASSERT(QueueUrlPathFromRequestTarget(doubleEncoded).empty());
    }

    Y_UNIT_TEST(PercentEncodedAbsoluteTopicSlash) {
        // GetQueueUrl of the absolute topic name /Root/q. The SDK escapes both "//".
        constexpr TStringBuf wire = "/v1/5/%2FRoot/7/%2FRoot/q/16/ydb-sqs-consumer?Action=SendMessage";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(wire), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(wire), "/v1/5//Root/7//Root/q/16/ydb-sqs-consumer");
    }

    Y_UNIT_TEST(CollapsedSlashes) {
        constexpr TStringBuf relativeTopic = "/v1/16/Root/federation/5/topic/8/consumer?Action=SendMessage";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(relativeTopic), "/Root/federation");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(relativeTopic), "/v1/16//Root/federation/5/topic/8/consumer");

        constexpr TStringBuf absoluteTopic = "/v1/5/Root/7/Root/q/16/ydb-sqs-consumer";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(absoluteTopic), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(absoluteTopic), "/v1/5//Root/7//Root/q/16/ydb-sqs-consumer");

        // The consumer is the literal "%2Fc", not the Java SDK escape.
        constexpr TStringBuf literalEscape = "/v1/5/Root/1/q/4/%2Fc";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(literalEscape), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(literalEscape), "/v1/5//Root/1/q/4/%2Fc");

        // Data Streams still reads the same path as a database.
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(absoluteTopic, false), absoluteTopic);

        // The length does not match, so this is not a queue target.
        constexpr TStringBuf wrongLength = "/v1/6/Root/1/q/1/c";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(wrongLength), wrongLength);
        UNIT_ASSERT(QueueUrlPathFromRequestTarget(wrongLength).empty());
    }

    Y_UNIT_TEST(LiteralPercentInFieldIsNotDecoded) {
        // Four literal bytes. Decoding first would turn them into "c1".
        constexpr TStringBuf path = "/v1/5//Root/1/q/4/c%31";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(path), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(path), path);

        // The SDK transport rewrites only "//" to "/%2F" and leaves "c%31" in place.
        constexpr TStringBuf wire = "/v1/5/%2FRoot/1/q/4/c%31";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(wire), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(QueueUrlPathFromRequestTarget(wire), path);
    }

    Y_UNIT_TEST(RelativeDatabaseIsNotAQueueTarget) {
        // On a cluster with domain v1 this is a database path. The length-prefixed
        // reader would otherwise return the relative name "prod".
        constexpr TStringBuf dataStreamsPath = "/v1/4/prod/5/queue/4/live";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(dataStreamsPath, true), dataStreamsPath);
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(dataStreamsPath, false), dataStreamsPath);
        UNIT_ASSERT(QueueUrlPathFromRequestTarget(dataStreamsPath).empty());
    }

    Y_UNIT_TEST(DataStreamsKeepsQueueShapedPath) {
        constexpr TStringBuf queueShaped = "/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer";
        UNIT_ASSERT_VALUES_EQUAL(ParseDatabasePathFromRequestUrl(queueShaped, true), "/Root");
        UNIT_ASSERT_VALUES_EQUAL(
            ParseDatabasePathFromRequestUrl(queueShaped, false),
            NKikimr::CanonizePath(TString{queueShaped}));
        UNIT_ASSERT_VALUES_UNEQUAL(ParseDatabasePathFromRequestUrl(queueShaped, false), "/Root");
    }

    Y_UNIT_TEST(RequestContextSelectsQueueParsingByApi) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        const NKikimrConfig::TServerlessProxyConfig config;

        const TString encodedSqs =
            "POST /v1/5/%2FRoot/16/ExampleQueueName/16/ydb-sqs-consumer HTTP/1.1\r\n"
            "Host: example.amazonaws.com\r\n"
            "X-Amz-Target: AmazonSQS.SendMessage\r\n"
            "Content-Type: application/x-amz-json-1.1\r\n"
            "\r\n";
        auto sqsRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            encodedSqs, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext sqsContext(config, sqsRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(sqsContext.DatabasePath, "/Root");
        UNIT_ASSERT(sqsContext.Request->URL.Contains("%2F"));

        const TString dataStreams =
            "POST /v1/4/prod/5/queue/4/live HTTP/1.1\r\n"
            "Host: example.amazonaws.com\r\n"
            "X-Amz-Target: Kinesis_20131202.DescribeStream\r\n"
            "Content-Type: application/x-amz-json-1.1\r\n"
            "\r\n";
        auto streamsRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            dataStreams, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext streamsContext(config, streamsRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(streamsContext.DatabasePath, "/v1/4/prod/5/queue/4/live");

        const TString streamsQueueShaped =
            "POST /v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer HTTP/1.1\r\n"
            "Host: example.amazonaws.com\r\n"
            "X-Amz-Target: Kinesis_20131202.DescribeStream\r\n"
            "Content-Type: application/x-amz-json-1.1\r\n"
            "\r\n";
        auto shapedRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            streamsQueueShaped, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext shapedContext(config, shapedRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_UNEQUAL(shapedContext.DatabasePath, "/Root");
        UNIT_ASSERT_VALUES_EQUAL(
            shapedContext.DatabasePath,
            NKikimr::CanonizePath(TString{"/v1/5//Root/16/ExampleQueueName/16/ydb-sqs-consumer"}));

        const TString queryBody = "Action=SendMessage&Version=2012-11-05&MessageBody=sample";
        const TString query = TStringBuilder()
            << "POST /v1/4/prod/5/queue/4/live HTTP/1.1\r\n"
            << "Host: example.amazonaws.com\r\n"
            << "Content-Type: application/x-www-form-urlencoded\r\n"
            << "Content-Length: " << queryBody.size() << "\r\n"
            << "\r\n"
            << queryBody;
        auto queryRequest = MakeIntrusive<NHttp::THttpIncomingRequest>(
            query, endpoint, NHttp::THttpConfig::SocketAddressType{});
        THttpRequestContext queryContext(config, queryRequest, {}, nullptr, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(queryContext.ApiVersion, "AmazonSQS");
        UNIT_ASSERT_VALUES_EQUAL(queryContext.DatabasePath, "/v1/4/prod/5/queue/4/live");
    }
}
