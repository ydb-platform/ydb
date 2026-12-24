#include <ydb/services/sqs_topic/queue_url/utils.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/string/subst.h>

using namespace NKikimr::NSqsTopic;

Y_UNIT_TEST_SUITE(SqsTopicQueueUrl) {
    Y_UNIT_TEST(ParseEmpty) {
        UNIT_ASSERT(!ParseQueueUrl("").has_value());
        UNIT_ASSERT(!ParseQueueUrl("http://sqs.ydb.tech/").has_value());
    }

    Y_UNIT_TEST(BasicPack) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic/path",
            .Consumer = "ydb_sqs_consumer",
            .Fifo = false,
        };
        TString result = PackQueueUrlPath(qu);
        UNIT_ASSERT_VALUES_EQUAL(result, "/v1/5//Root/10/topic/path/16/ydb_sqs_consumer");
        UNIT_ASSERT(*ParseQueueUrlPath(result) == qu);
        UNIT_ASSERT(*ParseQueueUrl(result) == qu);
    }

    Y_UNIT_TEST(ParsePackedRelativePath) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "NotATopicQueue",
            .Consumer = "consumer",
            .Fifo = false,
        };
        const TString packed = PackQueueUrlPath(qu);
        auto parsedPath = ParseQueueUrlPath(packed);
        UNIT_ASSERT_C(parsedPath.has_value(), parsedPath.error());
        UNIT_ASSERT(*parsedPath == qu);
        auto parsed = ParseQueueUrl(packed);
        UNIT_ASSERT_C(parsed.has_value(), parsed.error());
        UNIT_ASSERT(*parsed == qu);
    }

    Y_UNIT_TEST(BasicPackFifo) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic/path",
            .Consumer = "ydb_sqs_consumer",
            .Fifo = true,
        };
        TString result = PackQueueUrlPath(qu);
        UNIT_ASSERT_VALUES_EQUAL(result, "/v1/5//Root/10/topic/path/16/ydb_sqs_consumer.fifo");
        UNIT_ASSERT(*ParseQueueUrlPath(result) == qu);
    }

    Y_UNIT_TEST(UndoJavaSdkDoubleSlashRestoresEveryEscape) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "/Root/q",
            .Consumer = "consumer",
            .Fifo = false,
        };
        const TString packed = PackQueueUrlPath(qu);
        UNIT_ASSERT_VALUES_EQUAL(packed, "/v1/5//Root/7//Root/q/8/consumer");
        const TString wire = "/v1/5/%2FRoot/7/%2FRoot/q/8/consumer";
        UNIT_ASSERT_VALUES_EQUAL(UndoJavaSdkDoubleSlash(wire), packed);
        UNIT_ASSERT(*ParseQueueUrlPath(UndoJavaSdkDoubleSlash(wire)) == qu);
        UNIT_ASSERT_VALUES_EQUAL(UndoJavaSdkDoubleSlash(packed), packed);
    }

    Y_UNIT_TEST(CollapsedSlashesAreRestored) {
        const TVector<TRichQueueUrl> urls{
            {.Database = "/Root", .TopicPath = "q", .Consumer = "c"},
            {.Database = "/Root/base_name", .TopicPath = "dir/topic", .Consumer = "ydb-sqs-consumer"},
            {.Database = "/Root/base_name", .TopicPath = "topic.fifo", .Consumer = "consumer", .Fifo = true},
            // Fields that look like a length of the next field.
            {.Database = "/Root/12", .TopicPath = "7/8", .Consumer = "5/6"},
            {.Database = "/1", .TopicPath = "1", .Consumer = "1"},
            // GetQueueUrl keeps an absolute topic name, so there are two "//".
            {.Database = "/Root", .TopicPath = "/Root/q", .Consumer = "c"},
            {.Database = "/Root/12", .TopicPath = "/Root/12/3/4", .Consumer = "shared/consumer", .Fifo = true},
            {.Database = "/Root", .TopicPath = "q", .Consumer = ""},
        };
        for (const auto& url : urls) {
            const TString packed = PackQueueUrlPath(url);
            TString collapsed = packed;
            SubstGlobal(collapsed, "//", "/");
            UNIT_ASSERT_VALUES_UNEQUAL(collapsed, packed);

            UNIT_ASSERT_VALUES_EQUAL(RestoreCollapsedSlashes(collapsed), packed);
            UNIT_ASSERT_VALUES_EQUAL(RestoreCollapsedSlashes(packed), packed);
            // The strict parser never takes a collapsed path for another queue.
            UNIT_ASSERT_C(!ParseQueueUrlPath(collapsed).has_value(), collapsed);

            for (const TString& path : {packed, collapsed}) {
                const auto parsed = ParseQueueUrl("https://sqs.example.net:8443" + path);
                UNIT_ASSERT_C(parsed.has_value(), path << ": " << parsed.error());
                UNIT_ASSERT_C(*parsed == url, path);
            }
        }
    }

    Y_UNIT_TEST(PackDropsRedundantTopicSlashes) {
        const auto pack = [](TString topicPath) {
            return PackQueueUrlPath({.Database = "/Root", .TopicPath = std::move(topicPath), .Consumer = "c"});
        };
        UNIT_ASSERT_VALUES_EQUAL(pack("/Root//q"), "/v1/5//Root/7//Root/q/1/c");
        UNIT_ASSERT_VALUES_EQUAL(pack("//Root///q//"), "/v1/5//Root/7//Root/q/1/c");
        UNIT_ASSERT_VALUES_EQUAL(pack("dir//q/"), "/v1/5//Root/5/dir/q/1/c");

        // A QueueUrl returned earlier is still read as is.
        const auto parsed = ParseQueueUrl("https://sqs.example.net/v1/5//Root/8//Root//q/1/c");
        UNIT_ASSERT_C(parsed.has_value(), parsed.error());
        UNIT_ASSERT_VALUES_EQUAL(parsed->TopicPath, "/Root//q");
    }

    Y_UNIT_TEST(MalformedPathIsNotRestored) {
        for (const TStringBuf path : {
            "",
            "/",
            "/v1",
            "/v1/",
            "/v1/5",
            "/v1/5/Root",
            "/v1/5/Root/",
            "/v1/5/Root/1",
            "/v1/5/Root/1/q",
            "/v1/0/Root/1/q/1/c",
            "/v1/6/Root/1/q/1/c",
            "/v1/7/Root/1/q/1/c",
            "/v1/x/Root/1/q/1/c",
            "/v1/5/Root/9/q/1/c",
            "/v1/18446744073709551615/Root/1/q/1/c",
            "/v1/18446744073709551616/Root/1/q/1/c",
            "/v2/5/Root/1/q/1/c",
        }) {
            UNIT_ASSERT_VALUES_EQUAL(RestoreCollapsedSlashes(path), path);
            UNIT_ASSERT_C(!ParseQueueUrl(TString::Join("https://sqs.example.net", path)).has_value(), path);
        }
        // The slashes are restored, but the consumer is still shorter than its length.
        UNIT_ASSERT(!ParseQueueUrl("https://sqs.example.net/v1/5/Root/1/q/3/c").has_value());
    }

    Y_UNIT_TEST(MakeQueueUrlPrefersRequestEndpoint) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic",
            .Consumer = "consumer",
            .Fifo = false,
        };
        const TString url = MakeQueueUrl(
            qu,
            "https://lbkx.example.net:8443",
            "node.example.net",
            2135);
        UNIT_ASSERT_VALUES_EQUAL(
            url,
            "https://lbkx.example.net:8443/v1/5//Root/5/topic/8/consumer");
    }

    Y_UNIT_TEST(MakeQueueUrlStripsTrailingSlashFromRequestEndpoint) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic",
            .Consumer = "consumer",
            .Fifo = false,
        };
        const TString url = MakeQueueUrl(
            qu,
            "https://lbkx.example.net:8443/",
            "node.example.net",
            2135);
        UNIT_ASSERT_VALUES_EQUAL(
            url,
            "https://lbkx.example.net:8443/v1/5//Root/5/topic/8/consumer");
    }

    Y_UNIT_TEST(MakeQueueUrlFallsBackToFqdnAndHttpProxyPort) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic",
            .Consumer = "consumer",
            .Fifo = false,
        };
        const TString url = MakeQueueUrl(qu, "", "vla5-2135.example.net", 2135, true);
        UNIT_ASSERT_VALUES_EQUAL(
            url,
            "https://vla5-2135.example.net:2135/v1/5//Root/5/topic/8/consumer");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeQueueUrlEndpoint("", "vla5-2135.example.net", 2135, true),
            "https://vla5-2135.example.net:2135");
    }

    Y_UNIT_TEST(MakeQueueUrlFallbackUsesHttpWhenNotSecure) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic",
            .Consumer = "consumer",
            .Fifo = false,
        };
        UNIT_ASSERT_VALUES_EQUAL(
            MakeQueueUrl(qu, "", "localhost", 2135, false),
            "http://localhost:2135/v1/5//Root/5/topic/8/consumer");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeQueueUrlEndpoint("", "localhost", 2135, false),
            "http://localhost:2135");
    }

    Y_UNIT_TEST(MakeQueueUrlFallbackOmitsZeroPort) {
        TRichQueueUrl qu{
            .Database = "/Root",
            .TopicPath = "topic",
            .Consumer = "consumer",
            .Fifo = false,
        };
        UNIT_ASSERT_VALUES_EQUAL(
            MakeQueueUrl(qu, "", "vla5-2135.example.net", 0, true),
            "https://vla5-2135.example.net/v1/5//Root/5/topic/8/consumer");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeQueueUrlEndpoint("", "vla5-2135.example.net", 0, true),
            "https://vla5-2135.example.net");
        UNIT_ASSERT_VALUES_EQUAL(
            MakeQueueUrlEndpoint("", "localhost", 0, false),
            "http://localhost");
    }
}
