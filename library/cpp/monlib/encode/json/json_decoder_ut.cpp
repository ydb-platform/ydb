#include "json_decoder.cpp"

#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/testing/unittest/registar.h>

#include <array>
#include <functional>

using namespace NMonitoring;

enum EJsonPart: ui8 {
    METRICS = 0,
    COMMON_TS = 1,
    COMMON_LABELS = 2,
};

constexpr std::array<TStringBuf, 3> JSON_PARTS = {
    TStringBuf(R"("metrics": [{
        "labels": { "key": "value" },
        "type": "GAUGE",
        "value": 123
    }])"),

    TStringBuf(R"("ts": 1)"),

    TStringBuf(R"("commonLabels": {
        "key1": "value1",
        "key2": "value2"
    })"),
};

TString BuildJson(std::initializer_list<EJsonPart> parts) {
    TString data = "{";

    for (auto it = parts.begin(); it != parts.end(); ++it) {
        data += JSON_PARTS[*it];

        if (it + 1 != parts.end()) {
            data += ",";
        }
    }

    data += "}";
    return data;
}

void ValidateCommonParts(
    TCommonParts&& commonParts,
    bool checkLabels,
    bool checkTs,
    TStringBuf expectedKey1 = "value1") {
    if (checkTs) {
        UNIT_ASSERT_VALUES_EQUAL(commonParts.CommonTime.MilliSeconds(), 1000);
    }

    if (checkLabels) {
        auto& labels = commonParts.CommonLabels;
        UNIT_ASSERT_VALUES_EQUAL(labels.Size(), 2);
        UNIT_ASSERT(labels.Has(TStringBuf("key1")));
        UNIT_ASSERT(labels.Has(TStringBuf("key2")));
        UNIT_ASSERT_VALUES_EQUAL(labels.Get(TStringBuf("key1")).value()->Value(), expectedKey1);
        UNIT_ASSERT_VALUES_EQUAL(labels.Get(TStringBuf("key2")).value()->Value(), "value2");
    }
}

void ValidateMetrics(const TVector<TMetricData>& metrics) {
    UNIT_ASSERT_VALUES_EQUAL(metrics.size(), 1);

    auto& m = metrics[0];
    UNIT_ASSERT_VALUES_EQUAL(m.Kind, EMetricType::GAUGE);
    auto& l = m.Labels;
    UNIT_ASSERT_VALUES_EQUAL(l.Size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(l.Get(0)->Name(), "key");
    UNIT_ASSERT_VALUES_EQUAL(l.Get(0)->Value(), "value");

    UNIT_ASSERT_VALUES_EQUAL(m.Values->Size(), 1);
    UNIT_ASSERT_VALUES_EQUAL((*m.Values)[0].GetValue().AsDouble(), 123);
}

void CheckCommonPartsCollector(TString data, bool shouldBeStopped, bool checkLabels = true, bool checkTs = true, TStringBuf metricNameLabel = "name") {
    TCommonPartsCollector commonPartsCollector;
    TDecoderJson decoder(data, &commonPartsCollector, metricNameLabel);

    bool isOk{false};
    UNIT_ASSERT_NO_EXCEPTION(isOk = decoder.Read());
    UNIT_ASSERT_VALUES_EQUAL(isOk, !shouldBeStopped);

    ValidateCommonParts(commonPartsCollector.CommonParts(), checkLabels, checkTs);
}

TCommonParts ParseCommonParts(TStringBuf data, ECommonDataParsingStrategy strategy) {
    TCommonPartsCollector collector;
    CollectCommonParts(data, &collector, "name", strategy);
    return collector.CommonParts();
}

Y_UNIT_TEST_SUITE(TJsonDecoderTest) {
    Y_UNIT_TEST(FullCommonParts) {
        CheckCommonPartsCollector(BuildJson({COMMON_LABELS, COMMON_TS, METRICS}), true);
        CheckCommonPartsCollector(BuildJson({COMMON_TS, COMMON_LABELS, METRICS}), true);

        CheckCommonPartsCollector(BuildJson({METRICS, COMMON_TS, COMMON_LABELS}), true);
        CheckCommonPartsCollector(BuildJson({METRICS, COMMON_LABELS, COMMON_TS}), true);

        CheckCommonPartsCollector(BuildJson({COMMON_LABELS, METRICS, COMMON_TS}), true);
        CheckCommonPartsCollector(BuildJson({COMMON_TS, METRICS, COMMON_LABELS}), true);
    }

    Y_UNIT_TEST(PartialCommonParts) {
        CheckCommonPartsCollector(BuildJson({COMMON_TS, METRICS}), false, false, true);
        CheckCommonPartsCollector(BuildJson({COMMON_LABELS, METRICS}), false, true, false);

        CheckCommonPartsCollector(BuildJson({METRICS, COMMON_LABELS}), false, true, false);
        CheckCommonPartsCollector(BuildJson({METRICS, COMMON_TS}), false, false, true);

        CheckCommonPartsCollector(BuildJson({METRICS}), false, false, false);
    }

    Y_UNIT_TEST(CheckCommonPartsAndMetrics) {
        auto data = BuildJson({COMMON_LABELS, COMMON_TS, METRICS});
        TCollectingConsumer collector;

        DecodeJson(data, &collector);

        TCommonParts commonParts;
        commonParts.CommonTime = collector.CommonTime;
        commonParts.CommonLabels = collector.CommonLabels;

        ValidateCommonParts(std::move(commonParts), true, true);
        ValidateMetrics(collector.Metrics);
    }

    Y_UNIT_TEST(DecodeJsonCanBeBound) {
        using TDecoder = std::function<void(TStringBuf, IMetricConsumer*)>;
        const TDecoder decodeJson = std::bind(
            DecodeJson,
            std::placeholders::_1,
            std::placeholders::_2,
            "name");

        TCollectingConsumer collector;
        decodeJson(R"({"metrics":[]})", &collector);
    }

    Y_UNIT_TEST(InvalidMetricWithoutCommonPartsDoesNotEmitEarlierMetrics) {
        TCollectingConsumer collector;
        UNIT_ASSERT_EXCEPTION(
            DecodeJson(R"({"metrics":[{"value":1},{"value":"absent"}]})", &collector),
            TJsonDecodeError);
        UNIT_ASSERT(collector.Metrics.empty());
    }

    Y_UNIT_TEST(ReportsInputOffsetForErrorAfterMetrics) {
        constexpr TStringBuf document = R"({"metrics":[{"name":"first","value":1},{"name":"second","value":2}],"ts":-1})";
        for (const auto strategy : {ECommonDataParsingStrategy::CutMetricsArrayUnchecked,
                                    ECommonDataParsingStrategy::CutMetricsArrayValidated}) {
            TCollectingConsumer collector;
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                DecodeJsonWithStrategy(document, &collector, "name", strategy),
                TJsonDecodeError,
                TStringBuilder() << "error at: " << document.find("-1") << ',');
        }
    }

    Y_UNIT_TEST(CommonDataParsingStrategies) {
        constexpr std::array strategies = {
            ECommonDataParsingStrategy::AsIs,
            ECommonDataParsingStrategy::CutMetricsArrayUnchecked,
            ECommonDataParsingStrategy::CutMetricsArrayValidated,
        };
        constexpr std::array documents = {
            TStringBuf(R"({"commonLabels":{"key1":"value1","key2":"value2"},"ts":1,"metrics":[]})"),
            TStringBuf(R"({"sensors":[],"commonLabels":{"key1":"value1","key2":"value2"},"ts":1})"),
        };

        for (const auto strategy : strategies) {
            for (const auto document : documents) {
                ValidateCommonParts(ParseCommonParts(document, strategy), true, true);
            }

            const auto commonParts = ParseCommonParts(R"({"metrics":[]})", strategy);
            UNIT_ASSERT(commonParts.CommonLabels.Empty());
            UNIT_ASSERT_VALUES_EQUAL(commonParts.CommonTime, TInstant::Zero());
        }
    }

    Y_UNIT_TEST(SkipsMetricsWhileReadingCommonParts) {
        constexpr auto document = TStringBuf(R"({
            "metrics":
                [invalid],
            "commonLabels": {"key1": "value1", "key2": "value2"},
            "ts": 1
        })");

        UNIT_ASSERT_EXCEPTION(
            ParseCommonParts(document, ECommonDataParsingStrategy::AsIs),
            TJsonDecodeError);
        ValidateCommonParts(
            ParseCommonParts(document, ECommonDataParsingStrategy::CutMetricsArrayUnchecked),
            true,
            true);
        ValidateCommonParts(
            ParseCommonParts(document, ECommonDataParsingStrategy::CutMetricsArrayValidated),
            true,
            true);
    }

    Y_UNIT_TEST(IgnoresBracketsInCommonLabels) {
        constexpr auto openingBracket = TStringBuf(R"({
            "commonLabels": {"key1": "[ value1", "key2": "value2"},
            "metrics": [invalid],
            "ts": 1
        })");
        constexpr auto closingBracket = TStringBuf(R"({
            "metrics": [invalid],
            "commonLabels": {"key1": "] value1", "key2": "value2"},
            "ts": 1
        })");
        constexpr auto escapedQuote = TStringBuf(R"({
            "metrics": [invalid],
            "commonLabels": {"key1": "] escaped \" quote", "key2": "value2"},
            "ts": 1
        })");
        constexpr std::array<std::pair<TStringBuf, TStringBuf>, 3> documents = {{
            {openingBracket, "[ value1"},
            {closingBracket, "] value1"},
            {escapedQuote, "] escaped \" quote"},
        }};

        for (const auto& [document, expectedKey1] : documents) {
            ValidateCommonParts(
                ParseCommonParts(document, ECommonDataParsingStrategy::CutMetricsArrayUnchecked),
                true,
                true,
                expectedKey1);
            ValidateCommonParts(
                ParseCommonParts(document, ECommonDataParsingStrategy::CutMetricsArrayValidated),
                true,
                true,
                expectedKey1);
        }
    }

    Y_UNIT_TEST(ValidatedStrategyFallsBackForMultipleMetricsArrays) {
        constexpr auto document = TStringBuf(R"({
            "metrics": [invalid],
            "sensors": [],
            "commonLabels": {"key1": "value1", "key2": "value2"},
            "ts": 1
        })");

        ValidateCommonParts(
            ParseCommonParts(document, ECommonDataParsingStrategy::CutMetricsArrayUnchecked),
            true,
            true);
        UNIT_ASSERT_EXCEPTION(
            ParseCommonParts(document, ECommonDataParsingStrategy::CutMetricsArrayValidated),
            TJsonDecodeError);

        constexpr TStringBuf escapedSecondKey = R"({
            "metrics": [],
            "commonLabels": {"key1": "value1", "key2": "value2"},
            "ts": 1,
            "sen\u0073ors": []
        })";
        ValidateCommonParts(
            ParseCommonParts(escapedSecondKey, ECommonDataParsingStrategy::CutMetricsArrayValidated),
            true,
            true);

        constexpr auto anotherArrayFirst = TStringBuf(R"({
            "values": [],
            "metrics": [invalid],
            "commonLabels": {"key1": "value1", "key2": "value2"},
            "ts": 1
        })");
        UNIT_ASSERT_EXCEPTION(
            ParseCommonParts(anotherArrayFirst, ECommonDataParsingStrategy::CutMetricsArrayValidated),
            TJsonDecodeError);
    }

    Y_UNIT_TEST(CanParseHistogramsWithInf) {
        const char* metricsData = R"({
"metrics":
    [
        {
            "hist": {
                "bounds": [
                    10
                ],
                "buckets": [
                    11
                ],
                "inf": 12
            },
            "name":"s1",
            "type": "HIST_RATE"
        },
        {
            "hist": {
                "bounds": [
                    20
                ],
                "buckets": [
                    21
                ]
            },
            "name":"s2",
            "type":"HIST_RATE"
        }
    ]
})";
        TCollectingConsumer consumer(false);
        DecodeJson(metricsData, &consumer);

        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics.size(), 2);
        {
            const auto& m = consumer.Metrics[0];
            UNIT_ASSERT_VALUES_EQUAL(m.Kind, EMetricType::HIST_RATE);
            UNIT_ASSERT_VALUES_EQUAL(m.Values->Size(), 1);
            const auto* histogram = (*m.Values)[0].GetValue().AsHistogram();
            UNIT_ASSERT_VALUES_EQUAL(histogram->Count(), 2);
            UNIT_ASSERT_VALUES_EQUAL(histogram->UpperBound(1), Max<TBucketBound>());
            UNIT_ASSERT_VALUES_EQUAL(histogram->Value(0), 11);
            UNIT_ASSERT_VALUES_EQUAL(histogram->Value(1), 12);
        }
        {
            const auto& m = consumer.Metrics[1];
            UNIT_ASSERT_VALUES_EQUAL(m.Kind, EMetricType::HIST_RATE);
            UNIT_ASSERT_VALUES_EQUAL(m.Values->Size(), 1);
            const auto* histogram = (*m.Values)[0].GetValue().AsHistogram();
            UNIT_ASSERT_VALUES_EQUAL(histogram->Count(), 1);
            UNIT_ASSERT_VALUES_EQUAL(histogram->UpperBound(0), 20);
            UNIT_ASSERT_VALUES_EQUAL(histogram->Value(0), 21);
        }
    }
} // Y_UNIT_TEST_SUITE(TJsonDecoderTest)
