#include "encode.h"
#include "page.h"

#include <library/cpp/http/simple/http_client.h>
#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/monlib/encode/json/json.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/monlib/encode/protobuf/protobuf.h>

#include <library/cpp/monlib/encode/protobuf/protos/samples.pb.h>
#include <library/cpp/monlib/service/monservice.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/generic/buffer.h>
#include <util/generic/yexception.h>
#include <util/stream/buffer.h>

namespace NMonitoring {
    // A public filter may inherit ICountableConsumer's default visibility.
    struct TForwardingFilter : ICountableConsumer {
        explicit TForwardingFilter(THolder<ICountableConsumer> next) : Next(std::move(next)) {}

        void OnGroupBegin(const TString& name, const TString& value, const TDynamicCounters* group) override {
            Next->OnGroupBegin(name, value, group);
        }
        void OnGroupEnd(const TString& name, const TString& value, const TDynamicCounters* group) override {
            Next->OnGroupEnd(name, value, group);
        }
        void OnCounter(const TString& name, const TString& value, const TCounterForPtr* counter) override {
            Next->OnCounter(name, value, counter);
        }
        void OnHistogram(const TString& name, const TString& value, IHistogramSnapshotPtr snapshot, bool derivative) override {
            Next->OnHistogram(name, value, std::move(snapshot), derivative);
        }
        void OnHistogramSnapshot(const TString& name, const TString& value,
                IHistogramSnapshotPtr snapshot, bool derivative, bool memOnly) override {
            Next->OnHistogramSnapshot(name, value, std::move(snapshot), derivative, memOnly);
        }
        THolder<ICountableConsumer> Next;
    };

    struct TTestData: public TDynamicCounters {
        TTestData() {
            auto hostGroup = GetSubgroup("counters", "resources");
            {
                auto cpuCounter = hostGroup->GetNamedCounter("resource", "cpu");
                *cpuCounter = 30;

                auto memGroup = hostGroup->GetSubgroup("resource", "mem");
                auto usedCounter = memGroup->GetCounter("used");
                auto freeCounter = memGroup->GetCounter("free");
                *usedCounter = 100;
                *freeCounter = 28;

                auto netGroup = hostGroup->GetSubgroup("resource", "net");
                auto rxCounter = netGroup->GetCounter("rx", true);
                auto txCounter = netGroup->GetCounter("tx", true);
                *rxCounter = 8;
                *txCounter = 9;
            }

            auto usersCounter = GetNamedCounter("users", "count");
            *usersCounter = 7;

            auto responseTimeMillis = GetHistogram("responseTimeMillis", ExplicitHistogram({1, 5, 10, 15, 20, 100, 200}));
            for (i64 i = 0; i < 400; i++) {
                responseTimeMillis->Collect(i);
            }
        }
    };

    void AssertLabelsEqual(const NProto::TLabel& l, TStringBuf name, TStringBuf value) {
        UNIT_ASSERT_STRINGS_EQUAL(l.GetName(), name);
        UNIT_ASSERT_STRINGS_EQUAL(l.GetValue(), value);
    }

    void AssertResult(const NProto::TSingleSamplesList& samples) {
        UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 7);

        {
            auto s = samples.GetSamples(0);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 2);
            AssertLabelsEqual(s.GetLabels(0), "counters", "resources");
            AssertLabelsEqual(s.GetLabels(1), "resource", "cpu");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_DOUBLES_EQUAL(s.GetFloat64(), 30.0, Min<double>());
        }
        {
            auto s = samples.GetSamples(1);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 3);
            AssertLabelsEqual(s.GetLabels(0), "counters", "resources");
            AssertLabelsEqual(s.GetLabels(1), "resource", "mem");
            AssertLabelsEqual(s.GetLabels(2), "sensor", "free");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_DOUBLES_EQUAL(s.GetFloat64(), 28.0, Min<double>());
        }
        {
            auto s = samples.GetSamples(2);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 3);
            AssertLabelsEqual(s.GetLabels(0), "counters", "resources");
            AssertLabelsEqual(s.GetLabels(1), "resource", "mem");
            AssertLabelsEqual(s.GetLabels(2), "sensor", "used");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_DOUBLES_EQUAL(s.GetFloat64(), 100.0, Min<double>());
        }
        {
            auto s = samples.GetSamples(3);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 3);
            AssertLabelsEqual(s.GetLabels(0), "counters", "resources");
            AssertLabelsEqual(s.GetLabels(1), "resource", "net");
            AssertLabelsEqual(s.GetLabels(2), "sensor", "rx");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::RATE);
            UNIT_ASSERT_VALUES_EQUAL(s.GetUint64(), 8);
        }
        {
            auto s = samples.GetSamples(4);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 3);
            AssertLabelsEqual(s.GetLabels(0), "counters", "resources");
            AssertLabelsEqual(s.GetLabels(1), "resource", "net");
            AssertLabelsEqual(s.GetLabels(2), "sensor", "tx");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::RATE);
            UNIT_ASSERT_VALUES_EQUAL(s.GetUint64(), 9);
        }
        {
            auto s = samples.GetSamples(5);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelsEqual(s.GetLabels(0), "sensor", "responseTimeMillis");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::HIST_RATE);

            const NProto::THistogram& h = s.GetHistogram();

            UNIT_ASSERT_EQUAL(h.BoundsSize(), 8);
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(0), 1, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(1), 5, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(2), 10, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(3), 15, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(4), 20, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(5), 100, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(6), 200, Min<double>());
            UNIT_ASSERT_DOUBLES_EQUAL(h.GetBounds(7), Max<double>(), Min<double>());

            UNIT_ASSERT_EQUAL(h.ValuesSize(), 8);
            UNIT_ASSERT_EQUAL(h.GetValues(0), 2);
            UNIT_ASSERT_EQUAL(h.GetValues(1), 4);
            UNIT_ASSERT_EQUAL(h.GetValues(2), 5);
            UNIT_ASSERT_EQUAL(h.GetValues(3), 5);
            UNIT_ASSERT_EQUAL(h.GetValues(4), 5);
            UNIT_ASSERT_EQUAL(h.GetValues(5), 80);
            UNIT_ASSERT_EQUAL(h.GetValues(6), 100);
            UNIT_ASSERT_EQUAL(h.GetValues(7), 199);
        }
        {
            auto s = samples.GetSamples(6);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelsEqual(s.GetLabels(0), "users", "count");
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_DOUBLES_EQUAL(s.GetFloat64(), 7, Min<double>());
        }
    }

    Y_UNIT_TEST_SUITE(TDynamicCountersEncodeTest) {
        TTestData Data;

        Y_UNIT_TEST(Json) {
            TString result;
            {
                TStringOutput out(result);
                auto encoder = CreateEncoder(&out, EFormat::JSON);
                Data.Accept(TString(), TString(), *encoder);
            }

            NProto::TSingleSamplesList samples;
            {
                auto e = EncoderProtobuf(&samples);
                DecodeJson(result, e.Get());
            }

            AssertResult(samples);
        }

        Y_UNIT_TEST(Spack) {
            TBuffer result;
            {
                TBufferOutput out(result);
                auto encoder = CreateEncoder(&out, EFormat::SPACK);
                Data.Accept(TString(), TString(), *encoder);
            }

            NProto::TSingleSamplesList samples;
            {
                auto e = EncoderProtobuf(&samples);
                TBufferInput in(result);
                DecodeSpackV1(&in, e.Get());
            }

            AssertResult(samples);
        }

        Y_UNIT_TEST(PageEncoderCompatibility) {
            struct TPage : TDynamicCountersPage {
                using TDynamicCountersPage::TDynamicCountersPage;

                THolder<ICountableConsumer> CreateEncoder(IOutputStream* out, EFormat format,
                        TStringBuf nameLabel, TCountableBase::EVisibility visibility) const override {
                    *out << "page:";
                    return TDynamicCountersPage::CreateEncoder(out, format, nameLabel, visibility);
                }
            };

            auto counters = MakeIntrusive<TDynamicCounters>();
            auto group = counters->GetSubgroup("counters", "tablets");
            *group->GetCounter("requests") = 3;
            *group->GetCounter("private", false, TCountableBase::EVisibility::Private) = 7;
            TAtomic filtered = 0;
            auto filter = [&](const TString& set, THolder<ICountableConsumer>&& next) {
                if (set == "selected") {
                    AtomicIncrement(filtered);
                }
                return std::move(next);
            };
            TPortManager ports;
            const ui16 port = ports.GetPort();
            TMonService2 server(port, 1, "test");
            server.Register(new TPage("counters", "Counters", counters, nullptr, filter));
            server.StartOrThrow();
            TKeepAliveHttpClient client("localhost", port);

            auto checkLegacy = [&](TStringBuf uri, EFormat format) {
                TStringStream expected;
                expected << "page:";
                auto direct = CreateEncoder(&expected, format);
                group->Accept({}, {}, *direct);

                TStringStream actual;
                THttpHeaders headers;
                UNIT_ASSERT_VALUES_EQUAL_C(client.DoGet(uri, &actual, {}, &headers), HTTP_OK, uri);
                const auto* header = headers.FindHeader("Content-Type");
                UNIT_ASSERT_C(header, uri);
                UNIT_ASSERT_VALUES_EQUAL_C(header->Value(), ContentTypeByFormat(format), uri);
                UNIT_ASSERT_STRINGS_EQUAL_C(actual.Str(), expected.Str(), uri);
            };
            checkLegacy("/counters/counters=tablets/json", EFormat::JSON);
            checkLegacy("/counters?labels=counters=tablets&@format=json", EFormat::JSON);
            checkLegacy("/counters/counters=tablets/prometheus", EFormat::PROMETHEUS);
            checkLegacy("/counters?labels=counters=tablets&@format=prometheus", EFormat::PROMETHEUS);
            checkLegacy("/counters/counters=tablets/spack?@format=json&spackVersion=unknown", EFormat::SPACK);

            auto checkSpack14 = [&](TStringBuf uri, const TVector<TString>& expectedSensors) {
                TStringStream body;
                UNIT_ASSERT_VALUES_EQUAL_C(client.DoGet(uri, &body), HTTP_OK, uri);
                TCollectingConsumer consumer;
                consumer.CommonStartTimeSeconds = Max<ui32>();
                TStringInput in(body.Str());
                DecodeSpackV1(&in, &consumer);
                UNIT_ASSERT_VALUES_EQUAL(consumer.CommonStartTimeSeconds, 0u);
                TVector<TString> sensors;
                for (const auto& metric : consumer.Metrics) {
                    const auto label = metric.Labels.Find("sensor");
                    UNIT_ASSERT(label);
                    sensors.emplace_back(label->Value());
                }
                UNIT_ASSERT_VALUES_EQUAL(sensors, expectedSensors);
            };
            checkSpack14("/counters/counters=tablets?@format=spack&spackVersion=1.4&@set=selected", {"requests"});
            checkSpack14("/counters/counters=tablets?@format=spack&spackVersion=1.4&@set=selected&@private=1", {"private", "requests"});
            UNIT_ASSERT_VALUES_EQUAL(AtomicGet(filtered), 2);
        }

        Y_UNIT_TEST(SpackHttpFormats) {
            auto counters = MakeIntrusive<TDynamicCounters>();
            counters->GetCounter("outside");
            auto group = counters->GetSubgroup("counters", "tablets")->GetSubgroup("type", "DataShard");
            constexpr auto visibility = TCountableBase::EVisibility::Public;
            *group->GetCounter("gauge") = -7;
            group->GetLazyRate("lazy", visibility, true)->Add(7, 42);
            group->GetLazyRate("idle");
            // Restore a cumulative value directly, without observing its generation start.
            constexpr ui64 restored = (1ULL << 53) + 1;
            *group->GetCounter("restored", true, visibility, true) = restored;
            group->GetHistogram("hist", ExplicitHistogram({10}), false)->Collect(5.0, 2);
            group->GetHistogram("histRate", ExplicitHistogram({10}), true, visibility, true)->Collect(15.0, 3);
            group->GetLazyHistogramRate("lazyHist", ExplicitHistogram({10}), visibility, true)->Collect(15.0, 4, 43);
            group->GetLazyHistogramRate("idleHist", ExplicitHistogram({10}));

            TPortManager ports;
            const ui16 port = ports.GetPort();
            TMonService2 server(port, 1, "test");
            server.Register(new TDynamicCountersPage("counters", "Counters", counters));
            server.StartOrThrow();
            TKeepAliveHttpClient client("localhost", port);

            auto check = [&](TStringBuf uri, ui16 version, TStringBuf nameLabel = "sensor") {
                TStringStream body;
                THttpHeaders headers;
                UNIT_ASSERT_VALUES_EQUAL_C(client.DoGet(uri, &body, {}, &headers), HTTP_OK, uri);
                const auto* contentType = headers.FindHeader("Content-Type");
                UNIT_ASSERT_C(contentType, uri);
                UNIT_ASSERT_VALUES_EQUAL(contentType->Value(), NFormatContenType::SPACK);

                TSpackHeader header;
                TStringInput(body.Str()).LoadOrFail(&header, sizeof(header));
                UNIT_ASSERT_VALUES_EQUAL_C(header.Version, version, uri);
                UNIT_ASSERT_EQUAL(DecodeTimePrecision(header.TimePrecision), ETimePrecision::SECONDS);
                UNIT_ASSERT_EQUAL(DecodeCompression(header.Compression), ECompression::ZSTD);

                TCollectingConsumer consumer;
                // SPACK 1.4 carries an explicitly unknown common start. Earlier versions omit it.
                consumer.CommonStartTimeSeconds = Max<ui32>();
                TStringInput in(body.Str());
                DecodeSpackV1(&in, &consumer, nameLabel);
                UNIT_ASSERT_VALUES_EQUAL(consumer.CommonStartTimeSeconds, version == SV1_04 ? 0u : Max<ui32>());
                UNIT_ASSERT_EQUAL(consumer.CommonTime, TInstant::Zero());
                UNIT_ASSERT(consumer.CommonLabels.Empty());
                UNIT_ASSERT_VALUES_EQUAL_C(consumer.Metrics.size(), 6, uri);

                auto point = [&](size_t index, TStringBuf sensor, EMetricType type, bool memOnly, ui32 start = 0) {
                    const auto& metric = consumer.Metrics.at(index);
                    const TLabels labels{{"type", "DataShard"}, {"sensor", sensor}};
                    const ILabels& actualLabels = metric.Labels;
                    UNIT_ASSERT_EQUAL_C(actualLabels, labels, uri);
                    UNIT_ASSERT_EQUAL_C(metric.Kind, type, sensor);
                    UNIT_ASSERT_VALUES_EQUAL_C(metric.Opts.MemOnly, memOnly, sensor);
                    UNIT_ASSERT_VALUES_EQUAL_C(metric.StartTimeSeconds, start, sensor);
                    UNIT_ASSERT_VALUES_EQUAL_C(metric.Values->Size(), 1, sensor);
                    UNIT_ASSERT_EQUAL_C((*metric.Values)[0].GetTime(), TInstant::Zero(), sensor);
                    return (*metric.Values)[0].GetValue();
                };

                UNIT_ASSERT_VALUES_EQUAL(point(0, "gauge", EMetricType::GAUGE, false).AsDouble(), -7);
                UNIT_ASSERT_VALUES_EQUAL(point(5, "restored", EMetricType::RATE, true).AsUint64(), restored);
                UNIT_ASSERT_VALUES_EQUAL(point(3, "lazy", EMetricType::RATE, true, version == SV1_04 ? 42u : 0u).AsUint64(), 7);
                auto checkBuckets = [](const IHistogramSnapshot* histogram, ui64 first, ui64 overflow) {
                    UNIT_ASSERT_VALUES_EQUAL(histogram->Count(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(histogram->UpperBound(0), 10);
                    UNIT_ASSERT_VALUES_EQUAL(histogram->UpperBound(1), Max<double>());
                    UNIT_ASSERT_VALUES_EQUAL(histogram->Value(0), first);
                    UNIT_ASSERT_VALUES_EQUAL(histogram->Value(1), overflow);
                };
                checkBuckets(point(1, "hist", EMetricType::HIST, false).AsHistogram(), 2, 0);
                checkBuckets(point(2, "histRate", EMetricType::HIST_RATE, true).AsHistogram(), 0, 3);
                checkBuckets(point(4, "lazyHist", EMetricType::HIST_RATE, true, version == SV1_04 ? 43u : 0u).AsHistogram(), 0, 4);
            };

            check("/counters/counters=tablets/spack", SV1_01);
            check("/counters/counters=tablets/spack?spackVersion=1.2", SV1_02);
            check("/counters/counters=tablets/spack?spackVersion=1.2&@name_label=type", SV1_02, "type");
            check("/counters/counters=tablets/spack?spackVersion=v1_3", SV1_03);
            check("/counters/counters=tablets/spack?spackVersion=SPACK_1.4&spackVersion=1.2", SV1_04);
            check("/counters/counters=tablets/spack?spackVersion=&spackVersion=1.4", SV1_01);
            check("/counters/counters=tablets/spack?spackVersion=1.0", SV1_01);
            check("/counters/counters=tablets/spack?spackVersion=1.9", SV1_01);
            check("/counters?labels=counters=tablets&@format=spack", SV1_01);
            check("/counters?labels=counters=tablets&@format=spack&spackVersion=1.4", SV1_04);
            check("/counters/?labels=counters=tablets&@format=spack&spackVersion=1.4", SV1_04);
            check("/counters/spack?spackVersion=1.4&labels=counters=tablets", SV1_04);
            check("/counters/counters=tablets/spack?spackVersion=1.4&labels=counters=missing", SV1_04);
        }

        Y_UNIT_TEST(PublicSubgroupExport) {
            auto root = MakeIntrusive<TDynamicCounters>();
            auto selected = root->GetSubgroup("service", "selected");
            selected->GetSubgroup("part", "one")->GetCounter("original");
            root->RegisterSubgroup("service", "other", selected);
            root->RegisterSubgroup("other", "selected", selected);
            auto replacement = MakeIntrusive<TDynamicCounters>();
            replacement->GetCounter("exported");

            auto filter = [](const TString&, THolder<ICountableConsumer>&& next) {
                return MakeHolder<TForwardingFilter>(std::move(next));
            };
            auto page = MakeIntrusive<TDynamicCountersPage>("counters", "Counters", root, nullptr, filter);
            page->PublicExport = {"service", "selected", [selected, replacement](TDynamicCounters& group, ICountableConsumer& out) {
                UNIT_ASSERT_EQUAL(&group, selected.Get());
                replacement->Accept({}, {}, out);
            }};
            TPortManager ports;
            const ui16 port = ports.GetPort();
            TMonService2 server(port, 1, "test");
            server.Register(page.Get());
            server.StartOrThrow();
            TKeepAliveHttpClient client("localhost", port);
            auto check = [&](TStringBuf uri, TStringBuf present, TStringBuf absent) {
                TStringStream body;
                UNIT_ASSERT_VALUES_EQUAL_C(client.DoGet(uri, &body), HTTP_OK, uri);
                UNIT_ASSERT_C(body.Str().Contains(present) && !body.Str().Contains(absent), uri);
            };
            check("/counters/service=selected/json", "exported", "original");
            check("/counters?labels=service=selected&@format=json", "exported", "original");
            check("/counters/service=other/json", "original", "exported");
            check("/counters/other=selected/json", "original", "exported");
            check("/counters/service=selected/part=one/json", "original", "exported");
            check("/counters/service=selected/private/json", "original", "exported");
            check("/counters/json", "original", "exported");
        }

        Y_UNIT_TEST(LazyHistogramThroughSnapshotFilter) {
            TDynamicCounters root;
            auto rate = root.GetLazyHistogramRate("latency", ExplicitHistogram({10}),
                TCountableBase::EVisibility::Public, true);
            rate->Collect(5.0, 7, 42);
            NProto::TMultiSamplesList samples;
            TForwardingFilter filter(AsCountableConsumer(EncoderProtobuf(&samples)));
            root.Accept({}, {}, filter);
            UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 1);
            const auto& sample = samples.GetSamples(0);
            UNIT_ASSERT(sample.GetIsMemOnly());
            UNIT_ASSERT_EQUAL(sample.GetMetricType(), NProto::HIST_RATE);
            UNIT_ASSERT_VALUES_EQUAL(sample.GetPoints(0).GetHistogram().GetValues(0), 7);
        }

        Y_UNIT_TEST(CapturedHistogramMemOnly) {
            TDynamicCounters root;
            auto hist = root.GetHistogram("hist", ExplicitHistogram({10}), true,
                TCountableBase::EVisibility::Public, true);
            hist->Collect(5.0, 7);
            auto snapshot = hist->Snapshot();
            hist->Reset();
            NProto::TMultiSamplesList samples;
            auto out = MakeHolder<TForwardingFilter>(AsCountableConsumer(EncoderProtobuf(&samples)));
            out->OnGroupBegin({}, {}, &root);
            out->OnHistogramSnapshot("sensor", "hist", snapshot, hist->ForDerivative(), hist->IsMemOnly());
            out->OnGroupEnd({}, {}, &root);
            UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 1);
            const auto& sample = samples.GetSamples(0);
            UNIT_ASSERT(sample.GetIsMemOnly());
            UNIT_ASSERT_EQUAL(sample.GetMetricType(), NProto::HIST_RATE);
            UNIT_ASSERT_VALUES_EQUAL(sample.GetPoints(0).GetHistogram().GetValues(0), 7);
        }

        Y_UNIT_TEST(MemOnly) {
            using EVisibility = TCountableBase::EVisibility;
            TDynamicCounterPtr data(new TDynamicCounters());
            data->GetCounter("counter", false, EVisibility::Public, true);
            data->GetHistogram("histogram", ExplicitHistogram({1}), true, EVisibility::Public, true);
            data->GetCounter("plain");
            auto expiring = data->GetExpiringCounter("expiring", false, EVisibility::Public, true);
            auto expiringHist = data->GetExpiringHistogram("expiringHist", ExplicitHistogram({1}), true, EVisibility::Public, true);

            NProto::TMultiSamplesList samples;
            data->Accept(TString(), TString(), *AsCountableConsumer(EncoderProtobuf(&samples)));

            UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 5);
            for (const auto& s : samples.GetSamples()) {
                const TString& name = s.GetLabels(0).GetValue();
                UNIT_ASSERT_VALUES_EQUAL_C(s.GetIsMemOnly(), name != "plain", name);
            }
        }

        Y_UNIT_TEST(PrivateSubgroupIsNotSerialized) {
            TBuffer result;
            auto subGroup = MakeIntrusive<TDynamicCounters>(TCountableBase::EVisibility::Private);
            subGroup->GetCounter("hello");
            Data.RegisterSubgroup("foo", "bar", subGroup);

            {
                TBufferOutput out(result);
                auto encoder = CreateEncoder(&out, EFormat::SPACK);
                Data.Accept(TString(), TString(), *encoder);
            }

            NProto::TSingleSamplesList samples;
            {
                auto e = EncoderProtobuf(&samples);
                TBufferInput in(result);
                DecodeSpackV1(&in, e.Get());
            }

            AssertResult(samples);
        }

        Y_UNIT_TEST(PrivateCounterIsNotSerialized) {
            TBuffer result;
            Data.GetCounter("foo", false, TCountableBase::EVisibility::Private);

            {
                TBufferOutput out(result);
                auto encoder = CreateEncoder(&out, EFormat::SPACK);
                Data.Accept(TString(), TString(), *encoder);
            }

            NProto::TSingleSamplesList samples;
            {
                auto e = EncoderProtobuf(&samples);
                TBufferInput in(result);
                DecodeSpackV1(&in, e.Get());
            }

            AssertResult(samples);
        }

        Y_UNIT_TEST(ToJson) {
            TString result = ToJson(Data);

            NProto::TSingleSamplesList samples;
            {
                auto e = EncoderProtobuf(&samples);
                DecodeJson(result, e.Get());
            }

            AssertResult(samples);
        }

        Y_UNIT_TEST(InvalidUtf8) {
            TDynamicCounterPtr rootGroup1(new TDynamicCounters());
            rootGroup1->GetNamedCounter("invalid\x80Utf8Name", "validUtf8");

            {
                TString result;
                TStringOutput out(result);
                auto encoder = CreateEncoder(&out, EFormat::JSON);
                UNIT_ASSERT_EXCEPTION_CONTAINS(
                    rootGroup1->Accept(TString(), TString(), *encoder),
                    yexception,
                    "label name is not valid UTF-8 string: 'invalid\\x80Utf8Name'"
                );
            }

            TDynamicCounterPtr rootGroup2(new TDynamicCounters());
            rootGroup2->GetNamedCounter("validUtf8Name", "invalid\x80Utf8");

            {
                TString result;
                TStringOutput out(result);
                auto encoder = CreateEncoder(&out, EFormat::JSON);
                UNIT_ASSERT_EXCEPTION_CONTAINS(
                    rootGroup2->Accept(TString(), TString(), *encoder),
                    yexception,
                    "label value is not valid UTF-8 string, name: 'validUtf8Name', value: 'invalid\\x80Utf8'"
                );
            }
        }
    }

}
