#include "spack_v1.h"

#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/monlib/encode/protobuf/protobuf.h>
#include <library/cpp/monlib/metrics/labels.h>
#include <library/cpp/monlib/metrics/histogram_snapshot.h>
#include <library/cpp/monlib/metrics/metric.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/buffer.h>
#include <util/stream/buffer.h>
#include <util/string/hex.h>

#include <utility>

using namespace NMonitoring;

#define UNIT_ASSERT_BINARY_EQUALS(a, b)                                   \
    do {                                                                  \
        auto size = Y_ARRAY_SIZE(b);                                      \
        if (Y_UNLIKELY(::memcmp(a, b, size) != 0)) {                      \
            auto as = HexEncode(a, size);                                 \
            auto bs = HexEncode(b, size);                                 \
            UNIT_FAIL_IMPL("equal assertion failed " #a " == " #b,        \
                           "\n  actual: " << as << "\nexpected: " << bs); \
        }                                                                 \
    } while (0)

void AssertLabelEqual(const NProto::TLabel& l, TStringBuf name, TStringBuf value) {
    UNIT_ASSERT_STRINGS_EQUAL(l.GetName(), name);
    UNIT_ASSERT_STRINGS_EQUAL(l.GetValue(), value);
}

void AssertPointEqual(const NProto::TPoint& p, TInstant time, double value) {
    UNIT_ASSERT_VALUES_EQUAL(p.GetTime(), time.MilliSeconds());
    UNIT_ASSERT_EQUAL(p.GetValueCase(), NProto::TPoint::kFloat64);
    UNIT_ASSERT_DOUBLES_EQUAL(p.GetFloat64(), value, std::numeric_limits<double>::epsilon());
}

void AssertPointEqual(const NProto::TPoint& p, TInstant time, ui64 value) {
    UNIT_ASSERT_VALUES_EQUAL(p.GetTime(), time.MilliSeconds());
    UNIT_ASSERT_EQUAL(p.GetValueCase(), NProto::TPoint::kUint64);
    UNIT_ASSERT_VALUES_EQUAL(p.GetUint64(), value);
}

void AssertPointEqual(const NProto::TPoint& p, TInstant time, i64 value) {
    UNIT_ASSERT_VALUES_EQUAL(p.GetTime(), time.MilliSeconds());
    UNIT_ASSERT_EQUAL(p.GetValueCase(), NProto::TPoint::kInt64);
    UNIT_ASSERT_VALUES_EQUAL(p.GetInt64(), value);
}

class TStartTimeCollectingConsumer final: public TCollectingConsumer {
public:
    void OnStartTimeSeconds(ui32 startTimeSeconds) override {
        StartTimeSeconds.push_back(startTimeSeconds);
        TCollectingConsumer::OnStartTimeSeconds(startTimeSeconds);
    }

    TVector<ui32> StartTimeSeconds;
};

Y_UNIT_TEST_SUITE(TSpackTest) {
    ui8 expectedHeader_v1_0[] = {
        0x53, 0x50,             // magic "SP"                     (fixed ui16)
    // minor, major
        0x00, 0x01,             // version                        (fixed ui16)
        0x18, 0x00,             // header size                    (fixed ui16)
        0x00,                   // time precision                 (fixed ui8)
        0x00,                   // compression algorithm          (fixed ui8)
        0x0d, 0x00, 0x00, 0x00, // label names size   (fixed ui32)
        0x40, 0x00, 0x00, 0x00, // labels values size (fixed ui32)
        0x08, 0x00, 0x00, 0x00, // metric count       (fixed ui32)
        0x08, 0x00, 0x00, 0x00, // points count       (fixed ui32)
    };

    ui8 expectedHeader[] = {
        0x53, 0x50,             // magic "SP"                     (fixed ui16)
    // minor, major
        0x01, 0x01,             // version                        (fixed ui16)
        0x18, 0x00,             // header size                    (fixed ui16)
        0x00,                   // time precision                 (fixed ui8)
        0x00,                   // compression algorithm          (fixed ui8)
        0x0d, 0x00, 0x00, 0x00, // label names size   (fixed ui32)
        0x40, 0x00, 0x00, 0x00, // labels values size (fixed ui32)
        0x08, 0x00, 0x00, 0x00, // metric count       (fixed ui32)
        0x08, 0x00, 0x00, 0x00, // points count       (fixed ui32)
    };

    ui8 expectedStringPools[] = {
        0x6e, 0x61, 0x6d, 0x65, 0x00,                   // "name\0"
        0x70, 0x72, 0x6f, 0x6a, 0x65, 0x63, 0x74, 0x00, // "project\0"
        0x73, 0x6f, 0x6c, 0x6f, 0x6d, 0x6f, 0x6e, 0x00, // "solomon\0"
        0x71, 0x31, 0x00,                               // "q1\0"
        0x71, 0x32, 0x00,                               // "q2\0"
        0x71, 0x33, 0x00,                               // "q3\0"
        0x61, 0x6e, 0x73, 0x77, 0x65, 0x72, 0x00,       // "answer\0"
        0x72, 0x65, 0x73, 0x70, 0x6f, 0x6e, 0x73, 0x65, // "responseTimeMillis\0"
        0x54, 0x69, 0x6d, 0x65, 0x4d, 0x69, 0x6c, 0x6c,
        0x69, 0x73, 0x00,
        0x62, 0x79, 0x74, 0x65, 0x73, 0x00,             // "bytes\0"
        0x74, 0x65, 0x6D, 0x70, 0x65, 0x72, 0x61, 0x74, // "temperature\0"
        0x75, 0x72, 0x65, 0x00,
        0x6d, 0x73, 0x00,                               // "ms\0"
    };

    ui8 expectedCommonTime[] = {
        0x00, 0x2f, 0x68, 0x59, // common time in seconds (fixed ui32)
    };

    ui8 expectedCommonLabels[] = {
        0x01, // common labels count                     (varint)
        0x01, // label name index                        (varint)
        0x00, // label value index                       (varint)
    };

    ui8 expectedMetric1[] = {
        0x0C, // types (RATE | NONE)                     (fixed ui8)
        0x01, // flags                                   (fixed ui8)
        0x01, // metric labels count                     (varint)
        0x00, // label name index                        (varint)
        0x01, // label value index                       (varint)
    };

    ui8 expectedMetric2[] = {
        0x09,                                           // types (COUNTER | ONE_WITHOUT_TS)        (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x02,                                           // label value index                       (varint)
        0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // value (fixed ui64)
    };

    ui8 expectedMetric3[] = {
        0x0a,                                           // types (COUNTER | ONE_WITH_TS)           (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x03,                                           // label value index                       (varint)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds       (fixed ui32)
        0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // value (fixed ui64)
    };

    ui8 expectedMetric4[] = {
        0x07,                                           // types (GAUGE | MANY_WITH_TS)            (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x04,                                           // label value index                       (varint)
        0x02,                                           // points count                            (varint)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds       (fixed ui32)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x45, 0x40, // value (double IEEE754)
        0x1a, 0x63, 0xfe, 0x59,                         // time in seconds       (fixed ui32)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x4d, 0x40  // value (double IEEE754)
    };

    ui8 expectedMetric5_v1_0[] = {
        0x16,                                           // types (HIST | ONE_WITH_TS)              (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x05,                                           // label value index                       (varint)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds                         (fixed ui32)
        0x06,                                           // histogram buckets count                 (varint)
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // histogram bucket bounds                 (array of fixed ui64)
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f,
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // histogram bucket values
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x53, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    };

    ui8 expectedMetric5[] = {
        0x16,                                           // types (HIST | ONE_WITH_TS)              (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x05,                                           // label value index                       (varint)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds                         (fixed ui32)
        0x06,                                           // histogram buckets count                 (varint)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f, // histogram bucket bounds                 (array of doubles)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x40,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x20, 0x40,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x30, 0x40,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xef, 0x7f,
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // histogram bucket values
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x53, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    };

    ui8 expectedMetric6[] = {
        0x12,                                           // types (IGAUGE | ONE_WITH_TS)            (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x06,                                           // label value index                       (varint)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds                         (fixed ui32)
        0x39, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // value                                   (fixed i64)
    };

    ui8 expectedMetric7[] = {
        0x1e,                                           // types (DSUMMARY | ONE_WITH_TS)          (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (varint)
        0x00,                                           // label name index                        (varint)
        0x07,                                           // label value index                       (varint)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds                         (fixed ui32)
        0x1e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // count                                   (fixed ui64)
        0x33, 0x33, 0x33, 0x33, 0x33, 0x33, 0x24, 0x40, // sum                                     (fixed double)
        0xcd, 0xcc, 0xcc, 0xcc, 0xcc, 0xcc, 0xdc, 0xbf, // min                                     (fixed double)
        0x64, 0x3b, 0xdf, 0x4f, 0x8d, 0x97, 0xde, 0x3f, // max                                     (fixed double)
        0x33, 0x33, 0x33, 0x33, 0x33, 0x33, 0xd3, 0x3f, // last                                    (fixed double)
    };

    ui8 expectedMetric8[] = {
        0x26,                                           // types (LOGHIST | ONE_WITH_TS)           (fixed ui8)
        0x00,                                           // flags                                   (fixed ui8)
        0x01,                                           // metric labels count                     (variant)
        0x00,                                           // label name index                        (variant)
        0x08,                                           // label value index                       (variant)
        0x0b, 0x63, 0xfe, 0x59,                         // time in seconds                         (fixed ui32)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF8, 0x3F, // base                                    (fixed double)
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // zerosCount                              (fixed ui64)
        0x00,                                           // startPower                              (variant)
        0x04,                                           // buckets count                           (variant)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xE0, 0x3F,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xD0, 0x3F, // bucket values
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xD0, 0x3F,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xE0, 0x3F,
    };

    const size_t expectedSize =
        Y_ARRAY_SIZE(expectedHeader) +
        Y_ARRAY_SIZE(expectedStringPools) +
        Y_ARRAY_SIZE(expectedCommonTime) +
        Y_ARRAY_SIZE(expectedCommonLabels) +
        Y_ARRAY_SIZE(expectedMetric1) +
        Y_ARRAY_SIZE(expectedMetric2) +
        Y_ARRAY_SIZE(expectedMetric3) +
        Y_ARRAY_SIZE(expectedMetric4) +
        Y_ARRAY_SIZE(expectedMetric5) +
        Y_ARRAY_SIZE(expectedMetric6) +
        Y_ARRAY_SIZE(expectedMetric7) +
        Y_ARRAY_SIZE(expectedMetric8);

    const TInstant now = TInstant::ParseIso8601Deprecated("2017-11-05T01:02:03Z");

    // {1: 1, 2: 1, 4: 2, 8: 4, 16: 8, inf: 83}
    IHistogramSnapshotPtr TestHistogram() {
        auto h = ExponentialHistogram(6, 2);
        for (i64 i = 1; i < 100; i++) {
            h->Collect(i);
        }
        return h->Snapshot();
    }

    TLogHistogramSnapshotPtr TestLogHistogram() {
        TVector buckets{0.5, 0.25, 0.25, 0.5};
        return MakeIntrusive<TLogHistogramSnapshot>(1.5, 1u, 0, std::move(buckets));
    }

    ISummaryDoubleSnapshotPtr TestSummaryDouble() {
        return MakeIntrusive<TSummaryDoubleSnapshot>(10.1, -0.45, 0.478, 0.3, 30u);
    }

    Y_UNIT_TEST(Encode) {
        TBuffer buffer;
        TBufferOutput out(buffer);
        auto e = EncoderSpackV1(
            &out, ETimePrecision::SECONDS, ECompression::IDENTITY);

        e->OnStreamBegin();
        { // common time
            e->OnCommonTime(TInstant::Seconds(1500000000));
        }
        { // common labels
            e->OnLabelsBegin();
            e->OnLabel("project", "solomon");
            e->OnLabelsEnd();
        }
        { // metric #1
            e->OnMetricBegin(EMetricType::RATE);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "q1");
                e->OnLabelsEnd();
                e->OnMemOnly(true);
            }
            e->OnMetricEnd();
        }
        { // metric #2
            e->OnMetricBegin(EMetricType::COUNTER);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "q2");
                e->OnLabelsEnd();
            }
            // Only the last value will be encoded
            e->OnUint64(TInstant::Zero(), 10);
            e->OnUint64(TInstant::Zero(), 13);
            e->OnUint64(TInstant::Zero(), 17);
            e->OnMetricEnd();
        }
        { // metric #3
            e->OnMetricBegin(EMetricType::COUNTER);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "q3");
                e->OnLabelsEnd();
            }
            e->OnUint64(now, 10);
            e->OnUint64(now, 13);
            e->OnUint64(now, 17);
            e->OnMetricEnd();
        }
        { // metric #4
            e->OnMetricBegin(EMetricType::GAUGE);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "answer");
                e->OnLabelsEnd();
            }
            e->OnDouble(now, 42);
            e->OnDouble(now + TDuration::Seconds(15), 59);
            e->OnMetricEnd();
        }
        { // metric #5
            e->OnMetricBegin(EMetricType::HIST);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "responseTimeMillis");
                e->OnLabelsEnd();
            }

            auto histogram = TestHistogram();
            e->OnHistogram(now, histogram);
            e->OnMetricEnd();
        }
        { // metric #6
            e->OnMetricBegin(EMetricType::IGAUGE);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "bytes");
                e->OnLabelsEnd();
            }
            e->OnInt64(now, 1337);
            e->OnMetricEnd();
        }
        { // metric 7
            e->OnMetricBegin(EMetricType::DSUMMARY);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "temperature");
                e->OnLabelsEnd();
            }
            e->OnSummaryDouble(now, TestSummaryDouble());
            e->OnMetricEnd();
        }
        { // metric 8
            e->OnMetricBegin(EMetricType::LOGHIST);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "ms");
                e->OnLabelsEnd();
            }
            e->OnLogHistogram(now, TestLogHistogram());
            e->OnMetricEnd();
        }
        e->OnStreamEnd();
        e->Close();

        // Cout << "encoded: " << HexEncode(buffer.Data(), buffer.Size()) << Endl;
        // Cout << "size: " << buffer.Size() << Endl;

        UNIT_ASSERT_VALUES_EQUAL(buffer.Size(), expectedSize);

        ui8* p = reinterpret_cast<ui8*>(buffer.Data());
        UNIT_ASSERT_BINARY_EQUALS(p, expectedHeader);
        p += Y_ARRAY_SIZE(expectedHeader);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedStringPools);
        p += Y_ARRAY_SIZE(expectedStringPools);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedCommonTime);
        p += Y_ARRAY_SIZE(expectedCommonTime);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedCommonLabels);
        p += Y_ARRAY_SIZE(expectedCommonLabels);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric1);
        p += Y_ARRAY_SIZE(expectedMetric1);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric2);
        p += Y_ARRAY_SIZE(expectedMetric2);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric3);
        p += Y_ARRAY_SIZE(expectedMetric3);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric4);
        p += Y_ARRAY_SIZE(expectedMetric4);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric5);
        p += Y_ARRAY_SIZE(expectedMetric5);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric6);
        p += Y_ARRAY_SIZE(expectedMetric6);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric7);
        p += Y_ARRAY_SIZE(expectedMetric7);

        UNIT_ASSERT_BINARY_EQUALS(p, expectedMetric8);
        p += Y_ARRAY_SIZE(expectedMetric8);
    }

    NProto::TMultiSamplesList GetMergingMetricSamples(EMetricsMergingMode mergingMode) {
        TBuffer buffer;
        TBufferOutput out(buffer);

        auto e = EncoderSpackV1(
            &out,
            ETimePrecision::SECONDS,
            ECompression::IDENTITY,
            mergingMode
        );

        e->OnStreamBegin();
        for (size_t i = 0; i != 3; ++i) {
            e->OnMetricBegin(EMetricType::COUNTER);
            {
                e->OnLabelsBegin();
                e->OnLabel("name", "my_counter");
                e->OnLabelsEnd();
            }
            e->OnUint64(TInstant::Zero() + TDuration::Seconds(i), i + 1);
            e->OnMetricEnd();
        }
        e->OnStreamEnd();
        e->Close();

        NProto::TMultiSamplesList samples;
        IMetricEncoderPtr eProto = EncoderProtobuf(&samples);
        TBufferInput in(buffer);
        DecodeSpackV1(&in, eProto.Get());

        return samples;
    }

    Y_UNIT_TEST(SpackEncoderMergesMetrics) {
        {
            NProto::TMultiSamplesList samples = GetMergingMetricSamples(EMetricsMergingMode::DEFAULT);

            UNIT_ASSERT_EQUAL(samples.SamplesSize(), 3);
            UNIT_ASSERT_EQUAL(samples.GetSamples(0).GetPoints(0).GetUint64(), 1);
            UNIT_ASSERT_EQUAL(samples.GetSamples(1).GetPoints(0).GetUint64(), 2);
            UNIT_ASSERT_EQUAL(samples.GetSamples(2).GetPoints(0).GetUint64(), 3);
        }

        {
            NProto::TMultiSamplesList samples = GetMergingMetricSamples(EMetricsMergingMode::MERGE_METRICS);

            UNIT_ASSERT_EQUAL(samples.SamplesSize(), 1);

            auto sample0 = samples.GetSamples(0);
            UNIT_ASSERT_EQUAL(sample0.GetPoints(0).GetUint64(), 1);
            UNIT_ASSERT_EQUAL(sample0.GetPoints(1).GetUint64(), 2);
            UNIT_ASSERT_EQUAL(sample0.GetPoints(2).GetUint64(), 3);
        }
    }

    void DecodeDataToSamples(NProto::TMultiSamplesList & samples, ui16 version) {
        IMetricEncoderPtr e = EncoderProtobuf(&samples);

        TBuffer data(expectedSize);
        if (SV1_00 == version) { // v1.0
            data.Append(reinterpret_cast<char*>(expectedHeader_v1_0), Y_ARRAY_SIZE(expectedHeader_v1_0));
        } else {
            data.Append(reinterpret_cast<char*>(expectedHeader), Y_ARRAY_SIZE(expectedHeader));
        }
        data.Append(reinterpret_cast<char*>(expectedStringPools), Y_ARRAY_SIZE(expectedStringPools));
        data.Append(reinterpret_cast<char*>(expectedCommonTime), Y_ARRAY_SIZE(expectedCommonTime));
        data.Append(reinterpret_cast<char*>(expectedCommonLabels), Y_ARRAY_SIZE(expectedCommonLabels));
        data.Append(reinterpret_cast<char*>(expectedMetric1), Y_ARRAY_SIZE(expectedMetric1));
        data.Append(reinterpret_cast<char*>(expectedMetric2), Y_ARRAY_SIZE(expectedMetric2));
        data.Append(reinterpret_cast<char*>(expectedMetric3), Y_ARRAY_SIZE(expectedMetric3));
        data.Append(reinterpret_cast<char*>(expectedMetric4), Y_ARRAY_SIZE(expectedMetric4));
        if (SV1_00 == version) { // v1.0
            data.Append(reinterpret_cast<char*>(expectedMetric5_v1_0), Y_ARRAY_SIZE(expectedMetric5_v1_0));
        } else {
            data.Append(reinterpret_cast<char*>(expectedMetric5), Y_ARRAY_SIZE(expectedMetric5));
        }
        data.Append(reinterpret_cast<char*>(expectedMetric6), Y_ARRAY_SIZE(expectedMetric6));
        data.Append(reinterpret_cast<char*>(expectedMetric7), Y_ARRAY_SIZE(expectedMetric7));
        data.Append(reinterpret_cast<char*>(expectedMetric8), Y_ARRAY_SIZE(expectedMetric8));
        TBufferInput in(data);
        DecodeSpackV1(&in, e.Get());
    }

    void DecodeDataToSamples(NProto::TMultiSamplesList & samples) {
        TSpackHeader header;
        header.Version = SV1_01;
        DecodeDataToSamples(samples, header.Version);
    }

    Y_UNIT_TEST(Decode) {
        NProto::TMultiSamplesList samples;
        DecodeDataToSamples(samples);

        UNIT_ASSERT_VALUES_EQUAL(
            TInstant::MilliSeconds(samples.GetCommonTime()),
            TInstant::Seconds(1500000000));

        UNIT_ASSERT_VALUES_EQUAL(samples.CommonLabelsSize(), 1);
        AssertLabelEqual(samples.GetCommonLabels(0), "project", "solomon");

        UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 8);
        {
            const NProto::TMultiSample& s = samples.GetSamples(0);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::RATE);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), true);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "q1");
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(1);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "q2");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), TInstant::Zero(), ui64(17));
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(2);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "q3");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), now, ui64(17));
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(3);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "answer");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 2);
            AssertPointEqual(s.GetPoints(0), now, double(42));
            AssertPointEqual(s.GetPoints(1), now + TDuration::Seconds(15), double(59));
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(4);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::HISTOGRAM);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "responseTimeMillis");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);

            const NProto::TPoint& p = s.GetPoints(0);
            UNIT_ASSERT_VALUES_EQUAL(p.GetTime(), now.MilliSeconds());
            UNIT_ASSERT_EQUAL(p.GetValueCase(), NProto::TPoint::kHistogram);

            auto histogram = TestHistogram();

            const NProto::THistogram& pointHistogram = p.GetHistogram();
            UNIT_ASSERT_VALUES_EQUAL(pointHistogram.BoundsSize(), histogram->Count());
            UNIT_ASSERT_VALUES_EQUAL(pointHistogram.ValuesSize(), histogram->Count());

            for (size_t i = 0; i < pointHistogram.BoundsSize(); i++) {
                UNIT_ASSERT_DOUBLES_EQUAL(pointHistogram.GetBounds(i), histogram->UpperBound(i), Min<double>());
                UNIT_ASSERT_VALUES_EQUAL(pointHistogram.GetValues(i), histogram->Value(i));
            }
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(5);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::IGAUGE);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "bytes");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), now, i64(1337));
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(6);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::DSUMMARY);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "temperature");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);

            const NProto::TPoint& p = s.GetPoints(0);
            UNIT_ASSERT_VALUES_EQUAL(p.GetTime(), now.MilliSeconds());
            UNIT_ASSERT_EQUAL(p.GetValueCase(), NProto::TPoint::kSummaryDouble);

            auto expected = TestSummaryDouble();

            auto actual = p.GetSummaryDouble();

            UNIT_ASSERT_VALUES_EQUAL(expected->GetSum(), actual.GetSum());
            UNIT_ASSERT_VALUES_EQUAL(expected->GetMin(), actual.GetMin());
            UNIT_ASSERT_VALUES_EQUAL(expected->GetMax(), actual.GetMax());
            UNIT_ASSERT_VALUES_EQUAL(expected->GetLast(), actual.GetLast());
            UNIT_ASSERT_VALUES_EQUAL(expected->GetCount(), actual.GetCount());
        }
        {
            const NProto::TMultiSample& s = samples.GetSamples(7);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::LOGHISTOGRAM);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), false);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "ms");

            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);

            const NProto::TPoint& p = s.GetPoints(0);
            UNIT_ASSERT_VALUES_EQUAL(p.GetTime(), now.MilliSeconds());
            UNIT_ASSERT_EQUAL(p.GetValueCase(), NProto::TPoint::kLogHistogram);

            auto expected = TestLogHistogram();
            auto actual = p.GetLogHistogram();

            UNIT_ASSERT_VALUES_EQUAL(expected->ZerosCount(), actual.GetZerosCount());
            UNIT_ASSERT_VALUES_EQUAL(expected->Base(), actual.GetBase());
            UNIT_ASSERT_VALUES_EQUAL(expected->StartPower(), actual.GetStartPower());
            UNIT_ASSERT_VALUES_EQUAL(expected->Count(), actual.BucketsSize());
            for (size_t i = 0; i < expected->Count(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(expected->Bucket(i), actual.GetBuckets(i));
            }
        }
    }

    void TestCompression(ECompression alg) {
        TBuffer buffer;
        {
            TBufferOutput out(buffer);
            auto e = EncoderSpackV1(&out, ETimePrecision::MILLIS, alg);
            e->OnStreamBegin();
            {
                e->OnMetricBegin(EMetricType::GAUGE);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("name", "answer");
                    e->OnLabelsEnd();
                }
                e->OnDouble(now, 42);
                e->OnMetricEnd();
            }
            e->OnStreamEnd();
            e->Close();
        }

        auto* header = reinterpret_cast<const TSpackHeader*>(buffer.Data());
        UNIT_ASSERT_EQUAL(DecodeCompression(header->Compression), alg);

        NProto::TMultiSamplesList samples;
        {
            IMetricEncoderPtr e = EncoderProtobuf(&samples);
            TBufferInput in(buffer);
            DecodeSpackV1(&in, e.Get());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            TInstant::MilliSeconds(samples.GetCommonTime()),
            TInstant::Zero());

        UNIT_ASSERT_VALUES_EQUAL(samples.CommonLabelsSize(), 0);

        UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 1);
        {
            const NProto::TMultiSample& s = samples.GetSamples(0);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "name", "answer");
            AssertPointEqual(s.GetPoints(0), now, 42.0);
        }
    }

    Y_UNIT_TEST(CompressionIdentity) {
        TestCompression(ECompression::IDENTITY);
    }

    Y_UNIT_TEST(CompressionZlib) {
        TestCompression(ECompression::ZLIB);
    }

    Y_UNIT_TEST(CompressionZstd) {
        TestCompression(ECompression::ZSTD);
    }

    Y_UNIT_TEST(CompressionLz4) {
        TestCompression(ECompression::LZ4);
    }

    Y_UNIT_TEST(Decode_v1_0_histograms) {
        // Check that histogram bounds decoded from different versions are the same
        NProto::TMultiSamplesList samples, samples_v1_0;
        DecodeDataToSamples(samples);
        DecodeDataToSamples(samples_v1_0, /*version = */ SV1_00);

        const NProto::THistogram& pointHistogram = samples.GetSamples(4).GetPoints(0).GetHistogram();
        const NProto::THistogram& pointHistogram_v1_0 = samples_v1_0.GetSamples(4).GetPoints(0).GetHistogram();

        for (size_t i = 0; i < pointHistogram.BoundsSize(); i++) {
            UNIT_ASSERT_DOUBLES_EQUAL(pointHistogram.GetBounds(i), pointHistogram_v1_0.GetBounds(i), Min<double>());
        }
    }

    Y_UNIT_TEST(SimpleV12) {
        ui8 expectedSerialized[] = {
            // header
            0x53, 0x50,             // magic "SP"                     (fixed ui16)
        // minor, major
            0x02, 0x01,             // version                        (fixed ui16)
            0x18, 0x00,             // header size                    (fixed ui16)
            0x00,                   // time precision                 (fixed ui8)
            0x00,                   // compression algorithm          (fixed ui8)
            0x0A, 0x00, 0x00, 0x00, // label names size   (fixed ui32)
            0x14, 0x00, 0x00, 0x00, // labels values size (fixed ui32)
            0x01, 0x00, 0x00, 0x00, // metric count       (fixed ui32)
            0x01, 0x00, 0x00, 0x00, // points count       (fixed ui32)

            // string pools
            0x73, 0x00,                                     // "s\0"
            0x70, 0x72, 0x6f, 0x6a, 0x65, 0x63, 0x74, 0x00, // "project\0"
            0x73, 0x6f, 0x6c, 0x6f, 0x6d, 0x6f, 0x6e, 0x00, // "solomon\0"
            0x74, 0x65, 0x6D, 0x70, 0x65, 0x72, 0x61, 0x74, // temperature
            0x75, 0x72, 0x65, 0x00,

            // common time
            0x00, 0x2f, 0x68, 0x59,                         // common time in seconds                  (fixed ui32)

            // common labels
            0x00,                                           // common labels count                     (varint)

            // metric
            0x09,                                           // types (COUNTER | ONE_WITHOUT_TS)        (fixed ui8)
            0x00,                                           // flags                                   (fixed ui8)
            0x01,                                           // name index                              (varint)
            0x01,                                           // metric labels count                     (varint)
            0x01,                                           // 'project' label name index              (varint)
            0x00,                                           // 'project' label value index             (varint)
            0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // value (fixed ui64)
        };

        // encode
        {
            TBuffer actualSerialized;
            {
                TBufferOutput out(actualSerialized);
                auto e = EncoderSpackV12(
                    &out,
                    ETimePrecision::SECONDS,
                    ECompression::IDENTITY,
                    EMetricsMergingMode::DEFAULT,
                    "s");

                e->OnStreamBegin();
                e->OnCommonTime(TInstant::Seconds(1500000000));

                {
                    e->OnMetricBegin(EMetricType::COUNTER);
                    {
                        e->OnLabelsBegin();
                        e->OnLabel("project", "solomon");
                        e->OnLabel("s", "temperature");
                        e->OnLabelsEnd();
                    }
                    // Only the last value will be encoded
                    e->OnUint64(TInstant::Zero(), 10);
                    e->OnUint64(TInstant::Zero(), 13);
                    e->OnUint64(TInstant::Zero(), 17);
                    e->OnMetricEnd();
                }

                e->OnStreamEnd();
                e->Close();
            }

            UNIT_ASSERT_VALUES_EQUAL(actualSerialized.Size(), Y_ARRAY_SIZE(expectedSerialized));
            UNIT_ASSERT_BINARY_EQUALS(actualSerialized.Data(), expectedSerialized);
        }

        // decode
        {
            NProto::TMultiSamplesList samples;
            {
                auto input = TMemoryInput(expectedSerialized, Y_ARRAY_SIZE(expectedSerialized));
                auto encoder = EncoderProtobuf(&samples);
                DecodeSpackV1(&input, encoder.Get(), "s");
            }

            UNIT_ASSERT_VALUES_EQUAL(TInstant::MilliSeconds(samples.GetCommonTime()),
                                     TInstant::Seconds(1500000000));

            UNIT_ASSERT_VALUES_EQUAL(samples.CommonLabelsSize(), 0);

            UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 1);
            {
                const auto& s = samples.GetSamples(0);
                UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
                UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 2);
                AssertLabelEqual(s.GetLabels(0), "s", "temperature");
                AssertLabelEqual(s.GetLabels(1), "project", "solomon");

                UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
                AssertPointEqual(s.GetPoints(0), TInstant::Zero(), ui64(17));
            }
        }
    }

    Y_UNIT_TEST(SimpleV13) {
        ui8 expectedSerialized[] = {
            // header
            0x53, 0x50,             // magic "SP"                     (fixed ui16)
        // minor, major
            0x03, 0x01,             // version                        (fixed ui16)
            0x18, 0x00,             // header size                    (fixed ui16)
            0x00,                   // time precision                 (fixed ui8)
            0x00,                   // compression algorithm          (fixed ui8)
            0x02, 0x00, 0x00, 0x00, // label names count  (fixed ui32) -- 2 names: "project", "name"
            0x03, 0x00, 0x00, 0x00, // label values count (fixed ui32) -- 3 values: "solomon", "temperature", "speed"
            0x02, 0x00, 0x00, 0x00, // metric count       (fixed ui32)
            0x02, 0x00, 0x00, 0x00, // points count       (fixed ui32)

            // string pools (length-delimited)
            // label names (sorted by frequency: "name" appears 2x, "project" 1x)
            0x04, 0x6e, 0x61, 0x6d, 0x65,                   // varint(4) + "name"
            0x07, 0x70, 0x72, 0x6f, 0x6a, 0x65, 0x63, 0x74, // varint(7) + "project"
            // label values (sorted by frequency: all appear 1x, insertion order preserved)
            0x07, 0x73, 0x6f, 0x6c, 0x6f, 0x6d, 0x6f, 0x6e, // varint(7) + "solomon"
            0x0b, 0x74, 0x65, 0x6d, 0x70, 0x65, 0x72, 0x61, // varint(11) + "temperature"
            0x74, 0x75, 0x72, 0x65,
            0x05, 0x73, 0x70, 0x65, 0x65, 0x64,              // varint(5) + "speed"

            // common time
            0x00, 0x2f, 0x68, 0x59, // common time in seconds         (fixed ui32)

            // common labels
            0x01,                   // common labels count             (varint)
            0x01,                   // label name index (project)      (varint)
            0x00,                   // label value index (solomon)     (varint)

            // metric 1: COUNTER, ONE_WITHOUT_TS
            0x09,                                           // types (COUNTER | ONE_WITHOUT_TS)        (fixed ui8)
            0x00,                                           // flags                                   (fixed ui8)
            // no metric name index (v1_3 does not have it)
            0x01,                                           // metric labels count                     (varint)
            0x00,                                           // label name index (name)                 (varint)
            0x01,                                           // label value index (temperature)         (varint)
            0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // value 17 (fixed ui64)

            // metric 2: GAUGE, ONE_WITH_TS
            0x06,                                           // types (GAUGE | ONE_WITH_TS)             (fixed ui8)
            0x00,                                           // flags                                   (fixed ui8)
            0x01,                                           // metric labels count                     (varint)
            0x00,                                           // label name index (name)                 (varint)
            0x02,                                           // label value index (speed)               (varint)
            0x0b, 0x63, 0xfe, 0x59,                         // time in seconds                         (fixed ui32)
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x45, 0x40, // value 42.0 (double IEEE754)
        };

        // encode
        {
            TBuffer actualSerialized;
            {
                TBufferOutput out(actualSerialized);
                auto e = EncoderSpackV13(
                    &out,
                    ETimePrecision::SECONDS,
                    ECompression::IDENTITY);

                e->OnStreamBegin();
                e->OnCommonTime(TInstant::Seconds(1500000000));
                {
                    e->OnLabelsBegin();
                    e->OnLabel("project", "solomon");
                    e->OnLabelsEnd();
                }

                {
                    e->OnMetricBegin(EMetricType::COUNTER);
                    {
                        e->OnLabelsBegin();
                        e->OnLabel("name", "temperature");
                        e->OnLabelsEnd();
                    }
                    e->OnUint64(TInstant::Zero(), 17);
                    e->OnMetricEnd();
                }

                {
                    e->OnMetricBegin(EMetricType::GAUGE);
                    {
                        e->OnLabelsBegin();
                        e->OnLabel("name", "speed");
                        e->OnLabelsEnd();
                    }
                    e->OnDouble(now, 42);
                    e->OnMetricEnd();
                }

                e->OnStreamEnd();
                e->Close();
            }

            UNIT_ASSERT_VALUES_EQUAL(actualSerialized.Size(), Y_ARRAY_SIZE(expectedSerialized));
            UNIT_ASSERT_BINARY_EQUALS(actualSerialized.Data(), expectedSerialized);
        }

        // decode
        {
            NProto::TMultiSamplesList samples;
            {
                auto input = TMemoryInput(expectedSerialized, Y_ARRAY_SIZE(expectedSerialized));
                auto encoder = EncoderProtobuf(&samples);
                DecodeSpackV1(&input, encoder.Get());
            }

            UNIT_ASSERT_VALUES_EQUAL(TInstant::MilliSeconds(samples.GetCommonTime()),
                                     TInstant::Seconds(1500000000));

            UNIT_ASSERT_VALUES_EQUAL(samples.CommonLabelsSize(), 1);
            AssertLabelEqual(samples.GetCommonLabels(0), "project", "solomon");

            UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 2);
            {
                const auto& s = samples.GetSamples(0);
                UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
                UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
                AssertLabelEqual(s.GetLabels(0), "name", "temperature");
                UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
                AssertPointEqual(s.GetPoints(0), TInstant::Zero(), ui64(17));
            }
            {
                const auto& s = samples.GetSamples(1);
                UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
                UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
                AssertLabelEqual(s.GetLabels(0), "name", "speed");
                UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
                AssertPointEqual(s.GetPoints(0), now, double(42));
            }
        }
    }

    // Ported from Java MetricSpackEncoderTest.doEncodeDecode
    void V13EncodeDecodeImpl(ETimePrecision timePrecision, ECompression compression) {
        const TInstant commonTime = TInstant::Seconds(1500000000);
        const TInstant alignedNow = (timePrecision == ETimePrecision::SECONDS)
            ? TInstant::Seconds(now.Seconds())
            : now;

        // label value with embedded null bytes (v1_3 feature)
        TStringBuilder nullLabelBuilder;
        nullLabelBuilder << "thįs";
        nullLabelBuilder << '\0';
        nullLabelBuilder << "īs";
        nullLabelBuilder << '\0';
        nullLabelBuilder << "fïne";

        TString nullLabel = nullLabelBuilder;
        UNIT_ASSERT_VALUES_EQUAL(nullLabel.size(), 15u);

        TBuffer buffer;
        {
            TBufferOutput out(buffer);
            auto e = EncoderSpackV13(&out, timePrecision, compression);

            e->OnStreamBegin();
            e->OnCommonTime(commonTime);
            {
                e->OnLabelsBegin();
                e->OnLabel("project", "solomon");
                e->OnLabel("cluster", "production");
                e->OnLabel("service", "stockpile");
                e->OnLabelsEnd();
            }
            { // metric #1 (no values)
                e->OnMetricBegin(EMetricType::GAUGE);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q1");
                    e->OnLabelsEnd();
                }
                e->OnMetricEnd();
            }
            { // metric #2 (one value without ts)
                e->OnMetricBegin(EMetricType::COUNTER);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q2");
                    e->OnLabelsEnd();
                }
                e->OnUint64(TInstant::Zero(), 42);
                e->OnMetricEnd();
            }
            { // metric #3 (one value with ts)
                e->OnMetricBegin(EMetricType::GAUGE);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q3");
                    e->OnLabelsEnd();
                }
                e->OnDouble(alignedNow + TDuration::Seconds(5), 3.14159);
                e->OnMetricEnd();
            }
            { // metric #4 (many values with ts)
                e->OnMetricBegin(EMetricType::COUNTER);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q4");
                    e->OnLabelsEnd();
                }
                e->OnUint64(alignedNow + TDuration::Seconds(5), 43);
                e->OnUint64(alignedNow + TDuration::Seconds(10), 44);
                e->OnUint64(alignedNow + TDuration::Seconds(15), 45);
                e->OnMetricEnd();
            }
            { // metric #5 (igauge)
                e->OnMetricBegin(EMetricType::IGAUGE);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q5");
                    e->OnLabelsEnd();
                }
                e->OnInt64(alignedNow, 46);
                e->OnMetricEnd();
            }
            { // metric #6 (hist_rate)
                e->OnMetricBegin(EMetricType::HIST_RATE);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q6");
                    e->OnLabelsEnd();
                }
                auto h = ExplicitHistogramSnapshot({10, 20, 30, Max<double>()}, {0, 1, 0, 100});
                e->OnHistogram(alignedNow, h);
                e->OnMetricEnd();
            }
            { // metric #7 (hist, many values)
                e->OnMetricBegin(EMetricType::HIST);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "q7");
                    e->OnLabelsEnd();
                }
                {
                    auto h = ExplicitHistogramSnapshot({10, 20, 30, Max<double>()}, {0, 1, 0, 13});
                    e->OnHistogram(alignedNow + TDuration::Seconds(5), h);
                }
                {
                    auto h = ExplicitHistogramSnapshot({10, 20, 30, Max<double>()}, {1, 0, 2, 42});
                    e->OnHistogram(alignedNow + TDuration::Seconds(10), h);
                }
                e->OnMetricEnd();
            }
            { // metric #8 (counter with embedded null bytes in label)
                e->OnMetricBegin(EMetricType::COUNTER);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", nullLabel);
                    e->OnLabelsEnd();
                }
                e->OnUint64(TInstant::Zero(), 1234);
                e->OnMetricEnd();
            }
            { // metric #9 (mem-only)
                e->OnMetricBegin(EMetricType::COUNTER);
                {
                    e->OnLabelsBegin();
                    e->OnLabel("sensor", "aggregate");
                    e->OnLabelsEnd();
                }
                e->OnUint64(TInstant::Zero(), 42);
                e->OnMemOnly(true);
                e->OnMetricEnd();
            }
            e->OnStreamEnd();
            e->Close();
        }

        // verify header
        auto* header = reinterpret_cast<const TSpackHeader*>(buffer.Data());
        UNIT_ASSERT_VALUES_EQUAL(header->Version, static_cast<ui16>(SV1_03));
        UNIT_ASSERT_VALUES_EQUAL(DecodeCompression(header->Compression), compression);
        UNIT_ASSERT_VALUES_EQUAL(header->MetricCount, 9u);
        UNIT_ASSERT_VALUES_EQUAL(header->PointsCount, 11u);

        // decode and verify
        NProto::TMultiSamplesList samples;
        {
            IMetricEncoderPtr e = EncoderProtobuf(&samples);
            TBufferInput in(buffer);
            DecodeSpackV1(&in, e.Get());
        }

        UNIT_ASSERT_VALUES_EQUAL(
            TInstant::MilliSeconds(samples.GetCommonTime()),
            commonTime);

        UNIT_ASSERT_VALUES_EQUAL(samples.CommonLabelsSize(), 3);
        AssertLabelEqual(samples.GetCommonLabels(0), "project", "solomon");
        AssertLabelEqual(samples.GetCommonLabels(1), "cluster", "production");
        AssertLabelEqual(samples.GetCommonLabels(2), "service", "stockpile");

        UNIT_ASSERT_VALUES_EQUAL(samples.SamplesSize(), 9);
        { // #1 no values
            const auto& s = samples.GetSamples(0);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q1");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 0);
        }
        { // #2 one value without ts
            const auto& s = samples.GetSamples(1);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q2");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), TInstant::Zero(), ui64(42));
        }
        { // #3 one value with ts
            const auto& s = samples.GetSamples(2);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::GAUGE);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q3");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), alignedNow + TDuration::Seconds(5), 3.14159);
        }
        { // #4 many values with ts
            const auto& s = samples.GetSamples(3);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q4");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 3);
            AssertPointEqual(s.GetPoints(0), alignedNow + TDuration::Seconds(5), ui64(43));
            AssertPointEqual(s.GetPoints(1), alignedNow + TDuration::Seconds(10), ui64(44));
            AssertPointEqual(s.GetPoints(2), alignedNow + TDuration::Seconds(15), ui64(45));
        }
        { // #5 igauge
            const auto& s = samples.GetSamples(4);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::IGAUGE);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q5");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), alignedNow, i64(46));
        }
        { // #6 hist_rate
            const auto& s = samples.GetSamples(5);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::HIST_RATE);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q6");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);

            const auto& h = s.GetPoints(0).GetHistogram();
            UNIT_ASSERT_VALUES_EQUAL(h.BoundsSize(), 4u);
            UNIT_ASSERT_VALUES_EQUAL(h.ValuesSize(), 4u);
        }
        { // #7 hist, many
            const auto& s = samples.GetSamples(6);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::HISTOGRAM);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "q7");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 2);
        }
        { // #8 embedded null bytes in label
            const auto& s = samples.GetSamples(7);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            UNIT_ASSERT_STRINGS_EQUAL(s.GetLabels(0).GetName(), "sensor");
            UNIT_ASSERT_VALUES_EQUAL(s.GetLabels(0).GetValue().size(), nullLabel.size());
            UNIT_ASSERT_VALUES_EQUAL(s.GetLabels(0).GetValue(), nullLabel);
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), TInstant::Zero(), ui64(1234));
        }
        { // #9 mem-only
            const auto& s = samples.GetSamples(8);
            UNIT_ASSERT_EQUAL(s.GetMetricType(), NProto::COUNTER);
            UNIT_ASSERT_EQUAL(s.GetIsMemOnly(), true);
            UNIT_ASSERT_VALUES_EQUAL(s.LabelsSize(), 1);
            AssertLabelEqual(s.GetLabels(0), "sensor", "aggregate");
            UNIT_ASSERT_VALUES_EQUAL(s.PointsSize(), 1);
            AssertPointEqual(s.GetPoints(0), TInstant::Zero(), ui64(42));
        }
    }

    Y_UNIT_TEST(V13EncodeDecodeSeconds) {
        V13EncodeDecodeImpl(ETimePrecision::SECONDS, ECompression::IDENTITY);
    }

    Y_UNIT_TEST(V13EncodeDecodeMillis) {
        V13EncodeDecodeImpl(ETimePrecision::MILLIS, ECompression::IDENTITY);
    }

    Y_UNIT_TEST(V13EncodeDecodeZlib) {
        V13EncodeDecodeImpl(ETimePrecision::SECONDS, ECompression::ZLIB);
    }

    Y_UNIT_TEST(V13EncodeDecodeZstd) {
        V13EncodeDecodeImpl(ETimePrecision::SECONDS, ECompression::ZSTD);
    }

    Y_UNIT_TEST(V13EncodeDecodeLz4) {
        V13EncodeDecodeImpl(ETimePrecision::SECONDS, ECompression::LZ4);
    }

    Y_UNIT_TEST(V13EmptyStream) {
        TBuffer buffer;
        {
            TBufferOutput out(buffer);
            auto e = EncoderSpackV13(&out, ETimePrecision::SECONDS, ECompression::IDENTITY);
            e->OnStreamBegin();
            e->OnStreamEnd();
            e->Close();
        }

        auto* header = reinterpret_cast<const TSpackHeader*>(buffer.Data());
        UNIT_ASSERT_VALUES_EQUAL(header->Version, static_cast<ui16>(SV1_03));
        UNIT_ASSERT_VALUES_EQUAL(header->MetricCount, 0u);
        UNIT_ASSERT_VALUES_EQUAL(header->PointsCount, 0u);
    }

    Y_UNIT_TEST(V14StartTimeSeconds) {
        constexpr ui32 commonStartTimeSeconds = 1'700'000'000;
        constexpr ui32 metricStartTimeSeconds = 1'700'000'100;
        constexpr ui32 histogramStartTimeSeconds = 1'700'000'200;
        const TInstant commonTime = TInstant::Seconds(commonStartTimeSeconds + 15);

        TBuffer buffer;
        {
            TBufferOutput out(buffer);
            auto e = EncoderSpackV14(&out, ETimePrecision::SECONDS, ECompression::IDENTITY);

            auto writeLabels = [&](TStringBuf sensor) {
                e->OnLabelsBegin();
                e->OnLabel("sensor", sensor);
                e->OnLabelsEnd();
            };

            e->OnStreamBegin();
            e->OnCommonTime(commonTime);
            e->OnCommonStartTimeSeconds(commonStartTimeSeconds);

            e->OnMetricBegin(EMetricType::RATE);
            writeLabels("shared");
            TRate{10, commonStartTimeSeconds}.Accept(commonTime, e.Get());
            e->OnMetricEnd();

            e->OnMetricBegin(EMetricType::GAUGE);
            writeLabels("noStart");
            e->OnStartTimeSeconds(metricStartTimeSeconds + 1);
            e->OnDouble(commonTime, 1.5);
            e->OnMetricEnd();

            e->OnMetricBegin(EMetricType::RATE);
            writeLabels("zero");
            TRate{1, 0}.Accept(commonTime, e.Get());
            e->OnMetricEnd();

            e->OnMetricBegin(EMetricType::RATE);
            writeLabels("own");
            TLazyRate{[] { return ui64{20}; }, metricStartTimeSeconds}.Accept(
                TInstant::Seconds(metricStartTimeSeconds + 5),
                e.Get());
            e->OnMetricEnd();

            e->OnMetricBegin(EMetricType::HIST_RATE);
            writeLabels("histogram");
            e->OnStartTimeSeconds(histogramStartTimeSeconds);
            e->OnHistogram(
                TInstant::Seconds(histogramStartTimeSeconds + 5),
                ExplicitHistogramSnapshot({10, 20, Max<double>()}, {1, 2, 3}));
            e->OnMetricEnd();

            e->OnStreamEnd();
            e->Close();
        }

        const auto* header = reinterpret_cast<const TSpackHeader*>(buffer.Data());
        UNIT_ASSERT_VALUES_EQUAL(header->Version, static_cast<ui16>(SV1_04));
        UNIT_ASSERT_VALUES_EQUAL(header->MetricCount, 5u);
        UNIT_ASSERT_VALUES_EQUAL(header->PointsCount, 5u);

        TStartTimeCollectingConsumer consumer;
        TBufferInput in(buffer);
        DecodeSpackV1(&in, &consumer);

        UNIT_ASSERT_VALUES_EQUAL(consumer.CommonStartTimeSeconds, commonStartTimeSeconds);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].StartTimeSeconds, 0u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[1].StartTimeSeconds, 0u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[2].StartTimeSeconds, 0u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[3].StartTimeSeconds, metricStartTimeSeconds);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[4].StartTimeSeconds, histogramStartTimeSeconds);
        UNIT_ASSERT_VALUES_EQUAL(consumer.StartTimeSeconds.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.StartTimeSeconds[0], 0u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.StartTimeSeconds[1], metricStartTimeSeconds);
        UNIT_ASSERT_VALUES_EQUAL(consumer.StartTimeSeconds[2], histogramStartTimeSeconds);
    }

    Y_UNIT_TEST(V14DoesNotMergeMetricsAcrossDifferentStartTimes) {
        TBuffer buffer;
        {
            TBufferOutput out(buffer);
            auto e = EncoderSpackV14(
                &out,
                ETimePrecision::SECONDS,
                ECompression::IDENTITY,
                EMetricsMergingMode::MERGE_METRICS);
            e->OnStreamBegin();
            e->OnCommonStartTimeSeconds(0);
            for (const auto [startTime, value] : {
                     std::pair{100u, 1u},
                     std::pair{100u, 2u},
                     std::pair{200u, 3u},
                 }) {
                e->OnMetricBegin(EMetricType::RATE);
                e->OnLabelsBegin();
                e->OnLabel("name", "rate");
                e->OnLabelsEnd();
                e->OnStartTimeSeconds(startTime);
                e->OnUint64(TInstant::Seconds(value), value);
                e->OnMetricEnd();
            }
            e->OnStreamEnd();
            e->Close();
        }

        TCollectingConsumer consumer;
        TBufferInput in(buffer);
        DecodeSpackV1(&in, &consumer);

        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].StartTimeSeconds, 100u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].Values->Size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[1].StartTimeSeconds, 200u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[1].Values->Size(), 1u);
    }

    Y_UNIT_TEST(V14MergeKeepsInheritedAndExplicitUnknownStarts) {
        auto decode = [](auto makeEncoder, EMetricType kind, bool unknownFirst) {
            TBuffer buffer;
            TBufferOutput out(buffer);
            auto encoder = makeEncoder(&out, ETimePrecision::SECONDS, ECompression::IDENTITY,
                                       EMetricsMergingMode::MERGE_METRICS);
            encoder->OnStreamBegin();
            encoder->OnCommonStartTimeSeconds(0);
            for (ui32 i = 0; i < 4; ++i) {
                encoder->OnMetricBegin(kind);
                encoder->OnLabelsBegin();
                encoder->OnLabel("name", "rate");
                encoder->OnLabelsEnd();
                if ((i < 2) == unknownFirst) {
                    encoder->OnStartTimeSeconds(0);
                }
                const auto time = TInstant::Seconds(i + 1);
                if (kind == EMetricType::HIST_RATE) {
                    encoder->OnHistogram(time, ExplicitHistogramSnapshot({10}, {i + 1}));
                } else {
                    encoder->OnUint64(time, i + 1);
                }
                encoder->OnMetricEnd();
            }
            // An inherited start follows the final stream value.
            encoder->OnCommonStartTimeSeconds(10);
            encoder->OnStreamEnd();
            encoder->Close();

            struct TConsumer : TCollectingConsumer {
                void OnMetricBegin(EMetricType type) override {
                    TCollectingConsumer::OnMetricBegin(type);
                    Metrics.back().StartTimeSeconds = CommonStartTimeSeconds;
                }
            } consumer;
            TBufferInput in(buffer);
            DecodeSpackV1(&in, &consumer);
            return consumer;
        };

        for (auto kind : {EMetricType::RATE, EMetricType::HIST_RATE}) {
            for (bool unknownFirst : {false, true}) {
                const auto consumer = decode(EncoderSpackV14, kind, unknownFirst);
                UNIT_ASSERT_VALUES_EQUAL(consumer.CommonStartTimeSeconds, 10u);
                UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics.size(), 2u);
                UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].Values->Size(), 2u);
                UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[1].Values->Size(), 2u);
                UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].StartTimeSeconds, unknownFirst ? 0u : 10u);
                UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[1].StartTimeSeconds, unknownFirst ? 10u : 0u);
            }
        }
        auto checkMerged = [](const auto& consumer) {
            UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].Values->Size(), 4u);
        };
        checkMerged(decode(EncoderSpackV13, EMetricType::RATE, true));
        checkMerged(decode(EncoderSpackV14, EMetricType::COUNTER, true));
    }

    Y_UNIT_TEST(V14DecoderForwardsStartTimeFlagForNonRate) {
        constexpr ui32 startTimeSeconds = 1'700'000'100;
        TSpackHeader header;
        header.Version = SV1_04;
        header.TimePrecision = EncodeTimePrecision(ETimePrecision::SECONDS);
        header.Compression = EncodeCompression(ECompression::IDENTITY);
        header.LabelNamesSize = 1;
        header.LabelValuesSize = 1;
        header.MetricCount = 1;
        header.PointsCount = 0;

        TBuffer buffer;
        TBufferOutput out(buffer);
        out.Write(&header, sizeof(header));

        constexpr TStringBuf labelName = "sensor";
        constexpr TStringBuf labelValue = "gauge";
        const ui8 labelNameSize = labelName.size();
        const ui8 labelValueSize = labelValue.size();
        out.Write(&labelNameSize, sizeof(labelNameSize));
        out.Write(labelName.data(), labelName.size());
        out.Write(&labelValueSize, sizeof(labelValueSize));
        out.Write(labelValue.data(), labelValue.size());

        constexpr ui32 commonTime = 0;
        constexpr ui32 commonStartTimeSeconds = 0;
        constexpr ui8 noLabels = 0;
        constexpr ui8 oneLabel = 1;
        constexpr ui8 typesByte = EncodeMetricType(EMetricType::GAUGE) << 2;
        constexpr ui8 flagsByte = 0x02;
        out.Write(&commonTime, sizeof(commonTime));
        out.Write(&commonStartTimeSeconds, sizeof(commonStartTimeSeconds));
        out.Write(&noLabels, sizeof(noLabels));
        out.Write(&typesByte, sizeof(typesByte));
        out.Write(&flagsByte, sizeof(flagsByte));
        out.Write(&startTimeSeconds, sizeof(startTimeSeconds));
        out.Write(&oneLabel, sizeof(oneLabel));
        out.Write(&noLabels, sizeof(noLabels));
        out.Write(&noLabels, sizeof(noLabels));

        TStartTimeCollectingConsumer consumer;
        TBufferInput in(buffer);
        DecodeSpackV1(&in, &consumer);

        UNIT_ASSERT_VALUES_EQUAL(consumer.StartTimeSeconds.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.StartTimeSeconds[0], startTimeSeconds);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].Kind, EMetricType::GAUGE);
        UNIT_ASSERT_VALUES_EQUAL(consumer.Metrics[0].StartTimeSeconds, startTimeSeconds);
    }

    Y_UNIT_TEST(V13AndV14RejectOversizedLabelCount) {
        // EzoEARgAAAD///8tAQAAAFsAAAAIABGrAPY=
        ui8 corpus[] = {
            0x13, 0x3a, 0x04, 0x01, 0x18, 0x00, 0x00, 0x00,
            0xff, 0xff, 0xff, 0x2d, 0x01, 0x00, 0x00, 0x00,
            0x5b, 0x00, 0x00, 0x00, 0x08, 0x00, 0x11, 0xab,
            0x00, 0xf6,
        };
        for (ui8 version : {ui8{3}, ui8{4}}) {
            corpus[2] = version;
            TBuffer buffer;
            buffer.Append(reinterpret_cast<const char*>(corpus), sizeof(corpus));
            TBufferInput in(buffer);
            TCollectingConsumer consumer;
            UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeSpackV1(&in, &consumer), TSpackDecodeError, "limit");
        }
    }

    Y_UNIT_TEST(V13AndV14RejectCombinedLabelCount) {
        for (auto version : {SV1_03, SV1_04}) {
            TSpackHeader header;
            header.Version = version;
            header.TimePrecision = EncodeTimePrecision(ETimePrecision::SECONDS);
            header.Compression = EncodeCompression(ECompression::IDENTITY);
            header.LabelNamesSize = 3'000'000;
            header.LabelValuesSize = 3'000'000;
            header.MetricCount = 1;
            header.PointsCount = 0;

            TBuffer buffer;
            TBufferOutput out(buffer);
            out.Write(&header, sizeof(header));
            TBufferInput in(buffer);
            TCollectingConsumer consumer;
            UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeSpackV1(&in, &consumer), TSpackDecodeError, "limit");
        }
    }

    Y_UNIT_TEST(V13AndV14RejectOversizedLabelString) {
        for (auto version : {SV1_03, SV1_04}) {
            TSpackHeader header;
            header.Version = version;
            header.TimePrecision = EncodeTimePrecision(ETimePrecision::SECONDS);
            header.Compression = EncodeCompression(ECompression::IDENTITY);
            header.LabelNamesSize = 1;
            header.LabelValuesSize = 0;
            header.MetricCount = 1;
            header.PointsCount = 0;

            TBuffer buffer;
            TBufferOutput out(buffer);
            out.Write(&header, sizeof(header));
            const ui8 oversizedLength[] = {0x80, 0x80, 0x80, 0x80, 0x01};
            out.Write(oversizedLength, sizeof(oversizedLength));

            TBufferInput in(buffer);
            TCollectingConsumer consumer;
            UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeSpackV1(&in, &consumer), TSpackDecodeError, "limit");
        }
    }

    Y_UNIT_TEST(V12MissingNameForOneMetric) {
        TBuffer b;
        TBufferOutput out(b);
        auto e = EncoderSpackV12(
            &out,
            ETimePrecision::SECONDS,
            ECompression::IDENTITY,
            EMetricsMergingMode::DEFAULT,
            "s");

        UNIT_ASSERT_EXCEPTION_CONTAINS(
            [&]() {
                e->OnStreamBegin();
                {
                    e->OnMetricBegin(EMetricType::COUNTER);
                    {
                        e->OnLabelsBegin();
                        e->OnLabel("s", "s1");
                        e->OnLabelsEnd();
                    }
                    e->OnUint64(TInstant::Zero(), 1);
                    e->OnMetricEnd();

                    e->OnMetricBegin(EMetricType::COUNTER);
                    {
                        e->OnLabelsBegin();
                        e->OnLabel("project", "solomon");
                        e->OnLabel("m", "v");
                        e->OnLabelsEnd();
                    }
                    e->OnUint64(TInstant::Zero(), 2);
                    e->OnMetricEnd();
                }

                e->OnStreamEnd();
                e->Close();
            }(),
            yexception,
            "metric name label 's' not found, all metric labels '{m=v, project=solomon}'");
    }
}
