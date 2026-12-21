#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/protos/tablet.pb.h>
#include <ydb/core/tablet_flat/flat_database.h>
#include "tablet_metrics.h"

namespace NKikimr {
namespace NMetrics {

Y_UNIT_TEST_SUITE(TFlatMetrics) {
    Y_UNIT_TEST(StorageUserReportsLiveBytes) {
        TResourceMetrics metrics(1, 0, {});
        const TInstant now = TInstant::Seconds(100);
        metrics.StorageSystem.Set(100);
        metrics.StorageUser.Set(42);
        NKikimrTabletBase::TMetrics report;
        metrics.Fill(report);
        UNIT_ASSERT_VALUES_EQUAL(report.GetStorage(), 142);
        UNIT_ASSERT_VALUES_EQUAL(report.GetStorageUser(), 42);

        report.Clear();
        UNIT_ASSERT(metrics.FillChanged(report, now));
        UNIT_ASSERT_VALUES_EQUAL(report.GetStorageUser(), 42);

        // The total stays in the same reporting bucket while other metrics change.
        metrics.StorageUser.Set(0);
        metrics.Memory.Set(1);
        report.Clear();
        UNIT_ASSERT(metrics.FillChanged(report, now));
        UNIT_ASSERT(report.HasStorageUser());
        UNIT_ASSERT_VALUES_EQUAL(report.GetStorageUser(), 0);

        report.Clear();
        UNIT_ASSERT(metrics.FillChanged(report, now, true));
        UNIT_ASSERT_VALUES_EQUAL(report.GetStorage(), 100);
        UNIT_ASSERT(report.HasStorageUser());
        UNIT_ASSERT_VALUES_EQUAL(report.GetStorageUser(), 0);
    }

    Y_UNIT_TEST(TimeSeriesAvg4) {
        TTimeSeriesValue<ui64, TDuration::Minutes(1).GetValue(), 4> value;
        TInstant time = TInstant::Now();

        value.Increment(14, time);
        time += TDuration::Seconds(15);
        value.Increment(16, time);
        time += TDuration::Seconds(15);
        value.Increment(13, time);
        time += TDuration::Seconds(15);
        value.Increment(17, time);
        time += TDuration::Seconds(15);

        value.Increment(14, time);
        time += TDuration::Seconds(15);
        value.Increment(16, time);
        time += TDuration::Seconds(15);
        value.Increment(13, time);
        time += TDuration::Seconds(15);
        value.Increment(17, time);
        time += TDuration::Seconds(15);

        auto avg = value.GetValueAveragePerDuration(TDuration::Minutes(1));
        UNIT_ASSERT_C(avg >= 60 && avg <= 80, avg);
    }

    Y_UNIT_TEST(TimeSeriesAvg16) {
        TTimeSeriesValue<ui64, TDuration::Minutes(1).GetValue(), 16> value;
        TInstant time = TInstant::Now();

        value.Increment(14, time);
        time += TDuration::Seconds(15);
        value.Increment(16, time);
        time += TDuration::Seconds(15);
        value.Increment(13, time);
        time += TDuration::Seconds(15);
        value.Increment(17, time);
        time += TDuration::Seconds(15);

        value.Increment(14, time);
        time += TDuration::Seconds(15);
        value.Increment(16, time);
        time += TDuration::Seconds(15);
        value.Increment(13, time);
        time += TDuration::Seconds(15);
        value.Increment(17, time);
        time += TDuration::Seconds(15);

        auto avg = value.GetValueAveragePerDuration(TDuration::Minutes(1));
        UNIT_ASSERT_C(avg >= 60 && avg <= 65, avg);
    }

    Y_UNIT_TEST(TimeSeriesAvg16x60) {
        TTimeSeriesValue<ui64, TDuration::Minutes(1).GetValue(), 16> value;
        TInstant time = TInstant::Now();

        for (int i = 0; i < 60; ++i) {
            value.Increment(1, time);
            time += TDuration::Seconds(1);
        }
        auto avg = value.GetValueAveragePerDuration(TDuration::Minutes(1));
        UNIT_ASSERT_C(avg >= 55 && avg <= 65, avg);
    }

    Y_UNIT_TEST(TimeSeriesAvg16Signed) {
        TTimeSeriesValue<i64, TDuration::Minutes(1).GetValue(), 16> value;
        TInstant time = TInstant::Now();

        value.Increment(+14, time);
        time += TDuration::Seconds(15);
        value.Increment(-16, time);
        time += TDuration::Seconds(15);
        value.Increment(+13, time);
        time += TDuration::Seconds(15);
        value.Increment(-17, time);
        time += TDuration::Seconds(15);

        value.Increment(-14, time);
        time += TDuration::Seconds(15);
        value.Increment(+16, time);
        time += TDuration::Seconds(15);
        value.Increment(-13, time);
        time += TDuration::Seconds(15);
        value.Increment(+17, time);
        time += TDuration::Seconds(15);

        auto avg = value.GetValueAveragePerDuration(TDuration::Minutes(1));
        UNIT_ASSERT_C(avg >= 0 && avg <= 15, avg);
    }

    Y_UNIT_TEST(TimeSeriesKV) {
        TTimeSeriesValue<i64> value;
        TInstant time = TInstant::Now();
        TVector<i64> values = {0,0,0,0,0,0,0,0,0,0,0,0,0,0,7476717,0,529363,-1065564};
        time -= TDuration::Days(1);
        for (i64 val : values) {
            value.Increment(val, time);
            time += TDuration::Hours(1);
        }
        auto avg = value.GetValueAveragePerDuration(TDuration::Seconds(1));
        UNIT_ASSERT_C(avg >= 112 && avg <= 114, avg);
    }

    Y_UNIT_TEST(TimeSeriesKV2) {
        TTimeSeriesValue<i64> value;
        TInstant time = TInstant::Now();
        TVector<i64> values = {0,0,0,0,1502,0,-64006,-100840,-151185,-4088398,-169038,-167227,-74841,-111563,-107191,-146359,-107399,-195925,-140440,-173191,-30211,-128287,-185191,-140449};
        time -= TDuration::Days(1);
        for (i64 val : values) {
            value.Increment(val, time);
            time += TDuration::Hours(1);
        }
        auto avg = value.GetValueAveragePerDuration(TDuration::Seconds(1));
        UNIT_ASSERT_C(avg < 0, avg);
    }

    Y_UNIT_TEST(TimeSeriesAVG) {
        TTimeSeriesValue<i64, 1000000ull * 60 * 5, 20> value;
        TInstant time = TInstant::Now();
        time -= TDuration::Seconds(2);
        value.Increment(400, time);
        time += TDuration::Seconds(1);
        value.Increment(400, time);
        auto avg = value.GetValueAveragePerDuration(TDuration::Seconds(1));
        UNIT_ASSERT_C(avg == 400, avg);
    }

    Y_UNIT_TEST(DecayingAverageAvg) {
        TDecayingAverageValue<ui64, NMetrics::DurationPerMinute> value;
        TInstant time = TInstant::Now();

        value.Increment(0, time); // first value will be skipped anyway
        UNIT_ASSERT(!value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(14, time);
        UNIT_ASSERT(!value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(16, time);
        UNIT_ASSERT(!value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(13, time);
        UNIT_ASSERT(!value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(17, time);
        UNIT_ASSERT(value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);

        value.Increment(14, time);
        UNIT_ASSERT(value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(16, time);
        UNIT_ASSERT(value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(13, time);
        UNIT_ASSERT(value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Seconds(15);
        value.Increment(17, time);
        UNIT_ASSERT(value.IsValueReady());
        UNIT_ASSERT(!value.IsValueObsolete(time));
        auto avg = value.GetValue();
        UNIT_ASSERT_C(avg == 60, avg);
        value.Set(avg, time);
        auto avg2 = value.GetValue();
        UNIT_ASSERT_C(avg2 == avg, avg2);
        time += TDuration::Minutes(1);
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Minutes(1);
        UNIT_ASSERT(!value.IsValueObsolete(time));
        time += TDuration::Minutes(1);
        UNIT_ASSERT(value.IsValueObsolete(time));
    }

    Y_UNIT_TEST(CpuUsageIsSumOfDecayingComponents) {
        TCpuUsage cpu;
        TInstant time = TInstant::Seconds(1);

        cpu.Increment(0, time);
        UNIT_ASSERT(!cpu.IsValueReady());

        time += TDuration::Seconds(15);
        cpu.Increment(3'000'000, false, time);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithKeys(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithoutKeys(), 200'000);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValue(), 200'000);

        time += TDuration::Seconds(15);
        cpu.Increment(9'000'000, true, time);
        UNIT_ASSERT(cpu.IsValueReady());
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithKeys(), 600'000);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithoutKeys(), 50'000);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValue(), 650'000);

        time += TDuration::Seconds(15);
        cpu.Increment(0, time);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithKeys(), 150'000);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithoutKeys(), 12'500);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValue(), 162'500);
    }

    Y_UNIT_TEST(CpuUsageWithoutKeys) {
        TCpuUsage cpu;
        TInstant time = TInstant::Seconds(1);

        cpu.Increment(0, time);
        time += TDuration::Seconds(15);
        cpu.Increment(3'000'000, time);

        UNIT_ASSERT(cpu.IsValueReady());
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithKeys(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithoutKeys(), 200'000);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValue(), 200'000);
    }

    Y_UNIT_TEST(CpuUsageReset) {
        TCpuUsage cpu;
        TInstant time = TInstant::Seconds(1);

        cpu.Increment(0, time);
        time += TDuration::Seconds(15);
        cpu.Increment(3'000'000, true, time);
        time += TDuration::Seconds(5);
        cpu.Increment(1'500'000, time);
        time += TDuration::Seconds(1);
        cpu.Increment(1'500'000, true, time);

        cpu.Set(0, time);
        UNIT_ASSERT(!cpu.IsValueReady());
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithKeys(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithoutKeys(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValue(), 0);
        UNIT_ASSERT(!cpu.IsValueObsolete(time + TDuration::Seconds(30)));
        UNIT_ASSERT(cpu.IsValueObsolete(time + TDuration::Seconds(31)));

        time += TDuration::Seconds(14);
        cpu.Increment(0, time);
        UNIT_ASSERT(!cpu.IsValueReady());
        time += TDuration::Seconds(1);
        cpu.Increment(3'000'000, time);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithKeys(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValueWithoutKeys(), 200'000);
        UNIT_ASSERT_VALUES_EQUAL(cpu.GetValue(), 200'000);
    }

    Y_UNIT_TEST(MaximumValue1) {
        TMaximumValueVariableWindowUI64 maximum;
        TInstant time = TInstant::Now();

        maximum.SetWindowSize(TDuration::MilliSeconds(60000));
        maximum.SetValue(90, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(100, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(80, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(70, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(50, time);

        // +12 seconds
        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);

        // +24 seconds
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);

        // +36 seconds
        time += TDuration::Seconds(2);
        maximum.SetValue(80, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);

        // +48 seconds
        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);

        // +60 seconds
        time += TDuration::Seconds(2);
        maximum.SetValue(60, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 80);
    }

    Y_UNIT_TEST(MaximumValue2) {
        TMaximumValueVariableWindowUI64 maximum;
        TInstant time = TInstant::Now();

        maximum.SetWindowSize(TDuration::MilliSeconds(60000));
        maximum.SetValue(100, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        // +12 seconds
        time += TDuration::Seconds(12);
        maximum.SetValue(60, time);

        // +24 seconds
        time += TDuration::Seconds(12);
        maximum.SetValue(60, time);

        // +36 seconds
        time += TDuration::Seconds(12);
        maximum.SetValue(80, time);

        // +48 seconds
        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        time += TDuration::Seconds(12);
        maximum.SetValue(60, time);

        // +60 seconds
        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        // +72 seconds
        time += TDuration::Seconds(12);
        maximum.SetValue(60, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 80);
    }

    void Dump(const TMaximumValueVariableWindowUI64& m) {
        Cerr << "[";
        for (auto it = m.GetValues().begin(); it != m.GetValues().end(); ++it) {
            if (it != m.GetValues().begin()) {
                Cerr << ",";
            }
            Cerr << *it;
        }
        Cerr << "]" << Endl;
    }

    Y_UNIT_TEST(MaximumValue3) {
        TMaximumValueVariableWindowUI64 maximum;
        TInstant time = TInstant::Now();

        maximum.SetWindowSize(TDuration::MilliSeconds(60000));
        maximum.SetValue(100, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        // +30 seconds
        time += TDuration::Seconds(30);
        maximum.SetValue(80, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        // +60 seconds
        time += TDuration::Seconds(30);
        maximum.SetValue(60, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 80);

        // +90 seconds
        time += TDuration::Seconds(30);
        maximum.SetValue(40, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 60);

        // +120 seconds
        time += TDuration::Seconds(30);
        maximum.SetValue(20, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 40);
    }

    Y_UNIT_TEST(MaximumValue4) {
        TMaximumValueVariableWindowUI64 maximum;
        TInstant time = TInstant::Now();

        maximum.SetWindowSize(TDuration::MilliSeconds(60000));
        maximum.SetValue(100, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 100);

        // +120 seconds
        time += TDuration::Seconds(120);
        maximum.SetValue(80, time);

        UNIT_ASSERT_VALUES_EQUAL(maximum.GetValue(), 80);
    }
}

}
}
