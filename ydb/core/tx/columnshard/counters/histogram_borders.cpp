#include "histogram_borders.h"

#include <util/generic/size_literals.h>
#include <util/string/cast.h>

namespace NKikimr::NColumnShard {
const std::map<i64, TString> THistorgamBorders::BytesBorders = [] {
    std::map<i64, TString> map;
    map[0] = "0";
    ui64 base = 1024;
    for (auto i = 0; i < 30; i++, base *= 2) {
        if (base >= 1024 * 1024 * 1024) {
            map[base] = ToString(base / 1024 / 1024 / 1024) + "Gb";
        } else if (base >= 1024 * 1024) {
            map[base] = ToString(base / 1024 / 1024) + "Mb";
        } else {
            map[base] = ToString(base / 1024) + "Kb";
        }
    }
    return map;
}();

const std::map<i64, TString> THistorgamBorders::TimeBordersMicroseconds = [] {
    std::map<i64, TString> map;
    map[0] = "0";
    ui64 base = 1;
    for (auto i = 0; i < 9; i++, base *= 10) {
        if (base >= 1'000'000) {
            map[base] = ToString(base / 1'000'000) + "s";
        } else if (base >= 1'000) {
            map[base] = ToString(base / 1'000) + "ms";
        } else {
            map[base] = ToString(base) + "us";
        }
    }
    return map;
}();

const std::set<i64> THistorgamBorders::PortionRecordBorders = { 0, 2500, 5000, 7500, 9000, 10000, 20000, 40000, 80000, 160000, 320000, 640000,
    1024000 };
const std::set<i64> THistorgamBorders::PortionWidthBorders = [] {
    std::set<i64> result{ 0 };
    for (auto i = 1ULL; i <= 1'000'000ULL; i *= 10) {
        for (auto j = 1; j < 10; j++) {
            result.insert(i * j);
        }
    }
    return result;
}();

NMonitoring::IHistogramCollectorPtr THistorgamBorders::TaskCountHistogram() {
    NMonitoring::TBucketBounds bounds;
    for (ui32 i = 1; i <= 8; ++i) {
        bounds.push_back(i);
    }
    // Every base is a power of two, so its 1.25 and 1.5 are whole numbers too.
    for (ui64 base = 8; base < 16384; base *= 2) {
        bounds.push_back(double(base + base / 4));
        bounds.push_back(double(base + base / 2));
        bounds.push_back(double(base * 2));
    }
    return NMonitoring::ExplicitHistogram(bounds);
}

NMonitoring::IHistogramCollectorPtr THistorgamBorders::TaskBytesHistogram() {
    NMonitoring::TBucketBounds bounds;
    for (ui64 base = 1_MB; base <= 32_GB; base *= 2) {
        bounds.push_back(double(base));
        bounds.push_back(double(base + base / 4));
        bounds.push_back(double(base + base / 2));
    }
    return NMonitoring::ExplicitHistogram(bounds);
}

}   // namespace NKikimr::NColumnShard
