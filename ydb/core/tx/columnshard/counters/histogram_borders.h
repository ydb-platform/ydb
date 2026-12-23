#pragma once

#include <library/cpp/monlib/metrics/histogram_collector.h>
#include <util/generic/fwd.h>
#include <util/system/types.h>

#include <map>
#include <set>

namespace NKikimr::NColumnShard {
struct THistorgamBorders {
    static const std::map<i64, TString> BytesBorders;

    static const std::map<i64, TString> TimeBordersMicroseconds;

    static const std::set<i64> PortionRecordBorders;

    static const std::set<i64> PortionWidthBorders;

    /// Bounds at 1, 1.25 and 1.5 times each power of two. The monitoring system interpolates a percentile linearly inside
    /// a bucket, so with power-of-two buckets tasks of 1000 portions would show a median of 768; here a reading between
    /// the first and the last bound is within about 25% of the value, and the counts up to 8 have a bucket each.
    static NMonitoring::IHistogramCollectorPtr TaskCountHistogram();   // 1 .. 8, 10, 12, 16 .. 16384, +inf
    static NMonitoring::IHistogramCollectorPtr TaskBytesHistogram();   // 1 MiB .. 48 GiB, +inf
};
}   // namespace NKikimr::NColumnShard
