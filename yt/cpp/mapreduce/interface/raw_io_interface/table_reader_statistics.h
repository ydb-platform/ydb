#pragma once

#include <util/datetime/base.h>
#include <util/generic/maybe.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

struct TTableReaderStatistics
{
    struct TDataReadTiming
    {
        TDuration ReadTime;
        TDuration WaitTime;
        TDuration IdleTime;

        bool operator==(const TDataReadTiming&) const = default;
    };

    struct TClientTiming
    {
        TDuration TotalTime;
        TMaybe<TDataReadTiming> DataReadTiming;

        bool operator==(const TClientTiming&) const = default;
    };

    struct TRemoteTiming
    {
        TDuration TotalTime;
        TMaybe<TDuration> MasterFetchTime;
        TMaybe<TDataReadTiming> DataReadTiming;
        TDuration EncodeTime;
        TDuration WriteStallTime;
        TDuration WindowDrainedTime;

        bool operator==(const TRemoteTiming&) const = default;
    };

    /// Timing for one stream or a sum across streams.
    struct TTiming
    {
        TMaybe<TClientTiming> Client;
        TMaybe<TRemoteTiming> Remote;

        TTiming& operator+=(const TTiming& other);
        bool operator==(const TTiming&) const = default;
    };

    /// Elapsed since the first read attempt, including backoff and caller idle time.
    TDuration TotalTime;
    /// Time actually spent sleeping between SDK read attempts.
    TDuration RetryTime;
    /// Includes attempts that failed before the stream opened.
    i64 AttemptCount = 0;
    /// Sum of the latest observed values from each attempt.
    /// A field stays absent if no contributing attempt supplied it.
    /// The last proxy snapshot received can precede the end of the attempt.
    TTiming Accumulated;

    bool operator==(const TTableReaderStatistics&) const = default;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
