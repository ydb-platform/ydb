#pragma once

#include <functional>

#include <library/cpp/monlib/encode/encoder.h>
#include <library/cpp/monlib/encode/format.h>

#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/generic/yexception.h>


namespace NMonitoring {

    class TPrometheusDecodeException: public yexception {
    };

    enum class EPrometheusDecodeMode {
        DEFAULT,
        RAW
    };

    struct TPrometheusDecodeSettings {
        static constexpr char PROCESS_START_TIME_METRIC[] = "process_start_time_seconds";

        EPrometheusDecodeMode Mode{EPrometheusDecodeMode::DEFAULT};
        /*
         * Mangles the label that is equal to metricNameLabel. The
         * new name must be not equal to any already present in the
         * metric sample.
         */
        std::function<TString(TStringBuf)> NameMangler{};

        // When set in non-RAW mode, report the earliest valid value of the named
        // metric as the stream start time. Reporting is disabled by default.
        TMaybe<TString> CommonStartTimeMetricName{};
    };

    IMetricEncoderPtr EncoderPrometheus(IOutputStream* out, TStringBuf metricNameLabel = "sensor");

    void DecodePrometheus(TStringBuf data, IMetricConsumer* c, TStringBuf metricNameLabel = "sensor", const TPrometheusDecodeSettings& settings = TPrometheusDecodeSettings{});

}
