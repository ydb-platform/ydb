#pragma once

#include <library/cpp/monlib/encode/encoder.h>
#include <library/cpp/monlib/encode/format.h>
#include <library/cpp/monlib/encode/process_start_time.h>

class IOutputStream;

namespace NMonitoring {

    enum class ECommonDataParsingStrategy {
        AsIs,
        /// Requires a single metrics or sensors array in the document.
        CutMetricsArrayUnchecked,
        CutMetricsArrayValidated,
    };

    class TJsonEncodeError: public yexception {
    };

    class TJsonDecodeError: public yexception {
    };

    IMetricEncoderPtr EncoderJson(IOutputStream* out, int indentation = 0);
    IMetricEncoderPtr EncoderJsonWithStartTime(
        IOutputStream* out, int indentation = 0, ui32 defaultCommonStartTimeSeconds = GetProcessStartTimeSeconds());

    /// Buffered encoder will merge series with same labels into one.
    IMetricEncoderPtr BufferedEncoderJson(IOutputStream* out, int indentation = 0);
    IMetricEncoderPtr BufferedEncoderJsonWithStartTime(
        IOutputStream* out, int indentation = 0, ui32 defaultCommonStartTimeSeconds = GetProcessStartTimeSeconds());

    IMetricEncoderPtr EncoderCloudJson(IOutputStream* out,
                                       int indentation = 0,
                                       TStringBuf metricNameLabel = "name");

    IMetricEncoderPtr BufferedEncoderCloudJson(IOutputStream* out,
                                               int indentation = 0,
                                               TStringBuf metricNameLabel = "name");

    void DecodeJson(TStringBuf data, IMetricConsumer* c, TStringBuf metricNameLabel = "name");

    /// When the first pass skips metrics, the consumer can receive some metrics before a later decoding error.
    void DecodeJsonWithStrategy(
        TStringBuf data,
        IMetricConsumer* c,
        TStringBuf metricNameLabel,
        ECommonDataParsingStrategy commonDataParsingStrategy);

} // namespace NMonitoring
