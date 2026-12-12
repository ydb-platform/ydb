#pragma once

#include "base_otel_log_sink.h"

namespace NActors::NStructuredLog {

/// OTLP log sink with structured fields mapped to log record attributes.
class TFullOtelLogSink : public TBaseOtelLogSink {
public:
    explicit TFullOtelLogSink(TBaseOtelLogSink::TOtelSettings settings, TString logType = "debug");

    static TStringBuf GetSinkSourceName() {
        return "full";
    }

    static TStringBuf GetSinkDestinationName() {
        return "full-otel";
    }

protected:
    void FillLogRecordAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs,
        const TLogMessage& message) override;
    void FillScopeAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs) override;
    void FillResourceAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs) override;

    const TString LogType;
};

}  // namespace NActors::NStructuredLog
