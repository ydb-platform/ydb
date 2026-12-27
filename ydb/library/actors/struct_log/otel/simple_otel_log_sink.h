#pragma once

#include "base_otel_log_sink.h"

namespace NActors::NStructuredLog {

/// OTLP log sink that encodes the full log line in the record body (no per-field OTEL attributes).
class TSimpleOtelLogSink : public TBaseOtelLogSink {
public:
    explicit TSimpleOtelLogSink(TBaseOtelLogSink::TOtelSettings settings);

    static TStringBuf GetSinkSourceName() {
        return "full";
    }

    static TStringBuf GetSinkDestinationName() {
        return "simple-otel";
    }
protected:
    void FillLogRecordAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs,
        const TLogMessage& message) override;
    void FillScopeAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs) override;
    void FillResourceAttributes(
        google::protobuf::RepeatedPtrField<otel_common_v1::KeyValue>& attrs) override;
};

}  // namespace NActors::NStructuredLog