#pragma once

#include "audit_log_item_builder.h"

#include <util/generic/fwd.h>

#include <ydb/library/actors/core/actorid.h>
#include <ydb/core/protos/config.pb.h>

#include <functional>
#include <memory>

class TLogBackend;

namespace NActors {
    class IActor;
}

namespace NKikimr::NAudit {

inline NActors::TActorId MakeAuditServiceID() {
    return NActors::TActorId(0, TStringBuf("YDB_AUDIT"));
}

using TAuditLogBackends = TMap<NKikimrConfig::TAuditConfig::EFormat, TVector<THolder<TLogBackend>>>;

// The transport owns the encoder and may have to format a queued record
// after the audit writer has been destroyed.
class ILimitedAuditLogBackend {
public:
    using TFormatter = std::function<TString(TStringBuf source, size_t size, size_t limit)>;

    struct TEnvelope {
        std::function<TString(TStringBuf)> Apply;
        size_t Overhead = 0; // Encoded envelope with an empty message, without the trailing newline.
    };

    virtual ~ILimitedAuditLogBackend() = default;
    virtual size_t MaxRecordBytes() const = 0;
    virtual TEnvelope GetJsonEnvelope() const = 0;
    virtual void WriteDeferred(size_t size, TString source, std::shared_ptr<const TFormatter> formatter) = 0;

    void WriteLogin(TAuditLogItemBuilder build, TInstant time, TAuditLogParts parts, TStringBuf rendered);

private:
    // Each backend belongs to one format of a single audit writer.
    std::shared_ptr<const TFormatter> LoginFormatter;
};

std::unique_ptr<NActors::IActor> CreateAuditWriter(TAuditLogBackends&& logBackends);

}   // namespace NKikimr::NAudit
