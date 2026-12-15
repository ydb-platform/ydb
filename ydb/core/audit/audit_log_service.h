#pragma once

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
    struct TEnvelope {
        std::function<TString(TStringBuf)> Apply;
        size_t Overhead = 0; // Encoded envelope with an empty message, without the trailing newline.
    };

    virtual ~ILimitedAuditLogBackend() = default;
    virtual size_t MaxRecordBytes() const = 0;
    virtual TEnvelope GetJsonEnvelope() const = 0;
    virtual void WriteDeferred(size_t size, std::function<TString(size_t)> format) = 0;
};

std::unique_ptr<NActors::IActor> CreateAuditWriter(TAuditLogBackends&& logBackends);

}   // namespace NKikimr::NAudit
