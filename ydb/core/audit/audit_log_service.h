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
    virtual ~ILimitedAuditLogBackend() = default;
    virtual size_t MaxRecordBytes() const = 0;
    virtual std::function<TString(TString)> MakePayloadEncoder() const = 0;
    virtual void WriteDeferred(size_t size, std::function<TString(size_t)> format) = 0;
};

std::unique_ptr<NActors::IActor> CreateAuditWriter(TAuditLogBackends&& logBackends);

}   // namespace NKikimr::NAudit
