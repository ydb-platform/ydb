#pragma once

#include <util/generic/fwd.h>

#include <ydb/library/actors/core/actorid.h>
#include <ydb/core/protos/config.pb.h>

#include <memory>

class TLogBackend;
struct TLogRecord;

namespace NActors {
    class IActor;
}

namespace NKikimr::NAudit {

inline NActors::TActorId MakeAuditServiceID() {
    return NActors::TActorId(0, TStringBuf("YDB_AUDIT"));
}

using TAuditLogBackends = TMap<NKikimrConfig::TAuditConfig::EFormat, TVector<THolder<TLogBackend>>>;

// Only the bounded destination needs a shorter copy. Keep the smallest payload
// the sender accepts if no variant fits the estimated transport budget.
class ILimitedAuditLogBackend {
public:
    virtual ~ILimitedAuditLogBackend() = default;
    virtual size_t MaxRecordBytes() const = 0;
    virtual bool TryWriteData(const TLogRecord& record, TString& fallback) = 0;
    virtual void WritePrepared(const TLogRecord& record) = 0;
};

std::unique_ptr<NActors::IActor> CreateAuditWriter(TAuditLogBackends&& logBackends);

}   // namespace NKikimr::NAudit
