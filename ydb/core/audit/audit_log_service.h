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

// A bounded destination can reject an oversized record before enqueueing any data.
// The writer can then reformat just that copy with shorter field values.
class ILimitedAuditLogBackend {
public:
    virtual ~ILimitedAuditLogBackend() = default;
    virtual size_t MaxRecordBytes() const = 0;
    virtual bool TryWriteData(const TLogRecord& record) = 0;
};

std::unique_ptr<NActors::IActor> CreateAuditWriter(TAuditLogBackends&& logBackends);

}   // namespace NKikimr::NAudit
