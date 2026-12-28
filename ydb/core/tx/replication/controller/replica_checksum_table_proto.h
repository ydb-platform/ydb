#pragma once

#include "replica_checksum_table.h"

namespace NKikimrChangeExchange {
class TCdcChecksumMetadata;
class TCdcChecksumResult;
}   // namespace NKikimrChangeExchange

namespace NKikimr::NReplication::NController {

class TReplicaChecksumTableProtoConverter {
public:
    static TReplicaChecksumMetadata ParseMetadata(const NKikimrChangeExchange::TCdcChecksumMetadata& record);
    static TReplicaChecksumSourceResult ParseSourceResult(const NKikimrChangeExchange::TCdcChecksumResult& record);

    static TString SerializeCheck(const TReplicaChecksumTable& check);
    static TString SerializeComparison(const TReplicaChecksumTable& check);
    static TReplicaChecksumTable RestoreCheck(TRowVersion version, const TString& data);
    static TReplicaChecksumTable RestoreComparison(TRowVersion version, const TString& data);
};

}   // namespace NKikimr::NReplication::NController
