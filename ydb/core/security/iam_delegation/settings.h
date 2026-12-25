#pragma once

#include <ydb/core/protos/auth.pb.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NKikimrReplication {
    class TReplicationDefaults;
}

namespace NKikimr::NIamDelegation {

struct TIamDelegationSettings {
    NKikimrProto::TIamDelegationConfig Config;

    static constexpr char ReferrerType[] = "ydb.secret";
    static constexpr TDuration RequestTimeout = TDuration::Seconds(10);
    static constexpr TDuration OperationPollInterval = TDuration::Seconds(1);
    static constexpr TDuration OperationPollTimeout = TDuration::Seconds(60);
    static constexpr TDuration RequestRetryTimeout = TDuration::Minutes(1);

    static TIamDelegationSettings FromConfig(const NKikimrProto::TIamDelegationConfig& iamConfig);

    static TIamDelegationSettings FromConfig(const NKikimrProto::TIamDelegationConfig& iamConfig, const NKikimrReplication::TReplicationDefaults& replicationDefaults);

    TString ValidateForDelegation() const;
};

}
