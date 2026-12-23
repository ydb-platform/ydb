#pragma once

#include <util/datetime/base.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>

#include <optional>

namespace NKikimrSchemeOp {
    class TPersQueueGroupDescription;
}

namespace NKikimr::NReplication::NTestHelpers {

template <bool UseDatabase> class TEnv;

std::optional<TDuration> DescribeTopicLag(TEnv<true>& env, const TString& replication, const TString& target,
    bool includeStats = true);

struct TTestTopicDescription {
    TString Name;

    void SerializeTo(NKikimrSchemeOp::TPersQueueGroupDescription& proto) const;
};

THolder<NKikimrSchemeOp::TPersQueueGroupDescription> MakeTopicDescription(const TTestTopicDescription& desc);

}
