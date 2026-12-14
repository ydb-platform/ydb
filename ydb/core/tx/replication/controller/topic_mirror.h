#pragma once

#include <util/generic/string.h>

#include <memory>

namespace NKikimrPQ {
    class TMirrorPartitionConfig;
    class TTopicSplitBootstrap;
}

namespace NKikimrSchemeOp {
    class TPersQueueGroupDescription;
}

namespace NKikimrReplication {
    class TConnectionParams;
}

namespace NYdb::inline Dev::NTopic {
    class TTopicDescription;
}

namespace Ydb::Topic {
    class CreateTopicRequest;
}

namespace NKikimr::NReplication::NController {

Ydb::Topic::CreateTopicRequest BuildTopicMirrorRequest(const NYdb::NTopic::TTopicDescription& description,
    const TString& consumer);

bool CheckTopicSwitchoverGraph(const NYdb::NTopic::TTopicDescription& source,
    const NYdb::NTopic::TTopicDescription& destination, TString& error);

bool IsTopicSplitBootstrapEnabled();
bool IsSplitBootstrapRoot(const NKikimrSchemeOp::TPersQueueGroupDescription& topic);
bool HasTopicSplitHistory(const NYdb::NTopic::TTopicDescription& description);

// The plan also captures the inactive parents' stable end offsets.
TString BuildTopicSplitBootstrap(const NYdb::NTopic::TTopicDescription& description,
    NKikimrPQ::TTopicSplitBootstrap* plan = nullptr);

struct TTopicMirrorSettings {
    std::unique_ptr<NKikimrPQ::TMirrorPartitionConfig> Config;
    TString Error;

    TTopicMirrorSettings();
    TTopicMirrorSettings(TTopicMirrorSettings&&) noexcept;
    ~TTopicMirrorSettings();
    TTopicMirrorSettings(const NKikimrReplication::TConnectionParams& params,
        const TString& srcPath, const TString& consumer);
};

}
