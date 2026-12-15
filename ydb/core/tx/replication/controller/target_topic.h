#pragma once

#include "target_with_stream.h"

namespace NKikimr::NReplication::NController {

class TTargetTopic: public TTargetWithStream {
public:
    struct TTopicConfig: public TConfigBase {
        TTopicConfig(const TString& srcPath, const TString& dstPath)
            : TConfigBase(ETargetKind::Topic, srcPath, dstPath)
        {}
    };

    explicit TTargetTopic(TReplication* replication, ui64 id, const IConfig::TPtr& config);

    TString BuildStreamConsumerName() const override;

    // The destination mirrors the source through PQ: no ownership mark, no workers.
    bool HasOwnershipMark() const override { return false; }
    bool RunsWorkers() const override { return false; }
    bool CreatesDstWhilePaused() const override { return false; }
    bool CleansDstBeforeStream() const override { return true; }

protected:
    TString BuildStreamPath() const override;
    IActor* CreateWorkerRegistar(const TActorContext& ctx) const override;
};

}
