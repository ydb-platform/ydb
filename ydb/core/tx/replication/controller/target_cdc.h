#pragma once

#include "target_topic.h"

#include <memory>

namespace NKikimrReplicationController {
    class TCdcTarget;
}

namespace Ydb::Table {
    class ChangefeedDescription;
}

namespace NKikimr::NReplication::NController {

enum class ECdcCreateFailure;

class TTargetCdcTopic: public TTargetTopic {
    using TBase = TTargetTopic;

public:
    static IConfig::TPtr MakeConfig(const TString& srcPath, const TString& dstPath,
        const NKikimrReplicationController::TCdcTarget& cdc);

    bool IsPrepared() const;
    void SaveCreateIntent(const NKikimrReplicationController::TCdcTarget& prepared);
    void CompleteCreate(const TPathId& topicPathId, const TPathId& streamPathId);

    static TTargetCdcTopic* Cast(TReplication::ITarget* target);
    static const TTargetCdcTopic* Cast(const TReplication::ITarget* target);
    static bool IsUserStream(const Ydb::Table::ChangefeedDescription& stream);
    static bool CanMirror(const Ydb::Table::ChangefeedDescription& stream);

    TTargetCdcTopic(TReplication* replication, ui64 id, const IConfig::TPtr& config);
    ~TTargetCdcTopic() override;

    NKikimrReplicationController::TCdcTarget& GetCdc();
    const NKikimrReplicationController::TCdcTarget& GetCdc() const;
    bool FinishPrepared();
    bool ActivateOnDetach() const;
    bool PrepareForceDone(const TActorContext& ctx);
    bool PrepareDropDuringCreation(bool cascade, bool abandonSource, const TActorContext& ctx);
    bool PrepareDirectDrop();
    bool KeepCreateDuringAlter(const TActorContext& ctx);
    bool HandleCreateFailure(ECdcCreateFailure failure, const TActorContext& ctx);
    bool OnDstAltered(const TActorContext& ctx);
    bool IsExpectedDstCreator(const TActorId& actor) const override;
    void Progress(const TActorContext& ctx) override;
    void Shutdown(const TActorContext& ctx) override;

private:
    struct TConfig;

    void Finish();
    void PrepareImportPromotion();
    bool CanDetachWithoutStream() const override;
    IActor* MakeDstCreator(const TActorContext& ctx, bool probeOnly) const override;
    IActor* MakeStreamRemover(const TActorContext& ctx) const override;

    std::unique_ptr<NKikimrReplicationController::TCdcTarget> Cdc;
    TActorId HandoffActor;
};

}
