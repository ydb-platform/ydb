#pragma once

#include "target_topic.h"

#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/fwd.h>

namespace NKikimr::NReplication::NController {

class TTargetCdcTopic: public TTargetTopic {
    using TBase = TTargetTopic;

public:
    struct TConfig: public TConfigBase {
        TConfig(const TString& srcPath, const TString& dstPath, const NKikimrReplicationController::TCdcTarget& cdc)
            : TConfigBase(ETargetKind::CdcTopic, srcPath, dstPath)
            , Cdc(cdc)
        {}

        NKikimrReplicationController::TCdcTarget Cdc;
    };

    bool IsPrepared() const;
    void ApplyDstCreateResult(const TPathId& dstPathId, const NKikimrReplicationController::TCdcTarget& created);

    static TTargetCdcTopic* Cast(TReplication::ITarget* target);
    static const TTargetCdcTopic* Cast(const TReplication::ITarget* target);
    static bool IsUserStream(const NYdb::NTable::TChangefeedDescription& stream);
    static bool IsUserStream(const Ydb::Table::ChangefeedDescription& stream);

    TTargetCdcTopic(TReplication* replication, ui64 id, const IConfig::TPtr& config);

    NKikimrReplicationController::TCdcTarget& GetCdc();
    const NKikimrReplicationController::TCdcTarget& GetCdc() const;
    bool FinishAfterDetach();
    bool ActivateOnDetach() const;
    bool PrepareForceDone(const TActorContext& ctx);
    bool PrepareDirectDrop();
    bool FinishAbsentStream(const TActorContext& ctx);
    bool OnDstAltered(const TActorContext& ctx);
    bool IsExpectedDstCreator(const TActorId& actor) const override;
    void Progress(const TActorContext& ctx) override;
    void Shutdown(const TActorContext& ctx) override;

private:
    bool CanDetachWithoutStream() const override;
    IActor* MakeDstCreator(const TActorContext& ctx) const override;
    IActor* MakeStreamRemover(const TActorContext& ctx) const override;

    NKikimrReplicationController::TCdcTarget Cdc;
    TActorId HandoffActor;
};

}
