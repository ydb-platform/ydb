#include "controller_impl.h"

#include <ydb/public/sdk/cpp/src/library/persqueue/topic_parser_public/topic_parser.h>

#include <util/generic/guid.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxAssignStreamName: public TTxBase {
    TEvPrivate::TEvAssignStreamName::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxAssignStreamName(TController* self, TEvPrivate::TEvAssignStreamName::TPtr& ev)
        : TTxBase("TxAssignStreamName", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ASSIGN_STREAM_NAME;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        const auto rid = Ev->Get()->ReplicationId;
        const auto tid = Ev->Get()->TargetId;

        Replication = Self->Find(rid);
        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication",
                {"rid", rid});
            return true;
        }

        auto* target = Replication->FindTarget(tid);
        if (!target) {
            YDB_LOG_WARN_CTX(ctx, "Unknown target",
                {"rid", rid},
                {"tid", tid});
            return true;
        }

        if (!target->GetStreamName().empty()) {
            YDB_LOG_WARN_CTX(ctx, "Stream name already assigned",
                {"rid", rid},
                {"tid", tid});
            return true;
        }

        // For a topic target the source stream is the replication consumer.
        // Keep both persisted names identical for describe and source cleanup.
        const auto& config = Replication->GetConfig();
        target->SetStreamName(target->GetKind() == TReplication::ETargetKind::Topic && config.HasConsumerName()
            ? TString(NPersQueue::ConvertNewConsumerName(config.GetConsumerName())) : CreateGuidAsString());

        target->SetStreamConsumerName(target->BuildStreamConsumerName());

        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::SrcStreams>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::SrcStreams::Name>(target->GetStreamName()),
            NIceDb::TUpdate<Schema::SrcStreams::ConsumerName>(target->GetStreamConsumerName())
        );

        YDB_LOG_NOTICE_CTX(ctx, "Stream name assigned",
            {"rid", rid},
            {"tid", tid},
            {"name", target->GetStreamName()});

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
        }
    }

}; // TTxAssignStreamName

void TController::RunTxAssignStreamName(TEvPrivate::TEvAssignStreamName::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxAssignStreamName(this, ev), ctx);
}

}
