#include "schemeshard_describe_scheme_result.h"
#include "schemeshard_impl.h"
#include "schemeshard_path_describer.h"

#include <ydb/core/tx/sequenceproxy/public/events.h>
#include <ydb/library/actors/core/log.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/stream/format.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

using namespace NTabletFlatExecutor;

namespace {

struct TSequenceReadInfo {
    TString Database;
    TVector<int> DescriptionIndexes;
};

struct TDescribeRequestContext {
    bool UseLiveSequenceState = false;
    TIntrusivePtr<NACLib::TUserToken> UserToken;
};

TDescribeRequestContext ExtractRequestContext(NKikimrSchemeOp::TDescribePath& record) {
    TDescribeRequestContext result;
    result.UseLiveSequenceState = record.GetUseLiveSequenceState();
    record.ClearUseLiveSequenceState();

    if (record.HasUserToken()) {
        TString serializedToken = record.GetUserToken();
        record.ClearUserToken();
        if (!serializedToken.empty()) {
            result.UserToken = new NACLib::TUserToken(serializedToken);
        }
    }

    return result;
}

class TDescribeSequenceValuesActor : public TActorBootstrapped<TDescribeSequenceValuesActor> {
public:
    TDescribeSequenceValuesActor(
            const TActorId& sender,
            ui64 cookie,
            THashMap<TPathId, TSequenceReadInfo>&& paths,
            TIntrusivePtr<NACLib::TUserToken> userToken,
            THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>&& result)
        : Sender(sender)
        , Cookie(cookie)
        , Result(std::move(result))
        , PendingPaths(std::move(paths))
        , UserToken(std::move(userToken))
    {
    }

    void Bootstrap() {
        if (PendingPaths.empty()) {
            return ReplyAndDie();
        }

        Become(&TThis::StateWork);
        Schedule(TDuration::Minutes(1), new TEvents::TEvWakeup());
        for (const auto& [pathId, info] : PendingPaths) {
            auto request = MakeHolder<NSequenceProxy::TEvSequenceProxy::TEvGetSequence>(
                info.Database, pathId);
            request->UserToken = UserToken;
            Send(NSequenceProxy::MakeSequenceProxyServiceID(),
                request.Release(),
                IEventHandle::FlagTrackDelivery);
        }
    }

private:
    void StateWork(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult, Handle);
            HFunc(TEvents::TEvUndelivered, Handle);
            HFunc(TEvents::TEvWakeup, Handle);
        }
    }

    static bool Matches(
            const NKikimrSchemeOp::TSequenceDescription& description,
            const NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult& state)
    {
        const bool cacheMatches = description.GetCache() == state.Cache
            || (description.GetCache() == 0 && state.Cache == 1);

        return description.GetMinValue() == state.MinValue
            && description.GetMaxValue() == state.MaxValue
            && description.GetStartValue() == state.StartValue
            && cacheMatches
            && description.GetIncrement() == state.Increment
            && description.GetCycle() == state.Cycle;
    }

    void Handle(TEvents::TEvUndelivered::TPtr&, const TActorContext&) {
        FailAndDie("Sequence proxy is unavailable");
    }

    void Handle(TEvents::TEvWakeup::TPtr&, const TActorContext&) {
        FailAndDie("Sequence describe timed out");
    }

    void Handle(
            NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult::TPtr& ev,
            const TActorContext&)
    {
        const auto* state = ev->Get();
        if (state->Status != Ydb::StatusIds::SUCCESS) {
            const auto status = state->Status == Ydb::StatusIds::UNAUTHORIZED
                ? NKikimrScheme::StatusAccessDenied
                : NKikimrScheme::StatusNotAvailable;
            return FailAndDie(state->Issues.ToString(), status);
        }

        auto pathIt = PendingPaths.find(state->PathId);
        if (pathIt == PendingPaths.end()) {
            return FailAndDie(TStringBuilder()
                << "Unexpected sequence result for path id " << state->PathId);
        }

        auto& table = *Result->Record.MutablePathDescription()->MutableTable();
        for (int index : pathIt->second.DescriptionIndexes) {
            const auto& sequence = table.GetSequences(index);
            if (TPathId::FromProto(sequence.GetPathId()) != state->PathId
                    || !Matches(sequence, *state))
            {
                return FailAndDie(TStringBuilder()
                    << "Sequence changed during describe: " << state->PathId);
            }
        }

        for (int index : pathIt->second.DescriptionIndexes) {
            auto* setVal = table.MutableSequences(index)->MutableSetVal();
            setVal->SetNextValue(state->NextValue);
            setVal->SetNextUsed(state->NextUsed);
        }

        PendingPaths.erase(pathIt);

        if (PendingPaths.empty()) {
            ReplyAndDie();
        }
    }

    void FailAndDie(
            const TString& reason,
            NKikimrScheme::EStatus status = NKikimrScheme::StatusNotAvailable)
    {
        Result->Record.SetStatus(status);
        Result->Record.SetReason(reason);
        ReplyAndDie();
    }

    void ReplyAndDie() {
        Send(Sender, Result.Release(), 0, Cookie);
        PassAway();
    }

private:
    const TActorId Sender;
    const ui64 Cookie;
    THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> Result;
    THashMap<TPathId, TSequenceReadInfo> PendingPaths;
    TIntrusivePtr<NACLib::TUserToken> UserToken;
};

} // anonymous namespace

struct TSchemeShard::TTxDescribeScheme : public TSchemeShard::TRwTxBase {
    const TActorId Sender;
    const ui64 Cookie;
    TDescribeRequestContext RequestContext;
    TPathDescriber PathDescriber;

    THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> Result;
    THashMap<TPathId, TSequenceReadInfo> SequencePaths;

    TTxDescribeScheme(TSelf *self, TEvSchemeShard::TEvDescribeScheme::TPtr &ev)
        : TRwTxBase(self)
        , Sender(ev->Sender)
        , Cookie(ev->Cookie)
        , RequestContext(ExtractRequestContext(ev->Get()->Record))
        , PathDescriber(self, std::move(ev->Get()->Record))
    {}

    TTxType GetTxType() const override { return TXTYPE_DESCRIBE_SCHEME; }

    void DoExecute(TTransactionContext& /*txc*/, const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::SCHEMESHARD_DESCRIBE, "TTxDescribeScheme DoExecute",
            {"record", PathDescriber.GetParams().ShortDebugString()},
            {"schemeshard", Self->TabletID()},
        );

        Result = PathDescriber.Describe(ctx);
        SequencePaths.clear();

        const auto& params = PathDescriber.GetParams();
        const auto& record = Result->Record;
        if (record.GetStatus() != NKikimrScheme::StatusSuccess
                || !params.GetOptions().GetReturnSetVal()
                || !RequestContext.UseLiveSequenceState
                || !record.GetPathDescription().HasTable())
        {
            return;
        }

        const auto& sequences = record.GetPathDescription().GetTable().GetSequences();
        for (int index = 0; index < sequences.size(); ++index) {
            const auto& sequence = sequences.Get(index);
            const TPathId sequencePathId = TPathId::FromProto(sequence.GetPathId());
            auto [it, inserted] = SequencePaths.emplace(sequencePathId, TSequenceReadInfo{});
            it->second.DescriptionIndexes.push_back(index);
            if (!inserted) {
                continue;
            }

            const TPath sequencePath = TPath::Init(sequencePathId, Self);
            if (!sequencePath.IsResolved()) {
                Result->Record.SetStatus(NKikimrScheme::StatusNotAvailable);
                Result->Record.SetReason(TStringBuilder()
                    << "Sequence path is unavailable: " << sequencePathId);
                SequencePaths.clear();
                return;
            }

            it->second.Database = sequencePath.GetDomainPathString();
        }
    }

    void DoComplete(const TActorContext &ctx) override {
        const auto& params = PathDescriber.GetParams();

        if (params.HasPathId()) {
            YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::SCHEMESHARD_DESCRIBE, "Tablet describe pathId",
                {"tablet", Self->TabletID()},
                {"pathId", params.GetPathId()},
                {"took", HumanReadable(ExecuteDuration)},
                {"resultStatus", NKikimrScheme::EStatus_Name(Result->Record.GetStatus())},
            );
        } else {
            YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::SCHEMESHARD_DESCRIBE, "Tablet describe path",
                {"tablet", Self->TabletID()},
                {"path", params.GetPath()},
                {"took", HumanReadable(ExecuteDuration)},
                {"resultStatus", NKikimrScheme::EStatus_Name(Result->Record.GetStatus())},
            );
        }

        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::SCHEMESHARD_DESCRIBE, "TTxDescribeScheme DoComplete",
            {"result", FormatDescribeResult(Result->GetRecord())},
            {"schemeshard", Self->TabletID()},
        );

        const auto& record = Result->Record;
        if (record.GetStatus() == NKikimrScheme::StatusSuccess
                && params.GetOptions().GetReturnSetVal()
                && record.GetPathDescription().HasTable()
                && !SequencePaths.empty())
        {
            ctx.Register(new TDescribeSequenceValuesActor(
                Sender,
                Cookie,
                std::move(SequencePaths),
                std::move(RequestContext.UserToken),
                std::move(Result)));
            return;
        }

        ctx.Send(Sender, std::move(Result), 0, Cookie);
    }

};

NTabletFlatExecutor::ITransaction* TSchemeShard::CreateTxDescribeScheme(TEvSchemeShard::TEvDescribeScheme::TPtr &ev) {
    return new TTxDescribeScheme(this, ev);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
