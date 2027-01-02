#include "compile_service.h"

#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/common/common.h>
#include <ydb/core/fq/libs/row_dispatcher/memory/memory_quota.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <yql/essentials/minikql/aligned_page_pool.h>
#include <yql/essentials/public/purecalc/purecalc.h>

#define YDB_LOG_THIS_FILE_COMPONENT ::NKikimrServices::FQ_ROW_DISPATCHER

namespace NFq::NRowDispatcher {

namespace {

NYql::NPureCalc::IProgramFactoryPtr CreateProgramFactory(bool enableLLVM) {
    NYql::NPureCalc::TProgramFactoryOptions options;
    options.SetLLVMSettings(enableLLVM ? "ON" : "OFF");
    return NYql::NPureCalc::MakeProgramFactory(options);
}

}   // anonymous namespace

struct TPurecalcProgramFactories {
    const NYql::NPureCalc::IProgramFactoryPtr WithLLVM = CreateProgramFactory(true);
    const NYql::NPureCalc::IProgramFactoryPtr WithoutLLVM = CreateProgramFactory(false);
};

namespace {

struct TEvPrivate {
    // Event ids
    enum EEv: ui32 {
        EvCompileFinished = EventSpaceBegin(NActors::TEvents::ES_PRIVATE),
        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE)");

    // Events
    struct TEvCompileFinished: public NActors::TEventLocal<TEvCompileFinished, EvCompileFinished> {
        TEvCompileFinished(NActors::TActorId requestActor, ui64 requestId)
            : RequestActor(requestActor)
            , RequestId(requestId)
        {
        }

        const NActors::TActorId RequestActor;
        const ui64 RequestId;
    };
};

class TPurecalcCompileActor: public NActors::TActorBootstrapped<TPurecalcCompileActor> {
public:
    TPurecalcCompileActor(
        NActors::TActorId owner, NYql::NPureCalc::IProgramFactoryPtr factory, TEvRowDispatcher::TEvPurecalcCompileRequest::TPtr request)
        : Owner(owner)
        , Factory(factory)
        , LogPrefix(TStringBuilder() << "TPurecalcCompileActor " << request->Sender << " [id " << request->Cookie << "]: ")
        , Request(std::move(request))
    {
    }

    static constexpr char ActorName[] = "FQ_ROW_DISPATCHER_COMPILE_ACTOR";

    void Bootstrap() {
        Y_DEFER {
            Finish();
        };

        YDB_LOG_TRACE("Started compile request",
            {"logPrefix", LogPrefix});
        IProgramHolder::TPtr programHolder = std::move(Request->Get()->ProgramHolder);

        TStatus status = TStatus::Success();
        try {
            programHolder->CreateProgram(Factory);
        } catch (const NKikimr::TMemoryLimitExceededException& error) {
            status = TStatus::Fail(EStatusId::OVERLOADED, GetMemoryLimitExceededMessage(error, "while preparing a filter"));
        } catch (const NYql::NPureCalc::TMemoryException& error) {
            status = TStatus::Fail(EStatusId::OVERLOADED, GetMemoryLimitExceededMessage(error, "while preparing a filter"));
        } catch (const NYql::NPureCalc::TCompileError& error) {
            status = TStatus::Fail(EStatusId::INTERNAL_ERROR, TStringBuilder() << "Compile issues: " << error.GetIssues())
                         .AddIssue(TStringBuilder() << "Final yql: " << error.GetYql())
                         .AddParentIssue(TStringBuilder() << "Failed to compile purecalc program");
        } catch (...) {
            status = TStatus::Fail(EStatusId::INTERNAL_ERROR,
                TStringBuilder() << "Failed to compile purecalc program, got unexpected exception: " << CurrentExceptionMessage());
        }

        if (status.IsFail()) {
            YDB_LOG_ERROR("Compilation failed",
                {"logPrefix", LogPrefix});
            Send(Request->Sender, new TEvRowDispatcher::TEvPurecalcCompileResponse(status.GetStatus(), status.GetErrorDescription()), 0,
                Request->Cookie);
        } else {
            YDB_LOG_TRACE("Compilation completed",
                {"logPrefix", LogPrefix});
            Send(Request->Sender, new TEvRowDispatcher::TEvPurecalcCompileResponse(std::move(programHolder)), 0, Request->Cookie);
        }
    }

private:
    void Finish() {
        Send(Owner, new TEvPrivate::TEvCompileFinished(Request->Sender, Request->Cookie));
        PassAway();
    }

private:
    const NActors::TActorId Owner;
    const NYql::NPureCalc::IProgramFactoryPtr Factory;
    const TString LogPrefix;

    TEvRowDispatcher::TEvPurecalcCompileRequest::TPtr Request;
};

class TPurecalcCompileService: public NActors::TActor<TPurecalcCompileService> {
    using TBase = NActors::TActor<TPurecalcCompileService>;

    struct TCounters {
        const NMonitoring::TDynamicCounterPtr Counters;

        NMonitoring::TDynamicCounters::TCounterPtr ActiveCompileActors;
        NMonitoring::TDynamicCounters::TCounterPtr CompileQueueSize;

        explicit TCounters(NMonitoring::TDynamicCounterPtr counters)
            : Counters(counters)
        {
            Register();
        }

    private:
        void Register() {
            ActiveCompileActors = Counters->GetCounter("ActiveCompileActors", false);
            CompileQueueSize = Counters->GetCounter("CompileQueueSize", false);
        }
    };

public:
    TPurecalcCompileService(const TRowDispatcherSettings::TCompileServiceSettings& config, NMonitoring::TDynamicCounterPtr counters,
        std::shared_ptr<const TPurecalcProgramFactories> programFactories)
        : TBase(&TPurecalcCompileService::StateFunc)
        , Config(config)
        , InFlightLimit(Config.GetParallelCompilationLimit() ? Config.GetParallelCompilationLimit() : 1)
        , LogPrefix("TPurecalcCompileService: ")
        , ProgramFactories(std::move(programFactories))
        , Counters(counters)
    {
    }

    static constexpr char ActorName[] = "FQ_ROW_DISPATCHER_COMPILE_SERVICE";

    STRICT_STFUNC(StateFunc,
        cFunc(NActors::TEvents::TEvPoison::EventType, PassAway);
        hFunc(TEvRowDispatcher::TEvPurecalcCompileRequest, Handle);
        hFunc(TEvRowDispatcher::TEvPurecalcCompileAbort, Handle)
        hFunc(TEvPrivate::TEvCompileFinished, Handle);
    )

    void PassAway() override {
        Counters.CompileQueueSize->Sub(RequestsQueue.size());
        Counters.ActiveCompileActors->Sub(InFlightCompilations.size());
        // Running compilation actors own their factories and finish independently.
        TBase::PassAway();
    }

    void Handle(TEvRowDispatcher::TEvPurecalcCompileRequest::TPtr& ev) {
        const auto requestActor = ev->Sender;
        const ui64 requestId = ev->Cookie;
        YDB_LOG_TRACE("Add to compile queue new request",
            {"logPrefix", LogPrefix},
            {"requestId", requestId},
            {"requestActor", requestActor});

        // Remove old compile request
        RemoveRequest(requestActor, requestId);

        // Add new request
        RequestsQueue.emplace_back(std::move(ev));
        Y_ENSURE(RequestsIndex.emplace(std::make_pair(requestActor, requestId), --RequestsQueue.end()).second);
        Counters.CompileQueueSize->Inc();

        StartCompilation();
    }

    void Handle(TEvRowDispatcher::TEvPurecalcCompileAbort::TPtr& ev) {
        YDB_LOG_TRACE("Abort compile request",
            {"logPrefix", LogPrefix},
            {"cookie", ev->Cookie},
            {"sender", ev->Sender});

        RemoveRequest(ev->Sender, ev->Cookie);
    }

    void Handle(TEvPrivate::TEvCompileFinished::TPtr& ev) {
        YDB_LOG_TRACE("Compile finished",
            {"logPrefix", LogPrefix},
            {"requestId", ev->Get()->RequestId},
            {"requestActor", ev->Get()->RequestActor});

        InFlightCompilations.erase(ev->Sender);
        Counters.ActiveCompileActors->Dec();

        StartCompilation();
    }

private:
    void RemoveRequest(NActors::TActorId requestActor, ui64 requestId) {
        const auto it = RequestsIndex.find(std::make_pair(requestActor, requestId));
        if (it == RequestsIndex.end()) {
            return;
        }

        RequestsQueue.erase(it->second);
        RequestsIndex.erase(it);
        Counters.CompileQueueSize->Dec();
    }

    void StartCompilation() {
        while (!RequestsQueue.empty() && InFlightCompilations.size() < InFlightLimit) {
            auto request = std::move(RequestsQueue.front());
            RemoveRequest(request->Sender, request->Cookie);

            const auto& factory = request->Get()->Settings.EnabledLLVM ? ProgramFactories->WithLLVM : ProgramFactories->WithoutLLVM;
            const auto compileActor = Register(new TPurecalcCompileActor(SelfId(), factory, std::move(request)));
            Y_ENSURE(InFlightCompilations.emplace(compileActor).second);
            Counters.ActiveCompileActors->Inc();
        }
    }

private:
    const TRowDispatcherSettings::TCompileServiceSettings Config;
    const ui64 InFlightLimit;
    const TString LogPrefix;

    std::list<TEvRowDispatcher::TEvPurecalcCompileRequest::TPtr> RequestsQueue;
    THashMap<std::pair<NActors::TActorId, ui64>, std::list<TEvRowDispatcher::TEvPurecalcCompileRequest::TPtr>::iterator> RequestsIndex;
    std::unordered_set<NActors::TActorId> InFlightCompilations;

    const std::shared_ptr<const TPurecalcProgramFactories> ProgramFactories;
    const TCounters Counters;
};

}   // anonymous namespace

TPurecalcCompileServiceFactory::TPurecalcCompileServiceFactory()
    : ProgramFactories(std::make_shared<TPurecalcProgramFactories>())
{
}

NActors::IActor* TPurecalcCompileServiceFactory::Create(
    const TRowDispatcherSettings::TCompileServiceSettings& config, NMonitoring::TDynamicCounterPtr counters) const {
    return new TPurecalcCompileService(config, counters, ProgramFactories);
}

}   // namespace NFq::NRowDispatcher
