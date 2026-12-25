#include "accessor_subscribe.h"
#include "behaviour_registrator_actor.h"
#include "service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/grpc_services/grpc_request_proxy.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/services/metadata/initializer/behaviour.h>
#include <ydb/services/metadata/manager/abstract.h>
#include <ydb/services/metadata/service.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::METADATA_PROVIDER

namespace NKikimr::NMetadata::NProvider {

namespace {

class TObjectTrackCommand final: public NModifications::IObjectModificationCommand {
    using TBase = NModifications::IObjectModificationCommand;

public:
    class TController final: public NModifications::IAlterController {
    public:
        TController(const TString& typeId, const TString& objectId, NModifications::IOperationsManager::TOperationTrackContext context)
            : TypeId(typeId)
            , ObjectId(objectId)
            , Context(std::move(context))
        {
        }

    private:
        void OnAlteringProblem(const TString& errorMessage) final {
            Finish(errorMessage.empty() ? TString("Object operation tracking failed") : errorMessage);
        }

        void OnAlteringFinished() final {
            Finish({});
        }

        void Finish(const TString& errorMessage) {
            const auto& externalContext = Context.GetExternalData();
            const auto* actorSystem = externalContext.GetActorSystem();
            Y_VALIDATE(actorSystem, "Missing actor system");

            auto ev = std::make_unique<TEvTrackOperationFinished>();
            ev->SetDatabaseId(externalContext.GetDatabaseId());
            ev->SetTypeId(TypeId);
            ev->SetObjectId(ObjectId);
            ev->SetPathId(Context.GetPathId());
            ev->SetRequestGeneration(Context.GetRequestGeneration());
            ev->SetObjectGeneration(Context.GetObjectGeneration());
            ev->SetErrorMessage(errorMessage);
            actorSystem->Send(MakeServiceId(actorSystem->NodeId), ev.release());
        }

        const TString TypeId;
        const TString ObjectId;
        const NModifications::IOperationsManager::TOperationTrackContext Context;
    };

    TObjectTrackCommand(const TString& objectId, IClassBehaviour::TPtr behaviour, TController::TPtr controller,
        const NModifications::IOperationsManager::TOperationTrackContext& context)
        : TBase(std::vector<NInternal::TTableRecord>{}, std::move(behaviour), controller,
              NModifications::IOperationsManager::TInternalModificationContext(context.GetExternalData()))
        , ObjectId(objectId)
        , Context(context)
    {
    }

private:
    void DoExecute() const final {
        auto tracking = GetBehaviour()->GetOperationsManager()->TrackObjectOperation(ObjectId, Context);
        tracking.Subscribe([controller = GetController()](const auto& future) {
            try {
                if (const auto& status = future.GetValue(); status.IsFail()) {
                    controller->OnAlteringProblem(status.GetErrorMessage());
                    return;
                }
            } catch (...) {
                controller->OnAlteringProblem(CurrentExceptionMessage());
                return;
            }

            controller->OnAlteringFinished();
        });
    }

    const TString ObjectId;
    const NModifications::IOperationsManager::TOperationTrackContext Context;
};

}   // anonymous namespace

IActor* CreateService(const TConfig& config) {
    return new TService(config);
}

ui64 TService::TTrackOperationId::THash::operator()(const TTrackOperationId& id) const {
    ui64 result = 0;
    result = CombineHashes<ui64>(result, std::hash<TString>()(id.DatabaseId));
    result = CombineHashes<ui64>(result, std::hash<TString>()(id.TypeId));
    result = CombineHashes<ui64>(result, std::hash<TString>()(id.ObjectId));
    result = CombineHashes<ui64>(result, id.PathId.Hash());
    result = CombineHashes<ui64>(result, std::hash<ui64>()(id.ObjectGeneration));
    return result;
}

bool TService::TTrackOperationId::operator==(const TTrackOperationId& other) const {
    return DatabaseId == other.DatabaseId && TypeId == other.TypeId && ObjectId == other.ObjectId && PathId == other.PathId &&
           ObjectGeneration == other.ObjectGeneration;
}

void TService::PrepareManagers(std::vector<IClassBehaviour::TPtr> managers, TAutoPtr<IEventBase> ev, const NActors::TActorId& sender) {
    TBehavioursId id(managers);
    if (RegistrationData->GetSnapshotOwner()->HasInitializationSnapshot()) {
        auto bInitializer = NInitializer::TDBObjectBehaviour::GetInstance();
        switch (RegistrationData->GetStage()) {
            case TRegistrationData::EStage::Created:
                RegistrationData->StartInitialization();
                Y_ABORT_UNLESS(RegistrationData->InRegistration.emplace(bInitializer->GetTypeId(), bInitializer).second);
                RegisterWithSameMailbox(new TBehaviourRegistrator(bInitializer, RegistrationData, Config.GetRequestConfig()));
                break;
            case TRegistrationData::EStage::WaitInitializerInfo:
                break;
            case TRegistrationData::EStage::Active:
                for (auto&& b : managers) {
                    Y_ABORT_UNLESS(!RegistrationData->Registered.contains(b->GetTypeId()));
                    if (!RegistrationData->InRegistration.contains(b->GetTypeId()) && !RegistrationData->Registered.contains(b->GetTypeId())) {
                        RegistrationData->InRegistration.emplace(b->GetTypeId(), b);
                        RegisterWithSameMailbox(new TBehaviourRegistrator(b, RegistrationData, Config.GetRequestConfig()));
                    }
                }
                break;
        }
    }
    RegistrationData->EventsWaiting->Add(id, ev, sender);
}

void TService::Handle(TEvPrepareManager::TPtr& ev) {
    auto it = RegistrationData->Registered.find(ev->Get()->GetManager()->GetTypeId());
    if (it != RegistrationData->Registered.end()) {
        Send(ev->Sender, new TEvManagerPrepared(it->second));
    } else {
        auto m = ev->Get()->GetManager();
        PrepareManagers({ m }, ev->ReleaseBase(), ev->Sender);
    }
}

void TService::Handle(TEvSubscribeExternal::TPtr& ev) {
    const TActorId senderId = ev->Sender;
    ProcessEventWithFetcher(*ev, ev->Get()->GetFetcher(), [this, senderId](const TActorId& actorId) {
        Send<TEvSubscribe>(actorId, senderId);
    });
}

void TService::Handle(TEvAskSnapshot::TPtr& ev) {
    const TActorId senderId = ev->Sender;
    ProcessEventWithFetcher(*ev, ev->Get()->GetFetcher(), [this, senderId](const TActorId& actorId) {
        Send<TEvAsk>(actorId, senderId);
    });
}

void TService::Handle(TEvObjectsOperation::TPtr& ev) {
    auto command = ev->Get()->GetCommand();
    if (command->GetBehaviour()->GetTypeId() == NInitializer::TDBInitialization::GetTypeId()) {
        command->SetBehaviour(NInitializer::TDBInitialization::GetBehaviour());
        command->Execute();
    } else {
        auto it = RegistrationData->Registered.find(command->GetBehaviour()->GetTypeId());
        if (it != RegistrationData->Registered.end()) {
            command->Execute();
        } else {
            auto b = command->GetBehaviour();
            PrepareManagers({ b }, ev->ReleaseBase(), ev->Sender);
        }
    }
}

void TService::Handle(TEvUnsubscribeExternal::TPtr& ev) {
    auto it = Accessors.find(ev->Get()->GetFetcher()->GetComponentId());
    if (it != Accessors.end()) {
        Send<TEvUnsubscribe>(it->second, ev->Sender);
    }
}

void TService::Handle(TEvRefreshSubscriberData::TPtr& ev) {
    RegistrationData->SetInitializationSnapshot(ev->Get()->GetSnapshot());
}

void TService::Handle(TEvResetManagerRegistration::TPtr& ev) {
    const auto manager = ev->Get()->GetManager();
    const auto& typeId = manager->GetTypeId();
    if (RegistrationData->Registered.erase(typeId)) {
        RegistrationData->InRegistration.emplace(typeId, manager);
        RegisterWithSameMailbox(new TBehaviourRegistrator(manager, RegistrationData, Config.GetRequestConfig()));
    } else if (RegistrationData->InRegistration.contains(typeId)) {
        PrepareManagers({ manager }, ev->ReleaseBase(), ev->Sender);
    }
}

void TService::Handle(TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
    const auto operation = ev->Get()->Record.GetTransaction().GetModifyScheme().GetOperationType();
    const THolder<ISchemeTransactionFactory> factory(ISchemeTransactionFactory::TFactory::Construct(operation));
    if (factory) {
        Register(factory->CreateActor(std::move(ev)));
    } else {
        auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(TEvTxUserProxy::TResultStatus::NotImplemented);
        response->Record.SetSchemeShardStatus(NKikimrScheme::StatusInvalidParameter);
        response->Record.SetSchemeShardReason("Unsupported metadata scheme transaction");
        Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }
}

void TService::Handle(TEvTrackOperationCompletion::TPtr& ev) {
    const auto id = TTrackOperationId{
        .DatabaseId = ev->Get()->GetDatabaseId(),
        .TypeId = ev->Get()->GetTypeId(),
        .ObjectId = ev->Get()->GetObjectId(),
        .PathId = ev->Get()->GetPathId(),
        .ObjectGeneration = ev->Get()->GetObjectGeneration(),
    };
    auto [it, inserted] = InflightTrackOperations.try_emplace(id);
    if (!inserted) {
        if (ev->Get()->GetRequestGeneration() > it->second->Get()->GetRequestGeneration()) {
            it->second = std::move(ev);
        }
        return;
    }

    it->second = std::move(ev);
    StartTracking(*it->second->Get());
}

void TService::StartTracking(const TEvTrackOperationCompletion& request) {
    // We should start initialization for this object before operation tracing begins
    IClassBehaviour::TPtr cBehaviour(IClassBehaviour::TFactory::Construct(request.GetTypeId()));
    Y_VALIDATE(cBehaviour, "Unsupported object type: \"" << request.GetTypeId() << "\"");

    NModifications::IOperationsManager::TExternalModificationContext externalData;
    externalData.SetDatabase(request.GetDatabase());
    externalData.SetDatabaseId(request.GetDatabaseId());
    externalData.SetActorSystem(TActivationContext::ActorSystem());

    if (const auto& token = request.GetUserToken(); !token.empty()) {
        externalData.SetUserToken(NACLib::TUserToken(token));
    }

    NModifications::IOperationsManager::TOperationTrackContext context(std::move(externalData));
    context.SetPathId(request.GetPathId());
    context.SetRequestGeneration(request.GetRequestGeneration());
    context.SetObjectGeneration(request.GetObjectGeneration());
    context.SetOperationOwner(request.GetOperationOwner());
    context.SetSchemeTxId(request.GetSchemeTxId());

    auto controller = std::make_shared<TObjectTrackCommand::TController>(request.GetTypeId(), request.GetObjectId(), context);
    auto command = std::make_shared<TObjectTrackCommand>(request.GetObjectId(), cBehaviour, std::move(controller), std::move(context));

    Send(SelfId(), new NProvider::TEvObjectsOperation(std::move(command)));
}

void TService::Handle(TEvTrackOperationFinished::TPtr& ev) {
    const auto id = TTrackOperationId{
        .DatabaseId = ev->Get()->GetDatabaseId(),
        .TypeId = ev->Get()->GetTypeId(),
        .ObjectId = ev->Get()->GetObjectId(),
        .PathId = ev->Get()->GetPathId(),
        .ObjectGeneration = ev->Get()->GetObjectGeneration(),
    };
    const auto it = InflightTrackOperations.find(id);
    Y_VALIDATE(it != InflightTrackOperations.end(), "Unexpected track operation finish");

    if (const auto& error = ev->Get()->GetErrorMessage(); !error.empty()) {
        YDB_LOG_WARN("Object operation tracking failed",
            {"databaseId", id.DatabaseId},
            {"typeId", id.TypeId},
            {"objectId", id.ObjectId},
            {"pathId", id.PathId},
            {"objectGeneration", id.ObjectGeneration},
            {"requestGeneration", ev->Get()->GetRequestGeneration()},
            {"error", error});
    }

    const auto& request = *it->second->Get();
    if (request.GetRequestGeneration() > ev->Get()->GetRequestGeneration()) {
        StartTracking(request);
    } else {
        InflightTrackOperations.erase(it);
    }
}

void TService::Bootstrap(const NActors::TActorContext& /*ctx*/) {
    RegistrationData->EventsWaiting = std::make_shared<TEventsCollector>(SelfId());
    YDB_LOG_INFO("Metadata service started");
    Become(&TService::StateMain);
    Send(SelfId(), new TEvSubscribeExternal(RegistrationData->GetInitializationFetcher()));
}

}   // namespace NKikimr::NMetadata::NProvider
