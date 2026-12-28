#include "service_initializer.h"

namespace NKikimr {

void TServiceInitializersList::AddServiceInitializer(TIntrusivePtr<IServiceInitializer> serviceInitializer) {
    ServiceInitializersList.push_back(serviceInitializer);
}

void TServiceInitializersList::RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) {
    for (auto& initializer : ServiceInitializersList) {
        initializer->RegisterTablets(localConfig, appData);
    }
}

void TServiceInitializersList::OnActorSystemCreated(NActors::TActorSystem* actorSystem) {
    for (auto& initializer : ServiceInitializersList) {
        initializer->OnActorSystemCreated(actorSystem);
    }
}

void TServiceInitializersList::Stop() {
    for (auto it = ServiceInitializersList.rbegin(); it != ServiceInitializersList.rend(); ++it) {
        (*it)->Stop();
    }
}

void TServiceInitializersList::InitializeServices(
        NActors::TActorSystemSetup* setup,
        const NKikimr::TAppData* appData) {
    for (auto& serviceInitializer : ServiceInitializersList) {
        serviceInitializer->InitializeServices(setup, appData);
    }
}

void TAppDataInitializersList::AddAppDataInitializer(TIntrusivePtr<IAppDataInitializer> appDataInitializer) {
    AppDataInitializersList.push_back(appDataInitializer);
}

void TAppDataInitializersList::Initialize(NKikimr::TAppData* appData) {
    for (auto& appDataInitializer : AppDataInitializersList) {
        appDataInitializer->Initialize(appData);
    }
}

} // namespace NKikimr
