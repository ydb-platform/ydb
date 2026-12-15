#pragma once

#include <util/generic/list.h>
#include <util/generic/ptr.h>

#include <memory>

namespace NActors {
class TActorSystem;
struct TActorSystemSetup;
}

namespace NKikimr {

struct TAppData;
struct TLocalConfig;

/**
 * Storage for global objects that must survive as long as the actor system
 */
class IGlobalObjectStorage {
protected:
    ~IGlobalObjectStorage() = default;

public:
    virtual void AddGlobalObject(std::shared_ptr<void> object) = 0;
};

struct IAppDataInitializer : public virtual TThrRefBase {
    virtual void Initialize(NKikimr::TAppData* appData) = 0;

};


class TAppDataInitializersList : public IAppDataInitializer {

    TList<TIntrusivePtr<IAppDataInitializer> > AppDataInitializersList;

public:
    void AddAppDataInitializer(TIntrusivePtr<IAppDataInitializer> appDataInitializer);

    virtual void Initialize(NKikimr::TAppData* appData) override;
};


struct IServiceInitializer: public virtual TThrRefBase {
    // Called before tablet availability settings are applied to the local service.
    virtual void RegisterTablets(TLocalConfig*, const TAppData*) {}

    virtual void InitializeServices(
        NActors::TActorSystemSetup* setup,
        const NKikimr::TAppData* appData) = 0;

    // The actor system is constructed but has not started its actors yet.
    virtual void OnActorSystemCreated(NActors::TActorSystem*) {}
    // Stop external resources while the actor system is still running.
    virtual void Stop() {}
};


class TServiceInitializersList : public IServiceInitializer {

    TList<TIntrusivePtr<IServiceInitializer> > ServiceInitializersList;

public:
    void AddServiceInitializer(TIntrusivePtr<IServiceInitializer> serviceInitializer);

    void RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) override;

    virtual void InitializeServices(
        NActors::TActorSystemSetup* setup,
        const NKikimr::TAppData* appData) override;

    void OnActorSystemCreated(NActors::TActorSystem* actorSystem) override;
    void Stop() override;
};

} // namespace NKikimr
