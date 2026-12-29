#pragma once

#include "defs.h"
#include <ydb/library/actors/testlib/test_runtime.h>

#include <functional>

namespace NKikimr::NHullComp::NTesting {

    inline void RunInActorContext(const std::function<void(NActors::TTestActorRuntimeBase&)>& callback) {
        class TRunner : public NActors::TActor<TRunner> {
            std::function<void()> Callback;

            STFUNC(Execute) {
                Y_UNUSED(ev);
                Callback();
                PassAway();
            }

        public:
            explicit TRunner(std::function<void()> callback)
                : TActor(&TRunner::Execute)
                , Callback(std::move(callback))
            {}
        };

        NActors::TTestActorRuntimeBase runtime;
        runtime.Initialize();
        runtime.GetLogSettings(0)->Append(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name);
        const auto actor = runtime.Register(new TRunner([&] { callback(runtime); }));
        runtime.Send(NActors::IEventHandle::New(actor, {}, NActors::NewEvent<NActors::TEvents::TEvWakeup>()));
    }

} // NKikimr::NHullComp::NTesting
