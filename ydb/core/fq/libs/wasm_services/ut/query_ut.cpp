#include "query_helpers.h"

#include <util/generic/scope.h>

using namespace NFq::NWasmServices::NTestHelpers;

namespace {
auto CreateTestGateway(const NFq::NConfig::TWasmServicesConfig& config, const THashMap<TString, FederatedQuery::Connection>& connections) {
    return CreateServiceGatewayFactory(*CreateServiceModuleSource(config), config, connections);
}

auto ResolveWithPendingConnection(NThreading::TPromise<TResolvedServiceConnection> promise) {
    TTempFile manifest(MakeTempName());
    TFileOutput(manifest.Name()).Write(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"));
    NFq::NConfig::TWasmServicesConfig config;
    config.SetEnabled(true);
    config.SetModuleSource(NFq::NConfig::TWasmServicesConfig::LOCAL_FILES);
    auto* module = config.AddModules();
    module->SetModulePath("unused");
    module->SetManifestPath(manifest.Name());
    auto factory = CreateServiceGatewayFactoryWithResolver(*CreateServiceModuleSource(config), config, [promise](const TString& name) {
        UNIT_ASSERT_VALUES_EQUAL(name, "/Root/profiles");
        return promise.GetFuture();
    });
    auto gateway = factory->CreateDqFunctionGateway("WASM_PROFILE", {}, "/Root/profiles");
    auto pending = gateway->ResolveFunction({}, "Profile");
    UNIT_ASSERT(!pending.IsReady());
    return pending;
}
}   // namespace

Y_UNIT_TEST_SUITE(TFqWasmQueryTest) {
    Y_UNIT_TEST(LocalGatewayUsesRegisteredManifestSnapshot) {
        TTempFile path(MakeTempName()), manifest(MakeTempName());
        TFileOutput(path.Name()).Write(NResource::Find("/fq_transport_coroutine.wasm"));
        TFileOutput(manifest.Name()).Write(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"));
        NFq::NConfig::TWasmServicesConfig config;
        config.SetEnabled(true);
        config.SetModuleSource(NFq::NConfig::TWasmServicesConfig::LOCAL_FILES);
        auto* module = config.AddModules();
        module->SetModulePath(path.Name());
        module->SetManifestPath(manifest.Name());
        NYql::NDq::TDqAsyncIoFactory factory;
        const auto source = RegisterServiceTransforms(factory, config, 1);
        TFileOutput(manifest.Name()).Write("invalidated after registration");
        const auto gateway = CreateServiceGatewayFactory(*source, config, TestServiceConnections());
        UNIT_ASSERT(gateway->CreateDqFunctionGateway("WASM_PROFILE", {}, "service")->ResolveFunction({}, "Profile").GetValueSync().Type ==
                    "WASM_PROFILE");
    }

    Y_UNIT_TEST(DqSmallPayloadAllowsLargerBinding) {
        THttpMock http;
        TGrpcMock grpc;
        auto binding = Bindings(http, grpc)[2];
        const TString bearer = "Bearer " + TString(512, 'x');
        binding.Headers = { { "Authorization", bearer } };
        TQueryTransformEnv env(binding, 5000, 1, 304);
        env.Start();
        UNIT_ASSERT(HasHeader(*http.State->Wait(), "Authorization", bearer));
        http.State->Reply(0, R"({"id":42,"name":"Ada","score":97,"version":1})", 200);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
        TTransportLimits limits;
        limits.MaxBindingBytes = 304;
        UNIT_ASSERT_EXCEPTION_CONTAINS(TTransport({ binding }, TestExecutor(), limits), yexception, "Binding exceeds transport quota");
    }

    Y_UNIT_TEST(DqDeadlineRearmedAfterFastCalls) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[2], 1000);
        const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
        env.Start(TVector<ui64>(33, 42));
        for (size_t i = 0; i < 32; ++i) {
            http.State->Wait(i);
            http.State->Reply(i, R"({"id":42,"name":"Ada","score":97,"version":1})", 200);
        }
        http.State->Wait(32);
        const auto duringBurst = env.DeadlineWakeups.load();
        UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
        Eventually([&] {
            return env.DeadlineWakeups.load() > duringBurst;
        });
        // At most the earlier deadline and the last request's own deadline
        // can arrive after this burst, even if the transport also times out.
        UNIT_ASSERT(env.DeadlineWakeups.load() <= duringBurst + 2);
        UNIT_ASSERT(!env.Output->Finished);
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 32);
    }

    Y_UNIT_TEST(LocalServiceRejectsRequiredNativeModules) {
        NJson::TJsonValue manifest;
        UNIT_ASSERT(NJson::ReadJsonTree(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"), &manifest, true));
        manifest["required_native_modules"].AppendValue("native_math");
        TTempFile file(MakeTempName());
        TFileOutput(file.Name()).Write(NJson::WriteJson(manifest, false));
        NFq::NConfig::TWasmServicesConfig config;
        config.SetEnabled(true);
        config.SetModuleSource(NFq::NConfig::TWasmServicesConfig::LOCAL_FILES);
        auto* module = config.AddModules();
        module->SetModulePath("must-not-be-read");
        module->SetManifestPath(file.Name());
        UNIT_ASSERT_EXCEPTION_CONTAINS(CreateServiceModuleSource(config), yexception, "required_native_modules");
    }

    Y_UNIT_TEST(StoreRejectsNativeDependenciesOnlyForSelectedService) {
        auto& catalog = GetWasmModuleCatalog();
        auto profile = std::make_shared<TWasmModuleArtifact>();
        profile->Manifest = ParseManifest(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"));
        profile->ModuleName = profile->Manifest.ModuleName;
        auto echo = std::make_shared<TWasmModuleArtifact>();
        echo->Manifest = ParseManifest(NResource::Find("/ydb/udfs/wasm/echo/manifest.json"));
        echo->ModuleName = echo->Manifest.ModuleName;
        echo->Manifest.RequiredNativeModules.push_back("native_math");
        catalog.Register(profile);
        catalog.Register(echo);
        Y_DEFER {
            catalog.Unregister(profile->ModuleName);
            catalog.Unregister(echo->ModuleName);
        };

        NFq::NConfig::TWasmServicesConfig config;
        config.SetEnabled(true);
        auto factory = CreateTestGateway(config, TestServiceConnections());
        auto gateway = factory->CreateDqFunctionGateway(profile->ModuleName, {}, "service");
        UNIT_ASSERT_VALUES_EQUAL(gateway->ResolveFunction({}, "Profile").GetValueSync().Type, profile->ModuleName);
        UNIT_ASSERT_EXCEPTION_CONTAINS(factory->CreateDqFunctionGateway(echo->ModuleName, {}, "service"), yexception, "required_native_modules");

        // A module may also be replaced between query preparation and execution.
        auto source = CreateServiceModuleSource(config);
        auto replacement = std::make_shared<TWasmModuleArtifact>(*profile);
        replacement->Manifest.RequiredNativeModules.push_back("native_math");
        catalog.Register(replacement);
        UNIT_ASSERT_EXCEPTION_CONTAINS(source->Load(profile->ModuleName), yexception, "required_native_modules");
    }

    Y_UNIT_TEST(StoreAcceptsModulesLoadedAfterFactoryStartup) {
        THttpMock http;
        TGrpcMock grpc;
        for (const auto bindingIndex : { 2, 3 }) {
            auto binding = Bindings(http, grpc)[bindingIndex];
            TQueryTransformEnv env(binding, 5000, 1, 0, 65536, 0, true, NResource::Find("/fq_transport_coroutine.wasm"));
            NFq::NConfig::TWasmServicesConfig config;
            config.SetEnabled(true);   // Store is the ydbd default; no local paths.
            auto source = CreateServiceModuleSource(config);
            const auto first = source->Load(TString(ProfileTransformType));
            auto replacement = std::make_shared<NKikimr::NUdfStore::NWasm::TWasmModuleArtifact>(*first);
            NKikimr::NUdfStore::NWasm::GetWasmModuleCatalog().Register(replacement);
            UNIT_ASSERT(source->Load(TString(ProfileTransformType)) == replacement);
            // Running transforms retain their own loaded module, not a lookup of the
            // current name. Removal affects only future module acquisition.
            NKikimr::NUdfStore::NWasm::GetWasmModuleCatalog().Unregister(TString(ProfileTransformType));
            UNIT_ASSERT_EXCEPTION(source->Load(TString(ProfileTransformType)), yexception);
            UNIT_ASSERT(!CreateTestGateway(config, TestServiceConnections())->IsKnownFunctionType(TString(ProfileTransformType)));
            env.Start();
            auto state = bindingIndex == 2 ? http.State : grpc.State;
            state->Wait();
            state->Reply(0, bindingIndex == 2 ? TString(R"({"id":42,"name":"Ada","score":97,"version":1})") : GrpcProfilePayload(),
                bindingIndex == 2 ? 200 : 0);
            Eventually([&] {
                return env.Output->Finished.load();
            });
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows[0].Id, 42);
            config.AddModules()->SetModulePath("must-not-be-read");
            UNIT_ASSERT_EXCEPTION(CreateServiceModuleSource(config), yexception);
        }
    }

    Y_UNIT_TEST(ServiceConnectionErrorOutlivesGateway) {
        auto promise = NThreading::NewPromise<TResolvedServiceConnection>();
        auto pending = ResolveWithPendingConnection(promise);
        promise.SetException(std::make_exception_ptr(yexception() << "Access denied"));
        UNIT_ASSERT_EXCEPTION_CONTAINS(pending.GetValueSync(), yexception, "Access denied");
    }

    Y_UNIT_TEST(ServiceConnectionResolutionOutlivesGateway) {
        auto promise = NThreading::NewPromise<TResolvedServiceConnection>();
        auto pending = ResolveWithPendingConnection(promise);
        promise.SetValue(TResolvedServiceConnection{ "resolved-id", "public settings" });
        const auto description = pending.GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(description.Connection, "/Root/profiles");
        UNIT_ASSERT_VALUES_EQUAL(ServiceInvocationConnection(description.InvokeUrl), "resolved-id");
        UNIT_ASSERT_VALUES_EQUAL(ParseServiceInvocationConnection(description.InvokeUrl).Settings, "public settings");
    }

    Y_UNIT_TEST(ServiceRegistrySelectsModuleAndMethod) {
        TTempFile profile(MakeTempName()), echo(MakeTempName());
        TFileOutput(profile.Name()).Write(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"));
        TFileOutput(echo.Name()).Write(NResource::Find("/ydb/udfs/wasm/echo/manifest.json"));
        NFq::NConfig::TWasmServicesConfig config;
        config.SetEnabled(true);
        config.SetModuleSource(NFq::NConfig::TWasmServicesConfig::LOCAL_FILES);
        for (const auto& manifest : { profile.Name(), echo.Name() }) {
            auto* module = config.AddModules();
            module->SetModulePath("unused");
            module->SetManifestPath(manifest);
        }
        const auto factory = CreateTestGateway(config, TestServiceConnections());
        auto gateway = factory->CreateDqFunctionGateway("Echo", {}, "service");
        const auto description = gateway->ResolveFunction({}, "Length").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(description.Type, "Echo");
        UNIT_ASSERT_STRING_CONTAINS(description.InvokeUrl, "Length");
        UNIT_ASSERT_EXCEPTION(gateway->ResolveFunction({}, "Profile"), yexception);
        UNIT_ASSERT_EXCEPTION(factory->CreateDqFunctionGateway("Echo", {}, "missing"), yexception);
        const auto hidden = CreateTestGateway(config, {});
        UNIT_ASSERT_EXCEPTION(hidden->CreateDqFunctionGateway("Echo", {}, "service"), yexception);
        auto wrongType = TestServiceConnections();
        wrongType.at("service").mutable_content()->mutable_setting()->mutable_monitoring();
        UNIT_ASSERT_EXCEPTION(CreateTestGateway(config, wrongType)->CreateDqFunctionGateway("Echo", {}, "service"), yexception);
        UNIT_ASSERT(!description.InvokeUrl.Contains("http://"));
        UNIT_ASSERT(!description.InvokeUrl.Contains("connection_settings"));
        UNIT_ASSERT(ParseServiceInvocationConnection(description.InvokeUrl).Settings.empty());
        config.MutableModules(1)->SetManifestPath(profile.Name());
        UNIT_ASSERT_EXCEPTION(CreateTestGateway(config, TestServiceConnections()), yexception);
        config.MutableModules(1)->SetManifestPath(echo.Name());
        config.SetMaxBufferedBytes(1);
        UNIT_ASSERT_EXCEPTION(
            CreateTestGateway(config, TestServiceConnections())->CreateDqFunctionGateway("Echo", {}, "service")->ResolveFunction({}, "Echo"),
            yexception);
        config.SetMaxBufferedBytes(0);
        config.SetMaxBatchBytes(592);
        const auto limited = CreateTestGateway(config, TestServiceConnections());
        UNIT_ASSERT(limited->CreateDqFunctionGateway("WASM_PROFILE", {}, "service")->ResolveFunction({}, "Profile").GetValueSync().Type ==
                    "WASM_PROFILE");
        UNIT_ASSERT_EXCEPTION(limited->CreateDqFunctionGateway("Echo", {}, "service")->ResolveFunction({}, "Echo"), yexception);
        config.SetMaxBatchBytes(0);
        config.SetModulePath("ambiguous");
        UNIT_ASSERT_EXCEPTION(CreateTestGateway(config, TestServiceConnections()), yexception);
    }

    Y_UNIT_TEST(ExternalServiceValidationAndCredentialIsolation) {
        auto connection = TestServiceConnection("profiles");
        auto& service = *connection.mutable_content()->mutable_setting()->mutable_external_service();
        UNIT_ASSERT(NFq::ValidateExternalService(service, false).Empty());
        service.set_insecure(false);
        UNIT_ASSERT(!NFq::ValidateExternalService(service, false).Empty());
        service.set_endpoint("https://service.test");
        UNIT_ASSERT(NFq::ValidateExternalService(service, false).Empty());
        for (const auto& url : { "https://user:secret@service.test/profile", "https:///profile", "file:///etc/passwd",
                 "https://service.test/#fragment", "https://service.test/\r\n" }) {
            service.set_endpoint(url);
            UNIT_ASSERT_C(!NFq::ValidateExternalService(service, false).Empty(), url);
        }
        service.set_endpoint("https://service.test");
        service.mutable_auth()->mutable_current_iam();
        UNIT_ASSERT(!NFq::ValidateExternalService(service, true).Empty());
        UNIT_ASSERT_EXCEPTION(PrepareServiceConnection(connection, {}), yexception);
        FederatedQuery::ExternalService resolved;
        service.set_ca_certificate(TString(4096, 'A'));
        const auto prepared = PrepareServiceConnection(connection, "host-secret");
        UNIT_ASSERT(IsUtf(prepared));
        google::protobuf::StringValue envelope;
        envelope.set_value(prepared);
        google::protobuf::StringValue received;
        UNIT_ASSERT(received.ParseFromString(envelope.SerializeAsString()));
        UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(received.value(), &resolved).ok());
        UNIT_ASSERT_VALUES_EQUAL(resolved.ca_certificate(), service.ca_certificate());
        UNIT_ASSERT_VALUES_EQUAL(resolved.auth().token().token(), "host-secret");
        UNIT_ASSERT(service.auth().has_current_iam());
        service.mutable_auth()->mutable_token()->set_token("host-secret");
        (*service.mutable_headers())["X-Api-Key"] = "header-secret";
        const auto printed = NKikimr::SecureDebugString(connection);
        UNIT_ASSERT(!printed.Contains("host-secret"));
        UNIT_ASSERT(!printed.Contains("header-secret"));
        (*service.mutable_headers())["Authorization"] = "override";
        UNIT_ASSERT(!NFq::ValidateExternalService(service, false).Empty());
        service.clear_headers();
        service.mutable_auth()->mutable_service_account()->set_id("service-account");
        UNIT_ASSERT(!NFq::ValidateExternalService(service, false).Empty());
        service.mutable_auth()->mutable_none();
        service.set_protocol(FederatedQuery::ExternalService::GRPC);
        service.set_endpoint("localhost:443");
        UNIT_ASSERT(NFq::ValidateExternalService(service, false).Empty());
        service.set_endpoint("dns:///localhost:443");
        UNIT_ASSERT(!NFq::ValidateExternalService(service, false).Empty());
    }

    Y_UNIT_TEST(ServiceSingleModuleShorthandUsesAdjacentManifest) {
        TTempFile artifact(MakeTempName());
        TTempFile manifest(artifact.Name() + ".manifest.json");
        TFileOutput(manifest.Name()).Write(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"));
        NFq::NConfig::TWasmServicesConfig config;
        config.SetEnabled(true);
        config.SetModuleSource(NFq::NConfig::TWasmServicesConfig::LOCAL_FILES);
        config.SetModulePath(artifact.Name());
        const auto factory = CreateTestGateway(config, TestServiceConnections());
        UNIT_ASSERT_VALUES_EQUAL(
            factory->CreateDqFunctionGateway("WASM_PROFILE", {}, "service")->ResolveFunction({}, "Profile").GetValueSync().Type, "WASM_PROFILE");
    }

    Y_UNIT_TEST(DqLargeValidResponse) {
        // Exercise the 32 KiB wire limit independently of how fast the guest parses JSON.
        TString escaped;
        for (size_t i = 0; i < MaxProfileNameBytes; ++i) {
            escaped += "\\u0061";
        }
        TVector<ui64> ids;
        TString response = "[";
        for (ui64 id = 1; id <= 20; ++id) {
            if (!ids.empty()) {
                response += ",";
            }
            ids.push_back(id);
            response += TStringBuilder() << R"({"id":)" << id << R"(,"name":")" << escaped << R"(","score":97,"version":1})";
        }
        response += "]";
        UNIT_ASSERT(response.size() <= MaxProfileBatchResponseBytes);
        response.resize(MaxProfileBatchResponseBytes, ' ');

        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[2], 10000, 64, MaxProfileBatchBytes, 64, 0, true, {}, 5000);
        const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
        env.Start(ids);
        http.State->Wait();
        http.State->Reply(0, response, 200);
        Eventually([&] {
            return env.Output->Finished.load() || error.HasValue();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT(!error.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), ids.size());
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.back().Id, ids.back());
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.back().NameBytes, MaxProfileNameBytes);
    }

    Y_UNIT_TEST(DqGuestCpuBudget) {
        // Spend 10 ms in a single guest entry, between the small budget and the
        // 100 ms runtime default. Ignoring CpuBudgetMs would let both calls finish.
        constexpr TStringBuf guest = R"((module
            (import "env" "memory" (memory i64 8 2097152))
            (import "wasi_snapshot_preview1" "clock_time_get" (func $clock (param i32 i64 i64) (result i32)))
            (import "env" "WasmAsyncCallComplete" (func $complete (param i64 i64 i32)))
            (func $now (param $ptr i64) (result i64)
                (if (call $clock (i32.const 1) (i64.const 0) (local.get $ptr)) (then unreachable))
                (i64.load (local.get $ptr)))
            (func (export "WasmAsyncAbiVersion") (result i32) (i32.const 1))
            (func (export "WasmAsyncCallStart") (param $args i64) (param i64) (result i64) (local.get $args))
            (func (export "WasmAsyncCallPoll") (param $frame i64) (local $end i64)
                (local.set $end (i64.add (call $now (local.get $frame)) (i64.const 10000000)))
                (loop $work
                    (br_if $work (i64.lt_u (call $now (local.get $frame)) (local.get $end))))
                ;; Reuse the request buffer for TServiceResult and one Profile row (42, "", 0).
                (i32.store (local.get $frame) (i32.const 2))
                (i32.store offset=4 (local.get $frame) (i32.const 1))
                (i64.store offset=8 (local.get $frame) (i64.const 0))
                (i64.store offset=16 (local.get $frame) (i64.const 42))
                (i64.store offset=24 (local.get $frame) (i64.const 0))
                (call $complete (local.get $frame) (i64.const 32) (i32.const 1)))
            (func (export "WasmAsyncCallCancel") (param i64))
            (func (export "WasmAsyncCallDrop") (param i64))
        ))";
        for (const ui32 cpuBudgetMs : { 5000u, 1u }) {
            THttpMock http;
            TGrpcMock grpc;
            TQueryTransformEnv env(Bindings(http, grpc)[2], 10000, 1, 0, 65536, 0, true, guest, cpuBudgetMs);
            const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
            env.Start();
            Eventually([&] {
                return env.Output->Finished.load() || error.HasValue();
            });
            std::lock_guard lock(env.Output->Mutex);
            if (cpuBudgetMs == 1) {
                UNIT_ASSERT(error.HasValue());
                UNIT_ASSERT_STRING_CONTAINS(error.GetValue().ToString(), "WASM service execution failed");
                UNIT_ASSERT(env.Output->Rows.empty());
                UNIT_ASSERT(!env.Output->Finished);
            } else {
                UNIT_ASSERT(!error.HasValue());
                UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.front().Id, 42);
            }
        }
    }

    Y_UNIT_TEST(DqBatchByteQuotaReservesOutputRows) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[2], 5000, 2, 0, 10, 2 * sizeof(TProfileResult));
        env.Output->BlockAfterRows = 1;
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeRows(), 2);
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeSpace(), 2 * sizeof(TProfileResult));
        });
        env.Start({ 42, 43 }, false);
        http.State->Wait();
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeRows(), 0);
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeSpace(), 0);
        });
        http.State->Reply(0, HttpBatchPayload({ 42, 43 }), 200);
        Eventually([&] {
            return env.Output->Blocked.load();
        });
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeRows(), 1);
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeSpace(), sizeof(TProfileResult));
        });
        env.Start({ 44 });
        env.Output->BlockAfterRows = 0;
        env.Output->Blocked = false;
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            actor.DqAsyncOutput->OnOutputConsumerReady();
        });
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait(1)->Payload, "{\"ids\":[44]}");
        http.State->Reply(1, HttpBatchPayload({ 44 }), 200);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 3);
    }

    Y_UNIT_TEST(DqBatchQuotaCountsActiveAndUndeliveredRows) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[2], 5000, 2, 0, 5);
        env.Output->BlockAfterRows = 1;
        env.Start({ 42, 43, 44 }, false);
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait()->Payload, "{\"ids\":[42,43]}");
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeRows(), 2);
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeSpace(), 2 * sizeof(TProfileResult));
        });
        http.State->Reply(0, HttpBatchPayload({ 42, 43 }), 200);
        Eventually([&] {
            return env.Output->Blocked.load();
        });
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeRows(), 3);
            UNIT_ASSERT_VALUES_EQUAL(actor.DqAsyncOutput->GetFreeSpace(), 3 * sizeof(TProfileResult));
        });
        env.Start({ 45, 46, 47 });
        UNIT_ASSERT_VALUES_EQUAL(http.State->Count(), 1);
        env.Output->BlockAfterRows = 0;
        env.Output->Blocked = false;
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            actor.DqAsyncOutput->OnOutputConsumerReady();
        });
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait(1)->Payload, "{\"ids\":[44,45]}");
        http.State->Reply(1, HttpBatchPayload({ 44, 45 }), 200);
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait(2)->Payload, "{\"ids\":[46,47]}");
        http.State->Reply(2, HttpBatchPayload({ 46, 47 }), 200);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 6);
        for (size_t i = 0; i < env.Output->Rows.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows[i].Id, 42 + i);
        }
        UNIT_ASSERT_VALUES_EQUAL(http.State->Count(), 3);
    }

    Y_UNIT_TEST(DqHttpBatchSplitsAndHonorsBackpressure) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[2], 5000, 2);
        env.Output->BlockAfterRows = 1;
        env.Start({ 42, 42, 43, 44, 45 });
        auto request = http.State->Wait();
        UNIT_ASSERT_VALUES_EQUAL(request->Payload, "{\"ids\":[42,42]}");
        UNIT_ASSERT(HasHeader(*request, "Authorization", "Bearer host-secret"));
        http.State->Reply(0, HttpBatchPayload({ 42, 42 }), 200);
        Eventually([&] {
            return env.Output->Blocked.load();
        });
        {
            std::lock_guard lock(env.Output->Mutex);
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(http.State->Count(), 1);
        env.Output->BlockAfterRows = 0;
        env.Output->Blocked = false;
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            actor.DqAsyncOutput->OnOutputConsumerReady();
        });
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait(1)->Payload, "{\"ids\":[43,44]}");
        http.State->Reply(1, HttpBatchPayload({ 43, 44 }), 200);
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait(2)->Payload, "{\"ids\":[45]}");
        http.State->Reply(2, HttpBatchPayload({ 45 }), 200);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 5);
        for (size_t i = 0; i < 5; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows[i].Id, (TVector<ui64>{ 42, 42, 43, 44, 45 })[i]);
        }
        UNIT_ASSERT_VALUES_EQUAL(http.State->Count(), 3);
    }

    Y_UNIT_TEST(DqGrpcBatchByteLimitAndFinalPartial) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[3], 5000, 64, sizeof(TProfileBatchHeader) + 2 * sizeof(TProfileResult));
        env.Start({ 42, 43, 44, 45, 46 });
        const TVector<TVector<ui64>> batches{ { 42, 43 }, { 44, 45 }, { 46 } };
        for (size_t i = 0; i < batches.size(); ++i) {
            auto request = grpc.State->Wait(i);
            UNIT_ASSERT(HasHeader(*request, "authorization", "Bearer host-secret"));
            NFq::NWasmServices::NTest::ProfileBatchRequest parsed;
            UNIT_ASSERT(parsed.ParseFromString(request->Payload));
            UNIT_ASSERT_VALUES_EQUAL(parsed.ids_size(), batches[i].size());
            for (size_t j = 0; j < batches[i].size(); ++j) {
                UNIT_ASSERT_VALUES_EQUAL(parsed.ids(j), batches[i][j]);
            }
            grpc.State->Reply(i, GrpcBatchPayload(batches[i]), 0);
        }
        Eventually([&] {
            return env.Output->Finished.load();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(grpc.State->Count(), 3);
    }

    Y_UNIT_TEST(DqHttpInvalidBatchDoesNotPublishPartialRows) {
        const TVector<TString> replies{
            HttpBatchPayload({ 42 }),
            HttpBatchPayload({ 42, 43, 44 }),
            HttpBatchPayload({ 43, 42 }),
            "[{\"id\":42,\"name\":\"Ada\",\"score\":97,\"version\":1},"
            "{\"id\":43,\"name\":\"Ada\",\"score\":101,\"version\":1}]",
            "[{\"id\":42,\"name\":\"Ada\",\"score\":97,\"version\":1},{}]",
            TString(40000, 'x'),
        };
        for (const auto& reply : replies) {
            THttpMock http;
            TGrpcMock grpc;
            TQueryTransformEnv env(Bindings(http, grpc)[2], 5000, 2);
            const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
            env.Start({ 42, 43 });
            http.State->Wait();
            http.State->Reply(0, reply, 200);
            UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
            std::lock_guard lock(env.Output->Mutex);
            UNIT_ASSERT(env.Output->Rows.empty());
            UNIT_ASSERT(!env.Output->Finished);
        }
    }

    Y_UNIT_TEST(DqGrpcInvalidBatchDoesNotPublishPartialRows) {
        const TVector<TString> replies{
            GrpcBatchPayload({ 42 }),
            GrpcBatchPayload({ 42, 43, 44 }),
            GrpcBatchPayload({ 43, 42 }),
            GrpcBatchPayload({ 42, 43 }, "Ada", 101),
            GrpcBatchPayload({ 42, 43 }, TString("\xc0\x80", 2)),
            "not protobuf",
        };
        for (const auto& reply : replies) {
            THttpMock http;
            TGrpcMock grpc;
            TQueryTransformEnv env(Bindings(http, grpc)[3], 5000, 2);
            const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
            env.Start({ 42, 43 });
            grpc.State->Wait();
            grpc.State->Reply(0, reply, 0);
            UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
            std::lock_guard lock(env.Output->Mutex);
            UNIT_ASSERT(env.Output->Rows.empty());
        }
    }

    Y_UNIT_TEST(DqBatchMaximumSizeAndLargeIds) {
        for (const auto binding : { 2, 3 }) {
            THttpMock http;
            TGrpcMock grpc;
            TQueryTransformEnv env(Bindings(http, grpc)[binding], 5000, MaxProfileBatchRows);
            TVector<ui64> ids;
            for (ui32 i = 0; i < MaxProfileBatchRows; ++i) {
                ids.push_back(Max<ui64>() - i);
            }
            env.Start(ids);
            auto state = binding == 2 ? http.State : grpc.State;
            state->Wait();
            state->Reply(0, binding == 2 ? HttpBatchPayload(ids) : GrpcBatchPayload(ids), binding == 2 ? 200 : 0);
            Eventually([&] {
                return env.Output->Finished.load();
            });
            std::lock_guard lock(env.Output->Mutex);
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), MaxProfileBatchRows);
            UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.back().Id, ids.back());
            UNIT_ASSERT_VALUES_EQUAL(state->Count(), 1);
        }
    }

    Y_UNIT_TEST(DqBatchDeadlineAndCancellation) {
        THttpMock http;
        TGrpcMock grpc;
        {
            TQueryTransformEnv env(Bindings(http, grpc)[2], 100, 2);
            const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
            env.Start({ 42, 43 });
            http.State->Wait();
            UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
            UNIT_ASSERT(!env.Output->Finished);
        }
        {
            TQueryTransformEnv env(Bindings(http, grpc)[3], 5000, 2);
            env.Start({ 42, 43 });
            grpc.State->Wait();
            env.Setup.Terminate();
            Eventually([&] {
                std::lock_guard lock(grpc.State->Mutex);
                return grpc.State->Requests[0]->Cancelled;
            });
            UNIT_ASSERT(!env.Output->Finished);
        }
    }

    Y_UNIT_TEST(DqBatchRejectsInvalidConfig) {
        TTempFile manifest(MakeTempName());
        TFileOutput(manifest.Name()).Write(NResource::Find("/ydb/udfs/wasm/profile/manifest.json"));
        NFq::NConfig::TWasmServicesConfig config;
        config.SetEnabled(true);
        config.SetModuleSource(NFq::NConfig::TWasmServicesConfig::LOCAL_FILES);
        auto* module = config.AddModules();
        module->SetModulePath("unused");
        module->SetManifestPath(manifest.Name());
        config.SetMaxBatchRows(MaxProfileBatchRows + 1);
        UNIT_ASSERT_EXCEPTION(CreateTestGateway(config, TestServiceConnections("profiles")), yexception);
        config.SetMaxBatchRows(2);
        config.SetMaxBatchBytes(sizeof(TProfileBatchHeader) + sizeof(TProfileResult) - 1);
        UNIT_ASSERT_EXCEPTION(CreateTestGateway(config, TestServiceConnections("profiles"))
                                  ->CreateDqFunctionGateway("WASM_PROFILE", {}, "profiles")
                                  ->ResolveFunction({}, "Profile"), yexception);
        config.SetMaxBatchBytes(MaxProfileBatchBytes + 1);
        UNIT_ASSERT_EXCEPTION(CreateTestGateway(config, TestServiceConnections("profiles")), yexception);
    }

    Y_UNIT_TEST(DqProfileHttpBackpressureAndTypedRows) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[2]);
        env.Output->BlockAfterRows = 1;
        env.Start({ 42, 43 });
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait()->Payload, "{\"id\":42}");
        http.State->Reply(0, "{\"id\":42,\"name\":\"Ada\",\"score\":97,\"version\":1}", 200);
        Sleep(TDuration::MilliSeconds(50));
        UNIT_ASSERT_VALUES_EQUAL(http.State->Count(), 1);
        env.Output->BlockAfterRows = 0;
        env.Output->Blocked = false;
        env.Setup.Execute([](NYql::NDq::TFakeActor& actor) {
            actor.DqAsyncOutput->OnOutputConsumerReady();
        });
        UNIT_ASSERT_VALUES_EQUAL(http.State->Wait(1)->Payload, "{\"id\":43}");
        http.State->Reply(1, "{\"id\":43,\"name\":\"Grace\",\"score\":99,\"version\":1}", 200);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows[1].Id, 43);
    }

    Y_UNIT_TEST(DqProfileGrpcTypedRow) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[3]);
        env.Start();
        auto request = grpc.State->Wait();
        UNIT_ASSERT(HasHeader(*request, "authorization", "Bearer host-secret"));
        grpc.State->Reply(0, GrpcProfilePayload(), 0);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        std::lock_guard lock(env.Output->Mutex);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows[0].Id, 42);
    }

    Y_UNIT_TEST(DqProfileDeadlineAndMalformedResponse) {
        THttpMock http;
        TGrpcMock grpc;
        {
            TQueryTransformEnv env(Bindings(http, grpc)[2], 100);
            const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
            env.Start();
            http.State->Wait();
            UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
            UNIT_ASSERT(!error.GetValue().Empty());
        }
        {
            TQueryTransformEnv env(Bindings(http, grpc)[2]);
            const auto error = env.Setup.AsyncOutputPromises->Issue.GetFuture();
            env.Start();
            http.State->Wait(1);
            http.State->Reply(1, "not json", 200);
            UNIT_ASSERT(error.Wait(TDuration::Seconds(10)));
            UNIT_ASSERT_STRING_CONTAINS(error.GetValue().ToString(), "service failed");
            UNIT_ASSERT(!env.Output->Finished);
        }
    }

    Y_UNIT_TEST(DqProfileCancellationCancelsNativeGrpc) {
        THttpMock http;
        TGrpcMock grpc;
        TQueryTransformEnv env(Bindings(http, grpc)[3]);
        env.Start();
        grpc.State->Wait();
        env.Setup.Terminate();
        Eventually([&] {
            std::lock_guard lock(grpc.State->Mutex);
            return grpc.State->Requests[0]->Cancelled;
        });
        UNIT_ASSERT(!env.Output->Finished);
    }

    Y_UNIT_TEST(DqConnectionHttpTlsPemRoots) {
        THttpTlsMock http;
        TBinding binding;
        binding.Endpoint = http.Url();
        binding.CaCertificate = http.Ca.Certificate;
        TQueryTransformEnv env(binding);
        env.Start();
        http.ReplyOnce("{\"id\":42,\"name\":\"Ada\",\"score\":97,\"version\":1}");
        Eventually([&] {
            return env.Output->Finished.load();
        });
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
    }

    Y_UNIT_TEST(DqConnectionGrpcTlsPemRoots) {
        using namespace NKikimr::NCertTestUtils;
        const auto ca = GenerateCA(TProps::AsCA().WithValid(TDuration::Days(1)));
        const auto cert = GenerateSignedCert(ca, TProps::AsServer().WithValid(TDuration::Days(1)));
        grpc::SslServerCredentialsOptions options;
        grpc::SslServerCredentialsOptions::PemKeyCertPair keyCert;
        keyCert.private_key = cert.PrivateKey;
        keyCert.cert_chain = cert.Certificate;
        options.pem_key_cert_pairs.push_back(std::move(keyCert));
        TGrpcMock grpc(grpc::SslServerCredentials(options));
        THttpMock http;
        auto binding = Bindings(http, grpc)[3];
        binding.Endpoint = TStringBuilder() << "localhost:" << TStringBuf(binding.Endpoint).RNextTok(':');
        binding.CaCertificate = ca.Certificate;
        TQueryTransformEnv env(binding, 5000, 1, 0, 65536, 0, false);
        env.Start();
        grpc.State->Wait();
        grpc.State->Reply(0, GrpcProfilePayload(), 0);
        Eventually([&] {
            return env.Output->Finished.load();
        });
        UNIT_ASSERT_VALUES_EQUAL(env.Output->Rows.size(), 1);
    }
}
