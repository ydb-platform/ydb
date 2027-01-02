#include "ydb_proxy.h"
#include <ydb/core/security/sasl/base_auth_actors.h>
#include <ydb/library/testlib/helpers.h>

#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/write_topic.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash_set.h>
#include <util/string/printf.h>

namespace NKikimr::NReplication {

Y_UNIT_TEST_SUITE(YdbProxy) {
    template <bool UseDatabase = true>
    class TEnv: public NTestHelpers::TEnv<UseDatabase> {
        using TBase = NTestHelpers::TEnv<UseDatabase>;

    public:
        using TBase::TBase;
        using TBase::Send;

        template <typename TEvResponse>
        auto Send(IEventBase* ev) {
            return TBase::template Send<TEvResponse>(this->GetYdbProxy(), ev);
        }
    };

    template <typename TEvResponse>
    void CheckSessionAcquisitionFailure(IEventBase* request) {
        TEnv<> env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        NTestHelpers::TSessionCreationFault fault(runtime, Ydb::StatusIds::UNAVAILABLE);
        THashSet<const IEventHandle*> replies;
        ui64 unexpectedReplies = 0;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->Sender == env.GetYdbProxy() && ev->Cookie == 0x1234) {
                // Edge observers may revisit a queued event before it is consumed.
                replies.insert(ev.Get());
                if (ev->GetTypeRewrite() != TEvResponse::EventType) {
                    ++unexpectedReplies;
                }
            }
        });
        runtime.Send(IEventHandle::New(env.GetYdbProxy(), env.GetSender(), request, 0, 0x1234));
        TAutoPtr<IEventHandle> response;
        // The SDK completes on real gRPC threads, independently of simulated time.
        // Let the test runner's wall-clock timeout bound both RPC-backed waits.
        runtime.WaitForEdgeEvents([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            response = ev;
            return true;
        }, {env.GetSender()});
        UNIT_ASSERT_C(response, "No response to failed GetSession");
        UNIT_ASSERT_VALUES_EQUAL(fault.SessionRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(fault.TableRequests, 0);
        UNIT_ASSERT_VALUES_EQUAL_C(response->GetTypeRewrite(), TEvResponse::EventType,
            "Failed GetSession must reply with the operation response, not TEvCreateSessionResponse");
        UNIT_ASSERT_VALUES_EQUAL(response->Sender, env.GetYdbProxy());
        UNIT_ASSERT_VALUES_EQUAL(response->GetRecipientRewrite(), env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 0x1234);
        const auto& result = response->Get<TEvResponse>()->Result;
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().begin()->GetMessage(), "injected GetSession failure");
        UNIT_ASSERT(!result.IsTransportError());
        // Dispatch another proxy request before checking for extra replies.
        env.SendAsync(env.GetYdbProxy(), NActors::NewEvent<TEvYdbProxy::TEvDescribePathRequest>("/Root", NYdb::NScheme::TDescribePathSettings{}));
        const auto barrier = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribePathResponse>(
            env.GetSender());
        UNIT_ASSERT(barrier);
        UNIT_ASSERT(barrier->Get()->Result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(unexpectedReplies, 0);
        UNIT_ASSERT_VALUES_EQUAL(fault.SessionRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(fault.TableRequests, 0);
    }

    Y_UNIT_TEST(SessionAcquisitionFailureUsesOperationResponse) {
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvAlterTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/table", NYdb::NTable::TAlterTableSettings{}));
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvDescribeTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvDescribeTableRequest>("/Root/table", NYdb::NTable::TDescribeTableSettings{}));
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvCreateTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", NYdb::NTable::TTableBuilder().Build(), NYdb::NTable::TCreateTableSettings{}));
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvDropTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvDropTableRequest>("/Root/table", NYdb::NTable::TDropTableSettings{}));
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvCopyTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCopyTableRequest>("/Root/table", "/Root/copy", NYdb::NTable::TCopyTableSettings{}));
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvCopyTablesResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCopyTablesRequest>(TVector<NYdb::NTable::TCopyItem>{}, NYdb::NTable::TCopyTablesSettings{}));
        CheckSessionAcquisitionFailure<TEvYdbProxy::TEvRenameTablesResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvRenameTablesRequest>(TVector<NYdb::NTable::TRenameItem>{}, NYdb::NTable::TRenameTablesSettings{}));
    }

    Y_UNIT_TEST(ShutdownRepliesToPendingDeleteSession) {
        bool replied = false;
        bool paced = false;
        {
            TEnv<> env(true, NTestHelpers::ERuntimeMode::Simulated);
            auto& runtime = env.GetRuntime();
            NYdb::NTable::TTableClient client(env.GetDriver());
            auto session = env.RunCall([&] {
                return client.CreateSession().GetValueSync().GetSession();
            });

            TAutoPtr<IEventHandle> pending;
            auto captured = NThreading::NewPromise();
            auto observer = runtime.AddObserver<NGRpcService::TEvProxyRuntimeEvent>(
                [&](NGRpcService::TEvProxyRuntimeEvent::TPtr& ev) {
                    if (ev->Get()->GetRpcMethodName().EndsWith("/DeleteSession")) {
                        UNIT_ASSERT(!pending);
                        pending.Reset(ev.Release());
                        captured.SetValue();
                    }
                });
            env.RunCall([&] {
                session.Close();
                captured.GetFuture().GetValueSync();
            });
            observer.Remove();

            auto* request = dynamic_cast<NGRpcService::IRequestProxyCtx*>(pending->GetBase());
            UNIT_ASSERT(request);
            request->SetRespHook([&](NGRpcService::TRespHookCtx::TPtr ctx) {
                // Shutdown waits for real gRPC threads. Its actor dispatch must
                // pace timers rather than racing through the simulated budget.
                const bool fastSimulatedTime = runtime.SetFastSimulatedTime(false);
                paced = !fastSimulatedTime;
                runtime.SetFastSimulatedTime(fastSimulatedTime);
                replied = true;
                ctx->Pass();
            });
            runtime.Send(pending.Release());
        }
        UNIT_ASSERT_C(replied, "Shutdown did not reply to the accepted DeleteSession request");
        UNIT_ASSERT_C(paced, "Shutdown advanced simulated timers without pacing external work");
    }

    Y_UNIT_TEST(MakeDirectory) {
        TEnv env;
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root/dir", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(RemoveDirectory) {
        TEnv env;
        // make
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root/dir", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvRemoveDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvRemoveDirectoryRequest>("/Root/dir", NYdb::NScheme::TRemoveDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvRemoveDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvRemoveDirectoryRequest>("/Root/dir", NYdb::NScheme::TRemoveDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    }

    Y_UNIT_TEST(DescribePath) {
        TEnv env;
        // describe root
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribePathResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribePathRequest>("/Root", NYdb::NScheme::TDescribePathSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());

            const auto& entry = ev->Get()->Result.GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(entry.Name, "Root");
            UNIT_ASSERT_VALUES_EQUAL(entry.Type, NYdb::NScheme::ESchemeEntryType::Directory);
        }
        // make dir
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root/dir", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // describe dir
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribePathResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribePathRequest>("/Root/dir", NYdb::NScheme::TDescribePathSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());

            const auto& entry = ev->Get()->Result.GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(entry.Name, "dir");
            UNIT_ASSERT_VALUES_EQUAL(entry.Type, NYdb::NScheme::ESchemeEntryType::Directory);
        }
    }

    Y_UNIT_TEST(DescribeAndReadSecret) {
        TEnv<> env(TString{"root@builtin"});
        auto& runtime = env.GetRuntime();
        runtime.GetAppData(0).FeatureFlags.SetEnableReadSecretRpcHandler(true);
        NYdb::NTable::TTableClient client(env.GetDriver(), NYdb::NTable::TClientSettings().AuthToken("root@builtin"));
        auto session = client.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE SECRET `/Root/source` WITH (value = 'proxy-secret-value', inherit_permissions = false);
        )").GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto describe = env.Send<TEvYdbProxy::TEvDescribeSecretResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvDescribeSecretRequest>("/Root/source", NYdb::NScheme::TDescribePathSettings{}));
        const auto& result = describe->Get()->Result;
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetEntry().Type, NYdb::NScheme::ESchemeEntryType::Secret);
        UNIT_ASSERT_VALUES_EQUAL(result.GetVersion(), 0);
        UNIT_ASSERT(result.GetEntry().InterruptInheritance);

        runtime.Send(IEventHandle::New(env.GetYdbProxy(), env.GetSender(),
            NActors::NewEvent<TEvYdbProxy::TEvReadSecretRequest>("/Root/source", NYdb::NSecret::TReadSecretSettings{}), 0, 123));
        const auto read = runtime.GrabEdgeEvent<TEvYdbProxy::TEvReadSecretResponse>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(read->Cookie, 123);
        UNIT_ASSERT_C(read->Get()->Result.IsSuccess(), read->Get()->Result.GetIssues().ToString());
        UNIT_ASSERT(read->Get()->Result.GetValue() == "proxy-secret-value");
        UNIT_ASSERT(!read->Get()->ToString().Contains("proxy-secret-value"));
    }

    Y_UNIT_TEST(ListDirectory) {
        TEnv env;
        // describe empty root
        {
            auto ev = env.Send<TEvYdbProxy::TEvListDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvListDirectoryRequest>("/Root", NYdb::NScheme::TListDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());

            const auto& self = ev->Get()->Result.GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(self.Name, "Root");
            UNIT_ASSERT_VALUES_EQUAL(self.Type, NYdb::NScheme::ESchemeEntryType::Directory);

            const auto& children = ev->Get()->Result.GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(children[0].Name, ".sys");
            UNIT_ASSERT_VALUES_EQUAL(children[0].Type, NYdb::NScheme::ESchemeEntryType::Directory);
        }
        // make dir
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root/dir", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // describe non-empty root
        {
            auto ev = env.Send<TEvYdbProxy::TEvListDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvListDirectoryRequest>("/Root", NYdb::NScheme::TListDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());

            const auto& self = ev->Get()->Result.GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(self.Name, "Root");
            UNIT_ASSERT_VALUES_EQUAL(self.Type, NYdb::NScheme::ESchemeEntryType::Directory);

            const auto& children = ev->Get()->Result.GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 2);
        }
    }

    Y_UNIT_TEST(StaticCreds) {
        TEnv<true> env("user1", "password1");
        // make dir
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root/dir", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
    }

    Y_UNIT_TEST(OAuthToken) {
        TEnv<true> env("user@builtin");
        // make dir
        {
            auto ev = env.Send<TEvYdbProxy::TEvMakeDirectoryResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvMakeDirectoryRequest>("/Root/dir", NYdb::NScheme::TMakeDirectorySettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
    }

    Y_UNIT_TEST(CreateTable) {
        TEnv<false> env;
        // invalid key
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Float) // cannot be key
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
        // ok, created
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok, exists
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
    }

    Y_UNIT_TEST(DropTable) {
        TEnv<false> env;
        // create
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvDropTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDropTableRequest>("/Root/table", NYdb::NTable::TDropTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvDropTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDropTableRequest>("/Root/table", NYdb::NTable::TDropTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    }

    Y_UNIT_TEST(AlterTable) {
        TEnv<false> env;
        // fail
        {
            auto settings = NYdb::NTable::TAlterTableSettings()
                .AppendDropColumns("extra");

            auto ev = env.Send<TEvYdbProxy::TEvAlterTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/table", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
        // create
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .AddNullableColumn("extra", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto settings = NYdb::NTable::TAlterTableSettings()
                .AppendDropColumns("extra");

            auto ev = env.Send<TEvYdbProxy::TEvAlterTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/table", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // invalid column
        {
            auto settings = NYdb::NTable::TAlterTableSettings()
                .AppendDropColumns("extra"); // not exist

            auto ev = env.Send<TEvYdbProxy::TEvAlterTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/table", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(CopyTable) {
        TEnv<false> env;
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvCopyTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCopyTableRequest>("/Root/table", "/Root/copy", NYdb::NTable::TCopyTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
        // create
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvCopyTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCopyTableRequest>("/Root/table", "/Root/copy", NYdb::NTable::TCopyTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
    }

    Y_UNIT_TEST(CopyTables) {
        TEnv<false> env;

        TVector<NYdb::NTable::TCopyItem> items{
            {"/Root/table1", "/Root/copy1"},
            {"/Root/table2", "/Root/copy2"},
        };

        // create
        for (const auto& item : items) {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>(TString{item.SourcePath()}, std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // copy
        {

            auto ev = env.Send<TEvYdbProxy::TEvCopyTablesResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCopyTablesRequest>(std::move(items), NYdb::NTable::TCopyTablesSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
    }

    Y_UNIT_TEST(DescribeTable) {
        TEnv<false> env;
        // create
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // describe
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribeTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTableRequest>("/Root/table", NYdb::NTable::TDescribeTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());

            const auto& schema = ev->Get()->Result.GetTableDescription();
            // same pk
            UNIT_ASSERT_EQUAL(schema.GetPrimaryKeyColumns().size(), 1);
            UNIT_ASSERT_EQUAL(schema.GetPrimaryKeyColumns().at(0), "key");
            // same columns
            UNIT_ASSERT_EQUAL(schema.GetColumns().size(), 2);
            UNIT_ASSERT_EQUAL(schema.GetColumns().at(0).Name, "key");
            UNIT_ASSERT_EQUAL(schema.GetColumns().at(1).Name, "value");
        }
    }

    Y_UNIT_TEST(CreateCdcStream) {
        TEnv<false> env;
        // create table
        {
            auto schema = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint64)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", std::move(schema), NYdb::NTable::TCreateTableSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }

        const auto feed = NYdb::NTable::TChangefeedDescription("updates",
            NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json
        );

        // two attempts: create, check, retry, check
        for (int i = 1; i <= 2; ++i) {
            // create cdc stream
            {
                auto settings = NYdb::NTable::TAlterTableSettings()
                    .AppendAddChangefeeds(feed);

                auto ev = env.Send<TEvYdbProxy::TEvAlterTableResponse>(
                    NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/table", settings));
                UNIT_ASSERT(ev);
                UNIT_ASSERT(ev->Get()->Result.IsSuccess());
            }
            // describe
            {
                auto ev = env.Send<TEvYdbProxy::TEvDescribeTableResponse>(
                    NActors::NewEvent<TEvYdbProxy::TEvDescribeTableRequest>("/Root/table", NYdb::NTable::TDescribeTableSettings{}));
                UNIT_ASSERT(ev);
                UNIT_ASSERT(ev->Get()->Result.IsSuccess());

                const auto& schema = ev->Get()->Result.GetTableDescription();
                UNIT_ASSERT_EQUAL(schema.GetChangefeedDescriptions().size(), 1);
                UNIT_ASSERT_EQUAL(schema.GetChangefeedDescriptions().at(0), feed);
            }
        }
    }

    Y_UNIT_TEST(CreateTopic) {
        TEnv env;
        // invalid retention period
        {
            auto settings = NYdb::NTopic::TCreateTopicSettings()
                .RetentionPeriod(TDuration::Days(365));

            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", NYdb::NTopic::TCreateTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
    }

    Y_UNIT_TEST(AlterTopic) {
        TEnv env;
        // fail
        {
            auto settings = NYdb::NTopic::TAlterTopicSettings()
                .SetRetentionPeriod(TDuration::Days(2));

            auto ev = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
        // create
        {
            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", NYdb::NTopic::TCreateTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto settings = NYdb::NTopic::TAlterTopicSettings()
                .SetRetentionPeriod(TDuration::Days(2));

            auto ev = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // invalid retention period
        {
            auto settings = NYdb::NTopic::TAlterTopicSettings()
                .SetRetentionPeriod(TDuration::Days(365));

            auto ev = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(LocalAlterTopicPreservesConsumerSettingsAndRetention) {
        TEnv env;
        const auto created = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", NYdb::NTopic::TCreateTopicSettings{}));
        UNIT_ASSERT(created->Get()->Result.IsSuccess());
        const auto proxy = env.GetRuntime().Register(CreateLocalYdbProxy("/Root"));

        auto settings = NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer("consumer")
                .AvailabilityPeriod(TDuration::Hours(3))
            .EndAddConsumer();
        const auto added = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(proxy,
            NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/topic", settings));
        UNIT_ASSERT(added->Get()->Result.IsSuccess());

        const auto describe = [&] {
            const auto result = env.Send<TEvYdbProxy::TEvDescribeTopicResponse>(proxy,
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicRequest>("/Root/topic", NYdb::NTopic::TDescribeTopicSettings{}));
            UNIT_ASSERT(result->Get()->Result.IsSuccess());
            return result->Get()->Result.GetTopicDescription();
        };
        const auto addedTopic = describe();
        UNIT_ASSERT_VALUES_EQUAL(addedTopic.GetConsumers().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(addedTopic.GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Hours(3));

        const auto alterSettings = NYdb::NTopic::TAlterTopicSettings()
            .SetRetentionPeriod(TDuration::Seconds(1))
            .BeginAlterConsumer("consumer")
                .SetImportant(false)
                .SetAvailabilityPeriod(TDuration::Hours(2))
            .EndAlterConsumer();
        const auto altered = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(proxy,
            NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/topic", alterSettings));
        UNIT_ASSERT(altered->Get()->Result.IsSuccess());
        const auto topic = describe();
        UNIT_ASSERT_VALUES_EQUAL(topic.GetRetentionPeriod(), TDuration::Seconds(1));
        UNIT_ASSERT(!topic.GetConsumers()[0].GetImportant());
        UNIT_ASSERT_VALUES_EQUAL(topic.GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Hours(2));
    }

    Y_UNIT_TEST(DropTopic) {
        TEnv env;
        // create
        {
            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", NYdb::NTopic::TCreateTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvDropTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDropTopicRequest>("/Root/topic", NYdb::NTopic::TDropTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvDropTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDropTopicRequest>("/Root/topic", NYdb::NTopic::TDropTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    }

    Y_UNIT_TEST(DescribeTopic) {
        TEnv env;
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribeTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicRequest>("/Root/topic", NYdb::NTopic::TDescribeTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
        // create
        {
            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", NYdb::NTopic::TCreateTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribeTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribeTopicRequest>("/Root/topic", NYdb::NTopic::TDescribeTopicSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());

            const auto& schema = ev->Get()->Result.GetTopicDescription();
            UNIT_ASSERT_VALUES_EQUAL(schema.GetTotalPartitionsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetRetentionPeriod(), TDuration::Days(1));
        }
    }

    Y_UNIT_TEST(DescribeConsumer) {
        TEnv env;
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribeConsumerResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribeConsumerRequest>("/Root/topic", "consumer", NYdb::NTopic::TDescribeConsumerSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
        // create
        {
            auto settings = NYdb::NTopic::TCreateTopicSettings()
                .BeginAddConsumer()
                    .ConsumerName("consumer")
                .EndAddConsumer();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // ok
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribeConsumerResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribeConsumerRequest>("/Root/topic", "consumer", NYdb::NTopic::TDescribeConsumerSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }
        // fail
        {
            auto ev = env.Send<TEvYdbProxy::TEvDescribeConsumerResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvDescribeConsumerRequest>("/Root/topic", "consumer2", NYdb::NTopic::TDescribeConsumerSettings{}));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }
    }

    Y_UNIT_TEST(ExportAndOperations) {
        TEnv env;
        {
            NYdb::NExport::TExportToS3Settings settings;
            settings.Endpoint("localhost:1").Bucket("bucket").AccessKey("key").SecretKey("secret")
                .AppendItem({.Src = "/Root/missing", .Dst = "prefix"});
            auto ev = env.Send<TEvYdbProxy::TEvExportToS3Response>(
                NActors::NewEvent<TEvYdbProxy::TEvExportToS3Request>(std::move(settings)));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Result.Status().GetStatus(), NYdb::EStatus::SCHEME_ERROR,
                ev->Get()->Result.Status().GetIssues().ToOneLineString());
        }

        {
            NYdb::NExport::TExportToS3Settings settings;
            settings.Endpoint("localhost:1").Bucket("bucket").AccessKey("key").SecretKey("secret")
                .AppendItem({.Src = "/Root/missing", .Dst = "prefix"})
                .SymmetricEncryption(NYdb::NExport::TEncryptionAlgorithm::AES_128_GCM, "");
            auto ev = env.Send<TEvYdbProxy::TEvExportToS3Response>(
                NActors::NewEvent<TEvYdbProxy::TEvExportToS3Request>(std::move(settings)));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Result.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST,
                ev->Get()->Result.Status().GetIssues().ToOneLineString());
        }

        const NYdb::TOperation::TOperationId missing("ydb://export/6?id=281474976715999&kind=s3");
        {
            auto ev = env.Send<TEvYdbProxy::TEvGetExportToS3OperationResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvGetExportToS3OperationRequest>(missing));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Result.Status().GetStatus(), NYdb::EStatus::NOT_FOUND,
                ev->Get()->Result.Status().GetIssues().ToOneLineString());
        }
        {
            auto ev = env.Send<TEvYdbProxy::TEvCancelOperationResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCancelOperationRequest>(missing));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Result.GetStatus(), NYdb::EStatus::NOT_FOUND,
                ev->Get()->Result.GetIssues().ToOneLineString());
        }
        {
            auto ev = env.Send<TEvYdbProxy::TEvForgetOperationResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvForgetOperationRequest>(missing));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Get()->Result.GetStatus(), NYdb::EStatus::NOT_FOUND,
                ev->Get()->Result.GetIssues().ToOneLineString());
        }
    }

    template <typename Env>
    TActorId CreateTopicReader(Env& env, const TString& topicPath, const auto& proxy) {
        auto settings = TEvYdbProxy::TTopicReaderSettings()
            .ConsumerName("consumer")
            .AppendTopics(NYdb::NTopic::TTopicReadSettings(topicPath).AppendPartitionIds(0));

        auto ev = env.template Send<TEvYdbProxy::TEvCreateTopicReaderResponse>(
            proxy,
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderRequest>(settings));
        UNIT_ASSERT(ev);
        UNIT_ASSERT(ev->Get()->Result);

        return ev->Get()->Result;
    }

    template <typename Env>
    TEvYdbProxy::TReadTopicResult ReadTopicData(Env& env, TActorId& reader, const TString& topicPath, const auto& proxy) {
        do {
            env.SendAsync(reader, NActors::NewEvent<TEvYdbProxy::TEvReadTopicRequest>(TEvYdbProxy::TReadTopicSettings()));

            try {
                TAutoPtr<IEventHandle> ev;
                env.GetRuntime().template GrabEdgeEventsRethrow<TEvYdbProxy::TEvReadTopicResponse, TEvYdbProxy::TEvTopicReaderGone>(ev);
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, reader);

                switch (ev->GetTypeRewrite()) {
                case TEvYdbProxy::EvReadTopicResponse:
                    return ev->Get<TEvYdbProxy::TEvReadTopicResponse>()->Result;
                case TEvYdbProxy::EvTopicReaderGone:
                    ythrow yexception();
                }
            } catch (yexception&) {
                reader = CreateTopicReader(env, topicPath, proxy);
            }
        } while (true);
    }

    Y_UNIT_TEST_TWIN(ReadTopic, Local) {
        TEnv env;

        const auto proxy = Local
            ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase()))
            : env.GetYdbProxy();

        // create topic
        {
            auto settings = NYdb::NTopic::TCreateTopicSettings()
                .BeginAddConsumer()
                    .ConsumerName("consumer")
                .EndAddConsumer();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }

        TActorId reader = CreateTopicReader(env, "/Root/topic", proxy);

        UNIT_ASSERT(NTestHelpers::WriteTopic(env, "/Root/topic", "message-0"));
        {
            auto data = ReadTopicData(env, reader, "/Root/topic", proxy);
            UNIT_ASSERT_VALUES_EQUAL(data.Messages.size(), 1);

            const auto& msg = data.Messages.at(0);
            UNIT_ASSERT_VALUES_EQUAL(msg.GetOffset(), 0);
            UNIT_ASSERT_VALUES_EQUAL(msg.GetData(), "message-0");
        }

        // wait next event
        env.SendAsync(reader, NActors::NewEvent<TEvYdbProxy::TEvReadTopicRequest>(TEvYdbProxy::TReadTopicSettings()));

        TActorId newReader;
        do {
            newReader = CreateTopicReader(env, "/Root/topic", proxy);
            // wait next event
            env.SendAsync(newReader, NActors::NewEvent<TEvYdbProxy::TEvReadTopicRequest>(TEvYdbProxy::TReadTopicSettings()));

            // wait event from previous session
            try {
                auto ev = env.GetRuntime().GrabEdgeEventRethrow<TEvYdbProxy::TEvTopicReaderGone>(env.GetSender());
                if (ev->Sender == reader) {
                    break;
                } else if (ev->Sender == newReader) {
                    continue;
                } else {
                    UNIT_FAIL("Unexpected reader has gone");
                }
            } catch (yexception&) {
                // bad luck, previous session was not closed, close it manually
                env.SendAsync(reader, new TEvents::TEvPoison());
                break;
            }
        } while (true);

        UNIT_ASSERT(NTestHelpers::WriteTopic(env, "/Root/topic", "message-1"));

        // The new reader can start before the old reader's commit completes.
        // In that case message-0 is redelivered, possibly in its own batch.
        ui64 nextOffset = 0;
        for (ui32 batch = 0; batch < 2 && nextOffset < 2; ++batch) {
            auto data = ReadTopicData(env, newReader, "/Root/topic", proxy);
            UNIT_ASSERT(!data.Messages.empty());
            if (batch == 0) {
                nextOffset = data.Messages.front().GetOffset();
                UNIT_ASSERT_LE(nextOffset, 1);
            }
            for (const auto& msg : data.Messages) {
                UNIT_ASSERT_LT(nextOffset, 2);
                UNIT_ASSERT_VALUES_EQUAL(msg.GetOffset(), nextOffset);
                UNIT_ASSERT_VALUES_EQUAL(msg.GetData(), TStringBuilder() << "message-" << nextOffset);
                ++nextOffset;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(nextOffset, 2);
    }

    Y_UNIT_TEST_TWIN(ReadBadTopicData, Local) {
        TEnv env;

        const auto proxy = Local
            ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase()))
            : env.GetYdbProxy();

        // create topic
        {
            auto settings = NYdb::NTopic::TCreateTopicSettings()
                .BeginAddConsumer()
                    .ConsumerName("consumer")
                .EndAddConsumer();

            auto ev = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", settings));
            UNIT_ASSERT(ev);
            UNIT_ASSERT(ev->Get()->Result.IsSuccess());
        }

        TActorId reader = CreateTopicReader(env, "/Root/topic", proxy);

        UNIT_ASSERT(NTestHelpers::WriteTopic(env, "/Root/topic",
                    NYdb::NTopic::TWriteMessage::CompressedMessage(
                        "baddata",
                        NYdb::NTopic::ECodec::GZIP,   // GZIP has signature and junk message will be rejected
                        12345)));
        env.SendAsync(reader, NActors::NewEvent<TEvYdbProxy::TEvReadTopicRequest>(TEvYdbProxy::TReadTopicSettings()));

        {
            auto ev = env.GetRuntime().template GrabEdgeEventRethrow<TEvYdbProxy::TEvTopicReaderGone>(env.GetSender());
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, reader);
            UNIT_ASSERT(!ev->Get()->Result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::EXTERNAL_ERROR);
            UNIT_ASSERT(ev->Get()->FailureKind == TEvYdbProxy::TEvTopicReaderGone::EFailureKind::DataError);
            const auto issue = ev->Get()->Result.GetIssues().ToOneLineString();
            UNIT_ASSERT_STRING_CONTAINS(issue, Local ? "topic=/Root/topic" : "topic=topic");
            UNIT_ASSERT_STRING_CONTAINS(issue, "partition=0");
            UNIT_ASSERT_STRING_CONTAINS(issue, "offset=0");
        }
    }

    Y_UNIT_TEST_TWIN(StartsTopicSessionWithoutReadRequest, Local) {
        TEnv env;

        const auto proxy = Local
            ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase()))
            : env.GetYdbProxy();

        auto settings = NYdb::NTopic::TCreateTopicSettings()
            .BeginAddConsumer()
                .ConsumerName("consumer")
            .EndAddConsumer();
        auto create = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", settings));
        UNIT_ASSERT(create->Get()->Result.IsSuccess());

        const auto reader = CreateTopicReader(env, "/Root/topic", proxy);
        auto started = env.GetRuntime().GrabEdgeEventRethrow<TEvYdbProxy::TEvStartTopicReadingSession>(env.GetSender());
        UNIT_ASSERT_VALUES_EQUAL(started->Sender, reader);
        UNIT_ASSERT_VALUES_EQUAL(started->Get()->Result.CommittedOffset, 0);
    }

    void CheckTopicSessionCommittedOffset(bool local) {
        TEnv env;

        auto settings = NYdb::NTopic::TCreateTopicSettings()
            .BeginAddConsumer()
                .ConsumerName("consumer")
            .EndAddConsumer();

        auto create = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic", settings));
        UNIT_ASSERT(create->Get()->Result.IsSuccess());

        const auto proxy = local
            ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase()))
            : env.GetYdbProxy();
        auto readerSettings = TEvYdbProxy::TTopicReaderSettings()
            .ConsumerName("consumer")
            .AppendTopics(NYdb::NTopic::TTopicReadSettings("/Root/topic")
                .AppendPartitionIds(0)
            );

        for (const ui64 committedOffset : {0, 1}) {
            auto createReader = env.Send<TEvYdbProxy::TEvCreateTopicReaderResponse>(proxy,
                NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderRequest>(readerSettings));
            const auto reader = createReader->Get()->Result;
            UNIT_ASSERT(reader);

            auto started = env.GetRuntime().GrabEdgeEventRethrow<TEvYdbProxy::TEvStartTopicReadingSession>(
                env.GetSender(), TDuration::Seconds(30));
            UNIT_ASSERT_C(started, "Topic session did not start without a read request");
            UNIT_ASSERT_VALUES_EQUAL(started->Sender, reader);
            UNIT_ASSERT_VALUES_EQUAL(started->Get()->Result.CommittedOffset, committedOffset);
            UNIT_ASSERT_STRING_CONTAINS(started->Get()->ToString(),
                TStringBuilder() << " CommittedOffset: " << committedOffset);

            env.SendAsync(reader, new TEvents::TEvPoison());
            if (committedOffset == 0) {
                UNIT_ASSERT(NTestHelpers::WriteTopic(env, "/Root/topic", "message"));
                auto commit = env.Send<TEvYdbProxy::TEvCommitOffsetResponse>(
                    NActors::NewEvent<TEvYdbProxy::TEvCommitOffsetRequest>(
                        "/Root/topic", 0, "consumer", 1, NYdb::NTopic::TCommitOffsetSettings()));
                UNIT_ASSERT(commit->Get()->Result.IsSuccess());
            }
        }
    }

    Y_UNIT_TEST(StartsTopicSessionFromCommittedOffset) {
        CheckTopicSessionCommittedOffset(false);
    }

    Y_UNIT_TEST(StartsLocalTopicSessionFromCommittedOffset) {
        CheckTopicSessionCommittedOffset(true);
    }

    Y_UNIT_TEST_QUAD(ClientModificationsCommitOffset, enableClientModifications, local) {
        TEnv env;
        auto create = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic",
                NYdb::NTopic::TCreateTopicSettings().BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()));
        UNIT_ASSERT(create->Get()->Result.IsSuccess());
        UNIT_ASSERT(NTestHelpers::WriteTopic(env, "/Root/topic", "message"));

        const auto proxy = local ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase())) : env.GetYdbProxy();
        env.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(enableClientModifications);

        auto commit = env.Send<TEvYdbProxy::TEvCommitOffsetResponse>(proxy,
            NActors::NewEvent<TEvYdbProxy::TEvCommitOffsetRequest>("/Root/topic", 0, "consumer", 1, NYdb::NTopic::TCommitOffsetSettings()));
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Result.GetStatus(),
            enableClientModifications ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED);

        auto readerSettings = TEvYdbProxy::TTopicReaderSettings().ConsumerName("consumer")
            .AppendTopics(NYdb::NTopic::TTopicReadSettings("/Root/topic").AppendPartitionIds(0));
        auto reader = env.Send<TEvYdbProxy::TEvCreateTopicReaderResponse>(proxy,
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderRequest>(readerSettings));
        auto started = env.GetRuntime().GrabEdgeEventRethrow<TEvYdbProxy::TEvStartTopicReadingSession>(
            env.GetSender(), TDuration::Seconds(30));
        UNIT_ASSERT(started);
        UNIT_ASSERT_VALUES_EQUAL(started->Get()->Result.CommittedOffset, enableClientModifications ? 1 : 0);

        env.SendAsync(reader->Get()->Result, new TEvents::TEvPoison());
    }

    Y_UNIT_TEST_TWIN(ClientModificationsReplicationCommitOffset, local) {
        // An async replication keeps reading and committing while client modifications are off:
        // its consumer belongs to the engine, and a blocked commit would stall the replication
        // instead of the clients. The remote path exempts a feed marked __async_replication in
        // TReadInitAndAuthActor; the local one has to agree.
        TEnv env;
        auto table = env.Send<TEvYdbProxy::TEvCreateTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTableRequest>("/Root/table", NYdb::NTable::TTableBuilder()
                .AddNullableColumn("key", NYdb::EPrimitiveType::Uint32)
                .AddNullableColumn("value", NYdb::EPrimitiveType::Utf8)
                .SetPrimaryKeyColumn("key")
                .Build(), NYdb::NTable::TCreateTableSettings{}));
        UNIT_ASSERT_C(table->Get()->Result.IsSuccess(), table->Get()->Result.GetIssues().ToString());

        auto feed = NYdb::NTable::TChangefeedDescription("feed",
                NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json)
            .AddAttribute("__async_replication", "{}");
        auto altered = env.Send<TEvYdbProxy::TEvAlterTableResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvAlterTableRequest>("/Root/table",
                NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(feed)));
        UNIT_ASSERT_C(altered->Get()->Result.IsSuccess(), altered->Get()->Result.GetIssues().ToString());

        // The controller adds the consumer in a separate alter of the feed's topic.
        NYdb::NTopic::TAlterTopicSettings consumerSettings;
        consumerSettings.BeginAddConsumer("consumer").EndAddConsumer();
        auto consumer = env.Send<TEvYdbProxy::TEvAlterTopicResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvAlterTopicRequest>("/Root/table/feed", consumerSettings));
        UNIT_ASSERT_C(consumer->Get()->Result.IsSuccess(), consumer->Get()->Result.GetIssues().ToString());

        const auto proxy = local ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase())) : env.GetYdbProxy();
        env.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);

        auto commit = env.Send<TEvYdbProxy::TEvCommitOffsetResponse>(proxy,
            NActors::NewEvent<TEvYdbProxy::TEvCommitOffsetRequest>("/Root/table/feed", 0, "consumer", 0,
                NYdb::NTopic::TCommitOffsetSettings()));
        UNIT_ASSERT_VALUES_EQUAL_C(commit->Get()->Result.GetStatus(), NYdb::EStatus::SUCCESS,
            commit->Get()->Result.GetIssues().ToString());
    }

    Y_UNIT_TEST(ClientModificationsLocalAutoCommit) {
        TEnv env;
        auto create = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicRequest>("/Root/topic",
                NYdb::NTopic::TCreateTopicSettings().BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()));
        UNIT_ASSERT(create->Get()->Result.IsSuccess());

        const auto proxy = env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase()));
        auto settings = TEvYdbProxy::TTopicReaderSettings().ConsumerName("consumer").AutoCommit(true)
            .AppendTopics(NYdb::NTopic::TTopicReadSettings("/Root/topic").AppendPartitionIds(0));

        env.GetRuntime().GetAppData().FeatureFlags.SetEnableClientModifications(false);
        auto reader = env.Send<TEvYdbProxy::TEvCreateTopicReaderResponse>(proxy,
            NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderRequest>(settings));
        auto error = env.Send<TEvYdbProxy::TEvTopicReaderGone>(reader->Get()->Result,
            NActors::NewEvent<TEvYdbProxy::TEvReadTopicRequest>(TEvYdbProxy::TReadTopicSettings()));
        UNIT_ASSERT_VALUES_EQUAL(error->Get()->Result.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST_TWIN(ReadNonExistentTopic, Local) {
        TEnv env;

        const auto proxy = Local
            ? env.GetRuntime().Register(CreateLocalYdbProxy(env.GetDatabase()))
            : env.GetYdbProxy();

        auto reader = CreateTopicReader(env, "/Root/topic", proxy);
        auto ev = env.Send<TEvYdbProxy::TEvTopicReaderGone>(reader, NActors::NewEvent<TEvYdbProxy::TEvReadTopicRequest>(TEvYdbProxy::TReadTopicSettings()));

        UNIT_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Result.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
    }

} // YdbProxyTests


Y_UNIT_TEST_SUITE(LoginNavigation) {
    constexpr char User[] = "navigationuser";
    constexpr char Password[] = "navigationpassword";

    Y_UNIT_TEST(TemporaryLookupFailureIsUnavailable) {
        NTestHelpers::TEnv<> env(User, Password, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        TActorId authActor;
        bool injected = false;
        auto requestObserver = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>(
            [&](TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
                if (!authActor && dynamic_cast<NSasl::TPlainAuthActorBase*>(runtime.FindActor(ev->Sender))) {
                    authActor = ev->Sender;
                }
            });
        auto resultObserver = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
            [&](TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
                if (!injected && authActor && ev->GetRecipientRewrite() == authActor) {
                    auto& request = *ev->Get()->Request;
                    UNIT_ASSERT_VALUES_EQUAL(request.ResultSet.size(), 1);
                    auto& entry = request.ResultSet.front();
                    UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
                    UNIT_ASSERT(entry.DomainInfo);
                    // Observed on a real cold source: the synchronized lookup
                    // has no domain information yet; the durable path exists.
                    entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError;
                    entry.DomainInfo.Drop();
                    request.ErrorCount = 1;
                    injected = true;
                }
            });
        const auto status = env.LoginStatus("/Root", User, Password);
        UNIT_ASSERT(authActor && injected);
        UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(status), static_cast<ui32>(Ydb::StatusIds::UNAVAILABLE),
            "A transient source lookup must not become permanent Login SCHEME_ERROR");
        // The same unchanged durable source succeeds once navigation recovers.
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(env.LoginStatus("/Root", User, Password)),
            static_cast<ui32>(Ydb::StatusIds::SUCCESS));
    }

    Y_UNIT_TEST(MissingDatabaseRemainsSchemeError) {
        NTestHelpers::TEnv<> env(User, Password, NTestHelpers::ERuntimeMode::Simulated);
        env.GetRuntime().GetAppData(0).AuthConfig.SetDomainLoginOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(env.LoginStatus("/Root", User, Password)),
            static_cast<ui32>(Ydb::StatusIds::SUCCESS));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(env.LoginStatus("/Root/does-not-exist-kikimr27516", User, Password)),
            static_cast<ui32>(Ydb::StatusIds::SCHEME_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(env.LoginStatus("/Root", User, Password)),
            static_cast<ui32>(Ydb::StatusIds::SUCCESS));
    }

    Y_UNIT_TEST(WrongPasswordRemainsUnauthorized) {
        NTestHelpers::TEnv<> env(User, Password, NTestHelpers::ERuntimeMode::Simulated);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(env.LoginStatus("/Root", User, "wrongpassword")),
            static_cast<ui32>(Ydb::StatusIds::UNAUTHORIZED));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(env.LoginStatus("/Root", User, Password)),
            static_cast<ui32>(Ydb::StatusIds::SUCCESS));
    }
}

}
