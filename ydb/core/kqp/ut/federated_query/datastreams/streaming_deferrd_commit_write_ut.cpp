#include "common.h"
#include "pending_commit_checkpoint_proxy.h"

#include <ydb/core/base/path.h>
#include <ydb/core/fq/libs/checkpoint_storage/proto/graph_description.pb.h>
#include <ydb/core/kqp/ut/federated_query/common/common.h>

#include <ydb/services/scheme_secret/resolver.h>

#include <fmt/format.h>
#include <yql/essentials/providers/common/structured_token/yql_token_builder.h>

namespace NKikimr::NKqp {

using namespace fmt::literals;
using namespace NFederatedQueryTest;
using namespace NTestUtils;
using namespace NYdb;
using namespace NYdb::NFederatedTopic;
using namespace NYdb::NTopic;

Y_UNIT_TEST_SUITE(KqpStreamingQueriesWithDeferredCommits) {
    template <typename TClient>
    TDeferredPublication CreatePublication(const TString& extId, const TString& writerIdentity, TClient& client) {
        const auto result = client.BeginPublication(extId, TBeginPublicationSettings().WriterIdentity(writerIdentity)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        auto publication = result.GetPublication();
        UNIT_ASSERT(publication.ExtPublicationId);
        UNIT_ASSERT_VALUES_EQUAL(*publication.ExtPublicationId, extId);
        return publication;
    }

    template <typename TClient>
    void CommitPublication(const ui64 intId, TClient& client) {
        const auto result = client.Publish(TDeferredPublication(intId)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
    }

    Y_UNIT_TEST_QUAD_F(PqGatewayApiForDeferredCommits, LocalTopics, Cancel, TStreamingTestFixture) {
        LogSettings.AddLogPriority(NKikimrServices::PERSQUEUE, NActors::NLog::PRI_DEBUG);
        auto* flags = SetupAppConfig().MutableFeatureFlags();
        flags->SetEnableTopicDeferredPublish(true);
        flags->SetEnableRelativePaths(true);

        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(outputTopicName, std::nullopt, LocalTopics);

        constexpr char pqSourceName[] = "pqSourceName";
        if constexpr (!LocalTopics) {
            CreatePqSource(pqSourceName);
        }

        constexpr char testUser[] = "test@builtin";
        if constexpr (LocalTopics) {
            ExecQuery(TStringBuilder() << "GRANT ALL ON `/Root` TO `" << testUser << "`");
        } else {
            ExecExternalQuery(TStringBuilder() << "GRANT ALL ON `" << YDB_DATABASE << "` TO `" << testUser << "`");
        }

        TTopicClientSettings settings;
        TFederatedTopicClientSettings federatedSettings;
        settings.Database(TEST_DATABASE);
        federatedSettings.Database(TEST_DATABASE);
        if constexpr (LocalTopics) {
            const auto credentials = NYql::CreateStructuredTokenCredentialsFactory()->Create(
                NYql::ComposeStructuredTokenJsonForTransientTokenAuth(NACLib::TUserToken(testUser, {}).SerializeAsString()));
            settings.CredentialsProviderFactory(credentials);
            federatedSettings.CredentialsProviderFactory(credentials);
        } else {
            settings.Database(YDB_DATABASE);
            settings.DiscoveryEndpoint(YDB_ENDPOINT);
            settings.AuthToken(testUser);
            federatedSettings.Database(YDB_DATABASE);
            federatedSettings.DiscoveryEndpoint(YDB_ENDPOINT);
            federatedSettings.AuthToken(testUser);
        }

        const TIntrusivePtr<NYql::IPqGateway> pqGateway = SetupRealPqGateway();
        const auto federatedClient = pqGateway->GetFederatedTopicClient(*PqGatewayDriver, federatedSettings);
        const NYql::IDeferredPublishClient::TPtr publishClient = pqGateway->GetDeferredPublishClient(*PqGatewayDriver, settings);

        {
            const auto result = publishClient->ListPublications().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT(result.GetPublications().empty());
        }

        constexpr char publicationExtId[] = "publicationId";
        constexpr char publicationWriter[] = "testWriter";
        TDeferredPublication publication = CreatePublication(publicationExtId, publicationWriter, *publishClient);

        // Validate creation via sdk client
        const std::shared_ptr<TDeferredPublishClient> sdkClient = GetDeferredPublishClient(LocalTopics, testUser);
        const auto otherPublication = CreatePublication("otherPublication", "otherWriter", *sdkClient);
        {
            const auto result = publishClient->ListPublications().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetPublications().size(), 2);
            for (const auto& summary : result.GetPublications()) {
                if (summary.IntPublicationId == publication.IntPublicationId) {
                    UNIT_ASSERT_VALUES_EQUAL(summary.ExtPublicationId, publicationExtId);
                    UNIT_ASSERT_VALUES_EQUAL(summary.WriterIdentity, publicationWriter);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(summary.IntPublicationId, otherPublication.IntPublicationId);
                    UNIT_ASSERT_VALUES_EQUAL(summary.ExtPublicationId, "otherPublication");
                    UNIT_ASSERT_VALUES_EQUAL(summary.WriterIdentity, "otherWriter");
                }
            }
        }
        {
            const auto result =
                publishClient->ListPublications(TListPublicationsSettings().WriterIdentity(publicationWriter)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetPublications().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetPublications()[0].IntPublicationId, publication.IntPublicationId);
        }
        {
            const auto result = publishClient->ListPublications(TListPublicationsSettings().WriterIdentity("unknownWriter")).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT(result.GetPublications().empty());
        }
        {
            const auto result = sdkClient->DescribePublication(publication).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            const auto& info = result.GetPublication();
            UNIT_ASSERT_VALUES_EQUAL(info.ExtPublicationId, publicationExtId);
            UNIT_ASSERT_VALUES_EQUAL(info.WriterIdentity, publicationWriter);
            UNIT_ASSERT_VALUES_EQUAL(info.CreatedBy, testUser);
            UNIT_ASSERT_VALUES_EQUAL(info.Destinations.size(), 0);
        }

        const auto writeSession = federatedClient->CreateWriteSession(
            TFederatedWriteSessionSettings(TWriteSessionSettings().Codec(ECodec::RAW).Path(outputTopicName)));
        const auto disposition = TInstant::Now();

        bool dataWritten = false;
        while (true) {
            writeSession->WaitEvent().Wait();
            auto event = writeSession->GetEvent();
            UNIT_ASSERT(event);

            if (std::holds_alternative<TSessionClosedEvent>(*event)) {
                auto sessionClosedEvent = std::get<TSessionClosedEvent>(std::move(*event));
                UNIT_FAIL("Unexpected session closed event: " << sessionClosedEvent.DebugString());
            } else if (std::holds_alternative<TWriteSessionEvent::TReadyToAcceptEvent>(*event)) {
                auto readyToAcceptEvent = std::get<TWriteSessionEvent::TReadyToAcceptEvent>(std::move(*event));
                if (!dataWritten) {
                    dataWritten = true;
                    TWriteMessage message("test_data");
                    message.DeferredPublication(publication);
                    writeSession->Write(std::move(readyToAcceptEvent.ContinuationToken), std::move(message));
                }
            } else if (std::holds_alternative<TWriteSessionEvent::TAcksEvent>(*event)) {
                auto acksEvent = std::get<TWriteSessionEvent::TAcksEvent>(std::move(*event));
                UNIT_ASSERT(dataWritten);
                UNIT_ASSERT_VALUES_EQUAL(acksEvent.Acks.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(acksEvent.Acks[0].State, TWriteSessionEvent::TWriteAck::EEventState::EES_WRITTEN_IN_TX);
                break;
            } else {
                UNIT_FAIL("Unexpected event: " << event->index());
            }
        }

        writeSession->Close(TDuration::Zero());

        // Validate path registration
        {
            const auto result = sdkClient->DescribePublication(publication).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            const auto& info = result.GetPublication();
            UNIT_ASSERT_VALUES_EQUAL(info.ExtPublicationId, publicationExtId);
            UNIT_ASSERT_VALUES_EQUAL(info.WriterIdentity, publicationWriter);
            UNIT_ASSERT_VALUES_EQUAL(info.Destinations.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(info.Destinations[0].TopicPath,
                CanonizePath(TStringBuilder() << (LocalTopics ? TEST_DATABASE : YDB_DATABASE) << "/" << outputTopicName));
        }

        Sleep(TDuration::Seconds(1));

        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 0, LocalTopics);
        if constexpr (Cancel) {
            const auto result = publishClient->CancelPublication(publication).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            EnsureTopicEndOffset(outputTopicName, /* endOffset */ 0, LocalTopics);
            WriteTopicMessage(outputTopicName, "visible_data", /* partition */ 0, LocalTopics);
            ReadTopicMessage(outputTopicName, "visible_data", disposition, LocalTopics);
        } else {
            CommitPublication(publication.IntPublicationId, *publishClient);
            ReadTopicMessage(outputTopicName, "test_data", disposition, LocalTopics);
        }
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 1, LocalTopics);

        // Validate that next publish returns NOT_FOUND
        {
            const auto result = publishClient->Publish(publication).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::NOT_FOUND, result.GetIssues().ToOneLineString());
        }
        {
            const auto result = publishClient->CancelPublication(publication).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::NOT_FOUND, result.GetIssues().ToOneLineString());
        }
        {
            const auto result = publishClient->ListPublications().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetPublications().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetPublications()[0].IntPublicationId, otherPublication.IntPublicationId);
        }
        {
            const auto result = publishClient->CancelPublication(otherPublication).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }
        {
            const auto result = publishClient->ListPublications().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT(result.GetPublications().empty());
        }
    }

    std::vector<TPublicationSummary> ValidatePublicationsCount(const ui64 count, const TString& queryName, TDeferredPublishClient& client) {
        const auto result = client.ListPublications().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());

        std::vector<TPublicationSummary> found;
        found.reserve(count);
        for (const auto& publication : result.GetPublications()) {
            if (publication.ExtPublicationId.contains(queryName)) {
                found.emplace_back(publication);
                UNIT_ASSERT_STRING_CONTAINS(publication.WriterIdentity.value_or(""), queryName);
            }
        }

        if (found.size() != count) {
            TStringBuilder description;
            for (const auto& publication : found) {
                description << "{" << publication.IntPublicationId << " = " << publication.ExtPublicationId << "} " << Endl;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(found.size(), count, description);
        }

        return found;
    }

    void WaitForPublicationWrites(
        ui64 count, const TString& queryName, TDeferredPublishClient& client, std::optional<ui64> previousPublication = std::nullopt) {
        const auto deadline = TInstant::Now() + TStreamingTestFixture::TEST_OPERATION_TIMEOUT;
        WaitFor(TStreamingTestFixture::TEST_OPERATION_TIMEOUT, "deferred topic writes", [&](TString& error) {
            const auto listTimeout = deadline - TInstant::Now();
            if (!listTimeout) {
                return false;
            }
            auto list = client.ListPublications(TListPublicationsSettings().ClientTimeout(listTimeout));
            UNIT_ASSERT_C(list.Wait(deadline), "Timed out listing publications for " << queryName);
            const auto result = list.ExtractValue();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            ui64 registered = 0;
            for (const auto& publication : result.GetPublications()) {
                if (!publication.ExtPublicationId.contains(queryName) || publication.IntPublicationId == previousPublication) {
                    continue;
                }

                const auto describeTimeout = deadline - TInstant::Now();
                if (!describeTimeout) {
                    return false;
                }
                auto description = client.DescribePublication(
                    TDeferredPublication(publication.IntPublicationId), TDescribePublicationSettings().ClientTimeout(describeTimeout));
                UNIT_ASSERT_C(description.Wait(deadline), "Timed out describing publication " << publication.IntPublicationId);
                const auto info = description.ExtractValue();
                UNIT_ASSERT_C(info.IsSuccess(), info.GetIssues().ToString());
                if (!info.GetPublication().Destinations.empty()) {
                    ++registered;
                }
            }

            error = TStringBuilder() << registered << " / " << count << " publications registered writes for " << queryName;
            return registered >= count;
        });
    }

    void WaitForDeferredWriteAck(TStreamingTestFixture & fixture, i64 minUnpublishedBytes = 1) {
        // Registration precedes the write. Only the deferred sink contributes unpublished bytes.
        const auto sink = fixture.GetCounters()->GetSubgroup("subsystem", "DqSinkTracker")->GetSubgroup("sink", "PqSink");
        const auto unpublished = sink->GetCounter("DeferredPublication/UnpublishedDataSize");
        const auto inFlyData = sink->GetCounter("InFlyData");
        WaitFor(TStreamingTestFixture::TEST_OPERATION_TIMEOUT, "deferred write acknowledgement", [&] {
            return unpublished->Val() >= minUnpublishedBytes && inFlyData->Val() == 0;
        });
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryWithDeferredComitPublicationCreation, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto firstOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName1";
        const auto secondOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName2";
        CreateScopedTopicExt(inputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(firstOutputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(secondOutputTopicName, std::nullopt, LocalTopics);

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                $data = SELECT * FROM {pq_source}`{input_topic}`;

                INSERT INTO {pq_source}`{first_output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT Data || "-first" FROM $data;

                INSERT INTO {pq_source}`{second_output_topic}` SELECT Data || "-second" FROM $data;
            END DO;)", "query_name"_a = queryName,
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "first_output_topic"_a = firstOutputTopicName, "second_output_topic"_a = secondOutputTopicName,
            "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds()));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        constexpr ui64 TESTS_COUNT = 2;
        for (ui64 i = 0; i < TESTS_COUNT; ++i) {
            const auto disposition = TInstant::Now();
            WriteTopicMessage(inputTopicName, TStringBuilder() << "test-" << i, /* partition */ 0, LocalTopics);
            ReadTopicMessage(secondOutputTopicName, TStringBuilder() << "test-" << i << "-second", disposition, LocalTopics);

            WaitForPublicationWrites(1, queryName, *sdkClient);
            UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), i + 1);
            ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
            EnsureTopicEndOffset(firstOutputTopicName, /* endOffset */ i, LocalTopics);

            // Arm the next hold before releasing this checkpoint, including for the final DROP.
            const auto unblockNextCheckpoint = BlockCheckpointCreation(std::pair(1, i + 2));
            unblockCheckpoints();
            WaitCheckpointUpdate(checkpointId, std::pair(1, i + 1));
            unblockCheckpoints = unblockNextCheckpoint;
            ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
            ReadTopicMessage(firstOutputTopicName, TStringBuilder() << "test-" << i << "-first", disposition, LocalTopics);
        }

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "test-f", /* partition */ 0, LocalTopics);
        ReadTopicMessage(secondOutputTopicName, "test-f-second", disposition, LocalTopics);

        WaitForPublicationWrites(1, queryName, *sdkClient);
        ValidatePublicationsCount(1, queryName, *sdkClient);
        WaitForDeferredWriteAck(*this);

        ExecQuery(fmt::format(R"(
            DROP STREAMING QUERY `{query_name}`;)", "query_name"_a = queryName));

        EnsureTopicEndOffset(firstOutputTopicName, /* endOffset */ TESTS_COUNT, LocalTopics);
    }

    void ValidateCheckpointAuthReferences(TStreamingTestFixture & fixture, bool localTopics, bool schemaSecrets) {
        const auto results = fixture.ExecQuery("SELECT graph_description FROM `.metadata/streaming/checkpoints/checkpoints_graphs_description`");
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        TResultSetParser rows(results[0]);
        UNIT_ASSERT(rows.RowsCount());
        size_t authCount = 0;
        while (rows.TryNextRow()) {
            NFq::NProto::TCheckpointGraphDescription description;
            UNIT_ASSERT(description.ParseFromString(*rows.ColumnParser(0).GetOptionalString()));
            UNIT_ASSERT(description.GetGraph().GetSecureParams().empty());
            for (const auto& task : description.GetGraph().GetTasks()) {
                for (const auto& [name, auth] : task.GetSecureParams()) {
                    Y_UNUSED(name);
                    ++authCount;
                    const auto parser = NYql::CreateStructuredTokenParser(auth);
                    UNIT_ASSERT_VALUES_EQUAL(parser.ToBuilder().RemoveSecrets().ToJson(), auth);
                    if (localTopics) {
                        UNIT_ASSERT(parser.HasTransientToken());
                        UNIT_ASSERT(parser.GetTransientToken().empty());
                    } else {
                        TSet<TString> references;
                        parser.ListReferences(references);
                        UNIT_ASSERT_VALUES_EQUAL(references.size(), 1);
                        UNIT_ASSERT(references.contains(schemaSecrets ? "/Root/secret_local_password" : "secret_local_password"));
                    }
                }
            }
        }
        UNIT_ASSERT(authCount);
    }

    Y_UNIT_TEST_QUAD_F(DropStreamingQueryCancelsOpenPublications, LocalTopics, SchemaSecrets, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
        featureFlags.SetEnableExactlyOnceTopicsWriting(true);
        featureFlags.SetEnableTopicDeferredPublish(true);

        const auto inputTopic = TStringBuilder() << Name_ << "Input";
        const TString outputTopic1 = TStringBuilder() << Name_ << "Output1";
        const TString outputTopic2 = TStringBuilder() << Name_ << "Output2";
        CreateScopedTopicExt(inputTopic, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopic1, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopic2, std::nullopt, LocalTopics);
        std::shared_ptr<TDeferredPublishClient> client;
        TString source;
        if constexpr (LocalTopics) {
            client = GetDeferredPublishClient(true, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth("pqSource", SchemaSecrets);
            source = "`pqSource`.";
            client = GetDeferredPublishClient(false, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        const TString unrelatedPublication = MakeExternalName("unrelated-publication");
        const auto unrelated = CreatePublication(unrelatedPublication, unrelatedPublication, *client);

        for (bool stopBeforeDrop : { false, true }) {
            const auto disposition = TInstant::Now();
            const auto queryName = TStringBuilder() << Name_ << (stopBeforeDrop ? "Stopped" : "Running");
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `{query}` WITH (CHECKPOINT_INTERVAL = "PT1H") AS
                DO BEGIN
                    INSERT INTO {source}`{output1}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                    SELECT * FROM {source}`{input}`;
                    INSERT INTO {source}`{output2}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                    SELECT * FROM {source}`{input}`;
                END DO;
            )", "query"_a = queryName, "source"_a = source, "input"_a = inputTopic, "output1"_a = outputTopic1, "output2"_a = outputTopic2));
            CheckScriptExecutionsCount(1, 1);
            Sleep(TDuration::Seconds(1));
            WriteTopicMessage(inputTopic, "unpublished", 0, LocalTopics);
            WaitFor(TEST_OPERATION_TIMEOUT, "both sink publications are open", [&] {
                const auto result = client->ListPublications().ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return result.GetPublications().size() == 3;
            });
            const auto publications = ValidatePublicationsCount(2, queryName, *client);
            WaitFor(TEST_OPERATION_TIMEOUT, "both publications have registered their topic writes", [&] {
                for (const auto& publication : publications) {
                    const auto result = client->DescribePublication(TDeferredPublication(publication.IntPublicationId)).ExtractValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                    if (result.GetPublication().Destinations.empty()) {
                        return false;
                    }
                }
                return true;
            });
            UNIT_ASSERT(publications[0].WriterIdentity);
            const TString writer(*publications[0].WriterIdentity);
            // DROP must also remove generations without their own graph description.
            CreatePublication(writer + ":999:0", writer, *client);

            ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
            ExecQuery("GRANT ALL ON `/Root/.metadata` TO `" BUILTIN_ACL_ROOT "`");
            ExecQuery("GRANT ALL ON `/Root/.metadata/streaming` TO `" BUILTIN_ACL_ROOT "`");
            ValidateCheckpointAuthReferences(*this, LocalTopics, SchemaSecrets);

            if (stopBeforeDrop) {
                ExecQuery(fmt::format("ALTER STREAMING QUERY `{}` SET (RUN = FALSE);", queryName));
                CheckScriptExecutionsCount(1, 0);
                ValidatePublicationsCount(3, queryName, *client);
            }
            ExecQuery(fmt::format("DROP STREAMING QUERY `{}`;", queryName));
            ValidatePublicationsCount(0, queryName, *client);
            ValidatePublicationsCount(/* count */ 1, unrelatedPublication, *client);
            CheckScriptExecutionsCount(0, 0);
            for (const auto* table : { "checkpoints_metadata", "checkpoints_graphs_description", "coordinators_sync" }) {
                const auto results = ExecQuery(fmt::format("SELECT COUNT(*) FROM `.metadata/streaming/checkpoints/{}`", table));
                TResultSetParser rows(results.at(0));
                UNIT_ASSERT(rows.TryNextRow());
                UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser(0).GetUint64(), 0);
            }
            // Canceled data must stay invisible, and later writes must be readable.
            for (const auto& outputTopic : { outputTopic1, outputTopic2 }) {
                WriteTopicMessage(outputTopic, "visible-after-drop", 0, LocalTopics);
                ReadTopicMessage(outputTopic, "visible-after-drop", disposition, LocalTopics);
            }
        }
        const auto canceled = client->CancelPublication(unrelated).ExtractValueSync();
        UNIT_ASSERT_C(canceled.IsSuccess(), canceled.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN_F(CheckpointDeletionAfterSecretDeletion, Gc, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
        featureFlags.SetEnableExactlyOnceTopicsWriting(true);
        featureFlags.SetEnableTopicDeferredPublish(true);

        const auto inputTopic = TStringBuilder() << Name_ << "Input";
        const auto outputTopic = TStringBuilder() << Name_ << "Output";
        CreateScopedTopicExt(inputTopic, std::nullopt, /* local */ true);
        CreateScopedTopic(outputTopic);
        CreatePqSourceBasicAuth("pqSource", /* useSchemaSecrets */ true);
        auto client = GetDeferredPublishClient(false, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        const auto queryName = TStringBuilder() << Name_ << "Query";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query}` WITH (CHECKPOINT_INTERVAL = "PT1H") AS
            DO BEGIN
                INSERT INTO `pqSource`.`{output}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM `{input}`;
            END DO;
        )", "query"_a = queryName, "input"_a = inputTopic, "output"_a = outputTopic));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopic, "unpublished", 0, /* local */ true);
        WaitFor(TEST_OPERATION_TIMEOUT, "sink publication is open", [&] {
            const auto result = client->ListPublications().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetPublications().size() == 1;
        });
        const auto publications = ValidatePublicationsCount(1, queryName, *client);
        ExecQuery(fmt::format("ALTER STREAMING QUERY `{}` SET (RUN = FALSE);", queryName));
        CheckScriptExecutionsCount(1, 0);
        ExecQuery("DROP SECRET `/Root/secret_local_password`;");
        WaitFor(TEST_OPERATION_TIMEOUT, "deleted secret cannot be resolved", [&] {
            const auto result = NSecret::DescribeSecret({ "/Root/secret_local_password" },
                MakeIntrusive<NACLib::TUserToken>(BUILTIN_ACL_ROOT, TVector<NACLib::TSID>{}), TEST_DATABASE, GetRuntime().GetActorSystem(0))
                                    .GetValueSync();
            return result.Status != Ydb::StatusIds::SUCCESS;
        });

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery("GRANT ALL ON `/Root/.metadata/streaming` TO `" BUILTIN_ACL_ROOT "`");
        if constexpr (Gc) {
            CreateTopic(outputTopic, std::nullopt, /* local */ true);
            const auto checkpointId = GetStreamingQueryCheckpointId(queryName);
            ExecQuery(fmt::format(R"(
                ALTER STREAMING QUERY `{query}` SET (FORCE = TRUE, RUN = TRUE, CHECKPOINT_INTERVAL = "PT1S") AS
                DO BEGIN
                    INSERT INTO `{output}` SELECT * FROM `{input}`;
                END DO;
            )", "query"_a = queryName, "input"_a = inputTopic, "output"_a = outputTopic));
            CheckScriptExecutionsCount(2, 1);
            // Waiting for the oldest checkpoint to advance also requires ordinary GC to finish.
            WaitCheckpointUpdate(checkpointId);
            const auto results = ExecQuery("SELECT COUNT(*) FROM `.metadata/streaming/checkpoints/checkpoints_graphs_description`");
            TResultSetParser rows(results.at(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser(0).GetUint64(), 1);
        }
        ExecQuery(fmt::format("DROP STREAMING QUERY `{}`;", queryName));
        CheckScriptExecutionsCount(0, 0);
        for (const auto* table : { "checkpoints_metadata", "checkpoints_graphs_description", "coordinators_sync" }) {
            const auto results = ExecQuery(fmt::format("SELECT COUNT(*) FROM `.metadata/streaming/checkpoints/{}`", table));
            TResultSetParser rows(results.at(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser(0).GetUint64(), 0);
        }
        // Cleanup failed, but DROP completed. Remove the publication using independent credentials.
        ValidatePublicationsCount(1, queryName, *client);
        const auto canceled = client->CancelPublication(TDeferredPublication(publications.front().IntPublicationId)).ExtractValueSync();
        UNIT_ASSERT_C(canceled.IsSuccess(), canceled.GetIssues().ToString());
        if constexpr (Gc) {
            DropTopic(outputTopic, /* local */ true);
        }
    }

    Y_UNIT_TEST_TWIN_F(CheckpointGcCancelsRemovedSinkPublications, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
        featureFlags.SetEnableExactlyOnceTopicsWriting(true);
        featureFlags.SetEnableTopicDeferredPublish(true);

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        const auto inputTopic = TStringBuilder() << Name_ << "Input";
        const auto outputTopic = TStringBuilder() << Name_ << "Output";
        CreateScopedTopicExt(inputTopic, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopic, std::nullopt, LocalTopics);

        std::shared_ptr<TDeferredPublishClient> client;
        TString source;
        if constexpr (LocalTopics) {
            client = GetDeferredPublishClient(true, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth("pqSource", /* useSchemaSecrets */ true);
            source = "`pqSource`.";
            client = GetDeferredPublishClient(false, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }
        const auto queryName = TStringBuilder() << Name_ << "Query";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query}` WITH (CHECKPOINT_INTERVAL = "PT1H") AS
            DO BEGIN
                INSERT INTO {source}`{output}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM {source}`{input}`;
            END DO;
        )", "query"_a = queryName, "source"_a = source, "input"_a = inputTopic, "output"_a = outputTopic));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));
        const auto checkpointId = GetStreamingQueryCheckpointId(queryName);
        WriteTopicMessage(inputTopic, "unpublished", 0, LocalTopics);
        WaitFor(TEST_OPERATION_TIMEOUT, "sink publication is open", [&] {
            const auto result = client->ListPublications().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetPublications().size() == 1;
        });
        const auto publications = ValidatePublicationsCount(1, queryName, *client);
        UNIT_ASSERT(publications[0].WriterIdentity);
        const TString writer(*publications[0].WriterIdentity);
        CreatePublication(writer + ":0:0", writer, *client);
        const auto retained = CreatePublication(writer + ":999:0", writer, *client);

        // Replacing the deferred sink avoids its startup cleanup: the old graph's
        // last checkpoint must trigger cancellation through checkpoint GC.
        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query}` SET (FORCE = TRUE, CHECKPOINT_INTERVAL = "PT1S") AS
            DO BEGIN
                INSERT INTO {source}`{output}` SELECT * FROM {source}`{input}`;
            END DO;
        )", "query"_a = queryName, "source"_a = source, "input"_a = inputTopic, "output"_a = outputTopic));
        CheckScriptExecutionsCount(2, 1);
        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryCheckpointId(queryName), checkpointId);
        WaitFor(TEST_OPERATION_TIMEOUT, "old graph publications are canceled by GC", [&] {
            const auto result = client->ListPublications().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetPublications().size() == 1;
        });
        ValidatePublicationsCount(1, queryName, *client);
        const auto retainedResult = client->DescribePublication(retained).ExtractValueSync();
        UNIT_ASSERT_C(retainedResult.IsSuccess(), retainedResult.GetIssues().ToString());
        ExecQuery(fmt::format("DROP STREAMING QUERY `{}`;", queryName));
        const auto canceled = client->CancelPublication(retained).ExtractValueSync();
        UNIT_ASSERT_C(canceled.IsSuccess(), canceled.GetIssues().ToString());
    }

    // Test that a graph without checkpoints commits its exactly-once write on finish.
    Y_UNIT_TEST_TWIN_F(StreamingQueryDeferredComitPublicationWithoutCheckpoints, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(inputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName, std::nullopt, LocalTopics);

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.DisableCheckpoints = "TRUE";
                INSERT INTO {pq_source}`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM {pq_source}`{input_topic}`
                LIMIT 2;
            END DO;)", "query_name"_a = queryName,
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "message1", /* partition */ 0, LocalTopics);

        Sleep(TDuration::Seconds(2));

        ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 0, LocalTopics);

        WriteTopicMessage(inputTopicName, "message2", /* partition */ 0, LocalTopics);
        ReadTopicMessages(outputTopicName, { "message1", "message2" }, disposition, /* sort */ false, LocalTopics);
        ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);

        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(1, 0);
    }

    // If some exactly once egress task has no checkpoint dependencies, it effect should be commited on subgraph finish
    Y_UNIT_TEST_TWIN_F(StreamingQuerySubgraphWithoutCheckpoints, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        const auto finiteOutputTopicName = TStringBuilder() << Name_ << "OutputTopicNameFinite";
        CreateScopedTopicExt(inputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(finiteOutputTopicName, std::nullopt, LocalTopics);

        constexpr char tableName[] = "streamingQuerySubgraphWithoutCheckpointsInputTable";
        ExecQuery(fmt::format(R"(
                CREATE TABLE `{table_name}` (
                    Data String NOT NULL,
                    PRIMARY KEY (Data)
                );
            )", "table_name"_a = tableName));
        ExecQuery(fmt::format(R"(
                UPSERT INTO `{table_name}` (Data) VALUES ("finite_message1"), ("finite_message2");
            )", "table_name"_a = tableName));

        constexpr char pqSourceName[] = "pqSourceName";
        if constexpr (!LocalTopics) {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
        }

        const auto disposition = TInstant::Now();
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO {pq_source}`{output_topic}` SELECT * FROM {pq_source}`{input_topic}`;

                INSERT INTO {pq_source}`{finite_output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM {table};
            END DO;)", "query_name"_a = queryName,
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "finite_output_topic"_a = finiteOutputTopicName, "table"_a = tableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "message1", /* partition */ 0, LocalTopics);
        ReadTopicMessage(outputTopicName, "message1", disposition, LocalTopics);
        ReadTopicMessages(finiteOutputTopicName, { "finite_message1", "finite_message2" }, disposition, /* sort */ true, LocalTopics);

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 2));
    }

    // When query has checkpoints, finite results must be published only on final checkpoint
    Y_UNIT_TEST_QUAD_F(StreamingQueryWithFiniteResultAndCheckpoints, LocalTopics, ModernChannels, TStreamingWithSchemaSecretsTestFixture) {
        NodeCount = 2;
        DqChannelsVersion = ModernChannels ? 2 : 1;
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto firstOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName1";
        const auto secondOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName2";
        CreateScopedTopicExt(inputTopicName, TCreateTopicSettings().PartitioningSettings(2, 2), LocalTopics);
        CreateScopedTopicExt(firstOutputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(secondOutputTopicName, std::nullopt, LocalTopics);

        constexpr char tableName[] = "outputTable";
        ExecQuery(fmt::format(R"(
                CREATE TABLE `{table_name}` (
                    Data String NOT NULL,
                    PRIMARY KEY (Data)
                );
            )", "table_name"_a = tableName));

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        // Keep checkpoint timing independent of query setup and message delivery.
        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE"; -- Enable `LIMIT` operator in at-least-once semantic
                PRAGMA ydb.MaxTasksPerStage = "2"; -- Ensure configuration where one of channels will be remote, and one local
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }}
                ] @@;

                $data = SELECT * FROM {pq_source}`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        event String
                    )
                ) LIMIT 2;

                $grouped = SELECT
                    event,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $data
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event;

                $processed = SELECT Unwrap(event || "-" || time || "-" || count) AS Data FROM $grouped;

                INSERT INTO {pq_source}`{first_output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM $processed;

                INSERT INTO {pq_source}`{second_output_topic}` SELECT * FROM $processed;

                UPSERT INTO `{table}` SELECT * FROM $processed;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(),
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "first_output_topic"_a = firstOutputTopicName, "second_output_topic"_a = secondOutputTopicName, "table"_a = tableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto disposition = TInstant::Now();
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        const auto seqNo = GetLastCheckpointSeqNo(checkpointId);
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", /* partition */ 0, LocalTopics);
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})", /* partition */ 1, LocalTopics);
        ReadTopicMessages(secondOutputTopicName, { "A-2025-08-24T00:00:00.000000Z-1", "A-2025-08-25T00:00:00.000000Z-1" }, disposition,
            /* sort */ true, LocalTopics);

        // Check table data (should be flushed on finish)
        {
            Sleep(TDuration::Seconds(1));
            const auto& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = tableName));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

            ui64 index = 0;
            const std::vector expected = { "A-2025-08-24T00:00:00.000000Z-1", "A-2025-08-25T00:00:00.000000Z-1" };
            CheckScriptResult(results[0], 1, 2, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), expected[index++]);
            });
        }

        // Expected graph state now:
        // [source stage, finished] -> [limit stage, finished] -> [group by stage + 2x PQ sinks, waiting sink{1}] -> [table sink stage, finished]
        // Checkpoint will be injected into source stage and must pass all stages

        UNIT_ASSERT_VALUES_EQUAL(CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2), seqNo);
        ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        EnsureTopicEndOffset(firstOutputTopicName, /* endOffset */ 0, LocalTopics);

        unblockCheckpoints();
        WaitCheckpointUpdate(checkpointId, std::pair(1, seqNo));
        ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
        ReadTopicMessages(firstOutputTopicName, { "A-2025-08-24T00:00:00.000000Z-1", "A-2025-08-25T00:00:00.000000Z-1" }, disposition,
            /* sort */ true, LocalTopics);

        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(1, 0);

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 4));
    }

    Y_UNIT_TEST_TWIN_F(ExactlyOnceWritingWithMultipleSinks, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName1 = TStringBuilder() << Name_ << "OutputTopicName1";
        const auto outputTopicName2 = TStringBuilder() << Name_ << "OutputTopicName2";
        const auto outputTopicName3 = TStringBuilder() << Name_ << "OutputTopicName3";
        CreateScopedTopicExt(inputTopicName, TCreateTopicSettings().PartitioningSettings(2, 2), LocalTopics);
        CreateScopedTopicExt(outputTopicName1, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName2, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName3, std::nullopt, LocalTopics);

        constexpr char tableName[] = "exactlyOnceWritingWithMultipleSinkOutputTable";
        ExecQuery(fmt::format(R"(
                CREATE TABLE `{table_name}` (
                    Data String NOT NULL,
                    PRIMARY KEY (Data)
                );
            )", "table_name"_a = tableName));

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "2";
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }}
                ] @@;

                $data = SELECT * FROM {pq_source}`{input_topic}`;

                INSERT INTO {pq_source}`{output_topic1}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM $data;

                INSERT INTO {pq_source}`{output_topic2}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM $data;

                INSERT INTO {pq_source}`{output_topic3}` SELECT * FROM $data;

                UPSERT INTO `{table}` SELECT * FROM $data;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(),
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "output_topic1"_a = outputTopicName1, "output_topic2"_a = outputTopicName2, "output_topic3"_a = outputTopicName3,
            "table"_a = tableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "message1", /* partition */ 0, LocalTopics);
        WriteTopicMessage(inputTopicName, "message2", /* partition */ 1, LocalTopics);
        ReadTopicMessages(outputTopicName3, { "message1", "message2" }, disposition, /* sort */ true, LocalTopics);
        WaitForPublicationWrites(4, queryName, *sdkClient);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 1);
        ValidatePublicationsCount(/* count */ 4, queryName, *sdkClient);

        EnsureTopicEndOffset(outputTopicName1, /* endOffset */ 0, LocalTopics);
        EnsureTopicEndOffset(outputTopicName2, /* endOffset */ 0, LocalTopics);
        unblockCheckpoints();
        WaitCheckpointUpdate(checkpointId, std::pair(1, 1));
        ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);

        ReadTopicMessages(outputTopicName1, { "message1", "message2" }, disposition, /* sort */ true, LocalTopics);
        ReadTopicMessages(outputTopicName2, { "message1", "message2" }, disposition, /* sort */ true, LocalTopics);

        const auto& results = ExecQuery(fmt::format(R"(
            SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = tableName));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

        ui64 index = 0;
        CheckScriptResult(results[0], 1, 2, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), TStringBuilder() << "message" << ++index);
        });

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 2));
    }

    Y_UNIT_TEST_F(ExactlyOnceWritingWithMultipleSinksAndSameTopic, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(inputTopicName, TCreateTopicSettings().PartitioningSettings(2, 2));
        CreateScopedTopic(outputTopicName);

        constexpr char tableName[] = "exactlyOnceWritingWithMultipleSinksAndSameTopicOutputTable";
        ExecQuery(fmt::format(R"(
                CREATE TABLE `{table_name}` (
                    Data String NOT NULL,
                    PRIMARY KEY (Data)
                );
            )", "table_name"_a = tableName));

        constexpr char pqSourceName1[] = "pqSourceName1";
        constexpr char pqSourceName2[] = "pqSourceName2";
        constexpr char pqSourceName3[] = "pqSourceName3";
        CreatePqSourceBasicAuth(pqSourceName1, /* useSchemaSecrets  */ true);
        CreatePqSourceBasicAuth(pqSourceName2, /* useSchemaSecrets  */ true, /* createSecrets  */ false);
        CreatePqSourceBasicAuth(pqSourceName3, /* useSchemaSecrets  */ true, /* createSecrets  */ false);
        std::shared_ptr<TDeferredPublishClient> sdkClient =
            GetDeferredPublishClient(/* local */ false, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "2";
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }}
                ] @@;

                $data = SELECT * FROM `{pq_source1}`.`{input_topic}`;

                INSERT INTO `{pq_source1}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT Data || "-1" FROM $data;

                INSERT INTO `{pq_source2}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT Data || "-2" FROM $data;

                INSERT INTO `{pq_source3}`.`{output_topic}` SELECT * FROM $data;

                UPSERT INTO `{table}` SELECT * FROM $data;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source1"_a = pqSourceName1,
            "pq_source2"_a = pqSourceName2, "pq_source3"_a = pqSourceName3, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName,
            "table"_a = tableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "message1", /* partition */ 0);
        WriteTopicMessage(inputTopicName, "message2", /* partition */ 1);
        ReadTopicMessages(outputTopicName, { "message1", "message2" }, disposition, /* sort */ true);
        WaitForPublicationWrites(4, queryName, *sdkClient);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 1);
        ValidatePublicationsCount(/* count */ 4, queryName, *sdkClient);

        EnsureTopicEndOffset(outputTopicName, /* endOffset  */ 2);
        unblockCheckpoints();
        WaitCheckpointUpdate(checkpointId, std::pair(1, 1));
        ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);

        ReadTopicMessages(
            outputTopicName, { "message1", "message2", "message1-1", "message2-1", "message1-2", "message2-2" }, disposition, /* sort */ true);

        const auto& results = ExecQuery(fmt::format(R"(
            SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = tableName));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

        ui64 index = 0;
        CheckScriptResult(results[0], 1, 2, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), TStringBuilder() << "message" << ++index);
        });

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 2));
    }

    Y_UNIT_TEST_QUAD_F(RestartStreamingQueryWithExactlyOnceWriting, LocalTopics, ModernChannels, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        DqChannelsVersion = ModernChannels ? 2 : 1;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto firstOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName1";
        const auto secondOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName2";
        CreateScopedTopicExt(inputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(firstOutputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(secondOutputTopicName, std::nullopt, LocalTopics);

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                -- Test that offsets are recovered
                $pq_source = SELECT * FROM {pq_source}`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        event String
                    )
                );

                -- Test that state also recovered
                $grouped = SELECT
                    event,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $pq_source
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event;

                INSERT INTO {pq_source}`{first_output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT Unwrap(event || "-" || time || "-" || count) FROM $grouped;

                INSERT INTO {pq_source}`{second_output_topic}`
                SELECT Unwrap(event || "-" || time || "-" || count) FROM $grouped;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(),
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "first_output_topic"_a = firstOutputTopicName, "second_output_topic"_a = secondOutputTopicName));

        TInstant dispositionFirst = TInstant::Now();
        TInstant dispositionSecond = TInstant::Now();
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        // Write and read first message
        const TString publicationPrefix = TStringBuilder() << "__ydb_streaming:/Root/" << queryName << ':';
        std::optional<std::string> writerIdentity;
        i64 publicationGeneration = 0;
        std::function<void()> unblockNextCheckpoint;
        {
            WriteTopicMessages(inputTopicName,
                {
                    R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})",
                }, /* partition */ 0, LocalTopics);
            ReadTopicMessage(secondOutputTopicName, "A-2025-08-24T00:00:00.000000Z-1", dispositionSecond, LocalTopics);
            dispositionSecond = TInstant::Now();

            WaitForPublicationWrites(1, queryName, *sdkClient);
            UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 1);
            const auto publications = ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
            writerIdentity = publications[0].WriterIdentity;
            UNIT_ASSERT(writerIdentity);
            UNIT_ASSERT(TStringBuf(*writerIdentity).StartsWith(publicationPrefix));
            UNIT_ASSERT(TStringBuf(publications[0].ExtPublicationId).StartsWith(*writerIdentity + ':'));
            publicationGeneration = FromString<i64>(TStringBuf(publications[0].ExtPublicationId).RBefore(':').RAfter(':'));
            EnsureTopicEndOffset(firstOutputTopicName, /* endOffset */ 0, LocalTopics);

            unblockNextCheckpoint = BlockCheckpointCreation(std::pair(1, 2));
            unblockCheckpoints();
            WaitCheckpointUpdate(checkpointId, std::pair(1, 1));
            ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
            ReadTopicMessage(firstOutputTopicName, "A-2025-08-24T00:00:00.000000Z-1", dispositionFirst, LocalTopics);
            dispositionFirst = TInstant::Now();
        }

        const ui64 checkpointSeqNo = GetLastCheckpointSeqNo(checkpointId);
        UNIT_ASSERT_VALUES_EQUAL(checkpointSeqNo, 2);
        ui64 previousPublication = 0;

        // Write second message
        {
            WriteTopicMessage(inputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})", /* partition */ 0, LocalTopics);
            ReadTopicMessage(secondOutputTopicName, "A-2025-08-25T00:00:00.000000Z-1", dispositionSecond, LocalTopics);
            dispositionSecond = TInstant::Now();

            WaitForPublicationWrites(1, queryName, *sdkClient);
            previousPublication = ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient)[0].IntPublicationId;
            EnsureTopicEndOffset(firstOutputTopicName, /* endOffset */ 1, LocalTopics);
        }

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), checkpointSeqNo);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "B"})", /* partition */ 0, LocalTopics);

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        // Write and read third message
        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryCheckpointId(queryName), checkpointId);
        {
            WriteTopicMessage(inputTopicName, R"({"time": "2025-08-27T00:00:00.000000Z", "event": "A"})", /* partition */ 0, LocalTopics);
            ReadTopicMessages(secondOutputTopicName,
                { "A-2025-08-25T00:00:00.000000Z-1",   // Duplicated
                    "A-2025-08-26T00:00:00.000000Z-1", "B-2025-08-26T00:00:00.000000Z-1" }, dispositionSecond, /* sort */ true, LocalTopics);

            WaitForPublicationWrites(1, queryName, *sdkClient, previousPublication);
            UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), checkpointSeqNo);
            const auto publications = ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
            UNIT_ASSERT_VALUES_EQUAL(publications[0].WriterIdentity, writerIdentity);
            UNIT_ASSERT(TStringBuf(publications[0].ExtPublicationId).StartsWith(*writerIdentity + ':'));
            const auto newGeneration = FromString<i64>(TStringBuf(publications[0].ExtPublicationId).RBefore(':').RAfter(':'));
            UNIT_ASSERT_GT(newGeneration, publicationGeneration);
            EnsureTopicEndOffset(firstOutputTopicName, /* endOffset */ 1, LocalTopics);

            unblockNextCheckpoint();
            WaitCheckpointUpdate(checkpointId, std::pair(1, checkpointSeqNo));
            ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
            ReadTopicMessages(firstOutputTopicName, { "A-2025-08-25T00:00:00.000000Z-1", "A-2025-08-26T00:00:00.000000Z-1",
                                                        "B-2025-08-26T00:00:00.000000Z-1" }, dispositionFirst, /* sort */ true, LocalTopics);
        }
    }

    Y_UNIT_TEST_TWIN_F(RecoverPartiallyPublishedCheckpoint, PublishLocalFirst, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& flags = *SetupAppConfig().MutableFeatureFlags();
        flags.SetEnableExactlyOnceTopicsWriting(true);
        flags.SetEnableTopicDeferredPublish(true);
        flags.SetEnableStreamingQueriesCounters(false);

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        const auto externalOutput = MakeExternalName("externalOutput");
        CreateScopedTopicExt("inputTopic", std::nullopt, /* local */ true);
        CreateScopedTopicExt("localOutput", std::nullopt, /* local */ true);
        CreateScopedTopic(externalOutput);
        CreatePqSourceBasicAuth("pqSource", /* useSchemaSecrets */ true);
        const auto localClient = GetDeferredPublishClient(/* local */ true, BUILTIN_ACL_ROOT);
        const auto externalClient =
            GetDeferredPublishClient(/* local */ false, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));

        const auto resumeCheckpoints = BlockCheckpointCreation();
        TScopedPendingCommitCheckpointProxy checkpoints(GetRuntime());
        const auto queryName = MakeExternalName("partialPublish");
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (CHECKPOINT_INTERVAL = "PT1S") AS DO BEGIN
                $data = SELECT Data FROM inputTopic;
                INSERT INTO localOutput WITH (DELIVERY_GUARANTEE = "exactly_once") SELECT Data FROM $data;
                INSERT INTO pqSource.`{external_output}` WITH (DELIVERY_GUARANTEE = "exactly_once") SELECT Data FROM $data;
            END DO;)", "query_name"_a = queryName, "external_output"_a = externalOutput));
        const auto checkpointId = GetStreamingQueryCheckpointId(queryName);
        const std::vector<std::string> batch(/* count */ 2, "same");
        const auto batchBytes = batch.size() * batch.front().size();
        WriteTopicMessages("inputTopic", batch, /* partition */ 0, /* local */ true);
        WaitForPublicationWrites(/* count */ 1, queryName, *localClient);
        WaitForPublicationWrites(/* count */ 1, queryName, *externalClient);
        WaitForDeferredWriteAck(*this, 2 * batchBytes);
        resumeCheckpoints();
        WaitFor(TEST_OPERATION_TIMEOUT, "persisted PendingCommit checkpoint", [&] {
            return checkpoints.State->Stored.load() == 1;
        });
        UNIT_ASSERT(!checkpoints.State->Failed.load());
        EnsureTopicEndOffset("localOutput", /* endOffset */ 0, /* local */ true);
        EnsureTopicEndOffset(externalOutput, /* endOffset */ 0);

        const auto savedLocal = ValidatePublicationsCount(/* count */ 1, queryName, *localClient).front().IntPublicationId;
        const auto savedExternal = ValidatePublicationsCount(/* count */ 1, queryName, *externalClient).front().IntPublicationId;

        // This write is outside the saved checkpoint and must be replayed under a new publication.
        const std::string replayed = "replayed";
        WriteTopicMessage("inputTopic", replayed, /* partition */ 0, /* local */ true);
        const auto waitForNextPublication = [&](TDeferredPublishClient& client, ui64 saved) {
            WaitForPublicationWrites(/* count */ 2, queryName, client);
            const auto publications = ValidatePublicationsCount(/* count */ 2, queryName, client);
            return publications.front().IntPublicationId == saved ? publications.back().IntPublicationId : publications.front().IntPublicationId;
        };
        const auto staleLocal = waitForNextPublication(*localClient, savedLocal);
        const auto staleExternal = waitForNextPublication(*externalClient, savedExternal);
        WaitForDeferredWriteAck(*this, 2 * (batchBytes + replayed.size()));

        // Simulate one successful publish whose acknowledgement never reached the coordinator.
        CommitPublication(PublishLocalFirst ? savedLocal : savedExternal, PublishLocalFirst ? *localClient : *externalClient);
        EnsureTopicEndOffset("localOutput", PublishLocalFirst ? batch.size() : 0, /* local */ true);
        EnsureTopicEndOffset(externalOutput, PublishLocalFirst ? 0 : batch.size());

        ExecQuery(fmt::format("ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);", "query_name"_a = queryName));
        ExecQuery(fmt::format("ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);", "query_name"_a = queryName));
        WaitFor(TEST_OPERATION_TIMEOUT, "restored checkpoint recommitted by new coordinator", [&] {
            return checkpoints.State->Restored.load() && checkpoints.State->Recommitted.load();
        });
        WaitForPublicationWrites(/* count */ 1, queryName, *localClient, staleLocal);
        WaitForPublicationWrites(/* count */ 1, queryName, *externalClient, staleExternal);
        ValidatePublicationsCount(/* count */ 1, queryName, *localClient);
        ValidatePublicationsCount(/* count */ 1, queryName, *externalClient);
        ReadTopicMessages("localOutput", batch, TInstant::Zero(), /* sort */ false, /* local */ true);
        ReadTopicMessages(externalOutput, batch, TInstant::Zero());

        WriteTopicMessage("inputTopic", "after", /* partition */ 0, /* local */ true);
        checkpoints.ResumeCommit();
        checkpoints.ResumeCreation();
        WaitCheckpointUpdate(checkpointId);
        const std::vector<std::string> expected = { "same", "same", replayed, "after" };
        ReadTopicMessages("localOutput", expected, TInstant::Zero(), /* sort */ false, /* local */ true);
        ReadTopicMessages(externalOutput, expected, TInstant::Zero());
        ValidatePublicationsCount(/* count */ 0, queryName, *localClient);
        ValidatePublicationsCount(/* count */ 0, queryName, *externalClient);
        ExecQuery(fmt::format("DROP STREAMING QUERY `{query_name}`;", "query_name"_a = queryName));
    }

    Y_UNIT_TEST_TWIN_F(ExactlyOnceReadFromWithPendingWrite, Latest, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        auto& flags = *SetupAppConfig().MutableFeatureFlags();
        flags.SetEnableExactlyOnceTopicsWriting(true);
        flags.SetEnableTopicDeferredPublish(true);
        flags.SetEnableStreamingQueriesCounters(false);
        flags.SetEnableStreamingQueryReadFrom(true);
        flags.SetEnableStreamingQueryDisposition(false);

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        CreateScopedTopicExt("inputTopic", std::nullopt, /* local */ true);
        CreateScopedTopicExt("outputTopic", std::nullopt, /* local */ true);
        const auto client = GetDeferredPublishClient(/* local */ true, BUILTIN_ACL_ROOT);
        ExecQuery(R"(
            CREATE STREAMING QUERY rewindQuery WITH (CHECKPOINT_INTERVAL = "PT1S") AS DO BEGIN
                INSERT INTO outputTopic WITH (DELIVERY_GUARANTEE = "exactly_once") SELECT Data FROM inputTopic;
            END DO;)");
        const auto checkpointId = GetStreamingQueryCheckpointId("rewindQuery");
        WriteTopicMessage("inputTopic", "committed", /* partition */ 0, /* local */ true);
        ReadTopicMessage("outputTopic", "committed", TInstant::Zero(), /* local */ true);
        WaitCheckpointUpdate(checkpointId);

        ExecQuery(R"(ALTER STREAMING QUERY rewindQuery SET (CHECKPOINT_INTERVAL = "PT1H");)");
        WriteTopicMessage("inputTopic", "pending", /* partition */ 0, /* local */ true);
        WaitForPublicationWrites(/* count */ 1, "rewindQuery", *client);
        WaitForDeferredWriteAck(*this);
        EnsureTopicEndOffset("outputTopic", /* endOffset */ 1, /* local */ true);

        ExecQuery(fmt::format(R"(ALTER STREAMING QUERY rewindQuery SET (READ_FROM = {position}, CHECKPOINT_INTERVAL = "PT1S");)",
            "position"_a = Latest ? "LATEST" : "EARLIEST"));
        WaitCheckpointUpdate(checkpointId);
        WriteTopicMessage("inputTopic", "live", /* partition */ 0, /* local */ true);
        const std::vector<std::string> expected =
            Latest ? std::vector<std::string>{ "committed", "live" } : std::vector<std::string>{ "committed", "committed", "pending", "live" };
        ReadTopicMessages("outputTopic", expected, TInstant::Zero(), /* sort */ false, /* local */ true);
        WaitCheckpointUpdate(checkpointId);
        EnsureTopicEndOffset("outputTopic", expected.size(), /* local */ true);
        ValidatePublicationsCount(/* count */ 0, "rewindQuery", *client);
        ExecQuery("DROP STREAMING QUERY rewindQuery;");
    }

    Y_UNIT_TEST_F(RecoveryStreamingQueryWithExactlyOnceWriting, TStreamingWithSchemaSecretsTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableExactlyOnceTopicsWriting(true);

        auto pqGateway = SetupMockPqGateway();

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopic = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopic = TStringBuilder() << Name_ << "OutputTopicName";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic);
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(10);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "input_topic"_a = inputTopic, "output_topic"_a = outputTopic));

        CheckScriptExecutionsCount(1, 1);

        const auto readSession = pqGateway->WaitReadSession(inputTopic);
        auto writeSession = pqGateway->WaitWriteSession(outputTopic);
        auto& publicationController = pqGateway->GetDeferredPublishClientController();
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        readSession->AddDataReceivedEvent(0, "test_message1");
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        writeSession->EnsureEmpty();

        WaitCheckpointUpdate(checkpointId);
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        writeSession->ExpectMessage("test_message1");

        readSession->AddDataReceivedEvent(0, "test_message2");
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        writeSession->EnsureEmpty();

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        pqGateway->WaitReadSession(inputTopic)->AddDataReceivedEvent(0, "test_message3");
        writeSession = pqGateway->WaitWriteSession(outputTopic);
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        writeSession->EnsureEmpty();

        WaitCheckpointUpdate(checkpointId);
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        writeSession->ExpectMessage("test_message3");
    }

    Y_UNIT_TEST_TWIN_F(CommitRetryOnStreamingQueryRecovery, CloseReadSession, TStreamingWithSchemaSecretsTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableExactlyOnceTopicsWriting(true);

        auto pqGateway = SetupMockPqGateway();

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopic = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopic = TStringBuilder() << Name_ << "OutputTopicName";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic);
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(10);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "input_topic"_a = inputTopic, "output_topic"_a = outputTopic));

        CheckScriptExecutionsCount(1, 1);

        const auto readSession = pqGateway->WaitReadSession(inputTopic);
        auto writeSession = pqGateway->WaitWriteSession(outputTopic);
        auto& publicationController = pqGateway->GetDeferredPublishClientController();
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        publicationController.LockCommits();

        readSession->AddDataReceivedEvent(0, "test_message1");
        const auto seqNo = CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);

        publicationController.WaitCommits(/* count */ 1);
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL, seqNo);   // Checkpoint waits for publication commit
        publicationController.ClearCommits();
        writeSession->EnsureEmpty();

        if constexpr (CloseReadSession) {
            readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
            readSession->ExpectSessionClosed();
        } else {
            writeSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
            writeSession->ExpectSessionClosed();
        }

        // Commit must be retried with correct publication id
        publicationController.WaitCommits(/* count */ 1);
        publicationController.UnlockCommits();
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        writeSession->ExpectMessage("test_message1");

        // Check that checkpointing works for restarted query
        pqGateway->WaitReadSession(inputTopic)->AddDataReceivedEvent(0, "test_message2");
        writeSession = pqGateway->WaitWriteSession(outputTopic);
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 4);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        writeSession->EnsureEmpty();

        WaitCheckpointUpdate(checkpointId);
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        writeSession->ExpectMessage("test_message2");

        Sleep(TDuration::Seconds(1));

        {
            const auto& issues = GetStreamingQueryIssues(queryName);
            UNIT_ASSERT_STRING_CONTAINS(issues, "Test pq session failure");

            if constexpr (CloseReadSession) {
                UNIT_ASSERT_STRING_CONTAINS(issues, TStringBuilder() << "Read session to topic \\\"" << inputTopic << "\\\" was closed");
            } else {
                UNIT_ASSERT_STRING_CONTAINS(
                    issues, TStringBuilder() << "Write session to topic \\\"" << outputTopic << "\\\" was closed. Status: UNAVAILABLE");
            }
        }
    }

    Y_UNIT_TEST_TWIN_F(DeferredPublicationCreationFailure, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(inputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName, std::nullopt, LocalTopics);

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO {pq_source}`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM {pq_source}`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(),
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        TInstant disposition = TInstant::Now();
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        WriteTopicMessage(inputTopicName, "message1", /* partition */ 0, LocalTopics);
        WaitForPublicationWrites(1, queryName, *sdkClient);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 1);
        const std::vector<TPublicationSummary>& publications = ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 0, LocalTopics);

        // Externally create publication with next seq-no
        TString testExtId;
        {
            const TStringBuf extId = publications[0].ExtPublicationId;
            const auto sepPos = extId.rfind(":");
            UNIT_ASSERT(sepPos != TStringBuf::npos);
            UNIT_ASSERT_LE(sepPos + 1, extId.size());

            testExtId = TStringBuilder() << extId.SubString(0, sepPos) << ":"
                                         << FromString<ui64>(extId.SubString(sepPos + 1, extId.size() - sepPos)) + 1;
            CreatePublication(testExtId, testExtId, *sdkClient);
            ValidatePublicationsCount(/* count */ 2, queryName, *sdkClient);
            ValidatePublicationsCount(/* count */ 1, testExtId, *sdkClient);
        }

        const auto unblockNextCheckpoint = BlockCheckpointCreation(std::pair(1, 2));
        unblockCheckpoints();
        WaitCheckpointUpdate(checkpointId, std::pair(1, 1));
        ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        ValidatePublicationsCount(/* count */ 1, testExtId, *sdkClient);
        ReadTopicMessage(outputTopicName, "message1", disposition, LocalTopics);

        disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "message2", /* partition */ 0, LocalTopics);
        WaitForPublicationWrites(1, queryName, *sdkClient);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 2);
        ValidatePublicationsCount(/* count */ 2, queryName, *sdkClient);
        ValidatePublicationsCount(/* count */ 1, testExtId, *sdkClient);
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 1, LocalTopics);

        unblockNextCheckpoint();
        WaitCheckpointUpdate(checkpointId, std::pair(1, 2));
        ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        ValidatePublicationsCount(/* count */ 1, testExtId, *sdkClient);
        ReadTopicMessage(outputTopicName, "message2", disposition, LocalTopics);

        {
            const auto& issues = GetStreamingQueryIssues(queryName);
            UNIT_ASSERT_STRING_CONTAINS(issues, "Failed to create deferred publication. Status: ALREADY_EXISTS");
            UNIT_ASSERT_STRING_CONTAINS(issues, "Conflict with existing key.");
        }
    }

    Y_UNIT_TEST_TWIN_F(DeferredPublicationDoubleCommitIsOk, LocalTopics, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableTopicDeferredPublish(true);
            featureFlags.SetEnableStreamingQueriesCounters(false);
        }

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(inputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName, std::nullopt, LocalTopics);

        constexpr char pqSourceName[] = "pqSourceName";
        std::shared_ptr<TDeferredPublishClient> sdkClient;
        if constexpr (LocalTopics) {
            sdkClient = GetDeferredPublishClient(LocalTopics, BUILTIN_ACL_ROOT);
        } else {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
            sdkClient =
                GetDeferredPublishClient(LocalTopics, "", NYdb::CreateLoginCredentialsProviderFactory({ .User = "root", .Password = "1234" }));
        }

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO {pq_source}`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM {pq_source}`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(),
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.", "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        TInstant disposition = TInstant::Now();
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);

        WriteTopicMessage(inputTopicName, "message1", /* partition */ 0, LocalTopics);
        WaitForPublicationWrites(1, queryName, *sdkClient);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 1);
        const std::vector<TPublicationSummary>& publications = ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 0, LocalTopics);

        WaitForDeferredWriteAck(*this);

        // Commit publication in front of query
        {
            const auto checkpointSeqNo = GetLastCheckpointSeqNo(checkpointId);
            CommitPublication(publications[0].IntPublicationId, *sdkClient);
            ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
            ReadTopicMessage(outputTopicName, "message1", disposition, LocalTopics);
            UNIT_ASSERT_EQUAL(GetLastCheckpointSeqNo(checkpointId), checkpointSeqNo);
        }

        const auto unblockNextCheckpoint = BlockCheckpointCreation(std::pair(1, 2));
        unblockCheckpoints();
        WaitCheckpointUpdate(checkpointId, std::pair(1, 1));
        ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 1, LocalTopics);

        disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "message2", /* partition */ 0, LocalTopics);
        WaitForPublicationWrites(1, queryName, *sdkClient);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), 2);
        ValidatePublicationsCount(/* count */ 1, queryName, *sdkClient);
        EnsureTopicEndOffset(outputTopicName, /* endOffset */ 1, LocalTopics);

        unblockNextCheckpoint();
        WaitCheckpointUpdate(checkpointId, std::pair(1, 2));
        ValidatePublicationsCount(/* count */ 0, queryName, *sdkClient);
        ReadTopicMessage(outputTopicName, "message2", disposition, LocalTopics);

        // Query should not fail on double publication commit
        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryIssues(queryName), "{}");
    }

    Y_UNIT_TEST_F(DeferredPublicationCommitFailure, TStreamingWithSchemaSecretsTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableExactlyOnceTopicsWriting(true);
        const auto pqGateway = SetupMockPqGateway();

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(10);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        auto& publicationController = pqGateway->GetDeferredPublishClientController();

        publicationController.LockCommits();
        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(0, "message1");
        const auto seqNo = CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);

        auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        writeSession->EnsureEmpty();
        unblockCheckpoints();
        publicationController.WaitCommits(/* count */ 1);
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL, seqNo);   // Checkpoint waits for publication commit
        writeSession->EnsureEmpty();
        const auto unblockNextCheckpoint = BlockCheckpointCreation(std::pair(1, seqNo + 1));
        publicationController.AcceptCommits(EStatus::UNAVAILABLE, { NIssue::TIssue("Test commit failure") });

        // Commit must be retried after query restart with correct publication id
        publicationController.WaitCommits(/* count */ 1);
        publicationController.UnlockCommits();
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        writeSession->ExpectMessage("message1");
        writeSession->ExpectSessionClosed();
        WaitCheckpointUpdate(checkpointId, std::pair(1, seqNo));

        // Check that checkpointing works for restarted query
        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(0, "message2");
        const auto newWriteSession = pqGateway->WaitWriteSession(outputTopicName);
        UNIT_ASSERT(newWriteSession != writeSession);
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 4);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        newWriteSession->EnsureEmpty();

        unblockNextCheckpoint();
        WaitCheckpointUpdate(checkpointId, std::pair(1, seqNo + 1));
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        newWriteSession->ExpectMessage("message2");

        {
            const auto& issues = GetStreamingQueryIssues(queryName);
            UNIT_ASSERT_STRING_CONTAINS(issues, "Failed to commit deferred publication #1. Status: UNAVAILABLE");
            UNIT_ASSERT_STRING_CONTAINS(issues, "Test commit failure");
        }
    }

    Y_UNIT_TEST_F(MessageWriteFailure, TStreamingWithSchemaSecretsTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableExactlyOnceTopicsWriting(true);
        const auto pqGateway = SetupMockPqGateway(TMockPqGatewaySettings{ .LockWritingByDefault = true });

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(10);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        auto& publicationController = pqGateway->GetDeferredPublishClientController();

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(0, "message1");
        const auto seqNo = CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);

        auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        writeSession->LockAcks();
        writeSession->Unlock();
        writeSession->WaitAcks(/* count */ 1);
        writeSession->EnsureEmpty();
        unblockCheckpoints();
        WaitFor(TEST_OPERATION_TIMEOUT, "checkpoint start", [&] {
            return GetLastCheckpointSeqNo(checkpointId) == seqNo + 1;
        });
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL, seqNo);   // Checkpoint waits for acks
        writeSession->EnsureEmpty();
        const auto unblockNextCheckpoint = BlockCheckpointCreation(std::pair(1, seqNo + 1));
        writeSession->UnlockAcks(TWriteSessionEvent::TWriteAck::EES_DISCARDED);

        // Check that checkpointing works for restarted query
        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(0, "message2");
        auto newWriteSession = pqGateway->WaitWriteSession(outputTopicName);
        newWriteSession->Unlock();
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 4);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        newWriteSession->EnsureEmpty();

        unblockNextCheckpoint();
        WaitCheckpointUpdate(checkpointId, std::pair(1, seqNo));
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        newWriteSession->ExpectMessage("message2");
        writeSession->EnsureEmpty();   // There is no commits on failed publication

        UNIT_ASSERT_STRING_CONTAINS(GetStreamingQueryIssues(queryName), "Message with seqNo 0 was discarded");
    }

    Y_UNIT_TEST_F(DeferredPublicationRefreshOnCheckpoint, TStreamingWithSchemaSecretsTestFixture) {
        auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
        featureFlags.SetEnableExactlyOnceTopicsWriting(true);
        featureFlags.SetEnableStreamingQueriesCounters(false);
        const auto pqGateway = SetupMockPqGateway(TMockPqGatewaySettings{ .LockWritingByDefault = true });

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(10);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        auto& publicationController = pqGateway->GetDeferredPublishClientController();

        const auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, "message1");
        auto seqNo = CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);

        const auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        writeSession->LockAcks();
        writeSession->Unlock();
        writeSession->WaitAcks(/* count */ 1);
        writeSession->EnsureEmpty();

        writeSession->Lock();
        readSession->AddDataReceivedEvent(1, "message2");
        readSession->AddDataReceivedEvent(2, "message3");
        writeSession->WaitAcks(/* count */ 2);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), seqNo);

        const auto sink = GetCounters()->GetSubgroup("subsystem", "DqSinkTracker")->GetSubgroup("sink", "PqSink");
        const auto inFlyCheckpoints = sink->GetCounter("InFlyCheckpoints");
        const auto pendingAcks = sink->GetCounter("InFlyPendingAckCheckpoints");
        unblockCheckpoints();
        WaitFor(TEST_OPERATION_TIMEOUT, "checkpoint propagation to the blocked sink", [&] {
            return inFlyCheckpoints->Val() + pendingAcks->Val() == 1;
        });
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), seqNo + 1);

        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        writeSession->EnsureEmpty();

        // Add few messages after pending checkpoint
        readSession->AddDataReceivedEvent(3, "message4");
        readSession->AddDataReceivedEvent(4, "message5");
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL, seqNo);

        publicationController.LockCommits();
        writeSession->UnlockAcks();
        writeSession->Unlock();
        publicationController.WaitCommits(/* count */ 1);
        const auto activePublications = sink->GetCounter("DeferredPublication/InFlyActive");
        WaitFor(TEST_OPERATION_TIMEOUT, "new publication for messages after the checkpoint", [&] {
            return activePublications->Val() == 1;
        });
        publicationController.EnsureOpenedPublications(/* count */ 2, queryName);
        seqNo = CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL, seqNo);
        writeSession->EnsureEmpty();

        publicationController.AcceptCommits(EStatus::SUCCESS);
        publicationController.WaitCommits(/* count */ 1);
        publicationController.EnsureOpenedPublications(/* count */ 1, queryName);
        writeSession->ExpectMessages({ "message1", "message2", "message3" });
        UNIT_ASSERT(GetLastCheckpointSeqNo(checkpointId) == seqNo + 1);

        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL, seqNo);
        publicationController.UnlockCommits();
        publicationController.EnsureOpenedPublications(/* count */ 0, queryName);
        writeSession->ExpectMessages({ "message4", "message5" });
    }
}

}   // namespace NKikimr::NKqp
