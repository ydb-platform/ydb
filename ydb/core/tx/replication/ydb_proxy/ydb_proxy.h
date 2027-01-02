#pragma once

#include "authentication.h"
#include "topic_message.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/secret/secret.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/export/export.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>

#include <ydb/core/base/defs.h>
#include <ydb/core/base/events.h>

#include <optional>

namespace NKikimrReplication {
    class TStaticCredentials;
    class TIamCredentials;
}

namespace NKikimr::NReplication {

#pragma push_macro("RemoveDirectory")
#undef RemoveDirectory

struct TEvYdbProxy {
    #define EV_REQUEST_RESPONSE(name) \
        Ev##name##Request, \
        Ev##name##Response

    enum EEv {
        EvBegin = EventSpaceBegin(TKikimrEvents::ES_YDB_PROXY),

        EvScheme,
        EV_REQUEST_RESPONSE(MakeDirectory),
        EV_REQUEST_RESPONSE(RemoveDirectory),
        EV_REQUEST_RESPONSE(DescribePath),
        EV_REQUEST_RESPONSE(ListDirectory),
        EV_REQUEST_RESPONSE(ModifyPermissions),

        EvTable = EvBegin + 1 * 100,
        EvCreateSessionResponse,
        EV_REQUEST_RESPONSE(CreateTable),
        EV_REQUEST_RESPONSE(DropTable),
        EV_REQUEST_RESPONSE(AlterTable),
        EV_REQUEST_RESPONSE(CopyTable),
        EV_REQUEST_RESPONSE(CopyTables),
        EV_REQUEST_RESPONSE(RenameTables),
        EV_REQUEST_RESPONSE(DescribeTable),

        EvTopic = EvBegin + 2 * 100,
        EV_REQUEST_RESPONSE(CreateTopic),
        EV_REQUEST_RESPONSE(AlterTopic),
        EV_REQUEST_RESPONSE(DropTopic),
        EV_REQUEST_RESPONSE(DescribeTopic),
        EV_REQUEST_RESPONSE(DescribeConsumer),
        EV_REQUEST_RESPONSE(CreateTopicReader),
        EvTopicReaderGone,
        EV_REQUEST_RESPONSE(ReadTopic),
        EV_REQUEST_RESPONSE(CommitOffset),
        EvEndTopicPartition,
        EvStartTopicReadingSession,
        EvTopicReaderStatus,

        EvExport = EvBegin + 3 * 100,
        EV_REQUEST_RESPONSE(ExportToS3),
        EV_REQUEST_RESPONSE(GetExportToS3Operation),
        EV_REQUEST_RESPONSE(CancelOperation),
        EV_REQUEST_RESPONSE(ForgetOperation),

        EvSecret = EvBegin + 4 * 100,
        EV_REQUEST_RESPONSE(DescribeSecret),
        EV_REQUEST_RESPONSE(ReadSecret),

        EvEnd,
    };

    #undef EV_REQUEST_RESPONSE

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_YDB_PROXY), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_YDB_PROXY)");

    template <typename TDerived, ui32 EventType, typename... Args>
    struct TGenericRequest: public std::tuple<Args...>, public TEventLocal<TDerived, EventType> {
        using TTupleArgs = std::tuple<Args...>;

        explicit TGenericRequest(Args... args)
            : std::tuple<Args...>(args...)
        {
        }

        const TTupleArgs& GetArgs() const {
            return *this;
        }

        TTupleArgs&& GetArgs() {
            return std::move(*this);
        }

        using TBase = TGenericRequest<TDerived, EventType, Args...>;
    };

    template <typename TDerived, ui32 EventType>
    struct TGenericRequest<TDerived, EventType, void>: public TEventLocal<TDerived, EventType> {
        using TBase = TGenericRequest<TDerived, EventType, void>;
    };

    template <typename T>
    class THasOutFunc {
        template <typename U>
        static constexpr std::false_type Detect(...);

        template <typename U, typename = decltype(std::declval<U>().Out(std::declval<IOutputStream&>()))>
        static constexpr std::true_type Detect(int);

    public:
        static constexpr bool Value = decltype(Detect<T>(0))::value;
    };

    template <typename TDerived, ui32 EventType, typename T>
    struct TGenericResponse: public TEventLocal<TDerived, EventType> {
        using TResult = T;
        using TAsyncResult = NThreading::TFuture<TResult>;

        TResult Result;

        template <typename... Args>
        explicit TGenericResponse(Args&&... args)
            : Result(std::forward<Args>(args)...)
        {
        }

        TString ToString() const override {
            auto ret = TStringBuilder() << this->ToStringHeader();
            if constexpr (THasOutFunc<TResult>::Value) {
                ret << " { Result: ";
                Result.Out(ret.Out);
                ret << " }";
            }
            return ret;
        }

        using TBase = TGenericResponse<TDerived, EventType, T>;
    };

    struct TEvTopicReaderGone: public TGenericResponse<TEvTopicReaderGone, EvTopicReaderGone, NYdb::TStatus> {
        enum class EFailureKind {
            Unspecified,
            DataError,
        };

        using TBase::TBase;
        EFailureKind FailureKind = EFailureKind::Unspecified;

        TEvTopicReaderGone(NYdb::TStatus status, EFailureKind kind)
            : TBase(std::move(status))
            , FailureKind(kind)
        {}
    };

    struct TTopicReaderSettings: private NYdb::NTopic::TReadSessionSettings {
        using TSelf = TTopicReaderSettings;
        using TBase = NYdb::NTopic::TReadSessionSettings;

        TTopicReaderSettings()
            : TBase()
        {
            AutoPartitioningSupport(true);
        }

        const TBase& GetBase() const {
            return *this;
        }

        FLUENT_SETTING_DEFAULT(bool, AutoCommit, true);
        FLUENT_SETTING_DEFAULT(bool, ReportStats, false);
        FLUENT_SETTING_DEFAULT(bool, RetryOnSchemeError, false);
        FLUENT_SETTING_DEFAULT(EAuthFailurePolicy, AuthFailurePolicy, EAuthFailurePolicy::SourceRejectionOnly);
        FLUENT_SETTING_DEFAULT(bool, FailOnDataLoss, false);
        FLUENT_SETTING_DEFAULT(bool, CheckStatusForDataLoss, false);

        #define PROXY_METHOD(name) \
            template <typename... Args> \
            TSelf& name(Args&&... args) { \
                return static_cast<TSelf&>(TBase::name(std::forward<Args>(args)...)); \
            } \
            Y_SEMICOLON_GUARD

        PROXY_METHOD(ConsumerName);
        PROXY_METHOD(AppendTopics);
        PROXY_METHOD(MaxMemoryUsageBytes);
        PROXY_METHOD(Decompress);

        #undef PROXY_METHOD
    };

    struct TReadTopicSettings {
        using TSelf = TReadTopicSettings;

        // This option allows you to postpone the auto-commit of read messages. All previously
        // read messages will be commited upon subsequent receipt of TEvPoll with SkipCommit set to false.
        FLUENT_SETTING_DEFAULT(bool, SkipCommit, false);
    };

    struct TReadTopicResult {
        explicit TReadTopicResult(const NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent& event) {
            PartitionId = event.GetPartitionSession()->GetPartitionId();
            Messages.reserve(event.GetMessagesCount());
            if (event.HasCompressedMessages()) {
                for (const auto& msg : event.GetCompressedMessages()) {
                    Messages.emplace_back(msg);
                }
            } else {
                for (const auto& msg : event.GetMessages()) {
                    Messages.emplace_back(msg);
                }
            }
        }

        TReadTopicResult(ui64 partitionId, TVector<TTopicMessage>&& messages)
            : PartitionId(partitionId)
            , Messages(std::move(messages))
        {
        }

        void Out(IOutputStream& out) const;

        ui64 PartitionId;
        TVector<TTopicMessage> Messages;
    };

    struct TEndTopicPartitionResult {
        explicit TEndTopicPartitionResult(const NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent& event)
            : PartitionId(event.GetPartitionSession()->GetPartitionId())
            , AdjacentPartitionsIds(event.GetAdjacentPartitionIds().begin(), event.GetAdjacentPartitionIds().end())
            , ChildPartitionsIds(event.GetChildPartitionIds().begin(), event.GetChildPartitionIds().end())
        {
        }

        TEndTopicPartitionResult(ui64 partitionId, TVector<ui64>&& adjacentPartitionIds, TVector<ui64>&& childPartitionIds)
            : PartitionId(partitionId)
            , AdjacentPartitionsIds(std::move(adjacentPartitionIds))
            , ChildPartitionsIds(std::move(childPartitionIds))
        {
        }

        void Out(IOutputStream& out) const;

        ui64 PartitionId;
        TVector<ui64> AdjacentPartitionsIds;
        TVector<ui64> ChildPartitionsIds;
    };

    struct TEvEndTopicPartition: public TGenericResponse<TEvEndTopicPartition, EvEndTopicPartition, TEndTopicPartitionResult> {
        using TBase::TBase;
    };

    struct TStartTopicReadingSessionResult {
        explicit TStartTopicReadingSessionResult(const NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent& event)
            : ReadSessionId(event.GetPartitionSession()->GetReadSessionId())
            , CommittedOffset(event.GetCommittedOffset())
            , ReadOffset(event.GetReadOffset())
            , RetainedStartOffset(event.GetRetainedStartOffset())
        {
        }

        TStartTopicReadingSessionResult(const TString& readSessionId, ui64 committedOffset, std::optional<ui64> retainedStartOffset)
            : ReadSessionId(readSessionId)
            , CommittedOffset(committedOffset)
            , ReadOffset(committedOffset)
            , RetainedStartOffset(retainedStartOffset)
        {
        }

        void Out(IOutputStream& out) const;

        TString ReadSessionId;
        ui64 CommittedOffset;
        ui64 ReadOffset;
        std::optional<ui64> RetainedStartOffset;
    };

    struct TEvStartTopicReadingSession: public TGenericResponse<TEvStartTopicReadingSession, EvStartTopicReadingSession, TStartTopicReadingSessionResult> {
        using TBase::TBase;
    };

    struct TTopicReaderStatusResult {
        TString ReadSessionId;
        ui64 ReadOffset;
    };

    struct TEvTopicReaderStatus: public TGenericResponse<TEvTopicReaderStatus, EvTopicReaderStatus, TTopicReaderStatusResult> {
        using TBase::TBase;
    };

    #define DEFINE_GENERIC_REQUEST(name, ...) \
        struct TEv##name##Request: public TGenericRequest<TEv##name##Request, Ev##name##Request, __VA_ARGS__> { \
            using TBase::TBase; \
        }

    #define DEFINE_GENERIC_RESPONSE(name, result_t) \
        struct TEv##name##Response: public TGenericResponse<TEv##name##Response, Ev##name##Response, result_t> { \
            using TBase::TBase; \
        }

    #define DEFINE_GENERIC_REQUEST_RESPONSE(name, result_t, ...) \
        DEFINE_GENERIC_REQUEST(name, __VA_ARGS__); \
        DEFINE_GENERIC_RESPONSE(name, result_t)

    // Scheme
    DEFINE_GENERIC_REQUEST_RESPONSE(MakeDirectory, NYdb::TStatus, TString, NYdb::NScheme::TMakeDirectorySettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(RemoveDirectory, NYdb::TStatus, TString, NYdb::NScheme::TRemoveDirectorySettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(DescribePath, NYdb::NScheme::TDescribePathResult, TString, NYdb::NScheme::TDescribePathSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(ListDirectory, NYdb::NScheme::TListDirectoryResult, TString, NYdb::NScheme::TListDirectorySettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(ModifyPermissions, NYdb::TStatus, TString, NYdb::NScheme::TModifyPermissionsSettings);
    // Table
    DEFINE_GENERIC_RESPONSE(CreateSession, NYdb::NTable::TCreateSessionResult);
    DEFINE_GENERIC_REQUEST_RESPONSE(CreateTable, NYdb::TStatus, TString, NYdb::NTable::TTableDescription, NYdb::NTable::TCreateTableSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(DropTable, NYdb::TStatus, TString, NYdb::NTable::TDropTableSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(AlterTable, NYdb::TStatus, TString, NYdb::NTable::TAlterTableSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(CopyTable, NYdb::TStatus, TString, TString, NYdb::NTable::TCopyTableSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(CopyTables, NYdb::TStatus, TVector<NYdb::NTable::TCopyItem>, NYdb::NTable::TCopyTablesSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(RenameTables, NYdb::TStatus, TVector<NYdb::NTable::TRenameItem>, NYdb::NTable::TRenameTablesSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(DescribeTable, NYdb::NTable::TDescribeTableResult, TString, NYdb::NTable::TDescribeTableSettings);
    // Topic
    DEFINE_GENERIC_REQUEST_RESPONSE(CreateTopic, NYdb::TStatus, TString, NYdb::NTopic::TCreateTopicSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(AlterTopic, NYdb::TStatus, TString, NYdb::NTopic::TAlterTopicSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(DropTopic, NYdb::TStatus, TString, NYdb::NTopic::TDropTopicSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(DescribeTopic, NYdb::NTopic::TDescribeTopicResult, TString, NYdb::NTopic::TDescribeTopicSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(DescribeConsumer, NYdb::NTopic::TDescribeConsumerResult, TString, TString, NYdb::NTopic::TDescribeConsumerSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(CreateTopicReader, TActorId, TTopicReaderSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(ReadTopic, TReadTopicResult, TReadTopicSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(CommitOffset, NYdb::TStatus, std::string, ui64, std::string, ui64, NYdb::NTopic::TCommitOffsetSettings);

    DEFINE_GENERIC_REQUEST_RESPONSE(ExportToS3, NYdb::NExport::TExportToS3Response, NYdb::NExport::TExportToS3Settings);
    DEFINE_GENERIC_REQUEST_RESPONSE(GetExportToS3Operation, NYdb::NExport::TExportToS3Response, NYdb::TOperation::TOperationId);
    DEFINE_GENERIC_REQUEST_RESPONSE(CancelOperation, NYdb::TStatus, NYdb::TOperation::TOperationId);
    DEFINE_GENERIC_REQUEST_RESPONSE(ForgetOperation, NYdb::TStatus, NYdb::TOperation::TOperationId);

    // Secret
    DEFINE_GENERIC_REQUEST_RESPONSE(DescribeSecret, NYdb::NSecret::TDescribeSecretResult, TString, NYdb::NScheme::TDescribePathSettings);
    DEFINE_GENERIC_REQUEST_RESPONSE(ReadSecret, NYdb::NSecret::TReadSecretResult, TString, NYdb::NSecret::TReadSecretSettings);

    #undef DEFINE_GENERIC_REQUEST_RESPONSE
    #undef DEFINE_GENERIC_RESPONSE
    #undef DEFINE_GENERIC_REQUEST

}; // TEvYdbProxy

#pragma pop_macro("RemoveDirectory")

IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl = false, const TString& caCert = {});
IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert, const TString& token);
IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert,
    const NKikimrReplication::TStaticCredentials& credentials);
IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert,
    const NKikimrReplication::TIamCredentials& credentials);

IActor* CreateLocalYdbProxy(const TString& database);

}
