#pragma once

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <yql/essentials/sql/v1/translation/ddl_streaming_query.h>

namespace NKikimrSchemeOp {

class TStreamingQueryProperties;

}   // namespace NKikimrSchemeOp

namespace NYql::NPq::NProto {

class StreamingDisposition;

}   // namespace NYql::NPq::NProto

namespace NKikimr::NKqp {

class TStreamingQueryMeta {
public:
    struct TColumns {
        static inline constexpr char DatabaseId[] = "database_id";
        static inline constexpr char QueryPath[] = "query_path";
        static inline constexpr char State[] = "state";
        static inline constexpr char ExpireAt[] = "expire_at";
    };

    struct TOperations {
        static inline constexpr char Create[] = "create";
        static inline constexpr char Alter[] = "alter";
        static inline constexpr char Drop[] = "drop";
    };

    // Properties which crated during query translation
    using TSqlSettings = NSQLTranslationV1::TStreamingQuerySettings;

    struct TProperties {
        static inline constexpr char Run[] = "run";
        static inline constexpr char ResourcePool[] = "resource_pool";
        static inline constexpr char Force[] = "force";
        static inline constexpr char StreamingDisposition[] = "streaming_disposition";
        static inline constexpr char ReadFrom[] = "read_from";
        static inline constexpr char OutputFrom[] = "output_from";
        static inline constexpr char StreamingDispositionFromTime[] = "from_time";
        static inline constexpr char StreamingDispositionTimeAgo[] = "time_ago";
        static inline constexpr char WatermarkLateEventsPolicy[] = "watermark_late_events_policy";
        static inline constexpr char CheckpointInterval[] = "checkpoint_interval";
        static inline constexpr char StatsCollectionMode[] = "stats_collection_mode";

        // Internal query info
        static inline constexpr char QueryTextRevision[] = "__query_text_revision";
        static inline constexpr char StartPending[] = "__start_pending";
        static inline constexpr char CreatedBy[] = "__created_by";
        static inline constexpr char ModifiedBy[] = "__modified_by";
        static inline constexpr char StartedBy[] = "__started_by";
        static inline constexpr char StoppedBy[] = "__stopped_by";
        static inline constexpr char CreatedAt[] = "__created_at";
        static inline constexpr char ModifiedAt[] = "__modified_at";
        static inline constexpr char OperationOwnerUserToken[] = "__operation_owner_user_token";
        static inline constexpr char InflightOperation[] = "__inflight_operation";
    };

    static inline constexpr char InternalTablesPath[] = "streaming/queries";

    static TString GetTablesPath();
};

// Used for properties parsing after describing streaming query
class TStreamingQuerySettings {
public:
    TStreamingQuerySettings& FromProto(const NKikimrSchemeOp::TStreamingQueryProperties& info);

public:
    TString QueryText;
    bool Run = false;
    TString ResourcePool;
    ui64 QueryTextRevision = 0;
    bool StartPending = false;
    TString WatermarkLateEventsPolicy;
    std::shared_ptr<NYql::NPq::NProto::StreamingDisposition> StreamingDisposition;
    TString CheckpointIntervalString;
    std::optional<TDuration> CheckpointInterval;
    TString CreatedBy;
    TString ModifiedBy;
    TString StartedBy;
    TString StoppedBy;
    TInstant CreatedAt;
    TInstant ModifiedAt;
    TString InflightOperation;
    TString StatsCollectionModeString;
    std::optional<Ydb::Table::QueryStatsCollection::Mode> StatsCollectionMode;
};

}   // namespace NKikimr::NKqp
