#include "replica_local_writer.h"
#include "worker.h"

#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/common/replica_local.h>
#include <ydb/core/tx/replication/ydb_proxy/topic_message.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/table_creator/table_creator.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NService {
namespace {

NKikimrSchemeOp::TColumnDescription CheckpointColumn(const char* name, const char* type) {
    NKikimrSchemeOp::TColumnDescription column;
    column.SetName(name);
    column.SetType(type);
    column.SetNotNull(true);
    return column;
}

TString QuoteIdentifier(TStringBuf name) {
    TString quoted("`");
    for (char c : name) {
        if (c == '`' || c == '\\') {
            quoted += '\\';
        }
        quoted += c;
    }
    quoted += '`';
    return quoted;
}

class TReplicaLocalWriter final : public TActorBootstrapped<TReplicaLocalWriter> {
    struct TDocumentChange {
        ui64 Offset = 0;
        bool Erase = false;
        std::optional<TString> Value;
    };

public:
    TReplicaLocalWriter(TString database, TString table, const TPathId& pathId, ui64 controllerTabletId)
        : Database(std::move(database))
        , Table(QuoteIdentifier(table))
        , Checkpoint(QuoteIdentifier(TStringBuilder() << Database << ReplicaLocalCheckpointSuffix))
        , CheckpointKeyPrefix(TStringBuilder() << controllerTabletId << ':' << pathId.OwnerId << ':' << pathId.LocalPathId << ':')
        , UserToken(NACLib::TUserToken(MakeReplicaLocalWriterSid(pathId), {}).SerializeAsString())
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWorker::TEvHandshake, Handle);
            hFunc(TEvTableCreator::TEvCreateTableResponse, Handle);
            hFunc(TEvWorker::TEvData, Handle);
            hFunc(TEvWorker::TEvTerminateWriter, Handle);
            hFunc(NKqp::TEvKqp::TEvQueryResponse, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Handle(TEvWorker::TEvHandshake::TPtr& ev) {
        Worker = ev->Sender;
        NACLib::TDiffACL acl;
        acl.ClearAccess();
        acl.SetInterruptInheritance(true);
        Register(CreateTableCreator({".metadata", TString(ReplicaLocalCheckpointTable)},
            {CheckpointColumn("Source", "Utf8"), CheckpointColumn("NextOffset", "Uint64")}, {"Source"},
            NKikimrServices::REPLICATION_SERVICE, Nothing(), Database, true, Nothing(), acl));
    }

    void Handle(TEvTableCreator::TEvCreateTableResponse::TPtr& ev) {
        if (!ev->Get()->Success) {
            return Fail(ev->Get()->Issues.ToOneLineString());
        }
        Send(Worker, new TEvWorker::TEvHandshake());
    }

    void Handle(TEvWorker::TEvData::TPtr& ev) {
        THashMap<ui64, TDocumentChange> documents;
        const auto& data = *ev->Get();
        for (const auto& message : data.Records) {
            NJson::TJsonValue json;
            if (!NJson::ReadJsonTree(message.GetData(), &json)) {
                return Fail("Malformed document change");
            }
            if (!json.Has("key")) {
                if (json.Has("resolved")) {
                    continue;
                }
                return Fail("The replica-local full-text prototype requires a fixed source schema");
            }
            const auto& key = json["key"];
            if (!key.IsArray() || key.GetArray().size() != 1
                    || !key.GetArray().front().IsUInteger()) {
                return Fail("Invalid Uint64 document key");
            }
            TDocumentChange change;
            change.Offset = message.GetOffset();
            change.Erase = json.Has("erase");
            if (!change.Erase) {
                if (!json["newImage"].Has("value")) {
                    return Fail("Document change has no value image");
                }
                const auto& value = json["newImage"]["value"];
                if (!value.IsNull()) {
                    if (!value.IsString()) {
                        return Fail("Document value is not Utf8");
                    }
                    change.Value = value.GetString();
                }
            }
            documents.insert_or_assign(key.GetArray().front().GetUInteger(), std::move(change));
        }
        if (documents.empty()) {
            Send(Worker, new TEvWorker::TEvPoll());
            return;
        }

        const auto& last = data.Records.back();
        const auto nextOffset = last.GetOffset() + last.GetLogicalMessageCount();
        NYdb::TParamsBuilder params;
        auto& changes = params.AddParam("$changes");
        changes.BeginList();
        for (const auto& [key, document] : documents) {
            changes.AddListItem().BeginStruct();
            changes.AddMember("key").Uint64(key);
            if (document.Value) {
                changes.AddMember("value").OptionalUtf8(std::string(document.Value->data(), document.Value->size()));
            } else {
                changes.AddMember("value").EmptyOptional(NYdb::EPrimitiveType::Utf8);
            }
            changes.AddMember("removed").Bool(document.Erase);
            changes.AddMember("src_offset").Uint64(document.Offset);
            changes.EndStruct();
        }
        changes.EndList().Build();
        const TString source = TStringBuilder() << CheckpointKeyPrefix << data.Source;
        params.AddParam("$source").Utf8(source).Build();
        params.AddParam("$next").Uint64(nextOffset).Build();
        // The base and index changes commit with the document offset.
        Execute(
            TStringBuilder() << "DECLARE $changes AS List<Struct<key:Uint64,value:Utf8?,removed:Bool,src_offset:Uint64>>;\n"
                << "DECLARE $source AS Utf8; DECLARE $next AS Uint64;\n"
                << "$committed = SELECT NextOffset FROM " << Checkpoint << " WHERE Source = $source;\n"
                << "$pending = SELECT * FROM AS_TABLE($changes) "
                << "WHERE src_offset >= COALESCE($committed, 0ul);\n"
                << "DELETE FROM " << Table << " ON SELECT key FROM $pending WHERE removed;\n"
                << "UPSERT INTO " << Table << " SELECT key, value FROM $pending WHERE NOT removed;\n"
                << "UPSERT INTO " << Checkpoint << " (Source, NextOffset) "
                << "VALUES ($source, MAX_OF($next, COALESCE($committed, 0ul)));",
            params.Build());
    }

    void Handle(TEvWorker::TEvTerminateWriter::TPtr&) {
        Send(Worker, new TEvWorker::TEvGone(TEvWorker::TEvGone::DONE));
        PassAway();
    }

    void Handle(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev) {
        const auto& response = ev->Get()->Record;
        if (response.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            const auto status = response.GetYdbStatus();
            const auto gone = status == Ydb::StatusIds::ABORTED
                    || status == Ydb::StatusIds::OVERLOADED
                    || status == Ydb::StatusIds::UNAVAILABLE
                    || status == Ydb::StatusIds::TIMEOUT
                    || status == Ydb::StatusIds::UNDETERMINED
                ? TEvWorker::TEvGone::UNAVAILABLE : TEvWorker::TEvGone::SCHEME_ERROR;
            Send(Worker, new TEvWorker::TEvGone(gone, response.GetResponse().ShortDebugString()));
            PassAway();
            return;
        }
        Send(Worker, new TEvWorker::TEvPoll());
    }

    void Execute(TString query, const NYdb::TParams& params) {
        auto event = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
        auto& request = *event->Record.MutableRequest();
        event->Record.SetUserToken(UserToken);
        request.SetDatabase(Database);
        request.SetIsInternalCall(true);
        request.SetKeepSession(false);
        request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        request.SetQuery(std::move(query));
        request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        request.MutableTxControl()->set_commit_tx(true);
        const auto& proto = NYdb::TProtoAccessor::GetProtoMap(params);
        request.MutableYdbParameters()->insert(proto.begin(), proto.end());
        request.MutableQueryCachePolicy()->set_keep_in_cache(true);
        Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), event.Release());
    }

    void Fail(const TString& error) {
        Send(Worker, new TEvWorker::TEvGone(TEvWorker::TEvGone::SCHEME_ERROR, error));
        PassAway();
    }

    const TString Database;
    const TString Table;
    const TString Checkpoint;
    const TString CheckpointKeyPrefix;
    const TString UserToken;
    TActorId Worker;
};

} // namespace

IActor* CreateReplicaLocalWriter(const TString& database, const TString& table, const TPathId& pathId, ui64 controllerTabletId) {
    return new TReplicaLocalWriter(database, table, pathId, controllerTabletId);
}

} // namespace NKikimr::NReplication::NService
