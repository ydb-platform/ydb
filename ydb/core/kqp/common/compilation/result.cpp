#include "result.h"
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <util/charset/utf8.h>
#include <ydb/core/util/proto_duration.h>

namespace NKikimr::NKqp {

constexpr size_t QUERY_TEXT_LIMIT = 10240;

void TKqpCompileResult::SerializeTo(NKikimrKqp::TCompileCacheQueryInfo* to, std::optional<ui64> lastAccessedAt) const {
    SerializeCompileCacheQuery(to, Uid, Query.Get(), CompiledAt, CompilationDuration, Issues, CompileMeta, GetAccessCount(), lastAccessedAt);
}

std::shared_ptr<TKqpCompileResult> TKqpCompileResult::CopyWithUid(const TString& uid, TKqpQueryId query) const {
    auto userView = ReplayMessageUserView;
    if (userView) {
        *userView = WithReplayQueryId(*userView, uid);
    }
    auto copy = Make(uid, Status, Issues, MaxReadType, CompilationDuration, std::move(query), CompileMeta, NeedToSplit,
        CommandTagName, userView);
    copy->AllowCache = AllowCache;
    copy->UsedNewRbo = UsedNewRbo;
    copy->PreparedQuery = PreparedQuery;
    copy->CompiledAt = CompiledAt;
    return copy;
}

TString WithReplayQueryId(const TString& message, const TString& uid) {
    NJson::TJsonValue json;
    if (!NJson::ReadJsonTree(message, &json) || !json.IsMap()) {
        return message;
    }
    json.InsertValue("query_id", uid);
    return NJson::WriteJson(json, /*formatOutput=*/false);
}

void SerializeCompileCacheQuery(NKikimrKqp::TCompileCacheQueryInfo* to, const TString& uid,
    const TKqpQueryId* query, TInstant compiledAt, TDuration duration, const NYql::TIssues& issues,
    const TMaybe<NJson::TJsonValue>& meta, ui64 accesses, std::optional<ui64> lastAccessedAt) {
    to->SetQueryId(uid);
    to->SetAccessCount(accesses);
    to->SetCompiledQueryAt(compiledAt.MicroSeconds());
    if (lastAccessedAt) {
        to->SetLastAccessedAt(lastAccessedAt.value());
    }
    to->SetWarnings(issues.ToOneLineString());
    if (meta) {
        to->SetMetaInfo(NJson::WriteJson(*meta, false));
    }
    SetDuration(duration, *to->MutableCompilationDuration());
    if (query) {
        const TString& text = query->Text();
        if (text.size() > QUERY_TEXT_LIMIT) {
            const auto prefix = Utf8TruncateRobust(text, QUERY_TEXT_LIMIT);
            to->SetQuery(prefix.data(), prefix.size());
            to->SetIsTruncated(true);
        } else {
            to->SetQuery(text);
            to->SetIsTruncated(false);
        }

        to->SetUserSID(TString(query->UserSid()));
        to->SetDatabase(TString(query->Database()));
        to->SetQueryType(NKikimrKqp::EQueryType_Name(query->Settings().QueryType));
        to->SetSyntax(Ydb::Query::Syntax_Name(query->Settings().Syntax));
    }

}

} // namespace NKikimr::NKqp
