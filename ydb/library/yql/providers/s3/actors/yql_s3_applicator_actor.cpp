#include "yql_s3_actors_util.h"
#include "yql_s3_applicator_actor.h"

#include <ydb/core/fq/libs/events/events.h>

#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/task_group.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_default_retry_policy.h>
#include <ydb/library/yql/providers/s3/common/util.h>
#include <ydb/library/yql/providers/s3/credentials/credentials.h>
#include <ydb/library/yql/providers/s3/proto/sink.pb.h>

#include <yql/essentials/utils/url_builder.h>
#include <yql/essentials/utils/yql_panic.h>

#ifdef THROW
#undef THROW
#endif
#include <library/cpp/xml/document/xml-document.h>

#include <queue>
#include <type_traits>

#define LOG_E(stream) \
    LOG_ERROR_S(*NActors::TlsActivationContext, NKikimrServices::FQ_RUN_ACTOR, "QueryId: " << QueryId << " TS3ApplicatorActor " << stream)
#define LOG_W(stream) \
    LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::FQ_RUN_ACTOR, "QueryId: " << QueryId << " TS3ApplicatorActor " << stream)
#define LOG_D(stream) \
    LOG_DEBUG_S(*NActors::TlsActivationContext, NKikimrServices::FQ_RUN_ACTOR, "QueryId: " << QueryId << " TS3ApplicatorActor " << stream)
#define LOG_T(stream) \
    LOG_TRACE_S(*NActors::TlsActivationContext, NKikimrServices::FQ_RUN_ACTOR, "QueryId: " << QueryId << " TS3ApplicatorActor " << stream)

namespace NYql::NDq {

namespace {

struct TCompleteMultipartUpload {
    static constexpr char Name[] = "CommitMultipartUpload";

    TString RequestId;
    TString Url;
    TString UploadId;
    TString Token;
    std::vector<TString> Tags;

    TCompleteMultipartUpload(const TString& requestId, const TString& url, const TString& uploadId, const TString& token)
        : RequestId(requestId)
        , Url(url)
        , UploadId(uploadId)
        , Token(token)
    {
    }

    TString BuildUrl() const {
        NS3Util::TUrlBuilder urlBuilder(NS3Util::UrlEscapeRet(Url));
        urlBuilder.AddUrlParam("uploadId", UploadId);
        return urlBuilder.Build();
    }

    TString BuildMessage() const {
        TStringBuilder result;
        result << "<?xml version=\"1.0\" encoding=\"UTF-8\"?>" << Endl;
        result << "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" << Endl;
        ui32 i = 0;
        for (const auto& tag : Tags) {
            result << "<Part><PartNumber>" << ++i << "</PartNumber><ETag>" << tag << "</ETag></Part>" << Endl;
        }
        result << "</CompleteMultipartUpload>" << Endl;
        return result;
    }
};

struct TListMultipartUploads {
    static constexpr char Name[] = "ListMultipartUploads";

    TString RequestId;
    TString Url;
    TString Prefix;
    TString Token;
    TString KeyMarker;
    TString UploadIdMarker;

    TListMultipartUploads(const TString& requestId, const TString& url, const TString& prefix, const TString& token,
        const TString& keyMarker = "", const TString& uploadIdMarker = "")
        : RequestId(requestId)
        , Url(url)
        , Prefix(prefix)
        , Token(token)
        , KeyMarker(keyMarker)
        , UploadIdMarker(uploadIdMarker)
    {
    }

    TString BuildUrl() const {
        // We have to sort the cgi parameters for the correct aws signature
        // This requirement will be fixed in the curl library
        // https://github.com/curl/curl/commit/fc76a24c53b08cdf6eec8ba787d8eac64651d56e
        // https://github.com/curl/curl/commit/c87920353883ef9d5aa952e724a8e2589d76add5
        NS3Util::TUrlBuilder urlBuilder(NS3Util::UrlEscapeRet(Url));
        if (KeyMarker) {
            urlBuilder.AddUrlParam("key-marker", KeyMarker);
        }
        urlBuilder.AddUrlParam("prefix", Prefix);
        if (UploadIdMarker) {
            urlBuilder.AddUrlParam("upload-id-marker", UploadIdMarker);
        }
        urlBuilder.AddUrlParam("uploads");
        return urlBuilder.Build();
    }
};

struct TAbortMultipartUpload {
    static constexpr char Name[] = "AbortMultipartUpload";

    TString RequestId;
    TString Url;
    TString UploadId;
    TString Token;

    TAbortMultipartUpload(const TString& requestId, const TString& url, const TString& uploadId, const TString& token)
        : RequestId(requestId)
        , Url(url)
        , UploadId(uploadId)
        , Token(token)
    {
    }

    TString BuildUrl() const {
        NS3Util::TUrlBuilder urlBuilder(NS3Util::UrlEscapeRet(Url));
        urlBuilder.AddUrlParam("uploadId", UploadId);
        return urlBuilder.Build();
    }
};

struct TListParts {
    static constexpr char Name[] = "ListParts";

    TString RequestId;
    TString Url;
    TString UploadId;
    TString Token;
    TString PartNumberMarker;
    std::vector<TString> Tags;

    TListParts(const TString& requestId, const TString& url, const TString& uploadId, const TString& token)
        : RequestId(requestId)
        , Url(url)
        , UploadId(uploadId)
        , Token(token)
    {
    }

    TString BuildUrl() const {
        // We have to sort the cgi parameters for the correct aws signature
        // This requirement will be fixed in the curl library
        // https://github.com/curl/curl/commit/fc76a24c53b08cdf6eec8ba787d8eac64651d56e
        // https://github.com/curl/curl/commit/c87920353883ef9d5aa952e724a8e2589d76add5
        NS3Util::TUrlBuilder urlBuilder(NS3Util::UrlEscapeRet(Url));
        if (PartNumberMarker) {
            urlBuilder.AddUrlParam("part-number-marker", PartNumberMarker);
        }
        urlBuilder.AddUrlParam("uploadId", UploadId);
        return urlBuilder.Build();
    }
};

struct TEvHttpResult: public NActors::TEventLocal<TEvHttpResult, EventSpaceBegin(NActors::TEvents::ES_PRIVATE)> {
    explicit TEvHttpResult(IHTTPGateway::TResult&& result)
        : Result(std::move(result))
    {
    }

    IHTTPGateway::TResult Result;
};

class TS3ApplicatorActor: public NActors::TActorBootstrapped<TS3ApplicatorActor> {
    static constexpr ui64 GLOBAL_RETRY_LIMIT = 100;
    static constexpr size_t MAX_INFLIGHT = 100;

    enum class EOutcome {
        Success,
        Fatal,
    };

public:
    static constexpr char ActorName[] = "S3_APPLICATOR_ACTOR";

    TS3ApplicatorActor(NActors::TActorId parentId, IHTTPGateway::TPtr gateway, const TString& queryId, const TString& jobId,
        std::optional<ui32> restartNumber, bool commit, const THashMap<TString, TString>& secureParams,
        IStructuredTokenCredentialsFactory::TPtr credentialsFactory, const NYql::NDqProto::TExternalEffect& externalEffect)
        : ParentId(parentId)
        , Gateway(gateway)
        , QueryId(queryId)
        , KeyPrefix(jobId ? jobId + "_" : "")
        , KeySubPrefix(restartNumber ? ToString(*restartNumber) + "_" : "")
        , Commit(commit)
        , SecureParams(secureParams)
        , CredentialsFactory(credentialsFactory)
        , ExternalEffect(externalEffect)
        // Use the same restriction in the gateway and the applicator: replaying
        // CompleteMultipartUpload can turn an aborted upload into a successful 404.
        , RetryPolicy(NYql::GetFqHTTPRetryPolicy())
        , RetriesLeft(GLOBAL_RETRY_LIMIT)
    {
    }

    void Bootstrap() {
        Become(&TS3ApplicatorActor::StateFunc);
        EOutcome outcome = EOutcome::Fatal;
        try {
            PrepareRequests();
            outcome = co_await NActors::WithTaskGroup<EOutcome>([this](NActors::TTaskGroup<EOutcome>& group) -> NActors::async<EOutcome> {
                while (!RequestQueue.empty() || group.Running() || group.Ready()) {
                    // Add schedules the child for later in this turn. Only refill after a successful result.
                    while (!RequestQueue.empty() && group.Running() < MAX_INFLIGHT) {
                        group.Add(std::move(RequestQueue.front()));
                        RequestQueue.pop();
                    }
                    if (co_await group.Next() == EOutcome::Fatal) {
                        co_return EOutcome::Fatal;
                    }
                }
                co_return EOutcome::Success;
            });
        } catch (...) {
            const auto message = CurrentExceptionMessage();
            LOG_E("Exception: " << message);
            Issues.AddIssue(TIssue(TStringBuilder{} << "Error while processing HTTP request: " << message));
        }
        Send(ParentId, NActors::NewEvent<NFq::TEvents::TEvEffectApplicationResult>(Issues, outcome == EOutcome::Fatal));
        PassAway();
        co_return;
    }

private:
    // Active waits consume their own cookies. Late callbacks cannot complete a different attempt.
    STRICT_STFUNC(StateFunc,
        IgnoreFunc(TEvHttpResult);
    )

    void PrepareRequests() {
        LOG_D("Bootstrapped with " << ExternalEffect.GetEffects().size() << " effect(s) to " << (Commit ? "COMMIT" : "ROLLBACK"));
        for (auto& effect : ExternalEffect.GetEffects()) {
            NYql::NS3::TEffect sinkEffect;
            YQL_ENSURE(sinkEffect.ParseFromString(effect.GetData()), "S3Sink Effect is corrupted");
            if (sinkEffect.HasCommit()) {
                if (Commit) {
                    auto& commitEffect = sinkEffect.GetCommit();
                    CommitUploads.insert(commitEffect.GetUploadId());
                    TCompleteMultipartUpload state(
                        CreateGuidAsString(), commitEffect.GetUrl(), commitEffect.GetUploadId(), sinkEffect.GetToken());
                    state.Tags.assign(commitEffect.GetETag().begin(), commitEffect.GetETag().end());
                    PushRequest(std::move(state));
                }
            } else if (sinkEffect.HasCleanup()) {
                auto& cleanupEffect = sinkEffect.GetCleanup();
                PushRequest(
                    TListMultipartUploads(CreateGuidAsString(), cleanupEffect.GetUrl(), cleanupEffect.GetPrefix(), sinkEffect.GetToken()));
            }
        }
    }

    template <class TRequest>
    void PushRequest(TRequest request) {
        RequestQueue.emplace([this, request = std::move(request)]() mutable {
            return Execute(std::move(request));
        });
    }

    template <class TRequest>
    static constexpr bool IsListing = std::is_same_v<TRequest, TListMultipartUploads> || std::is_same_v<TRequest, TListParts>;

    template <class TRequest>
    NActors::async<EOutcome> Execute(TRequest request) {
        const auto url = request.BuildUrl();
        IHTTPGateway::TRetryPolicy::IRetryState::TPtr retryState;
        TIssues retryIssues;
        for (;;) {
            LOG_D(TRequest::Name << " BEGIN " << url);
            const auto cookie = NActors::AllocateWaitCookie();
            Submit(request, url, [system = NActors::TActivationContext::ActorSystem(), self = SelfId(), cookie](IHTTPGateway::TResult&& result) {
                system->Send(NActors::IEventHandle::Create(self, {}, NActors::NewEvent<TEvHttpResult>(std::move(result)), 0, cookie));
            });
            auto ev = co_await NActors::ActorWaitForEvent<TEvHttpResult>(cookie);
            auto& result = ev->Get()->Result;
            const auto code = result.Content.HttpResponseCode;
            if (!result.Issues && code == 404 && !std::is_same_v<TRequest, TListMultipartUploads>) {
                LOG_W(TRequest::Name << " NOT FOUND " << url << " (upload may already be finished)");
                co_return EOutcome::Success;
            }
            if (!result.Issues && code >= 200 && code < 300) {
                if constexpr (!std::is_same_v<TRequest, TAbortMultipartUpload>) {
                    TS3Result s3Result(result.Content.Extract());
                    if (s3Result.IsError) {
                        co_return Fail(s3Result.S3ErrorCode + ": " + s3Result.ErrorMessage);
                    }
                    if constexpr (IsListing<TRequest>) {
                        co_return Process(request, s3Result);
                    }
                }
                LOG_D(TRequest::Name << " SUCCESS " << url);
                co_return EOutcome::Success;
            }

            LOG_D(TRequest::Name << " ERROR " << url);
            if (!retryState) {
                retryState = RetryPolicy->CreateRetryState();
            }
            const auto delay = GetRetryDelay(std::move(result), url, TRequest::Name, *retryState, retryIssues);
            if (!delay) {
                co_return EOutcome::Fatal;
            }
            ev.Reset();
            co_await NActors::AsyncSleepFor(*delay);
        }
    }

    template <class TRequest>
    void Submit(const TRequest& request, const TString& url, IHTTPGateway::TOnResult callback) {
        const auto authInfo = ::NYql::GetAuthInfo(CredentialsFactory, SecureParams.Value(request.Token, TString{}));
        auto headers = IHTTPGateway::MakeYcHeaders(request.RequestId, authInfo.GetToken(), IsListing<TRequest> ? "" : "application/xml",
            authInfo.GetAwsUserPwd(), authInfo.GetAwsSigV4());
        if constexpr (IsListing<TRequest>) {
            Gateway->Download(url, std::move(headers), 0U, 0U, std::move(callback), {}, RetryPolicy);
        } else if constexpr (std::is_same_v<TRequest, TAbortMultipartUpload>) {
            Gateway->Delete(url, std::move(headers), std::move(callback), RetryPolicy);
        } else {
            Gateway->Upload(url, std::move(headers), request.BuildMessage(), std::move(callback), false, RetryPolicy);
        }
    }

    EOutcome Fail(const TString& message) {
        Issues.AddIssue(TIssue(message));
        return EOutcome::Fatal;
    }

    TMaybe<TDuration> GetRetryDelay(IHTTPGateway::TResult&& operationResult, const TString& url, const TString& operationName,
        IHTTPGateway::TRetryPolicy::IRetryState& retryState, TIssues& retryIssues) {
        const auto curlResponseCode = operationResult.CurlResponseCode;
        const auto httpResponseCode = operationResult.Content.HttpResponseCode;
        const auto delay = RetriesLeft ? retryState.GetNextRetryDelay(curlResponseCode, httpResponseCode) : Nothing();

        NYql::TIssues issues = std::move(operationResult.Issues);
        TStringBuilder errorMessage = TStringBuilder() << "Retry operation " << operationName
                                                       << ", curl error: " << curl_easy_strerror(curlResponseCode) << ", url: " << url;
        if (const TString errorText = operationResult.Content.Extract()) {
            TString errorCode;
            TString message;
            if (!ParseS3ErrorResponse(errorText, errorCode, message)) {
                message = errorText;
            }
            issues.AddIssues(BuildIssues(httpResponseCode, errorCode, message));
        } else {
            errorMessage << ", HTTP code: " << httpResponseCode;
        }

        if (issues) {
            retryIssues.AddIssues(NS3Util::AddParentIssue(errorMessage, std::move(issues)));
        } else {
            retryIssues.AddIssue(errorMessage);
        }

        if (delay) {
            RetriesLeft--;
        } else {
            Issues.AddIssues(
                NS3Util::AddParentIssue(RetriesLeft ? TStringBuilder() << "Number of retries exceeded limit for operation " << operationName
                                                    : TStringBuilder() << "Number of retries exceeded global limit in " << GLOBAL_RETRY_LIMIT
                                                                       << " retries", std::move(retryIssues)));
        }

        return delay;
    }

    EOutcome Process(const TListMultipartUploads& request, const TS3Result& s3Result) {
        const auto& root = s3Result.GetRootNode();
        if (root.Name() != "ListMultipartUploadsResult") {
            return Fail("ListMultipartUploads reply: " + root.Name());
        }
        const NXml::TNamespacesForXPath nss(1U, { "s3", "http://s3.amazonaws.com/doc/2006-03-01/" });
        if (root.Node("s3:IsTruncated", false, nss).Value<bool>()) {
            // pagination
            PushRequest(TListMultipartUploads(CreateGuidAsString(), request.Url, request.Prefix, request.Token,
                root.Node("s3:NextKeyMarker", false, nss).Value<TString>(), root.Node("s3:NextUploadIdMarker", false, nss).Value<TString>()));
        }
        const auto& uploads = root.XPath("s3:Upload", true, nss);
        for (const auto& upload : uploads) {
            auto key = upload.Node("s3:Key", false, nss).Value<TString>();
            auto pos = key.find_last_of('/');
            if (pos == std::string::npos) {
                pos = 0;
            } else {
                pos++;
            }
            auto url = request.Url + key;
            if (key.compare(pos, KeyPrefix.size(), KeyPrefix.c_str())) {
                // unknown upload - skip and report
                LOG_W("ListMultipartUploads UNKNOWN Upload Url " << url);
                auto prefix = request.Url + request.Prefix;
                if (!UnknownPrefixes.contains(prefix)) {
                    UnknownPrefixes.insert(prefix);
                    TIssue issue(TStringBuilder() << "Unknown uncommitted upload with prefix: " << prefix);
                    issue.SetCode(NYql::DEFAULT_ERROR, NYql::TSeverityIds::S_INFO);
                    Issues.AddIssue(std::move(issue));
                }
            } else {
                pos += KeyPrefix.size();
                auto uploadId = upload.Node("s3:UploadId", false, nss).Value<TString>();
                if (Commit && !key.compare(pos, KeySubPrefix.size(), KeySubPrefix.c_str())) {
                    if (!CommitUploads.contains(uploadId)) {
                        // have no explicit effect for some reason, list and commit
                        PushRequest(TListParts(CreateGuidAsString(), url, uploadId, request.Token));
                    }
                } else {
                    PushRequest(TAbortMultipartUpload(CreateGuidAsString(), url, uploadId, request.Token));
                }
            }
        }
        return EOutcome::Success;
    }

    EOutcome Process(TListParts& request, const TS3Result& s3Result) {
        const auto& root = s3Result.GetRootNode();
        if (root.Name() != "ListPartsResult") {
            return Fail("ListParts reply: " + root.Name());
        }
        const NXml::TNamespacesForXPath nss(1U, { "s3", "http://s3.amazonaws.com/doc/2006-03-01/" });
        request.Tags.reserve(request.Tags.size() + root.Node("s3:MaxParts", false, nss).Value<ui32>());
        for (const auto& part : root.XPath("s3:Part", true, nss)) {
            request.Tags.push_back(part.Node("s3:ETag", false, nss).Value<TString>());
        }
        if (root.Node("s3:IsTruncated", false, nss).Value<bool>()) {
            request.PartNumberMarker = root.Node("s3:NextPartNumberMarker", false, nss).Value<TString>();
            PushRequest(std::move(request));
        } else if (request.Tags.empty()) {
            LOG_W("ListParts returned empty parts list for " << request.BuildUrl() << " (multipart upload may be completed already)");
        } else {
            TCompleteMultipartUpload commit(request.RequestId, request.Url, request.UploadId, request.Token);
            commit.Tags = std::move(request.Tags);
            PushRequest(std::move(commit));
        }
        return EOutcome::Success;
    }

private:
    NActors::TActorId ParentId;
    IHTTPGateway::TPtr Gateway;
    const TString QueryId;
    const TString KeyPrefix;   // job_id ## _
    const TString KeySubPrefix;   // run_id ## _
    const bool Commit;
    const THashMap<TString, TString> SecureParams;
    IStructuredTokenCredentialsFactory::TPtr CredentialsFactory;
    NYql::NDqProto::TExternalEffect ExternalEffect;
    const IHTTPGateway::TRetryPolicy::TPtr RetryPolicy;
    ui64 RetriesLeft;
    THashSet<TString> UnknownPrefixes;
    THashSet<TString> CommitUploads;
    NYql::TIssues Issues;
    std::queue<std::function<NActors::async<EOutcome>()>> RequestQueue;
};

}   // namespace

THolder<NActors::IActor> MakeS3ApplicatorActor(NActors::TActorId parentId, IHTTPGateway::TPtr gateway, const TString& queryId,
    const TString& jobId, std::optional<ui32> restartNumber, bool commit, const THashMap<TString, TString>& secureParams,
    IStructuredTokenCredentialsFactory::TPtr credentialsFactory, const NYql::NDqProto::TExternalEffect& externalEffect) {
    return MakeHolder<TS3ApplicatorActor>(
        parentId, gateway, queryId, jobId, restartNumber, commit, secureParams, credentialsFactory, externalEffect);
}

}   // namespace NYql::NDq
