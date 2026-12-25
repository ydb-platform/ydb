#include "agent_impl.h"
#include "blob_mapping_cache.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    struct TBlobDepotAgent::TQuery::TReadContext
        : TRequestContext
        , std::enable_shared_from_this<TReadContext>
    {
        TReadArg ReadArg;
        const ui64 Size;
        TFragmentedBuffer Buffer;
        bool Terminated = false;
        bool StopProcessingParts = false;
        ui32 NumPartsPending = 0;
        TString MissingLocator;

        TReadContext(TReadArg&& readArg, ui64 size)
            : ReadArg(std::move(readArg))
            , Size(size)
        {}

        void Abort() {
            Terminated = true;
        }

        void EndWithSuccess(TQuery *query) {
            Y_ABORT_UNLESS(!Terminated);
            Y_ABORT_UNLESS(Buffer.IsMonolith());
            Y_ABORT_UNLESS(Buffer.GetMonolith().size() == Size);
            TRope data = Buffer.GetMonolith();
            if (query->EncryptionInfo) {
                data = query->CryptPayload(data, TLogoBlobID::FromBinary(ReadArg.Key), ReadArg.Offset);
            }
            query->OnRead(ReadArg.Tag, TReadOutcome{TReadOutcome::TOk{std::move(data)}});
            Abort();
        }

        void EndWithError(TQuery *query, NKikimrProto::EReplyStatus status, TString errorReason) {
            Y_ABORT_UNLESS(!Terminated);
            Y_ABORT_UNLESS(status != NKikimrProto::NODATA && status != NKikimrProto::OK);
            query->OnRead(ReadArg.Tag, TReadOutcome{TReadOutcome::TError{status, std::move(errorReason)}});
            Abort();
        }

        void EndWithNoData(TQuery *query) {
            Y_ABORT_UNLESS(!Terminated);
            query->OnRead(ReadArg.Tag, TReadOutcome{TReadOutcome::TNodata{}});
            Abort();
        }

        ui64 GetTag() const {
            return ReadArg.Tag;
        }

        struct TPartContext : TRequestContext {
            std::shared_ptr<TReadContext> Read;
            std::vector<ui64> Offsets;

            TPartContext(std::shared_ptr<TReadContext> read)
                : Read(std::move(read))
            {}
        };
    };

    struct TBlobDepotAgent::TQuery::TCheckContext
        : TRequestContext
        , std::enable_shared_from_this<TCheckContext>
    {
        TReadArg ReadArg;
        ui32 NumPartsPending = 0;
        bool HasMissingPart = false;
        std::unique_ptr<TEvBlobStorage::TEvCheckIntegrityResult> Result;

        TCheckContext(TReadArg&& readArg)
            : ReadArg(std::move(readArg))
            , Result(new TEvBlobStorage::TEvCheckIntegrityResult(NKikimrProto::OK))
        {}

        void End(TQuery *query) {
            query->OnCheckIntegrity(TCheckOutcome{std::move(Result)});
        }

        void AddPartStatus(NKikimrProto::EReplyStatus status) {
            if (status == NKikimrProto::NODATA) {
                HasMissingPart = true;
                if (Result->Status != NKikimrProto::OK) {
                    return;
                }
            }
            if (status != NKikimrProto::OK) {
                Result->Status = status;
            }
        }

        void AddErrorReason(const TString& part, const TString& errorReason) {
            if (Result->ErrorReason) {
                Result->ErrorReason += "; ";
            }
            Result->ErrorReason += part + " " + errorReason;
        }

        void AddDataInfo(const TString& part, const TString& dataInfo) {
            if (Result->DataInfo) {
                Result->DataInfo += "; ";
            }
            Result->DataInfo += part + " " + dataInfo;
        }
    };

    bool TBlobDepotAgent::TQuery::IssueRead(TReadArg&& arg, TString& error) {
        YDB_LOG_DEBUG("IssueRead",
            {"marker", "BDA34"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"readId", arg.Tag},
            {"key", Agent.PrettyKey(arg.Key)},
            {"offset", arg.Offset},
            {"size", arg.Size},
            {"value", arg.Value});

        ui64 outputOffset = 0;

        struct TReadItem {
            ui32 GroupId;
            TLogoBlobID Id;
            ui32 Offset;
            ui32 Size;
            ui64 OutputOffset;
        };
        struct TS3ReadItem {
            TString Key;
            ui32 Offset;
            ui32 Size;
            ui64 OutputOffset;
        };
        std::vector<TReadItem> items;
        std::vector<TS3ReadItem> s3items;

        ui64 offset = arg.Offset;
        ui64 size = arg.Size;

        for (const auto& value : arg.Value.Chain) {
            const ui32 begin = value.SubrangeBegin;
            const ui32 end = value.SubrangeEnd;

            if (!value.IsRangeValid()) {
                error = "incorrect SubrangeBegin/SubrangeEnd pair";
                YDB_LOG_CRIT(error,
                    {"marker", "BDA24"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"readId", arg.Tag},
                    {"key", Agent.PrettyKey(arg.Key)},
                    {"offset", arg.Offset},
                    {"size", arg.Size},
                    {"value", arg.Value});
                return false;
            }

            ui64 partLen = end - begin;
            if (offset >= partLen) {
                offset -= partLen;
                continue;
            }

            partLen = Min(size ? size : Max<ui64>(), partLen - offset);
            const ui32 partOffset = offset + begin;

            if (value.Blob) {
                const auto& [blobId, groupId] = *value.Blob;
                items.push_back(TReadItem{groupId, blobId, partOffset, ui32(partLen), outputOffset});
            } else {
                TString key = value.S3Locator->MakeObjectName(Agent.S3BasePath);
                // A single range or multi-GET can queue many independent S3 requests.
                if (!TryCharge(sizeof(TS3Read) + sizeof(TRequestInFlight) + key.size())) {
                    error = "S3 read exceeds agent request size limit";
                    return false;
                }
                s3items.push_back(TS3ReadItem{std::move(key), partOffset, ui32(partLen), outputOffset});
            }

            outputOffset += partLen;
            offset = 0;

            if (size) {
                size -= partLen;
                if (!size) {
                    break;
                }
            }
        }

        if (size) {
            error = "value chain is shorter than the requested logical range";
            YDB_LOG_ERROR(error,
                {"marker", "BDA25"},
                {"agentId", Agent.LogId},
                {"queryId", GetQueryId()},
                {"readId", arg.Tag},
                {"key", Agent.PrettyKey(arg.Key)},
                {"offset", arg.Offset},
                {"size", arg.Size},
                {"value", arg.Value});
            return false;
        }

        auto context = std::make_shared<TReadContext>(std::move(arg), outputOffset);
        if (!outputOffset) {
            context->EndWithSuccess(this);
            return true;
        }

        THashMap<ui32, std::vector<std::tuple<ui64 /*offset*/, TEvBlobStorage::TEvGet::TQuery>>> queriesPerGroup;
        for (const TReadItem& item : items) {
            TEvBlobStorage::TEvGet::TQuery query;
            query.Set(item.Id, item.Offset, item.Size);
            queriesPerGroup[item.GroupId].emplace_back(item.OutputOffset, query);
            Agent.BytesRead += item.Size;
        }

        for (const auto& [groupId, queries] : queriesPerGroup) {
            const ui32 sz = queries.size();
            TArrayHolder<TEvBlobStorage::TEvGet::TQuery> q(new TEvBlobStorage::TEvGet::TQuery[sz]);
            auto partContext = std::make_shared<TReadContext::TPartContext>(context);
            for (ui32 i = 0; i < sz; ++i) {
                ui64 outputOffset;
                std::tie(outputOffset, q[i]) = queries[i];
                partContext->Offsets.push_back(outputOffset);
            }

            auto event = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(q, sz, Deadline, context->ReadArg.GetHandleClass);
            event->ReaderTabletData = context->ReadArg.ReaderTabletData;
            event->DataKind = context->ReadArg.DataKind;
            YDB_LOG_DEBUG("Issuing TEvGet",
                {"marker", "BDA39"},
                {"agentId", Agent.LogId},
                {"queryId", GetQueryId()},
                {"readId", context->GetTag()},
                {"key", Agent.PrettyKey(context->ReadArg.Key)},
                {"groupId", groupId},
                {"msg", *event});
            Agent.SendToProxy(groupId, std::move(event), this, std::move(partContext));
            ++context->NumPartsPending;
        }

        for (TS3ReadItem& item : s3items) {
#ifndef KIKIMR_DISABLE_S3_OPS
            YDB_LOG_DEBUG("Starting S3 read",
                {"marker", "BDA57"},
                {"agentId", Agent.LogId},
                {"queryId", GetQueryId()},
                {"readId", context->GetTag()},
                {"key", item.Key},
                {"offset", item.Offset},
                {"size", item.Size},
                {"outputOffset", item.OutputOffset});
            auto finish = [contextPtr = context, outputOffset = item.OutputOffset, key = item.Key, this](
                    NKikimrProto::EReplyStatus status, TString data, const char *error) {
                auto& context = *contextPtr;
                if (!context.Terminated && !context.StopProcessingParts) {
                    if (status == NKikimrProto::OK) {
                        context.Buffer.Write(outputOffset, TRope(std::move(data)));
                        if (!--context.NumPartsPending) {
                            context.EndWithSuccess(this);
                        }
                    } else if (status == NKikimrProto::NODATA) {
                        RetryReadAfterMissing(context, key);
                    } else {
                        context.EndWithError(this, status, TStringBuilder()
                            << "failed to fetch data from S3: " << error);
                    }
                }
            };
            IssueReadS3(item.Key, item.Offset, item.Size, finish, context->GetTag());
            ++context->NumPartsPending;
#else
            Y_ABORT("S3 is not supported");
#endif
        }

        Y_ABORT_UNLESS(context->NumPartsPending);

        return true;
    }

    NKikimrBlobDepot::TEvResolve TBlobDepotAgent::TQuery::MakeMissingDataResolve(const TReadArg& arg) const {
        NKikimrBlobDepot::TEvResolve resolve;
        auto *item = resolve.AddItems();
        item->SetExactKey(arg.Key);
        item->SetMustRestoreFirst(arg.MustRestoreFirst);
        SetResolveParameters(resolve, arg.DataKind);
        return resolve;
    }

    void TBlobDepotAgent::TQuery::RetryReadAfterMissing(TReadContext& context, TString locator) {
        auto resolve = MakeMissingDataResolve(context.ReadArg);
        YDB_LOG_DEBUG("Issuing extra resolve",
            {"marker", "BDA48"},
            {"agent", Agent.LogId},
            {"queryId", GetQueryId()},
            {"readId", context.GetTag()},
            {"key", Agent.PrettyKey(context.ReadArg.Key)},
            {"locator", locator},
            {"msg", resolve});
        context.MissingLocator = std::move(locator);
        context.StopProcessingParts = true;
        Agent.Issue(std::move(resolve), this, context.shared_from_this());
    }

    void TBlobDepotAgent::TQuery::HandleGetResult(const TRequestContext::TPtr& context, TEvBlobStorage::TEvGetResult& msg) {
        auto& partContext = context->Obtain<TReadContext::TPartContext>();
        auto& readContext = *partContext.Read;
        YDB_LOG_DEBUG("HandleGetResult",
            {"marker", "BDA41"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"readId", readContext.GetTag()},
            {"key", Agent.PrettyKey(readContext.ReadArg.Key)},
            {"msg", msg},
            {"terminated", readContext.Terminated});
        if (readContext.Terminated || readContext.StopProcessingParts) {
            return; // just ignore this read
        }

        Y_ABORT_UNLESS(msg.ResponseSz == partContext.Offsets.size());

        for (ui32 i = 0; i < msg.ResponseSz; ++i) {
            auto& blob = msg.Responses[i];
            if (blob.Status == NKikimrProto::NODATA) {
                return RetryReadAfterMissing(readContext, blob.Id.ToString());
            } else if (blob.Status != NKikimrProto::OK) {
                return readContext.EndWithError(this, blob.Status, TStringBuilder() << "failed to read BlobId# " << blob.Id
                    << " Status# " << blob.Status << " ErrorReason# '" << msg.ErrorReason << "'");
            }

            const ui64 offset = partContext.Offsets[i];
            Y_ABORT_UNLESS(offset < readContext.Size && blob.Buffer.size() <= readContext.Size - offset);
            readContext.Buffer.Write(offset, std::move(blob.Buffer));
        }

        if (!--readContext.NumPartsPending) {
            readContext.EndWithSuccess(this);
        }
    }

    auto TBlobDepotAgent::TQuery::RefreshMissingMapping(TReadArg& arg, const NKikimrBlobDepot::TEvResolveResult& record)
            -> TMissingMappingResult {
        if (record.GetStatus() != NKikimrProto::OK) {
            return TReadOutcome::TError{record.GetStatus(), record.GetErrorReason()};
        }
        if (!record.ResolvedKeysSize()) {
            Agent.BlobMappingCache.RefreshAfterMissing(arg.Key, arg.Value, {});
            return EMissingMapping::KeyGone;
        }
        Y_ABORT_UNLESS(record.ResolvedKeysSize() == 1);
        const auto& item = record.GetResolvedKeys(0);
        if (item.HasErrorReason()) {
            return TReadOutcome::TError{NKikimrProto::ERROR, item.GetErrorReason()};
        }
        if (TResolvedValue value(item); value.Supersedes(arg.Value)) {
            Agent.BlobMappingCache.RefreshAfterMissing(arg.Key, arg.Value, value);
            arg.Value = std::move(value);
            return EMissingMapping::Changed;
        }
        return item.GetReliablyWritten() ? EMissingMapping::Current : EMissingMapping::Unreliable;
    }

    void TBlobDepotAgent::TQuery::HandleResolveResult(const TRequestContext::TPtr& context, TEvBlobDepot::TEvResolveResult& msg) {
        auto& readContext = context->Obtain<TReadContext>();
        if (readContext.Terminated) {
            return;
        }
        YDB_LOG_DEBUG("HandleResolveResult",
            {"marker", "BDA42"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"readId", readContext.GetTag()},
            {"key", Agent.PrettyKey(readContext.ReadArg.Key)},
            {"msg", msg.Record});
        auto mapping = RefreshMissingMapping(readContext.ReadArg, msg.Record);
        if (auto* error = std::get_if<TReadOutcome::TError>(&mapping)) {
            return readContext.EndWithError(this, error->Status, std::move(error->ErrorReason));
        }
        switch (std::get<EMissingMapping>(mapping)) {
            case EMissingMapping::Changed: {
                TString error;
                if (!IssueRead(std::move(readContext.ReadArg), error)) {
                    readContext.EndWithError(this, NKikimrProto::ERROR, TStringBuilder() << "failed to restart read Error# " << error);
                }
                break;
            }
            case EMissingMapping::KeyGone:
            case EMissingMapping::Unreliable:
                return readContext.EndWithNoData(this);
            case EMissingMapping::Current:
                YDB_LOG_CRIT("Failed to read blob: data seems to be lost",
                    {"marker", "BDA40"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"readId", readContext.GetTag()},
                    {"key", Agent.PrettyKey(readContext.ReadArg.Key)},
                    {"locator", readContext.MissingLocator});
                return readContext.EndWithError(this, NKikimrProto::ERROR, TStringBuilder() << "current mapping references missing data: "
                    << readContext.MissingLocator);
        }
    }

    void TBlobDepotAgent::TQuery::HandleResolveDisconnected(const TRequestContext::TPtr& context) {
        // the only tablet request issued by a read is the extra resolve after NODATA; physical reads go through the
        // proxy and are not affected by the tablet disconnection
        auto& readContext = context->Obtain<TReadContext>();
        if (readContext.Terminated) {
            return;
        }
        YDB_LOG_DEBUG("HandleResolveDisconnected",
            {"marker", "BDA68"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"readId", readContext.GetTag()},
            {"key", Agent.PrettyKey(readContext.ReadArg.Key)});
        readContext.EndWithError(this, NKikimrProto::ERROR, TStringBuilder() << "BlobDepot tablet disconnected while"
            " resolving after missing data at " << readContext.MissingLocator);
    }

    void TBlobDepotAgent::TQuery::IssueCheckIntegrity(TReadArg&& arg) {
        YDB_LOG_DEBUG("IssueCheckIntegrity",
            {"marker", "BDA62"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"key", Agent.PrettyKey(arg.Key)},
            {"value", arg.Value});

        auto checkContext = std::make_shared<TCheckContext>(std::move(arg));

        // Keep the check pending until all parts have been issued.
        checkContext->NumPartsPending = 1;

        for (const auto& value : checkContext->ReadArg.Value.Chain) {
            if (value.Blob) {
                const auto& [blobId, groupId] = *value.Blob;
                auto event = std::make_unique<TEvBlobStorage::TEvCheckIntegrity>(
                    blobId, Deadline, checkContext->ReadArg.GetHandleClass);

                YDB_LOG_DEBUG("Issuing TEvCheckIntegrity",
                    {"marker", "BDA63"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"key", Agent.PrettyKey(checkContext->ReadArg.Key)},
                    {"groupId", groupId},
                    {"msg", *event});

                ++checkContext->NumPartsPending;
                Agent.SendToProxy(groupId, std::move(event), this, checkContext);
            } else if (const auto& locator = value.S3Locator) {
#ifndef KIKIMR_DISABLE_S3_OPS
                // the object is checked by reading the range the value refers to: this is all the agent can tell about
                // the data stored in S3
                TString key = locator->MakeObjectName(Agent.S3BasePath);
                if (!value.IsRangeValid()) {
                    checkContext->Result->Status = NKikimrProto::ERROR;
                    checkContext->AddErrorReason(key, "invalid S3 value chain range");
                    continue;
                }
                if (!TryCharge(sizeof(TS3Read) + sizeof(TRequestInFlight) + key.size())) {
                    return EndWithError(NKikimrProto::ERROR, "S3 read exceeds agent request size limit");
                }
                const ui32 len = value.SubrangeEnd - value.SubrangeBegin;

                YDB_LOG_DEBUG("Issuing S3 read to check integrity",
                    {"marker", "BDA69"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"key", Agent.PrettyKey(checkContext->ReadArg.Key)},
                    {"s3key", key},
                    {"offset", value.SubrangeBegin},
                    {"len", len});

                auto finish = [checkContext, key, this](NKikimrProto::EReplyStatus status, TString, const char *error) {
                    HandleCheckIntegrityS3Result(*checkContext, key, status, error);
                };
                ++checkContext->NumPartsPending;
                IssueReadS3(key, value.SubrangeBegin, len, finish, 0);
#else
                Y_ABORT("S3 is not supported");
#endif
            }
        }

        OnCheckIntegrityPartDone(*checkContext);
    }

    void TBlobDepotAgent::TQuery::HandleCheckIntegrityS3Result(TCheckContext& checkContext, const TString& key,
            NKikimrProto::EReplyStatus status, const char *error) {
        YDB_LOG_DEBUG("HandleCheckIntegrityS3Result",
            {"marker", "BDA70"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"key", Agent.PrettyKey(checkContext.ReadArg.Key)},
            {"s3key", key},
            {"status", status},
            {"error", error});

        if (status == NKikimrProto::OK) {
            checkContext.AddDataInfo(key, "S3 range is readable");
        } else {
            checkContext.AddPartStatus(status);
            checkContext.AddErrorReason(key, TStringBuilder() << "failed to read from S3: " << error);
        }

        OnCheckIntegrityPartDone(checkContext);
    }

    void TBlobDepotAgent::TQuery::OnCheckIntegrityPartDone(TCheckContext& checkContext) {
        if (--checkContext.NumPartsPending) {
            return;
        }

        if (checkContext.HasMissingPart) {
            // The mapping may have changed while the parts were being checked.
            auto resolve = MakeMissingDataResolve(checkContext.ReadArg);
            YDB_LOG_DEBUG("Issuing extra resolve to check integrity",
                {"marker", "BDA71"},
                {"agentId", Agent.LogId},
                {"queryId", GetQueryId()},
                {"key", Agent.PrettyKey(checkContext.ReadArg.Key)},
                {"msg", resolve});
            Agent.Issue(std::move(resolve), this, checkContext.shared_from_this());
        } else {
            checkContext.End(this);
        }
    }

    void TBlobDepotAgent::TQuery::HandleCheckIntegrityResolveResult(const TRequestContext::TPtr& context,
            TEvBlobDepot::TEvResolveResult& msg) {
        auto& checkContext = context->Obtain<TCheckContext>();

        YDB_LOG_DEBUG("HandleCheckIntegrityResolveResult",
            {"marker", "BDA72"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"key", Agent.PrettyKey(checkContext.ReadArg.Key)},
            {"msg", msg.Record});

        const auto mapping = RefreshMissingMapping(checkContext.ReadArg, msg.Record);
        if (const auto* error = std::get_if<TReadOutcome::TError>(&mapping)) {
            checkContext.Result->Status = NKikimrProto::ERROR;
            checkContext.AddErrorReason("resolve", error->ErrorReason);
        } else {
            switch (std::get<EMissingMapping>(mapping)) {
                case EMissingMapping::Changed:
                    return IssueCheckIntegrity(std::move(checkContext.ReadArg));
                case EMissingMapping::KeyGone:
                    checkContext.Result->Status = NKikimrProto::NODATA;
                    break;
                case EMissingMapping::Unreliable:
                    break;
                case EMissingMapping::Current:
                    checkContext.Result->Status = NKikimrProto::ERROR;
                    checkContext.AddErrorReason("resolve", "current mapping references missing data");
                    break;
            }
        }

        checkContext.End(this);
    }

    void TBlobDepotAgent::TQuery::HandleCheckIntegrityResult(const TRequestContext::TPtr& context,
            TEvBlobStorage::TEvCheckIntegrityResult& msg) {
        auto& checkContext = context->Obtain<TCheckContext>();

        YDB_LOG_DEBUG("HandleCheckIntegrityResult",
            {"marker", "BDA64"},
            {"agentId", Agent.LogId},
            {"queryId", GetQueryId()},
            {"key", Agent.PrettyKey(checkContext.ReadArg.Key)},
            {"msg", msg});

        auto& result = checkContext.Result;
        checkContext.AddPartStatus(msg.Status);

        if (msg.ErrorReason) {
            checkContext.AddErrorReason(msg.Id.ToString(), msg.ErrorReason);
        }

        result->PlacementStatus = std::max(msg.PlacementStatus, result->PlacementStatus);
        result->DataStatus = std::max(msg.DataStatus, result->DataStatus);

        checkContext.AddDataInfo(msg.Id.ToString(), msg.DataInfo);

        OnCheckIntegrityPartDone(checkContext);
    }

} // NKikimr::NBlobDepot
