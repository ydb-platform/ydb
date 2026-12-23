#pragma once
#include "defs.h"
#include "query_readbatch.h"
#include "query_public.h"
#include "query_spacetracker.h"
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/retro_tracing_impl/spans/lazy_retro_span.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TLevelIndexQueryBase
    ////////////////////////////////////////////////////////////////////////////
    class TLevelIndexQueryBase {
    protected:
        std::shared_ptr<TQueryCtx> QueryCtx;
        const TActorId ParentId;
        TLogoBlobsSnapshot LogoBlobsSnapshot;
        NBarriers::TMemViewSnap BarriersMemViewSnap;
        TIntrusivePtr<NGcOpt::TBarriersEssence> BarriersEssence;
        TReadBatcherCtxPtr BatcherCtx;
        const NKikimrBlobStorage::TEvVGet &Record;
        const bool ShowInternals;
        std::unique_ptr<TEvBlobStorage::TEvVGetResult> Result;
        TQueryResultSizeTracker ResultSize;
        const TActorId ReplSchedulerId;

        TLazyRetroSpan Span;

        TLevelIndexQueryBase(
                std::shared_ptr<TQueryCtx> &queryCtx,
                const TActorId &parentId,
                THullQuerySnap &&querySnap,
                TEvBlobStorage::TEvVGet::TPtr &ev,
                std::unique_ptr<TEvBlobStorage::TEvVGetResult> result,
                TActorId replSchedulerId,
                const char* name)
            : QueryCtx(queryCtx)
            , ParentId(parentId)
            , LogoBlobsSnapshot(std::move(querySnap.LogoBlobsSnap))
            , BarriersMemViewSnap(std::move(querySnap.BarriersMemViewSnap))
            , BatcherCtx(new TReadBatcherCtx(QueryCtx->HullCtx->VCtx, QueryCtx->PDiskCtx, ev, QueryCtx->ReplMonGroup))
            , Record(BatcherCtx->OrigEv->Get()->Record)
            , ShowInternals(Record.GetShowInternals())
            , Result(std::move(result))
            , ReplSchedulerId(replSchedulerId)
            , Span(TWilson::VDiskTopLevel, std::move(BatcherCtx->OrigEv->TraceId), name, NWilson::EFlags::AUTO_END)
        {
            if (NWilson::TSpan* wilsonSpan = Span.GetWilsonSpanPtr()) {
                wilsonSpan->Attribute("event", TEvBlobStorage::TEvVGet::ToString(BatcherCtx->OrigEv->Get()->Record));
            }
            Y_VERIFY_DEBUG_S(Result, QueryCtx->HullCtx->VCtx->VDiskLogPrefix);
        }

        void PrepareBarriers() {
            BarriersEssence = NGcOpt::TBarriersEssence::Create(QueryCtx->HullCtx, std::move(BarriersMemViewSnap));
        }

        ui8 PDiskPriority() const {
            ui8 priority = 0;
            Y_VERIFY_S(Record.HasHandleClass(), QueryCtx->HullCtx->VCtx->VDiskLogPrefix);
            switch (Record.GetHandleClass()) {
                case NKikimrBlobStorage::EGetHandleClass::AsyncRead:
                    priority = NPriRead::HullOnlineOther;
                    break;
                case NKikimrBlobStorage::EGetHandleClass::FastRead:
                case NKikimrBlobStorage::EGetHandleClass::Discover:
                    priority = NPriRead::HullOnlineRt;
                    break;
                case NKikimrBlobStorage::EGetHandleClass::LowRead:
                    priority = NPriRead::HullLow;
                    break;
                default:
                    Y_ABORT("Unexpected case");
            }
            return priority;
        }

        bool IsRepl() const {
            return Result->Record.HasMsgQoS()
                ? NBackpressure::TQueueClientId(Result->Record.GetMsgQoS()).IsRepl()
                : false;
        }

        template <class T>
        void SendResponseAndDie(const TActorContext &ctx, T *self) {
            bool hasNotYet = false;

            if (ResultSize.IsOverflow()) {
                Result->Record.SetStatus(NKikimrProto::ERROR);
                Result->Record.MutableResult()->Clear();
                // for every 'extreme' query add ERROR result, for 'range' would empty vec for now
                if (Record.ExtremeQueriesSize() > 0) {
                    for (size_t i = 0; i < Record.ExtremeQueriesSize(); ++i) {
                        const auto &r = Record.GetExtremeQueries(i);
                        auto id = LogoBlobIDFromLogoBlobID(r.GetId());
                        ui64 cookie = r.GetCookie();
                        Result->AddResult(NKikimrProto::ERROR, id, &cookie);
                    }
                }
                auto msg = VDISKP(QueryCtx->HullCtx->VCtx->VDiskLogPrefix,
                            "TEvVGetResult: Result message is too large; size# %" PRIu64 " orig# %s;"
                            " VDISK CAN NOT REPLY ON TEvVGet REQUEST",
                            ResultSize.GetSize(), BatcherCtx->OrigEv->Get()->ToString().data());
                YDB_LOG_CRIT_CTX_COMP(ctx, NKikimrServices::BS_VDISK_GET, msg);

                if (NWilson::TSpan* wilsonSpan = Span.GetWilsonSpanPtr()) {
                    wilsonSpan->EndError(std::move(msg));
                } else if (TNamedSpan* retroSpan = Span.GetRetroSpanPtr()) {
                    retroSpan->EndError();
                }
            } else {
                ui64 total = 0;
                for (const auto& result : Result->Record.GetResult()) {
                    total += Result->GetBlobSize(result);
                    hasNotYet = hasNotYet || result.GetStatus() == NKikimrProto::NOT_YET;
                }
                QueryCtx->MonGroup.GetTotalBytes() += total;
                YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::BS_VDISK_GET, VDISKP(QueryCtx->HullCtx->VCtx->VDiskLogPrefix, "TEvVGetResult: %s", Result->ToString().data()));

                Span.EndOk();
            }

            if (hasNotYet && ReplSchedulerId) {
                // send reply event to repl scheduler to possibly fix NOT_YET replies
                ctx.Send(ReplSchedulerId, NActors::NewEvent<TEvBlobStorage::TEvEnrichNotYet>(BatcherCtx->OrigEv, std::move(Result)));
            } else {
                // send reply event to sender
                SendVDiskResponse(ctx, BatcherCtx->OrigEv->Sender, Result.release(), BatcherCtx->OrigEv->Cookie, QueryCtx->HullCtx->VCtx, Record.GetHandleClass());
            }

            ctx.Send(ParentId, NActors::NewEvent<TEvents::TEvGone>());
            self->Die(ctx);
        }
    };

} // NKikimr
