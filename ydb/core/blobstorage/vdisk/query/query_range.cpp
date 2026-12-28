#include "query_base.h"

using namespace NKikimrServices;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TLevelIndexRangeQueryViaBatcherBase
    ////////////////////////////////////////////////////////////////////////////
    class TLevelIndexRangeQueryViaBatcherBase : public TLevelIndexQueryBase {
    protected:
        // range query info
        TLogoBlobID First;
        TLogoBlobID Last;
        ui32 FirstPartId;
        ui32 LastPartId;
        ui64 CookieVal;
        ui64 *CookiePtr;
        bool DirectionForward;
        ui32 Counter;

        void Prepare() {
            const NKikimrBlobStorage::TRangeQuery &query = Record.GetRangeQuery();
            First = LogoBlobIDFromLogoBlobID(query.GetFrom());
            FirstPartId = First.PartId();
            First = TLogoBlobID(First, 0);
            Last = LogoBlobIDFromLogoBlobID(query.GetTo());
            LastPartId = Last.PartId();
            Last = TLogoBlobID(Last, 0);
            CookieVal = query.GetCookie();
            CookiePtr = query.HasCookie() ? &CookieVal : nullptr;
            Counter = query.HasMaxResults() ? query.GetMaxResults() : Max<ui32>();

            DirectionForward = First <= Last;
            if (!DirectionForward) {
                DoSwap(First, Last);
                DoSwap(FirstPartId, LastPartId);
            }

            PrepareBarriers();
        }

        TLevelIndexRangeQueryViaBatcherBase(
                std::shared_ptr<TQueryCtx> &queryCtx,
                const TActorId &parentId,
                THullQuerySnap &&querySnap,
                TEvBlobStorage::TEvVGet::TPtr &ev,
                std::unique_ptr<TEvBlobStorage::TEvVGetResult> result,
                TActorId replSchedulerId,
                const char* name)
            : TLevelIndexQueryBase(queryCtx, parentId, std::move(querySnap),
                    ev, std::move(result), replSchedulerId, name)
            , First()
            , Last()
            , FirstPartId(0)
            , LastPartId(0)
            , CookieVal(0)
            , CookiePtr(nullptr)
            , DirectionForward(false)
            , Counter(0)
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TLevelIndexRangeQueryViaBatcherIndexOnly
    ////////////////////////////////////////////////////////////////////////////
    class TLevelIndexRangeQueryViaBatcherIndexOnly : public TLevelIndexRangeQueryViaBatcherBase,
            public TActorBootstrapped<TLevelIndexRangeQueryViaBatcherIndexOnly> {

        using TIndexRecordMerger = ::NKikimr::TIndexRecordMerger<TKeyLogoBlob, TMemRecLogoBlob>;
        friend class TLevelIndexQueryBase;
        friend class TActorBootstrapped<TLevelIndexRangeQueryViaBatcherIndexOnly>;
        friend class TLevelIndexRangeQueryViaBatcherBase;

        TIndexRecordMerger Merger;

        void Bootstrap(const TActorContext &ctx) {
            Prepare();
            Y_DEBUG_ABORT_UNLESS(!Merger.HaveToMergeData());
            MainCycleIndexOnly(ctx);
        }

        template <bool Forward>
        void ReadRange() {
            TLogoBlobsSnapshot::TIterator<Forward> it(QueryCtx->HullCtx, &LogoBlobsSnapshot);
            it.Seek(Forward ? First : Last);
            while (Counter > 0 && !ResultSize.IsOverflow() && it.Valid()) {
                const TLogoBlobID id = it.GetCurKey().LogoBlobID();
                if (Forward ? id > Last : id < First) {
                    break;
                }
                it.PutToMergerAndAdvance(&Merger);
                Merger.Finish();
                AddIndexOnly(id, Merger);
                Merger.Clear();
            }
        }

        void MainCycleIndexOnly(const TActorContext &ctx) {
            if (DirectionForward) {
                ReadRange<true>();
            } else {
                ReadRange<false>();
            }
            if (Counter == 0 || ResultSize.IsOverflow()) {
                Result->MarkRangeOverflow();
            }

            // send response and die
            SendResponseAndDie(ctx, this);
        }

        template<typename TMerger>
        void AddIndexOnly(const TLogoBlobID &logoBlobId, const TMerger &merger) {
            const auto &status = BarriersEssence->Keep(logoBlobId, merger.GetMemRec(), {},
                QueryCtx->HullCtx->AllowKeepFlags, true /*allowGarbageCollection*/);
            if (status.KeepData) {
                const TIngress &ingress = merger.GetMemRec().GetIngress();
                ui64 ingr = ingress.Raw();
                ui64 *pingr = (ShowInternals ? &ingr : nullptr);
                 // Index-only response must contain a single record for the blob
                Y_VERIFY_S(logoBlobId.PartId() == 0, QueryCtx->HullCtx->VCtx->VDiskLogPrefix);
                const NMatrix::TVectorType local = ingress.LocalParts(QueryCtx->HullCtx->VCtx->Top->GType);

                const int mode = ingress.GetCollectMode(TIngress::IngressMode(QueryCtx->HullCtx->VCtx->Top->GType));
                const bool keep = (mode & CollectModeKeep) && !(mode & CollectModeDoNotKeep);
                const bool doNotKeep = mode & CollectModeDoNotKeep;

                Result->AddResult(NKikimrProto::OK, logoBlobId, CookiePtr, pingr, &local, keep, doNotKeep);
                --Counter;
                ResultSize.AddLogoBlobIndex();
            }
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_HULLQUERY_RANGE_INDEX_ONLY;
        }

        TLevelIndexRangeQueryViaBatcherIndexOnly(
                std::shared_ptr<TQueryCtx> &queryCtx,
                const TActorId &parentId,
                THullQuerySnap &&querySnap,
                TEvBlobStorage::TEvVGet::TPtr &ev,
                std::unique_ptr<TEvBlobStorage::TEvVGetResult> result,
                TActorId replSchedulerId)
            : TLevelIndexRangeQueryViaBatcherBase(queryCtx, parentId, std::move(querySnap),
                    ev, std::move(result), replSchedulerId,
                    "VDisk.LevelIndexRangeQueryViaBatcherBase")
            , TActorBootstrapped<TLevelIndexRangeQueryViaBatcherIndexOnly>()
            , Merger(QueryCtx->HullCtx->VCtx->Top->GType)
        {
            Y_DEBUG_ABORT_UNLESS(Record.GetIndexOnly());
        }
    };

    ////////////////////////////////////////////////////////////////////////////
    // CreateLevelIndexRangeQueryActor
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateLevelIndexRangeQueryActor(
                    std::shared_ptr<TQueryCtx> &queryCtx,
                    const TActorId &parentId,
                    THullQuerySnap &&querySnap,
                    TEvBlobStorage::TEvVGet::TPtr &ev,
                    std::unique_ptr<TEvBlobStorage::TEvVGetResult> result,
                    TActorId replSchedulerId) {
        bool indexOnly = ev->Get()->Record.GetIndexOnly();
        if (indexOnly) {
            return new TLevelIndexRangeQueryViaBatcherIndexOnly(queryCtx, parentId, std::move(querySnap), ev,
                    std::move(result), replSchedulerId);
        } else {
            return nullptr;
        }
    }


} // NKikimr
