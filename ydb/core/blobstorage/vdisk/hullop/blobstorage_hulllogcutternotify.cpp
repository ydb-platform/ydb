#include "blobstorage_hulllogcutternotify.h"
#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_LOGCUTTER

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // THullLogCutterNotifier
    ////////////////////////////////////////////////////////////////////////////
    // must be run on the same mailbox with TSkeleton
    class THullLogCutterNotifier : public TActor<THullLogCutterNotifier> {
        const TVDiskContextPtr VCtx;
        const TActorId LogCutterId;
        std::function<ui64()> GetFirstLsnToKeep;
        TMaybe<ui64> PreviousCutLsn;

        TString PreviousCutLsnToString() const {
            TStringStream s;
            s << PreviousCutLsn;
            return s.Str();
        }

        void Handle(TEvents::TEvCompleted::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);

            const ui64 lsn = GetFirstLsnToKeep();
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(VCtx->VDiskLogPrefix, "THullLogCutterNotifier: lsn# %" PRIu64 " PreviousCutLsn# %s", lsn, PreviousCutLsnToString().data()));

            if (lsn != ui64(-1)) {
                Y_VERIFY_S(!PreviousCutLsn || *PreviousCutLsn <= lsn, VCtx->VDiskLogPrefix);
                if (!PreviousCutLsn || PreviousCutLsn < lsn) {
                    ctx.Send(LogCutterId, new TEvVDiskCutLog(TEvVDiskCutLog::Hull, lsn));
                    PreviousCutLsn = lsn;
                }
            }
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Die(ctx);
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvents::TEvCompleted, Handle);
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_HULL_LOG_CUTTER_NOTIFY;
        }

        THullLogCutterNotifier(
                const TVDiskContextPtr &vctx,
                const TActorId &logCutterId,
                std::function<ui64()> getFirstLsnToKeep)
            : TActor<THullLogCutterNotifier>(&TThis::StateFunc)
            , VCtx(vctx)
            , LogCutterId(logCutterId)
            , GetFirstLsnToKeep(std::move(getFirstLsnToKeep))
        {}
    };


    ////////////////////////////////////////////////////////////////////////////
    // CreateHullLogCutterNotifier
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateHullLogCutterNotifier(
            const TVDiskContextPtr &vctx,
            const TActorId &logCutterId,
            std::function<ui64()> getFirstLsnToKeep) {
        Y_VERIFY_S(logCutterId, vctx->VDiskLogPrefix);
        return new THullLogCutterNotifier(vctx, logCutterId, std::move(getFirstLsnToKeep));
    }

} // NKikimr
