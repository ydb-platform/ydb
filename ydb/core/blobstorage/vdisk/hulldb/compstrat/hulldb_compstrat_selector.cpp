#include "hulldb_compstrat_selector.h"
#include "hulldb_compstrat_balance.h"
#include "hulldb_compstrat_delsst.h"
#include "hulldb_compstrat_promote.h"
#include "hulldb_compstrat_ratio.h"
#include "hulldb_compstrat_space.h"
#include "hulldb_compstrat_squeeze.h"
#include "hulldb_compstrat_explicit.h"
#include "hulldb_compstrat_emergency.h"

namespace NKikimr {
    namespace NHullComp {

        const ui64 TBoundaries::MaxPossibleDiskSize = ui64(16) << ui64(40);

        ///////////////////////////////////////////////////////////////////////////////////////
        // The strategy chain. Blocks and Barriers run only promotion, explicit and balance
        // compaction; the rest of the strategies apply to LogoBlobs.
        ///////////////////////////////////////////////////////////////////////////////////////
        template <class TKey, class TMemRec>
        EAction TStrategy<TKey, TMemRec>::SelectAction() {
            constexpr bool logoBlobs = std::is_same_v<TKey, TKeyLogoBlob>;

            using TStrategyExplicit = NHullComp::TStrategyExplicit<TKey, TMemRec>;
            using TStrategyBalance = NHullComp::TStrategyBalance<TKey, TMemRec>;
            using TStrategyDelSst = NHullComp::TStrategyDelSst<TKey, TMemRec>;
            using TStrategyFreeSpace = NHullComp::TStrategyFreeSpace<TKey, TMemRec>;
            using TStrategyPromoteSsts = NHullComp::TStrategyPromoteSsts<TKey, TMemRec>;
            using TStrategyStorageRatio = NHullComp::TStrategyStorageRatio<TKey, TMemRec>;
            using TStrategySqueeze = NHullComp::TStrategySqueeze<TKey, TMemRec>;
            using TStrategyEmergency = NHullComp::TStrategyEmergency<TKey, TMemRec>;

            EAction action = ActNothing;

            if constexpr (logoBlobs) {
                // calculate storage ratio and gather space consumption statistics
                Y_ABORT_UNLESS(BarriersMemViewSnap);
                auto barriersEssence = NGcOpt::TBarriersEssence::Create(HullCtx, std::move(*BarriersMemViewSnap));
                TStrategyStorageRatio(HullCtx, LevelSnap, std::move(barriersEssence), AllowGarbageCollection, Yield).Work();
                LevelSnap.FreshSnap.Destroy();

                // delete free ssts
                action = TStrategyDelSst(HullCtx, LevelSnap, Task, Yield).Select();
                if (action != ActNothing) {
                    return action;
                }
            }

            // try to promote ssts on higher levels w/o merging
            action = TStrategyPromoteSsts(HullCtx, Params.Boundaries, LevelSnap, Task, Yield).Select();
            if (action != ActNothing) {
                return action;
            }

            // compact explicitly defined SST's, if set
            action = TStrategyExplicit(HullCtx, Params, LevelSnap, Task, Yield).Select();
            if (action != ActNothing) {
                return action;
            }

            // try to find what to compact based on levels balance (for LogoBlobs skipped in emergency mode;
            // even then Balance refuses jobs whose estimated output exceeds the free-chunk budget)
            if (!logoBlobs || !Params.EmergencyMode) {
                action = TStrategyBalance(HullCtx, Params, LevelSnap, Task, Ranks, Yield).Select();
                if (action != ActNothing) {
                    return action;
                }
            }

            if constexpr (logoBlobs) {
                // reclaim index chunks with a small, budgeted compaction
                action = TStrategyEmergency(HullCtx, Params, LevelSnap, Task, Yield).Select();
                if (action != ActNothing) {
                    return action;
                }

                // try to find what to compact based on storage consumption
                action = TStrategyFreeSpace(HullCtx, Params, LevelSnap, Task, Yield).Select();
                if (action != ActNothing) {
                    return action;
                }

                // try to squeeze if required
                if (Params.SqueezeBefore) {
                    action = TStrategySqueeze(HullCtx, Params, LevelSnap, Task, Params.SqueezeBefore, Yield).Select();
                    if (action != ActNothing) {
                        return action;
                    }
                }
            }
            return action;
        }

        template EAction TStrategy<TKeyLogoBlob, TMemRecLogoBlob>::SelectAction();
        template EAction TStrategy<TKeyBlock, TMemRecBlock>::SelectAction();
        template EAction TStrategy<TKeyBarrier, TMemRecBarrier>::SelectAction();

    } // NHullComp
} // NKikimr
