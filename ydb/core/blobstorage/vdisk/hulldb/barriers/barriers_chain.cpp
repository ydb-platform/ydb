#include "barriers_chain.h"

namespace NKikimr {
    namespace NBarriers {

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TCurrentBarrier
        ////////////////////////////////////////////////////////////////////////////////////////////
        TCurrentBarrier::TCurrentBarrier(ui32 gen, ui32 genCounter, ui32 collectGen, ui32 collectStep)
            : Gen(gen)
            , GenCounter(genCounter)
            , CollectGen(collectGen)
            , CollectStep(collectStep)
        {}

        void TCurrentBarrier::Output(IOutputStream& str) const {
            str << "Issued:[" << Gen << ":" << GenCounter << "]"
                << " -> Collect:[" << CollectGen << ":" << CollectStep << "]";
        }

        TString TCurrentBarrier::ToString() const {
            TStringStream str;
            Output(str);
            return str.Str();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TBarrierChain::TTabletCmdId
        ////////////////////////////////////////////////////////////////////////////////////////////
        TBarrierChain::TTabletCmdId::TTabletCmdId(ui32 gen, ui32 genCounter)
            : Gen(gen)
            , GenCounter(genCounter)
        {}

        bool TBarrierChain::TTabletCmdId::operator <(const TTabletCmdId &v) const {
            return Gen < v.Gen || (Gen == v.Gen && GenCounter < v.GenCounter);
        }
        void TBarrierChain::TTabletCmdId::Output(IOutputStream &str) const {
            str << "{Gen# " << Gen << " GenCounter# " << GenCounter << "}";
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TBarrierChain::TBarrierValue
        ////////////////////////////////////////////////////////////////////////////////////////////
        TBarrierChain::TBarrierValue::TBarrierValue(ui32 collectGen, ui32 collectStep)
            : CollectGen(collectGen)
            , CollectStep(collectStep)
        {}

        bool TBarrierChain::TBarrierValue::operator ==(const TBarrierValue &v) const {
            return CollectGen == v.CollectGen && CollectStep == v.CollectStep;
        }

        bool TBarrierChain::TBarrierValue::operator <(const TBarrierValue &v) const {
            return CollectGen < v.CollectGen || (CollectGen == v.CollectGen && CollectStep < v.CollectStep);
        }

        void TBarrierChain::TBarrierValue::Output(IOutputStream &str) const {
            str << "{CollectGen# " << CollectGen << " CollectStep# " << CollectStep << "}";
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TBarrierChain::TTabletCmdValue
        ////////////////////////////////////////////////////////////////////////////////////////////
        void TBarrierChain::TTabletCmdValue::Output(IOutputStream &str, const TIngressCache *ingrCache) const {
            str << "{BarrierValue# ";
            BarrierValue.Output(str);
            str << " Ingress# " << Ingress.ToString(ingrCache) << "}";
        }

        ////////////////////////////////////////////////////////////////////////////////////////////
        // TBarrierChain
        ////////////////////////////////////////////////////////////////////////////////////////////
        void TBarrierChain::Update(
                const TBlobStorageGroupInfo& info,
                bool gcOnlySynced,
                const TKeyBarrier &key,
                const TMemRecBarrier &memRec)
        {
            TTabletCmdId newCmdId(key.Gen, key.GenCounter);
            TBarrierValue newBarVal(memRec.CollectGen, memRec.CollectStep);

            auto insRes = Chain.insert(TChain::value_type(newCmdId, TTabletCmdValue(newBarVal, memRec.Ingress)));
            // iterator to the element in map
            TChain::iterator &it = insRes.first;
            // stored value
            TTabletCmdValue &val = it->second;
            if (!insRes.second) {
                // already exists
                Y_ABORT_UNLESS(val.BarrierValue == newBarVal);
                // update stored ingress
                TBarrierIngress::Merge(val.Ingress, memRec.Ingress);
            }

            if (!gcOnlySynced || key.Hard || val.Ingress.IsQuorum(info)) {
                Advance({key.Gen, key.GenCounter, val.BarrierValue.CollectGen, val.BarrierValue.CollectStep});
            }
        }

        TMaybe<TCurrentBarrier> TBarrierChain::FindNewQuorum(const TBlobStorageGroupInfo& info) const {
            // A change of realm roles can complete a pending command without another sync.
            // Never undo a barrier that has already been applied.
            for (auto it = Chain.rbegin(); it != Chain.rend(); ++it) {
                const auto& [id, value] = *it;
                if (CurrentBarrier && !(TTabletCmdId(CurrentBarrier->Gen, CurrentBarrier->GenCounter) < id)) {
                    break;
                }
                if (CurrentBarrier && std::tie(CurrentBarrier->CollectGen, CurrentBarrier->CollectStep) >
                        std::tie(value.BarrierValue.CollectGen, value.BarrierValue.CollectStep)) {
                    continue;
                }
                if (value.Ingress.IsQuorum(info)) {
                    return TCurrentBarrier(id.Gen, id.GenCounter, value.BarrierValue.CollectGen, value.BarrierValue.CollectStep);
                }
            }
            return {};
        }

        void TBarrierChain::Advance(const TCurrentBarrier& barrier) {
            if (CurrentBarrier && std::tie(CurrentBarrier->CollectGen, CurrentBarrier->CollectStep) >
                    std::tie(barrier.CollectGen, barrier.CollectStep)) {
                return;
            }
            CurrentBarrier = barrier;
            const TTabletCmdId id(barrier.Gen, barrier.GenCounter);
            while (!Chain.empty() && Chain.begin()->first < id) {
                Chain.erase(Chain.begin());
            }
        }

        void TBarrierChain::Output(IOutputStream &str, const TIngressCache *ingrCache) const {
            str << "{CurrentBarrier# ";
            if (CurrentBarrier) {
                CurrentBarrier->Output(str);
            } else {
                str << "null";
            }
            str << " Chain# [";
            for (const auto &x : Chain) {
                str << " {CmdId# ";
                x.first.Output(str);
                str << " CmdValue# ";
                x.second.Output(str, ingrCache);
                str << "}";
            }
            str << "]}";
        }

    } // NBarriers
} // NKikimr
