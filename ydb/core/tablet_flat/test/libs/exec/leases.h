#pragma once

#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NTabletFlatExecutor::NTest {

    struct TEvLeasesTablet {
        enum EEv {
            EvWrite = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvWriteAck,
            EvRead,
            EvReadResult,
        };

        struct TEvWrite : public TEventLocal<TEvWrite, EvWrite> {
            TEvWrite(ui64 key, ui64 value)
                : Key(key)
                , Value(value)
            { }

            const ui64 Key;
            const ui64 Value;
        };

        struct TEvWriteAck : public TEventLocal<TEvWriteAck, EvWriteAck> {
            TEvWriteAck(ui64 key)
                : Key(key)
            { }

            const ui64 Key;
        };

        struct TEvRead : public TEventLocal<TEvRead, EvRead> {
            TEvRead(ui64 key)
                : Key(key)
            { }

            const ui64 Key;
        };

        struct TEvReadResult : public TEventLocal<TEvReadResult, EvReadResult> {
            TEvReadResult(ui64 key, ui64 value)
                : Key(key)
                , Value(value)
            { }

            const ui64 Key;
            const ui64 Value;
        };
    };

    class TLeasesTablet
        : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TLeasesTablet>>
        , public TTabletExecutedFlat
    {
    public:
        TLeasesTablet(const TActorId& tablet, TTabletStorageInfo* info, bool enableInitialLease)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
            , EnableInitialLease(enableInitialLease)
        { }

    private:
        struct Schema : NIceDb::Schema {
            struct Data : Table<1> {
                struct Key : Column<1, NScheme::NTypeIds::Uint64> {};
                struct Value : Column<2, NScheme::NTypeIds::Uint64> {};

                using TKey = TableKey<Key>;
                using TColumns = TableColumns<Key, Value>;
            };

            using TTables = SchemaTables<Data>;
        };

        using TTxBase = TTransactionBase<TLeasesTablet>;

        struct TTxInitSchema : public TTxBase {
            TTxInitSchema(TSelf* self)
                : TTxBase(self)
            { }

            bool Execute(TTransactionContext& txc, const TActorContext&) {
                NIceDb::TNiceDb db(txc.DB);
                db.Materialize<Schema>();
                Self->RunTxInit();
                return true;
            }

            void Complete(const TActorContext&) {
                // nothing
            }
        };

        void RunTxInitSchema() {
            Execute(new TTxInitSchema(this));
        }

        struct TTxInit : public TTxBase {
            TTxInit(TSelf* self)
                : TTxBase(self)
            { }

            bool Execute(TTransactionContext& txc, const TActorContext&) {
                NIceDb::TNiceDb db(txc.DB);

                auto rowset = db.Table<Schema::Data>().Select();
                if (!rowset.IsReady()) {
                    return false;
                }
                while (!rowset.EndOfSet()) {
                    ui64 key = rowset.GetValue<Schema::Data::Key>();
                    ui64 value = rowset.GetValue<Schema::Data::Value>();
                    Self->Data[key] = value;
                    if (!rowset.Next()) {
                        return false;
                    }
                }

                return true;
            }

            void Complete(const TActorContext& ctx) {
                Self->SwitchToWork(ctx);
            }
        };

        void RunTxInit() {
            Execute(new TTxInit(this));
        }

        struct TTxWrite : public TTxBase {
            TTxWrite(TSelf* self, TEvLeasesTablet::TEvWrite::TPtr&& ev)
                : TTxBase(self)
                , Ev(std::move(ev))
            { }

            bool Execute(TTransactionContext& txc, const TActorContext&) {
                auto* msg = Ev->Get();

                NIceDb::TNiceDb db(txc.DB);

                db.Table<Schema::Data>().Key(msg->Key).Update(
                    NIceDb::TUpdate<Schema::Data::Value>(msg->Value));
                return true;
            }

            void Complete(const TActorContext& ctx) {
                auto* msg = Ev->Get();
                Self->Data[msg->Key] = msg->Value;

                ctx.Send(Ev->Sender, new TEvLeasesTablet::TEvWriteAck(msg->Key), 0, Ev->Cookie);
            }

            const TEvLeasesTablet::TEvWrite::TPtr Ev;
        };

        void Handle(TEvLeasesTablet::TEvWrite::TPtr& ev) {
            Execute(new TTxWrite(this, std::move(ev)));
        }

        void Handle(TEvLeasesTablet::TEvRead::TPtr& ev) {
            auto sender = ev->Sender;
            auto cookie = ev->Cookie;
            auto key = ev->Get()->Key;
            auto value = Data[key];
            Executor()->ConfirmReadOnlyLease([this, sender, cookie, key, value]() {
                Send(sender, new TEvLeasesTablet::TEvReadResult(key, value), 0, cookie);
            });
        }

    private:
        void OnDetach(const TActorContext& ctx) override {
            Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) override {
            Die(ctx);
        }

        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext&) override {
            Become(&TThis::StateWork);
            RunTxInitSchema();
        }

        void SwitchToWork(const TActorContext& ctx) {
            SignalTabletActive(ctx);
        }

        bool ReadOnlyLeaseEnabled() override {
            return EnableInitialLease;
        }

    private:
        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvLeasesTablet::TEvWrite, Handle);
                hFunc(TEvLeasesTablet::TEvRead, Handle);
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }

    private:
        const bool EnableInitialLease;
        THashMap<ui64, ui64> Data;
    };

} // namespace NKikimr::NTabletFlatExecutor::NTest
