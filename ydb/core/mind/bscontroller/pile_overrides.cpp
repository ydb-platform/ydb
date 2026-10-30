#include "config.h"
#include "group_geometry_info.h"

#include <ydb/core/blobstorage/base/utility.h>
#include <google/protobuf/util/message_differencer.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

    std::optional<TString> TBlobStorageController::ValidatePileOverrideKinds(
            const TStoragePoolPileOverrideRules& rules, const TMap<TString, TPDiskKindInfo>& kinds) {
        for (const auto& rule : rules) {
            if (!rule.GetAllKinds() && !rule.KindSize()) {
                continue; // not a dynamic pool rule
            }
            try {
                for (const auto& filter : rule.GetPDiskFilters().GetPDiskFilter()) {
                    ParsePDiskFilter(kinds, 0, 0, filter);
                }
            } catch (const TExError& ex) {
                return TStringBuilder() << "invalid storage pool pile override Piles# "
                    << FormatList(rule.GetPileName()) << ": " << ex.what();
            }
        }
        return std::nullopt;
    }

    std::optional<TString> TBlobStorageController::TConfigState::PreparePileOverrides() {
        const auto& rules = StorageConfig->GetBlobStorageConfig().GetStoragePoolPileOverrides();
        if (auto error = ValidatePileOverrideKinds(rules, PDiskKinds.Get())) {
            return error;
        }
        if (auto error = Self.CheckGroupsAgainstPileOverrides(rules, this)) {
            return error;
        }
        const auto& applied = Self.AppliedPileOverrides;
        if (!applied || !std::equal(applied->GetRule().begin(), applied->GetRule().end(), rules.begin(), rules.end(),
                [](const auto& x, const auto& y) { return google::protobuf::util::MessageDifferencer::Equals(x, y); })) {
            auto& value = PileOverridesToCommit.emplace();
            value.MutableRule()->CopyFrom(rules);
            value.SetStorageConfigGeneration(StorageConfig->GetGeneration());
        }
        return std::nullopt;
    }

    // Adopts storage pool pile overrides of the current StorageConfig. Distconf commits StorageConfig on its own, and the
    // groups could change after BSC had validated the proposed config, so checking and adopting the rules must happen
    // in one BSC transaction. Catalog changes defer adoption to the configuration transaction. Rules that don't fit
    // stay unadopted, and adoption is retried whenever groups, pools, or the catalog change.
    class TBlobStorageController::TTxUpdatePileOverrides : public TTransactionBase<TBlobStorageController> {
        bool Adopted = false;

    public:
        TTxUpdatePileOverrides(TBlobStorageController *self)
            : TTransactionBase(self)
        {}

        TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_PILE_OVERRIDES; }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            Y_ABORT_UNLESS(Self->StorageConfig);
            // Removing a backup pile definition also releases its name for reuse. Keep settings while it is INACTIVE.
            for (auto it = Self->BackupPileS3Settings.begin(); it != Self->BackupPileS3Settings.end(); ) {
                const auto* pile = Self->BridgeInfo ? Self->BridgeInfo->ResolvePile(it->first) : nullptr;
                if (pile && pile->Type == NKikimrBridge::BACKUP && it->second.MatchesDefinition(*pile)) {
                    ++it;
                } else {
                    NIceDb::TNiceDb(txc.DB).Table<Schema::BackupPileS3Settings>().Key(it->first).Delete();
                    it = Self->BackupPileS3Settings.erase(it);
                }
            }
            const auto& config = *Self->StorageConfig;
            if (Self->SelfManagementEnabled && config.GetSelfManagementConfig().GetAutomaticBoxManagement()) {
                if (auto request = Self->BuildConfigRequestFromStorageConfig(config, Self->HostRecords, false)) {
                    for (const auto& command : request->Record.GetRequest().GetCommand()) {
                        if (command.HasDefinePDiskKind() || command.HasDeletePDiskKind()) {
                            // That transaction adopts the rules together with the catalog, after validating both.
                            return true;
                        }
                    }
                }
            }
            const auto& rules = config.GetBlobStorageConfig().GetStoragePoolPileOverrides();
            auto& applied = Self->AppliedPileOverrides;

            std::optional<TString> error;
            if (applied && std::equal(applied->GetRule().begin(), applied->GetRule().end(), rules.begin(), rules.end(),
                    [](const auto& x, const auto& y) { return google::protobuf::util::MessageDifferencer::Equals(x, y); })) {
                // nothing to adopt
            } else if ((error = Self->ValidatePileOverrideKinds(rules, Self->PDiskKinds))
                    || (applied && (error = Self->CheckGroupsAgainstPileOverrides(rules)))) {
                // A configuration transaction may still need to introduce the kinds used by these rules.
                // Keep the previous rules until both the catalog and the groups allow adoption.
            } else {
                // the tablet adopting the overrides for the first time has been following the ones of StorageConfig
                // anyway, so they are taken as they are
                NKikimrBlobStorage::TStoragePoolPileOverrides value;
                value.MutableRule()->CopyFrom(rules);
                value.SetStorageConfigGeneration(config.GetGeneration());
                NIceDb::TNiceDb(txc.DB).Table<Schema::State>().Key(true).Update<Schema::State::AppliedPileOverrides>(value);
                applied.emplace(std::move(value));
                Adopted = true;

                for (auto& [groupId, group] : Self->GroupMap) {
                    group->CalculateLayoutStatus(Self, [&] {
                        return TGroupGeometryInfo::FromStoragePool(group->Topology->GType,
                            Self->GetStoragePoolForPile(group->StoragePoolId, group->BridgePileId));
                    });
                }

                YDB_LOG_NOTICE("Storage pool pile overrides adopted",
                    {"marker", "BSCPO01"},
                    {"storageConfigGeneration", config.GetGeneration()},
                    {"numRules", rules.size()});
            }

            if (error && error != Self->PileOverridesError) {
                YDB_LOG_ERROR("Storage pool pile overrides of StorageConfig are not applied, the previous ones are in effect",
                    {"marker", "BSCPO02"},
                    {"storageConfigGeneration", config.GetGeneration()},
                    {"appliedStorageConfigGeneration", applied ? applied->GetStorageConfigGeneration() : 0},
                    {"error", *error});
            }
            Self->PileOverridesError = std::move(error);
            Self->TabletCounters->Simple()[NBlobStorageController::COUNTER_PILE_OVERRIDES_NOT_APPLIED] =
                Self->PileOverridesError.has_value();

            return true;
        }

        void Complete(const TActorContext&) override {
            if (Adopted) {
                Self->InitializeSelfHealState();
            }
        }
    };

    void TBlobStorageController::UpdatePileOverrides() {
        Execute(new TTxUpdatePileOverrides(this));
    }

} // NKikimr::NBsController
