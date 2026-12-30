#include "tx__reassign_tablets.h"

#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr::NHive {

TTxReassignTablets::TTxReassignTablets(const TActorId& source, THive* hive, TString user)
    : TBase(hive)
    , TLoggedTransaction(std::move(user), hive)
    , Source(source)
{}

TTxReassignTablets::TTxReassignTablets(TEvReassignTablets::TEvCreateRequest::TPtr& ev, THive* hive)
    : TTxReassignTablets(ev->Sender, hive, ev->Get()->Record.GetUserSID())
{
    const auto& record = ev->Get()->Record;
    Cookie = ev->Cookie;
    GroupId = record.GetGroupId();
    StoragePool = record.GetStoragePool();
    Async = record.GetAsync();
    MaxInFlight = record.GetMaxInFlight();
    TabletPercent = record.GetPercent();
    if ((StoragePool.empty() && !GroupId) || MaxInFlight == 0 || TabletPercent > 100) {
        Error = "invalid reassign parameters";
    }
}

bool TTxReassignTablets::TTabletFilter::operator()(const TLeaderTabletInfo* tablet) const {
    if (tablet->IsDeleting()) {
        return false;
    }
    if (auto* tabletId = std::get_if<TTabletId>(&TabletId); tabletId && *tabletId != tablet->Id) {
        return false;
    }
    return TabletType == TTabletTypes::TypeInvalid || TabletType == tablet->Type;
}

bool TTxReassignTablets::TTabletFilter::IsValidFilter(TString& error) const {
    if (std::holds_alternative<std::monostate>(TabletId)) {
        error = "must specify tablet";
        return false;
    }
    return true;
}

TInstant TTxReassignTablets::GetMaxTimestamp(const TReassignOperation& operation) const {
    TInstant max;
    const auto* tablet = Self->FindTablet(operation.TabletId);
    for (const auto& channel : tablet->TabletStorageInfo->Channels) {
        if (operation.TabletChannels.empty()
                || std::find(
                    operation.TabletChannels.begin(),
                    operation.TabletChannels.end(),
                    channel.Channel) != operation.TabletChannels.end()) {
            if (tablet->ChannelProfileNewGroup.test(channel.Channel)) {
                return TInstant::Max();
            }
            const auto* latest = channel.LatestEntry();
            if (latest != nullptr && latest->Timestamp > max) {
                max = latest->Timestamp;
            }
        }
    }
    return max;
}

std::vector<TReassignOperation> TTxReassignTablets::SelectOperations() const {
    std::vector<TReassignOperation> operations;
    auto selectTablet = [&](TLeaderTabletInfo* tablet) {
        if (!TabletFilter(tablet)) {
            return;
        }
        TVector<ui32> channels;
        TVector<ui32> forcedGroupIds;
        for (const auto& channel : tablet->TabletStorageInfo->Channels) {
            if (StoragePool && channel.StoragePool != StoragePool) {
                continue;
            }
            auto requested = Find(TabletChannels, channel.Channel);
            if (!TabletChannels.empty() && requested == TabletChannels.end()) {
                continue;
            }
            const auto* latest = channel.LatestEntry();
            if ((GroupId || StoragePool) && (!latest || (GroupId && latest->GroupID != GroupId))) {
                continue;
            }
            channels.push_back(channel.Channel);
            if (!ForcedGroupIds.empty()) {
                forcedGroupIds.push_back(ForcedGroupIds[std::distance(TabletChannels.begin(), requested)]);
            }
        }
        if (channels.empty()) {
            return;
        }
        if (!ForcedGroupIds.empty() && !GroupId && !StoragePool) {
            // Checked assignment preserves the legacy forced-group ordering for unfiltered requests.
            operations.emplace_back(tablet->Id, TabletChannels, ForcedGroupIds, Async);
        } else {
            operations.emplace_back(tablet->Id, channels, forcedGroupIds, Async);
            operations.back().SourceGroupId = GroupId;
            operations.back().SourceStoragePool = StoragePool;
        }
    };

    if (const auto* tabletId = std::get_if<TTabletId>(&TabletFilter.TabletId)) {
        if (auto* tablet = Self->FindTablet(*tabletId)) {
            selectTablet(tablet);
        }
    } else {
        for (auto& [tabletId, tablet] : Self->Tablets) {
            selectTablet(&tablet);
        }
    }

    if (TabletPercent != 100) {
        THashMap<TTabletId, TInstant> timestamps;
        timestamps.reserve(operations.size());
        for (const auto& operation : operations) {
            timestamps.emplace(operation.TabletId, GetMaxTimestamp(operation));
        }
        std::sort(operations.begin(), operations.end(), [&](const auto& lhs, const auto& rhs) {
            return std::make_tuple(timestamps.at(lhs.TabletId), lhs.TabletId)
                < std::make_tuple(timestamps.at(rhs.TabletId), rhs.TabletId);
        });
        operations.erase(operations.begin() + operations.size() * TabletPercent / 100, operations.end());
    }
    return operations;
}

bool TTxReassignTablets::Execute(TTransactionContext& txc, const TActorContext&) {
    if (Error) {
        return true;
    }
    if (!ForcedGroupIds.empty() && ForcedGroupIds.size() != TabletChannels.size()) {
        Error = "forcedGroup size should be equal to channel size";
        return true;
    }
    if (!ForcedGroupIds.empty() && Async) {
        Error = "cannot provide force groups in async mode";
        return true;
    }
    if (!TabletFilter.IsValidFilter(Error)) {
        return true;
    }
    auto operations = SelectOperations();
    if (!ForcedGroupIds.empty()) {
        for (const auto& operation : operations) {
            const auto* tablet = Self->FindTablet(operation.TabletId);
            for (ui32 requested : TabletChannels) {
                const auto& channels = tablet->TabletStorageInfo->Channels;
                if (std::none_of(channels.begin(), channels.end(), [&](const auto& channel) {
                    return channel.Channel == requested;
                })) {
                    Error = "forced reassign channel does not exist";
                    return true;
                }
            }
        }
    }

    TStringBuilder description;
    if (TabletPercent != 100) {
        description << TabletPercent << "% of ";
    }
    TabletFilter.ToString(description);
    if (StoragePool) {
        description << StoragePool << ", ";
    }
    description << (GroupId ? ToString(GroupId) : "all groups");
    if (!CheckTabletsCount(operations.size())) {
        return true;
    }

    NIceDb::TNiceDb db(txc.DB);
    NJson::TJsonValue jsonOperation;
    jsonOperation["Reassign"] = description;
    jsonOperation["TabletsCount"] = operations.size();
    jsonOperation["MaxInFlight"] = MaxInFlight;
    jsonOperation["Async"] = Async;
    if (const auto* tabletId = std::get_if<TTabletId>(&TabletFilter.TabletId)) {
        jsonOperation["Tablet"] = *tabletId;
    } else {
        jsonOperation["Tablet"] = "all";
    }
    jsonOperation["TabletType"] = TabletFilter.TabletType == TTabletTypes::TypeInvalid
        ? "all" : TTabletTypes::EType_Name(TabletFilter.TabletType);
    if (GroupId) {
        jsonOperation["SourceGroup"] = GroupId;
    } else {
        jsonOperation["SourceGroup"] = "all";
    }
    jsonOperation["StoragePool"] = StoragePool;
    jsonOperation["Percent"] = TabletPercent;
    if (TabletChannels.empty()) {
        jsonOperation["Channels"] = "all";
    } else {
        for (ui32 channel : TabletChannels) {
            jsonOperation["Channels"].AppendValue(channel);
        }
    }
    jsonOperation["ForcedGroups"].SetType(NJson::JSON_ARRAY);
    for (size_t i = 0; i < ForcedGroupIds.size(); ++i) {
        NJson::TJsonValue target;
        target["Channel"] = TabletChannels[i];
        target["GroupId"] = ForcedGroupIds[i];
        jsonOperation["ForcedGroups"].AppendValue(std::move(target));
    }
    WriteOperation(db, jsonOperation, LogDescription);

    SelectedTablets = operations.size();
    const TActorId completionSource = Callback ? Source : TActorId();
    ReassignId = Self->StartReassignActor(std::move(operations), completionSource, MaxInFlight, description, std::move(Callback));
    return true;
}

void TTxReassignTablets::Complete(const TActorContext& ctx) {
    auto reply = std::make_unique<TEvReassignTablets::TEvCreateResponse>();
    reply->Record.SetStatus(Error ? Ydb::StatusIds::PRECONDITION_FAILED : Ydb::StatusIds::SUCCESS);
    reply->Record.SetSelectedTablets(SelectedTablets);
    if (Error) {
        NYql::IssueToMessage(NYql::TIssue(Error), reply->Record.AddIssues());
    } else {
        reply->Record.SetReassignId(ReassignId);
        reply->Record.SetHiveGeneration(Self->HiveGeneration);
    }
    ctx.Send(Source, reply.release(), 0, Cookie);
}

void THive::Handle(TEvReassignTablets::TEvCreateRequest::TPtr& ev) {
    Execute(new TTxReassignTablets(ev, this));
}

} // namespace NKikimr::NHive
