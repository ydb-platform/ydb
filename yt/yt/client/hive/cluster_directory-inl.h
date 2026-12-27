#ifndef CLUSTER_DIRECTORY_INL_H_
#error "Direct inclusion of this file is not allowed, include cluster_directory.h"
// For the sake of sane code completion.
#include "cluster_directory.h"
#endif

#include "private.h"
#include "config.h"

#include <yt/yt_proto/yt/client/hive/proto/cluster_directory.pb.h>

#include <yt/yt/core/concurrency/context_switch.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/convert.h>

namespace NYT::NHiveClient {

////////////////////////////////////////////////////////////////////////////////

template <std::derived_from<NApi::IConnection> TConnection>
TClusterDirectoryBase<TConnection>::TClusterDirectoryBase(TConnection::TConnectionOptions connectionOptions)
    : ConnectionOptions_(std::move(connectionOptions))
{ }

template <std::derived_from<NApi::IConnection> TConnection>
TIntrusivePtr<TConnection> TClusterDirectoryBase<TConnection>::FindConnection(NApi::TClusterTag cellTag) const
{
    auto guard = Guard(Lock_);
    auto it = CellTagToCluster_.find(cellTag);
    return it == CellTagToCluster_.end() ? nullptr : it->second.Connection;
}

template <std::derived_from<NApi::IConnection> TConnection>
TIntrusivePtr<TConnection> TClusterDirectoryBase<TConnection>::GetConnectionOrThrow(NApi::TClusterTag cellTag) const
{
    auto connection = FindConnection(cellTag);
    if (!connection) {
        THROW_ERROR_EXCEPTION("Cannot find cluster with tag %Qv", cellTag);
    }
    return connection;
}

template <std::derived_from<NApi::IConnection> TConnection>
TIntrusivePtr<TConnection> TClusterDirectoryBase<TConnection>::GetConnection(NApi::TClusterTag cellTag) const
{
    auto connection = FindConnection(cellTag);
    YT_VERIFY(connection);
    return connection;
}

template <std::derived_from<NApi::IConnection> TConnection>
TIntrusivePtr<TConnection> TClusterDirectoryBase<TConnection>::FindConnection(const std::string& clusterName) const
{
    auto guard = Guard(Lock_);
    auto it = NameToCluster_.find(clusterName);
    return it == NameToCluster_.end() ? nullptr : it->second.Connection;
}

template <std::derived_from<NApi::IConnection> TConnection>
TIntrusivePtr<TConnection> TClusterDirectoryBase<TConnection>::GetConnectionOrThrow(const std::string& clusterName) const
{
    auto connection = FindConnection(clusterName);
    if (!connection) {
        THROW_ERROR_EXCEPTION("Cannot find cluster with name %Qv", clusterName);
    }
    return connection;
}

template <std::derived_from<NApi::IConnection> TConnection>
TIntrusivePtr<TConnection> TClusterDirectoryBase<TConnection>::GetConnection(const std::string& clusterName) const
{
    auto connection = FindConnection(clusterName);
    YT_VERIFY(connection);
    return connection;
}

template <std::derived_from<NApi::IConnection> TConnection>
std::vector<std::string> TClusterDirectoryBase<TConnection>::GetClusterNames() const
{
    auto guard = Guard(Lock_);
    return GetKeys(NameToCluster_);
}

template <std::derived_from<NApi::IConnection> TConnection>
void TClusterDirectoryBase<TConnection>::RemoveCluster(const std::string& name)
{
    TConnectionPtr removedConnection;
    auto terminateConection = Finally([&] {
        if (removedConnection) {
            removedConnection->Terminate();
        }
    });

    {
        auto guard = Guard(Lock_);
        auto nameIt = NameToCluster_.find(name);
        if (nameIt == NameToCluster_.end()) {
            return;
        }
        const auto& cluster = nameIt->second;
        auto cellTags = GetCellTags(cluster);
        removedConnection = cluster.Connection;
        if (auto tvmId = cluster.Connection->GetTvmId()) {
            auto tvmIdsIt = ClusterTvmIds_.find(*tvmId);
            YT_VERIFY(tvmIdsIt != ClusterTvmIds_.end());
            ClusterTvmIds_.erase(tvmIdsIt);
        }
        NameToCluster_.erase(nameIt);
        for (auto cellTag : cellTags) {
            YT_VERIFY(CellTagToCluster_.erase(cellTag) == 1);
        }
        GuardedClearClusterState(name);

        auto Logger = HiveClientLogger;
        YT_TLOG_DEBUG("Remote cluster unregistered")
            .With("Name", name)
            .With("CellTags", cellTags);
    }

    {
        NConcurrency::TForbidContextSwitchGuard guard;
        OnClusterUnregistered_.Fire(name);
    }
}

template <std::derived_from<NApi::IConnection> TConnection>
void TClusterDirectoryBase<TConnection>::Clear()
{
    auto guard = Guard(Lock_);
    GuardedClear();
}

template <std::derived_from<NApi::IConnection> TConnection>
void TClusterDirectoryBase<TConnection>::GuardedClear()
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);

    CellTagToCluster_.clear();
    NameToCluster_.clear();
    ClusterTvmIds_.clear();
    LastSuccessfulUpdateTime_.reset();

    auto Logger = HiveClientLogger;
    YT_TLOG_DEBUG("Cluster directory cleared");
}

template <std::derived_from<NApi::IConnection> TConnection>
TError TClusterDirectoryBase<TConnection>::TryUpdateCluster(const std::string& name, const NYTree::INodePtr& connectionConfig)
{
    try {
        auto Logger = HiveClientLogger;

        TConnectionPtr connectionToTerminate;
        auto terminateConnection = Finally([&] {
            if (connectionToTerminate) {
                connectionToTerminate->Terminate();
            }
        });

        bool fire = false;
        auto addNewCluster = [&] (const TCluster& cluster) {
            for (auto cellTag : GetCellTags(cluster)) {
                if (CellTagToCluster_.contains(cellTag)) {
                    GuardedClearClusterState(name);
                    THROW_ERROR_EXCEPTION("Duplicate cell tag %Qv", cellTag)
                        .With("first_cluster_name", CellTagToCluster_[cellTag].Name)
                        .With("second_cluster_name", name);
                }
                CellTagToCluster_[cellTag] = cluster;
            }
            NameToCluster_[name] = cluster;
            if (auto tvmId = cluster.Connection->GetTvmId()) {
                ClusterTvmIds_.insert(*tvmId);
            }

            fire = true;
        };

        {
            auto guard = Guard(Lock_);
            auto nameIt = NameToCluster_.find(name);
            if (nameIt == NameToCluster_.end()) {
                auto cluster = CreateCluster(name, connectionConfig);
                addNewCluster(cluster);
                auto cellTags = GetCellTags(cluster);
                YT_TLOG_DEBUG("Remote cluster registered")
                    .With("Name", name)
                    .With("CellTags", cellTags);
            } else if (!AreNodesEqual(nameIt->second.ConnectionConfig, connectionConfig)) {
                auto cluster = CreateCluster(name, connectionConfig);
                auto oldTvmId = nameIt->second.Connection->GetTvmId();
                auto oldCellTags = GetCellTags(nameIt->second);
                connectionToTerminate = std::move(nameIt->second.Connection);
                for (auto cellTag : oldCellTags) {
                    CellTagToCluster_.erase(cellTag);
                }
                NameToCluster_.erase(nameIt);
                if (oldTvmId) {
                    auto tvmIdsIt = ClusterTvmIds_.find(*oldTvmId);
                    YT_VERIFY(tvmIdsIt != ClusterTvmIds_.end());
                    ClusterTvmIds_.erase(tvmIdsIt);
                }
                addNewCluster(cluster);
                auto cellTags = GetCellTags(cluster);
                YT_TLOG_DEBUG("Remote cluster updated")
                    .With("Name", name)
                    .With("CellTags", cellTags);
            }
        }

        if (fire) {
            NConcurrency::TForbidContextSwitchGuard guard;
            OnClusterUpdated_.Fire(name, connectionConfig);
        }
    } catch (const std::exception& ex) {
        return TError(ex);
    }

    return TError();
}

template <std::derived_from<NApi::IConnection> TConnection>
TClusterDirectoryUpdateResult TClusterDirectoryBase<TConnection>::TryUpdateDirectory(const NProto::TClusterDirectory& protoDirectory)
{
    THashMap<std::string, NYTree::INodePtr> nameToConfig;
    for (const auto& item : protoDirectory.items()) {
        YT_VERIFY(nameToConfig.emplace(
            item.name(),
            NYTree::ConvertToNode(NYson::TYsonString(item.config()))).second);
    }

    return TryUpdateDirectory(nameToConfig);
}

template <std::derived_from<NApi::IConnection> TConnection>
TClusterDirectoryUpdateResult TClusterDirectoryBase<TConnection>::TryUpdateDirectory(const TClusterDirectoryConfigPtr& config)
{
    return TryUpdateDirectory(config->PerClusterConnectionConfig);
}

template <std::derived_from<NApi::IConnection> TConnection>
TClusterDirectoryUpdateResult TClusterDirectoryBase<TConnection>::TryUpdateDirectory(
    const THashMap<std::string, NYTree::INodePtr>& nameToConfig)
{
    TClusterDirectoryUpdateResult result;

    for (const auto& name : GetClusterNames()) {
        if (nameToConfig.find(name) == nameToConfig.end()) {
            RemoveCluster(name);
        }
    }

    for (const auto& [name, config] : nameToConfig) {
        result.ClusterToErrorMapping[name] = TryUpdateCluster(name, config);
    }

    {
        auto guard = Guard(Lock_);
        LastSuccessfulUpdateTime_ = TInstant::Now();
    }

    return result;
}

template <std::derived_from<NApi::IConnection> TConnection>
void TClusterDirectoryBase<TConnection>::UpdateDirectory(const NProto::TClusterDirectory& protoDirectory)
{
    auto cumulativeError = TryUpdateDirectory(protoDirectory)
        .GetCumulativeError();
    if (cumulativeError.IsOK()) {
        return;
    }

    auto Logger = HiveClientLogger;
    YT_TLOG_ALERT_AND_THROW("Failed to update cluster directory")
        .With(cumulativeError);
}

template <std::derived_from<NApi::IConnection> TConnection>
void TClusterDirectoryBase<TConnection>::UpdateDirectory(const TClusterDirectoryConfigPtr& config)
{
    auto cumulativeError = TryUpdateDirectory(config)
        .GetCumulativeError();
    if (cumulativeError.IsOK()) {
        return;
    }

    auto Logger = HiveClientLogger;
    YT_TLOG_ALERT_AND_THROW("Failed to update cluster directory")
        .With(cumulativeError);
}

template <std::derived_from<NApi::IConnection> TConnection>
bool TClusterDirectoryBase<TConnection>::HasTvmId(NAuth::TTvmId tvmId) const
{
    auto guard = Guard(Lock_);
    return ClusterTvmIds_.find(tvmId) != ClusterTvmIds_.end();
}

template <std::derived_from<NApi::IConnection> TConnection>
std::optional<typename TClusterDirectoryBase<TConnection>::TCluster> TClusterDirectoryBase<TConnection>::FindCluster(
    const std::string& name) const
{
    auto guard = Guard(Lock_);
    return GuardedFindCluster(name);
}

template <std::derived_from<NApi::IConnection> TConnection>
std::optional<typename TClusterDirectoryBase<TConnection>::TCluster> TClusterDirectoryBase<TConnection>::GuardedFindCluster(
    const std::string& name) const
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);
    auto it = NameToCluster_.find(name);
    if (it == NameToCluster_.end()) {
        return std::nullopt;
    }
    return it->second;
}

template <std::derived_from<NApi::IConnection> TConnection>
std::vector<typename TClusterDirectoryBase<TConnection>::TCluster> TClusterDirectoryBase<TConnection>::GuardedGetClusters() const
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);
    return GetValues(NameToCluster_);
}

template <std::derived_from<NApi::IConnection> TConnection>
std::optional<TInstant> TClusterDirectoryBase<TConnection>::GetLastSuccessfulUpdateTime() const
{
    auto guard = Guard(Lock_);
    return LastSuccessfulUpdateTime_;
}

template <std::derived_from<NApi::IConnection> TConnection>
TClusterDirectoryBase<TConnection>::TCluster TClusterDirectoryBase<TConnection>::CreateCluster(
    const std::string& name,
    const NYTree::INodePtr& config)
{
    TCluster cluster{
        .Name = name,
        .ConnectionConfig = config,
    };

    try {
        cluster.Connection = CreateConnection(name, config);
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Error creating connection to cluster %Qv",
            name)
            .With(ex);
    }
    return cluster;
}

template <std::derived_from<NApi::IConnection> TConnection>
NObjectClient::TCellTagList TClusterDirectoryBase<TConnection>::GetCellTags(
    const TClusterDirectoryBase<TConnection>::TCluster& cluster)
{
    return {cluster.Connection->GetClusterTag()};
}

template <std::derived_from<NApi::IConnection> TConnection>
void TClusterDirectoryBase<TConnection>::GuardedClearClusterState(const std::string& /*name*/)
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHiveClient
