#include "mon_render_chaos.h"

#include "mon_model.h"

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/algorithm.h>
#include <util/generic/set.h>
#include <util/generic/strbuf.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

using EChaosMode = TChaosConfig::TChaosNodeConfig::EChaosMode;

EChaosMode NodeMode(const TChaosConfig& config, ui32 nodeId, ui32 dbgIndex)
{
    const auto* nodeConfig =
        config.NodeConfigs.FindPtr(TChaosConfig::TDbgAndNodeId{
            .NodeId = nodeId,
            .DbgIndex = dbgIndex,
        });
    return nodeConfig ? nodeConfig->Mode : EChaosMode::Enabled;
}

void RenderToggle(
    const TTabletInfo& tabletInfo,
    ui32 nodeId,
    TStringBuf dbg,
    EChaosMode currentMode,
    IOutputStream& str)
{
    // A click disables an enabled node and clears any other mode.
    const TStringBuf action =
        currentMode == EChaosMode::Enabled ? "disable" : "enable";
    TStringBuf stateClass = "chaos-toggle-on";
    if (currentMode == EChaosMode::Disabled) {
        stateClass = "chaos-toggle-off";
    } else if (currentMode == EChaosMode::WriteRepliesLost) {
        stateClass = "chaos-toggle-lost";
    }

    TStringBuilder label;
    label << (currentMode == EChaosMode::Disabled ? "Enable" : "Disable")
          << " node " << nodeId;
    if (dbg == "all") {
        label << " in all DBGs";
    } else {
        label << " in DBG #" << dbg;
    }

    // The tablet reads URL parameters, while the monitoring proxy routes POST
    // requests using the same parameters from the request body.
    str << "<form method='post' action='?TabletID=" << tabletInfo.TabletId
        << "&page=chaos&action=" << action << "&node=" << nodeId
        << "&dbg=" << dbg << "' class='chaos-toggle-form'>"
        << "<input type='hidden' name='TabletID' value='" << tabletInfo.TabletId
        << "'/>"
        << "<input type='hidden' name='page' value='chaos'/>"
        << "<input type='hidden' name='action' value='" << action << "'/>"
        << "<input type='hidden' name='node' value='" << nodeId << "'/>"
        << "<input type='hidden' name='dbg' value='" << dbg << "'/>"
        << "<button type='submit' class='chaos-toggle " << stateClass
        << "' title='" << label << "' aria-label='" << label
        << "'></button></form>";
}

// A labeled button in the node column that acts on all the node's DBGs. The
// text is the action a click performs; an abnormal state is shown by colour.
void RenderLabeledButton(
    const TTabletInfo& tabletInfo,
    ui32 nodeId,
    TStringBuf action,
    TStringBuf text,
    TStringBuf modifierClass,
    IOutputStream& str)
{
    str << "<form method='post' action='?TabletID=" << tabletInfo.TabletId
        << "&page=chaos&action=" << action << "&node=" << nodeId
        << "&dbg=all' class='chaos-toggle-form'>"
        << "<input type='hidden' name='TabletID' value='" << tabletInfo.TabletId
        << "'/>"
        << "<input type='hidden' name='page' value='chaos'/>"
        << "<input type='hidden' name='action' value='" << action << "'/>"
        << "<input type='hidden' name='node' value='" << nodeId << "'/>"
        << "<input type='hidden' name='dbg' value='all'/>"
        << "<button type='submit' class='chaos-btn " << modifierClass << "'>"
        << text << "</button></form>";
}

void RenderNodeControls(
    const TMonPageData& data,
    ui32 nodeId,
    IOutputStream& str)
{
    const bool allDisabled = AllOf(
        data.Dbgs,
        [&](const TDbgSnapshot& dbg)
        {
            return NodeMode(data.Chaos, nodeId, static_cast<ui32>(dbg.Index)) ==
                   EChaosMode::Disabled;
        });
    const bool allRepliesLost = AllOf(
        data.Dbgs,
        [&](const TDbgSnapshot& dbg)
        {
            return NodeMode(data.Chaos, nodeId, static_cast<ui32>(dbg.Index)) ==
                   EChaosMode::WriteRepliesLost;
        });

    if (allDisabled) {
        RenderLabeledButton(
            data.TabletInfo,
            nodeId,
            "enable",
            "enable",
            "chaos-btn-off",
            str);
    } else {
        RenderLabeledButton(
            data.TabletInfo,
            nodeId,
            "disable",
            "disable",
            "",
            str);
    }

    if (allRepliesLost) {
        RenderLabeledButton(
            data.TabletInfo,
            nodeId,
            "enable",
            "deliver",
            "chaos-btn-lost",
            str);
    } else {
        RenderLabeledButton(
            data.TabletInfo,
            nodeId,
            "lose_write_replies",
            "lose replies",
            "",
            str);
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void RenderChaos(IOutputStream& str, const TMonPageData& data)
{
    HTML (str) {
        TAG (TH3) {
            str << "Chaos";
        }

        if (data.Dbgs.empty()) {
            DIV_CLASS ("alert alert-info") {
                str << "No Direct Block Groups.";
            }
            return;
        }

        TSet<ui32> nodeIds;
        for (const auto& dbg: data.Dbgs) {
            for (const auto& connection: dbg.Connections) {
                if (connection.DDiskId.NodeId != 0) {
                    nodeIds.insert(connection.DDiskId.NodeId);
                }
                // The lose-replies mode keys off the PBuffer node, which can
                // differ from the DDisk node of the same host.
                if (connection.PBufferId.NodeId != 0) {
                    nodeIds.insert(connection.PBufferId.NodeId);
                }
            }
        }
        for (const auto& [id, config]: data.Chaos.NodeConfigs) {
            Y_UNUSED(config);
            nodeIds.insert(id.NodeId);
        }

        TABLE_CLASS ("table table-condensed table-bordered") {
            TABLEHEAD () {
                TABLER () {
                    TABLEH () {
                        str << "Node";
                    }
                    for (const auto& dbg: data.Dbgs) {
                        TABLEH () {
                            str << "DBG #" << dbg.Index;
                        }
                    }
                }
            }
            TABLEBODY () {
                for (ui32 nodeId: nodeIds) {
                    TABLER () {
                        TABLED () {
                            str << "Node " << nodeId << " ";
                            RenderNodeControls(data, nodeId, str);
                        }
                        for (const auto& dbg: data.Dbgs) {
                            TABLED_CLASS ("chaos-cell") {
                                RenderToggle(
                                    data.TabletInfo,
                                    nodeId,
                                    ToString(dbg.Index),
                                    NodeMode(
                                        data.Chaos,
                                        nodeId,
                                        static_cast<ui32>(dbg.Index)),
                                    str);
                            }
                        }
                    }
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
