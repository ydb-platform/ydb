"""Fresh runtime node membership for recovery; independent of cluster deployment."""

import logging

import requests

logger = logging.getLogger(__name__)


class RuntimeNodePiles:
    def __init__(self, endpoints, pile_names, *, get=requests.get):
        self._endpoints = tuple(endpoints)
        self._pile_ids = {name: pile for pile, name in pile_names.items()}
        self._get = get

    def __call__(self):
        # Do not cache dynamic IDs across restarts or guess membership from a host:
        # multiple piles can share localhost. Missing membership suppresses recovery.
        for endpoint in self._endpoints:
            try:
                response = self._get(
                    endpoint + "/viewer/json/nodes",
                    params={"fields_required": "SystemState", "timeout": 2000}, timeout=3,
                )
                response.raise_for_status()
                result = {}
                for node in response.json().get("Nodes", []):
                    name = node.get("SystemState", {}).get("Location", {}).get("BridgePileName")
                    if name in self._pile_ids:
                        node_id = int(node["NodeId"])
                        pile = self._pile_ids[name]
                        if node_id in result and result[node_id] != pile:
                            raise ValueError("Conflicting runtime pile membership")
                        result[node_id] = pile
                if result:
                    return result
            except (requests.RequestException, ValueError, TypeError, KeyError, AttributeError):
                logger.warning("Cannot read runtime node piles from %s", endpoint, exc_info=True)
        return {}


def _sync_evidence(view):
    """Return comparable synchronization evidence, or None for an unsafe view."""
    info = view["BridgeInfo"]
    if view.get("Version") == 8 and not any(
        key in info for key in ("BridgeDatabasesComplete", "BridgeDatabases", "DatabaseCountsBySyncStatus")
    ):
        # YDB 26.3 /viewer/cluster v8 has no database counters. Require positive
        # storage evidence for every pile in addition to the agreed pile states.
        groups = {}
        for pile in info["Piles"]:
            statuses = pile["GroupStatuses"]
            if set(statuses) != {"FULL"} or type(statuses["FULL"]) is not int or statuses["FULL"] <= 0:
                return None
            groups[pile["Name"]] = statuses["FULL"]
        return ("groups", groups)

    if info.get("BridgeDatabasesComplete") is not True:
        return None
    counts = info["DatabaseCountsBySyncStatus"]
    total = int(info["BridgeDatabases"])
    synced, exempt = (int(counts.get(k, 0)) for k in ("SYNCED", "NOT_REQUIRED"))
    if min(synced, exempt) < 0 or total != synced + exempt:
        return None
    if any(int(v) != 0 for k, v in counts.items() if k not in ("SYNCED", "NOT_REQUIRED")):
        return None
    return ("databases", total)


def _cluster_view(urls, get):
    # Retry a missing response once on another storage node of the same pile.
    # Never shop around for a different answer to an explicit unhealthy state.
    for url in urls[:2]:
        try:
            response = get(url + "/viewer/cluster", params={
                "enums": "true", "timeout": 4000, "use_health_check": "false",
            }, timeout=5)
            response.raise_for_status()
            view = response.json()
            if "NodesTotal" in view and "NodesAlive" in view and "BridgeInfo" in view:
                return view
            logger.warning("Incomplete bridge view from %s: %s", url, view.get("Problems"))
        except (requests.RequestException, ValueError, TypeError, AttributeError) as error:
            logger.warning("Cannot read bridge view from %s: %s", url, error)
    return None


def bridge_ready(inventory, pile_names, default_viewer, *, get=requests.get):
    """Require a current, complete cluster view from a storage endpoint in each pile."""
    endpoints = {pile: [] for pile in pile_names}
    owners = {}
    for node in inventory.nodes.values():
        pile = node.bridge_pile_id
        if pile in endpoints:
            url = node.viewer_url or default_viewer(node.host)
            if owners.setdefault(url, pile) != pile:
                return False
            if url not in endpoints[pile]:
                endpoints[pile].append(url)
    names = set(pile_names.values())
    if len(names) < 2 or len(names) != len(endpoints) or not all(endpoints.values()):
        return False

    expected = None
    try:
        for urls in endpoints.values():
            view = _cluster_view(urls, get)
            if view is None:
                return False
            total = view["NodesTotal"]
            if type(total) is not int or total <= 0 or view["NodesAlive"] != total:
                return False
            piles = view["BridgeInfo"]["Piles"]
            if len(piles) != len(names) or {p["Name"] for p in piles} != names:
                return False
            primaries = [p["Name"] for p in piles if p["State"] == "PRIMARY"]
            if len(primaries) != 1 or any(p["State"] not in ("PRIMARY", "SYNCHRONIZED") for p in piles):
                return False
            evidence = _sync_evidence(view)
            if evidence is None:
                return False
            snapshot = (total, primaries[0], evidence)
            if expected is not None and snapshot != expected:
                return False
            expected = snapshot
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        logger.warning("Invalid bridge view from %s: %s", urls, error)
        return False
    return True
