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


def bridge_ready(inventory, pile_names, default_viewer, *, get=requests.get):
    """Require a current, complete cluster view from a storage endpoint in each pile."""
    endpoints = {}
    for node in inventory.nodes.values():
        if node.bridge_pile_id in pile_names:
            url = node.viewer_url or default_viewer(node.host)
            endpoints.setdefault(node.bridge_pile_id, url)
    if len(endpoints) < 2 or endpoints.keys() != pile_names.keys() or len(set(endpoints.values())) != len(endpoints):
        return False

    names = set(pile_names.values())
    primary = None
    try:
        for url in endpoints.values():
            response = get(url + "/viewer/cluster", params={"enums": "true", "timeout": 2000}, timeout=3)
            response.raise_for_status()
            view = response.json()
            info = view["BridgeInfo"]
            piles = info["Piles"]
            if not view["NodesTotal"] or view["NodesAlive"] != view["NodesTotal"]:
                return False
            if len(piles) != len(names) or {p["Name"] for p in piles} != names:
                return False
            primaries = [p["Name"] for p in piles if p["State"] == "PRIMARY"]
            if len(primaries) != 1 or (primary is not None and primary != primaries[0]):
                return False
            primary = primaries[0]
            if any(p["State"] not in ("PRIMARY", "SYNCHRONIZED") for p in piles):
                return False
            if info.get("BridgeDatabasesComplete") is not True:
                return False
            counts = info.get("DatabaseCountsBySyncStatus", {})
            if int(info["BridgeDatabases"]) != sum(int(counts.get(k, 0)) for k in ("SYNCED", "NOT_REQUIRED")):
                return False
    except (requests.RequestException, ValueError, TypeError, KeyError, AttributeError):
        logger.warning("Cannot confirm bridge recovery", exc_info=True)
        return False
    return True
