"""Opt-in placement checks for the four partitions of a single TopicKafka run."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import logging
from threading import Event
import time

import allure
import requests

from ydb.tests.olap.lib.ydb_cluster import YdbCluster


def topic_tablets(description):
    group = description.get("PersQueueGroup", {})
    partitions = group.get("Partitions", [])
    ids = {int(p["PartitionId"]): int(p["TabletId"]) for p in partitions}
    if (len(partitions) != 4 or set(ids) != set(range(4)) or len(set(ids.values())) != 4
            or min(ids.values()) <= 0 or int(group.get("BalancerTabletID", 0)) in ids.values()):
        raise ValueError(f"Expected four distinct TopicKafka partition tablets, got {ids}")
    return tuple(ids[i] for i in range(4))


def leaders(info, tablets):
    return {
        int(t["TabletID"]): (int(t["NodeID"]), int(t["Generation"]))
        for t in info.get("Tablets", [])
        if int(t["TabletID"]) in tablets and not int(t.get("FollowerID", 0))
        and int(t.get("TabletType", 0)) == 20 and int(t.get("VolatileState", 0)) == 4
        and int(t.get("NodeID", 0))
    }


class PartitionMoves:
    def __init__(self, database, prefix):
        self.database = database
        self.path = f"{database}/{prefix}/topic"
        self.url = YdbCluster._get_service_url(probe=True)
        self.stop = Event()
        self.events = []

    def get(self, method, **params):
        response = YdbCluster.monitoring_get(
            self.url + "/viewer/json/" + method, params=params, timeout=15,
        )
        response.raise_for_status()
        return response.json()

    def describe(self, path):
        return self.get("describe", database=self.database, path=path, subs=0, partition_stats="true").get("PathDescription", {})

    def wait_for(self, read, timeout):
        until = time.monotonic() + timeout
        while not self.stop.is_set():
            try:
                result = read()
                if result:
                    return result
            except (requests.RequestException, ValueError, KeyError) as error:
                logging.info("Waiting for %s on %s: %s", read, self.path, error)
            if time.monotonic() >= until or self.stop.wait(2):
                break
        raise RuntimeError(f"Cannot confirm {self.path} placement within {timeout}s")

    def move(self, hive, tablets, index):
        tablet = tablets[index % len(tablets)]

        def placement():
            active = leaders(self.get("hiveinfo", hive_id=hive, tablet_type=20), tablets)
            if len(active) == len(tablets) and len({n for n, _ in active.values()}) > 1:
                return active

        active = self.wait_for(placement, 60)
        node, generation = active[tablet]
        # Select a known compute node already serving another partition of this topic.
        targets = sorted({n for n, _ in active.values()} - {node})
        target = targets[index % len(targets)]
        if topic_tablets(self.describe(self.path)) != tablets or self.stop.is_set():
            raise RuntimeError(f"Topic changed or workload stopped: {self.path}")

        event = dict(time=time.time(), path=self.path, tablet=tablet, source=node,
                     generation=generation, target=target, hive=hive)
        self.events.append(event)
        logging.info("TopicKafka move requested: %s", event)
        headers = YdbCluster.monitoring_headers() if self.url.startswith("https://") else {}
        response = requests.post(
            self.url + "/tablets/app", timeout=15, headers=headers, allow_redirects=False,
            auth=lambda request: request,
            params={"TabletID": hive, "page": "MoveTablet", "tablet": tablet, "node": target, "wait": 0},
        )
        response.raise_for_status()
        if response.json() != {}:
            raise RuntimeError(f"Unexpected Hive response for {tablet}")

        def moved():
            current = leaders(self.get("hiveinfo", hive_id=hive, tablet_id=tablet), tablets).get(tablet)
            if current and current[0] == target and current[1] > generation:
                return current[1]

        event["new_generation"] = self.wait_for(moved, 90)
        event["confirmed"] = time.time()
        logging.info("TopicKafka move confirmed: %s", event)

    def run(self, duration):
        tablets = self.wait_for(lambda: topic_tablets(self.describe(self.path)), 1800)
        start = time.monotonic()
        domain = self.describe(self.database)["DomainDescription"]
        hive = int(domain.get("ProcessingParams", {}).get("Hive") or domain.get("SharedHive") or 0)
        if not hive:
            raise RuntimeError(f"No Hive for {self.database}")
        for index, offset in enumerate(range(300, duration - 90, 600)):
            if self.stop.wait(max(0, start + offset - time.monotonic())):
                raise RuntimeError("Workload ended before all scheduled moves")
            self.move(hive, tablets, index)


@contextmanager
def scheduled_moves(database, prefix, duration):
    moves = PartitionMoves(database, prefix)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(moves.run, duration)
            try:
                yield
            finally:
                moves.stop.set()
        future.result()
    finally:
        allure.attach(json.dumps(moves.events, indent=2), "TopicKafka partition moves", allure.attachment_type.JSON)
