#!/usr/bin/env python3
"""Find Hive leaders stranded with an unconfirmed storage layout. Use --apply to recover them."""

import argparse
import json
import os
import sys
import time
from html.parser import HTMLParser
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


READY_TO_WORK = 200  # NHive::ETabletState
APP = "/tablets/app"


class DbRow(HTMLParser):
    """Read the exact-key result table produced by the tablet database viewer."""

    def __init__(self):
        super().__init__()
        self.in_table = False
        self.cell = None
        self.rows = []

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            self.in_table = "table-sortable" in dict(attrs).get("class", "").split()
        elif self.in_table:
            if tag == "tr":
                self.rows.append([])
            elif tag in ("td", "th"):
                self.cell = []

    def handle_data(self, data):
        if self.cell is not None:
            self.cell.append(data)

    def handle_endtag(self, tag):
        if tag in ("th", "td") and self.cell is not None:
            self.rows[-1].append("".join(self.cell).strip())
            self.cell = None
        elif tag == "table":
            self.in_table = False


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Hive:
    def __init__(self, args):
        self.endpoint = args.endpoint.rstrip("/")
        self.id = args.hive_id
        self.app = APP + "/secure" if args.secure_app else APP
        self.timeout = args.timeout
        self.http = build_opener(NoRedirect())
        self.headers = {}
        if os.environ.get("YDB_AUTHORIZATION"):
            self.headers["Authorization"] = os.environ["YDB_AUTHORIZATION"]

    def request(self, path, params, *, post=False, html=False):
        url = self.endpoint + path + "?" + urlencode(params)
        req = Request(url, method="POST" if post else "GET", headers=self.headers)
        try:
            with self.http.open(req, timeout=self.timeout) as response:
                if html:
                    return response.read().decode("utf-8", errors="replace")
                obj = json.load(response)
        except HTTPError as exc:
            raise RuntimeError(f"{path} returned HTTP {exc.code}: {exc.reason}") from exc
        if not isinstance(obj, dict):
            raise RuntimeError(f"Unexpected {path} response: {str(obj)[:250]}")
        if obj.get("error") == "Not found" and params.get("page") == "TabletInfo":
            return None
        if "error" in obj or obj.get("success") is False:
            raise RuntimeError(f"Unexpected {path} response: {str(obj)[:250]}")
        return obj

    def leaders(self):
        listing = self.request("/viewer/hiveinfo", {"hive_id": self.id, "followers": 0,
                                                    "enums": 1, "timeout": self.timeout * 1000})
        if "ForwardRequest" in listing:
            raise RuntimeError("Hive forwarded the request. Check the owning Hive ID.")
        rows = listing.get("Tablets", [] if not listing else None)
        if not isinstance(rows, list):
            raise ValueError("Invalid Hive tablet list")
        return sorted({int(row["TabletID"]) for row in rows
                       if row["VolatileState"] == "TABLET_VOLATILE_STATE_STOPPED"
                       and int(row["State"]) == READY_TO_WORK and not int(row.get("FollowerID", 0))})

    def info(self, tid):
        info = self.request(self.app, {"TabletID": self.id, "page": "TabletInfo", "tablet": tid})
        if info is None:
            return None
        if int(info["Id"]) != tid or info["TabletRole"] != "Leader":
            raise ValueError(f"{tid}: unexpected TabletInfo identity")
        return info

    def db_row(self, tid):
        page = self.request("/tablets/db", {"TabletID": self.id, "TableID": 1, "Key": tid,
                                            "Lookup": "Exact", "MaxRows": 1}, html=True)
        parser = DbRow()
        parser.feed(page)
        parser.close()
        if len(parser.rows) != 2 or len(parser.rows[0]) != len(parser.rows[1]):
            raise ValueError(f"{tid}: expected one exact row in Hive's Tablet table")
        names = [cell.split()[-1] for cell in parser.rows[0]]
        row = dict(zip(names, parser.rows[1]))
        if int(row["ID"]) != tid:
            raise ValueError(f"{tid}: Hive database row belongs to another tablet")
        return row

    def candidate(self, tid):
        info = self.info(tid)
        if (info is None or info["State"] != "ReadyToWork" or info["VolatileState"] != "Stopped"
                or int(info["NodeId"]) or info["BootMode"] != "TABLET_BOOT_MODE_DEFAULT"
                or info["LockedToActor"] != "[0:0:0]" or info["IsBackup"]):
            return None
        row = self.db_row(tid)
        if (int(row["State"]) != READY_TO_WORK
                or any(row[field] not in ("0", "false", "<null>")
                       for field in ("StoppedByTenant", "SeizedByChild", "NeedToReleaseFromParent"))):
            return None
        confirmed = row["ConfirmedStorageVersion"]
        if confirmed == "<null>":
            return None
        confirmed = int(confirmed)
        version = int(row["TabletStorageVersion"])
        if 0 < confirmed < version and version == int(info["TabletStorageInfo"]["Version"]):
            return confirmed, version, info["VolatileStateChangeTime"]
        return None

    def recover(self, tid):
        # wait=1 is the Hive UI's completed-operation response, not just queue admission.
        reply = self.request(self.app, {"TabletID": self.id, "page": "ReassignTablet",
                                        "tablet": tid, "wait": 1, "async": 0}, post=True)
        if reply.get("total") != 1 or reply.get("cancelled"):
            raise RuntimeError(f"{tid}: unexpected reassign result {reply}")
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            info = self.info(tid)
            if info is None:
                raise RuntimeError(f"{tid}: no longer managed by this Hive")
            if info["VolatileState"] == "Running" and int(info["NodeId"]) != 0:
                row = self.db_row(tid)
                version = int(info["TabletStorageInfo"]["Version"])
                if row["ConfirmedStorageVersion"] == row["TabletStorageVersion"] == str(version):
                    return
            time.sleep(2)
        raise TimeoutError(f"{tid}: leader did not reach Running with confirmed storage")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("endpoint", help="cluster HTTP(S) monitoring URL, e.g. https://node:8765")
    parser.add_argument("hive_id", type=int)
    parser.add_argument("--apply", action="store_true", help="reassign all channels of each matching leader")
    parser.add_argument("--secure-app", action="store_true", help="use /tablets/app/secure for the Hive UI")
    parser.add_argument("--timeout", type=int, default=300, help="HTTP and recovery wait timeout in seconds")
    args = parser.parse_args()
    url = urlsplit(args.endpoint)
    if url.scheme not in ("https", "http") or not url.netloc or url.query or url.fragment or url.username:
        parser.error("supply an HTTP(S) monitoring URL without credentials, query, or fragment")
    if args.timeout <= 0 or not 0 < args.hive_id < 2**64:
        parser.error("expected a positive timeout and a nonzero uint64 Hive ID")

    hive = Hive(args)
    matches = {}
    for tid in hive.leaders():
        signature = hive.candidate(tid)
        if signature:
            matches[tid] = signature
            print(f"{tid}  confirmed={signature[0]}  current={signature[1]}  stopped_since={signature[2]}", flush=True)
    print(f"{len(matches)} matching leader(s)", flush=True)
    if args.apply:
        for tid, signature in matches.items():
            if hive.candidate(tid) != signature:
                print(f"{tid}: state changed since discovery, skipping", flush=True)
                continue
            print(f"{tid}: submitting reassignment", flush=True)
            try:
                hive.recover(tid)
            except Exception as exc:
                raise RuntimeError(f"{tid}: recovery unverified. Inspect this tablet before retrying. {exc}") from exc
            print(f"{tid}: running with confirmed storage", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
        sys.exit(f"Stopped: {error}")
