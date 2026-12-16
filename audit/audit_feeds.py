#!/usr/bin/env python3
"""Nightly feed-quality audit over the LIVE published feeds.

Runs the feed_specs checks (the same toolkit the checker GUI uses — imported
from this repo, so the two can never drift) against every non-paused feed's
published output XML and reports what FAVI would see.

Design contract (deliberate — do not "harden" this into a gate):
  * ADVISORY ONLY. Nothing is ever blocked, paused, or mutated. The checker
    is intentionally allowed to be stricter than FAVI itself.
  * Per-item issues are WARN-ONLY counts (missing GTIN, price format, ...).
    They appear in the report but can never fail the run.
  * The run fails (=> GitHub notifies) ONLY on NEW feed-level blockers vs the
    previous run's state, the changes to act on: a published feed that can no
    longer be downloaded, stops parsing, is not a feed or empties out, breaks
    every price, changes currency, or moves its median price 3x up or down
    while its item count holds steady (within 20% of the night before). A
    finding that exists run after run is background; a CHANGE is the signal —
    this holds even if the underlying check is stricter than FAVI.
  * NOTICES never fail the run: the item count halving, and a 3x median move
    on a night the item count moved by more than 20% (the shift came from the
    change in items). They get a section of their own in the job summary and
    the report, and the state keeps those of the last 7 nights (top-level
    "notices": feedId, kind, from, to, date) for the weekly digest.
  * First run (no previous state) never fails: it just establishes baseline.

Usage:
  python audit/audit_feeds.py --state state.json --report report.md \
      [--prev prev-state.json] [--limit N]

Needs: AWS credentials with dynamodb:Scan on feed_configs (feed list only —
feed CONTENT is fetched over the public CDN URLs, no cloud creds involved).

Privacy contract (this repo is PUBLIC):
  * Everything GitHub exposes — the job log, the step summary and the
    `--public-state` artifact — identifies feeds by feedId prefix only and
    never prints a shop name, feed URL or error text that could carry one.
  * Shop names live only in `--state` and `--report`, which the workflow
    ships to the private S3 prefix that the weekly digest reads.
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import sys
import tempfile
from array import array
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import median

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # repo root

import requests
from defusedxml import ElementTree as DET

from feed_specs import (
    SPEC,
    analyze_price_text,
    expected_root_locals,
    gather_primary_image,
    is_valid_gtin,
    read_availability,
    read_id,
    read_link,
    read_price_text,
    read_recommended_value,
    strip_ns,
)

TABLE = os.environ.get("TABLE_NAME", "feed_configs")
REGION = os.environ.get("AWS_REGION", "eu-north-1")

# The pipeline publishes google-format XML for FAVI but ALSO other marketplace
# formats (Heureka, Ceneo, ...) for some partners — detect per feed from the
# root element, using SPEC itself so new formats need no audit changes.
# Ambiguous roots (e.g. "rss", "products") resolve google-first, then SPEC
# declaration order.
ROOT_TO_SPEC: dict[str, str] = {}
for _spec in sorted(SPEC, key=lambda s: not s.lower().startswith("google")):
    for _root in expected_root_locals(_spec):
        ROOT_TO_SPEC.setdefault(_root.lower(), _spec)


def _item_locals(spec_name: str) -> set[str]:
    cfg = SPEC[spec_name]
    paths = cfg.get("item_paths") or cfg.get("items") or cfg.get("item") or []
    if isinstance(paths, str):
        paths = [paths]
    locals_ = {strip_ns(p.rsplit("/", 1)[-1]).lower() for p in paths}
    return locals_ or {"item", "entry"}
MAX_BYTES = int(os.environ.get("AUDIT_MAX_FEED_MB", "900")) * 1024 * 1024
FETCH_TIMEOUT = (15, 180)
# Item-count crash detection: only meaningful for feeds with a real baseline.
DROP_MIN_BASELINE = 20
DROP_RATIO = 0.5
# Whole-feed price shift (wrong currency, a zero added or lost on every item,
# shipping cost published as the price): the median of the validly priced
# items moving this many times up or down between two runs.
PRICE_SHIFT_MIN_ITEMS = 20
PRICE_SHIFT_RATIO = 3
# A price shift is a blocker only while the item count holds steady: on a
# night the count moved by more than this percentage of the night before, the
# shift came from the change in items and is a notice.
STEADY_COUNT_PCT = 20
# The state keeps the notices of this many nights, tonight's included.
NOTICE_NIGHTS = 7

_CURRENCY_RE = re.compile(r"(?<![A-Za-z])([A-Z]{3})(?![A-Za-z])")
NO_PRICES = {"pricedCount": 0, "priceMedian": None, "currency": None}

WARN_KEYS = (
    "missing_id", "missing_link", "missing_price", "missing_image",
    "missing_availability", "invalid_price_format", "overprecision_price",
    "invalid_gtin", "missing_gtin",
)


def list_feeds() -> list[dict]:
    import boto3
    ddb = boto3.client("dynamodb", region_name=REGION)
    feeds, kwargs = [], {
        "TableName": TABLE,
        "ProjectionExpression": "feedId, outputUrl, isPaused, shopName",
    }
    while True:
        page = ddb.scan(**kwargs)
        for row in page.get("Items", []):
            feeds.append({
                "feedId": row.get("feedId", {}).get("S", ""),
                "outputUrl": row.get("outputUrl", {}).get("S", ""),
                "isPaused": row.get("isPaused", {}).get("BOOL", False),
                "shopName": row.get("shopName", {}).get("S", ""),
            })
        if "LastEvaluatedKey" not in page:
            return feeds
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def fetch_to_tmp(url: str) -> str:
    """Stream the published feed to a temp file (runner disk, not RAM)."""
    fd, path = tempfile.mkstemp(suffix=".xml")
    written = 0
    try:
        with os.fdopen(fd, "wb") as out, requests.get(
            url, stream=True, timeout=FETCH_TIMEOUT,
            headers={"User-Agent": "favi-feed-quality-audit/1.0"},
        ) as resp:
            resp.raise_for_status()
            for chunk in resp.iter_content(chunk_size=1 << 20):
                written += len(chunk)
                if written > MAX_BYTES:
                    raise RuntimeError(f"exceeded {MAX_BYTES // (1024*1024)} MB cap")
                out.write(chunk)
        return path
    except BaseException:
        os.unlink(path)
        raise


def open_maybe_gzip(path: str):
    with open(path, "rb") as probe:
        magic = probe.read(2)
    return gzip.open(path, "rb") if magic == b"\x1f\x8b" else open(path, "rb")


def audit_feed(path: str) -> dict:
    """Stream-parse one published feed; return counts + feed-level blockers."""
    blockers: list[str] = []
    warns: Counter = Counter()
    items = 0
    priced = 0
    invalid_fmt = 0
    amounts = array("d")  # in memory only: the state keeps the median, never per-item prices
    currencies: Counter = Counter()
    root = None
    spec = None
    item_locals: set[str] = set()

    with open_maybe_gzip(path) as fh:
        stream = DET.iterparse(fh, events=("start", "end"))
        for event, elem in stream:
            if event == "start":
                if root is None:
                    root = elem
                    root_local = strip_ns(elem.tag).lower()
                    spec = ROOT_TO_SPEC.get(root_local)
                    if spec is None:
                        blockers.append(f"unexpected-root:{root_local}")
                        break
                    item_locals = _item_locals(spec)
                continue
            if strip_ns(elem.tag).lower() not in item_locals:
                continue

            items += 1
            if not read_id(elem, spec):
                warns["missing_id"] += 1
            if not read_link(elem, spec):
                warns["missing_link"] += 1
            if not gather_primary_image(elem, spec, do_percent_encode=False):
                warns["missing_image"] += 1
            if not read_availability(elem, spec):
                warns["missing_availability"] += 1

            raw_price = (read_price_text(elem, spec) or "").strip()
            if not raw_price:
                warns["missing_price"] += 1
            else:
                priced += 1
                amt, valid_fmt, overprec, _reason = analyze_price_text(raw_price)
                if (not valid_fmt) or amt is None or amt <= 0:
                    warns["invalid_price_format"] += 1
                    invalid_fmt += 1
                else:
                    if overprec:
                        warns["overprecision_price"] += 1
                    amounts.append(amt)
                    code = _CURRENCY_RE.search(raw_price)
                    if code:
                        currencies[code.group(1)] += 1

            gtin = read_recommended_value(elem, "gtin")
            if not gtin:
                warns["missing_gtin"] += 1
            elif not is_valid_gtin(gtin):
                warns["invalid_gtin"] += 1

            # Clearing the finished item subtree frees ~all of its memory. The
            # emptied elements still accumulate under <channel> (bounded:
            # ~0.5 KB each), which is the safe trade — clearing root/channel
            # mid-iterparse detaches the branch being parsed and silently
            # ACCUMULATES full items instead.
            elem.clear()

    if items == 0:
        blockers.append("zero-items")
    if priced > 0 and invalid_fmt == priced:
        blockers.append("all-prices-invalid")
    return {"itemCount": items, "warnings": dict(warns), "blockers": blockers,
            "spec": spec or "UNKNOWN",
            "pricedCount": len(amounts),
            "priceMedian": round(median(amounts), 2) if amounts else None,
            "currency": currencies.most_common(1)[0][0] if currencies else None}


def price_changes(prev: dict, cur: dict) -> list[str]:
    """Whole-feed price changes between two runs of one feed: a price shift
    and a currency change (night_changes decides which are blockers).

    Only when both runs have a median over at least PRICE_SHIFT_MIN_ITEMS
    validly priced items; a feed with no previous median is a silent baseline.
    Medians compare in whole cents so a move of exactly PRICE_SHIFT_RATIO
    counts regardless of float rounding.
    """
    prev_med, cur_med = prev.get("priceMedian"), cur.get("priceMedian")
    if (not prev_med or not cur_med
            or prev.get("pricedCount", 0) < PRICE_SHIFT_MIN_ITEMS
            or cur.get("pricedCount", 0) < PRICE_SHIFT_MIN_ITEMS):
        return []
    changes = []
    prev_cents, cur_cents = round(prev_med * 100), round(cur_med * 100)
    if (cur_cents >= prev_cents * PRICE_SHIFT_RATIO
            or prev_cents >= cur_cents * PRICE_SHIFT_RATIO):
        changes.append(f"price-shift:{prev_med:.2f}->{cur_med:.2f}")
    prev_cur, cur_cur = prev.get("currency"), cur.get("currency")
    if prev_cur and cur_cur and prev_cur != cur_cur:
        changes.append(f"currency-change:{prev_cur}->{cur_cur}")
    return changes


def count_moved(prev_count: int, cur_count: int) -> bool:
    """The item count moved by more than STEADY_COUNT_PCT % of the night before
    (whole numbers, so exactly that percentage still counts as steady)."""
    return abs(cur_count - prev_count) * 100 > prev_count * STEADY_COUNT_PCT


def night_changes(prev: dict, cur: dict) -> tuple[list[str], list[dict]]:
    """What changed for one feed since the night before: (blockers, notices).

    An item-count drop is a notice; a drop to zero items is left to the
    blocker that comes with it (an empty, unparseable or non-feed file). A
    price shift is a blocker while the item count holds steady and a notice on
    a night the count moved by more than STEADY_COUNT_PCT %: then it came from
    the change in items. A currency change is always a blocker. Blockers are
    "kind:detail" strings like audit_feed's; notices are {kind, from, to}.
    """
    blockers: list[str] = []
    notices: list[dict] = []
    prev_count, cur_count = prev.get("itemCount", 0), cur["itemCount"]
    if prev_count >= DROP_MIN_BASELINE and 0 < cur_count < prev_count * DROP_RATIO:
        notices.append({"kind": "item-count-drop", "from": prev_count, "to": cur_count})
    for change in price_changes(prev, cur):
        if change.startswith("price-shift:") and count_moved(prev_count, cur_count):
            notices.append({"kind": "price-shift",
                            "from": prev["priceMedian"], "to": cur["priceMedian"]})
        else:
            blockers.append(change)
    return blockers, notices


def notice_text(notice: dict, prev_count: int, cur_count: int) -> str:
    """One notice as the log, the job summary and the report show it."""
    if notice["kind"] == "price-shift":
        return (f"price-shift:{notice['from']:.2f}->{notice['to']:.2f}"
                f" (item count {prev_count}->{cur_count})")
    return f"{notice['kind']}:{notice['from']}->{notice['to']}"


def recent_notices(previous, tonight: list[dict], today: date) -> list[dict]:
    """The notices of the last NOTICE_NIGHTS nights, tonight's included: the
    previous state's that are recent enough (an entry without a valid date is
    dropped), then tonight's."""
    first = today - timedelta(days=NOTICE_NIGHTS - 1)
    kept = []
    for notice in previous if isinstance(previous, list) else []:
        try:
            night = date.fromisoformat(notice["date"])
        except (KeyError, TypeError, ValueError):
            continue
        if first <= night <= today:
            kept.append(notice)
    return kept + tonight


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--report", required=True)
    ap.add_argument("--public-state",
                    help="redacted copy of --state (no shop names) safe to publish as a workflow artifact")
    ap.add_argument("--prev")
    ap.add_argument("--limit", type=int, default=0, help="audit only first N feeds (smoke)")
    ap.add_argument("--feed-id", help="audit a single feed (onboarding verification); includes paused")
    args = ap.parse_args()

    today = datetime.now(timezone.utc).date()
    prev, prev_notices = {}, []
    if args.prev and os.path.exists(args.prev):
        with open(args.prev) as fh:
            prev_state = json.load(fh)
        prev = prev_state.get("feeds", {})
        prev_notices = prev_state.get("notices", [])
        print(f"previous state: {len(prev)} feed(s)")
    else:
        print("no previous state — baseline run, delta alerting disabled")

    feeds = [f for f in list_feeds() if f["feedId"] and f["outputUrl"]]
    if args.feed_id:
        # Onboarding verification: one feed, paused or not, no delta alerting.
        active = [f for f in feeds if f["feedId"] == args.feed_id]
        skipped_paused = 0
        if not active:
            print(f"feed {args.feed_id} not found (or has no outputUrl yet)")
            return 1
        prev, prev_notices = {}, []
    else:
        active = [f for f in feeds if not f["isPaused"]]
        skipped_paused = len(feeds) - len(active)
        if args.limit:
            active = active[: args.limit]
    print(f"auditing {len(active)} feed(s) ({skipped_paused} paused skipped)")

    state_feeds: dict[str, dict] = {}
    tonight: list[dict] = []  # the state's notice entries for this run
    notice_rows: list[tuple[str, str, str]] = []  # (shop, feedId, text)
    for i, feed in enumerate(active, 1):
        fid, shop = feed["feedId"], feed["shopName"] or feed["feedId"][:8]
        label = fid[:8]  # log lines are public: feedId prefix, never the shop
        try:
            path = fetch_to_tmp(feed["outputUrl"])
        except Exception as exc:  # noqa: BLE001
            state_feeds[fid] = {"shop": shop, "itemCount": 0, "warnings": {},
                                "blockers": [f"fetch-error:{type(exc).__name__}"],
                                **NO_PRICES}
            # Exception text from requests embeds the URL (= the shop's host).
            print(f"[{i}/{len(active)}] {label}: FETCH ERROR {type(exc).__name__}")
            continue
        try:
            result = audit_feed(path)
        except Exception as exc:  # noqa: BLE001
            result = {"itemCount": 0, "warnings": {},
                      "blockers": [f"xml-parse-error:{type(exc).__name__}"],
                      **NO_PRICES}
        finally:
            os.unlink(path)

        prev_row = prev.get(fid, {})
        blockers, notices = night_changes(prev_row, result)
        result["blockers"].extend(blockers)
        texts = [notice_text(n, prev_row.get("itemCount", 0), result["itemCount"])
                 for n in notices]
        for notice, text in zip(notices, texts):
            tonight.append({"feedId": fid, **notice, "date": today.isoformat()})
            notice_rows.append((shop, fid, text))
        result["shop"] = shop
        state_feeds[fid] = result
        flag = " !! " + ",".join(result["blockers"]) if result["blockers"] else ""
        note = " (notice: " + ", ".join(texts) + ")" if texts else ""
        print(f"[{i}/{len(active)}] {label}: {result['itemCount']} items{flag}{note}")

    # Delta: a blocker KIND is new for a feed if that kind wasn't present in
    # the previous state (kind = text before ':' so changing detail doesn't
    # re-alert). Notices never fail the run.
    def kinds(blockers):
        return {b.split(":", 1)[0] for b in blockers}

    new_blockers: list[tuple[str, str, str]] = []  # (shop, feedId, blocker)
    if prev:
        for fid, cur in state_feeds.items():
            fresh = kinds(cur["blockers"]) - kinds(prev.get(fid, {}).get("blockers", []))
            for b in cur["blockers"]:
                if b.split(":", 1)[0] in fresh:
                    new_blockers.append((cur["shop"], fid, b))

    ongoing = [(v["shop"], b) for v in state_feeds.values() for b in v["blockers"]]
    totals: Counter = Counter()
    for v in state_feeds.values():
        totals.update(v["warnings"])

    # The notices carry no shop name, so the public state keeps them too: it
    # is the next run's baseline, which carries the 7 nights forward.
    history = recent_notices(prev_notices, tonight, today)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with open(args.state, "w") as fh:
        json.dump({"generatedAt": now, "feeds": state_feeds, "notices": history}, fh, indent=1)
    if args.public_state:
        redacted = {fid: {k: v for k, v in row.items() if k != "shop"}
                    for fid, row in state_feeds.items()}
        with open(args.public_state, "w") as fh:
            json.dump({"generatedAt": now, "feeds": redacted, "notices": history}, fh, indent=1)

    worst = sorted(state_feeds.values(),
                   key=lambda v: sum(v["warnings"].values()), reverse=True)[:15]
    lines = [
        "# Feed quality audit", "",
        f"{now} · {len(state_feeds)} feeds audited · {skipped_paused} paused skipped",
        "",
        f"## New blockers since last run: {len(new_blockers) or 'none'}",
        *[f"- :rotating_light: {shop} ({fid[:8]}): {b}" for shop, fid, b in new_blockers], "",
        f"## Notices tonight (the run stays green): {len(notice_rows) or 'none'}",
        *[f"- {shop} ({fid[:8]}): {text}" for shop, fid, text in notice_rows], "",
        f"## All current blockers: {len(ongoing) or 'none'}",
        *[f"- {shop}: {b}" for shop, b in ongoing], "",
        "## Fleet warning totals (advisory — warn-only by design)",
        *[f"- {k}: {totals[k]}" for k in WARN_KEYS if totals.get(k)], "",
        "## Feeds with most warnings",
        "| Shop | Items | Warnings |", "|---|---|---|",
        *[
            f"| {v['shop']} | {v['itemCount']} | "
            + ", ".join(f"{k}={n}" for k, n in sorted(v["warnings"].items()) if n)
            + " |"
            for v in worst if sum(v["warnings"].values())
        ],
    ]
    report = "\n".join(lines) + "\n"
    with open(args.report, "w") as fh:
        fh.write(report)
    # The step summary is public on GitHub: fleet-level numbers only, feeds by
    # id prefix, no shop names. Per-shop detail is in the private S3 report.
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        public_lines = [
            "# Feed quality audit", "",
            f"{now} · {len(state_feeds)} feeds audited · {skipped_paused} paused skipped",
            "",
            f"## New blockers since last run: {len(new_blockers) or 'none'}",
            *[f"- :rotating_light: feed {fid[:8]}: {b}" for _, fid, b in new_blockers], "",
            f"## Notices tonight (the run stays green): {len(notice_rows) or 'none'}",
            *[f"- feed {fid[:8]}: {text}" for _, fid, text in notice_rows], "",
            f"## All current blockers: {len(ongoing) or 'none'}", "",
            "## Fleet warning totals (advisory — warn-only by design)",
            *[f"- {k}: {totals[k]}" for k in WARN_KEYS if totals.get(k)], "",
            "_Per-shop detail is in the private report published to S3; "
            "this public repo's logs and summaries never name partners._",
        ]
        with open(summary, "a") as fh:
            fh.write("\n".join(public_lines) + "\n")

    print(f"\nreport -> {args.report}; state -> {args.state}")
    if notice_rows:
        print(f"notices: {len(notice_rows)} — they keep the run green")
    if new_blockers:
        print(f"NEW blockers: {len(new_blockers)} — failing run to notify")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
