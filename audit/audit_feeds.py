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
  * DAMAGED TEXT is a notice too, from 1% of a feed's items or 50 of them:
    replacement characters (U+FFFD) in titles or descriptions, and entities
    left in titles or category paths once the XML is decoded ("&gt;",
    "&quot;", "&#39;"). These describe the file as it is tonight, not a
    change, so a feed gets its notice every night the damage is that wide
    and needs no previous state for it; the state keeps tonight's only
    (with items, fields and examples next to from and to).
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
    ships to the private S3 prefix that the weekly digest reads. So do the
    examples of a damaged-text notice: they are titles, descriptions and
    category paths from the feed.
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
from functools import lru_cache
from pathlib import Path
from statistics import median

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # repo root

import requests
from defusedxml import ElementTree as DET

from feed_specs import (
    RECOMMENDED_FIELDS,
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
# Damaged text is a notice from this share of a feed's items or from this
# many of them, whichever comes first. Two kinds:
#   * replacement characters (U+FFFD) in a title or description: a source in
#     another encoding was read as UTF-8, and every character that did not
#     decode became U+FFFD. One feed published them in 27% of its items
#     (4,309 titles) for months before it was found by hand: its source was
#     a Windows-1252 file;
#   * entities left in a title or category path once the XML is decoded: the
#     text was escaped twice, and these two fields are shown as plain text.
#     Seven feeds had "&gt;" between the levels of their category paths.
#     Descriptions are not read for this one: FAVI renders them as HTML,
#     where an entity is expected.
DAMAGED_TEXT_MIN_PCT = 1
DAMAGED_TEXT_MIN_ITEMS = 50
# A notice quotes at most this many characters of a damaged value.
EXAMPLE_CHARS = 100

_CURRENCY_RE = re.compile(r"(?<![A-Za-z])([A-Z]{3})(?![A-Za-z])")
NO_PRICES = {"pricedCount": 0, "priceMedian": None, "currency": None}
# What a character escaped twice leaves behind: one of the five XML entities,
# &nbsp; or a numeric reference.
_ENTITY_RE = re.compile(r"&(?:amp|lt|gt|quot|apos|nbsp|#[0-9]{1,7}|#[xX][0-9a-fA-F]{1,6});")
# The damaged-text notices: kind -> (the fields read, what counts as damage).
TEXT_NOTICES = {
    "replacement-characters": (("title", "description"), re.compile("\ufffd").search),
    "double-escaped-entities": (("title", "category"), _ENTITY_RE.search),
}
# Those fields under every tag and attribute name feed_specs knows them by.
_TEXT_FIELDS = {alias: field["key"] for field in RECOMMENDED_FIELDS
                if any(field["key"] in fields for fields, _ in TEXT_NOTICES.values())
                for alias in field["aliases"]}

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


@lru_cache(maxsize=4096)
def text_field(name: str) -> str | None:
    """Which of the title, description and category fields a tag or attribute
    name stands for, if any (asked for every child of every item)."""
    return _TEXT_FIELDS.get(strip_ns(name).lower())


def text_fields(elem):
    """(field, text) for every title, description and category value of one
    item: its child elements and attributes under the names feed_specs knows
    those fields by. Every one of them, since an item can carry a clean
    google_product_category next to a damaged product_type."""
    for child in elem:
        if isinstance(child.tag, str):
            field = text_field(child.tag)
            if field:
                yield field, "".join(child.itertext())
    for name, value in elem.attrib.items():
        field = text_field(name)
        if field:
            yield field, value


def excerpt(text: str, search) -> str:
    """A damaged value as a notice quotes it: on one line, and of a value
    longer than EXAMPLE_CHARS only the part around the damage."""
    text = " ".join(text.split())
    if len(text) <= EXAMPLE_CHARS:
        return text
    start = max(0, min(search(text).start() - EXAMPLE_CHARS // 2, len(text) - EXAMPLE_CHARS))
    return (("…" if start else "") + text[start:start + EXAMPLE_CHARS]
            + ("…" if start + EXAMPLE_CHARS < len(text) else ""))


def item_damage(elem) -> dict[str, dict[str, str]]:
    """One item's damaged text as {notice kind: {field: excerpt}}, quoting the
    first damaged value of each field."""
    found: dict[str, dict[str, str]] = {}
    for field, text in text_fields(elem):
        for kind, (fields, search) in TEXT_NOTICES.items():
            if field in fields and field not in found.get(kind, ()) and search(text):
                found.setdefault(kind, {})[field] = excerpt(text, search)
    return found


def audit_feed(path: str) -> dict:
    """Stream-parse one published feed; return counts + feed-level blockers.

    "damagedText" is not for the state row (main() takes it out): it carries
    what the damaged-text notices show, per kind the damaged items by field
    and one example of each field, which is text from the feed.
    """
    blockers: list[str] = []
    warns: Counter = Counter()
    items = 0
    priced = 0
    invalid_fmt = 0
    amounts = array("d")  # in memory only: the state keeps the median, never per-item prices
    currencies: Counter = Counter()
    damaged: Counter = Counter()  # items by notice kind, and by (kind, field)
    examples: dict[tuple[str, str], str] = {}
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

            for kind, fields in item_damage(elem).items():
                damaged[kind] += 1
                for field, example in fields.items():
                    damaged[kind, field] += 1
                    # The smallest, not the first: the same items give the same
                    # example however the shop orders its export that night.
                    examples[kind, field] = min(example, examples.get((kind, field), example))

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
            "currency": currencies.most_common(1)[0][0] if currencies else None,
            "damagedItems": {kind: damaged[kind] for kind in TEXT_NOTICES},
            "damagedText": {
                kind: {"fields": {field: damaged[kind, field] for field in fields},
                       "examples": {field: examples[kind, field] for field in fields
                                    if (kind, field) in examples}}
                for kind, (fields, _) in TEXT_NOTICES.items()}}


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


def widespread(damaged: int, items: int) -> bool:
    """Damage in enough of a feed's items for a notice: DAMAGED_TEXT_MIN_ITEMS
    of them, or DAMAGED_TEXT_MIN_PCT % of the feed (whole numbers, so exactly
    that share counts)."""
    return damaged >= DAMAGED_TEXT_MIN_ITEMS or (
        damaged > 0 and damaged * 100 >= items * DAMAGED_TEXT_MIN_PCT)


def text_notices(prev: dict, cur: dict, detail: dict) -> list[dict]:
    """One feed's damaged-text notices tonight, as {kind, from, to, items,
    fields, examples}: to is the number of damaged items and from that number
    the night before (0 without one on record), items the feed's item count,
    fields the damaged items per field, examples one damaged value of each
    field. `detail` is what audit_feed returned as "damagedText".

    Unlike night_changes these come from tonight's file alone: a feed gets
    its notice every night the damage is widespread, in the same words while
    the same items are damaged.
    """
    notices = []
    for kind in TEXT_NOTICES:
        count = cur.get("damagedItems", {}).get(kind, 0)
        if widespread(count, cur["itemCount"]):
            notices.append({"kind": kind,
                            "from": prev.get("damagedItems", {}).get(kind, 0), "to": count,
                            "items": cur["itemCount"], **detail[kind]})
    return notices


def notice_text(notice: dict, prev_count: int, cur_count: int) -> str:
    """One notice as the log, the job summary and the report show it."""
    if notice["kind"] == "price-shift":
        return (f"price-shift:{notice['from']:.2f}->{notice['to']:.2f}"
                f" (item count {prev_count}->{cur_count})")
    if notice["kind"] in TEXT_NOTICES:
        damaged, items = notice["to"], notice["items"]
        share = f"{(damaged * 200 + items) // (items * 2)}%" if damaged * 100 >= items else "<1%"
        fields = ", ".join(f"{field} {count}" for field, count in notice["fields"].items() if count)
        return f"{notice['kind']}:{damaged} of {items} items ({share}; {fields})"
    return f"{notice['kind']}:{notice['from']}->{notice['to']}"


def notice_examples(notice: dict) -> str:
    """The examples of a notice, for the report only: they are text from the
    feed. Empty for a notice without any. Code spans, so that a Markdown
    viewer shows an entity as it is written (a backtick in the text becomes
    an apostrophe)."""
    spans = [f"{field} `{text}`"
             for field, text in ((field, text.replace("`", "'"))
                                 for field, text in notice.get("examples", {}).items())]
    return "; e.g. " + ", ".join(spans) if spans else ""


def recent_notices(previous, tonight: list[dict], today: date) -> list[dict]:
    """The notices of the last NOTICE_NIGHTS nights, tonight's included: the
    previous state's that are recent enough (an entry without a valid date is
    dropped), then tonight's. Of the damaged-text notices only tonight's: a
    feed gets them again every night, so an earlier night's would list the
    same finding twice, or one that is gone."""
    first = today - timedelta(days=NOTICE_NIGHTS - 1)
    kept = []
    for notice in previous if isinstance(previous, list) else []:
        try:
            night = date.fromisoformat(notice["date"])
        except (KeyError, TypeError, ValueError):
            continue
        if first <= night <= today and notice.get("kind") not in tuple(TEXT_NOTICES):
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
    notice_rows: list[tuple[str, str, str, str]] = []  # (shop, feedId, text, examples)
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
        notices += text_notices(prev_row, result, result.pop("damagedText", {}))
        result["blockers"].extend(blockers)
        texts = [notice_text(n, prev_row.get("itemCount", 0), result["itemCount"])
                 for n in notices]
        for notice, text in zip(notices, texts):
            tonight.append({"feedId": fid, **notice, "date": today.isoformat()})
            notice_rows.append((shop, fid, text, notice_examples(notice)))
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
    # is the next run's baseline, which carries the 7 nights forward. Without
    # their examples, which are text from the feed.
    history = recent_notices(prev_notices, tonight, today)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with open(args.state, "w") as fh:
        json.dump({"generatedAt": now, "feeds": state_feeds, "notices": history}, fh, indent=1)
    if args.public_state:
        redacted = {fid: {k: v for k, v in row.items() if k != "shop"}
                    for fid, row in state_feeds.items()}
        public_history = [{k: v for k, v in notice.items() if k != "examples"}
                          for notice in history]
        with open(args.public_state, "w") as fh:
            json.dump({"generatedAt": now, "feeds": redacted, "notices": public_history},
                      fh, indent=1)

    worst = sorted(state_feeds.values(),
                   key=lambda v: sum(v["warnings"].values()), reverse=True)[:15]
    lines = [
        "# Feed quality audit", "",
        f"{now} · {len(state_feeds)} feeds audited · {skipped_paused} paused skipped",
        "",
        f"## New blockers since last run: {len(new_blockers) or 'none'}",
        *[f"- :rotating_light: {shop} ({fid[:8]}): {b}" for shop, fid, b in new_blockers], "",
        f"## Notices tonight (the run stays green): {len(notice_rows) or 'none'}",
        *[f"- {shop} ({fid[:8]}): {text}{examples}"
          for shop, fid, text, examples in notice_rows], "",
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
    # UTF-8 whatever the locale: the examples quote the feeds' own text.
    with open(args.report, "w", encoding="utf-8") as fh:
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
            *[f"- feed {fid[:8]}: {text}" for _, fid, text, _ in notice_rows], "",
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
