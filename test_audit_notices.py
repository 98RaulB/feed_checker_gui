# test_audit_notices.py — which nightly findings turn the audit run red
# (blockers) and which only leave a notice (the run stays green), and the
# notices of the last 7 nights that the state keeps for the weekly digest.
# Shops, feed ids and URLs here are invented.
from __future__ import annotations

import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import date, datetime, timezone
from unittest import mock

import requests

from audit import audit_feeds as af

TODAY = date(2026, 12, 15)
FEED = "aaaaaaaa-0000-4000-8000-000000000001"
SHOP = "Example Shop One"


def row(items, median=10.0, currency="EUR", priced=None):
    """One feed's state row, the fields the night-to-night checks read."""
    return {"itemCount": items, "pricedCount": items if priced is None else priced,
            "priceMedian": median, "currency": currency}


def drop(prev, cur):
    return {"kind": "item-count-drop", "from": prev, "to": cur}


def shift(prev, cur):
    return {"kind": "price-shift", "from": prev, "to": cur}


class NightChangesTests(unittest.TestCase):
    def test_item_count_drop_is_a_notice(self):
        self.assertEqual(af.night_changes(row(5000), row(1600)), ([], [drop(5000, 1600)]))

    def test_price_shift_with_steady_item_count_is_a_blocker(self):
        self.assertEqual(af.night_changes(row(1000, 10.0), row(1000, 30.0)),
                         (["price-shift:10.00->30.00"], []))

    def test_item_count_within_20_percent_is_steady(self):
        for items in (800, 900, 1100, 1200):
            with self.subTest(items=items):
                self.assertEqual(af.night_changes(row(1000, 10.0), row(items, 30.0)),
                                 (["price-shift:10.00->30.00"], []))

    def test_price_shift_on_a_night_the_item_count_moved_is_a_notice(self):
        for items in (799, 600, 1201, 3000):
            with self.subTest(items=items):
                self.assertEqual(af.night_changes(row(1000, 10.0), row(items, 30.0)),
                                 ([], [shift(10.0, 30.0)]))

    def test_drop_with_price_shift_gives_two_notices(self):
        self.assertEqual(af.night_changes(row(90000, 500.0), row(30000, 120.0)),
                         ([], [drop(90000, 30000), shift(500.0, 120.0)]))

    def test_currency_change_is_a_blocker_even_when_the_item_count_moved(self):
        self.assertEqual(af.night_changes(row(1000, 10.0), row(400, 11.0, currency="PLN")),
                         (["currency-change:EUR->PLN"], [drop(1000, 400)]))

    def test_currency_change_stays_a_blocker_when_the_price_shift_is_a_notice(self):
        self.assertEqual(af.night_changes(row(1000, 10.0), row(700, 43.0, currency="PLN")),
                         (["currency-change:EUR->PLN"], [shift(10.0, 43.0)]))

    def test_drop_needs_a_baseline_and_to_fall_below_half(self):
        few = af.DROP_MIN_BASELINE - 1
        self.assertEqual(af.night_changes(row(few), row(1)), ([], []))
        self.assertEqual(af.night_changes(row(100), row(50)), ([], []))
        self.assertEqual(af.night_changes(row(100), row(49)), ([], [drop(100, 49)]))

    def test_drop_to_zero_is_left_to_the_files_own_blocker(self):
        empty = {**af.NO_PRICES, "itemCount": 0}
        self.assertEqual(af.night_changes(row(1000), empty), ([], []))

    def test_no_baseline(self):
        self.assertEqual(af.night_changes({}, row(1000)), ([], []))


class NoticeTextTests(unittest.TestCase):
    def test_drop(self):
        self.assertEqual(af.notice_text(drop(5000, 1600), 5000, 1600),
                         "item-count-drop:5000->1600")

    def test_price_shift_shows_the_item_count_move(self):
        self.assertEqual(af.notice_text(shift(500.0, 120.0), 90000, 30000),
                         "price-shift:500.00->120.00 (item count 90000->30000)")


def entry(night, kind="item-count-drop"):
    return {"feedId": FEED, "kind": kind, "from": 100, "to": 40, "date": night}


class RecentNoticesTests(unittest.TestCase):
    def test_keeps_the_last_seven_nights_tonight_included(self):
        previous = [entry("2026-12-08"), entry("2026-12-09"), entry("2026-12-14")]
        self.assertEqual(af.recent_notices(previous, [entry("2026-12-15")], TODAY),
                         [entry("2026-12-09"), entry("2026-12-14"), entry("2026-12-15")])

    def test_drops_entries_without_a_valid_date(self):
        previous = [{"feedId": FEED}, entry("15/12/2026"), entry(None), "not a notice",
                    entry("2026-12-16")]
        self.assertEqual(af.recent_notices(previous, [], TODAY), [])

    def test_a_state_from_before_notices(self):
        self.assertEqual(af.recent_notices(None, [], TODAY), [])
        self.assertEqual(af.recent_notices(5, [], TODAY), [])
        self.assertEqual(af.recent_notices({"date": "2026-12-15"}, [], TODAY), [])
        self.assertEqual(af.recent_notices([], [entry("2026-12-15")], TODAY),
                         [entry("2026-12-15")])


def feed_xml(items, price="10.00 EUR"):
    body = "".join(f"<item><g:id>{i}</g:id><g:price>{price}</g:price></item>"
                   for i in range(items))
    return ('<?xml version="1.0"?><rss version="2.0" xmlns:g="http://base.google.com/ns/1.0">'
            f"<channel>{body}</channel></rss>")


class FixedNow(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 15, 4, 50, tzinfo=timezone.utc)


class AuditRunTests(unittest.TestCase):
    """main() end to end on one feed over two nights: the feed list and the
    download are faked; parsing, the checks, state, report and summary are
    the real ones. The second night reads the first's public state, as the
    workflow does."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.runs = 0

    def run_night(self, content, prev=None):
        self.runs += 1
        out = {k: os.path.join(self.tmp, f"{k}-{self.runs}")
               for k in ("state", "public", "report", "summary")}
        feeds = [{"feedId": FEED, "outputUrl": f"https://cdn.example/{FEED}.xml",
                  "isPaused": False, "shopName": SHOP}]

        def fetch(_url):
            if isinstance(content, Exception):
                raise content
            fd, path = tempfile.mkstemp(suffix=".xml", dir=self.tmp)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(content)
            return path

        argv = ["audit_feeds.py", "--state", out["state"], "--public-state", out["public"],
                "--report", out["report"]] + (["--prev", prev] if prev else [])
        log = io.StringIO()
        with (mock.patch.object(af, "list_feeds", return_value=feeds),
              mock.patch.object(af, "fetch_to_tmp", side_effect=fetch),
              mock.patch.object(af, "datetime", FixedNow),
              mock.patch.object(sys, "argv", argv),
              mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": out["summary"]}),
              redirect_stdout(log)):
            code = af.main()
        night = {"code": code, "log": log.getvalue(), "public_path": out["public"]}
        for key in ("state", "public"):
            with open(out[key]) as fh:
                night[key] = json.load(fh)
        for key in ("report", "summary"):
            with open(out[key]) as fh:
                night[key] = fh.read()
        return night

    def two_nights(self, second, first=None):
        baseline = self.run_night(feed_xml(100) if first is None else first)
        self.assertEqual(baseline["code"], 0)
        return self.run_night(second, prev=baseline["public_path"])

    def blockers(self, night):
        return night["state"]["feeds"][FEED]["blockers"]

    def test_item_count_drop_keeps_the_run_green(self):
        night = self.two_nights(feed_xml(40))
        self.assertEqual(night["code"], 0)
        self.assertEqual(self.blockers(night), [])
        notices = [{"feedId": FEED, "kind": "item-count-drop", "from": 100, "to": 40,
                    "date": "2026-12-15"}]
        self.assertEqual(night["state"]["notices"], notices)
        self.assertEqual(night["public"]["notices"], notices)
        self.assertIn("## New blockers since last run: none", night["summary"])
        self.assertIn("## Notices tonight (the run stays green): 1\n"
                      "- feed aaaaaaaa: item-count-drop:100->40\n", night["summary"])
        self.assertIn("## Notices tonight (the run stays green): 1\n"
                      f"- {SHOP} (aaaaaaaa): item-count-drop:100->40\n", night["report"])
        self.assertIn("(notice: item-count-drop:100->40)", night["log"])

    def test_price_shift_with_steady_item_count_turns_the_run_red(self):
        night = self.two_nights(feed_xml(100, price="30.00 EUR"))
        self.assertEqual(night["code"], 1)
        self.assertEqual(self.blockers(night), ["price-shift:10.00->30.00"])
        self.assertEqual(night["state"]["notices"], [])
        self.assertIn("- :rotating_light: feed aaaaaaaa: price-shift:10.00->30.00",
                      night["summary"])
        self.assertIn("## Notices tonight (the run stays green): none", night["summary"])

    def test_price_shift_on_a_night_the_item_count_moved_keeps_the_run_green(self):
        night = self.two_nights(feed_xml(70, price="30.00 EUR"))
        self.assertEqual(night["code"], 0)
        self.assertEqual(self.blockers(night), [])
        self.assertEqual(night["state"]["notices"], [
            {"feedId": FEED, "kind": "price-shift", "from": 10.0, "to": 30.0,
             "date": "2026-12-15"}])
        self.assertIn("- feed aaaaaaaa: price-shift:10.00->30.00 (item count 100->70)",
                      night["summary"])

    def test_drop_with_price_shift_keeps_the_run_green(self):
        night = self.two_nights(feed_xml(40, price="30.00 EUR"))
        self.assertEqual(night["code"], 0)
        self.assertEqual([n["kind"] for n in night["state"]["notices"]],
                         ["item-count-drop", "price-shift"])

    def test_currency_change_turns_the_run_red(self):
        for items in (100, 60):  # item count steady, and moved by 40 %
            with self.subTest(items=items):
                night = self.two_nights(feed_xml(items, price="10.00 PLN"))
                self.assertEqual(night["code"], 1)
                self.assertEqual(self.blockers(night), ["currency-change:EUR->PLN"])

    def test_a_published_file_with_a_new_blocker_turns_the_run_red(self):
        cases = {
            "zero-items": feed_xml(0),
            "xml-parse-error": "<rss><channel><item>",
            "unexpected-root": "<html><body><p>Not found</p></body></html>",
            "fetch-error": requests.ConnectionError("refused by cdn.example"),
            "all-prices-invalid": feed_xml(100, price="1.234.567 EUR"),
        }
        for kind, content in cases.items():
            with self.subTest(kind=kind):
                night = self.two_nights(content)
                self.assertEqual(night["code"], 1)
                self.assertIn(kind, {b.split(":", 1)[0] for b in self.blockers(night)})
                self.assertIn(f"- :rotating_light: feed aaaaaaaa: {kind}", night["summary"])
                # A drop to zero items is the blocker's, not a notice too.
                self.assertEqual(night["state"]["notices"], [])

    def test_a_blocker_already_there_the_night_before_does_not_fail_again(self):
        night = self.two_nights(feed_xml(0), first=feed_xml(0))
        self.assertEqual(night["code"], 0)
        self.assertIn("## New blockers since last run: none", night["summary"])
        self.assertIn("## All current blockers: 1", night["summary"])

    def test_first_run_never_fails(self):
        self.assertEqual(self.run_night(feed_xml(0))["code"], 0)

    def test_the_state_keeps_the_notices_of_the_last_seven_nights(self):
        baseline = self.run_night(feed_xml(100))
        old = {"feedId": FEED, "kind": "item-count-drop", "from": 300, "to": 100,
               "date": "2026-12-08"}
        kept = {"feedId": FEED, "kind": "price-shift", "from": 30.0, "to": 10.0,
                "date": "2026-12-09"}
        prev_path = os.path.join(self.tmp, "prev-with-notices.json")
        with open(prev_path, "w") as fh:
            json.dump({**baseline["public"], "notices": [old, kept]}, fh)
        night = self.run_night(feed_xml(40), prev=prev_path)
        self.assertEqual(night["code"], 0)
        self.assertEqual(night["state"]["notices"], [
            kept, {"feedId": FEED, "kind": "item-count-drop", "from": 100, "to": 40,
                   "date": "2026-12-15"}])
        self.assertEqual(night["public"]["notices"], night["state"]["notices"])

    def test_a_previous_state_from_before_notices(self):
        prev_path = os.path.join(self.tmp, "prev-old-format.json")
        with open(prev_path, "w") as fh:
            json.dump({"generatedAt": "2026-12-14T04:55:00+00:00", "feeds": {FEED: {
                "itemCount": 100, "warnings": {}, "blockers": ["item-count-drop:300->100"],
                "spec": "google", "pricedCount": 100, "priceMedian": 10.0,
                "currency": "EUR"}}}, fh)
        night = self.run_night(feed_xml(100), prev=prev_path)
        self.assertEqual(night["code"], 0)
        self.assertEqual(self.blockers(night), [])
        self.assertEqual(night["state"]["notices"], [])

    def test_nothing_public_names_the_shop_or_its_url(self):
        night = self.two_nights(feed_xml(40, price="30.00 EUR"))
        for public in (night["summary"], night["log"], json.dumps(night["public"])):
            self.assertNotIn(SHOP, public)
            self.assertNotIn("cdn.example", public)
        self.assertIn(SHOP, night["report"])
        self.assertEqual(night["state"]["feeds"][FEED]["shop"], SHOP)


if __name__ == "__main__":
    unittest.main()
