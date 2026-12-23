# test_audit_notices.py — which nightly findings turn the audit run red
# (blockers) and which only leave a notice (the run stays green), and the
# notices of the last 7 nights that the state keeps for the weekly digest.
# Also the damaged-text notices (replacement characters, entities escaped
# twice): what counts, from how many items, and where their examples go.
# Shops, feed ids, URLs and products here are invented.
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
REPLACED = "replacement-characters"
ESCAPED = "double-escaped-entities"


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

    def test_damaged_text_notices_are_tonights_only(self):
        previous = [entry("2026-12-13"), entry("2026-12-14", kind=REPLACED),
                    entry("2026-12-15", kind=ESCAPED)]
        tonight = [entry("2026-12-15", kind=ESCAPED)]
        self.assertEqual(af.recent_notices(previous, tonight, TODAY),
                         [entry("2026-12-13")] + tonight)
        self.assertEqual(af.recent_notices(previous, [], TODAY), [entry("2026-12-13")])

    def test_an_entry_of_another_kind_is_kept_like_a_change(self):
        # A kind a later version wrote, and kinds that are no kind at all.
        previous = [entry("2026-12-14", kind="some-later-kind"), entry("2026-12-14", kind=None),
                    entry("2026-12-14", kind=["not", "a", "kind"])]
        self.assertEqual(af.recent_notices(previous, [], TODAY), previous)


CLEAN = {"title": "Oak chair", "description": "A solid oak chair.",
         "category": "Home &gt; Chairs"}


def goods(*groups):
    """A Google feed from (count, fields) groups: `count` items that carry
    `fields` (title, description, category) and the clean value of the rest.
    The values are the feed's own XML text, so "Home &gt; Chairs" is a
    category escaped once, as it should be: it reads "Home > Chairs"."""
    items = []
    for count, fields in groups:
        text = {**CLEAN, **fields}
        items += [f"<item><g:id>{len(items) + n}</g:id><title>{text['title']}</title>"
                  f"<description>{text['description']}</description>"
                  f"<g:product_type>{text['category']}</g:product_type>"
                  "<g:price>10.00 EUR</g:price></item>" for n in range(count)]
    return ('<?xml version="1.0" encoding="UTF-8"?>'
            '<rss version="2.0" xmlns:g="http://base.google.com/ns/1.0">'
            f"<channel>{''.join(items)}</channel></rss>")


def audited(xml):
    """audit_feed's result for a feed, and its damaged-text notices on a
    first night."""
    fd, path = tempfile.mkstemp(suffix=".xml")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(xml)
    try:
        result = af.audit_feed(path)
    finally:
        os.unlink(path)
    return result, af.text_notices({}, result, result["damagedText"])


class WidespreadTests(unittest.TestCase):
    def test_fifty_items_whatever_their_share(self):
        self.assertTrue(af.widespread(50, 1_000_000))
        self.assertFalse(af.widespread(49, 1_000_000))

    def test_one_percent_of_the_items_whatever_their_number(self):
        self.assertTrue(af.widespread(1, 100))
        self.assertFalse(af.widespread(1, 101))
        self.assertTrue(af.widespread(30, 3000))
        self.assertFalse(af.widespread(30, 3001))

    def test_no_damage(self):
        self.assertFalse(af.widespread(0, 0))
        self.assertFalse(af.widespread(0, 40))


class ReplacementCharacterTests(unittest.TestCase):
    def test_under_one_percent_and_under_fifty_items_is_no_notice(self):
        result, notices = audited(goods((49, {"title": "Bowl \ufffd18 cm"}), (4951, {})))
        self.assertEqual(result["itemCount"], 5000)
        self.assertEqual(result["damagedItems"][REPLACED], 49)
        self.assertEqual(notices, [])

    def test_fifty_items_are_a_notice_in_a_feed_of_any_size(self):
        _, notices = audited(goods((50, {"title": "Bowl \ufffd18 cm"}), (5951, {})))
        self.assertEqual(notices, [{"kind": REPLACED, "from": 0, "to": 50, "items": 6001,
                                    "fields": {"title": 50, "description": 0},
                                    "examples": {"title": "Bowl \ufffd18 cm"}}])

    def test_one_percent_of_the_items_is_a_notice(self):
        _, notices = audited(goods((1, {"title": "Bowl \ufffd18 cm"}), (99, {})))
        self.assertEqual([(n["kind"], n["to"], n["items"]) for n in notices],
                         [(REPLACED, 1, 100)])
        _, notices = audited(goods((1, {"title": "Bowl \ufffd18 cm"}), (100, {})))
        self.assertEqual(notices, [])

    def test_title_and_description_each_count_and_an_item_counts_once(self):
        result, notices = audited(goods(
            (20, {"title": "Caf\ufffd table"}),
            (10, {"description": "Height 40 cm, \ufffd 60 cm."}),
            (5, {"title": "Bowl \ufffd18 cm", "description": "Steel, \ufffd 18 cm."}),
            (65, {})))
        self.assertEqual(result["damagedItems"], {REPLACED: 35, ESCAPED: 0})
        self.assertEqual(notices, [{
            "kind": REPLACED, "from": 0, "to": 35, "items": 100,
            "fields": {"title": 25, "description": 15},
            "examples": {"title": "Bowl \ufffd18 cm",
                         "description": "Height 40 cm, \ufffd 60 cm."}}])

    def test_descriptions_alone_are_a_notice(self):
        _, notices = audited(goods((30, {"description": "Height 40 cm, \ufffd 60 cm."}),
                                   (70, {})))
        self.assertEqual(notices, [{
            "kind": REPLACED, "from": 0, "to": 30, "items": 100,
            "fields": {"title": 0, "description": 30},
            "examples": {"description": "Height 40 cm, \ufffd 60 cm."}}])

    def test_the_category_path_is_not_read_for_it(self):
        result, notices = audited(goods((100, {"category": "Home &gt; Caf\ufffd tables"})))
        self.assertEqual(result["damagedItems"][REPLACED], 0)
        self.assertEqual(notices, [])


class DoubleEscapedEntityTests(unittest.TestCase):
    def test_under_one_percent_and_under_fifty_items_is_no_notice(self):
        result, notices = audited(goods((49, {"category": "Home &amp;gt; Chairs"}), (4951, {})))
        self.assertEqual(result["damagedItems"][ESCAPED], 49)
        self.assertEqual(notices, [])

    def test_fifty_items_are_a_notice_in_a_feed_of_any_size(self):
        _, notices = audited(goods((50, {"category": "Home &amp;gt; Chairs"}), (5951, {})))
        self.assertEqual(notices, [{"kind": ESCAPED, "from": 0, "to": 50, "items": 6001,
                                    "fields": {"title": 0, "category": 50},
                                    "examples": {"category": "Home &gt; Chairs"}}])

    def test_one_percent_of_the_items_is_a_notice(self):
        _, notices = audited(goods((1, {"title": "Mirror &amp;quot;Luna&amp;quot;"}), (99, {})))
        self.assertEqual([(n["kind"], n["to"], n["items"]) for n in notices],
                         [(ESCAPED, 1, 100)])
        _, notices = audited(goods((1, {"title": "Mirror &amp;quot;Luna&amp;quot;"}), (100, {})))
        self.assertEqual(notices, [])

    def test_title_and_category_each_count_and_an_item_counts_once(self):
        result, notices = audited(goods(
            (3, {"title": "Mirror &amp;quot;Luna&amp;quot;"}),
            (40, {"category": "Home &amp;gt; Mirrors"}),
            (2, {"title": "Mirror &amp;quot;Alba&amp;quot;", "category": "Home &amp;gt; Mirrors"}),
            (55, {})))
        self.assertEqual(result["damagedItems"], {REPLACED: 0, ESCAPED: 45})
        self.assertEqual(notices, [{
            "kind": ESCAPED, "from": 0, "to": 45, "items": 100,
            "fields": {"title": 5, "category": 42},
            "examples": {"title": "Mirror &quot;Alba&quot;", "category": "Home &gt; Mirrors"}}])

    def test_descriptions_are_not_read_for_it(self):
        result, notices = audited(goods(
            (100, {"description": "Soft&amp;nbsp;foam, 5 &amp;lt; 6 &amp;amp; more."})))
        self.assertEqual(result["damagedItems"][ESCAPED], 0)
        self.assertEqual(notices, [])

    def test_what_is_an_entity_left_in_the_text(self):
        left = ["Home &amp;gt; Chairs", "<![CDATA[Home &gt; Chairs]]>", "5 &amp;lt; 6",
                "Salt &amp;amp; pepper", "Mirror &amp;quot;Luna&amp;quot;",
                "Rock &amp;apos;n&amp;apos; roll", "100&amp;nbsp;cm", "Tom&amp;#39;s chair",
                "Tom&amp;#x27;s chair", "Tom&amp;#X27;s chair", "<![CDATA[Oak &#8211; walnut]]>"]
        # Escaped once and decoded by the parser, a bare ampersand, a name
        # outside the list, and what only looks like the start of an entity.
        clean = ["Home &gt; Chairs", "<![CDATA[Home > Chairs]]>", "Salt &amp; pepper",
                 "Tom&#39;s chair", "AT&amp;T; and R&amp;D;", "&amp;copy; Oak",
                 "100 &amp; nbsp; cm", "&amp;#; &amp;#x; &amp;gt"]
        for title, damaged in [(t, 1) for t in left] + [(t, 0) for t in clean]:
            with self.subTest(title=title):
                result, _ = audited(goods((1, {"title": title})))
                self.assertEqual(result["damagedItems"][ESCAPED], damaged)


class TextFieldTests(unittest.TestCase):
    """The title, description and category of an item under the names of the
    other formats the pipeline publishes."""

    def damaged(self, xml):
        result, _ = audited(xml)
        return {kind: detail["fields"] for kind, detail in result["damagedText"].items()}

    def test_heureka(self):
        self.assertEqual(self.damaged(
            '<?xml version="1.0" encoding="utf-8"?><SHOP><SHOPITEM><ITEM_ID>1</ITEM_ID>'
            "<PRODUCTNAME>Stolek Caf\ufffd</PRODUCTNAME><DESCRIPTION>Popis \ufffd.</DESCRIPTION>"
            "<CATEGORYTEXT>Stoly &amp;gt; Stolky</CATEGORYTEXT><PRICE_VAT>100</PRICE_VAT>"
            "</SHOPITEM></SHOP>"),
            {REPLACED: {"title": 1, "description": 1}, ESCAPED: {"title": 0, "category": 1}})

    def test_atom_entry_with_a_namespaced_title_and_a_summary(self):
        self.assertEqual(self.damaged(
            '<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"'
            ' xmlns:g="http://base.google.com/ns/1.0"><entry><g:id>1</g:id>'
            "<g:title>Mirror &amp;quot;Luna&amp;quot;</g:title><summary>Caf\ufffd.</summary>"
            "<g:price>10.00 EUR</g:price></entry></feed>"),
            {REPLACED: {"title": 0, "description": 1}, ESCAPED: {"title": 1, "category": 0}})

    def test_every_category_field_of_an_item_is_read(self):
        item = ("<item><g:id>1</g:id><title>Oak chair</title>"
                "<g:google_product_category>Furniture &gt; Chairs</g:google_product_category>"
                "{}<g:price>10.00 EUR</g:price></item>")
        paths = {
            "next to a clean one": "<g:product_type>Home &amp;gt; Chairs</g:product_type>",
            "without the namespace": "<product_type>Home &amp;gt; Chairs</product_type>",
            "the second of two": ("<g:product_type>Home</g:product_type>"
                                  "<g:product_type>Home &amp;gt; Chairs</g:product_type>"),
            "both of two, once": ("<g:product_type>Home &amp;gt; Oak</g:product_type>"
                                  "<g:product_type>Home &amp;gt; Chairs</g:product_type>"),
        }
        for case, path in paths.items():
            with self.subTest(case=case):
                self.assertEqual(self.damaged(
                    '<rss version="2.0" xmlns:g="http://base.google.com/ns/1.0"><channel>'
                    f"{item.format(path)}</channel></rss>")[ESCAPED],
                    {"title": 0, "category": 1})

    def test_markup_inside_a_field_and_attributes_of_the_item(self):
        self.assertEqual(self.damaged(
            '<items><item name="Caf\ufffd table" category="Home &amp;gt; Tables">'
            "<id>1</id><description>Oak, <b>\ufffd 60 cm</b>.</description></item></items>"),
            {REPLACED: {"title": 1, "description": 1}, ESCAPED: {"title": 0, "category": 1}})


class ExampleTests(unittest.TestCase):
    def test_the_example_does_not_depend_on_the_order_of_the_items(self):
        titles = ["Walnut shelf \ufffd30 cm", "Bowl \ufffd18 cm", "Oak tray \ufffd45 cm"]
        _, one = audited(goods(*[(1, {"title": title}) for title in titles]))
        _, other = audited(goods(*[(1, {"title": title}) for title in reversed(titles)]))
        self.assertEqual(one, other)
        self.assertEqual(one[0]["examples"], {"title": "Bowl \ufffd18 cm"})

    def test_a_value_is_quoted_on_one_line(self):
        _, notices = audited(goods(
            (1, {"title": "<![CDATA[\n      Bowl\t\ufffd18\u00a0cm\n    ]]>"})))
        self.assertEqual(notices[0]["examples"], {"title": "Bowl \ufffd18 cm"})

    def test_of_a_long_value_the_part_around_the_damage(self):
        search = af.TEXT_NOTICES[ESCAPED][1]
        text = "oak " * 60 + "Home &gt;\n Chairs " + "pine " * 60
        quoted = af.excerpt(text, search)
        self.assertIn("Home &gt; Chairs", quoted)
        self.assertTrue(quoted.startswith("…") and quoted.endswith("…"))
        self.assertEqual(len(quoted), af.EXAMPLE_CHARS + 2)

    def test_damage_at_either_end_of_a_long_value(self):
        search = af.TEXT_NOTICES[REPLACED][1]
        at_start, at_end = "\ufffd" + " oak" * 60, "oak " * 60 + "\ufffd"
        self.assertEqual(af.excerpt(at_start, search), at_start[:af.EXAMPLE_CHARS] + "…")
        self.assertEqual(af.excerpt(at_end, search), "…" + at_end[-af.EXAMPLE_CHARS:])

    def test_a_value_of_exactly_the_limit_is_quoted_whole(self):
        search = af.TEXT_NOTICES[REPLACED][1]
        text = "\ufffd" * af.EXAMPLE_CHARS
        self.assertEqual(af.excerpt(text, search), text)


def damage(replaced=0, escaped=0):
    """One feed's state row, the field the damaged-text notices read."""
    return {"itemCount": 1000, "damagedItems": {REPLACED: replaced, ESCAPED: escaped}}


DETAIL = {REPLACED: {"fields": {"title": 60, "description": 0},
                     "examples": {"title": "Bowl \ufffd18 cm"}},
          ESCAPED: {"fields": {"title": 0, "category": 0}, "examples": {}}}


class TextNoticesTests(unittest.TestCase):
    def test_from_is_the_number_of_damaged_items_the_night_before(self):
        self.assertEqual(af.text_notices(damage(replaced=40), damage(replaced=60), DETAIL), [{
            "kind": REPLACED, "from": 40, "to": 60, "items": 1000,
            "fields": {"title": 60, "description": 0},
            "examples": {"title": "Bowl \ufffd18 cm"}}])

    def test_from_is_zero_without_a_number_the_night_before(self):
        unread = {**af.NO_PRICES, "itemCount": 0, "blockers": ["fetch-error:Timeout"]}
        for prev in ({}, row(1000), unread):
            with self.subTest(prev=prev):
                notices = af.text_notices(prev, damage(replaced=60), DETAIL)
                self.assertEqual([(n["from"], n["to"]) for n in notices], [(0, 60)])

    def test_no_notice_under_the_threshold_whatever_the_night_before(self):
        self.assertEqual(af.text_notices(damage(replaced=60, escaped=60),
                                         damage(replaced=9, escaped=9), DETAIL), [])

    def test_no_notice_for_a_file_that_was_not_read(self):
        unread = {**af.NO_PRICES, "itemCount": 0, "blockers": ["xml-parse-error:ParseError"]}
        self.assertEqual(af.text_notices(damage(replaced=60), unread, {}), [])


class DamagedTextWordingTests(unittest.TestCase):
    def notice(self, kind, damaged, items, fields, examples=None):
        return {"kind": kind, "from": 0, "to": damaged, "items": items, "fields": fields,
                "examples": examples or {}}

    def test_counts_share_and_fields(self):
        notice = self.notice(REPLACED, 2650, 10000, {"title": 2000, "description": 900})
        self.assertEqual(af.notice_text(notice, 10000, 10000),
                         "replacement-characters:2650 of 10000 items"
                         " (27%; title 2000, description 900)")

    def test_a_field_without_damage_is_not_named(self):
        notice = self.notice(ESCAPED, 1800, 1800, {"title": 0, "category": 1800})
        self.assertEqual(af.notice_text(notice, 1800, 1800),
                         "double-escaped-entities:1800 of 1800 items (100%; category 1800)")

    def test_a_share_under_one_percent(self):
        notice = self.notice(REPLACED, 50, 6001, {"title": 50, "description": 0})
        self.assertEqual(af.notice_text(notice, 6001, 6001),
                         "replacement-characters:50 of 6001 items (<1%; title 50)")
        notice = self.notice(REPLACED, 60, 6000, {"title": 60, "description": 0})
        self.assertEqual(af.notice_text(notice, 6000, 6000),
                         "replacement-characters:60 of 6000 items (1%; title 60)")

    def test_the_wording_does_not_depend_on_the_night_before(self):
        notice = self.notice(ESCAPED, 45, 100, {"title": 5, "category": 42})
        self.assertEqual(af.notice_text({**notice, "from": 45}, 90, 100),
                         af.notice_text(notice, 0, 100))

    def test_examples_are_code_spans_for_the_report(self):
        notice = self.notice(ESCAPED, 45, 100, {"title": 5, "category": 42},
                             {"title": "Mirror &quot;Alba&quot;", "category": "Home &gt; Mirrors"})
        self.assertEqual(af.notice_examples(notice),
                         "; e.g. title `Mirror &quot;Alba&quot;`, category `Home &gt; Mirrors`")

    def test_a_backtick_in_an_example_becomes_an_apostrophe(self):
        notice = self.notice(ESCAPED, 1, 10, {"title": 1, "category": 0},
                             {"title": "Shelf `Oslo` &amp; co"})
        self.assertEqual(af.notice_examples(notice), "; e.g. title `Shelf 'Oslo' &amp; co`")

    def test_a_notice_without_examples(self):
        self.assertEqual(af.notice_examples(drop(5000, 1600)), "")
        self.assertEqual(af.notice_examples(shift(500.0, 120.0)), "")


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

    def run_night(self, content, prev=None, args=()):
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
                "--report", out["report"], *args] + (["--prev", prev] if prev else [])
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
        with open(out["report"], encoding="utf-8") as fh:
            night["report"] = fh.read()
        with open(out["summary"]) as fh:
            night["summary"] = fh.read()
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

    # --- damaged text: replacement characters, entities escaped twice ---

    DAMAGED = ((30, {"title": "Zanzibar bowl \ufffd18 cm"}), (70, {}))
    DAMAGED_TEXT = "replacement-characters:30 of 100 items (30%; title 30)"

    def damaged_notice(self, since=0):
        return {"feedId": FEED, "kind": REPLACED, "from": since, "to": 30, "items": 100,
                "fields": {"title": 30, "description": 0},
                "examples": {"title": "Zanzibar bowl \ufffd18 cm"}, "date": "2026-12-15"}

    def test_damaged_text_is_a_notice_and_keeps_the_run_green(self):
        night = self.two_nights(goods(*self.DAMAGED), first=goods((100, {})))
        self.assertEqual(night["code"], 0)
        self.assertEqual(self.blockers(night), [])
        self.assertEqual(night["state"]["notices"], [self.damaged_notice()])
        self.assertIn("## New blockers since last run: none", night["summary"])
        self.assertIn("## Notices tonight (the run stays green): 1\n"
                      f"- feed aaaaaaaa: {self.DAMAGED_TEXT}\n", night["summary"])
        self.assertIn("## Notices tonight (the run stays green): 1\n"
                      f"- {SHOP} (aaaaaaaa): {self.DAMAGED_TEXT};"
                      " e.g. title `Zanzibar bowl \ufffd18 cm`\n", night["report"])
        self.assertIn(f"(notice: {self.DAMAGED_TEXT})", night["log"])

    def test_damaged_text_needs_no_previous_state(self):
        night = self.run_night(goods((40, {"category": "Home &amp;gt; Bowls"}), (60, {})))
        self.assertEqual(night["code"], 0)
        self.assertEqual(night["state"]["notices"], [{
            "feedId": FEED, "kind": ESCAPED, "from": 0, "to": 40, "items": 100,
            "fields": {"title": 0, "category": 40},
            "examples": {"category": "Home &gt; Bowls"}, "date": "2026-12-15"}])
        self.assertIn(f"- {SHOP} (aaaaaaaa): double-escaped-entities:40 of 100 items"
                      " (40%; category 40); e.g. category `Home &gt; Bowls`\n", night["report"])

    def test_one_feed_audited_for_onboarding_shows_its_damaged_text(self):
        night = self.run_night(goods(*self.DAMAGED), args=["--feed-id", FEED])
        self.assertEqual(night["code"], 0)
        self.assertEqual(self.blockers(night), [])
        self.assertEqual(night["state"]["notices"], [self.damaged_notice()])
        self.assertIn(f"- {SHOP} (aaaaaaaa): {self.DAMAGED_TEXT};", night["report"])

    def test_damaged_text_is_noticed_every_night_in_the_same_words(self):
        titles = ["Walnut shelf \ufffd30 cm", "Bowl \ufffd18 cm", "Oak tray \ufffd45 cm"]
        first = self.run_night(goods(*[(1, {"title": title}) for title in titles], (7, {})))
        second = self.run_night(
            goods((7, {}), *[(1, {"title": title}) for title in reversed(titles)]),
            prev=first["public_path"])
        text = "replacement-characters:3 of 10 items (30%; title 3)"
        for night in (first, second):
            self.assertEqual(night["code"], 0)
            self.assertIn(f"- feed aaaaaaaa: {text}\n", night["summary"])
            self.assertIn(f"- {SHOP} (aaaaaaaa): {text}; e.g. title `Bowl \ufffd18 cm`\n",
                          night["report"])
        # One entry, not one per night; from is the night before's number.
        self.assertEqual([(n["from"], n["to"]) for n in first["state"]["notices"]], [(0, 3)])
        self.assertEqual(second["state"]["notices"],
                         [{**first["state"]["notices"][0], "from": 3}])

    def test_a_feed_that_was_fixed_loses_its_notice_at_once(self):
        night = self.two_nights(goods((100, {})), first=goods(*self.DAMAGED))
        self.assertEqual(night["code"], 0)
        self.assertEqual(night["state"]["notices"], [])
        self.assertEqual(night["public"]["notices"], [])
        self.assertIn("## Notices tonight (the run stays green): none", night["summary"])
        self.assertEqual(night["state"]["feeds"][FEED]["damagedItems"],
                         {REPLACED: 0, ESCAPED: 0})

    def test_damaged_text_next_to_an_item_count_drop(self):
        night = self.two_nights(goods((10, {"title": "Zanzibar bowl \ufffd18 cm"}), (30, {})),
                                first=goods((100, {})))
        self.assertEqual(night["code"], 0)
        self.assertEqual(night["state"]["notices"], [
            {"feedId": FEED, "kind": "item-count-drop", "from": 100, "to": 40,
             "date": "2026-12-15"},
            {**self.damaged_notice(), "to": 10, "items": 40,
             "fields": {"title": 10, "description": 0}}])
        self.assertIn("## Notices tonight (the run stays green): 2\n"
                      "- feed aaaaaaaa: item-count-drop:100->40\n"
                      "- feed aaaaaaaa: replacement-characters:10 of 40 items (25%; title 10)\n",
                      night["summary"])

    def test_the_state_keeps_changes_for_seven_nights_and_damaged_text_for_tonight(self):
        baseline = self.run_night(goods((100, {})))
        change = {"feedId": FEED, "kind": "item-count-drop", "from": 300, "to": 100,
                  "date": "2026-12-12"}
        same_feed = {"feedId": FEED, "kind": REPLACED, "from": 12, "to": 12, "items": 100,
                     "fields": {"title": 12, "description": 0}, "date": "2026-12-14"}
        other_feed = {"feedId": "bbbbbbbb-0000-4000-8000-000000000002", "kind": ESCAPED,
                      "from": 80, "to": 80, "items": 90, "fields": {"title": 0, "category": 80},
                      "date": "2026-12-14"}
        prev_path = os.path.join(self.tmp, "prev-with-damaged-text.json")
        with open(prev_path, "w") as fh:
            json.dump({**baseline["public"], "notices": [change, same_feed, other_feed]}, fh)
        night = self.run_night(goods(*self.DAMAGED), prev=prev_path)
        self.assertEqual(night["state"]["notices"], [change, self.damaged_notice()])

    def test_a_feed_that_cannot_be_read_has_no_damaged_text_notice(self):
        cases = {
            "fetch-error": requests.ConnectionError("refused by cdn.example"),
            "xml-parse-error": "<rss><channel><item><title>Zanzibar bowl \ufffd18 cm</title>",
        }
        for kind, content in cases.items():
            with self.subTest(kind=kind):
                night = self.two_nights(content, first=goods(*self.DAMAGED))
                self.assertEqual(night["code"], 1)
                self.assertEqual([b.split(":", 1)[0] for b in self.blockers(night)], [kind])
                self.assertEqual(night["state"]["notices"], [])

    def test_nothing_public_quotes_the_feed(self):
        night = self.two_nights(goods(
            (30, {"title": "Zanzibar bowl \ufffd18 cm",
                  "description": "Zanzibar steel, \ufffd 18 cm.",
                  "category": "Home &amp;gt; Zanzibar bowls"}), (70, {})))
        self.assertEqual([n["kind"] for n in night["state"]["notices"]], [REPLACED, ESCAPED])
        for public in (night["summary"], night["log"], json.dumps(night["public"])):
            self.assertNotIn("Zanzibar", public)
        self.assertIn("; e.g. title `Zanzibar bowl \ufffd18 cm`,"
                      " description `Zanzibar steel, \ufffd 18 cm.`\n", night["report"])
        self.assertIn("; e.g. category `Home &gt; Zanzibar bowls`\n", night["report"])
        examples = [n.pop("examples") for n in night["state"]["notices"]]
        self.assertEqual(examples, [
            {"title": "Zanzibar bowl \ufffd18 cm", "description": "Zanzibar steel, \ufffd 18 cm."},
            {"category": "Home &gt; Zanzibar bowls"}])
        # Without the examples the two states list the same notices.
        self.assertEqual(night["public"]["notices"], night["state"]["notices"])

    def test_the_state_row_keeps_the_numbers_and_none_of_the_text(self):
        night = self.run_night(goods(*self.DAMAGED))
        for state in (night["state"], night["public"]):
            self.assertEqual(state["feeds"][FEED]["damagedItems"], {REPLACED: 30, ESCAPED: 0})
            self.assertNotIn("damagedText", state["feeds"][FEED])
        self.assertNotIn("Zanzibar", json.dumps(night["state"]["feeds"]))


if __name__ == "__main__":
    unittest.main()
