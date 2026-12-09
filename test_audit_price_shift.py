# test_audit_price_shift.py — the nightly audit flags a feed whose prices
# shift as a whole between two runs (median 3x up or down, or a different
# currency), and stays silent on small feeds and without a baseline.
from __future__ import annotations

import os
import tempfile
import unittest

from audit import audit_feeds as af


def row(median, count=50, currency="EUR"):
    return {"priceMedian": median, "pricedCount": count, "currency": currency}


class PriceBlockersTests(unittest.TestCase):
    def test_shift_up(self):
        self.assertEqual(af.price_blockers(row(10.0), row(30.0)),
                         ["price-shift:10.00->30.00"])

    def test_shift_down(self):
        self.assertEqual(af.price_blockers(row(120.0), row(4.99)),
                         ["price-shift:120.00->4.99"])

    def test_exactly_the_ratio_down_counts(self):
        self.assertEqual(af.price_blockers(row(45.9), row(15.3)),
                         ["price-shift:45.90->15.30"])

    def test_just_under_the_threshold(self):
        self.assertEqual(af.price_blockers(row(10.0), row(29.99)), [])
        self.assertEqual(af.price_blockers(row(10.0), row(3.34)), [])

    def test_too_few_priced_items(self):
        few = af.PRICE_SHIFT_MIN_ITEMS - 1
        self.assertEqual(af.price_blockers(row(10.0, count=few), row(100.0)), [])
        self.assertEqual(af.price_blockers(row(10.0), row(100.0, count=few)), [])

    def test_no_baseline(self):
        self.assertEqual(af.price_blockers({}, row(100.0)), [])
        self.assertEqual(af.price_blockers(af.NO_PRICES, row(100.0)), [])

    def test_currency_change(self):
        self.assertEqual(af.price_blockers(row(10.0), row(11.0, currency="PLN")),
                         ["currency-change:EUR->PLN"])

    def test_currency_change_with_shift_reports_both(self):
        self.assertEqual(af.price_blockers(row(10.0), row(43.0, currency="PLN")),
                         ["price-shift:10.00->43.00", "currency-change:EUR->PLN"])

    def test_currency_missing_on_one_side(self):
        self.assertEqual(af.price_blockers(row(10.0), row(11.0, currency=None)), [])
        self.assertEqual(af.price_blockers(row(10.0, currency=None), row(11.0)), [])


class AuditFeedPriceFieldsTests(unittest.TestCase):
    def audit(self, xml: str) -> dict:
        fd, path = tempfile.mkstemp(suffix=".xml")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(xml)
        try:
            return af.audit_feed(path)
        finally:
            os.unlink(path)

    def test_median_and_most_common_currency_over_valid_prices(self):
        result = self.audit(
            '<?xml version="1.0"?>'
            '<rss version="2.0" xmlns:g="http://base.google.com/ns/1.0"><channel>'
            "<item><g:id>1</g:id><g:price>10.00 EUR</g:price></item>"
            "<item><g:id>2</g:id><g:price>20.00 EUR</g:price></item>"
            "<item><g:id>3</g:id><g:price>30.5555 CZK</g:price></item>"
            "<item><g:id>4</g:id><g:price>1.234.567 EUR</g:price></item>"
            "<item><g:id>5</g:id></item>"
            "</channel></rss>"
        )
        self.assertEqual(result["itemCount"], 5)
        self.assertEqual(result["pricedCount"], 3)
        self.assertEqual(result["priceMedian"], 20.0)
        self.assertEqual(result["currency"], "EUR")

    def test_no_valid_price_gives_empty_fields(self):
        result = self.audit(
            '<?xml version="1.0"?>'
            '<rss version="2.0" xmlns:g="http://base.google.com/ns/1.0"><channel>'
            "<item><g:id>1</g:id><g:price>1.234.567</g:price></item>"
            "</channel></rss>"
        )
        self.assertEqual(
            {k: result[k] for k in af.NO_PRICES}, af.NO_PRICES)


if __name__ == "__main__":
    unittest.main()
