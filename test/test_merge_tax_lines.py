#!/usr/bin/env python3
"""
Regression tests for merge_tax_lines() in api/lib/process_transactions.py.

On edited orders Shopify can return, for one line item, two tax_lines with the same title (one at
0.00, one with the real amount). Both produced the same transaction_description, and
process_transactions' description-based dedup kept the last one (sometimes the 0.00), so the tax
(or its reversal on a refund) was lost. Real case: US order 7027814432839, 134.10 of tax reversal.
merge_tax_lines() sums the tax_lines that share a title; it is applied in the refund, fulfilled
and pending per-line tax loops.

Part 1: merge_tax_lines unit tests (pure function).
Part 2: get_transactions_by_order for the refund / fulfilled / pending paths, then end to end
        through process_transactions with the in-memory FakeTransactionTable.

No network and no DB: `requests.get` and `_pg_connect` are mocked by the shared fixtures of
test_orders_details_line_id.py.
"""

import copy
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import api.lib.process_transactions as pt
from api.lib.process_transactions import merge_tax_lines

# Reuse the fixtures and builders of the line id tests (store env, mocked Shopify, fake table).
import test_orders_details_line_id as base
from test_orders_details_line_id import _store_env, run_order, fake_table  # noqa: F401  (pytest fixtures)


# ---------------------------------------------------------------------------
# 1. merge_tax_lines (pure function)
# ---------------------------------------------------------------------------

def _tax(title, shop, presentment=None, shop_cur="USD", pres_cur=None, rate=0.0725):
    presentment = shop if presentment is None else presentment
    return {
        "title": title,
        "rate": rate,
        "price_set": {
            "shop_money": {"amount": f"{shop:.2f}", "currency_code": shop_cur},
            "presentment_money": {"amount": f"{presentment:.2f}", "currency_code": pres_cur or shop_cur},
        },
    }


def _amounts(tax):
    ps = tax["price_set"]
    return float(ps["shop_money"]["amount"]), float(ps["presentment_money"]["amount"])


class TestMergeTaxLines:

    def test_no_duplicates_keeps_order_and_values(self):
        taxes = [_tax("State Tax", 4.00), _tax("County Tax", 1.50), _tax("City Tax", 0.25)]

        merged = merge_tax_lines(taxes)

        assert [t["title"] for t in merged] == ["State Tax", "County Tax", "City Tax"]
        assert [_amounts(t) for t in merged] == [(4.00, 4.00), (1.50, 1.50), (0.25, 0.25)]
        assert merged == taxes

    def test_zero_plus_real_amount_gives_one_line_with_the_real_amount(self):
        merged = merge_tax_lines([_tax("California State Tax", 0.00), _tax("California State Tax", 58.86)])

        assert len(merged) == 1
        assert merged[0]["title"] == "California State Tax"
        assert _amounts(merged[0]) == (58.86, 58.86)

    def test_real_amount_then_zero_gives_the_same_result(self):
        merged = merge_tax_lines([_tax("California State Tax", 58.86), _tax("California State Tax", 0.00)])

        assert len(merged) == 1
        assert _amounts(merged[0]) == (58.86, 58.86)

    def test_shop_and_presentment_are_summed_independently(self):
        merged = merge_tax_lines([
            _tax("VAT", 0.00, 0.00, shop_cur="USD", pres_cur="EUR"),
            _tax("VAT", 10.00, 9.20, shop_cur="USD", pres_cur="EUR"),
        ])

        assert len(merged) == 1
        assert _amounts(merged[0]) == (10.00, 9.20)
        assert merged[0]["price_set"]["shop_money"]["currency_code"] == "USD"
        assert merged[0]["price_set"]["presentment_money"]["currency_code"] == "EUR"

    def test_three_way_split_is_summed(self):
        merged = merge_tax_lines([_tax("Tax", 10.10), _tax("Tax", 20.20), _tax("Tax", 30.30)])

        assert len(merged) == 1
        shop, presentment = _amounts(merged[0])
        assert shop == pytest.approx(60.60)
        assert presentment == pytest.approx(60.60)

    def test_floating_point_noise_does_not_leak_into_the_amount(self):
        merged = merge_tax_lines([_tax("Tax", 0.10), _tax("Tax", 0.20)])

        assert merged[0]["price_set"]["shop_money"]["amount"] == "0.3"  # not 0.30000000000000004

    def test_different_titles_are_kept_separate(self):
        taxes = [_tax("State Tax", 4.00), _tax("County Tax", 1.50)]

        merged = merge_tax_lines(taxes)

        assert [(t["title"], _amounts(t)) for t in merged] == [("State Tax", (4.00, 4.00)), ("County Tax", (1.50, 1.50))]

    def test_only_same_title_lines_are_merged_among_mixed_titles(self):
        merged = merge_tax_lines([
            _tax("State Tax", 0.00), _tax("County Tax", 1.50), _tax("State Tax", 4.00), _tax("County Tax", 0.50),
        ])

        assert [(t["title"], _amounts(t)[0]) for t in merged] == [("State Tax", 4.00), ("County Tax", 2.00)]

    def test_title_match_is_exact(self):
        merged = merge_tax_lines([_tax("State Tax", 1.00), _tax("state tax", 2.00)])

        assert [t["title"] for t in merged] == ["State Tax", "state tax"]

    def test_first_occurrence_currency_and_rate_are_kept(self):
        merged = merge_tax_lines([
            _tax("Tax", 1.00, shop_cur="USD", rate=0.05),
            _tax("Tax", 2.00, shop_cur="CAD", rate=0.07),
        ])

        assert merged[0]["price_set"]["shop_money"]["currency_code"] == "USD"
        assert merged[0]["rate"] == 0.05

    def test_a_zero_rate_on_the_first_occurrence_takes_the_rate_of_the_real_line(self):
        merged = merge_tax_lines([_tax("Tax", 0.00, rate=0.0), _tax("Tax", 5.00, rate=0.0725)])

        assert merged[0]["rate"] == 0.0725

    @pytest.mark.parametrize("empty", [None, []])
    def test_none_and_empty_input_return_an_empty_list(self, empty):
        assert merge_tax_lines(empty) == []

    def test_input_list_and_dicts_are_not_mutated(self):
        taxes = [_tax("Tax", 0.00), _tax("Tax", 58.86), _tax("Other", 1.00)]
        snapshot = copy.deepcopy(taxes)

        merged = merge_tax_lines(taxes)

        assert taxes == snapshot
        assert len(taxes) == 3
        assert merged[0] is not taxes[0]
        merged[0]["price_set"]["shop_money"]["amount"] = "999"  # the result does not alias the input
        assert taxes == snapshot

    def test_non_duplicate_lines_are_copies_not_aliases(self):
        taxes = [_tax("Tax", 1.00)]

        merged = merge_tax_lines(taxes)
        merged[0]["price_set"]["shop_money"]["amount"] = "999"

        assert taxes[0]["price_set"]["shop_money"]["amount"] == "1.00"

    def test_missing_presentment_money_does_not_raise_and_shop_is_summed(self):
        first = {"title": "Tax", "price_set": {"shop_money": {"amount": "0.00", "currency_code": "USD"}}}
        second = {"title": "Tax", "price_set": {"shop_money": {"amount": "7.50", "currency_code": "USD"}}}

        merged = merge_tax_lines([first, second])

        assert len(merged) == 1
        assert float(merged[0]["price_set"]["shop_money"]["amount"]) == 7.50
        assert float(merged[0]["price_set"]["presentment_money"]["amount"]) == 0.0

    def test_presentment_money_only_on_the_second_line_is_picked_up(self):
        first = {"title": "Tax", "price_set": {"shop_money": {"amount": "0.00", "currency_code": "USD"}}}
        second = _tax("Tax", 7.50, 6.90, pres_cur="EUR")

        merged = merge_tax_lines([first, second])

        assert _amounts(merged[0]) == (7.50, 6.90)
        assert merged[0]["price_set"]["presentment_money"]["currency_code"] == "EUR"

    def test_missing_price_set_does_not_raise(self):
        merged = merge_tax_lines([{"title": "Tax"}, {"title": "Tax"}])

        assert len(merged) == 1
        assert float(merged[0]["price_set"]["shop_money"]["amount"]) == 0.0

    def test_untitled_tax_lines_are_merged_together(self):
        merged = merge_tax_lines([_tax(None, 1.00), _tax(None, 2.00)])

        assert len(merged) == 1
        assert _amounts(merged[0])[0] == pytest.approx(3.00)


# ---------------------------------------------------------------------------
# 2. Call sites: refund, fulfilled and pending paths
# ---------------------------------------------------------------------------

TAX_TITLE = "California State Tax"
REFUND_DATE = base.REFUND_DATE
LINE = base.LINE_A


def _dup_line(real_amount, title=TAX_TITLE, zero_first=True, extra_taxes=()):
    """Base line A whose tax_lines are the Shopify edited-order shape: same title twice, 0.00 + real."""
    line = base._line(LINE)
    pair = [
        {"title": title, "rate": 0.0725, "price_set": base._price_set(0.00)},
        {"title": title, "rate": 0.0725, "price_set": base._price_set(real_amount)},
    ]
    if not zero_first:
        pair.reverse()
    line["tax_lines"] = pair + list(extra_taxes)
    return line


def _taxes(rows, status=None, date=None, title=None):
    out = base._by(rows, "Taxes", status, date)
    if title is not None:
        out = [r for r in out if title in r["transaction_description"]]
    return out


def _stored_refund_taxes(table):
    """Refund-side Taxes rows of the fake table (the stored `date` is a datetime, so match on the
    'Taxes: ' description prefix that only the refund path emits)."""
    return [r for r in table.rows
            if r["account_type"] == "Taxes" and r["transaction_description"].startswith(f"Taxes: {TAX_TITLE}")]


class TestRefundWithDuplicatedTaxLines:

    def _run(self, run_order, refund_line, order_line=None):
        order_line = order_line or base._line(LINE)
        order = base._order([base._fulfillment(1, [order_line])], [order_line], refund_ids=[9])
        refunds = {9: base._refund_payload(9, [(refund_line, 1, {"line_item_id": LINE})])}
        return run_order(order, refunds=refunds)

    @pytest.mark.parametrize("zero_first", [True, False])
    def test_exactly_one_taxes_row_with_the_real_reversal(self, run_order, zero_first):
        rows = self._run(run_order, _dup_line(58.86, zero_first=zero_first))

        taxes = _taxes(rows, date=REFUND_DATE, title=TAX_TITLE)
        assert len(taxes) == 1
        assert taxes[0]["shop_amount"] == pytest.approx(-58.86)
        assert taxes[0]["amount_currency"] == pytest.approx(-58.86)
        assert taxes[0]["orders_details_id"] == LINE

    def test_other_titles_on_the_same_line_are_not_swallowed(self, run_order):
        other = {"title": "Los Angeles County Tax", "rate": 0.01, "price_set": base._price_set(8.14)}
        rows = self._run(run_order, _dup_line(58.86, extra_taxes=[other]))

        taxes = _taxes(rows, date=REFUND_DATE)
        by_title = {t["transaction_description"].split(" for ")[0]: t["shop_amount"] for t in taxes}
        assert by_title == {
            f"Taxes: {TAX_TITLE}": pytest.approx(-58.86),
            "Taxes: Los Angeles County Tax": pytest.approx(-8.14),
        }

    def test_partial_quantity_refund_prorates_the_merged_amount(self, run_order):
        # 2 units sold, 1 refunded: half of the merged 58.86, not half of whichever line came last
        sold = _dup_line(58.86)
        sold["quantity"] = 2
        refund_line = copy.deepcopy(sold)
        order = base._order([base._fulfillment(1, [sold])], [sold], refund_ids=[9])
        refunds = {9: base._refund_payload(9, [(refund_line, 1, {"line_item_id": LINE})])}

        rows = run_order(order, refunds=refunds)

        taxes = _taxes(rows, date=REFUND_DATE, title=TAX_TITLE)
        assert len(taxes) == 1
        assert taxes[0]["shop_amount"] == pytest.approx(-29.43)

    def test_the_input_order_json_is_not_mutated(self, run_order):
        refund_line = _dup_line(58.86)
        snapshot = copy.deepcopy(refund_line)

        self._run(run_order, refund_line)

        assert refund_line == snapshot

    def test_end_to_end_the_stored_reversal_is_the_real_amount_not_zero(self, run_order, fake_table):
        rows = self._run(run_order, _dup_line(58.86, zero_first=False))  # real line first, 0.00 last

        stats = pt.process_transactions(rows)

        assert stats["errors"] == []
        stored = _stored_refund_taxes(fake_table)
        assert len(stored) == 1
        assert stored[0]["shop_amount"] == pytest.approx(-58.86)
        assert stored[0]["shop_amount"] != 0
        assert stored[0]["commercial_organisation"] == "US"

    def test_end_to_end_zero_last_and_zero_first_store_the_same_reversal(self, run_order, fake_table):
        stored_amounts = []
        for zero_first in (True, False):
            fake_table.rows.clear()
            pt.process_transactions(self._run(run_order, _dup_line(58.86, zero_first=zero_first)))
            stored_amounts.append(sorted(r["shop_amount"] for r in _stored_refund_taxes(fake_table)))

        assert stored_amounts[0] == stored_amounts[1] == [pytest.approx(-58.86)]

    def test_end_to_end_rerunning_the_window_is_idempotent(self, run_order, fake_table):
        rows = self._run(run_order, _dup_line(58.86))

        pt.process_transactions(rows)
        first = sorted((r["transaction_description"], r["shop_amount"]) for r in fake_table.rows)
        pt.process_transactions(rows)
        second = sorted((r["transaction_description"], r["shop_amount"]) for r in fake_table.rows)

        assert first == second
        assert len(fake_table.rows) == len(rows)


class TestFulfilledWithDuplicatedTaxLines:

    def _rows(self, run_order, zero_first=True):
        line = _dup_line(8.00, zero_first=zero_first)
        return run_order(base._order([base._fulfillment(1, [line])], [copy.deepcopy(line)]))

    @pytest.mark.parametrize("zero_first", [True, False])
    def test_one_taxes_row_with_the_real_amount(self, run_order, zero_first):
        rows = self._rows(run_order, zero_first)

        taxes = _taxes(rows, status="success")
        assert len(taxes) == 1
        assert taxes[0]["transaction_description"].startswith(f"{TAX_TITLE} for Coat")
        assert taxes[0]["shop_amount"] == pytest.approx(8.00)
        assert taxes[0]["amount_currency"] == pytest.approx(8.00)
        assert _taxes(rows, status="pending") == []

    def test_end_to_end_the_stored_tax_is_the_real_amount(self, run_order, fake_table):
        rows = self._rows(run_order, zero_first=False)

        stats = pt.process_transactions(rows)

        assert stats["errors"] == []
        stored = [r for r in fake_table.rows if r["account_type"] == "Taxes"]
        assert [r["shop_amount"] for r in stored] == [pytest.approx(8.00)]


class TestPendingWithDuplicatedTaxLines:

    def _rows(self, run_order, zero_first=True):
        line = _dup_line(8.00, zero_first=zero_first)
        return run_order(base._order([], [line]))

    @pytest.mark.parametrize("zero_first", [True, False])
    def test_one_taxes_row_with_the_real_amount(self, run_order, zero_first):
        rows = self._rows(run_order, zero_first)

        taxes = _taxes(rows, status="pending")
        assert len(taxes) == 1
        assert taxes[0]["transaction_description"].startswith(f"{TAX_TITLE} for Coat")
        assert taxes[0]["shop_amount"] == pytest.approx(8.00)
        assert taxes[0]["amount_currency"] == pytest.approx(8.00)
        assert _taxes(rows, status="success") == []

    def test_end_to_end_the_stored_tax_is_the_real_amount(self, run_order, fake_table):
        rows = self._rows(run_order, zero_first=False)

        stats = pt.process_transactions(rows)

        assert stats["errors"] == []
        stored = [r for r in fake_table.rows if r["account_type"] == "Taxes"]
        assert [r["shop_amount"] for r in stored] == [pytest.approx(8.00)]
        assert stored[0]["status"] == "pending"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
