#!/usr/bin/env python3
"""
Unit tests for the partial-fulfillment proration of discounts and taxes in
api/lib/process_transactions.py.

Regression: Shopify REST `fulfillments[].line_items[]` repeat the FULL order
line's `discount_allocations` and `tax_lines` (amounts for the whole ordered
quantity) while `quantity` is the quantity of that fulfillment. US order #20020
(line qty 2, price 1490.00, discount 1192.00, taxes 107.28 + 8.94) shipped in
two fulfillments of qty 1 booked the discount and the taxes twice.

No network and no DB: `requests.get` and the DB-backed helpers are mocked.
"""

import os
import sys
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import api.lib.process_transactions as pt
from api.lib.process_transactions import prorate_line_amount, get_transactions_by_order


ORDER_ID = "20020"
LINE_ID = 111          # qty 2 line (the one from order #20020)
OTHER_LINE_ID = 222    # qty 1 line


@pytest.fixture(autouse=True)
def _store_env(monkeypatch):
    # Store context comes from env; get_transactions_by_order reads it at call time.
    monkeypatch.setenv("COMMERCIAL_ORGANISATION", "US")
    monkeypatch.setenv("SHOPIFY_STORE_DOMAIN", "test-us.myshopify.com")
    monkeypatch.setenv("SHOPIFY_ACCESS_TOKEN", "dummy-token")


# ---------------------------------------------------------------------------
# 1. prorate_line_amount
# ---------------------------------------------------------------------------

def _split(total, line_qty, chunks):
    """Ship `chunks` (list of quantities summing to line_qty) in order."""
    parts, before = [], 0
    for q in chunks:
        parts.append(prorate_line_amount(total, before, q, line_qty))
        before += q
    return parts


def _dsum(values):
    return sum(Decimal(str(v)) for v in values)


class TestProrateLineAmount:

    def test_full_quantity_returns_total(self):
        assert prorate_line_amount(1192.00, 0, 2, 2) == 1192.00

    def test_single_unit_line_returns_total(self):
        assert prorate_line_amount(107.28, 0, 1, 1) == 107.28

    def test_discount_1192_over_two_units(self):
        parts = _split(1192.00, 2, [1, 1])
        assert parts == [596.00, 596.00]

    def test_taxes_of_order_20020_over_two_units(self):
        assert _split(107.28, 2, [1, 1]) == [53.64, 53.64]
        assert _split(8.94, 2, [1, 1]) == [4.47, 4.47]

    @pytest.mark.parametrize("total", [0.01, 0.02, 0.03, 8.94, 99.99, 100.01, 107.28, 1192.00])
    @pytest.mark.parametrize("line_qty", [2, 3, 5, 7])
    def test_one_unit_at_a_time_sums_exactly_to_total(self, total, line_qty):
        parts = _split(total, line_qty, [1] * line_qty)
        assert _dsum(parts) == Decimal(str(total))
        # no part is negative and none strays more than a cent from the fair share
        for p in parts:
            assert p >= 0
            assert abs(Decimal(str(p)) - Decimal(str(total)) / line_qty) <= Decimal("0.01")

    @pytest.mark.parametrize("total", [0.01, 100.01])
    @pytest.mark.parametrize("chunks", [[1, 2], [2, 1], [1, 1, 1]])
    def test_uneven_chunks_sum_exactly_to_total(self, total, chunks):
        parts = _split(total, 3, chunks)
        assert _dsum(parts) == Decimal(str(total))

    def test_odd_cent_over_two_units_is_not_lost_or_duplicated(self):
        parts = _split(0.01, 2, [1, 1])
        assert _dsum(parts) == Decimal("0.01")
        assert sorted(parts) == [0.0, 0.01]

    def test_100_01_over_two_units(self):
        parts = _split(100.01, 2, [1, 1])
        assert _dsum(parts) == Decimal("100.01")
        assert parts == [50.01, 50.0]  # ROUND_HALF_UP on the cumulative amount

    def test_line_qty_zero_returns_total(self):
        assert prorate_line_amount(42.50, 0, 1, 0) == 42.50

    def test_negative_line_qty_returns_total(self):
        assert prorate_line_amount(42.50, 0, 1, -1) == 42.50

    def test_qty_this_not_below_line_qty_returns_total(self):
        assert prorate_line_amount(42.50, 0, 3, 2) == 42.50

    def test_zero_total(self):
        assert _split(0.0, 2, [1, 1]) == [0.0, 0.0]


# ---------------------------------------------------------------------------
# 2. get_transactions_by_order end-to-end (requests mocked)
# ---------------------------------------------------------------------------

def _money(amount, cur="USD"):
    return {"amount": f"{amount:.2f}", "currency_code": cur}


def _price_set(shop, presentment=None, shop_cur="USD", pres_cur="USD"):
    return {
        "shop_money": _money(shop, shop_cur),
        "presentment_money": _money(shop if presentment is None else presentment, pres_cur),
    }


def _fulfillment_line(line_id, product_id, variant_id, qty, price, discounts, taxes, name):
    """A fulfillment line item: repeats the FULL order line discounts/taxes."""
    return {
        "id": line_id,
        "product_id": product_id,
        "variant_id": variant_id,
        "quantity": qty,
        "name": name,
        "price_set": _price_set(price),
        "discount_allocations": [
            {"amount_set": _price_set(d_shop, d_pres, pres_cur=cur), "discount_application_index": i}
            for i, (d_shop, d_pres, cur) in enumerate(discounts)
        ],
        "tax_lines": [
            {"title": title, "price_set": _price_set(t_shop, t_pres, pres_cur=cur)}
            for (title, t_shop, t_pres, cur) in taxes
        ],
    }


def _order_line(line_id, product_id, variant_id, qty, price, name):
    """Order line_items entry: only id/quantity matter for proration."""
    return {
        "id": line_id,
        "product_id": product_id,
        "variant_id": variant_id,
        "quantity": qty,
        "name": name,
        "price_set": _price_set(price),
        "discount_allocations": [],
        "tax_lines": [],
    }


def _fulfillment(f_id, status, created_at, lines, location_id=900):
    return {
        "id": f_id,
        "status": status,
        "created_at": created_at,
        "location_id": location_id,
        "line_items": lines,
    }


def _big_line(qty_this, discounts=None, taxes=None):
    """Line 111 as it appears inside a fulfillment of `qty_this` units."""
    if discounts is None:
        discounts = [(1192.00, 1192.00, "USD")]
    if taxes is None:
        taxes = [("State tax", 107.28, 107.28, "USD"), ("City tax", 8.94, 8.94, "USD")]
    return _fulfillment_line(LINE_ID, 1, 10, qty_this, 1490.00, discounts, taxes, "Coat")


def _order_json(fulfillments, order_lines, taxes_included=False):
    return {
        "order": {
            "id": int(ORDER_ID),
            "created_at": "2026-10-01T09:00:00-04:00",
            "source_name": "web",
            "customer": {"id": 5},
            "taxes_included": taxes_included,
            "line_items": order_lines,
            "fulfillments": fulfillments,
            "refunds": [],
            "shipping_lines": [],
        }
    }


TX_JSON = {
    "transactions": [
        {
            "id": 1,
            "status": "success",
            "kind": "capture",
            "amount": "2000.00",
            "currency": "USD",
            "gateway": "shopify_payments",
            "created_at": "2026-10-01T09:05:00-04:00",
            "payment_details": {"payment_method_name": "visa"},
        }
    ]
}


@pytest.fixture
def run_order(monkeypatch):
    """Returns a callable that runs get_transactions_by_order on a given order JSON."""

    def _run(order_json, tx_json=TX_JSON, refunds=None):
        """`refunds`: {refund_id: payload or int HTTP status} served on /refunds/{id}.json."""
        refunds = refunds or {}

        def fake_get(url, *args, **kwargs):
            resp = MagicMock()
            resp.ok = True
            resp.status_code = 200
            resp.raise_for_status.return_value = None
            if url.endswith("/transactions.json"):
                resp.json.return_value = tx_json
            elif url.endswith(f"/orders/{ORDER_ID}.json"):
                resp.json.return_value = order_json
            elif "/refunds/" in url:
                payload = refunds[int(url.rsplit("/", 1)[1].split(".")[0])]
                if isinstance(payload, int):  # simulated Shopify error (4xx / 429)
                    resp.ok = False
                    resp.status_code = payload
                    resp.text = "error"
                else:
                    resp.json.return_value = payload
            else:
                raise AssertionError(f"Unexpected URL called: {url}")
            return resp

        get_mock = MagicMock(side_effect=fake_get)
        monkeypatch.setattr(pt.requests, "get", get_mock)
        monkeypatch.setattr(pt, "get_orders_details_id", lambda *a, **k: 4242)
        monkeypatch.setattr(pt, "calculate_cogs_values", lambda product_id, variant_id, qty, acct: (100.0, 100.0 * qty))
        monkeypatch.setattr(pt, "check_return_check", lambda *a, **k: False)

        rows = get_transactions_by_order(ORDER_ID)
        for call in get_mock.call_args_list:
            assert "test-us.myshopify.com" in call.args[0]  # store isolation: only the env store is queried
        return rows

    return _run


def _rows(rows, account_type, line_product_id=None):
    out = [r for r in rows if r["account_type"] == account_type]
    if line_product_id is not None:
        out = [r for r in out if r["product_id"] == line_product_id]
    return out


def _total(rows, key="shop_amount"):
    return _dsum(round(r[key], 2) for r in rows)


class TestPartialFulfillmentProration:

    def _two_unit_order(self, taxes_included=False, with_cancelled=True):
        fulfillments = [
            _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(1)]),
        ]
        if with_cancelled:
            # a cancelled fulfillment repeats the same line: must not consume quantity
            fulfillments.append(
                _fulfillment(2, "cancelled", "2026-10-03T10:00:00-04:00", [_big_line(1)])
            )
        fulfillments.append(
            _fulfillment(3, "success", "2026-10-04T10:00:00-04:00", [_big_line(1)])
        )
        return _order_json(
            fulfillments,
            [_order_line(LINE_ID, 1, 10, 2, 1490.00, "Coat")],
            taxes_included=taxes_included,
        )

    def test_discount_is_booked_once_across_two_fulfillments(self, run_order):
        rows = run_order(self._two_unit_order())
        discounts = _rows(rows, "Discounts")

        assert len(discounts) == 2  # one per successful fulfillment, cancelled one ignored
        assert [r["shop_amount"] for r in discounts] == [-596.00, -596.00]
        assert [r["amount_currency"] for r in discounts] == [-596.00, -596.00]
        assert _total(discounts) == Decimal("-1192.00")

    def test_taxes_are_booked_once_across_two_fulfillments(self, run_order):
        rows = run_order(self._two_unit_order())
        taxes = _rows(rows, "Taxes")

        assert len(taxes) == 4  # 2 tax lines x 2 successful fulfillments
        assert _total(taxes) == Decimal("116.22")
        assert _total(taxes, "amount_currency") == Decimal("116.22")
        by_title = {}
        for r in taxes:
            title = "State" if r["transaction_description"].startswith("State") else "City"
            by_title.setdefault(title, []).append(r["shop_amount"])
        assert by_title == {"State": [53.64, 53.64], "City": [4.47, 4.47]}

    def test_cancelled_fulfillment_is_ignored(self, run_order):
        with_cancelled = run_order(self._two_unit_order(with_cancelled=True))
        without_cancelled = run_order(self._two_unit_order(with_cancelled=False))

        def key(rows):
            return sorted(
                (r["account_type"], r["transaction_description"], r["shop_amount"], r["status"])
                for r in rows
            )

        assert key(with_cancelled) == key(without_cancelled)
        assert all(r["status"] != "cancelled" for r in with_cancelled)

    def test_cancelled_fulfillment_before_success_does_not_consume_quantity(self, run_order):
        # Cancelled first, then two successes: the first success must still be qty_before=0
        order = _order_json(
            [
                _fulfillment(1, "cancelled", "2026-10-02T10:00:00-04:00", [_big_line(1)]),
                _fulfillment(2, "success", "2026-10-03T10:00:00-04:00", [_big_line(1)]),
                _fulfillment(3, "success", "2026-10-04T10:00:00-04:00", [_big_line(1)]),
            ],
            [_order_line(LINE_ID, 1, 10, 2, 1490.00, "Coat")],
        )
        rows = run_order(order)
        assert _total(_rows(rows, "Discounts")) == Decimal("-1192.00")
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")

    def test_sales_gross_unchanged_by_proration_when_taxes_excluded(self, run_order):
        rows = run_order(self._two_unit_order())
        sales = _rows(rows, "Sales")

        assert len(sales) == 2
        assert [r["shop_amount"] for r in sales] == [1490.00, 1490.00]
        assert [r["quantity"] for r in sales] == [1, 1]
        assert all(r["status"] == "success" for r in sales)

    def test_no_pending_duplicate_for_fully_fulfilled_line(self, run_order):
        rows = run_order(self._two_unit_order())
        assert [r for r in rows if r["status"] == "pending"] == []

    def test_taxes_included_sales_gross_uses_prorated_tax(self, run_order):
        rows = run_order(self._two_unit_order(taxes_included=True))
        sales = _rows(rows, "Sales")

        # each fulfillment: 1490.00 - (53.64 + 4.47) = 1431.89 (NOT 1490.00 - 116.22 = 1373.78)
        assert len(sales) == 2
        for r in sales:
            assert r["shop_amount"] == pytest.approx(1431.89, abs=1e-6)
            assert r["amount_currency"] == pytest.approx(1431.89, abs=1e-6)
        # Gross HT over the whole line = 2 x 1490.00 - 116.22 taxes exactly once
        assert sum(r["shop_amount"] for r in sales) == pytest.approx(2 * 1490.00 - 116.22, abs=1e-6)

    def test_single_fulfillment_with_full_quantity_books_everything_once(self, run_order):
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(2)])],
            [_order_line(LINE_ID, 1, 10, 2, 1490.00, "Coat")],
        )
        rows = run_order(order)
        discounts = _rows(rows, "Discounts")
        assert [r["shop_amount"] for r in discounts] == [-1192.00]
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")
        assert [r["shop_amount"] for r in _rows(rows, "Sales")] == [2980.00]

    def test_qty_one_line_is_unchanged(self, run_order):
        other = _fulfillment_line(
            OTHER_LINE_ID, 2, 20, 1, 100.00,
            discounts=[(10.00, 10.00, "USD")],
            taxes=[("State tax", 8.00, 8.00, "USD")],
            name="Scarf",
        )
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [other])],
            [_order_line(OTHER_LINE_ID, 2, 20, 1, 100.00, "Scarf")],
        )
        rows = run_order(order)

        assert [r["shop_amount"] for r in _rows(rows, "Discounts")] == [-10.00]
        assert [r["shop_amount"] for r in _rows(rows, "Taxes")] == [8.00]
        assert [r["shop_amount"] for r in _rows(rows, "Sales")] == [100.00]

    def test_qty_one_line_taxes_included_unchanged(self, run_order):
        other = _fulfillment_line(
            OTHER_LINE_ID, 2, 20, 1, 100.00,
            discounts=[], taxes=[("VAT", 20.00, 20.00, "USD")], name="Scarf",
        )
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [other])],
            [_order_line(OTHER_LINE_ID, 2, 20, 1, 100.00, "Scarf")],
            taxes_included=True,
        )
        rows = run_order(order)
        assert [r["shop_amount"] for r in _rows(rows, "Taxes")] == [20.00]
        assert [r["shop_amount"] for r in _rows(rows, "Sales")] == [80.00]

    def test_mixed_order_prorates_each_line_independently(self, run_order):
        """Qty-2 line split in two + qty-1 line: proration is keyed by line item id."""
        other = _fulfillment_line(
            OTHER_LINE_ID, 2, 20, 1, 100.00,
            discounts=[(10.00, 10.00, "USD")],
            taxes=[("State tax", 8.00, 8.00, "USD")],
            name="Scarf",
        )
        order = _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(1), other]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [_big_line(1)]),
            ],
            [
                _order_line(LINE_ID, 1, 10, 2, 1490.00, "Coat"),
                _order_line(OTHER_LINE_ID, 2, 20, 1, 100.00, "Scarf"),
            ],
        )
        rows = run_order(order)

        assert _total(_rows(rows, "Discounts", 1)) == Decimal("-1192.00")
        assert _total(_rows(rows, "Taxes", 1)) == Decimal("116.22")
        assert [r["shop_amount"] for r in _rows(rows, "Discounts", 2)] == [-10.00]
        assert [r["shop_amount"] for r in _rows(rows, "Taxes", 2)] == [8.00]

    def test_shop_and_presentment_amounts_are_both_prorated(self, run_order):
        """Presentment (EUR) amounts differ from shop (USD) amounts and are prorated separately."""
        big = _big_line(
            1,
            discounts=[(1192.00, 1000.01, "EUR")],
            taxes=[("VAT", 107.28, 90.01, "EUR")],
        )
        big2 = _big_line(
            1,
            discounts=[(1192.00, 1000.01, "EUR")],
            taxes=[("VAT", 107.28, 90.01, "EUR")],
        )
        order = _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [big]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [big2]),
            ],
            [_order_line(LINE_ID, 1, 10, 2, 1490.00, "Coat")],
        )
        rows = run_order(order)
        discounts = _rows(rows, "Discounts")
        taxes = _rows(rows, "Taxes")

        assert _total(discounts, "shop_amount") == Decimal("-1192.00")
        assert _total(discounts, "amount_currency") == Decimal("-1000.01")  # odd cent not duplicated
        assert _total(taxes, "shop_amount") == Decimal("107.28")
        assert _total(taxes, "amount_currency") == Decimal("90.01")
        assert {r["transaction_currency"] for r in discounts} == {"EUR"}
        # exchange rate of each row is derived from its prorated amounts (never 0 / NaN)
        for r in discounts + taxes:
            assert r["exchange_rate"] > 0

    @pytest.mark.parametrize("with_cancelled_between", [False, True])
    def test_odd_cent_amounts_use_cumulative_rounding_across_fulfillments(self, run_order, with_cancelled_between):
        """
        Equal splits (596 + 596) hide a missing quantity accumulator. With an odd cent the
        first fulfillment gets the extra cent and the second must get the remainder:
        a wrong qty_before (never accumulated, or consumed by a cancelled fulfillment)
        would book 50.01 twice (sum 100.02).
        """
        odd = dict(discounts=[(100.01, 100.01, "USD")], taxes=[("State tax", 0.01, 0.01, "USD")])
        fulfillments = [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(1, **odd)])]
        if with_cancelled_between:
            fulfillments.append(
                _fulfillment(2, "cancelled", "2026-10-03T10:00:00-04:00", [_big_line(1, **odd)])
            )
        fulfillments.append(
            _fulfillment(3, "success", "2026-10-04T10:00:00-04:00", [_big_line(1, **odd)])
        )
        order = _order_json(fulfillments, [_order_line(LINE_ID, 1, 10, 2, 1490.00, "Coat")])
        rows = run_order(order)

        discounts = _rows(rows, "Discounts")
        taxes = _rows(rows, "Taxes")
        assert [r["shop_amount"] for r in discounts] == [-50.01, -50.00]
        assert _total(discounts) == Decimal("-100.01")
        assert [r["shop_amount"] for r in taxes] == [0.01, 0.0]
        assert _total(taxes) == Decimal("0.01")

    def test_fulfillment_line_unknown_to_order_falls_back_to_full_amounts(self, run_order):
        """If the fulfillment line id is not in order.line_items, nothing is prorated."""
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(1)])],
            [],  # no matching order line
        )
        rows = run_order(order)
        assert [r["shop_amount"] for r in _rows(rows, "Discounts")] == [-1192.00]
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")

    def test_rerun_is_idempotent(self, run_order):
        """Same order JSON twice produces identical rows (state is per call, not module-global)."""
        order = self._two_unit_order()
        first = run_order(order)
        second = run_order(order)
        assert first == second



# ---------------------------------------------------------------------------
# 3. prorate_line_amount: zero-decimal currencies, over-shipment cap
# ---------------------------------------------------------------------------

class TestProrateZeroDecimalCurrencies:

    def test_jpy_1001_over_two_units_is_501_plus_500(self):
        first = prorate_line_amount(1001, 0, 1, 2, "JPY")
        second = prorate_line_amount(1001, 1, 1, 2, "JPY")
        assert (first, second) == (501.0, 500.0)
        assert first == int(first) and second == int(second)  # whole yen, no fraction
        assert first + second == 1001

    def test_jpy_is_case_insensitive(self):
        assert prorate_line_amount(1001, 0, 1, 2, "jpy") == 501.0

    def test_usd_is_unchanged_by_the_currency_argument(self):
        for cur in ("USD", None, ""):
            assert prorate_line_amount(100.01, 0, 1, 2, cur) == 50.01
            assert prorate_line_amount(100.01, 1, 1, 2, cur) == 50.0
        # without currency argument at all (backwards compatible call)
        assert prorate_line_amount(100.01, 0, 1, 2) == 50.01

    def test_usd_keeps_cents_where_jpy_would_round_to_units(self):
        # same numbers, different currency: 0.01 granularity vs whole units
        assert prorate_line_amount(1001.01, 0, 1, 2, "USD") == 500.51
        assert prorate_line_amount(1001.01, 0, 1, 2, "JPY") == 501.0

    @pytest.mark.parametrize("currency", sorted(pt.ZERO_DECIMAL_CURRENCIES))
    def test_every_zero_decimal_currency_rounds_to_whole_units(self, currency):
        parts = _split_cur(1000, 3, [1, 1, 1], currency)
        assert all(float(p).is_integer() for p in parts)
        assert _dsum(parts) == Decimal("1000")
        assert parts == [333.0, 334.0, 333.0]

    def test_zero_decimal_set_contains_the_expected_currencies(self):
        assert {"JPY", "KRW"} <= pt.ZERO_DECIMAL_CURRENCIES
        assert "USD" not in pt.ZERO_DECIMAL_CURRENCIES
        assert "EUR" not in pt.ZERO_DECIMAL_CURRENCIES


def _split_cur(total, line_qty, chunks, currency):
    parts, before = [], 0
    for q in chunks:
        parts.append(prorate_line_amount(total, before, q, line_qty, currency))
        before += q
    return parts


class TestProrateEarlyReturnAndOverShipment:

    def test_early_return_only_when_nothing_shipped_before(self):
        assert prorate_line_amount(100, 0, 2, 2) == 100
        # qty_this >= line_qty but a unit was already shipped: NOT the whole amount
        assert prorate_line_amount(100, 1, 2, 2) == 50.00

    def test_over_shipment_is_capped_to_line_quantity(self):
        # (qty_before + qty_this) clamped to line_qty: 1 unit left => half of the total
        assert prorate_line_amount(100.00, 1, 2, 2) == 50.00
        assert prorate_line_amount(100.00, 1, 5, 2) == 50.00

    def test_fully_consumed_line_yields_zero(self):
        assert prorate_line_amount(100.00, 2, 1, 2) == 0.0
        assert prorate_line_amount(100.00, 3, 1, 2) == 0.0

    @pytest.mark.parametrize("total", [100.00, 100.01, 107.28, 0.01])
    @pytest.mark.parametrize("chunks", [[1, 2], [2, 2], [1, 1, 1], [1, 1, 5], [3, 3]])
    def test_over_shipped_sum_never_exceeds_total(self, total, chunks):
        parts = _split(total, 2, chunks)
        assert all(p >= 0 for p in parts)
        assert _dsum(parts) == Decimal(str(total))  # exactly the total, never more

    def test_over_shipment_is_capped_for_zero_decimal_currency(self):
        assert prorate_line_amount(1001, 1, 5, 2, "JPY") == 500.0
        parts = _split_cur(1001, 2, [1, 1, 1], "JPY")
        assert _dsum(parts) == Decimal("1001")


# ---------------------------------------------------------------------------
# 4. Unshipped remainder (section 3.a.2) keyed by order line id
# ---------------------------------------------------------------------------

def _line(line_id, product_id, variant_id, qty, price, discounts, taxes, name):
    """Order line item (carries the FULL discount/tax lines, as Shopify's order JSON does)."""
    return _fulfillment_line(line_id, product_id, variant_id, qty, price, discounts, taxes, name)


def _coat_order_line(qty=2):
    return _big_line(qty)


def _pending(rows, account_type=None):
    out = [r for r in rows if r["status"] == "pending"]
    if account_type:
        out = [r for r in out if r["account_type"] == account_type]
    return out


def _success(rows, account_type=None):
    out = [r for r in rows if r["status"] == "success"]
    if account_type:
        out = [r for r in out if r["account_type"] == account_type]
    return out


class TestUnshippedRemainder:

    def _partial(self, taxes_included=False, **odd):
        """Qty-2 coat, one unit shipped, one unit still unshipped."""
        return _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(1, **odd)])],
            [_big_line(2, **odd)],
            taxes_included=taxes_included,
        )

    def test_partially_shipped_line_books_success_and_pending_sets(self, run_order):
        rows = run_order(self._partial())

        # shipped unit
        assert [r["shop_amount"] for r in _success(rows, "Discounts")] == [-596.00]
        assert [r["shop_amount"] for r in _success(rows, "Sales")] == [1490.00]
        # unshipped unit: same amounts, pending
        pd = _pending(rows, "Discounts")
        ps = _pending(rows, "Sales")
        pt_ = _pending(rows, "Taxes")
        assert [r["shop_amount"] for r in pd] == [-596.00]
        assert [r["amount_currency"] for r in pd] == [-596.00]
        assert [r["shop_amount"] for r in ps] == [1490.00]
        assert [r["quantity"] for r in ps] == [1]
        assert sorted(r["shop_amount"] for r in pt_) == [4.47, 53.64]
        for r in pd + ps + pt_:
            assert "unfulfilled" in r["transaction_description"]
            assert r["transaction_description"].endswith("(qty: 1, unfulfilled)")

        # the shipped rows keep the plain description (distinct from the pending ones)
        for r in _success(rows):
            if r["account_type"] in ("Discounts", "Taxes", "Sales"):
                assert "unfulfilled" not in r["transaction_description"]

        # whole line booked exactly once
        assert _total(_rows(rows, "Discounts")) == Decimal("-1192.00")
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")
        assert _total(_rows(rows, "Sales")) == Decimal("2980.00")

    def test_pending_rows_do_not_collide_with_shipped_rows_on_description(self, run_order):
        """The sync de-duplicates on (order, type, description, ...): shipped vs pending must differ."""
        rows = run_order(self._partial())
        for acct in ("Discounts", "Taxes", "Sales"):
            descs = [r["transaction_description"] for r in _rows(rows, acct)]
            assert len(descs) == len(set(descs)), (acct, descs)

    def test_odd_cent_split_between_shipped_and_pending(self, run_order):
        rows = run_order(
            self._partial(discounts=[(100.01, 100.01, "USD")], taxes=[("State tax", 0.01, 0.01, "USD")])
        )
        assert [r["shop_amount"] for r in _success(rows, "Discounts")] == [-50.01]
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-50.00]
        assert [r["shop_amount"] for r in _success(rows, "Taxes")] == [0.01]
        assert [r["shop_amount"] for r in _pending(rows, "Taxes")] == [0.0]
        assert _total(_rows(rows, "Discounts")) == Decimal("-100.01")
        assert _total(_rows(rows, "Taxes")) == Decimal("0.01")

    def test_pending_remainder_uses_remaining_quantity_for_three_unit_line(self, run_order):
        """Qty 3, 1 shipped (+ a cancelled one that must not count): pending carries 2 units."""
        disc = [(100.00, 100.00, "USD")]
        tax = [("State tax", 9.00, 9.00, "USD")]

        def big3(q):
            return _fulfillment_line(LINE_ID, 1, 10, q, 50.00, disc, tax, "Coat")

        order = _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [big3(1)]),
                _fulfillment(2, "cancelled", "2026-10-03T10:00:00-04:00", [big3(1)]),
            ],
            [big3(3)],
        )
        rows = run_order(order)

        assert [r["shop_amount"] for r in _success(rows, "Discounts")] == [-33.33]
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-66.67]
        ps = _pending(rows, "Sales")
        assert [r["quantity"] for r in ps] == [2]
        assert [r["shop_amount"] for r in ps] == [100.00]  # 50.00 x 2 remaining units
        assert [r["amount_currency"] for r in ps] == [100.00]
        assert ps[0]["cogs_total"] == 200.0  # COGS computed for the remaining quantity (2 x 100)
        assert ps[0]["transaction_description"].endswith("(qty: 2, unfulfilled)")
        assert _total(_rows(rows, "Discounts")) == Decimal("-100.00")
        assert _total(_rows(rows, "Taxes")) == Decimal("9.00")

    def test_fully_unshipped_two_unit_line_books_unit_price_times_quantity(self, run_order):
        """Regression: the unshipped step used to book the unit price once for a qty-2 line."""
        order = _order_json([], [_big_line(2)])
        rows = run_order(order)

        assert {r["status"] for r in rows if r["account_type"] in ("Sales", "Discounts", "Taxes")} == {"pending"}
        ps = _rows(rows, "Sales")
        assert [r["shop_amount"] for r in ps] == [2980.00]  # 2 x 1490.00
        assert [r["amount_currency"] for r in ps] == [2980.00]
        assert [r["quantity"] for r in ps] == [2]
        assert ps[0]["cogs_total"] == 200.0
        assert [r["shop_amount"] for r in _rows(rows, "Discounts")] == [-1192.00]  # full discount
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")  # full taxes
        # Pending rows ALWAYS carry the "unfulfilled" suffix, also for a fully unshipped line
        # (otherwise they collide with a shipped twin line of the same name in process_transactions).
        for r in _rows(rows, "Sales") + _rows(rows, "Discounts") + _rows(rows, "Taxes"):
            assert r["transaction_description"].endswith("(qty: 2, unfulfilled)")

    def test_fully_unshipped_line_with_only_a_cancelled_fulfillment(self, run_order):
        order = _order_json(
            [_fulfillment(1, "cancelled", "2026-10-02T10:00:00-04:00", [_big_line(2)])],
            [_big_line(2)],
        )
        rows = run_order(order)
        assert [r["shop_amount"] for r in _rows(rows, "Sales")] == [2980.00]
        assert [r["shop_amount"] for r in _rows(rows, "Discounts")] == [-1192.00]
        assert all(r["status"] == "pending" for r in _rows(rows, "Sales"))
        # a cancelled fulfillment ships nothing: the pending row is still labelled unfulfilled
        assert all(
            r["transaction_description"].endswith("(qty: 2, unfulfilled)") for r in _rows(rows, "Sales")
        )

    def test_taxes_included_on_partially_shipped_line(self, run_order):
        rows = run_order(self._partial(taxes_included=True))
        # each unit: 1490.00 - (53.64 + 4.47) = 1431.89 (shipped and pending alike)
        assert [r["shop_amount"] for r in _success(rows, "Sales")] == pytest.approx([1431.89])
        ps = _pending(rows, "Sales")
        assert [r["shop_amount"] for r in ps] == pytest.approx([1431.89])
        assert [r["amount_currency"] for r in ps] == pytest.approx([1431.89])
        assert sum(r["shop_amount"] for r in _rows(rows, "Sales")) == pytest.approx(2 * 1490.00 - 116.22)

    def test_two_order_lines_same_variant_one_shipped_one_not(self, run_order):
        """Regression: keyed by (product_id, variant_id) the unshipped twin line was skipped."""
        a = _fulfillment_line(111, 1, 10, 1, 100.00, [(10.00, 10.00, "USD")], [("State tax", 8.00, 8.00, "USD")], "Coat")
        b = _fulfillment_line(333, 1, 10, 1, 100.00, [(10.00, 10.00, "USD")], [("State tax", 8.00, 8.00, "USD")], "Coat")
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [a])],
            [a, b],
        )
        rows = run_order(order)

        assert len(_success(rows, "Sales")) == 1
        ps = _pending(rows, "Sales")
        assert len(ps) == 1 and ps[0]["shop_amount"] == 100.00 and ps[0]["quantity"] == 1
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-10.00]
        assert [r["shop_amount"] for r in _pending(rows, "Taxes")] == [8.00]
        # twin lines (same name on 2 order lines) carry their order line id after the quantity label;
        # the unshipped twin is still labelled "unfulfilled" even though it is fully unshipped
        assert ps[0]["transaction_description"] == "Coat Gross HT (qty: 1, unfulfilled) [line 333]"
        shipped = _success(rows, "Sales")[0]
        assert shipped["transaction_description"] == "Coat Gross HT (qty: 1) [line 111]"
        # discount and tax rows of each twin carry the id of THEIR line too
        assert [r["transaction_description"] for r in _pending(rows, "Discounts")] == [
            "Discount index 0 for Coat (qty: 1, unfulfilled) [line 333]"]
        assert [r["transaction_description"] for r in _success(rows, "Discounts")] == [
            "Discount index 0 for Coat (qty: 1) [line 111]"]
        assert [r["transaction_description"] for r in _pending(rows, "Taxes")] == [
            "State tax for Coat (qty: 1, unfulfilled) [line 333]"]
        assert [r["transaction_description"] for r in _success(rows, "Taxes")] == [
            "State tax for Coat (qty: 1) [line 111]"]

    def test_two_custom_lines_without_product_or_variant_one_shipped(self, run_order):
        """Regression: all custom lines share the key (None, None); the unshipped one was dropped."""
        a = _fulfillment_line(501, None, None, 1, 30.00, [], [], "Custom engraving")
        b = _fulfillment_line(502, None, None, 1, 45.00, [(5.00, 5.00, "USD")], [], "Custom monogram")
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [a])],
            [a, b],
        )
        rows = run_order(order)

        assert [r["shop_amount"] for r in _success(rows, "Sales")] == [30.00]
        ps = _pending(rows, "Sales")
        assert [r["shop_amount"] for r in ps] == [45.00]
        assert ps[0]["transaction_description"].startswith("Custom monogram")
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-5.00]

    def test_fully_shipped_order_20020_shape_has_no_pending_rows(self, run_order):
        """Real #20020: qty 2 shipped in 2 fulfillments (one cancelled in between) -> no pending."""
        rows = run_order(self._two_unit_order_20020())
        assert _pending(rows) == []
        assert not any("unfulfilled" in r["transaction_description"] for r in rows)
        assert len(_rows(rows, "Sales")) == 2
        assert _total(_rows(rows, "Discounts")) == Decimal("-1192.00")
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")

    @staticmethod
    def _two_unit_order_20020():
        return _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(1)]),
                _fulfillment(2, "cancelled", "2026-10-03T10:00:00-04:00", [_big_line(1)]),
                _fulfillment(3, "success", "2026-10-04T10:00:00-04:00", [_big_line(1)]),
            ],
            [_big_line(2)],
        )

    def test_over_shipped_line_is_skipped_not_booked_negative(self, run_order):
        """Shipped quantity above the ordered quantity => remaining <= 0 => no pending rows."""
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(3)])],
            [_big_line(2)],
        )
        rows = run_order(order)
        assert _pending(rows) == []

    def test_other_line_pending_while_first_line_fully_shipped(self, run_order):
        scarf = _fulfillment_line(OTHER_LINE_ID, 2, 20, 1, 100.00, [(10.00, 10.00, "USD")], [], "Scarf")
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_big_line(2)])],
            [_big_line(2), scarf],
        )
        rows = run_order(order)
        assert {r["product_id"] for r in _pending(rows)} == {2}
        assert [r["shop_amount"] for r in _pending(rows, "Sales")] == [100.00]
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-10.00]
        # shipped coat is untouched
        assert _total(_rows(rows, "Discounts", 1)) == Decimal("-1192.00")

    def test_partial_order_rerun_is_idempotent(self, run_order):
        order = self._partial()
        assert run_order(order) == run_order(order)


# ---------------------------------------------------------------------------
# 5. Own exchange rates for discount / tax rows
# ---------------------------------------------------------------------------

def _eur_line(line_qty_this, price_shop=1490.00, price_pres=1250.00):
    """Line priced 1490.00 USD / 1250.00 EUR; discount 1192 USD / 1100 EUR; taxes incl. a tiny one."""
    li = _fulfillment_line(
        LINE_ID, 1, 10, line_qty_this, price_shop,
        discounts=[(1192.00, 1100.00, "EUR")],  # rate differs from the price rate on purpose
        taxes=[("VAT", 0.03, 0.02, "EUR"), ("Tiny tax", 0.01, 0.01, "EUR")],  # tiny tax last on purpose
        name="Coat",
    )
    li["price_set"] = _price_set(price_shop, price_pres, pres_cur="EUR")
    return li


class TestOwnExchangeRates:

    PRICE_RATE = 1250.00 / 1490.00
    DISC_RATE = 1100.00 / 1192.00

    def _order(self):
        return _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_eur_line(1)]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [_eur_line(1)]),
            ],
            [_eur_line(2)],
        )

    def test_sales_gross_keeps_price_based_rate(self, run_order):
        rows = run_order(self._order())
        sales = _rows(rows, "Sales")
        assert len(sales) == 2
        for r in sales:
            assert r["exchange_rate"] == pytest.approx(self.PRICE_RATE)
            assert r["exchange_rate"] != 1.0
            assert r["transaction_currency"] == "EUR"

    def test_discount_rows_use_rate_of_the_full_discount(self, run_order):
        rows = run_order(self._order())
        discounts = _rows(rows, "Discounts")
        assert len(discounts) == 2
        for r in discounts:
            assert r["exchange_rate"] == pytest.approx(self.DISC_RATE)
            assert r["exchange_rate"] != pytest.approx(self.PRICE_RATE)

    def test_tax_rows_use_rate_of_the_full_tax_even_when_the_share_is_zero(self, run_order):
        rows = run_order(self._order())
        taxes = _rows(rows, "Taxes")
        vat = [r for r in taxes if r["transaction_description"].startswith("VAT")]
        tiny = [r for r in taxes if r["transaction_description"].startswith("Tiny")]
        assert len(vat) == 2 and len(tiny) == 2
        # VAT 0.03 USD / 0.02 EUR: shares are 0.02/0.01 USD and 0.01/0.01 EUR, but the rate
        # comes from the full amounts, identical on both rows.
        for r in vat:
            assert r["exchange_rate"] == pytest.approx(0.02 / 0.03)
        # Tiny tax 0.01 split over 2 => one share is 0.00; its rate must still be the full 0.01/0.01
        assert sorted(r["shop_amount"] for r in tiny) == [0.0, 0.01]
        for r in tiny:
            assert r["exchange_rate"] == pytest.approx(1.0)

    def test_tiny_tax_zero_share_does_not_force_sales_rate_to_one(self, run_order):
        """Regression: the last tax row's rate (0.00/0.00 -> 1.0) used to leak into sales_gross."""
        rows = run_order(self._order())
        for r in _rows(rows, "Sales"):
            assert r["exchange_rate"] == pytest.approx(1250.00 / 1490.00)
            assert r["exchange_rate"] != 1.0

    def test_pending_rows_follow_the_same_rate_rules(self, run_order):
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_eur_line(1)])],
            [_eur_line(2)],
        )
        rows = run_order(order)
        ps = _pending(rows, "Sales")
        assert len(ps) == 1
        assert ps[0]["exchange_rate"] == pytest.approx(self.PRICE_RATE)
        assert ps[0]["quantity"] == 1
        for r in _pending(rows, "Discounts"):
            assert r["exchange_rate"] == pytest.approx(self.DISC_RATE)
        for r in _pending(rows, "Taxes"):
            assert r["exchange_rate"] in (pytest.approx(0.02 / 0.03), pytest.approx(1.0))

    def test_pending_sales_rate_not_overwritten_by_tiny_tax_rate(self, run_order):
        order = _order_json([], [_eur_line(2)])
        rows = run_order(order)
        assert _rows(rows, "Sales")[0]["exchange_rate"] == pytest.approx(self.PRICE_RATE)
        # amounts for the full unit price x 2 in both currencies
        assert _rows(rows, "Sales")[0]["shop_amount"] == pytest.approx(2980.00)
        assert _rows(rows, "Sales")[0]["amount_currency"] == pytest.approx(2500.00)


class TestZeroDecimalCurrencyInTransactions:

    def test_jpy_presentment_taxes_split_into_whole_yen(self, run_order):
        """Shop USD, presentment JPY: presentment shares are whole yen, shop shares keep cents."""
        def line(q):
            li = _fulfillment_line(
                LINE_ID, 1, 10, q, 100.00,
                discounts=[(10.01, 1001.00, "JPY")],
                taxes=[("VAT", 5.00, 501.00, "JPY")],
                name="Coat",
            )
            return li

        order = _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [line(1)]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [line(1)]),
            ],
            [line(2)],
        )
        rows = run_order(order)
        disc = _rows(rows, "Discounts")
        assert [r["amount_currency"] for r in disc] == [-501.0, -500.0]
        assert [r["shop_amount"] for r in disc] == [-5.01, -5.00]
        tax = _rows(rows, "Taxes")
        assert [r["amount_currency"] for r in tax] == [251.0, 250.0]
        assert all(float(r["amount_currency"]).is_integer() for r in disc + tax)


    def test_discount_rate_comes_from_full_amounts_not_from_odd_cent_shares(self, run_order):
        """Odd-cent shares (50.01 / 50.00 and 45.01 / 45.00) would give two different rates."""
        def line(q):
            li = _fulfillment_line(
                LINE_ID, 1, 10, q, 100.00,
                discounts=[(100.01, 90.01, "EUR")], taxes=[], name="Coat",
            )
            return li

        order = _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [line(1)]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [line(1)]),
            ],
            [line(2)],
        )
        discounts = _rows(run_order(order), "Discounts")
        assert [r["shop_amount"] for r in discounts] == [-50.01, -50.00]
        assert [r["amount_currency"] for r in discounts] == [-45.01, -45.00]
        for r in discounts:
            assert r["exchange_rate"] == pytest.approx(90.01 / 100.01, rel=1e-12)

    def test_pending_discount_rate_comes_from_full_amounts(self, run_order):
        def line(q):
            return _fulfillment_line(
                LINE_ID, 1, 10, q, 100.00,
                discounts=[(100.01, 90.01, "EUR")], taxes=[], name="Coat",
            )

        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [line(1)])],
            [line(2)],
        )
        rows = run_order(order)
        pend = _pending(rows, "Discounts")
        assert [r["amount_currency"] for r in pend] == [-45.00]
        assert pend[0]["exchange_rate"] == pytest.approx(90.01 / 100.01, rel=1e-12)

    def test_jpy_pending_remainder_splits_into_whole_yen(self, run_order):
        """Unshipped step passes the currency too: 1001 yen over 2 units => 501 shipped + 500 pending."""
        def line(q):
            return _fulfillment_line(
                LINE_ID, 1, 10, q, 100.00,
                discounts=[(10.01, 1001.00, "JPY")],
                taxes=[("VAT", 5.00, 1001.00, "JPY")],
                name="Coat",
            )

        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [line(1)])],
            [line(2)],
        )
        rows = run_order(order)
        assert [r["amount_currency"] for r in _success(rows, "Discounts")] == [-501.0]
        assert [r["amount_currency"] for r in _pending(rows, "Discounts")] == [-500.0]
        assert [r["amount_currency"] for r in _success(rows, "Taxes")] == [501.0]
        assert [r["amount_currency"] for r in _pending(rows, "Taxes")] == [500.0]


# ---------------------------------------------------------------------------
# 6. Fulfillment line items WITHOUT id are mapped to the order line by (product_id, variant_id)
# ---------------------------------------------------------------------------

def _without_id(line_item):
    li = dict(line_item)
    li.pop("id")
    return li


class TestFulfillmentLinesWithoutId:

    def test_fully_shipped_two_unit_line_yields_no_pending_rows(self, run_order):
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_without_id(_big_line(2))])],
            [_big_line(2)],
        )
        rows = run_order(order)

        assert _pending(rows) == []
        assert [r["shop_amount"] for r in _rows(rows, "Sales")] == [2980.00]
        assert [r["status"] for r in _rows(rows, "Sales")] == ["success"]
        assert [r["shop_amount"] for r in _rows(rows, "Discounts")] == [-1192.00]

    def test_two_id_less_shipments_accumulate_quantity_and_prorate(self, run_order):
        """The mapped id must also feed the shipped-quantity accumulator (qty_before)."""
        order = _order_json(
            [
                _fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_without_id(_big_line(1))]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [_without_id(_big_line(1))]),
            ],
            [_big_line(2)],
        )
        rows = run_order(order)

        assert _pending(rows) == []
        assert [r["shop_amount"] for r in _rows(rows, "Discounts")] == [-596.00, -596.00]
        assert _total(_rows(rows, "Taxes")) == Decimal("116.22")

    def test_partially_shipped_id_less_line_leaves_exactly_the_remaining_unit_pending(self, run_order):
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [_without_id(_big_line(1))])],
            [_big_line(2)],
        )
        rows = run_order(order)

        assert [r["shop_amount"] for r in _success(rows, "Discounts")] == [-596.00]
        ps = _pending(rows, "Sales")
        assert [r["quantity"] for r in ps] == [1]
        assert [r["shop_amount"] for r in ps] == [1490.00]
        assert ps[0]["transaction_description"].endswith("(qty: 1, unfulfilled)")
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-596.00]
        assert _total(_rows(rows, "Discounts")) == Decimal("-1192.00")

    def test_id_less_line_with_unknown_variant_keeps_full_amounts_and_does_not_crash(self, run_order):
        stranger = _without_id(_fulfillment_line(
            999, 77, 88, 1, 10.00, [(1.00, 1.00, "USD")], [("Tax", 0.50, 0.50, "USD")], "Stranger"))
        order = _order_json(
            [_fulfillment(1, "success", "2026-10-02T10:00:00-04:00", [stranger])],
            [_big_line(2)],
        )
        rows = run_order(order)

        assert [r["shop_amount"] for r in _rows(rows, "Discounts", 77)] == [-1.00]  # nothing to prorate against
        # the coat was not shipped: still fully pending
        assert [r["quantity"] for r in _pending(rows, "Sales")] == [2]


# ---------------------------------------------------------------------------
# 7. Refunds (get_refund_details): unit price x refunded qty, prorated discounts / taxes
# ---------------------------------------------------------------------------

REFUND_DATE = "2026-10-05T09:00:00-04:00"
REFUND_DATE_2 = "2026-10-06T09:00:00-04:00"
CANCELLED_AT = "2026-10-03T00:00:00Z"
SHIPPED_AT = "2026-10-02T10:00:00-04:00"
ZERO_NET = {"Sales": 0, "Discounts": 0, "Taxes": 0}


def _unit_line(qty, price=100.00, disc=20.00, tax=16.00, line_id=LINE_ID, product_id=1, variant_id=10, name="Coat"):
    """Order line / fulfillment line / refunded line: `qty` is the line quantity, amounts are for the whole line."""
    return _fulfillment_line(
        line_id, product_id, variant_id, qty, price,
        discounts=[(disc, disc, "USD")], taxes=[("Tax", tax, tax, "USD")], name=name,
    )


def _odd_line(qty):
    """Line price 100.00, discount 100.01, tax 0.01: odd cents split unevenly over 2 units."""
    return _fulfillment_line(
        LINE_ID, 1, 10, qty, 100.00,
        discounts=[(100.01, 100.01, "USD")], taxes=[("State tax", 0.01, 0.01, "USD")], name="Coat",
    )


def _refund_payload(refund_id, items, created_at=REFUND_DATE, with_ids=True):
    """items: [(full order line dict, refunded qty, restock_type)] as in Shopify's /refunds/{id}.json.

    Real Shopify always sends an `id` on each refund_line_item; it is deterministic here (refund id and
    position) so a replayed refund keeps its ids. `with_ids=False` builds the id-less shape (fallback test).
    """
    refund_line_items = []
    for pos, (li, q, rt) in enumerate(items):
        rli = {"quantity": q, "restock_type": rt, "line_item_id": li.get("id"), "line_item": li}
        if with_ids:
            rli["id"] = refund_id * 100 + pos + 1
        refund_line_items.append(rli)
    return {
        "refund": {
            "id": refund_id,
            "created_at": created_at,
            "location_id": None,
            "refund_line_items": refund_line_items,
            "order_adjustments": [],
        }
    }


def _refund_order(fulfillments, order_lines, refund_ids, cancelled_at=None, taxes_included=False):
    order = _order_json(fulfillments, order_lines, taxes_included=taxes_included)
    order["order"]["refunds"] = [{"id": i} for i in refund_ids]
    order["order"]["cancelled_at"] = cancelled_at
    return order


def _net(rows, key="shop_amount"):
    """Net per account over ALL statuses (success + pending + removed/cancel/return...). Returns count as Sales."""
    out = {"Sales": Decimal(0), "Discounts": Decimal(0), "Taxes": Decimal(0)}
    for r in rows:
        acct = "Sales" if r["account_type"] in ("Sales", "Returns") else r["account_type"]
        if acct in out:
            out[acct] += Decimal(str(round(r[key], 2)))
    return out


def _refund_side(rows, date=REFUND_DATE, account_type=None):
    out = [r for r in rows if r["date"] == date]
    if account_type:
        out = [r for r in out if r["account_type"] == account_type]
    return out


class TestRefundNetAcrossAllStatuses:

    @pytest.mark.parametrize("cancelled_at, refund_status", [(None, "removed"), (CANCELLED_AT, "cancel")])
    def test_unshipped_line_fully_cancelled_nets_to_zero(self, run_order, cancelled_at, refund_status):
        line = _unit_line(2)
        rows = run_order(
            _refund_order([], [line], [9], cancelled_at=cancelled_at),
            refunds={9: _refund_payload(9, [(line, 2, "cancel")])},
        )

        # non-vacuous: pending sale side and a refund side both exist, with whole-line amounts
        assert [r["shop_amount"] for r in _pending(rows, "Sales")] == [200.00]
        assert [r["shop_amount"] for r in _pending(rows, "Discounts")] == [-20.00]
        assert [r["shop_amount"] for r in _pending(rows, "Taxes")] == [16.00]
        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Returns")] == [-200.00]
        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Discounts")] == [20.00]
        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Taxes")] == [-16.00]
        assert {r["status"] for r in _refund_side(rows) if r["account_type"] in ("Returns", "Discounts", "Taxes")} == {refund_status}

        assert _net(rows) == ZERO_NET
        assert _net(rows, "amount_currency") == ZERO_NET

    def test_one_unit_shipped_one_cancelled_nets_to_one_unit(self, run_order):
        rows = run_order(
            _refund_order([_fulfillment(1, "success", SHIPPED_AT, [_unit_line(1)])], [_unit_line(2)], [9]),
            refunds={9: _refund_payload(9, [(_unit_line(2), 1, "cancel")])},
        )

        assert _net(rows) == {"Sales": 100, "Discounts": -10, "Taxes": 8}
        assert _net(rows, "amount_currency") == {"Sales": 100, "Discounts": -10, "Taxes": 8}
        # each side is one unit: shipped (success), remainder (pending), refunded (removed)
        assert [r["shop_amount"] for r in _success(rows, "Sales")] == [100.00]
        assert [r["shop_amount"] for r in _pending(rows, "Sales")] == [100.00]
        refund = _refund_side(rows)
        assert [r["shop_amount"] for r in refund if r["account_type"] == "Returns"] == [-100.00]
        assert [r["shop_amount"] for r in refund if r["account_type"] == "Discounts"] == [10.00]
        assert [r["shop_amount"] for r in refund if r["account_type"] == "Taxes"] == [-8.00]

    def test_order_20020_shape_two_shipments_then_return_of_one_unit_nets_one_unit(self, run_order):
        rows = run_order(
            _refund_order(
                [
                    _fulfillment(1, "success", SHIPPED_AT, [_big_line(1)]),
                    _fulfillment(2, "cancelled", "2026-10-03T10:00:00-04:00", [_big_line(1)]),
                    _fulfillment(3, "success", "2026-10-04T10:00:00-04:00", [_big_line(1)]),
                ],
                [_big_line(2)],
                [9],
            ),
            refunds={9: _refund_payload(9, [(_big_line(2), 1, "return")])},
        )

        assert _net(rows) == {"Sales": Decimal("1490.00"), "Discounts": Decimal("-596.00"), "Taxes": Decimal("58.11")}
        assert _net(rows, "amount_currency") == {"Sales": Decimal("1490.00"), "Discounts": Decimal("-596.00"), "Taxes": Decimal("58.11")}
        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Returns")] == [-1490.00]
        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Discounts")] == [596.00]
        assert sorted(r["shop_amount"] for r in _refund_side(rows, account_type="Taxes")) == [-53.64, -4.47]
        assert _pending(rows) == []

    @pytest.mark.parametrize("sale_side", ["unshipped", "two_shipments"])
    def test_two_refunds_of_one_unit_with_odd_discount_sum_exactly_to_the_sale_side(self, run_order, sale_side):
        fulfillments = []
        if sale_side == "two_shipments":
            fulfillments = [
                _fulfillment(1, "success", SHIPPED_AT, [_odd_line(1)]),
                _fulfillment(2, "success", "2026-10-04T10:00:00-04:00", [_odd_line(1)]),
            ]
        rows = run_order(
            _refund_order(fulfillments, [_odd_line(2)], [9, 10]),
            refunds={
                9: _refund_payload(9, [(_odd_line(2), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(_odd_line(2), 1, "return")], REFUND_DATE_2),
            },
        )

        first = _refund_side(rows, REFUND_DATE, "Discounts")
        second = _refund_side(rows, REFUND_DATE_2, "Discounts")
        assert [r["shop_amount"] for r in first] == [50.01]
        assert [r["shop_amount"] for r in second] == [50.00]  # NOT 50.01 again
        assert [r["amount_currency"] for r in first + second] == [50.01, 50.00]
        assert _dsum(r["shop_amount"] for r in first + second) == Decimal("100.01")
        # the 1 cent of tax follows the same cumulative rule
        assert [r["shop_amount"] for r in _refund_side(rows, REFUND_DATE, "Taxes")] == [-0.01]
        assert [r["shop_amount"] for r in _refund_side(rows, REFUND_DATE_2, "Taxes")] == [0.0]
        # refund side == sale side to the cent, all statuses
        assert _net(rows) == ZERO_NET
        assert _net(rows, "amount_currency") == ZERO_NET

    def test_refund_of_qty_1_on_a_qty_1_line_is_unchanged(self, run_order):
        line = _unit_line(1, price=100.00, disc=10.00, tax=8.00)
        rows = run_order(
            _refund_order([_fulfillment(1, "success", SHIPPED_AT, [line])], [line], [9]),
            refunds={9: _refund_payload(9, [(line, 1, "return")])},
        )

        refund = _refund_side(rows)
        returns = [r for r in refund if r["account_type"] == "Returns"]
        assert [r["shop_amount"] for r in returns] == [-100.00]
        assert [r["quantity"] for r in returns] == [1]
        assert [r["shop_amount"] for r in refund if r["account_type"] == "Discounts"] == [10.00]
        assert [r["shop_amount"] for r in refund if r["account_type"] == "Taxes"] == [-8.00]
        assert _net(rows) == ZERO_NET

    def test_partial_refund_of_a_three_unit_line_descriptions_and_quantities(self, run_order):
        """Refund 2 of 3 units: row = unit price x 2, shares = 2/3, quantity/description carry the refund qty."""
        line = _unit_line(3, price=50.00, disc=100.00, tax=9.00)
        rows = run_order(
            _refund_order([], [line], [9]),
            refunds={9: _refund_payload(9, [(line, 2, "return")])},
        )

        returns = _refund_side(rows, account_type="Returns")
        discounts = _refund_side(rows, account_type="Discounts")
        taxes = _refund_side(rows, account_type="Taxes")
        assert [(r["transaction_description"], r["shop_amount"], r["quantity"]) for r in returns] == [
            ("Return: Coat (qty: 2) [refund line 901]", -100.00, 2)
        ]
        assert [(r["transaction_description"], r["shop_amount"], r["quantity"]) for r in discounts] == [
            ("Return: Discount index 0 for Coat (qty: 2) [refund line 901]", 66.67, 2)
        ]
        assert [(r["transaction_description"], r["shop_amount"], r["quantity"]) for r in taxes] == [
            ("Taxes: Tax for Coat (qty: 2) [refund line 901]", -6.00, 2)
        ]
        # the remaining unit is what is left on every account
        assert _net(rows) == {"Sales": 50, "Discounts": Decimal("-33.33"), "Taxes": 3}


class TestRefundTaxesIncluded:

    def test_refund_row_is_net_of_the_prorated_tax(self, run_order):
        line = _unit_line(1, price=100.00, disc=0.00, tax=20.00)
        rows = run_order(
            _refund_order([_fulfillment(1, "success", SHIPPED_AT, [line])], [line], [9], taxes_included=True),
            refunds={9: _refund_payload(9, [(line, 1, "return")])},
        )

        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Returns")] == pytest.approx([-80.00])
        assert [r["shop_amount"] for r in _refund_side(rows, account_type="Taxes")] == [-20.00]
        assert _net(rows) == ZERO_NET

    def test_two_refunds_with_odd_tax_use_cumulative_share_in_the_refund_row(self, run_order):
        def line():
            return _fulfillment_line(
                LINE_ID, 1, 10, 2, 100.00, discounts=[], taxes=[("VAT", 20.01, 20.01, "USD")], name="Coat")

        rows = run_order(
            _refund_order([], [line()], [9, 10], taxes_included=True),
            refunds={
                9: _refund_payload(9, [(line(), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(line(), 1, "return")], REFUND_DATE_2),
            },
        )

        first = _refund_side(rows, REFUND_DATE, "Returns")[0]
        second = _refund_side(rows, REFUND_DATE_2, "Returns")[0]
        assert first["shop_amount"] == pytest.approx(-89.99)    # -100 + 10.01
        assert second["shop_amount"] == pytest.approx(-90.00)   # -100 + 10.00
        assert first["amount_currency"] == pytest.approx(-89.99)
        assert _net(rows) == ZERO_NET  # pending side: 2 x 100 - 20.01 = 179.99


class TestRefundZeroDecimalCurrency:

    @staticmethod
    def _jpy_line(shop_cur):
        shop_price, shop_disc, shop_tax = (100.00, 10.01, 5.00) if shop_cur == "USD" else (15000, 1001, 501)
        li = _fulfillment_line(
            LINE_ID, 1, 10, 2, shop_price,
            discounts=[(shop_disc, 1001, "JPY")], taxes=[("VAT", shop_tax, 501, "JPY")], name="Coat",
        )
        li["price_set"] = _price_set(shop_price, 15000, shop_cur=shop_cur, pres_cur="JPY")
        for d in li["discount_allocations"]:
            d["amount_set"]["shop_money"]["currency_code"] = shop_cur
        for t in li["tax_lines"]:
            t["price_set"]["shop_money"]["currency_code"] = shop_cur
        return li

    def _run(self, run_order, shop_cur):
        rows = run_order(
            _refund_order([], [self._jpy_line(shop_cur)], [9, 10]),
            refunds={
                9: _refund_payload(9, [(self._jpy_line(shop_cur), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(self._jpy_line(shop_cur), 1, "return")], REFUND_DATE_2),
            },
        )
        return rows

    def test_jpy_presentment_refund_splits_into_whole_yen(self, run_order):
        rows = self._run(run_order, "USD")

        disc = _refund_side(rows, REFUND_DATE, "Discounts") + _refund_side(rows, REFUND_DATE_2, "Discounts")
        tax = _refund_side(rows, REFUND_DATE, "Taxes") + _refund_side(rows, REFUND_DATE_2, "Taxes")
        assert [r["amount_currency"] for r in disc] == [501.0, 500.0]
        assert [r["amount_currency"] for r in tax] == [-251.0, -250.0]
        assert all(float(r["amount_currency"]).is_integer() for r in disc + tax)
        assert {r["transaction_currency"] for r in disc + tax} == {"JPY"}
        # shop side (USD) keeps cents
        assert [r["shop_amount"] for r in disc] == [5.01, 5.00]
        assert [r["shop_amount"] for r in tax] == [-2.50, -2.50]
        returns = _refund_side(rows, REFUND_DATE, "Returns")
        assert [r["amount_currency"] for r in returns] == [-15000.0]
        assert _net(rows, "amount_currency") == ZERO_NET
        assert _net(rows) == ZERO_NET

    def test_jpy_shop_and_presentment_refund_rows_are_whole_yen_everywhere(self, run_order):
        rows = self._run(run_order, "JPY")

        refund_rows = [r for r in rows if r["date"] in (REFUND_DATE, REFUND_DATE_2)]
        disc = [r for r in refund_rows if r["account_type"] == "Discounts"]
        tax = [r for r in refund_rows if r["account_type"] == "Taxes"]
        assert [r["shop_amount"] for r in disc] == [501.0, 500.0]
        assert [r["shop_amount"] for r in tax] == [-251.0, -250.0]
        for r in refund_rows:
            assert float(r["shop_amount"]).is_integer() and float(r["amount_currency"]).is_integer()
        assert _net(rows) == ZERO_NET


class TestRefundStatusOfDiscountRows:

    @pytest.mark.parametrize(
        "restock_type, cancelled_at, expected",
        [
            ("return", None, "return"),
            ("cancel", None, "removed"),
            ("cancel", CANCELLED_AT, "cancel"),
            ("no_restock", None, "no_restock"),
        ],
    )
    def test_discount_refund_row_status_equals_refund_line_status(self, run_order, restock_type, cancelled_at, expected):
        line = _unit_line(1)
        rows = run_order(
            _refund_order([], [line], [9], cancelled_at=cancelled_at),
            refunds={9: _refund_payload(9, [(line, 1, restock_type)])},
        )

        returns = _refund_side(rows, account_type="Returns")
        discounts = _refund_side(rows, account_type="Discounts")
        taxes = _refund_side(rows, account_type="Taxes")
        assert len(returns) == len(discounts) == len(taxes) == 1
        assert returns[0]["status"] == expected
        assert discounts[0]["status"] == expected  # was hard-coded "success"
        assert taxes[0]["status"] == expected
        assert discounts[0]["status"] != "success"


class TestRefundExchangeRates:
    PRICE_RATE = 1250.00 / 1490.00
    DISC_RATE = 1100.00 / 1192.00

    def _rows(self, run_order):
        return run_order(
            _refund_order([], [_eur_line(2)], [9, 10]),
            refunds={
                9: _refund_payload(9, [(_eur_line(2), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(_eur_line(2), 1, "return")], REFUND_DATE_2),
            },
        )

    def test_each_refund_row_uses_its_own_rate_from_the_full_amounts(self, run_order):
        rows = self._rows(run_order)
        refund_rows = [r for r in rows if r["date"] in (REFUND_DATE, REFUND_DATE_2)]

        returns = [r for r in refund_rows if r["account_type"] == "Returns"]
        disc = [r for r in refund_rows if r["account_type"] == "Discounts"]
        vat = [r for r in refund_rows if r["transaction_description"].startswith("Taxes: VAT")]
        tiny = [r for r in refund_rows if r["transaction_description"].startswith("Taxes: Tiny")]
        assert len(returns) == len(disc) == len(vat) == len(tiny) == 2

        for r in returns:
            assert r["exchange_rate"] == pytest.approx(self.PRICE_RATE)
            assert r["amount_currency"] == pytest.approx(-1250.00)
        for r in disc:
            assert r["exchange_rate"] == pytest.approx(self.DISC_RATE)
            assert r["exchange_rate"] != pytest.approx(self.PRICE_RATE)
        for r in vat:
            assert r["exchange_rate"] == pytest.approx(0.02 / 0.03)  # rate of the full 0.03 / 0.02
        # Tiny tax 0.01 / 0.01 split over 2 refunds: one share is 0.00 but the rate is still 1.0
        assert sorted(r["shop_amount"] for r in tiny) == [-0.01, 0.0]
        for r in tiny:
            assert r["exchange_rate"] == pytest.approx(1.0)

    def test_net_is_zero_in_both_currencies(self, run_order):
        rows = self._rows(run_order)
        assert _net(rows) == ZERO_NET
        assert _net(rows, "amount_currency") == ZERO_NET


class TestRefundCallerAndErrors:

    @pytest.fixture
    def direct(self, monkeypatch):
        """Call get_refund_details directly with one mocked /refunds/9.json response."""
        monkeypatch.setattr(pt, "get_orders_details_id", lambda *a, **k: 4242)
        monkeypatch.setattr(pt, "calculate_cogs_values", lambda product_id, variant_id, qty, acct: (100.0, 100.0 * qty))
        monkeypatch.setattr(pt, "check_return_check", lambda *a, **k: False)

        def _call(payload=None, status=200, **kwargs):
            resp = MagicMock()
            resp.status_code = status
            resp.text = "error"
            resp.json.return_value = payload
            get_mock = MagicMock(return_value=resp)
            monkeypatch.setattr(pt.requests, "get", get_mock)
            items = pt.get_refund_details(
                order_id=ORDER_ID, refund_id=9, client_id=5, source_name="web", payment_method_name="visa", **kwargs)
            return items, get_mock

        return _call

    @staticmethod
    def _disc(items):
        return [r["shop_amount"] for r in items if r["account_type"] == "Discounts"]

    def test_shared_counter_is_honoured_and_updated(self, direct):
        shared = {LINE_ID: 1}  # one unit of this line already refunded earlier in the order
        items, _ = direct(_refund_payload(9, [(_odd_line(2), 1, "return")]), refunded_qty_so_far=shared)

        assert self._disc(items) == [50.00]  # second half of 100.01, not 50.01
        assert shared == {LINE_ID: 2}

    def test_without_shared_counter_each_call_starts_from_zero(self, direct):
        items, _ = direct(_refund_payload(9, [(_odd_line(2), 1, "return")]))
        assert self._disc(items) == [50.01]

    def test_counters_are_kept_per_order_line(self, direct):
        a = _fulfillment_line(111, 1, 10, 2, 100.00, [(100.01, 100.01, "USD")], [], "Coat")
        b = _fulfillment_line(222, 2, 20, 2, 100.00, [(100.01, 100.01, "USD")], [], "Scarf")
        shared = {}
        items, _ = direct(_refund_payload(9, [(a, 1, "return"), (b, 1, "return")]), refunded_qty_so_far=shared)

        assert self._disc(items) == [50.01, 50.01]  # line b is not "after" line a
        assert shared == {111: 1, 222: 1}

    def test_line_item_id_falls_back_to_refund_item_line_item_id(self, direct):
        a = _without_id(_fulfillment_line(111, 1, 10, 2, 100.00, [(100.01, 100.01, "USD")], [], "Coat"))
        b = _without_id(_fulfillment_line(222, 2, 20, 2, 100.00, [(100.01, 100.01, "USD")], [], "Scarf"))
        payload = _refund_payload(9, [(a, 1, "return"), (b, 1, "return")])
        payload["refund"]["refund_line_items"][0]["line_item_id"] = 111
        payload["refund"]["refund_line_items"][1]["line_item_id"] = 222
        shared = {}
        items, _ = direct(payload, refunded_qty_so_far=shared)

        assert self._disc(items) == [50.01, 50.01]
        assert shared == {111: 1, 222: 1}

    @pytest.mark.parametrize("status", [404, 429, 500])
    def test_shopify_error_returns_no_rows_and_leaves_the_counter_alone(self, direct, status):
        shared = {}
        items, _ = direct(status=status, refunded_qty_so_far=shared)
        assert items == []
        assert shared == {}

    def test_empty_refund_line_items_return_no_rows(self, direct):
        shared = {}
        items, _ = direct(_refund_payload(9, []), refunded_qty_so_far=shared)
        assert items == []
        assert shared == {}

    def test_refund_url_targets_only_the_env_store(self, direct, monkeypatch):
        monkeypatch.setenv("SHOPIFY_STORE_DOMAIN", "test-uk.myshopify.com")
        _, get_mock = direct(_refund_payload(9, []))
        url = get_mock.call_args.args[0]
        assert url.startswith("https://test-uk.myshopify.com/")
        assert url.endswith(f"/orders/{ORDER_ID}/refunds/9.json")

    @pytest.mark.parametrize("org, expected_location", [("US", 31738513), ("UK", 77), ("JP", 77)])
    def test_return_location_depends_on_the_store(self, direct, monkeypatch, org, expected_location):
        monkeypatch.setenv("COMMERCIAL_ORGANISATION", org)
        payload = _refund_payload(9, [(_unit_line(1), 1, "return")])
        payload["refund"]["location_id"] = 77
        items, _ = direct(payload)
        assert {r["location_id"] for r in items if r["account_type"] == "Returns"} == {expected_location}

    def test_order_flow_survives_a_failing_refund_endpoint(self, run_order):
        line = _unit_line(1)
        rows = run_order(_refund_order([], [line], [9]), refunds={9: 429})
        assert _refund_side(rows) == []
        assert [r["shop_amount"] for r in _pending(rows, "Sales")] == [100.00]

    def test_rerun_of_a_refunded_order_is_idempotent(self, run_order):
        """The refunded-quantity counter is per call: a second run must not see the first run's refunds."""
        order = _refund_order([], [_odd_line(2)], [9, 10])
        refunds = {
            9: _refund_payload(9, [(_odd_line(2), 1, "return")], REFUND_DATE),
            10: _refund_payload(10, [(_odd_line(2), 1, "return")], REFUND_DATE_2),
        }
        first = run_order(order, refunds=refunds)
        second = run_order(order, refunds=refunds)
        assert first == second
        assert [r["shop_amount"] for r in _refund_side(second, REFUND_DATE, "Discounts")] == [50.01]


# ---------------------------------------------------------------------------
# 8. process_transactions against a fake psycopg2 connection (no real DB)
# ---------------------------------------------------------------------------

class _FakeCursor:
    """Emulates the SQL issued by process_transactions: DELETE by order, the two checks, INSERT and both UPDATEs."""

    def __init__(self, db):
        self.db = db
        self.last = None
        self.rowcount = 0

    def execute(self, query, params):
        q = " ".join(query.split())
        self.db.statements.append((q, params))
        rows = self.db.rows
        if q.startswith("DELETE"):
            ids = {int(p) for p in params}
            kept = [r for r in rows if r["order_id"] not in ids]
            self.rowcount = len(rows) - len(kept)
            rows[:] = kept
        elif q.startswith("SELECT id, status FROM"):  # check_q: exact date
            date, order_id, desc, src = params
            self.last = next(
                ((r["id"], r["status"]) for r in rows
                 if r["date"] == date and r["order_id"] == int(order_id) and r["description"] == desc and r["source_name"] == src),
                None,
            )
        elif q.startswith("SELECT id, status, date FROM"):  # check_q_without_date
            order_id, desc, src = params
            self.last = next(
                ((r["id"], r["status"], r["date"]) for r in rows
                 if r["order_id"] == int(order_id) and r["description"] == desc and r["source_name"] == src),
                None,
            )
        elif q.startswith("INSERT"):
            rows.append({
                "id": self.db.next_id(), "date": params[0], "order_id": int(params[1]), "account_type": params[3],
                "description": params[4], "shop_amount": params[5], "amount_currency": params[6],
                "source_name": params[9], "status": params[10], "product_id": params[11], "quantity": params[15],
                "data_source": params[20], "company_code": params[21], "commercial_organisation": params[22],
            })
        elif q.startswith("UPDATE"):
            row = next(r for r in rows if r["id"] == params[-1])
            if "date = %s" in q:   # update_q_with_date
                row.update(date=params[0], account_type=params[2], shop_amount=params[3], amount_currency=params[4],
                           status=params[7], product_id=params[8], quantity=params[12])
            else:                  # update_q
                row.update(account_type=params[1], shop_amount=params[2], amount_currency=params[3],
                           status=params[6], product_id=params[7], quantity=params[11])
            self.rowcount = 1
        else:
            raise AssertionError(f"Unexpected SQL: {q[:80]}")

    def fetchone(self):
        return self.last

    def close(self):
        pass


class _FakeDb:
    def __init__(self):
        self.rows = []
        self.statements = []
        self._id = 0

    def next_id(self):
        self._id += 1
        return self._id

    def cursor(self):
        return _FakeCursor(self)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass

    def seed(self, order_id, description, shop_amount, org="US", status="success", account_type="Sales"):
        self.rows.append({
            "id": self.next_id(), "date": None, "order_id": order_id, "account_type": account_type,
            "description": description, "shop_amount": shop_amount, "amount_currency": shop_amount,
            "source_name": "web", "status": status, "product_id": 1, "quantity": 1,
            "data_source": "Shopify", "company_code": "ADAM_LIPPES", "commercial_organisation": org,
        })

    def snapshot(self):
        return [{k: v for k, v in r.items() if k != "id"} for r in self.rows]


@pytest.fixture
def db(monkeypatch):
    fake = _FakeDb()
    monkeypatch.setattr(pt, "_pg_connect", lambda: fake)
    return fake


def _db_rows(db, account_type, status=None, date=None):
    out = [r for r in db.rows if r["account_type"] == account_type]
    if status:
        out = [r for r in out if r["status"] == status]
    if date:
        out = [r for r in out if r["date"] is not None and r["date"] == pt._iso_to_dt(date)]
    return out


def _no_row_lost(stats, db, txs):
    """Every generated row reached the DB as its own row: nothing overwritten by the check/update logic."""
    assert stats["errors"] == [] and stats["skipped"] == 0
    assert stats["updated"] == 0
    assert stats["inserted"] == len(txs) == len(db.rows)


class TestProcessTransactionsDbLevel:

    def _twin_order(self):
        a = _unit_line(1, price=100.00, disc=10.00, tax=8.00, line_id=111)
        b = _unit_line(1, price=100.00, disc=10.00, tax=8.00, line_id=333)  # same variant, same name
        return _order_json([_fulfillment(1, "success", SHIPPED_AT, [a])], [a, b])

    def test_twin_lines_one_shipped_one_not_keep_pending_and_success_rows(self, run_order, db):
        txs = run_order(self._twin_order())
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        for account_type, amount in (("Sales", 100.00), ("Discounts", -10.00), ("Taxes", 8.00)):
            got = sorted((r["status"], r["shop_amount"]) for r in db.rows if r["account_type"] == account_type)
            assert got == [("pending", amount), ("success", amount)], account_type
        pending_sales = _db_rows(db, "Sales", "pending")[0]
        success_sales = _db_rows(db, "Sales", "success")[0]
        assert pending_sales["description"].endswith("(qty: 1, unfulfilled) [line 333]")
        assert success_sales["description"].endswith("(qty: 1) [line 111]")
        assert pending_sales["description"] != success_sales["description"]

    def test_rerunning_the_same_window_gives_the_same_rows(self, run_order, db):
        txs = run_order(self._twin_order())
        pt.process_transactions(txs)
        first = db.snapshot()
        stats = pt.process_transactions(txs)

        assert db.snapshot() == first
        assert stats["updated"] == 0 and stats["errors"] == []

    def test_only_the_synced_order_is_replaced(self, run_order, db):
        db.seed(20020, "stale row of the synced order", 999.00)
        db.seed(777, "row of another order", 5.00)
        pt.process_transactions(run_order(self._twin_order()))

        descriptions = {r["description"] for r in db.rows}
        assert "stale row of the synced order" not in descriptions
        assert "row of another order" in descriptions

    @pytest.mark.parametrize("org", ["US", "UK", "JP"])
    def test_every_written_row_carries_the_env_store_context(self, run_order, db, monkeypatch, org):
        monkeypatch.setenv("COMMERCIAL_ORGANISATION", org)
        txs = run_order(self._twin_order())
        pt.process_transactions(txs)

        assert db.rows
        assert {r["commercial_organisation"] for r in db.rows} == {org}

    def test_two_different_refunded_items_in_one_refund_keep_separate_tax_rows(self, run_order, db):
        coat = _unit_line(1, price=100.00, disc=10.00, tax=8.00, line_id=111, product_id=1, variant_id=10, name="Coat")
        scarf = _unit_line(1, price=50.00, disc=5.00, tax=4.00, line_id=222, product_id=2, variant_id=20, name="Scarf")
        txs = run_order(
            _refund_order([], [coat, scarf], [9]),
            refunds={9: _refund_payload(9, [(coat, 1, "return"), (scarf, 1, "return")])},
        )
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        refund_taxes = _db_rows(db, "Taxes", date=REFUND_DATE)
        assert sorted((r["description"], r["shop_amount"], r["product_id"]) for r in refund_taxes) == [
            ("Taxes: Tax for Coat (qty: 1) [refund line 901]", -8.00, 1),
            ("Taxes: Tax for Scarf (qty: 1) [refund line 902]", -4.00, 2),
        ]
        refund_discounts = _db_rows(db, "Discounts", date=REFUND_DATE)
        assert sorted((r["product_id"], r["shop_amount"]) for r in refund_discounts) == [(1, 10.00), (2, 5.00)]
        assert sorted((r["product_id"], r["shop_amount"]) for r in _db_rows(db, "Returns")) == [(1, -100.00), (2, -50.00)]
        assert _net(db.rows) == ZERO_NET

    def test_two_refunds_of_the_same_line_keep_every_row_and_net_to_zero(self, run_order, db):
        """Same description on both refunds, different dates and same status => inserted, not overwritten."""
        txs = run_order(
            _refund_order([], [_odd_line(2)], [9, 10]),
            refunds={
                9: _refund_payload(9, [(_odd_line(2), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(_odd_line(2), 1, "return")], REFUND_DATE_2),
            },
        )
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        assert sorted(r["shop_amount"] for r in _db_rows(db, "Returns")) == [-100.00, -100.00]
        assert sorted(r["shop_amount"] for r in db.rows if r["account_type"] == "Discounts" and r["status"] == "return") == [50.00, 50.01]
        assert _net(db.rows) == ZERO_NET


# ---------------------------------------------------------------------------
# 9. Description tags that keep distinct rows apart in process_transactions
#    process_transactions de-duplicates on (order_id, transaction_description, source_name):
#    - refund rows end with " [refund line {refund_line_item id}]" when Shopify sends that id
#    - sale-side rows end with " [line {order line id}]" only when 2+ order lines share a name (twins)
# ---------------------------------------------------------------------------

def _descriptions(rows, account_type=None, status=None):
    return sorted(
        r["transaction_description"] if "transaction_description" in r else r["description"]
        for r in rows
        if (account_type is None or r["account_type"] == account_type) and (status is None or r["status"] == status)
    )


class TestDistinctRowsSurviveDedup:

    @staticmethod
    def _twins():
        a = _unit_line(1, price=100.00, disc=10.00, tax=8.00, line_id=111)
        b = _unit_line(1, price=100.00, disc=10.00, tax=8.00, line_id=333)  # same variant, same name
        return a, b

    def test_twin_lines_shipped_in_the_same_fulfillment_keep_every_sale_row(self, run_order, db):
        a, b = self._twins()
        txs = run_order(_order_json([_fulfillment(1, "success", SHIPPED_AT, [a, b])], [a, b]))
        stats = pt.process_transactions(txs)

        # non-vacuous: both twins generated their own rows before the DB step
        assert len(_rows(txs, "Sales")) == len(_rows(txs, "Discounts")) == len(_rows(txs, "Taxes")) == 2
        _no_row_lost(stats, db, txs)
        assert _descriptions(db.rows, "Sales") == ["Coat Gross HT (qty: 1) [line 111]", "Coat Gross HT (qty: 1) [line 333]"]
        assert _descriptions(db.rows, "Discounts") == [
            "Discount index 0 for Coat (qty: 1) [line 111]", "Discount index 0 for Coat (qty: 1) [line 333]"]
        assert _descriptions(db.rows, "Taxes") == ["Tax for Coat (qty: 1) [line 111]", "Tax for Coat (qty: 1) [line 333]"]
        assert _net(db.rows) == {"Sales": 200, "Discounts": -20, "Taxes": 16}

    def test_three_twin_lines_get_three_distinct_tags(self, run_order, db):
        lines = [_unit_line(1, line_id=i) for i in (111, 333, 555)]
        txs = run_order(_order_json([], lines))
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        assert _descriptions(db.rows, "Sales") == [
            f"Coat Gross HT (qty: 1, unfulfilled) [line {i}]" for i in (111, 333, 555)]

    def test_only_the_twin_lines_are_tagged_not_the_other_lines_of_the_order(self, run_order):
        a, b = self._twins()
        scarf = _unit_line(1, price=50.00, disc=5.00, tax=4.00, line_id=222, product_id=2, variant_id=20, name="Scarf")
        rows = run_order(_order_json([_fulfillment(1, "success", SHIPPED_AT, [a, scarf])], [a, b, scarf]))

        scarf_rows = [r for r in rows if "Scarf" in r["transaction_description"]]
        assert len(scarf_rows) == 3
        assert not any("[line " in r["transaction_description"] for r in scarf_rows)
        coat_rows = [r for r in rows if "Coat" in r["transaction_description"]]
        assert len(coat_rows) == 6
        assert all(r["transaction_description"].endswith(("[line 111]", "[line 333]")) for r in coat_rows)

    def test_non_twin_order_has_no_line_tag_anywhere(self, run_order):
        """Shipped, partially shipped, unshipped and refunded rows of an order without twin lines are unchanged."""
        coat = _unit_line(2, price=100.00, disc=20.00, tax=16.00, line_id=111)
        shipped_coat = _unit_line(1, price=100.00, disc=20.00, tax=16.00, line_id=111)
        scarf = _unit_line(1, price=50.00, disc=5.00, tax=4.00, line_id=222, product_id=2, variant_id=20, name="Scarf")
        hat = _unit_line(1, price=30.00, disc=3.00, tax=2.00, line_id=444, product_id=3, variant_id=30, name="Hat")
        rows = run_order(
            _refund_order([_fulfillment(1, "success", SHIPPED_AT, [shipped_coat, scarf])], [coat, scarf, hat], [9]),
            refunds={9: _refund_payload(9, [(hat, 1, "cancel")])},
        )

        sale_side = [r for r in rows if r["date"] != REFUND_DATE]
        assert sale_side and _pending(rows)  # covers shipped and pending rows
        assert not any("[line " in r["transaction_description"] for r in rows)
        assert not any("[line " in r["transaction_description"] for r in sale_side)
        assert "Coat Gross HT (qty: 1)" in {r["transaction_description"] for r in sale_side}
        assert "Coat Gross HT (qty: 1, unfulfilled)" in {r["transaction_description"] for r in sale_side}

    def test_two_refunds_of_the_same_line_with_different_restock_types_keep_every_row(self, run_order, db):
        txs = run_order(
            _refund_order([], [_odd_line(2)], [9, 10]),
            refunds={
                9: _refund_payload(9, [(_odd_line(2), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(_odd_line(2), 1, "cancel")], REFUND_DATE_2),
            },
        )
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        for account_type in ("Returns", "Discounts", "Taxes"):
            refund_rows = [r for r in db.rows if r["account_type"] == account_type and r["status"] != "pending"]
            assert len(refund_rows) == 2, account_type
        assert _descriptions(db.rows, "Returns") == [
            "Return: Coat (qty: 1) [refund line 1001]", "Return: Coat (qty: 1) [refund line 901]"]
        assert {r["status"] for r in db.rows if r["account_type"] == "Returns"} == {"return", "removed"}
        assert sorted(r["shop_amount"] for r in db.rows if r["account_type"] == "Discounts" and r["status"] != "pending") == [50.00, 50.01]
        assert _net(db.rows) == ZERO_NET
        assert _net(db.rows, "amount_currency") == ZERO_NET

    def test_two_twin_lines_refunded_in_one_refund_keep_every_row(self, run_order, db):
        a, b = self._twins()
        txs = run_order(
            _refund_order([], [a, b], [9]),
            refunds={9: _refund_payload(9, [(a, 1, "return"), (b, 1, "return")])},
        )
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        refund = [r for r in db.rows if r["status"] == "return"]
        assert [r["account_type"] for r in sorted(refund, key=lambda r: r["account_type"])] == ["Discounts"] * 2 + ["Returns"] * 2 + ["Taxes"] * 2
        assert _descriptions(refund, "Returns") == [
            "Return: Coat (qty: 1) [refund line 901]", "Return: Coat (qty: 1) [refund line 902]"]
        assert sorted(r["shop_amount"] for r in refund if r["account_type"] == "Returns") == [-100.00, -100.00]
        # the unshipped sale side of both twins is tagged by order line id
        assert _descriptions(db.rows, "Sales", "pending") == [
            "Coat Gross HT (qty: 1, unfulfilled) [line 111]", "Coat Gross HT (qty: 1, unfulfilled) [line 333]"]
        assert _net(db.rows) == ZERO_NET
        assert _net(db.rows, "amount_currency") == ZERO_NET

    def test_two_refunds_with_identical_created_at_keep_every_row(self, run_order, db):
        """Same date, same status, same line: the exact-date check would update row 1 with row 2 without the tag."""
        txs = run_order(
            _refund_order([], [_odd_line(2)], [9, 10]),
            refunds={
                9: _refund_payload(9, [(_odd_line(2), 1, "return")], REFUND_DATE),
                10: _refund_payload(10, [(_odd_line(2), 1, "return")], REFUND_DATE),
            },
        )
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        assert _descriptions(db.rows, "Returns") == [
            "Return: Coat (qty: 1) [refund line 1001]", "Return: Coat (qty: 1) [refund line 901]"]
        assert sorted(r["shop_amount"] for r in db.rows if r["account_type"] == "Discounts" and r["status"] == "return") == [50.00, 50.01]
        assert _net(db.rows) == ZERO_NET
        assert _net(db.rows, "amount_currency") == ZERO_NET

    def test_rerunning_a_twin_order_with_refunds_gives_the_same_rows(self, run_order, db):
        a, b = self._twins()
        txs = run_order(
            _refund_order([_fulfillment(1, "success", SHIPPED_AT, [a])], [a, b], [9]),
            refunds={9: _refund_payload(9, [(b, 1, "cancel")])},
        )
        pt.process_transactions(txs)
        first = db.snapshot()
        stats = pt.process_transactions(txs)

        assert len(first) == len(txs)
        assert db.snapshot() == first
        assert stats["updated"] == 0 and stats["errors"] == []

    def test_refund_line_without_id_gets_no_tag_and_does_not_crash(self, run_order, db):
        line = _unit_line(1, price=100.00, disc=10.00, tax=8.00)
        payload = _refund_payload(9, [(line, 1, "return")], with_ids=False)
        assert "id" not in payload["refund"]["refund_line_items"][0]
        txs = run_order(_refund_order([], [line], [9]), refunds={9: payload})
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        refund = [r for r in db.rows if r["status"] == "return"]
        assert _descriptions(refund) == [
            "Return: Coat (qty: 1)", "Return: Discount index 0 for Coat (qty: 1)", "Taxes: Tax for Coat (qty: 1)"]
        assert not any("[refund line" in r["description"] for r in db.rows)
        assert _net(db.rows) == ZERO_NET


# ---------------------------------------------------------------------------
# 10. Same order line in two fulfillments created in the same second
#     The exact-date check of process_transactions keys on (date, order, description, source): two
#     fulfillments of one line with the same created_at would overwrite each other. The 2nd and later
#     occurrences of (line id, created_at) get " [fulfillment {id}]" appended; the first stays untagged.
# ---------------------------------------------------------------------------

SHIPPED_AT_2 = "2026-10-02T10:00:01-04:00"  # one second after SHIPPED_AT


def _sale_side(rows):
    key = "account_type"
    return [r for r in rows if r[key] in ("Sales", "Discounts", "Taxes")]


class TestSameLineTwoFulfillmentsTag:

    @staticmethod
    def _split_order(second_created_at, line_ids=(111,)):
        """Qty-2 coat (price 100, discount 20, tax 16) shipped 1 + 1 in fulfillments 1 and 2."""
        shipped = [_unit_line(1, line_id=i) for i in line_ids]
        order_lines = [_unit_line(2, line_id=i) for i in line_ids]
        return _order_json(
            [
                _fulfillment(1, "success", SHIPPED_AT, shipped),
                _fulfillment(2, "success", second_created_at, [shipped[0]]),
            ],
            order_lines,
        )

    def test_same_second_split_keeps_every_row_and_tags_only_the_second(self, run_order, db):
        txs = run_order(self._split_order(SHIPPED_AT))
        stats = pt.process_transactions(txs)

        # non-vacuous: 3 account types x 2 fulfillments were generated (+ the Payments row), all reached the DB
        assert len(_sale_side(txs)) == 6
        _no_row_lost(stats, db, txs)
        assert _descriptions(db.rows, "Sales") == [
            "Coat Gross HT (qty: 1)", "Coat Gross HT (qty: 1) [fulfillment 2]"]
        assert _descriptions(db.rows, "Discounts") == [
            "Discount index 0 for Coat (qty: 1)", "Discount index 0 for Coat (qty: 1) [fulfillment 2]"]
        assert _descriptions(db.rows, "Taxes") == [
            "Tax for Coat (qty: 1)", "Tax for Coat (qty: 1) [fulfillment 2]"]
        assert _net(db.rows) == {"Sales": 200, "Discounts": -20, "Taxes": 16}  # the full line, once
        assert [r["shop_amount"] for r in _db_rows(db, "Discounts")] == [-10.00, -10.00]
        assert [r["shop_amount"] for r in _db_rows(db, "Taxes")] == [8.00, 8.00]
        assert {r["status"] for r in db.rows} == {"success"}

    def test_the_first_fulfillment_is_untagged_even_when_it_is_the_higher_id(self, run_order):
        """The tag follows processing order, not the fulfillment id: first seen stays plain."""
        shipped = _unit_line(1, line_id=111)
        rows = run_order(_order_json(
            [_fulfillment(9, "success", SHIPPED_AT, [shipped]), _fulfillment(4, "success", SHIPPED_AT, [shipped])],
            [_unit_line(2, line_id=111)],
        ))
        assert _descriptions(rows, "Sales") == ["Coat Gross HT (qty: 1)", "Coat Gross HT (qty: 1) [fulfillment 4]"]
        assert not any("[fulfillment 9]" in r["transaction_description"] for r in rows)

    def test_different_second_split_has_no_fulfillment_tag(self, run_order, db):
        """Shape of #20020: same line shipped twice at different created_at => dates keep the rows apart."""
        txs = run_order(self._split_order(SHIPPED_AT_2))
        stats = pt.process_transactions(txs)

        assert len(_sale_side(txs)) == 6
        _no_row_lost(stats, db, txs)
        assert not any("[fulfillment" in r["description"] for r in db.rows)
        assert _descriptions(db.rows, "Sales") == ["Coat Gross HT (qty: 1)"] * 2
        assert _descriptions(db.rows, "Discounts") == ["Discount index 0 for Coat (qty: 1)"] * 2
        assert _descriptions(db.rows, "Taxes") == ["Tax for Coat (qty: 1)"] * 2
        assert _net(db.rows) == {"Sales": 200, "Discounts": -20, "Taxes": 16}

    def test_twin_lines_and_same_second_split_get_both_tags(self, run_order, db):
        """Line 111 (qty 2) split in two same-second fulfillments + twin line 333 shipped with the first."""
        shipped_a, shipped_b = _unit_line(1, line_id=111), _unit_line(1, line_id=333)
        txs = run_order(_order_json(
            [
                _fulfillment(1, "success", SHIPPED_AT, [shipped_a, shipped_b]),
                _fulfillment(2, "success", SHIPPED_AT, [shipped_a]),
            ],
            [_unit_line(2, line_id=111), _unit_line(1, line_id=333)],
        ))
        stats = pt.process_transactions(txs)

        assert len(_sale_side(txs)) == 9
        _no_row_lost(stats, db, txs)
        assert _descriptions(db.rows, "Sales") == [
            "Coat Gross HT (qty: 1) [line 111]",
            "Coat Gross HT (qty: 1) [line 111] [fulfillment 2]",   # line tag first, then fulfillment tag
            "Coat Gross HT (qty: 1) [line 333]",                   # other line, same second: untagged
        ]
        assert _descriptions(db.rows, "Discounts") == [
            "Discount index 0 for Coat (qty: 1) [line 111]",
            "Discount index 0 for Coat (qty: 1) [line 111] [fulfillment 2]",
            "Discount index 0 for Coat (qty: 1) [line 333]",
        ]
        assert _descriptions(db.rows, "Taxes") == [
            "Tax for Coat (qty: 1) [line 111]",
            "Tax for Coat (qty: 1) [line 111] [fulfillment 2]",
            "Tax for Coat (qty: 1) [line 333]",
        ]
        assert _net(db.rows) == {"Sales": 300, "Discounts": -40, "Taxes": 32}  # 111 shipped 1+1 (disc 10+10, tax 8+8) + 333 (disc 20, tax 16)

    def test_two_lines_in_the_same_fulfillment_do_not_trigger_the_tag(self, run_order):
        """Same created_at alone is not enough: the key is (line id, created_at)."""
        coat = _unit_line(1, line_id=111)
        scarf = _unit_line(1, price=50.00, disc=5.00, tax=4.00, line_id=222, product_id=2, variant_id=20, name="Scarf")
        rows = run_order(_order_json([_fulfillment(1, "success", SHIPPED_AT, [coat, scarf])], [coat, scarf]))
        assert len(_sale_side(rows)) == 6
        assert not any("[fulfillment" in r["transaction_description"] for r in rows)

    def test_cancelled_same_second_fulfillment_does_not_tag_the_real_one(self, run_order):
        shipped = _unit_line(1, line_id=111)
        rows = run_order(_order_json(
            [_fulfillment(1, "cancelled", SHIPPED_AT, [shipped]), _fulfillment(2, "success", SHIPPED_AT, [shipped])],
            [_unit_line(1, line_id=111)],
        ))
        assert len(_sale_side(rows)) == 3
        assert not any("[fulfillment" in r["transaction_description"] for r in rows)

    def test_three_same_second_fulfillments_get_distinct_tags(self, run_order, db):
        shipped = _unit_line(1, line_id=111)
        txs = run_order(_order_json(
            [_fulfillment(i, "success", SHIPPED_AT, [shipped]) for i in (1, 2, 3)],
            [_unit_line(3, line_id=111)],
        ))
        stats = pt.process_transactions(txs)

        _no_row_lost(stats, db, txs)
        assert _descriptions(db.rows, "Sales") == [
            "Coat Gross HT (qty: 1)",
            "Coat Gross HT (qty: 1) [fulfillment 2]",
            "Coat Gross HT (qty: 1) [fulfillment 3]",
        ]
        assert _net(db.rows) == {"Sales": 300, "Discounts": -20, "Taxes": 16}

    def test_rerunning_the_same_second_split_is_idempotent(self, run_order, db):
        txs = run_order(self._split_order(SHIPPED_AT))
        pt.process_transactions(txs)
        first = db.snapshot()
        stats = pt.process_transactions(txs)

        assert len(first) == 7  # 6 sale-side rows + Payments
        assert db.snapshot() == first
        assert stats["updated"] == 0 and stats["errors"] == []


# ---------------------------------------------------------------------------
# 11. money_times_qty: unit price x quantity rounded to the currency unit
#     Naive floats give 129.95 * 3 = 389.84999999999997 and 64.3 * 3 = 192.89999999999998.
# ---------------------------------------------------------------------------

class TestMoneyTimesQty:

    def test_premise_naive_float_multiplication_is_inexact(self):
        # If this ever stops being true the exact-value tests below would be vacuous.
        assert 129.95 * 3 != 389.85
        assert 64.3 * 3 != 192.9
        assert 0.1 * 3 != 0.3
        assert 1.1 * 3 != 3.3

    @pytest.mark.parametrize(
        "unit, qty, expected",
        [
            (129.95, 3, 389.85),
            (64.3, 3, 192.9),
            (0.1, 3, 0.3),
            (1.1, 3, 3.3),
            (19.99, 3, 59.97),
            (129.95, 1, 129.95),
            (129.95, 0, 0.0),
            (0.0, 5, 0.0),
        ],
    )
    def test_usd_result_is_the_exact_cent_amount(self, unit, qty, expected):
        got = pt.money_times_qty(unit, qty, "USD")
        assert got == expected
        assert repr(got) == repr(expected)  # no trailing 0000000001 noise
        assert isinstance(got, float)

    def test_repr_of_the_two_reference_cases(self):
        assert repr(pt.money_times_qty(129.95, 3, "USD")) == "389.85"
        assert repr(pt.money_times_qty(64.3, 3, "EUR")) == "192.9"

    @pytest.mark.parametrize("currency", [None, "", "usd", "EUR", "GBP", "CAD"])
    def test_non_zero_decimal_currencies_keep_cents(self, currency):
        assert pt.money_times_qty(129.95, 3, currency) == 389.85
        assert pt.money_times_qty(1234.5, 3, currency) == 3703.5  # NOT rounded to whole units

    def test_currency_argument_is_optional(self):
        assert pt.money_times_qty(129.95, 3) == 389.85

    def test_jpy_is_rounded_to_whole_units(self):
        assert pt.money_times_qty(1500, 3, "JPY") == 4500.0
        assert pt.money_times_qty(1234.5, 3, "JPY") == 3704.0   # 3703.5 -> half up
        assert float(pt.money_times_qty(1234.5, 3, "JPY")).is_integer()

    def test_jpy_is_case_insensitive(self):
        assert pt.money_times_qty(1234.5, 3, "jpy") == 3704.0

    @pytest.mark.parametrize("currency", sorted(pt.ZERO_DECIMAL_CURRENCIES))
    def test_every_zero_decimal_currency_is_rounded_to_whole_units(self, currency):
        assert pt.money_times_qty(333.5, 3, currency) == 1001.0  # 1000.5 -> half up
        assert pt.money_times_qty(333.5, 3, "USD") == 1000.5

    def test_rounding_is_half_up_not_bankers(self):
        assert pt.money_times_qty(1.005, 1, "USD") == 1.01   # float 1.005 is 1.00499999...; str() is "1.005"
        assert pt.money_times_qty(2.675, 1, "USD") == 2.68
        assert pt.money_times_qty(100.5, 1, "JPY") == 101.0  # banker's rounding would give 100
        assert pt.money_times_qty(2.5, 1, "JPY") == 3.0

    def test_matches_exact_integer_cent_arithmetic_over_a_grid(self):
        for cents in range(1, 20000, 37):
            for qty in range(1, 10):
                assert pt.money_times_qty(cents / 100, qty, "USD") == (cents * qty) / 100, (cents, qty)


def _priced_line(qty, shop_price, pres_price, shop_cur="USD", pres_cur="USD",
                 line_id=LINE_ID, product_id=1, variant_id=10, name="Coat"):
    """A line without discounts or taxes whose price_set has its own shop / presentment amounts and currencies."""
    li = _fulfillment_line(line_id, product_id, variant_id, qty, shop_price, [], [], name)
    li["price_set"] = _price_set(shop_price, pres_price, shop_cur=shop_cur, pres_cur=pres_cur)
    return li


class TestMoneyTimesQtyInRows:
    """The rounding is applied to shipped sales_gross, pending sales_gross and refund line rows."""

    # 129.95 USD / 64.30 EUR (the rate is irrelevant here): 3 units are 389.85 / 192.9 once rounded
    @staticmethod
    def _line(qty):
        return _priced_line(qty, 129.95, 64.30, pres_cur="EUR")

    @staticmethod
    def _assert_exact(row, sign=1):
        assert row["shop_amount"] == sign * 389.85
        assert repr(row["shop_amount"]) == repr(sign * 389.85)
        assert row["amount_currency"] == sign * 192.9
        assert repr(row["amount_currency"]) == repr(sign * 192.9)
        assert row["quantity"] == 3

    def test_shipped_sales_gross(self, run_order):
        line = self._line(3)
        rows = run_order(_order_json([_fulfillment(1, "success", SHIPPED_AT, [line])], [line]))

        sales = _rows(rows, "Sales")
        assert len(sales) == 1 and sales[0]["status"] == "success"
        self._assert_exact(sales[0])

    def test_pending_sales_gross_of_a_fully_unshipped_line(self, run_order):
        rows = run_order(_order_json([], [self._line(3)]))

        sales = _rows(rows, "Sales")
        assert len(sales) == 1 and sales[0]["status"] == "pending"
        self._assert_exact(sales[0])

    def test_pending_and_shipped_parts_of_a_partially_shipped_line(self, run_order):
        shipped = self._line(3)
        rows = run_order(_order_json([_fulfillment(1, "success", SHIPPED_AT, [shipped])], [self._line(7)]))

        self._assert_exact(_success(rows, "Sales")[0])
        pending = _pending(rows, "Sales")
        assert len(pending) == 1 and pending[0]["quantity"] == 4
        assert pending[0]["shop_amount"] == 519.8       # 4 x 129.95
        assert pending[0]["amount_currency"] == 257.2   # 4 x 64.30

    def test_refund_line_row_of_the_whole_line(self, run_order):
        line = self._line(3)
        rows = run_order(
            _refund_order([], [line], [9]),
            refunds={9: _refund_payload(9, [(line, 3, "return")])},
        )

        returns = _refund_side(rows, account_type="Returns")
        assert len(returns) == 1
        self._assert_exact(returns[0], sign=-1)

    def test_refund_line_row_of_part_of_a_larger_line(self, run_order):
        """3 of 5 units refunded: the row is unit price x 3, not the 5-unit line amount."""
        line = self._line(5)
        rows = run_order(
            _refund_order([], [line], [9]),
            refunds={9: _refund_payload(9, [(line, 3, "return")])},
        )

        returns = _refund_side(rows, account_type="Returns")
        assert len(returns) == 1
        self._assert_exact(returns[0], sign=-1)

    @pytest.mark.parametrize("shop_cur, pres_cur", [("USD", "JPY"), ("JPY", "USD")])
    @pytest.mark.parametrize("path", ["shipped", "pending", "refund"])
    def test_each_amount_is_rounded_to_the_unit_of_its_own_currency(self, run_order, path, shop_cur, pres_cur):
        """JPY side: whole yen (1234.50 x 3 = 3703.5 -> 3704). USD side keeps cents (8.37 x 3 = 25.11)."""
        prices = {"USD": 8.37, "JPY": 1234.50}
        line = _priced_line(3, prices[shop_cur], prices[pres_cur], shop_cur=shop_cur, pres_cur=pres_cur)
        expected = {"USD": 25.11, "JPY": 3704.0}

        if path == "shipped":
            row = _rows(run_order(_order_json([_fulfillment(1, "success", SHIPPED_AT, [line])], [line])), "Sales")[0]
            sign = 1
        elif path == "pending":
            row = _rows(run_order(_order_json([], [line])), "Sales")[0]
            sign = 1
        else:
            rows = run_order(_refund_order([], [line], [9]), refunds={9: _refund_payload(9, [(line, 3, "return")])})
            row = _refund_side(rows, account_type="Returns")[0]
            sign = -1

        assert row["shop_amount"] == sign * expected[shop_cur]
        assert row["amount_currency"] == sign * expected[pres_cur]
        assert row["transaction_currency"] == pres_cur
        whole_key = "shop_amount" if shop_cur == "JPY" else "amount_currency"
        assert float(row[whole_key]).is_integer()


# ---------------------------------------------------------------------------
# 12. Payments / Refunds rows (section 3.b): rate and shop currency come from total_price_set
#     rate = total_price_set.presentment / total_price_set.shop, shop currency = shop_money.currency_code.
#     Fallback (total missing or an amount is 0): the value left over by the last processed line.
#     Scenario: store in USD, customer pays in CAD.
# ---------------------------------------------------------------------------

_MISSING = object()


def _total_set(shop, pres, shop_cur="USD", pres_cur="CAD"):
    return {"shop_money": _money(shop, shop_cur), "presentment_money": _money(pres, pres_cur)}


def _with_total(order_json, total_set):
    if total_set is not _MISSING:
        order_json["order"]["total_price_set"] = total_set
    return order_json


def _tx(tx_id, kind, amount, currency, created_at="2026-10-01T09:05:00-04:00"):
    return {
        "id": tx_id, "status": "success", "kind": kind, "amount": f"{amount:.2f}", "currency": currency,
        "gateway": "shopify_payments", "created_at": created_at,
        "payment_details": {"payment_method_name": "visa"},
    }


def _tx_json(*txs):
    return {"transactions": list(txs)}


def _cad_line(qty, shop, pres, tax=None, line_id=LINE_ID, product_id=1, variant_id=10, name="Coat"):
    """Line priced `shop` USD / `pres` CAD with at most one tax line `tax=(shop, pres)` in CAD."""
    taxes = [] if tax is None else [("VAT", tax[0], tax[1], "CAD")]
    li = _fulfillment_line(line_id, product_id, variant_id, qty, shop, [], taxes, name)
    li["price_set"] = _price_set(shop, pres, pres_cur="CAD")
    return li


def _shipped(lines, total_set):
    """Order whose lines are all shipped in one fulfillment."""
    return _with_total(_order_json([_fulfillment(1, "success", SHIPPED_AT, lines)], lines), total_set)


def _payments(rows):
    return _rows(rows, "Payments")


def _refund_txs(rows):
    return _rows(rows, "Refunds")


class TestPaymentsRowExchangeRate:

    def test_zero_tax_line_does_not_force_the_payments_rate_to_one(self, run_order):
        """Regression: the rate left over by a 0.00 / 0.00 tax line was 1.0, so main booked 135.00 USD for a 100.00 USD sale."""
        line = _cad_line(1, 100.00, 135.00, tax=(0.00, 0.00))
        rows = run_order(_shipped([line], _total_set(100.00, 135.00)), _tx_json(_tx(1, "capture", 135.00, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(135.00 / 100.00, rel=1e-12)
        assert pay["exchange_rate"] != 1.0
        assert pay["shop_amount"] == pytest.approx(100.00)
        assert pay["shop_amount"] != 135.00
        assert pay["amount_currency"] == 135.00
        assert pay["transaction_currency"] == "CAD"
        assert pay["shop_currency"] == "USD"
        # the payment equals the sale in shop currency
        assert pay["shop_amount"] == pytest.approx(_rows(rows, "Sales")[0]["shop_amount"])

    @pytest.mark.parametrize("tax", [None, (0.00, 0.00), (8.00, 8.00), (8.00, 11.20)], ids=["no-tax", "zero-tax", "tax-rate-1", "tax-rate-1.4"])
    def test_rate_is_the_order_total_rate_whatever_the_line_tax(self, run_order, tax):
        # Price rate is 1.35, total rate is 146.20 / 108.00 = 1.3537...: the row must follow the total.
        line = _cad_line(1, 100.00, 135.00, tax=tax)
        rows = run_order(_shipped([line], _total_set(108.00, 146.20)), _tx_json(_tx(1, "capture", 146.20, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(146.20 / 108.00, rel=1e-12)
        assert pay["exchange_rate"] != pytest.approx(1.35, rel=1e-6)
        assert pay["shop_amount"] == pytest.approx(108.00)
        assert pay["amount_currency"] == 146.20

    @staticmethod
    def _two_rate_lines():
        # Coat 100 USD / 135 CAD (1.35), Scarf 50 USD / 70 CAD (1.4) with a 4 USD / 6 CAD tax (1.5)
        coat = _cad_line(1, 100.00, 135.00, tax=(0.00, 0.00), line_id=111, product_id=1, variant_id=10, name="Coat")
        scarf = _cad_line(1, 50.00, 70.00, tax=(4.00, 6.00), line_id=222, product_id=2, variant_id=20, name="Scarf")
        return coat, scarf

    @pytest.mark.parametrize("fulfilled", [True, False], ids=["shipped", "unshipped"])
    def test_line_order_does_not_change_the_payments_row(self, run_order, fulfilled):
        tx_json = _tx_json(_tx(1, "capture", 211.00, "CAD"))
        results = []
        for swap in (False, True):
            coat, scarf = self._two_rate_lines()
            lines = [scarf, coat] if swap else [coat, scarf]
            total = _total_set(154.00, 211.00)  # 100 + 50 + 4 USD, 135 + 70 + 6 CAD
            order = _shipped(lines, total) if fulfilled else _with_total(_order_json([], lines), total)
            results.append(_payments(run_order(order, tx_json)))

        assert len(results[0]) == len(results[1]) == 1
        assert results[0] == results[1]
        assert results[0][0]["exchange_rate"] == pytest.approx(211.00 / 154.00, rel=1e-12)
        assert results[0][0]["shop_amount"] == pytest.approx(154.00)

    def test_rate_comes_from_the_total_even_when_it_differs_from_every_line_rate(self, run_order):
        """Single line at 1.35, total at 149.60 / 110.00 = 1.36 (shipping rounded differently)."""
        line = _cad_line(1, 100.00, 135.00)
        rows = run_order(_shipped([line], _total_set(110.00, 149.60)), _tx_json(_tx(1, "capture", 149.60, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(1.36, rel=1e-12)
        assert pay["shop_amount"] == pytest.approx(110.00)  # 110.81 with the line rate

    def test_shop_currency_comes_from_total_when_lines_have_no_currency_code(self, run_order):
        line = _cad_line(1, 100.00, 135.00)
        del line["price_set"]["shop_money"]["currency_code"]
        rows = run_order(_shipped([line], _total_set(100.00, 135.00)), _tx_json(_tx(1, "capture", 135.00, "CAD")))

        (pay,) = _payments(rows)
        assert pay["shop_currency"] == "USD"
        assert pay["shop_amount"] == pytest.approx(100.00)  # CAD != USD so the amount is converted

    def test_payment_in_shop_currency_is_not_converted(self, run_order):
        """shop_currency must be the SHOP code (USD): with the presentment code (CAD) this USD payment would be divided by the rate."""
        line = _cad_line(1, 100.00, 135.00)
        rows = run_order(_shipped([line], _total_set(100.00, 135.00)), _tx_json(_tx(1, "capture", 100.00, "USD")))

        (pay,) = _payments(rows)
        assert pay["shop_currency"] == "USD"
        assert pay["shop_amount"] == 100.00
        assert pay["amount_currency"] is None

    def test_plain_usd_order_is_unchanged(self, run_order):
        line = _fulfillment_line(LINE_ID, 1, 10, 1, 100.00, [], [("State tax", 8.00, 8.00, "USD")], "Coat")
        rows = run_order(_shipped([line], _total_set(108.00, 108.00, pres_cur="USD")), _tx_json(_tx(1, "capture", 108.00, "USD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == 1.0
        assert pay["shop_amount"] == 108.00
        assert pay["amount_currency"] is None
        assert pay["shop_currency"] == "USD"

    def test_rerun_is_idempotent(self, run_order):
        order = _shipped([_cad_line(1, 100.00, 135.00, tax=(0.00, 0.00))], _total_set(110.00, 149.60))
        tx_json = _tx_json(_tx(1, "capture", 149.60, "CAD"), _tx(2, "refund", 27.20, "CAD", "2026-10-06T09:00:00-04:00"))
        assert run_order(order, tx_json) == run_order(order, tx_json)


class TestPaymentsRowFallback:
    """No usable total_price_set: the previous behaviour (rate and currency of the last processed line) is kept."""

    FALLBACK_TOTALS = {
        "missing-key": _MISSING,
        # NOT covered: total_price_set = null / amount = null. Section 3.b tolerates them but the duties /
        # shipping extractors (calculate_exchange_rate) crash on them first; Shopify never sends nulls there.
        "empty": {},
        "shop-amount-zero": _total_set(0.00, 135.00),
        "presentment-amount-zero": _total_set(100.00, 0.00),
        "presentment-missing": {"shop_money": _money(100.00, "USD")},
        "shop-missing": {"presentment_money": _money(135.00, "CAD")},
    }

    @pytest.mark.parametrize("name", sorted(FALLBACK_TOTALS))
    def test_falls_back_to_the_line_rate_without_crashing(self, run_order, name):
        line = _cad_line(1, 100.00, 135.00, tax=(0.00, 0.00))
        rows = run_order(_shipped([line], self.FALLBACK_TOTALS[name]), _tx_json(_tx(1, "capture", 135.00, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(1.35, rel=1e-12)
        assert pay["shop_currency"] == "USD"
        assert pay["shop_amount"] == pytest.approx(100.00)
        assert pay["amount_currency"] == 135.00

    @pytest.mark.parametrize("swap, last_rate", [(False, 70.00 / 50.00), (True, 135.00 / 100.00)], ids=["scarf-last", "coat-last"])
    def test_fallback_value_is_the_one_of_the_last_processed_line(self, run_order, swap, last_rate):
        coat, scarf = TestPaymentsRowExchangeRate._two_rate_lines()
        lines = [scarf, coat] if swap else [coat, scarf]
        rows = run_order(_shipped(lines, _MISSING), _tx_json(_tx(1, "capture", 135.00, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(last_rate, rel=1e-12)

    def test_fallback_after_an_unshipped_line(self, run_order):
        rows = run_order(_with_total(_order_json([], [_cad_line(1, 100.00, 135.00)]), {}), _tx_json(_tx(1, "capture", 135.00, "CAD")))
        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(1.35, rel=1e-12)

    def test_total_without_a_currency_code_keeps_the_line_currency(self, run_order):
        total = _total_set(108.00, 146.20)
        del total["shop_money"]["currency_code"]
        rows = run_order(_shipped([_cad_line(1, 100.00, 135.00)], total), _tx_json(_tx(1, "capture", 146.20, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(146.20 / 108.00, rel=1e-12)  # amounts are still used
        assert pay["shop_currency"] == "USD"                                     # from the line

    def test_order_without_lines_uses_the_total(self, run_order):
        """No line leaves a rate behind: the total is then the only source."""
        rows = run_order(_with_total(_order_json([], []), _total_set(110.00, 149.60)), _tx_json(_tx(1, "capture", 149.60, "CAD")))

        (pay,) = _payments(rows)
        assert pay["exchange_rate"] == pytest.approx(149.60 / 110.00, rel=1e-12)
        assert pay["shop_currency"] == "USD"
        assert pay["shop_amount"] == pytest.approx(110.00)


class TestRefundTransactionRow:

    def _rows(self, run_order, refund_amount):
        line = _cad_line(1, 100.00, 135.00, tax=(0.00, 0.00))
        tx_json = _tx_json(
            _tx(1, "capture", 149.60, "CAD"),
            _tx(2, "refund", refund_amount, "CAD", created_at="2026-10-06T09:00:00-04:00"),
        )
        return run_order(_shipped([line], _total_set(110.00, 149.60)), tx_json)

    def test_refund_row_is_negative_and_uses_the_total_rate(self, run_order):
        rows = self._rows(run_order, 27.20)

        (pay,) = _payments(rows)
        (ref,) = _refund_txs(rows)
        assert ref["type"] == "refund" and ref["transaction_description"] == "TX 2"
        assert ref["shop_amount"] == pytest.approx(-20.00)   # 27.20 / 1.36
        assert ref["amount_currency"] == -27.20
        assert ref["transaction_currency"] == "CAD"
        assert ref["shop_currency"] == "USD"
        assert ref["exchange_rate"] == pytest.approx(149.60 / 110.00, rel=1e-12)
        assert ref["exchange_rate"] == pay["exchange_rate"]
        assert pay["shop_amount"] == pytest.approx(110.00)

    def test_full_refund_cancels_the_payment_in_both_currencies(self, run_order):
        rows = self._rows(run_order, 149.60)

        (pay,) = _payments(rows)
        (ref,) = _refund_txs(rows)
        assert pay["shop_amount"] + ref["shop_amount"] == pytest.approx(0.0, abs=1e-9)
        assert pay["amount_currency"] + ref["amount_currency"] == pytest.approx(0.0, abs=1e-9)

    def test_refund_row_falls_back_like_the_payment_without_a_total(self, run_order):
        line = _cad_line(1, 100.00, 135.00, tax=(0.00, 0.00))
        tx_json = _tx_json(_tx(1, "capture", 135.00, "CAD"), _tx(2, "refund", 27.00, "CAD", "2026-10-06T09:00:00-04:00"))
        rows = run_order(_shipped([line], _MISSING), tx_json)

        (ref,) = _refund_txs(rows)
        assert ref["exchange_rate"] == pytest.approx(1.35, rel=1e-12)
        assert ref["shop_amount"] == pytest.approx(-20.00)
        assert ref["amount_currency"] == -27.00


# ---------------------------------------------------------------------------
# 13. round_money on the taxes_included subtractions (shipped / pending sales_gross, refund line row)
#     389.85 - 43.33 = 346.52000000000004 in floats: the row must hold the exact currency amount.
# ---------------------------------------------------------------------------

# Per currency: unit price, the two tax lines of the whole line (qty 3), and the expected net-of-tax amount.
#   USD: 3 x 129.95 = 389.85 ; taxes 21.66 + 21.67 = 43.33 ; net 346.52
#   JPY: 3 x 1501   = 4503   ; taxes 100.25 + 100.25 = 200.5 ; net 4302.5 -> 4303 (half up, whole yen)
_TAXED = {
    "USD": {"price": 129.95, "taxes": [21.66, 21.67], "gross": 389.85, "tax_total": 43.33, "net": 346.52},
    "JPY": {"price": 1501, "taxes": [100.25, 100.25], "gross": 4503.0, "tax_total": 200.5, "net": 4303.0},
}


def _taxed_line(qty, shop_cur="USD", pres_cur="USD", line_id=LINE_ID):
    """Line of `qty` units priced per `_TAXED`; shop and presentment sides may use different currencies."""
    s, p = _TAXED[shop_cur], _TAXED[pres_cur]
    taxes = [(f"Tax {i}", s["taxes"][i], p["taxes"][i], pres_cur) for i in range(2)]
    li = _fulfillment_line(line_id, 1, 10, qty, s["price"], [], taxes, "Coat")
    li["price_set"] = _price_set(s["price"], p["price"], shop_cur=shop_cur, pres_cur=pres_cur)
    for t in li["tax_lines"]:
        t["price_set"]["shop_money"]["currency_code"] = shop_cur
    return li


def _taxed_rows(run_order, path, shop_cur, pres_cur, taxes_included=True):
    """Rows of a qty-3 `_taxed_line` order for `path` in shipped / pending / refund."""
    line = _taxed_line(3, shop_cur, pres_cur)
    if path == "shipped":
        order = _order_json([_fulfillment(1, "success", SHIPPED_AT, [line])], [line], taxes_included=taxes_included)
        return run_order(order)
    if path == "pending":
        return run_order(_order_json([], [line], taxes_included=taxes_included))
    return run_order(
        _refund_order([], [line], [9], taxes_included=taxes_included),
        refunds={9: _refund_payload(9, [(line, 3, "return")])},
    )


def _gross_row(rows, path):
    """The sales_gross row (Sales) or the refunded line row (Returns) of `_taxed_rows`."""
    if path == "refund":
        (row,) = _refund_side(rows, account_type="Returns")
    else:
        (row,) = _rows(rows, "Sales")
    return row


class TestTaxesIncludedRounding:

    def test_premise_naive_float_subtraction_is_inexact(self):
        # If this stops being true the exact-value tests below would be vacuous.
        assert 389.85 - (21.66 + 21.67) != 346.52
        assert -389.85 + (21.66 + 21.67) != -346.52
        assert 389.85 - (21.66 + 21.67) == 346.52000000000004

    @pytest.mark.parametrize("path, sign", [("shipped", 1), ("pending", 1), ("refund", -1)])
    def test_129_95_x3_with_taxes_21_66_and_21_67_is_exactly_346_52(self, run_order, path, sign):
        rows = _taxed_rows(run_order, path, "USD", "USD")
        row = _gross_row(rows, path)

        assert row["quantity"] == 3
        assert row["shop_amount"] == sign * 346.52
        assert row["amount_currency"] == sign * 346.52
        assert repr(row["shop_amount"]) == repr(sign * 346.52)         # not 346.52000000000004
        assert repr(row["amount_currency"]) == repr(sign * 346.52)
        if path != "refund":
            assert row["status"] == ("success" if path == "shipped" else "pending")

    def test_gross_ht_plus_taxes_gives_back_the_taxes_included_price(self, run_order):
        rows = _taxed_rows(run_order, "shipped", "USD", "USD")
        taxes = _rows(rows, "Taxes")

        assert sorted(r["shop_amount"] for r in taxes) == [21.66, 21.67]
        total = Decimal(str(_rows(rows, "Sales")[0]["shop_amount"])) + _dsum(r["shop_amount"] for r in taxes)
        assert total == Decimal("389.85")

    @pytest.mark.parametrize("path", ["shipped", "pending"])
    def test_refund_row_mirrors_the_sale_row_exactly(self, run_order, path):
        sale = _gross_row(_taxed_rows(run_order, path, "USD", "USD"), path)
        ret = _gross_row(_taxed_rows(run_order, "refund", "USD", "USD"), "refund")
        assert Decimal(str(sale["shop_amount"])) + Decimal(str(ret["shop_amount"])) == 0
        assert Decimal(str(sale["amount_currency"])) + Decimal(str(ret["amount_currency"])) == 0

    @pytest.mark.parametrize("path", ["shipped", "pending", "refund"])
    @pytest.mark.parametrize("shop_cur, pres_cur", [("USD", "USD"), ("JPY", "JPY"), ("USD", "JPY"), ("JPY", "USD")])
    def test_each_side_is_rounded_to_the_unit_of_its_own_currency(self, run_order, path, shop_cur, pres_cur):
        """JPY side: whole yen, 4302.5 -> 4303 (half up). USD side: cents, 346.52."""
        sign = -1 if path == "refund" else 1
        row = _gross_row(_taxed_rows(run_order, path, shop_cur, pres_cur), path)

        assert row["shop_amount"] == sign * _TAXED[shop_cur]["net"]
        assert row["amount_currency"] == sign * _TAXED[pres_cur]["net"]
        assert row["transaction_currency"] == pres_cur
        if shop_cur == "JPY":
            assert float(row["shop_amount"]).is_integer()
        if pres_cur == "JPY":
            assert float(row["amount_currency"]).is_integer()
        if shop_cur == "USD":
            assert repr(row["shop_amount"]) == repr(sign * 346.52)
        if pres_cur == "USD":
            assert repr(row["amount_currency"]) == repr(sign * 346.52)

    @pytest.mark.parametrize("path", ["shipped", "pending"])
    def test_taxes_excluded_leaves_the_gross_amount_untouched(self, run_order, path):
        row = _gross_row(_taxed_rows(run_order, path, "USD", "USD", taxes_included=False), path)
        assert row["shop_amount"] == 389.85
        assert row["amount_currency"] == 389.85

    def test_rerun_is_idempotent(self, run_order):
        assert _taxed_rows(run_order, "shipped", "USD", "USD") == _taxed_rows(run_order, "shipped", "USD", "USD")
        assert _taxed_rows(run_order, "refund", "JPY", "USD") == _taxed_rows(run_order, "refund", "JPY", "USD")


# ---------------------------------------------------------------------------
# 14. Payments / Refunds conversion (section 3.b) rounded to the shop currency unit
#     143.85 / 1.37 = 104.99999999999999 in floats.
# ---------------------------------------------------------------------------

def _payment_order(total_set, *txs):
    """Order without lines (the amounts of the Payments row only depend on the total rate)."""
    return _with_total(_order_json([], []), total_set), _tx_json(*txs)


class TestPaymentsConversionRounding:

    CAD_TOTAL = _total_set(100.00, 137.00)   # 137.00 / 100.00 is exactly the float 1.37

    def test_premise_naive_division_is_inexact(self):
        assert 137.00 / 100.00 == 1.37
        assert 143.85 / 1.37 != 105.0
        assert 143.85 / 1.37 == 104.99999999999999

    def test_143_85_cad_at_1_37_is_exactly_105(self, run_order):
        order, tx_json = _payment_order(self.CAD_TOTAL, _tx(1, "capture", 143.85, "CAD"))
        (pay,) = _payments(run_order(order, tx_json))

        assert pay["shop_amount"] == 105.0
        assert repr(pay["shop_amount"]) == "105.0"          # not 104.99999999999999
        assert pay["amount_currency"] == 143.85
        assert pay["exchange_rate"] == 1.37                 # the rate itself is not rounded
        assert pay["transaction_currency"] == "CAD" and pay["shop_currency"] == "USD"

    def test_143_85_cad_refund_is_exactly_minus_105(self, run_order):
        order, tx_json = _payment_order(
            self.CAD_TOTAL,
            _tx(1, "capture", 143.85, "CAD"),
            _tx(2, "refund", 143.85, "CAD", created_at="2026-10-06T09:00:00-04:00"),
        )
        rows = run_order(order, tx_json)
        (pay,), (ref,) = _payments(rows), _refund_txs(rows)

        assert ref["shop_amount"] == -105.0
        assert repr(ref["shop_amount"]) == "-105.0"
        assert ref["amount_currency"] == -143.85
        assert Decimal(str(pay["shop_amount"])) + Decimal(str(ref["shop_amount"])) == 0

    def test_usd_shop_amount_keeps_cents(self, run_order):
        """143.86 / 1.37 = 105.0072...: cents, never whole units (guards against a zero-decimal unit)."""
        order, tx_json = _payment_order(self.CAD_TOTAL, _tx(1, "capture", 143.86, "CAD"))
        (pay,) = _payments(run_order(order, tx_json))
        assert pay["shop_amount"] == 105.01

    def test_jpy_shop_amount_is_whole_yen(self, run_order):
        """Shop JPY, customer pays USD: rate 100.50 / 15000 = 0.0067; 100.51 USD -> 15001.49 -> 15001 yen."""
        total = _total_set(15000.00, 100.50, shop_cur="JPY", pres_cur="USD")
        order, tx_json = _payment_order(
            total,
            _tx(1, "capture", 100.51, "USD"),
            _tx(2, "refund", 100.51, "USD", created_at="2026-10-06T09:00:00-04:00"),
        )
        rows = run_order(order, tx_json)
        (pay,), (ref,) = _payments(rows), _refund_txs(rows)

        assert pay["shop_currency"] == ref["shop_currency"] == "JPY"
        assert pay["shop_amount"] == 15001.0 and float(pay["shop_amount"]).is_integer()
        assert ref["shop_amount"] == -15001.0
        assert pay["amount_currency"] == 100.51 and ref["amount_currency"] == -100.51

    def test_payment_in_shop_currency_is_not_converted_or_rounded(self, run_order):
        order, tx_json = _payment_order(self.CAD_TOTAL, _tx(1, "capture", 100.50, "USD"))
        (pay,) = _payments(run_order(order, tx_json))
        assert pay["shop_amount"] == 100.50
        assert pay["amount_currency"] is None


# ---------------------------------------------------------------------------
# 15. Order without lines and without a usable total_price_set: rate 1.0, shop currency = order currency.
#     Regression: section 3.b raised UnboundLocalError (exchange_rate / shop_currency never assigned).
# ---------------------------------------------------------------------------

def _bare_order(currency=_MISSING, total=_MISSING):
    order = _with_total(_order_json([], []), total)
    if currency is not _MISSING:
        order["order"]["currency"] = currency
    return order


UNUSABLE_TOTALS = {
    "missing-key": _MISSING,
    "empty": {},
    "both-zero": _total_set(0.00, 0.00, pres_cur="EUR"),
}


class TestOrderWithoutLinesAndTotal:

    @pytest.mark.parametrize("name", sorted(UNUSABLE_TOTALS))
    def test_capture_does_not_crash_and_books_payments_at_rate_one_in_the_order_currency(self, run_order, name):
        order = _bare_order("EUR", UNUSABLE_TOTALS[name])
        rows = run_order(order, _tx_json(_tx(1, "capture", 80.00, "EUR")))

        (pay,) = rows                      # nothing else is booked
        assert pay["account_type"] == "Payments" and pay["transaction_description"] == "TX 1"
        assert pay["exchange_rate"] == 1.0
        assert pay["shop_currency"] == "EUR"
        assert pay["transaction_currency"] == "EUR"
        assert pay["shop_amount"] == 80.00
        assert pay["amount_currency"] is None          # same currency as the shop: no conversion

    def test_capture_in_another_currency_is_booked_one_to_one_at_rate_one(self, run_order):
        rows = run_order(_bare_order("EUR"), _tx_json(_tx(1, "capture", 80.00, "USD")))

        (pay,) = rows
        assert pay["exchange_rate"] == 1.0
        assert pay["shop_currency"] == "EUR"
        assert pay["transaction_currency"] == "USD"
        assert pay["shop_amount"] == 80.00 and pay["amount_currency"] == 80.00

    def test_refund_transaction_is_negative_at_rate_one(self, run_order):
        rows = run_order(
            _bare_order("EUR"),
            _tx_json(_tx(1, "capture", 80.00, "EUR"), _tx(2, "refund", 30.00, "EUR", "2026-10-06T09:00:00-04:00")),
        )
        (pay,), (ref,) = _payments(rows), _refund_txs(rows)
        assert ref["shop_amount"] == -30.00
        assert ref["exchange_rate"] == 1.0 and ref["shop_currency"] == "EUR"
        assert pay["shop_amount"] == 80.00

    def test_order_currency_wins_over_the_store_default(self, run_order, monkeypatch):
        monkeypatch.setenv("SHOP_CURRENCY", "GBP")
        (pay,) = run_order(_bare_order("EUR"), _tx_json(_tx(1, "capture", 80.00, "EUR")))
        assert pay["shop_currency"] == "EUR"

    def test_no_order_currency_falls_back_to_the_store_default_currency(self, run_order, monkeypatch):
        monkeypatch.delenv("SHOP_CURRENCY", raising=False)     # US store (autouse fixture) -> USD
        (pay,) = run_order(_bare_order(), _tx_json(_tx(1, "capture", 80.00, "USD")))
        assert pay["shop_currency"] == "USD"
        assert pay["exchange_rate"] == 1.0
        assert pay["amount_currency"] is None

        monkeypatch.setenv("SHOP_CURRENCY", "GBP")
        (pay,) = run_order(_bare_order(), _tx_json(_tx(1, "capture", 80.00, "GBP")))
        assert pay["shop_currency"] == "GBP"
        assert pay["amount_currency"] is None

    def test_empty_order_currency_also_falls_back_to_the_default(self, run_order, monkeypatch):
        monkeypatch.setenv("SHOP_CURRENCY", "GBP")
        (pay,) = run_order(_bare_order(""), _tx_json(_tx(1, "capture", 80.00, "GBP")))
        assert pay["shop_currency"] == "GBP"

    def test_usable_total_still_overrides_the_defaults(self, run_order):
        order = _bare_order("EUR", _total_set(100.00, 137.00))
        (pay,) = run_order(order, _tx_json(_tx(1, "capture", 137.00, "CAD")))
        assert pay["exchange_rate"] == 1.37
        assert pay["shop_currency"] == "USD"
        assert pay["shop_amount"] == 100.00

    def test_order_without_transactions_returns_no_rows(self, run_order):
        assert run_order(_bare_order("EUR"), _tx_json()) == []

    def test_rerun_is_idempotent(self, run_order):
        order, tx_json = _bare_order("EUR"), _tx_json(_tx(1, "capture", 80.00, "EUR"))
        assert run_order(order, tx_json) == run_order(order, tx_json)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
