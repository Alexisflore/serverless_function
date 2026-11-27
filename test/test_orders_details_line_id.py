#!/usr/bin/env python3
"""
Regression tests for the Shopify line id lookup of orders_details_id in
api/lib/process_transactions.py.

transaction.orders_details_id is an FK to orders_details._id_order_detail, which equals the Shopify
line_item.id. get_orders_details_id() used to look the row up by (order_id, product_id, variant_id)
LIMIT 1, so in an order with two lines of the same variant ("twin lines") every transaction
attached to the first line. The lookup now takes an optional `line_item_id` that is tried first
(scoped to the order), with the variant/name lookup kept as a fallback.

Part 1: get_orders_details_id with a mocked connection/cursor (asserts SQL and params).
Part 2: get_transactions_by_order / get_refund_details with get_orders_details_id patched to echo the
        `line_item_id` it receives, so every produced row must carry the id of its own line.

No network and no DB: `_pg_connect` and `requests.get` are mocked.
"""

import os
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import api.lib.process_transactions as pt
from api.lib.process_transactions import get_orders_details_id, get_transactions_by_order


ORDER_ID = "20030"
LINE_A = 111  # twin line A: price 100.00, qty 1
LINE_B = 112  # twin line B: same product / variant / name as A, price 150.00, qty 1
LINE_C = 113  # not a twin: other product / variant / name


@pytest.fixture(autouse=True)
def _store_env(monkeypatch):
    monkeypatch.setenv("COMMERCIAL_ORGANISATION", "US")
    monkeypatch.setenv("SHOPIFY_STORE_DOMAIN", "test-us.myshopify.com")
    monkeypatch.setenv("SHOPIFY_ACCESS_TOKEN", "dummy-token")


# ---------------------------------------------------------------------------
# 1. get_orders_details_id (mocked connection / cursor)
# ---------------------------------------------------------------------------

@pytest.fixture
def db(monkeypatch):
    """Mocked _pg_connect. `db.rows` is the queue of fetchone() results, one per executed query."""
    state = MagicMock()
    state.rows = []
    state.cur = MagicMock()
    state.conn = MagicMock()
    state.conn.cursor.return_value = state.cur
    state.cur.fetchone.side_effect = lambda: state.rows.pop(0)
    monkeypatch.setattr(pt, "_pg_connect", lambda: state.conn)
    return state


def _executed(db):
    """[(normalized sql, params)] for every cur.execute call, in order."""
    return [(" ".join(c.args[0].split()), c.args[1]) for c in db.cur.execute.call_args_list]


class TestGetOrdersDetailsIdByLineItemId:

    def test_line_item_id_found_is_returned_without_the_variant_query(self, db):
        db.rows = [(LINE_B,)]

        result = get_orders_details_id(ORDER_ID, 1, 10, "Coat", line_item_id=LINE_B)

        assert result == LINE_B
        queries = _executed(db)
        assert len(queries) == 1  # the ambiguous variant query must NOT run
        sql, params = queries[0]
        assert "_id_order_detail = %s" in sql
        assert "_id_order::bigint = %s" in sql  # scoped to the order: a line id of another order never matches
        assert "_id_product" not in sql and "variant_id" not in sql
        assert params == [LINE_B, int(ORDER_ID)]

    def test_line_item_id_and_order_id_are_cast_to_int(self, db):
        db.rows = [(LINE_A,)]

        get_orders_details_id(ORDER_ID, 1, 10, "Coat", line_item_id=str(LINE_A))

        (_, params), = _executed(db)
        assert params == [LINE_A, int(ORDER_ID)]
        assert all(isinstance(p, int) for p in params)

    def test_line_item_id_not_found_falls_back_to_the_variant_query(self, db):
        db.rows = [None, (LINE_A,)]  # line id absent from orders_details, then variant lookup hits

        result = get_orders_details_id(ORDER_ID, 1, 10, "Coat", line_item_id=LINE_B)

        assert result == LINE_A  # old behaviour: first row of the variant
        queries = _executed(db)
        assert len(queries) == 2
        assert queries[0][1] == [LINE_B, int(ORDER_ID)]
        sql, params = queries[1]
        assert "_id_product = %s" in sql and "variant_id = %s" in sql
        assert params == [int(ORDER_ID), 1, 10]

    def test_line_item_id_not_found_and_variant_not_found_returns_none(self, db):
        db.rows = [None, None]

        assert get_orders_details_id(ORDER_ID, 1, 10, "Coat", line_item_id=LINE_B) is None
        assert len(_executed(db)) == 2

    def test_line_item_id_not_found_on_custom_line_falls_back_to_the_name_query(self, db):
        db.rows = [None, (777,)]  # product and variant are None: name lookup

        result = get_orders_details_id(ORDER_ID, None, None, "Custom item", line_item_id=555)

        assert result == 777
        queries = _executed(db)
        assert queries[0][1] == [555, int(ORDER_ID)]
        sql, params = queries[1]
        assert "name = %s" in sql
        assert params == [int(ORDER_ID), "Custom item"]

    def test_line_item_id_zero_is_still_a_lookup_key(self, db):
        # `is not None`, not truthiness: 0 must not silently skip the line id query
        db.rows = [(0,)]

        assert get_orders_details_id(ORDER_ID, 1, 10, "Coat", line_item_id=0) == 0
        (sql, params), = _executed(db)
        assert "_id_order_detail = %s" in sql
        assert params == [0, int(ORDER_ID)]

    def test_cursor_and_connection_are_closed_after_the_early_return(self, db):
        db.rows = [(LINE_A,)]

        get_orders_details_id(ORDER_ID, 1, 10, "Coat", line_item_id=LINE_A)

        db.cur.close.assert_called_once()
        db.conn.close.assert_called_once()


class TestGetOrdersDetailsIdWithoutLineItemId:
    """line_item_id omitted or None: behaviour is unchanged."""

    @pytest.mark.parametrize("kwargs", [{}, {"line_item_id": None}])
    def test_variant_query_only(self, db, kwargs):
        db.rows = [(LINE_A,)]

        result = get_orders_details_id(ORDER_ID, 1, 10, "Coat", **kwargs)

        assert result == LINE_A
        (sql, params), = _executed(db)
        assert "_id_product = %s" in sql and "variant_id = %s" in sql
        assert "_id_order_detail = %s" not in sql
        assert params == [int(ORDER_ID), 1, 10]

    @pytest.mark.parametrize("kwargs", [{}, {"line_item_id": None}])
    def test_name_query_when_product_and_variant_are_none(self, db, kwargs):
        db.rows = [(777,)]

        result = get_orders_details_id(ORDER_ID, None, None, "Shipping protection", **kwargs)

        assert result == 777
        (sql, params), = _executed(db)
        assert "name = %s" in sql
        assert "_id_product" not in sql
        assert params == [int(ORDER_ID), "Shipping protection"]

    def test_no_row_returns_none(self, db):
        db.rows = [None]

        assert get_orders_details_id(ORDER_ID, 1, 10, "Coat") is None

    def test_legacy_positional_signature_still_works(self, db):
        db.rows = [(LINE_A,)]

        assert get_orders_details_id(ORDER_ID, 1, 10, "Coat") == LINE_A


# ---------------------------------------------------------------------------
# 2. Twin lines end to end: every row carries the orders_details_id of its own line
# ---------------------------------------------------------------------------

def _money(amount, cur="USD"):
    return {"amount": f"{amount:.2f}", "currency_code": cur}


def _price_set(amount):
    return {"shop_money": _money(amount), "presentment_money": _money(amount)}


# Each twin has distinct price / discount / tax / duty amounts so a row can be attributed to a line
# from its amount alone, independently of the line id in its description.
AMOUNTS = {
    LINE_A: {"price": 100.00, "discount": 10.00, "tax": 8.00, "duty": 3.00},
    LINE_B: {"price": 150.00, "discount": 25.00, "tax": 12.00, "duty": 5.00},
    LINE_C: {"price": 80.00, "discount": 5.00, "tax": 4.00, "duty": 7.00},
}


def _line(line_id, qty=1, with_id=True, with_duty=False, product_id=1, variant_id=10, name="Coat"):
    a = AMOUNTS[line_id]
    li = {
        "id": line_id,
        "product_id": product_id,   # same product ...
        "variant_id": variant_id,   # ... and same variant for both twins (A and B)
        "name": name,
        "quantity": qty,
        "price_set": _price_set(a["price"]),
        "discount_allocations": [{"amount_set": _price_set(a["discount"]), "discount_application_index": 0}],
        "tax_lines": [{"title": "Tax", "price_set": _price_set(a["tax"])}],
        "duties": [{"price_set": _price_set(a["duty"])}] if with_duty else [],
    }
    if not with_id:
        li.pop("id")
    return li


def _fulfillment(f_id, lines, created_at="2026-10-02T10:00:00-04:00", status="success"):
    return {"id": f_id, "status": status, "created_at": created_at, "location_id": 900, "line_items": lines}


def _order(fulfillments, order_lines, refund_ids=()):
    return {
        "order": {
            "id": int(ORDER_ID),
            "created_at": "2026-10-01T09:00:00-04:00",
            "source_name": "web",
            "customer": {"id": 5},
            "taxes_included": False,
            "cancelled_at": None,
            "line_items": order_lines,
            "fulfillments": fulfillments,
            "refunds": [{"id": i} for i in refund_ids],
            "shipping_lines": [],
        }
    }


def _refund_payload(refund_id, items, created_at="2026-10-05T09:00:00-04:00"):
    """items: [(line dict, qty, extra refund_line_item fields)]."""
    rlis = []
    for pos, (li, qty, extra) in enumerate(items):
        rli = {"id": refund_id * 100 + pos + 1, "quantity": qty, "restock_type": "return", "line_item": li}
        rli.update(extra)
        rlis.append(rli)
    return {"refund": {"id": refund_id, "created_at": created_at, "location_id": None,
                       "refund_line_items": rlis, "order_adjustments": []}}


TX_JSON = {"transactions": [{
    "id": 1, "status": "success", "kind": "capture", "amount": "250.00", "currency": "USD",
    "gateway": "shopify_payments", "created_at": "2026-10-01T09:05:00-04:00",
    "payment_details": {"payment_method_name": "visa"},
}]}


@pytest.fixture
def run_order(monkeypatch):
    """Runs get_transactions_by_order. get_orders_details_id echoes the line_item_id it is given
    (None when the caller passes none), so a row's orders_details_id reveals which line id the
    call site resolved. Every call is recorded in `run.calls`."""

    def _run(order_json, refunds=None):
        refunds = refunds or {}

        def fake_get(url, *args, **kwargs):
            resp = MagicMock()
            resp.ok = True
            resp.status_code = 200
            resp.raise_for_status.return_value = None
            if url.endswith("/transactions.json"):
                resp.json.return_value = TX_JSON
            elif url.endswith(f"/orders/{ORDER_ID}.json"):
                resp.json.return_value = order_json
            elif "/refunds/" in url:
                resp.json.return_value = refunds[int(url.rsplit("/", 1)[1].split(".")[0])]
            else:
                raise AssertionError(f"Unexpected URL called: {url}")
            return resp

        calls = []

        def echo_line_id(order_id, product_id, variant_id, name, line_item_id=None):
            calls.append({"order_id": order_id, "product_id": product_id, "variant_id": variant_id,
                          "name": name, "line_item_id": line_item_id})
            return line_item_id

        get_mock = MagicMock(side_effect=fake_get)
        monkeypatch.setattr(pt.requests, "get", get_mock)
        monkeypatch.setattr(pt, "get_orders_details_id", echo_line_id)
        monkeypatch.setattr(pt, "calculate_cogs_values", lambda product_id, variant_id, qty, acct: (100.0, 100.0 * qty))
        monkeypatch.setattr(pt, "check_return_check", lambda *a, **k: False)

        rows = get_transactions_by_order(ORDER_ID)
        _run.calls = calls
        for call in get_mock.call_args_list:
            assert "test-us.myshopify.com" in call.args[0]
        return rows

    _run.calls = []
    return _run


def _by(rows, account_type, status=None, date=None):
    out = [r for r in rows if r["account_type"] == account_type]
    if status is not None:
        out = [r for r in out if r["status"] == status]
    if date is not None:
        out = [r for r in out if r["date"] == date]
    return out


def _detail_ids_by_amount(rows):
    """{abs(shop_amount): orders_details_id}, failing if one amount maps to two ids."""
    out = {}
    for r in rows:
        amount = abs(round(r["shop_amount"], 2))
        assert out.setdefault(amount, r["orders_details_id"]) == r["orders_details_id"]
    return out


REFUND_DATE = "2026-10-05T09:00:00-04:00"


class TestTwinLinesFulfilled:

    def _rows(self, run_order, separate_fulfillments):
        if separate_fulfillments:
            fulfillments = [
                _fulfillment(1, [_line(LINE_A)], "2026-10-02T10:00:00-04:00"),
                _fulfillment(2, [_line(LINE_B)], "2026-10-03T10:00:00-04:00"),
            ]
        else:
            fulfillments = [_fulfillment(1, [_line(LINE_A), _line(LINE_B)])]
        return run_order(_order(fulfillments, [_line(LINE_A), _line(LINE_B)]))

    @pytest.mark.parametrize("separate_fulfillments", [False, True])
    def test_each_fulfilled_row_carries_its_own_line_id(self, run_order, separate_fulfillments):
        rows = self._rows(run_order, separate_fulfillments)

        assert _detail_ids_by_amount(_by(rows, "Sales", "success")) == {100.00: LINE_A, 150.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Discounts", "success")) == {10.00: LINE_A, 25.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Taxes", "success")) == {8.00: LINE_A, 12.00: LINE_B}
        assert _by(rows, "Sales", "pending") == []  # fully shipped: nothing falls to the pending path

    def test_fulfilled_call_site_passes_the_fulfillment_line_id(self, run_order):
        self._rows(run_order, separate_fulfillments=False)

        passed = {c["line_item_id"] for c in run_order.calls}
        assert passed == {LINE_A, LINE_B}
        assert all(c["order_id"] == ORDER_ID for c in run_order.calls)
        # the twins are indistinguishable by variant: only the line id tells them apart
        assert {(c["product_id"], c["variant_id"]) for c in run_order.calls} == {(1, 10)}

    def test_fulfillment_line_without_id_falls_back_to_the_order_line_id(self, run_order):
        # id-less fulfillment line: resolved to the order line via (product, variant) -> first twin
        rows = run_order(_order([_fulfillment(1, [_line(LINE_A, with_id=False)])], [_line(LINE_A), _line(LINE_B)]))

        sales = _by(rows, "Sales", "success")
        assert [r["orders_details_id"] for r in sales] == [LINE_A]


class TestTwinLinesPartiallyUnfulfilled:

    def test_pending_rows_carry_the_id_of_their_own_line(self, run_order):
        # A (qty 1) shipped, B (qty 1) not shipped: pending rows belong to B, not to the first twin
        rows = run_order(_order([_fulfillment(1, [_line(LINE_A)])], [_line(LINE_A), _line(LINE_B)]))

        assert _detail_ids_by_amount(_by(rows, "Sales", "success")) == {100.00: LINE_A}
        assert _detail_ids_by_amount(_by(rows, "Sales", "pending")) == {150.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Discounts", "pending")) == {25.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Taxes", "pending")) == {12.00: LINE_B}

    def test_pending_rows_of_the_shipped_twin_keep_the_shipped_twin_id(self, run_order):
        # B shipped, A not: the pending rows belong to A (the first twin), the shipped ones to B
        rows = run_order(_order([_fulfillment(1, [_line(LINE_B)])], [_line(LINE_A), _line(LINE_B)]))

        assert _detail_ids_by_amount(_by(rows, "Sales", "success")) == {150.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Sales", "pending")) == {100.00: LINE_A}

    def test_remainder_of_a_partly_shipped_line_and_an_unshipped_twin(self, run_order):
        # A qty 2 with one unit shipped, B qty 1 untouched: pending = 1 unit of A + the unit of B
        a2 = _line(LINE_A, qty=2)
        shipped_a = _line(LINE_A, qty=1)
        rows = run_order(_order([_fulfillment(1, [shipped_a])], [a2, _line(LINE_B)]))

        pending_sales = _by(rows, "Sales", "pending")
        assert sorted((r["orders_details_id"], r["quantity"]) for r in pending_sales) == [(LINE_A, 1), (LINE_B, 1)]
        assert [r["orders_details_id"] for r in _by(rows, "Sales", "success")] == [LINE_A]

    def test_nothing_shipped_each_twin_pending_under_its_own_id(self, run_order):
        rows = run_order(_order([], [_line(LINE_A), _line(LINE_B)]))

        assert _detail_ids_by_amount(_by(rows, "Sales", "pending")) == {100.00: LINE_A, 150.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Discounts", "pending")) == {10.00: LINE_A, 25.00: LINE_B}
        assert _detail_ids_by_amount(_by(rows, "Taxes", "pending")) == {8.00: LINE_A, 12.00: LINE_B}

    def test_pending_call_site_passes_the_order_line_id(self, run_order):
        run_order(_order([], [_line(LINE_A), _line(LINE_B)]))

        # (the duties scan also looks the lines up, with the same ids)
        assert {c["line_item_id"] for c in run_order.calls} == {LINE_A, LINE_B}


class TestTwinLinesRefunded:

    def _order(self, refund_ids):
        return _order(
            [_fulfillment(1, [_line(LINE_A), _line(LINE_B)])],
            [_line(LINE_A), _line(LINE_B)],
            refund_ids,
        )

    def test_refund_of_the_second_twin_is_not_attached_to_the_first(self, run_order):
        rows = run_order(
            self._order([9]),
            refunds={9: _refund_payload(9, [(_line(LINE_B), 1, {"line_item_id": LINE_B})])},
        )

        refund = [r for r in rows if r["date"] == REFUND_DATE]
        assert _detail_ids_by_amount(_by(refund, "Returns")) == {150.00: LINE_B}
        assert _detail_ids_by_amount(_by(refund, "Discounts")) == {25.00: LINE_B}
        assert _detail_ids_by_amount(_by(refund, "Taxes")) == {12.00: LINE_B}
        # the sale side of B is untouched by the refund and still B
        assert _detail_ids_by_amount(_by(rows, "Sales", "success")) == {100.00: LINE_A, 150.00: LINE_B}

    def test_both_twins_refunded_in_one_refund_each_keeps_its_own_id(self, run_order):
        rows = run_order(
            self._order([9]),
            refunds={9: _refund_payload(9, [
                (_line(LINE_A), 1, {"line_item_id": LINE_A}),
                (_line(LINE_B), 1, {"line_item_id": LINE_B}),
            ])},
        )

        refund = [r for r in rows if r["date"] == REFUND_DATE]
        assert _detail_ids_by_amount(_by(refund, "Returns")) == {100.00: LINE_A, 150.00: LINE_B}
        assert _detail_ids_by_amount(_by(refund, "Discounts")) == {10.00: LINE_A, 25.00: LINE_B}
        assert _detail_ids_by_amount(_by(refund, "Taxes")) == {8.00: LINE_A, 12.00: LINE_B}

    def test_refund_line_item_with_both_line_item_id_and_nested_id_uses_the_line(self, run_order):
        # refund_line_item.line_item_id AND line_item.id are both present and agree
        rli_line = _line(LINE_B)
        assert rli_line["id"] == LINE_B
        rows = run_order(
            self._order([9]),
            refunds={9: _refund_payload(9, [(rli_line, 1, {"line_item_id": LINE_B})])},
        )

        returns = _by([r for r in rows if r["date"] == REFUND_DATE], "Returns")
        assert [r["orders_details_id"] for r in returns] == [LINE_B]

    def test_refund_without_nested_line_id_uses_refund_line_item_line_item_id(self, run_order):
        rows = run_order(
            self._order([9]),
            refunds={9: _refund_payload(9, [(_line(LINE_B, with_id=False), 1, {"line_item_id": LINE_B})])},
        )

        refund = [r for r in rows if r["date"] == REFUND_DATE]
        assert _detail_ids_by_amount(_by(refund, "Returns")) == {150.00: LINE_B}
        assert _detail_ids_by_amount(_by(refund, "Taxes")) == {12.00: LINE_B}

    def test_refund_without_any_line_id_passes_none_so_the_variant_lookup_applies(self, run_order):
        # No line id anywhere: the call site passes None and get_orders_details_id keeps the old lookup
        rows = run_order(
            self._order([9]),
            refunds={9: _refund_payload(9, [(_line(LINE_B, with_id=False), 1, {"line_item_id": None})])},
        )

        returns = _by([r for r in rows if r["date"] == REFUND_DATE], "Returns")
        assert [r["orders_details_id"] for r in returns] == [None]

    def test_two_refunds_one_per_twin_keep_their_ids(self, run_order):
        rows = run_order(
            self._order([9, 10]),
            refunds={
                9: _refund_payload(9, [(_line(LINE_A), 1, {"line_item_id": LINE_A})], "2026-10-05T09:00:00-04:00"),
                10: _refund_payload(10, [(_line(LINE_B), 1, {"line_item_id": LINE_B})], "2026-10-06T09:00:00-04:00"),
            },
        )

        first = _by(rows, "Returns", date="2026-10-05T09:00:00-04:00")
        second = _by(rows, "Returns", date="2026-10-06T09:00:00-04:00")
        assert [r["orders_details_id"] for r in first] == [LINE_A]
        assert [r["orders_details_id"] for r in second] == [LINE_B]


class TestTwinLinesDuties:

    def test_duties_in_fulfillments_carry_their_own_line_id(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        duties = _by(rows, "Duties")
        assert _detail_ids_by_amount(duties) == {3.00: LINE_A, 5.00: LINE_B}

    def test_duties_on_unfulfilled_order_lines_carry_their_own_line_id(self, run_order):
        rows = run_order(_order([], [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)]))

        duties = _by(rows, "Duties", "pending")
        assert _detail_ids_by_amount(duties) == {3.00: LINE_A, 5.00: LINE_B}


# ---------------------------------------------------------------------------
# 3. Duties: line-id keyed processed set, twin-tagged descriptions, and the real dedup
# ---------------------------------------------------------------------------

def _scarf(with_duty=True):
    return _line(LINE_C, with_duty=with_duty, product_id=2, variant_id=20, name="Scarf")


def _duty_rows(rows):
    return [r for r in rows if r["account_type"] == "Duties"]


COAT_A_TAG = f"Duties: Coat [line {LINE_A}]"
COAT_B_TAG = f"Duties: Coat [line {LINE_B}]"


class TestDutiesProcessedSetByLineId:

    def test_fulfilled_twin_does_not_hide_the_unfulfilled_twins_duty(self, run_order):
        # A shipped (with its duty), B not shipped. Keyed by (product, variant) B was skipped.
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        duties = _duty_rows(rows)
        assert len(duties) == 2
        by_status = {r["status"]: r for r in duties}
        assert set(by_status) == {"success", "pending"}
        assert (by_status["success"]["orders_details_id"], by_status["success"]["shop_amount"]) == (LINE_A, 3.00)
        assert (by_status["pending"]["orders_details_id"], by_status["pending"]["shop_amount"]) == (LINE_B, 5.00)

    def test_reverse_order_second_twin_shipped_first_twin_pending(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_B, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        by_status = {r["status"]: r for r in _duty_rows(rows)}
        assert (by_status["success"]["orders_details_id"], by_status["success"]["shop_amount"]) == (LINE_B, 5.00)
        assert (by_status["pending"]["orders_details_id"], by_status["pending"]["shop_amount"]) == (LINE_A, 3.00)

    def test_fully_shipped_lines_are_not_emitted_again_as_pending(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        duties = _duty_rows(rows)
        assert sorted(r["orders_details_id"] for r in duties) == [LINE_A, LINE_B]
        assert {r["status"] for r in duties} == {"success"}

    def test_fulfillment_line_without_id_falls_back_to_the_order_line_id(self, run_order):
        # The id-less fulfillment line resolves to order line A via (product, variant). A is in the
        # processed set, so A is not re-emitted as pending; B (unshipped twin) still is.
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_id=False, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        duties = _duty_rows(rows)
        assert len(duties) == 2  # a duplicate pending A would make this 3
        by_status = {r["status"]: r for r in duties}
        assert by_status["success"]["orders_details_id"] == LINE_A
        assert by_status["pending"]["orders_details_id"] == LINE_B
        # the fallback id is what get_orders_details_id received for the fulfillment line
        duty_lookups = [c["line_item_id"] for c in run_order.calls]
        assert LINE_A in duty_lookups and None not in duty_lookups

    def test_fulfillment_line_without_id_and_a_single_line_is_not_duplicated(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_id=False, with_duty=True)])],
            [_line(LINE_A, with_duty=True)],
        ))

        duties = _duty_rows(rows)
        assert [(r["status"], r["orders_details_id"]) for r in duties] == [("success", LINE_A)]


class TestDutyDescriptions:

    def test_twins_in_the_same_fulfillment_get_distinct_tagged_descriptions(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        descriptions = {r["orders_details_id"]: r["transaction_description"] for r in _duty_rows(rows)}
        assert descriptions == {LINE_A: COAT_A_TAG, LINE_B: COAT_B_TAG}

    def test_non_twin_line_description_is_unchanged_next_to_twins(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True), _scarf()])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True), _scarf()],
        ))

        descriptions = {r["orders_details_id"]: r["transaction_description"] for r in _duty_rows(rows)}
        assert descriptions[LINE_C] == "Duties: Scarf"  # no [line ...] tag
        assert descriptions[LINE_A] == COAT_A_TAG
        assert descriptions[LINE_B] == COAT_B_TAG

    def test_single_line_order_is_not_tagged(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True)])],
            [_line(LINE_A, with_duty=True)],
        ))

        assert [r["transaction_description"] for r in _duty_rows(rows)] == ["Duties: Coat"]

    def test_unfulfilled_twins_are_tagged_on_the_pending_path_too(self, run_order):
        rows = run_order(_order([], [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True), _scarf()]))

        descriptions = {r["orders_details_id"]: r["transaction_description"] for r in _duty_rows(rows)}
        assert descriptions == {LINE_A: COAT_A_TAG, LINE_B: COAT_B_TAG, LINE_C: "Duties: Scarf"}
        assert {r["status"] for r in _duty_rows(rows)} == {"pending"}

    def test_fulfilled_and_unfulfilled_twin_descriptions_are_distinct(self, run_order):
        rows = run_order(_order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ))

        descriptions = {r["orders_details_id"]: r["transaction_description"] for r in _duty_rows(rows)}
        assert descriptions == {LINE_A: COAT_A_TAG, LINE_B: COAT_B_TAG}

    def test_line_without_name_keeps_the_default_description(self, run_order):
        line = _line(LINE_A, with_duty=True)
        del line["name"]
        rows = run_order(_order([], [line]))

        assert [r["transaction_description"] for r in _duty_rows(rows)] == ["Duties: Line Item Duty"]


class FakeTransactionTable:
    """In-memory stand-in for the `transaction` table, driven by the SQL process_transactions sends.

    It reproduces the dedup semantics under test: DELETE by order_id, exact lookup on
    (date, order_id, description, source_name), date-less lookup on (order_id, description,
    source_name), UPDATE by id and INSERT. Anything else raises, so a change in the SQL shape is
    noticed instead of silently ignored."""

    INSERT_COLS = ["date", "order_id", "client_id", "account_type", "transaction_description",
                   "shop_amount", "amount_currency", "transaction_currency", "location_id",
                   "source_name", "status", "product_id", "variant_id", "payment_method_name",
                   "orders_details_id", "quantity", "exchange_rate", "shop_currency",
                   "cogs_unit", "cogs_total", "data_source", "company_code", "commercial_organisation"]
    UPDATE_COLS = ["client_id", "account_type", "shop_amount", "amount_currency", "transaction_currency",
                   "location_id", "status", "product_id", "variant_id", "payment_method_name",
                   "orders_details_id", "quantity", "exchange_rate", "shop_currency",
                   "cogs_unit", "cogs_total"]

    def __init__(self):
        self.rows = []
        self.next_id = 1
        self.rowcount = 0
        self._result = None
        self.executed = []

    # connection / cursor protocol
    def cursor(self):
        return self

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass

    def fetchone(self):
        return self._result

    def execute(self, sql, params=()):
        sql = " ".join(sql.split())
        params = tuple(params)
        self.executed.append(sql)
        self._result = None
        if sql.startswith("DELETE FROM transaction WHERE order_id IN"):
            kept = [r for r in self.rows if r["order_id"] not in params]
            self.rowcount = len(self.rows) - len(kept)
            self.rows = kept
        elif sql.startswith("SELECT id, status FROM transaction WHERE date = %s"):
            date, order_id, desc, source = params
            order_id = int(order_id)
            for r in self.rows:
                if (r["date"], r["order_id"], r["transaction_description"], r["source_name"]) == (date, order_id, desc, source):
                    self._result = (r["id"], r["status"])
                    break
        elif sql.startswith("SELECT id, status, date FROM transaction WHERE order_id = %s"):
            order_id, desc, source = params
            order_id = int(order_id)
            for r in self.rows:
                if (r["order_id"], r["transaction_description"], r["source_name"]) == (order_id, desc, source):
                    self._result = (r["id"], r["status"], r["date"])
                    break
        elif sql.startswith("INSERT INTO transaction"):
            row = dict(zip(self.INSERT_COLS, params))
            row["order_id"] = int(row["order_id"])  # bigint column
            row["id"] = self.next_id
            self.next_id += 1
            self.rows.append(row)
        elif sql.startswith("UPDATE transaction SET"):
            cols = (["date"] if sql.startswith("UPDATE transaction SET date = %s") else []) + self.UPDATE_COLS
            target = next(r for r in self.rows if r["id"] == params[-1])
            target.update(zip(cols, params[:-1]))
        else:
            raise AssertionError(f"Unexpected SQL: {sql[:80]}")


@pytest.fixture
def fake_table(monkeypatch):
    table = FakeTransactionTable()
    monkeypatch.setattr(pt, "_pg_connect", lambda: table)
    return table


class TestFakeTransactionTableIsFaithful:
    """Control: rows that share a description ARE merged by process_transactions' dedup. This is the
    behaviour the [line <id>] tag exists to avoid, and proves the end-to-end tests below can fail."""

    @staticmethod
    def _tx(amount, details_id, description="Duties: Coat", status="success", date="2026-10-02T10:00:00-04:00"):
        return {"date": date, "order_id": ORDER_ID, "client_id": 5, "account_type": "Duties",
                "transaction_description": description, "shop_amount": amount, "amount_currency": amount,
                "transaction_currency": "USD", "location_id": 900, "source_name": "web", "status": status,
                "product_id": 1, "variant_id": 10, "payment_method_name": "visa",
                "orders_details_id": details_id, "quantity": 1, "exchange_rate": 1.0, "shop_currency": "USD"}

    def test_same_description_same_date_is_merged_by_the_exact_match_update(self, fake_table):
        stats = pt.process_transactions([self._tx(3.0, LINE_A), self._tx(5.0, LINE_B)])

        assert (stats["inserted"], stats["updated"]) == (1, 1)
        assert [(r["shop_amount"], r["orders_details_id"]) for r in fake_table.rows] == [(5.0, LINE_B)]

    def test_same_description_different_status_is_merged_by_the_status_update(self, fake_table):
        pending = self._tx(5.0, LINE_B, status="pending", date="2026-10-01T09:00:00-04:00")
        stats = pt.process_transactions([self._tx(3.0, LINE_A), pending])

        assert (stats["inserted"], stats["updated"]) == (1, 1)
        assert len(fake_table.rows) == 1

    def test_distinct_descriptions_are_both_inserted(self, fake_table):
        stats = pt.process_transactions([self._tx(3.0, LINE_A, COAT_A_TAG), self._tx(5.0, LINE_B, COAT_B_TAG)])

        assert (stats["inserted"], stats["updated"]) == (2, 0)
        assert len(fake_table.rows) == 2


class TestTwinDutiesThroughProcessTransactions:
    """get_transactions_by_order -> process_transactions with a fake table: both twins' duty rows
    must survive the description-based dedup."""

    SCENARIOS = {
        "same_fulfillment": lambda: _order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ),
        "one_fulfilled_one_pending": lambda: _order(
            [_fulfillment(1, [_line(LINE_A, with_duty=True)])],
            [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)],
        ),
        "none_fulfilled": lambda: _order([], [_line(LINE_A, with_duty=True), _line(LINE_B, with_duty=True)]),
    }

    @pytest.mark.parametrize("scenario", sorted(SCENARIOS))
    def test_both_twin_duty_rows_are_inserted(self, run_order, fake_table, scenario):
        txs = run_order(self.SCENARIOS[scenario]())

        stats = pt.process_transactions(txs)

        assert stats["errors"] == []
        duties = _duty_rows(fake_table.rows)
        assert len(duties) == 2
        assert {(r["orders_details_id"], r["shop_amount"]) for r in duties} == {(LINE_A, 3.00), (LINE_B, 5.00)}
        assert {r["transaction_description"] for r in duties} == {COAT_A_TAG, COAT_B_TAG}
        # nothing else was lost either: one stored row per generated transaction
        assert len(fake_table.rows) == len(txs) == stats["inserted"] + stats["updated"]

    def test_rerunning_the_same_window_is_idempotent(self, run_order, fake_table):
        txs = run_order(self.SCENARIOS["one_fulfilled_one_pending"]())

        pt.process_transactions(txs)
        first = sorted((r["transaction_description"], r["orders_details_id"], r["shop_amount"], r["status"])
                       for r in fake_table.rows)
        stats = pt.process_transactions(txs)
        second = sorted((r["transaction_description"], r["orders_details_id"], r["shop_amount"], r["status"])
                        for r in fake_table.rows)

        assert first == second
        assert stats["updated"] == 0 and stats["inserted"] == len(txs)  # the order's rows are deleted first
        assert len(_duty_rows(fake_table.rows)) == 2

    def test_rows_are_written_with_the_store_context(self, run_order, fake_table):
        pt.process_transactions(run_order(self.SCENARIOS["same_fulfillment"]()))

        assert {r["commercial_organisation"] for r in fake_table.rows} == {"US"}


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
