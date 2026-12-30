from __future__ import annotations

import csv
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from src.reporting.capital_gains_computation import summarize_capital_gains_reports
from src.reporting.capital_gains_report import ShareMatchRule
from src.reporting.tax_report import TaxYearWindow


YEAR = TaxYearWindow(date(2025, 4, 6), date(2026, 4, 5))


def trade(day, action, quantity, amount, code="AAA", **extra):
    row = {
        "transaction_id": f"{day}-{action}-{code}-{quantity}-{amount}",
        "account_name": "trading_kirill", "broker": "ii", "trade_date": day,
        "settlement_date": day, "symbol": code, "sedol": "", "quantity": str(quantity),
        "price": str(Decimal(str(amount)) / Decimal(str(quantity))), "description": action,
        "reference": "", "debit": str(amount) if action == "buy" else "",
        "credit": str(amount) if action == "sell" else "", "running_balance": "",
        "currency": "GBP", "source_file": "test.csv",
    }
    row.update(extra)
    return row


def write_transactions(root: Path, account: str, rows: list[dict]) -> None:
    path = root / account / "transactions_normalized.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows([{**row, "account_name": account} for row in rows])


def compute(tmp_path, rows, *, year=YEAR, losses=None, other_accounts=None):
    root = tmp_path / "normalized"
    root.mkdir(exist_ok=True)
    if rows:
        write_transactions(root, "trading_kirill", rows)
    for account, transactions in (other_accounts or {}).items():
        write_transactions(root, account, transactions)
    path = tmp_path / "losses.json"
    path.write_text(json.dumps({"losses_brought_forward": losses or {}}))
    return summarize_capital_gains_reports(root, tax_year=year, losses_path=path)


def test_pool_reconciliation_and_multiple_disposal_losses(tmp_path):
    report = compute(tmp_path, [
        trade("2025-03-01", "buy", 1000, 8000),
        trade("2025-05-15", "buy", 500, 4280),
        trade("2025-07-20", "buy", 500, 3720),
        trade("2025-10-24", "sell", 800, 5600),
        trade("2025-12-15", "sell", 400, 2674),
    ])["kirill"]
    asset = report.assets[0]
    assert asset.opening_holding.quantity == 1000
    assert asset.opening_holding.pooled_acquisition_cost == 8000
    assert [item.allocated_acquisition_cost for item in asset.disposals] == [6400, 3200]
    assert [item.gain_or_loss for item in asset.disposals] == [-800, -526]
    assert asset.closing_holding.quantity == 800
    assert asset.closing_holding.pooled_acquisition_cost == 6400
    assert report.annual_summary.capital_losses_carried_forward == 1326
    assert report.annual_summary.total_gross_disposal_proceeds == 8274


def test_inclusive_cash_acquisition_cost_and_gross_sale_proceeds(tmp_path):
    report = compute(tmp_path, [
        trade("2026-02-13", "buy", "445.051", "20000", "B2PLJM6", price="44.93529"),
        trade("2026-03-23", "sell", "445.051", "18651.89", "B2PLJM6", price="41.91288"),
    ])["kirill"]
    item = report.assets[0].disposals[0]
    assert item.allocated_acquisition_cost == Decimal("20000.00")
    assert item.disposal.gross_proceeds == Decimal("18653.37")
    assert item.gain_or_loss == Decimal("-1346.63")
    assert report.assets[0].acquisitions[0].fees_and_taxes == 0


def test_same_day_matching_has_priority_over_earlier_disposals_30_day_window(tmp_path):
    report = compute(tmp_path, [
        trade("2025-03-01", "buy", 100, 1000),
        trade("2025-05-10", "sell", 100, 2000),
        trade("2025-05-20", "buy", 50, 750),
        trade("2025-05-20", "sell", 50, 800),
        trade("2025-06-01", "buy", 20, 240),
    ])["kirill"]
    first, second = report.assets[0].disposals
    assert [(part.rule, part.quantity) for part in first.matches] == [
        (ShareMatchRule.FOLLOWING_30_DAYS, 20), (ShareMatchRule.SECTION_104, 80),
    ]
    assert first.allocated_acquisition_cost == 1040
    assert second.matches[0].rule == ShareMatchRule.SAME_DAY
    assert second.allocated_acquisition_cost == 750
    assert report.assets[0].closing_holding.quantity == 20
    assert report.assets[0].closing_holding.pooled_acquisition_cost == 200


def test_day_30_is_included_after_tax_year_and_day_31_is_excluded(tmp_path):
    asset = compute(tmp_path, [
        trade("2025-03-01", "buy", 10, 100),
        trade("2026-04-05", "sell", 10, 150),
        trade("2026-05-05", "buy", 4, 80),
        trade("2026-05-06", "buy", 6, 600),
    ])["kirill"].assets[0]
    assert asset.disposals[0].allocated_acquisition_cost == 140
    assert asset.disposals[0].gain_or_loss == 10
    assert asset.acquisitions[0].acquisition_date == date(2026, 5, 5)
    assert asset.acquisition_quantity_total == 0
    assert asset.closing_holding.quantity == 4
    assert asset.closing_holding.pooled_acquisition_cost == 40


def test_daily_average_costs_cross_accounts_and_isa_exclusion(tmp_path):
    asset = compute(tmp_path, [
        trade("2025-05-01", "buy", 5, 50),
        trade("2025-05-01", "sell", 2, 50),
    ], other_accounts={
        "trading_other_kirill": [trade("2025-05-01", "buy", 5, 150), trade("2025-05-01", "sell", 3, 75)],
        "isa_kirill": [trade("2025-05-01", "buy", 1000, 1000), trade("2025-05-01", "sell", 1000, 99999)],
        "sipp_kirill": [trade("2025-05-01", "buy", 1000, 1000), trade("2025-05-01", "sell", 1000, 99999)],
    })["kirill"].assets[0]
    assert [item.allocated_acquisition_cost for item in asset.disposals] == [40, 60]
    assert asset.annual_summary.capital_gains_before_losses == 25
    assert asset.closing_holding.quantity == 5
    assert asset.closing_holding.pooled_acquisition_cost == 100


def test_same_security_is_pooled_across_accounts_and_all_opening_accounts_are_listed(tmp_path):
    reports = compute(tmp_path, [
        trade("2025-03-01", "buy", 10, 100, "AAA", sedol="B123456"),
        trade("2025-05-01", "sell", 10, 200, "AAA", sedol="B123456"),
    ], other_accounts={
        "trading_other_kirill": [trade("2025-03-02", "buy", 20, 400, "B123456")],
        "trading_thiago": [
            trade("2025-03-01", "buy", 40, 4000, "AAA", sedol="B123456"),
            trade("2025-05-01", "sell", 5, 1000, "AAA", sedol="B123456"),
        ],
    })
    report = reports["kirill"]
    assert len(report.assets) == 1
    asset = report.assets[0]
    assert asset.asset.broker_code == "AAA"
    assert asset.asset.broker_codes == ("AAA", "B123456")
    assert asset.account_names == ("trading_kirill", "trading_other_kirill")
    assert report.matching_accounts == asset.account_names
    assert asset.opening_holding.quantity == 30
    assert asset.opening_holding.pooled_acquisition_cost == 500
    assert asset.disposals[0].allocated_acquisition_cost == Decimal("166.67")
    assert asset.closing_holding.quantity == 20
    assert len(asset.opening_acquisitions) == 2
    # Identical identifiers do not pool different taxpayers' holdings.
    assert reports["thiago"].assets[0].disposals[0].allocated_acquisition_cost == 500


def test_ambiguous_ticker_without_sedol_is_not_silently_merged(tmp_path):
    with pytest.raises(ValueError, match="Ambiguous broker code"):
        compute(tmp_path, [
            trade("2025-03-01", "buy", 10, 100, "AAA", sedol="B111111"),
            trade("2025-05-01", "sell", 1, 20, "AAA"),
        ], other_accounts={
            "trading_other_kirill": [trade("2025-03-01", "buy", 10, 200, "AAA", sedol="B222222")],
        })


def test_pre_year_disposal_lookahead_affects_opening_pool(tmp_path):
    asset = compute(tmp_path, [
        trade("2025-03-01", "buy", 100, 1000),
        trade("2025-03-20", "sell", 60, 900),
        trade("2025-04-10", "buy", 20, 400),
        trade("2025-05-20", "sell", 20, 300),
    ])["kirill"].assets[0]
    assert asset.opening_holding.quantity == 60
    assert asset.opening_holding.pooled_acquisition_cost == 600
    assert asset.disposals[0].allocated_acquisition_cost == 200
    assert asset.closing_holding.quantity == 40


def test_displayed_match_costs_sum_to_each_disposal_after_rounding(tmp_path):
    asset = compute(tmp_path, [
        trade("2025-03-01", "buy", 3, "200.01"),
        trade("2025-05-01", "buy", 1, "66.67"),
        trade("2025-05-01", "sell", 1, 80),
        trade("2025-05-01", "sell", 1, 90),
    ])["kirill"].assets[0]
    for item in asset.disposals:
        assert item.allocated_acquisition_cost == Decimal("66.67")
        assert sum(part.allocated_acquisition_cost for part in item.matches) == item.allocated_acquisition_cost


def test_loss_use_is_taxpayer_wide_and_preserves_annual_exemption(tmp_path):
    report = compute(tmp_path, [
        trade("2025-03-01", "buy", 1, 100, "GAIN"),
        trade("2025-05-01", "sell", 1, 5100, "GAIN"),
        trade("2025-03-01", "buy", 1, 1100, "LOSS"),
        trade("2025-05-01", "sell", 1, 100, "LOSS"),
    ], losses={"2025-2026": {"trading_kirill": {"UNRELATED_CODE": "1345.13"}}})["kirill"]
    summary = report.annual_summary
    assert summary.current_year_losses_utilised == 1000
    assert summary.brought_forward_losses_utilised == 1000
    assert summary.capital_losses_carried_forward == Decimal("345.13")
    assert summary.taxable_gains_after_losses_and_allowance == 0
    assert all(asset.annual_summary.losses_utilised is None for asset in report.assets)


def test_current_year_losses_are_used_even_below_allowance(tmp_path):
    report = compute(tmp_path, [
        trade("2025-03-01", "buy", 1, 100, "GAIN"),
        trade("2025-05-01", "sell", 1, 600, "GAIN"),
        trade("2025-03-01", "buy", 1, 300, "LOSS"),
        trade("2025-05-01", "sell", 1, 100, "LOSS"),
    ], losses={"2025-2026": {"trading_kirill": {"AAA": "100"}}})["kirill"]
    assert report.annual_summary.current_year_losses_utilised == 200
    assert report.annual_summary.brought_forward_losses_utilised == 0
    assert report.annual_summary.capital_losses_carried_forward == 100


def test_no_disposals_preserves_configured_opening_losses(tmp_path):
    report = compute(tmp_path, [], losses={"2025-2026": {"trading_kirill": {"AAA": "1345.13"}}})["kirill"]
    assert report.assets == ()
    assert report.annual_summary.number_of_disposals == 0
    assert report.annual_summary.capital_losses_carried_forward == Decimal("1345.13")


@pytest.mark.parametrize("overrides", [
    {"trade_date": ""}, {"quantity": ""}, {"quantity": "-1"},
    {"quantity": "NaN"}, {"currency": "USD"}, {"symbol": "", "sedol": ""},
])
def test_incomplete_or_unsupported_trade_data_is_rejected(tmp_path, overrides):
    with pytest.raises(ValueError):
        compute(tmp_path, [{**trade("2025-05-01", "sell", 1, 10), **overrides}])


def test_insufficient_pool_is_rejected_instead_of_inventing_zero_basis(tmp_path):
    with pytest.raises(ValueError, match="Insufficient Section 104 holding"):
        compute(tmp_path, [trade("2025-03-01", "buy", 1, 10), trade("2025-05-01", "sell", 2, 30)])
