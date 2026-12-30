from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from src.config.capital_gains import (
    load_brought_forward_capital_losses,
    load_capital_gains_taxpayers,
    load_capital_gains_template,
)
from src.reporting.capital_gains_report import BroughtForwardCapitalLoss, CapitalGainsReport
from src.reporting.tax_report import TaxYearWindow


TAX_YEAR = TaxYearWindow(date(2025, 4, 6), date(2026, 4, 5))


def _write_losses(tmp_path: Path, years: dict) -> Path:
    path = tmp_path / "losses.json"
    path.write_text(json.dumps({"losses_brought_forward": years}), encoding="utf-8")
    return path


def test_templates_load_taxpayers_and_user_assumptions(tmp_path: Path) -> None:
    taxpayers_path = tmp_path / "taxpayers.json"
    taxpayers_path.write_text(json.dumps({"taxpayers": {
        "kirill": {"full_name": "Example Owner", "utr": "0123456789"},
        "thiago": {"full_name": "Other Owner", "utr": ""},
    }}))
    losses_path = _write_losses(tmp_path, {})
    kirill = load_capital_gains_template(
        "kirill", TAX_YEAR, taxpayers_path=taxpayers_path, losses_path=losses_path,
    )
    thiago = load_capital_gains_template(
        "thiago", TAX_YEAR, taxpayers_path=taxpayers_path, losses_path=losses_path,
    )

    assert kirill.taxpayer.full_name == "Example Owner"
    assert kirill.taxpayer.utr == "0123456789"
    assert thiago.taxpayer.full_name == "Other Owner"
    assert thiago.taxpayer.utr == ""
    assert kirill.assumptions.use_broker_codes_only
    assert kirill.assumptions.complete_transaction_history
    assert kirill.assumptions.acquisition_cost_includes_tax_and_broker_fees
    assert kirill.assumptions.disposal_fees_assumed_zero
    assert kirill.assumptions.other_disposals_assumed_none
    assert kirill.assumptions.special_adjustments_assumed_none
    assert kirill.annual_summary.capital_losses_brought_forward == Decimal("0")
    assert kirill.annual_summary.losses_utilised is None
    assert kirill.assets == ()


def test_template_selects_owner_and_year_and_totals_losses_once(tmp_path: Path) -> None:
    losses_path = _write_losses(tmp_path, {
        "2025-2026": {
            "trading_kirill": {"CODE_A": "810.125", "CODE_B": "536.00"},
            "trading_other_kirill": {"CODE_A": "20.00"},
            "trading_thiago": {"CODE_A": "9999.00"},
        },
        "2024-2025": {"trading_kirill": {"CODE_A": "5000.00"}},
    })
    report = load_capital_gains_template(" KIRILL ", TAX_YEAR, losses_path=losses_path)

    assert len(report.brought_forward_losses) == 3
    assert report.annual_summary.capital_losses_brought_forward == Decimal("1366.125")
    assert report.brought_forward_losses[0].broker_code == "CODE_A"
    assert report.annual_summary.capital_losses_carried_forward is None
    assert report.annual_summary.losses_utilised is None
    # A configured opening balance is not implicitly reused in a later year.
    later_year = TaxYearWindow(date(2026, 4, 6), date(2027, 4, 5))
    later_report = load_capital_gains_template("kirill", later_year, losses_path=losses_path)
    assert later_report.brought_forward_losses == ()
    assert later_report.annual_summary.capital_losses_brought_forward == Decimal("0")


def test_loss_comments_are_preserved_alongside_simple_amount_entries(tmp_path: Path) -> None:
    comment = "Brought forward because there were no capital gains in 2025-2026."
    path = _write_losses(tmp_path, {"2026-2027": {"trading_kirill": {
        "B2PLJM6": {"amount": "1345.13", "comment": comment},
        "OTHER_CODE": "10.00",
    }}})
    tax_year = TaxYearWindow(date(2026, 4, 6), date(2027, 4, 5))
    report = load_capital_gains_template("kirill", tax_year, losses_path=path)
    assert report.brought_forward_losses[0].comment == comment
    assert report.brought_forward_losses[0].amount == Decimal("1345.13")
    assert report.brought_forward_losses[1].comment == ""
    assert report.annual_summary.capital_losses_brought_forward == Decimal("1355.13")


@pytest.mark.parametrize("entry", [{"comment": "No amount"}, {"amount": "1.00", "comment": 42}])
def test_loss_loader_rejects_malformed_commented_entries(tmp_path: Path, entry: dict) -> None:
    path = _write_losses(tmp_path, {"2026-2027": {"trading_kirill": {"CODE": entry}}})
    with pytest.raises(ValueError):
        load_brought_forward_capital_losses(path)


@pytest.mark.parametrize("value", ["-1", "NaN", "sNaN", "Infinity", "-Infinity", "not money", 123.45, True])
def test_loss_loader_rejects_invalid_amounts(tmp_path: Path, value) -> None:
    path = _write_losses(tmp_path, {"2025-2026": {"trading_kirill": {"CODE": value}}})
    with pytest.raises(ValueError):
        load_brought_forward_capital_losses(path)


@pytest.mark.parametrize("year", ["2025/26", "2025-26", "2025-2027", "invalid", "9999-10000"])
def test_loss_loader_rejects_ambiguous_or_invalid_tax_years(tmp_path: Path, year: str) -> None:
    path = _write_losses(tmp_path, {year: {"trading_kirill": {"CODE": "1.00"}}})
    with pytest.raises(ValueError, match="Invalid tax year"):
        load_brought_forward_capital_losses(path)


@pytest.mark.parametrize("accounts", [
    {"isa_kirill": {"CODE": "1.00"}},
    {"trading_kirill": {" ": "1.00"}},
    {"trading_kirill": {"CODE": "1.00", " CODE ": "2.00"}},
    {"trading_kirill": {"CODE": "1.00"}, " TRADING_KIRILL ": {"CODE": "2.00"}},
    {"trading_kirill": []},
])
def test_loss_loader_rejects_invalid_scope_and_duplicate_entries(tmp_path: Path, accounts: dict) -> None:
    path = _write_losses(tmp_path, {"2025-2026": accounts})
    with pytest.raises(ValueError):
        load_brought_forward_capital_losses(path)


def test_template_reports_unknown_owner_and_accepts_custom_taxpayer_config(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="No taxpayer configured"):
        load_capital_gains_template("unknown", TAX_YEAR)
    path = tmp_path / "taxpayers.json"
    path.write_text(json.dumps({"taxpayers": {"custom": {"full_name": "Custom Owner", "utr": ""}}}))
    report = load_capital_gains_template("custom", TAX_YEAR, taxpayers_path=path)
    assert report.taxpayer.full_name == "Custom Owner"


def test_taxpayer_loader_requires_utr_to_be_a_string(tmp_path: Path) -> None:
    path = tmp_path / "taxpayers.json"
    path.write_text(json.dumps({"taxpayers": {"custom": {"utr": 1234567890}}}))
    with pytest.raises(ValueError, match="must be strings"):
        load_capital_gains_taxpayers(path)


def test_direct_report_construction_preserves_loss_scope_validation() -> None:
    taxpayer = load_capital_gains_taxpayers()["kirill"]
    wrong_owner_loss = BroughtForwardCapitalLoss("trading_thiago", TAX_YEAR, "CODE", Decimal("1"))
    with pytest.raises(ValueError, match="does not belong"):
        CapitalGainsReport(taxpayer, TAX_YEAR, brought_forward_losses=(wrong_owner_loss,))
    wrong_year_loss = BroughtForwardCapitalLoss(
        "trading_kirill", TaxYearWindow(date(2024, 4, 6), date(2025, 4, 5)), "CODE", Decimal("1"),
    )
    with pytest.raises(ValueError, match="tax year must match"):
        CapitalGainsReport(taxpayer, TAX_YEAR, brought_forward_losses=(wrong_year_loss,))
    valid_loss = BroughtForwardCapitalLoss("trading_kirill", TAX_YEAR, "CODE", Decimal("1"))
    with pytest.raises(ValueError, match="Duplicate"):
        CapitalGainsReport(taxpayer, TAX_YEAR, brought_forward_losses=(valid_loss, valid_loss))
