from __future__ import annotations

import csv
import json
import subprocess
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("reportlab")
pdfplumber = pytest.importorskip("pdfplumber")

from src.reporting.tax_report import TaxYearWindow
from src.reporting.tax_reporting import generate_tax_reports
from src.reporting.capital_gains_computation import summarize_capital_gains_reports
from src.reporting.capital_gains_pdf import _pool_rows
from scripts.process_all import run_full_pipeline
from test_capital_gains_computation import trade, write_transactions


YEAR = TaxYearWindow(date(2025, 4, 6), date(2026, 4, 5))


def _text(path):
    with pdfplumber.open(path) as document:
        return "\n".join(page.extract_text() or "" for page in document.pages)


def test_pdf_generation_separates_owners_and_matches_tax_csv(tmp_path):
    root = tmp_path / "normalized"
    write_transactions(root, "trading_kirill", [
        trade("2025-04-10", "buy", 10, 110, "CODE_K", price="10"),
        trade("2025-05-01", "sell", 5, 150, "CODE_K"),
        {**trade("2025-05-01", "sell", 1, 7, "CODE_K"), "description": "dividend"},
    ])
    write_transactions(root, "trading_thiago", [
        trade("2025-03-01", "buy", 2, 200, "CODE_T"),
        trade("2025-05-01", "sell", 1, 100, "CODE_T"),
    ])
    losses_path = tmp_path / "losses.json"
    losses_path.write_text(json.dumps({"losses_brought_forward": {"2025-2026": {
        "trading_kirill": {"OLD": {"amount": "500.00", "comment": "Unused earlier-year loss."}},
    }}}))
    output = tmp_path / "reports"
    paths = generate_tax_reports(root, output, tax_year=YEAR, losses_path=losses_path)
    assert sorted(path.name for path in paths) == [
        "capital_gains_kirill.pdf", "capital_gains_thiago.pdf", "tax_report_kirill.csv", "tax_report_thiago.csv",
    ]
    kirill, thiago = _text(output / "capital_gains_kirill.pdf"), _text(output / "capital_gains_thiago.pdf")
    assert "CODE_K" in kirill and "CODE_T" not in kirill
    assert "CODE_T" in thiago and "CODE_K" not in thiago
    assert "Unused earlier-year loss." in kirill
    assert "Unused earlier-year loss." not in thiago
    assert "£55.00" in kirill and "£95.00" in kirill
    assert "Included" in kirill
    assert "Interactive Investor Trading Account 3733843" in kirill
    assert "Interactive Investor Trading Account 3733388" in thiago
    for text in (kirill, thiago):
        assert "trading_kirill" not in text and "trading_thiago" not in text
        assert "Source:" not in text and "test.csv" not in text
        assert "References:" not in text and "gov.uk" not in text
    assert "Not calculated" not in kirill + thiago
    for section in [
        "1. Opening Section 104 holding", "2. Acquisition transactions", "3. Disposal transactions",
        "4. Section 104 pool reconciliation", "5. Capital gain/loss computation",
        "6. Share identification rules", "7. Annual capital gains summary", "8. Closing Section 104 holding",
    ]:
        assert section in kirill
    with (output / "tax_report_kirill.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    sale = next(row for row in rows if row["event_type"] == "sell")
    assert Decimal(sale["cost_basis"]) == 55
    assert Decimal(sale["realized_gain"]) == 95
    assert Decimal(rows[-1]["reportable_total"]) == 102
    assert sale["account_name"] == "trading_kirill"


def test_pdf_lists_an_account_that_only_contributed_opening_holdings(tmp_path):
    root = tmp_path / "normalized"
    write_transactions(root, "trading_kirill", [
        trade("2025-03-01", "buy", 10, 100, "AAA", sedol="B123456"),
        trade("2025-05-01", "sell", 10, 200, "AAA", sedol="B123456"),
    ])
    write_transactions(root, "trading_other_kirill", [trade("2025-03-02", "buy", 20, 400, "B123456")])
    accounts_path = tmp_path / "accounts.json"
    accounts_path.write_text(json.dumps({
        "accounts": {"trading_kirill": "ii", "trading_other_kirill": "ii"},
        "account_numbers": {"trading_kirill": "3733843", "trading_other_kirill": "9999999"},
    }))
    generate_tax_reports(root, tmp_path / "reports", owners=["kirill"], tax_year=YEAR, accounts_path=accounts_path)
    text = _text(tmp_path / "reports/capital_gains_kirill.pdf")
    assert text.count("Asset / broker code:") == 1
    assert "Interactive Investor Trading Account 3733843" in text
    assert "Interactive Investor Trading Account 9999999" in text
    assert "£500.00" in text and "£166.67" in text
    assert "Pre-year acquisition date" in text
    assert "broker fees are included in purchase value" in text


def test_rio_display_rounding_reconciles_pennies_without_changing_exact_pool(tmp_path):
    root = tmp_path / "normalized"
    write_transactions(root, "trading_thiago", [
        trade("2025-03-01", "buy", 396, 20156, "RIO"),
        trade("2025-12-01", "sell", 28, "1532.39", "RIO"),
        trade("2026-01-28", "sell", 75, "5040.32", "RIO"),
    ])
    report = summarize_capital_gains_reports(root, owners=["thiago"], tax_year=YEAR)["thiago"]
    asset = report.assets[0]
    rows, adjustments = _pool_rows(asset.pool_movements)
    assert adjustments == 1
    assert any(row[1] == "Display rounding" and row[3] == "-£0.01" for row in rows)
    previous = None
    for row in rows:
        change = Decimal(row[3].replace("£", "").replace(",", ""))
        balance = Decimal(row[5].replace("£", "").replace(",", ""))
        if previous is not None:
            assert previous + change == balance
        previous = balance
    assert previous == Decimal("14913.40")
    assert abs(asset.closing_holding.pooled_acquisition_cost - Decimal("20156") * 293 / 396) < Decimal("1e-20")
    assert asset.closing_holding.quantity == 293
    generate_tax_reports(root, tmp_path / "reports", owners=["thiago"], tax_year=YEAR)
    text = _text(tmp_path / "reports/capital_gains_thiago.pdf")
    assert "presentation adjustments only" in text
    assert "-£0.01" in text and "£14,913.40" in text


def test_pdf_handles_no_disposals_and_blank_utr(tmp_path):
    root = tmp_path / "normalized"
    root.mkdir()
    generate_tax_reports(root, tmp_path / "reports", tax_year=YEAR)
    text = _text(tmp_path / "reports" / "capital_gains_thiago.pdf")
    assert "No asset disposals" in text
    assert "UTR:" in text
    assert "None" not in text and "Not calculated" not in text


def test_long_acquisition_tables_paginate_within_page_bounds(tmp_path):
    root = tmp_path / "normalized"
    rows = [trade((date(2025, 4, 6) + timedelta(days=i)).isoformat(), "buy", 10, 100) for i in range(60)]
    rows.append(trade("2025-10-01", "sell", 100, 1500))
    write_transactions(root, "trading_kirill", rows)
    generate_tax_reports(root, tmp_path / "reports", owners=["kirill"], tax_year=YEAR)
    with pdfplumber.open(tmp_path / "reports" / "capital_gains_kirill.pdf") as document:
        assert len(document.pages) >= 4
        for page in document.pages:
            assert f"Page {page.page_number}" in page.extract_text()
            assert all(37 <= char["x0"] and char["x1"] <= page.width - 37 for char in page.chars)


def test_tax_cli_generates_both_formats_for_requested_year(tmp_path):
    root = tmp_path / "normalized"
    write_transactions(root, "trading_kirill", [
        trade("2025-03-01", "buy", 10, 100), trade("2025-05-01", "sell", 5, 100),
    ])
    output = tmp_path / "reports"
    result = subprocess.run([
        sys.executable, "-m", "scripts.report_tax", "--transactions", str(root),
        "--output", str(output), "--tax-year", "2025-2026", "--owners", "kirill", "thiago",
    ], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert len(list(output.glob("*.pdf"))) == 2
    assert len(list(output.glob("*.csv"))) == 2


def test_full_pipeline_also_generates_owner_pdfs(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    path = raw / "transactions_trading_kirill_20260405.csv"
    path.write_text(
        "Date,Settlement Date,Symbol,Sedol,Quantity,Price,Description,Reference,Debit,Credit,Running Balance\n"
        "01/03/2025,03/03/2025,AAA,,10,10,AAA Del trade,buy,100,,\n"
        "01/05/2025,03/05/2025,AAA,,5,20,AAA Del trade,sell,,100,\n"
    )
    holdings = tmp_path / "holdings"
    holdings.mkdir()
    output = tmp_path / "reports"
    run_full_pipeline(
        transactions_input_root=raw, holdings_input_root=holdings,
        normalized_root=tmp_path / "normalized", reports_root=output,
        config_path=Path("src/config/accounts.json"), tax_year=YEAR,
    )
    assert (output / "capital_gains_kirill.pdf").is_file()
    assert (output / "capital_gains_thiago.pdf").is_file()


def test_computation_error_does_not_publish_a_pdf_or_csv(tmp_path):
    root = tmp_path / "normalized"
    write_transactions(root, "trading_kirill", [trade("2025-05-01", "sell", 5, 100)])
    output = tmp_path / "reports"
    with pytest.raises(ValueError, match="Insufficient Section 104"):
        generate_tax_reports(root, output, tax_year=YEAR)
    assert not output.exists()
