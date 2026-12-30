"""Generate consistent owner tax CSVs and capital gains computation PDFs."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Optional, Sequence

from src.config.capital_gains import DEFAULT_CAPITAL_GAINS_LOSSES_PATH, DEFAULT_TAXPAYERS_PATH
from src.config import DEFAULT_ACCOUNTS_PATH, load_account_display_names
from src.reporting.capital_gains_computation import summarize_capital_gains_reports
from src.reporting.tax_report import TaxEvent, summarize_tax_reports, write_tax_reports, TaxYearWindow, previous_uk_tax_year


def generate_tax_reports(
    transactions_root: Path,
    output_root: Path,
    *,
    owners: Optional[Sequence[str]] = None,
    today: Optional[date] = None,
    tax_year: Optional[TaxYearWindow] = None,
    taxpayers_path: Path = DEFAULT_TAXPAYERS_PATH,
    losses_path: Path = DEFAULT_CAPITAL_GAINS_LOSSES_PATH,
    annual_exempt_amount: Optional[Decimal] = None,
    accounts_path: Path = DEFAULT_ACCOUNTS_PATH,
) -> list[Path]:
    try:
        from src.reporting.capital_gains_pdf import write_capital_gains_pdf
    except ImportError as exc:
        raise RuntimeError("PDF tax reports require ReportLab. Install project dependencies with: python -m pip install -r requirements.txt") from exc
    year = tax_year or previous_uk_tax_year(today)
    capital = summarize_capital_gains_reports(
        transactions_root, owners=owners, today=today, tax_year=year,
        taxpayers_path=taxpayers_path, losses_path=losses_path,
        annual_exempt_amount=annual_exempt_amount,
    )
    # The existing summarizer supplies income events; replace sales with the
    # exact same matched disposal computations used in the PDFs.
    summaries = summarize_tax_reports(transactions_root, owners=owners, today=today, tax_year=year)
    for owner, report in capital.items():
        summary = summaries[owner]
        events = [event for event in summary.events if event.event_type != "sell"]
        for asset in report.assets:
            for item in asset.disposals:
                sale = item.disposal
                events.append(TaxEvent(
                    owner=owner, account_name=sale.account_name, event_date=sale.disposal_date,
                    event_type="sell", symbol=asset.asset.broker_code, description="sell of securities",
                    quantity=sale.quantity, proceeds=sale.gross_proceeds,
                    cost_basis=item.total_allowable_expenditure, realized_gain=item.gain_or_loss,
                    dividend_amount=Decimal("0"), interest_amount=Decimal("0"),
                    reportable_total=item.gain_or_loss, source_file=sale.source_file,
                    tax_year_start=year.start_date, tax_year_end=year.end_date,
                ))
        realized = report.annual_summary.capital_gains_before_losses - report.annual_summary.total_allowable_capital_losses
        summaries[owner] = replace(
            summary,
            events=tuple(sorted(events, key=lambda e: (e.event_date, e.account_name, e.event_type, e.symbol or ""))),
            realized_gains_total=realized,
            reportable_total=realized + summary.dividend_total + summary.interest_total,
        )
    # Compute and validate everything before publishing either type of report.
    account_labels = load_account_display_names(accounts_path)
    paths = [write_capital_gains_pdf(report, output_root / f"capital_gains_{owner}.pdf", account_labels=account_labels) for owner, report in sorted(capital.items())]
    return write_tax_reports(summaries, output_root) + paths
