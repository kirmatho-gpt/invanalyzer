"""Render one taxpayer's eight-section capital gains computations as a PDF."""

from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Mapping, Optional
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT, TA_RIGHT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.platypus import PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from src.reporting.capital_gains_report import CapitalGainsReport, ShareMatchRule
from src.config import load_account_display_names


def _money(value, places=2):
    if value is None:
        return "Not calculated"
    return ("-" if value < 0 else "") + f"£{abs(value):,.{places}f}"


def _quantity(value):
    if value is None:
        return "N/A"
    return f"{value:,.6f}".rstrip("0").rstrip(".")


def _date(value):
    return value.strftime("%d/%m/%Y")


def _long_date(value):
    return f"{value.day} {value.strftime('%B %Y')}"


RULE_LABELS = {
    ShareMatchRule.SAME_DAY: "Same-day acquisition",
    ShareMatchRule.FOLLOWING_30_DAYS: "Following 30 days",
    ShareMatchRule.SECTION_104: "Section 104 holding",
    ShareMatchRule.LATER_ACQUISITION: "Later acquisition",
}


def _pool_rows(movements):
    """Reconcile displayed pennies while retaining the exact computation pool."""
    rows = []
    previous_cost = None
    adjustments = 0
    for movement in movements:
        target = movement.pool_cost.quantize(Decimal("0.01"))
        change = movement.cost_change.quantize(Decimal("0.01"))
        shown = target if previous_cost is None else previous_cost + change
        rows.append((
            _date(movement.movement_date), movement.transaction.value.title(),
            _quantity(movement.quantity_change), _money(change),
            _quantity(movement.pool_quantity), _money(shown),
        ))
        if shown != target:
            rows.append((
                _date(movement.movement_date), "Display rounding", "0", _money(target - shown),
                _quantity(movement.pool_quantity), _money(target),
            ))
            adjustments += 1
        previous_cost = target
    return rows, adjustments


class _Document:
    def __init__(self, account_labels):
        self.account_labels = account_labels
        self.story = []
        self.width = A4[0] - 76
        styles = getSampleStyleSheet()
        self.body = ParagraphStyle("CGTBody", parent=styles["BodyText"], fontSize=9, leading=12, spaceAfter=5)
        self.title = ParagraphStyle("CGTTitle", parent=styles["Title"], fontName="Helvetica-Bold", fontSize=20, leading=24, alignment=TA_LEFT, spaceAfter=12)
        self.heading = ParagraphStyle("CGTHeading", parent=styles["Heading2"], fontSize=12, leading=15, spaceBefore=10, spaceAfter=6, keepWithNext=True)
        self.subheading = ParagraphStyle("CGTSubheading", parent=styles["Heading3"], fontSize=10, leading=13, spaceBefore=9, spaceAfter=6, keepWithNext=True)
        self.cell = ParagraphStyle("CGTCell", fontName="Helvetica", fontSize=8, leading=9)
        self.number = ParagraphStyle("CGTNumber", parent=self.cell, alignment=TA_RIGHT)
        self.head = ParagraphStyle("CGTTableHead", parent=self.cell, fontName="Helvetica-Bold", textColor=colors.white)

    def account_label(self, account_name):
        return self.account_labels.get(account_name, account_name.replace("_", " ").title())

    def paragraph(self, text, style=None):
        self.story.append(Paragraph(text, style or self.body))

    def table(self, headers, rows, widths=None, totals=False, numeric_columns=None):
        numeric_columns = set(numeric_columns if numeric_columns is not None else range(1, len(headers)))
        data = [[Paragraph(escape(str(text)), self.head) for text in headers]]
        for index, row in enumerate(rows):
            cells = []
            for column, value in enumerate(row):
                text = escape(str(value))
                if totals and index == len(rows) - 1:
                    text = f"<b>{text}</b>"
                cells.append(Paragraph(text, self.number if column in numeric_columns else self.cell))
            data.append(cells)
        widths = widths or [self.width / len(headers)] * len(headers)
        table = Table(data, colWidths=widths, repeatRows=1, hAlign="LEFT")
        commands = [
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#263746")),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("TOPPADDING", (0, 0), (-1, -1), 4),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
            ("LEFTPADDING", (0, 0), (-1, -1), 7),
            ("RIGHTPADDING", (0, 0), (-1, -1), 7),
            ("LINEBELOW", (0, 0), (-1, 0), 0.5, colors.HexColor("#263746")),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F3F5F7")]),
            ("LINEBELOW", (0, -1), (-1, -1), 0.5, colors.HexColor("#CCD3D9")),
        ]
        if totals:
            commands.append(("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#E5EBF0")))
        table.setStyle(TableStyle(commands))
        self.story.extend([table, Spacer(1, 5)])

    def values(self, rows, final_bold=False):
        self.table(["Description", "Value"], rows, [self.width * 0.69, self.width * 0.31], totals=final_bold)

    def header(self, report, asset=None):
        self.paragraph(escape(report.title), self.title)
        self.paragraph(f"<b>Tax year:</b> {_long_date(report.tax_year.start_date)} - {_long_date(report.tax_year.end_date)}")
        self.paragraph(f"<b>Taxpayer:</b> {escape(report.taxpayer.full_name or report.taxpayer.owner)}<br/>"
                       f"<b>UTR:</b> {escape(report.taxpayer.utr)}")
        if asset is not None:
            self.paragraph(f"<b>Asset / broker code:</b> {escape(asset.asset.broker_code)}<br/>"
                           f"<b>Asset category:</b> {escape(asset.asset.category)}<br/>"
                           f"<b>Currency:</b> GBP<br/>"
                           f"<b>Calculation method:</b> {escape(asset.calculation_method)}")
            other_codes = [code for code in asset.asset.broker_codes if code != asset.asset.broker_code]
            if other_codes:
                self.paragraph(f"<b>Other supplied broker codes:</b> {escape(', '.join(other_codes))}")
            accounts = asset.account_names or sorted({row.account_name for row in asset.acquisitions} | {item.disposal.account_name for item in asset.disposals})
            label = "Account" if len(accounts) == 1 else "Accounts"
            self.paragraph(f"<b>{label}:</b> {escape(', '.join(self.account_label(account) for account in accounts))}")

    def asset(self, report, asset):
        self.header(report, asset)
        self.paragraph("1. Opening Section 104 holding", self.heading)
        opening = asset.opening_holding
        self.values([
            ("Opening date", _long_date(opening.holding_date)),
            ("Number of shares held", _quantity(opening.quantity)),
            ("Total pooled acquisition cost", _money(opening.pooled_acquisition_cost)),
            ("Average cost per share", _money(opening.average_cost_per_share, 4)),
        ])
        self.paragraph("Opening pool reconstructed from supplied pre-year transactions, after any earlier disposals and share-identification adjustments.")
        if asset.opening_acquisitions:
            self.table(["Pre-year acquisition date", "Quantity", "Inclusive acquisition cost"], [
                (_date(row.acquisition_date), _quantity(row.quantity), _money(row.purchase_value))
                for row in asset.opening_acquisitions
            ], [self.width * fraction for fraction in (0.34, 0.28, 0.38)])
        self.paragraph("2. Acquisition transactions", self.heading)
        def acquisition_fees(amount):
            return "Included" if report.assumptions.acquisition_cost_includes_tax_and_broker_fees and not amount else _money(amount)
        rows = [(_date(row.acquisition_date), _quantity(row.quantity), _money(row.purchase_value), acquisition_fees(row.fees_and_taxes), _money(row.total_cost)) for row in asset.acquisitions]
        rows.append(("Total in tax year", _quantity(asset.acquisition_quantity_total), _money(asset.acquisition_purchase_value_total), acquisition_fees(asset.acquisition_fees_and_taxes_total) if asset.acquisition_quantity_total else "-", _money(asset.acquisition_total_cost)))
        self.table(["Acquisition date", "Quantity", "Purchase value (inclusive)", "Tax and broker fees", "Total cost"], rows,
                   [self.width * fraction for fraction in (0.17, 0.15, 0.24, 0.21, 0.23)], totals=True)
        self.paragraph("Transaction tax and broker fees are included in purchase value and are not added again. Disposal fees are assumed zero.")
        if any(not report.tax_year.contains(row.acquisition_date) for row in asset.acquisitions):
            self.paragraph("Acquisitions outside the tax year are shown where needed for share identification. The total row covers only acquisitions within the tax year.")
        self.paragraph("3. Disposal transactions", self.heading)
        summary = asset.annual_summary
        rows = [(_date(item.disposal.disposal_date), _quantity(item.disposal.quantity), _money(item.disposal.gross_proceeds), _money(item.disposal.fees), _money(item.disposal.net_proceeds)) for item in asset.disposals]
        rows.append(("Total", _quantity(asset.disposal_quantity_total), _money(summary.total_gross_disposal_proceeds), _money(summary.total_incidental_disposal_costs), _money(asset.disposal_net_proceeds_total)))
        self.table(["Disposal date", "Quantity", "Gross proceeds", "Fees", "Net proceeds"], rows,
                   [self.width * fraction for fraction in (0.17, 0.17, 0.24, 0.18, 0.24)], totals=True)
        self.paragraph("4. Section 104 pool reconciliation", self.heading)
        rows, rounding_adjustments = _pool_rows(asset.pool_movements)
        if rounding_adjustments:
            self.paragraph("Display-rounding rows are presentation adjustments only; exact pool costs and gains are unchanged.")
        self.table(["Date", "Transaction", "Quantity change", "Cost change", "Pool quantity", "Pool cost"], rows,
                   [self.width * fraction for fraction in (0.14, 0.14, 0.17, 0.19, 0.16, 0.20)], numeric_columns={2, 3, 4, 5})
        self.story.append(PageBreak())
        self.paragraph("5. Capital gain/loss computation", self.heading)
        for index, item in enumerate(asset.disposals, 1):
            sale = item.disposal
            self.paragraph(f"Disposal {index} - {_long_date(sale.disposal_date)}", self.subheading)
            ratio = f"{item.holding_proportion * 100:.4f}%" if item.holding_proportion is not None else "N/A"
            label = "Capital gain" if item.gain_or_loss >= 0 else "Capital loss"
            allocated_label = "Allocated acquisition cost (all matching rules)"
            if all(part.rule == ShareMatchRule.SECTION_104 for part in item.matches):
                allocated_label = f"Allocated acquisition cost ({_quantity(sale.quantity)} / {_quantity(item.shares_held_before_disposal)} x {_money(item.section104_pool_cost_before_disposal)})"
            self.values([
                ("Section 104 shares held before disposal", _quantity(item.shares_held_before_disposal)),
                ("Section 104 pool cost before disposal", _money(item.section104_pool_cost_before_disposal)),
                ("Number of shares disposed of", _quantity(sale.quantity)),
                ("Proportion of Section 104 holding disposed of", ratio),
                (allocated_label, _money(item.allocated_acquisition_cost)),
                ("Gross disposal proceeds", _money(sale.gross_proceeds)),
                ("Incidental disposal costs", _money(sale.fees)),
                ("Total allowable expenditure", _money(item.total_allowable_expenditure)),
                (label, _money(abs(item.gain_or_loss))),
            ], final_bold=True)
            self.table(["Share identification", "Acquisition date", "Quantity", "Allocated cost"], [
                (RULE_LABELS[part.rule], _date(part.acquisition_date) if part.acquisition_date else "Pool", _quantity(part.quantity), _money(part.allocated_acquisition_cost))
                for part in item.matches
            ], [self.width * fraction for fraction in (0.34, 0.20, 0.21, 0.25)], numeric_columns={2, 3})
            self.paragraph(f"<b>Account:</b> {escape(self.account_label(sale.account_name))}")
        self.paragraph("6. Share identification rules", self.heading)
        review = asset.share_identification
        if not review.same_day_acquisitions_found and not review.following_30_day_acquisitions_found:
            self.paragraph("No acquisitions of the same asset were found on disposal dates or within the following 30 days in the supplied history. Disposals have therefore been matched against the Section 104 holding.")
        else:
            self.paragraph("Disposals are matched first to same-day acquisitions, then to acquisitions within the following 30 days, and then to the Section 104 holding. The matching breakdown for each disposal is shown above. Same-day trades are aggregated across the taxpayer's trading accounts before allocation back to individual records.")
        self.paragraph(f"Look-ahead through {_long_date(review.checked_through_date)}. {escape(review.notes)}")
        accounts_checked = report.matching_accounts or asset.account_names
        if accounts_checked:
            self.paragraph(f"<b>Taxable accounts checked for matching:</b> {escape('; '.join(self.account_label(account) for account in accounts_checked))}")
        self.paragraph("Matching aggregates this taxpayer's supplied taxable trading accounts across brokers. ISA and registered pension holdings are outside this personal taxable pool. Taxable accounts not supplied have not been checked.")
        self.paragraph("7. Annual capital gains summary", self.heading)
        self.summary(summary, report.tax_year, taxpayer_level=False)
        self.paragraph("Loss utilisation and carry-forward are reconciled once across all assets in the taxpayer summary at the end of this document.")
        self.paragraph("8. Closing Section 104 holding", self.heading)
        closing = asset.closing_holding
        self.values([
            ("Closing date", _long_date(closing.holding_date)),
            ("Remaining shares", _quantity(closing.quantity)),
            ("Remaining pooled acquisition cost", _money(closing.pooled_acquisition_cost)),
            ("Average acquisition cost per share", _money(closing.average_cost_per_share, 4)),
        ])
        self.paragraph("The remaining Section 104 holding will be carried forward for future capital gains computations." if closing.quantity else "There is no remaining Section 104 holding for this asset.")

    def summary(self, summary, tax_year, taxpayer_level):
        rows = [
            ("Number of disposals", str(summary.number_of_disposals)),
            ("Total gross disposal proceeds", _money(summary.total_gross_disposal_proceeds)),
            ("Total allocated acquisition costs", _money(summary.total_allocated_acquisition_costs)),
            ("Total incidental disposal costs", _money(summary.total_incidental_disposal_costs)),
            ("Total allowable expenditure", _money(summary.total_allowable_expenditure)),
            ("Capital gains before losses", _money(summary.capital_gains_before_losses)),
            ("Total allowable capital losses", _money(summary.total_allowable_capital_losses)),
        ]
        if taxpayer_level:
            rows.extend([
                ("Capital losses brought forward", _money(summary.capital_losses_brought_forward)),
                ("Current-year losses utilised", _money(summary.current_year_losses_utilised)),
                ("Brought-forward losses utilised", _money(summary.brought_forward_losses_utilised)),
                (f"Total losses utilised in {tax_year.start_date.year}/{str(tax_year.end_date.year)[-2:]}", _money(summary.losses_utilised)),
                ("Annual exempt amount", _money(summary.annual_exempt_amount)),
                ("Taxable gains after losses and annual exempt amount", _money(summary.taxable_gains_after_losses_and_allowance)),
                ("Capital losses carried forward", _money(summary.capital_losses_carried_forward)),
            ])
        self.values(rows, final_bold=True)


def write_capital_gains_pdf(
    report: CapitalGainsReport,
    output_path: Path,
    *,
    account_labels: Optional[Mapping[str, str]] = None,
) -> Path:
    document = _Document(load_account_display_names() if account_labels is None else account_labels)
    for index, asset in enumerate(report.assets):
        if index:
            document.story.append(PageBreak())
        document.asset(report, asset)
    if report.assets:
        document.story.append(PageBreak())
    document.header(report)
    document.paragraph("Annual capital gains summary - all trading accounts", document.heading)
    if not report.assets:
        document.paragraph("No asset disposals were recorded for this taxpayer's trading accounts in this tax year.")
    document.summary(report.annual_summary, report.tax_year, taxpayer_level=True)
    if report.brought_forward_losses:
        document.paragraph("Configured brought-forward losses", document.heading)
        document.table(["Account", "Broker code", "Opening loss", "Comment"], [
            (document.account_label(row.account_name), row.broker_code, _money(row.amount), row.comment)
            for row in report.brought_forward_losses
        ], [document.width * fraction for fraction in (0.24, 0.16, 0.18, 0.42)], numeric_columns={2})
    document.paragraph("Current-year losses are set against current-year gains. Brought-forward losses are used only against remaining gains above the annual exempt amount. Unused losses are carried forward; the configuration file is not updated automatically.")
    document.paragraph("<b>Assumptions:</b> complete transaction history; asset identification by broker code; acquisition tax and broker fees included in acquisition cost; zero separately added costs and disposal fees; no other disposals or special adjustments.")
    document.paragraph("<b>Amounts:</b> acquisition values preserve the inclusive cash debit where available. Gross disposal proceeds use quantity multiplied by price where available, otherwise the recorded credit. Shares matched under same-day or 30-day rules do not enter or reduce the Section 104 pool. Money is displayed to two decimal places; pool calculations retain Decimal precision.")
    document.paragraph("<b>Currency and record checks:</b> amounts are taken as supplied in GBP. Broker contract notes, embedded charges and any original FX conversions have not been independently verified.")

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setStrokeColor(colors.HexColor("#CCD3D9"))
        canvas.line(38, 35, A4[0] - 38, 35)
        canvas.setFont("Helvetica", 8)
        canvas.drawString(38, 23, f"{report.taxpayer.full_name or report.taxpayer.owner} | {report.tax_year.start_date.year}-{report.tax_year.end_date.year}")
        canvas.drawRightString(A4[0] - 38, 23, f"Page {doc.page}")
        canvas.restoreState()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=output_path.parent, suffix=".pdf", delete=False) as handle:
        temporary = Path(handle.name)
    try:
        pdf = SimpleDocTemplate(str(temporary), pagesize=A4, leftMargin=38, rightMargin=38,
                                topMargin=38, bottomMargin=48, title=report.title,
                                author=report.taxpayer.full_name or report.taxpayer.owner)
        pdf.build(document.story, onFirstPage=footer, onLaterPages=footer)
        os.replace(temporary, output_path)
    finally:
        temporary.unlink(missing_ok=True)
    return output_path
