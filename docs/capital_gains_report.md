# Capital gains computation reports

`src.reporting.capital_gains_report` defines immutable data containers for the
**Capital Gains Tax Computation** report. `capital_gains_computation` populates
them from normalized transactions and `capital_gains_pdf` renders the requested
eight-section layout, with one PDF per taxpayer and one computation per asset.
These are supporting computations, not an electronic HMRC submission.

## Generate reports

Install dependencies with `python -m pip install -r requirements.txt`, then run:

```sh
python -m scripts.report_tax \
  --transactions /path/to/normalized \
  --output /path/to/reports \
  --owners kirill thiago \
  --tax-year 2025-2026
```

This writes `tax_report_kirill.csv`, `tax_report_thiago.csv`,
`capital_gains_kirill.pdf` and `capital_gains_thiago.pdf`. The `process_all`
pipeline writes the same tax outputs automatically. Omit `--tax-year` to use
the previous completed UK tax year. Custom `--taxpayers-config` and
`--capital-losses-config` paths are supported by both commands.
Account numbers are stored in `src/config/accounts.json` under `account_numbers`.
PDFs display labels such as `Interactive Investor Trading Account 3733388`,
including in the brought-forward loss table, and omit source filenames and
reference lists. Normalized data, tax CSV account keys and internal audit
metadata retain their existing identifiers. The tax command accepts
`--accounts-config`; the full pipeline uses its existing `--config` file for
these settings.

The tax CSV sales and PDFs use the same matched acquisition costs and gains.
Dividend and interest rows stay in the CSV only. PDFs still contain a zero-
disposal annual summary when an owner has no disposals. Re-running replaces
the corresponding owner files in the chosen output directory.

## Report structure

`CapitalGainsReport` contains a `CapitalGainsTaxpayer`, the existing `TaxYearWindow`,
asset computations, and a separate taxpayer-wide annual summary. Full name and
UTR are loaded from `src/config/taxpayers.json`. Kirill and Thiago are configured;
Thiago's UTR is blank for now. A different config path can be supplied to the
loader.

Each `CapitalGainsAssetComputation` represents a company and share class across
one owner's trading accounts. Use `CapitalGainsAsset.broker_code` for the asset
code already present in the broker export (`symbol`, falling back to SEDOL).
No ISIN, share-class lookup or name enrichment is required under the current
assumptions. Optional metadata fields remain available for future use.
`account_names` lists every account contributing to that asset's supplied
history, including accounts with opening holdings but no in-year trades. All
taxable trading accounts for an owner are pooled across brokers. Matching uses
supplied SEDOLs to join ticker/code aliases where available; ambiguous identifiers
without a SEDOL are rejected. Different taxpayers are always kept separate.
ISAs and registered pension holdings remain outside this personal taxable pool.
Use one computation per asset with disposals when assembling a completed report;
an empty computation can be used as a template before data is available.

| Requested template section | Container / fields |
| --- | --- |
| Header | `CapitalGainsReport`, `CapitalGainsTaxpayer`, `CapitalGainsAsset`, asset `calculation_method` |
| 1. Opening Section 104 holding | `opening_holding: Section104Holding` |
| 2. Acquisition transactions | `acquisitions: tuple[CapitalGainsAcquisition, ...]` and `acquisition_*_total` / `acquisition_total_cost` |
| 3. Disposal transactions | Each `disposals` entry's `disposal: CapitalGainsDisposal`; quantity and net proceeds totals on the asset; gross proceeds and fees totals in `annual_summary` |
| 4. Section 104 pool reconciliation | `pool_movements: tuple[Section104PoolMovement, ...]` |
| 5. Capital gain/loss computation | `disposals: tuple[CapitalGainsDisposalComputation, ...]`, including allocation and matching breakdowns |
| 6. Share identification rules | `share_identification: ShareIdentificationReview` and each disposal computation's `matches` |
| 7. Annual capital gains summary | `annual_summary: CapitalGainsAnnualSummary` on each asset and on the taxpayer report |
| 8. Closing Section 104 holding | `closing_holding: Section104Holding` |
| Closing explanations / claim wording | Asset and report `notes`, populated only after computation/review |

## Conventions for later population

- Monetary values are `Decimal` in GBP; quantities also use `Decimal` to preserve
  fractional shares. Dates are `datetime.date`; disposal/acquisition dates are
  contract/trade dates, rather than settlement dates. Formatting and rounding
  belong to the PDF output layer.
- The pool reconciliation includes explicit `Display rounding` rows when
  rounded changes would otherwise differ from the displayed closing balance.
  These make the displayed pennies add up without changing the exact internal
  pool, allowable expenditure, tax-year gain/loss, or future cost basis.
- Opening pools include the pre-year acquisition inputs used in reconstruction.
  Acquisition fee cells say `Included`, rather than suggesting embedded charges
  were zero. Contract notes and original FX conversions are not independently
  verified by the generator. All inputs are taken as supplied in GBP.
- Acquisition costs **include transaction tax and broker fees**. Populate
  `purchase_value` with the inclusive acquisition amount from transaction
  history, preserving the cash debit rather than substituting price times
  quantity where that would exclude charges. `fees_and_taxes` defaults to zero
  and represents only additional charges not already included in that amount.
  Embedded tax and fees must not be added again to `total_cost` or pooled cost.
- Disposal fees retain the zero assumption. Results that have not been
  calculated (including totals, average costs and gain/loss) remain `None`.
  Transaction history is assumed complete, there are no other disposals, and no
  special adjustments are required. These choices are recorded in the report's
  `CapitalGainsReportAssumptions`; they do not bypass share identification.
- Per-disposal `gain_or_loss` is signed: a loss of £810 is `Decimal("-810")`.
  Summary gains and losses are separate positive amounts. `holding_proportion`
  is a fraction: `Decimal("0.4")` represents 40%.
- Acquisition and disposal records retain the account, transaction ID and source
  file. They accept only `trading` / `trading_*` account names, using the existing
  tax report convention. A report also checks that those accounts belong to its
  taxpayer and that disposal dates fall within its tax year.
- Acquisitions may precede or follow the report year, so opening costs and
  post-year matching can be represented. Pool movements store signed quantity
  and cost changes plus the resulting balances, including opening/closing rows.
- [HMRC HS284 (2025/26)](https://www.gov.uk/government/publications/shares-and-capital-gains-tax-hs284-self-assessment-helpsheet/hs284-shares-and-capital-gains-tax-2026)
  gives priority to same-day acquisitions, then acquisitions within the following
  30 days, then the Section 104 holding. `ShareMatchRule` represents these and
  later-acquisition matches; a disposal may contain multiple matching parts.
  All same-day trades are aggregated across an owner's trading accounts before
  30-day matching; residual shares are processed through the Section 104 pool
  chronologically. Calculations retain Decimal precision, with per-disposal
  money rounded to pennies for reporting. The available history is assumed
  complete, including the look-ahead. Missing dates/quantities/codes, non-GBP
  trades and insufficient pool quantities are rejected rather than silently
  producing a zero-cost sale. Short sales requiring later-acquisition matching
  beyond the 30-day window are not supported by this generator.
  PDFs explicitly list the supplied taxable accounts checked. Accounts whose
  data has not been supplied have not been checked; they must be included in
  the history for a complete computation.
- Loss utilisation, brought-forward losses and carry-forward fields are
  reconciled once at taxpayer level. Current-year losses offset gains first;
  brought-forward losses are used only above the annual exempt amount. Unused
  losses are carried forward in the PDF, without rewriting the configuration.
  Per-asset summaries show gross gains and losses, without duplicating the
  taxpayer's loss utilisation or carry-forward balance.
- The default annual exempt amount is the standard individual amount for the
  selected tax year (2021/22 through 2026/27 are supported). Set
  `--annual-exempt-amount` to override it, including zero, or for another year.
  The report shows this amount explicitly. No tax liability/rate is calculated.
- Acquisition amounts use the recorded cash debit, including broker fees and
  transaction tax. Gross disposal proceeds use price multiplied by quantity
  where available, falling back to credit. Separately added costs and disposal
  fees are zero. Consequently these reports can differ from earlier CSVs that
  used price multiplied by quantity for acquisition cost.

## Brought-forward loss configuration

Edit `src/config/capital_gains_losses.json` to enter opening loss balances.
The nesting is **target tax year → trading account → asset broker code → GBP
amount**. `2025-2026` means 6 April 2025 through 5 April 2026; the amount is a
loss brought **into** this year, rather than a loss arising during it.

For example (illustrative codes and amounts only; not preloaded):

```json
{
  "losses_brought_forward": {
    "2025-2026": {
      "trading_kirill": {
        "BROKER_CODE_A": "810.00",
        "BROKER_CODE_B": "536.00"
      },
      "trading_thiago": {}
    }
  }
}
```

Use the exact asset code from the export, not a provider name such as `ii`.
Amounts must be non-negative decimal strings without currency symbols or
thousands separators. Empty account objects and missing entries mean zero.
Non-trading accounts, malformed years, invalid/non-finite amounts and duplicate
normalised account/code entries are rejected.

An entry can also be an object with an `amount` string and an optional `comment`
string, so explanations can be kept in valid JSON and retained in the loaded
container. For example, the configuration now includes Kirill's supplied loss:

```json
"2026-2027": {
  "trading_kirill": {
    "B2PLJM6": {
      "amount": "1345.13",
      "comment": "Brought forward from 2025-2026 because there were no capital gains in that tax year. Loss arose on the disposal of B2PLJM6 on 2026-03-23."
    }
  }
}
```

`load_capital_gains_template` selects only the requested owner's accounts and
tax year, retains the individual `BroughtForwardCapitalLoss` records, and sets
the report's opening loss total to their sum. Enter each opening loss once:
account/code attribution records its source, not a restriction on which future
gains may use it. Asset summaries do not each receive another copy of the total.
The empty-template loader leaves loss utilisation and closing carry-forward
uncalculated; the report generator computes them. There is no automatic write
of carry-forward balances into another configured year.

## Empty template example

```python
from datetime import date

from src.config.capital_gains import load_capital_gains_template
from src.reporting.tax_report import TaxYearWindow

template = load_capital_gains_template(
    owner="kirill",
    tax_year=TaxYearWindow(date(2025, 4, 6), date(2026, 4, 5)),
)
```

This lower-level loader still reads just the two configuration files and prepares
an empty container. Use `src.reporting.tax_reporting.generate_tax_reports` or the
commands above to calculate and write complete CSV/PDF reports.
