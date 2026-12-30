"""Data containers for the Capital Gains Tax Computation PDF report.

These models mirror the supplied eight-section template; they do not read
transactions, perform share matching, calculate tax, or write reports. Monetary
values are Decimal amounts in GBP, quantities are positive unless explicitly
labelled as changes, and dates are contract/trade dates rather than settlement
dates. Acquisition costs include transaction tax and broker fees; separately
added costs default to zero. Uncomputed results and unchecked
share-identification conditions remain None, rather than implying a conclusion.

A report belongs to one taxpayer and tax year. Each asset computation represents
one company/share class across that taxpayer's trading accounts, retaining the
source account and transaction for audit. ISA and other account types are
excluded. Acquisitions may extend beyond the tax year to support the 30-day rule.

Share identification guidance (HS284, 2025/26):
https://www.gov.uk/government/publications/shares-and-capital-gains-tax-hs284-self-assessment-helpsheet/hs284-shares-and-capital-gains-tax-2026
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from enum import Enum
from typing import Optional

from src.reporting.tax_report import TaxYearWindow, _is_trading_account, _owner_for_account


ZERO = Decimal("0")


def _validate_trading_account(account_name: str) -> None:
    if not _is_trading_account(account_name):
        raise ValueError(f"Capital gains computations only support trading accounts: {account_name!r}")


class ShareMatchRule(str, Enum):
    SAME_DAY = "same_day"
    FOLLOWING_30_DAYS = "following_30_days"
    SECTION_104 = "section_104"
    LATER_ACQUISITION = "later_acquisition"


class PoolTransactionType(str, Enum):
    OPENING = "opening"
    BUY = "buy"
    SELL = "sell"
    ADJUSTMENT = "adjustment"
    CLOSING = "closing"


@dataclass(frozen=True)
class CapitalGainsTaxpayer:
    owner: str
    full_name: str = ""
    utr: str = ""


@dataclass(frozen=True)
class CapitalGainsAsset:
    name: str = ""
    broker_code: str = ""
    ticker: str = ""
    isin: str = ""
    sedol: str = ""
    share_class: str = ""
    category: str = "Listed shares and securities"
    broker_codes: tuple[str, ...] = ()


@dataclass(frozen=True)
class CapitalGainsReportAssumptions:
    """User-selected inputs for the computation and output layers."""

    use_broker_codes_only: bool = True
    complete_transaction_history: bool = True
    acquisition_cost_includes_tax_and_broker_fees: bool = True
    disposal_fees_assumed_zero: bool = True
    other_disposals_assumed_none: bool = True
    special_adjustments_assumed_none: bool = True


@dataclass(frozen=True)
class BroughtForwardCapitalLoss:
    """Configured opening loss for the target tax year, with source attribution.

    broker_code is the asset code in the broker export (symbol/SEDOL), not the
    broker provider name. Attribution is retained for audit and later taxpayer
    aggregation; it does not restrict which gains can use a loss.
    """

    account_name: str
    tax_year: TaxYearWindow
    broker_code: str
    amount: Decimal
    comment: str = ""

    def __post_init__(self) -> None:
        _validate_trading_account(self.account_name)
        if not self.broker_code.strip():
            raise ValueError("A brought-forward capital loss requires a broker code")
        if not self.amount.is_finite() or self.amount < ZERO:
            raise ValueError("Brought-forward capital losses must be finite, non-negative amounts")


@dataclass(frozen=True)
class Section104Holding:
    """Sections 1 and 8: opening or closing pooled holding, not a valuation."""

    holding_date: date
    quantity: Decimal
    pooled_acquisition_cost: Decimal = ZERO
    average_cost_per_share: Optional[Decimal] = None


@dataclass(frozen=True)
class CapitalGainsAcquisition:
    """Section 2: acquisition amounts include transaction tax and broker fees.

    Under the report's default assumptions, purchase_value is the inclusive
    acquisition amount from transaction history. fees_and_taxes represents only
    additional costs not already included in that amount, and defaults to zero.
    Embedded charges must not be added again when populating total_cost. The
    transaction loader preserves the inclusive cash debit rather
    than replace it with price times quantity when that would exclude charges.
    """

    acquisition_date: date
    account_name: str
    quantity: Decimal
    purchase_value: Decimal = ZERO
    fees_and_taxes: Decimal = ZERO
    total_cost: Optional[Decimal] = None
    transaction_id: str = ""
    source_file: str = ""

    def __post_init__(self) -> None:
        _validate_trading_account(self.account_name)


@dataclass(frozen=True)
class CapitalGainsDisposal:
    """Section 3: disposal proceeds, excluding dividends and interest."""

    disposal_date: date
    account_name: str
    quantity: Decimal
    gross_proceeds: Decimal
    fees: Decimal = ZERO
    net_proceeds: Optional[Decimal] = None
    transaction_id: str = ""
    source_file: str = ""

    def __post_init__(self) -> None:
        _validate_trading_account(self.account_name)


@dataclass(frozen=True)
class Section104PoolMovement:
    """Section 4: signed changes and the resulting pool balances."""

    movement_date: date
    transaction: PoolTransactionType
    quantity_change: Decimal
    cost_change: Decimal
    pool_quantity: Decimal
    pool_cost: Decimal
    transaction_id: str = ""
    notes: str = ""


@dataclass(frozen=True)
class ShareIdentificationMatch:
    """Part of a disposal matched by one rule; a disposal can have many parts.

    Acquisition references can identify multiple same-day purchases. A Section
    104 match generally has no individual acquisition date or transaction IDs.
    Allocated cost includes any acquisition fees/taxes attributed to this part.
    """

    rule: ShareMatchRule
    quantity: Decimal
    allocated_acquisition_cost: Decimal = ZERO
    acquisition_date: Optional[date] = None
    acquisition_transaction_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class CapitalGainsDisposalComputation:
    """Section 5; section 3 uses the underlying disposal transaction.

    holding_proportion is a fraction (0.4 means 40%), where applicable.
    gain_or_loss is signed: positive for a gain, negative for a loss. Allocated
    acquisition cost covers all matches, not only the Section 104 portion.
    """

    disposal: CapitalGainsDisposal
    shares_held_before_disposal: Optional[Decimal] = None
    section104_pool_cost_before_disposal: Decimal = ZERO
    holding_proportion: Optional[Decimal] = None
    allocated_acquisition_cost: Decimal = ZERO
    total_allowable_expenditure: Optional[Decimal] = None
    gain_or_loss: Optional[Decimal] = None
    matches: tuple[ShareIdentificationMatch, ...] = ()


@dataclass(frozen=True)
class ShareIdentificationReview:
    """Section 6: None means unchecked, rather than no matching acquisitions.

    checked_through_date records coverage of the post-disposal look-ahead,
    including acquisitions after the tax year ends. Notes hold the eventual
    explanation of the matching rules used; no declaration is assumed here.
    """

    same_day_acquisitions_found: Optional[bool] = None
    following_30_day_acquisitions_found: Optional[bool] = None
    checked_through_date: Optional[date] = None
    notes: str = ""


@dataclass(frozen=True)
class CapitalGainsAnnualSummary:
    """Section 7, reusable for an asset or the whole taxpayer report.

    Totals remain None until populated. Gains, losses and losses utilised are
    positive amounts, unlike the signed per-disposal gain_or_loss. Loss use and
    carry-forward are taxpayer-level decisions and must not be inferred from
    an individual asset's losses. Brought-forward losses are stored separately
    so the eventual annual reconciliation can distinguish earlier-year claims.
    """

    number_of_disposals: Optional[int] = None
    total_gross_disposal_proceeds: Optional[Decimal] = None
    total_allocated_acquisition_costs: Optional[Decimal] = None
    total_incidental_disposal_costs: Optional[Decimal] = None
    total_allowable_expenditure: Optional[Decimal] = None
    capital_gains_before_losses: Optional[Decimal] = None
    total_allowable_capital_losses: Optional[Decimal] = None
    capital_losses_brought_forward: Optional[Decimal] = None
    losses_utilised: Optional[Decimal] = None
    capital_losses_carried_forward: Optional[Decimal] = None
    current_year_losses_utilised: Optional[Decimal] = None
    brought_forward_losses_utilised: Optional[Decimal] = None
    annual_exempt_amount: Optional[Decimal] = None
    taxable_gains_after_losses_and_allowance: Optional[Decimal] = None


@dataclass(frozen=True)
class CapitalGainsAssetComputation:
    """The eight template sections for one asset/share class.

    Opening/closing holdings may be absent while preparing an empty template.
    Acquisition totals are populated by the computation layer.
    Only assets with disposals should appear in a completed report.
    """

    asset: CapitalGainsAsset
    opening_holding: Optional[Section104Holding] = None
    acquisitions: tuple[CapitalGainsAcquisition, ...] = ()
    disposals: tuple[CapitalGainsDisposalComputation, ...] = ()
    pool_movements: tuple[Section104PoolMovement, ...] = ()
    share_identification: ShareIdentificationReview = field(default_factory=ShareIdentificationReview)
    annual_summary: CapitalGainsAnnualSummary = field(default_factory=CapitalGainsAnnualSummary)
    closing_holding: Optional[Section104Holding] = None
    acquisition_quantity_total: Optional[Decimal] = None
    acquisition_purchase_value_total: Optional[Decimal] = None
    acquisition_fees_and_taxes_total: Optional[Decimal] = None
    acquisition_total_cost: Optional[Decimal] = None
    disposal_quantity_total: Optional[Decimal] = None
    disposal_net_proceeds_total: Optional[Decimal] = None
    calculation_method: str = "Section 104 share pooling (subject to share identification rules)"
    notes: str = ""
    account_names: tuple[str, ...] = ()
    opening_acquisitions: tuple[CapitalGainsAcquisition, ...] = ()


@dataclass(frozen=True)
class CapitalGainsReport:
    """Container for one taxpayer's GBP computation for a specific tax year.

    No data is loaded or calculated on construction. Asset and report summaries
    are deliberately separate, allowing a later generator to aggregate several
    assets and apply losses at taxpayer level. Personal details and opening
    losses can be supplied through the dedicated configuration loader.
    """

    taxpayer: CapitalGainsTaxpayer
    tax_year: TaxYearWindow
    assets: tuple[CapitalGainsAssetComputation, ...] = ()
    annual_summary: CapitalGainsAnnualSummary = field(default_factory=CapitalGainsAnnualSummary)
    currency: str = "GBP"
    title: str = "Capital Gains Tax Computation"
    notes: str = ""
    brought_forward_losses: tuple[BroughtForwardCapitalLoss, ...] = ()
    assumptions: CapitalGainsReportAssumptions = field(default_factory=CapitalGainsReportAssumptions)
    matching_accounts: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.currency != "GBP":
            raise ValueError("Capital gains report amounts must be expressed in GBP")
        if not self.taxpayer.owner.strip():
            raise ValueError("A capital gains report requires a taxpayer owner")
        for account in self.matching_accounts:
            _validate_trading_account(account)
            if _owner_for_account(account, [self.taxpayer.owner]) is None:
                raise ValueError("Matching account does not belong to this taxpayer")
        loss_keys = set()
        for loss in self.brought_forward_losses:
            if loss.tax_year != self.tax_year:
                raise ValueError("Brought-forward loss tax year must match the report's tax year")
            if _owner_for_account(loss.account_name, [self.taxpayer.owner]) is None:
                raise ValueError(f"Loss account {loss.account_name!r} does not belong to this taxpayer")
            key = (loss.account_name.strip().casefold(), loss.broker_code)
            if key in loss_keys:
                raise ValueError("Duplicate brought-forward loss for the same account and broker code")
            loss_keys.add(key)
        for computation in self.assets:
            for account in computation.account_names:
                _validate_trading_account(account)
                if _owner_for_account(account, [self.taxpayer.owner]) is None:
                    raise ValueError("Asset account does not belong to this taxpayer")
            transactions = (
                *computation.opening_acquisitions,
                *computation.acquisitions,
                *(item.disposal for item in computation.disposals),
            )
            for transaction in transactions:
                _validate_trading_account(transaction.account_name)
                if _owner_for_account(transaction.account_name, [self.taxpayer.owner]) is None:
                    raise ValueError(
                        f"Account {transaction.account_name!r} does not belong to "
                        f"owner {self.taxpayer.owner!r}"
                    )
            for item in computation.disposals:
                if not self.tax_year.contains(item.disposal.disposal_date):
                    raise ValueError("Disposal date must fall within the report's tax year")
