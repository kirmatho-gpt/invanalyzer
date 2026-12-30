from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from src.reporting.capital_gains_report import (
    CapitalGainsAcquisition,
    CapitalGainsAsset,
    CapitalGainsAssetComputation,
    CapitalGainsDisposal,
    CapitalGainsDisposalComputation,
    CapitalGainsReport,
    CapitalGainsTaxpayer,
    ShareIdentificationMatch,
    ShareMatchRule,
)
from src.reporting.tax_report import TaxYearWindow


TAX_YEAR = TaxYearWindow(date(2025, 4, 6), date(2026, 4, 5))


@pytest.mark.parametrize("account_name", ["isa_kirill", "isa2_kirill", "sipp_kirill", ""])
@pytest.mark.parametrize("transaction_type", [CapitalGainsAcquisition, CapitalGainsDisposal])
def test_capital_gains_transactions_reject_non_trading_accounts(account_name, transaction_type) -> None:
    if transaction_type is CapitalGainsAcquisition:
        arguments = {"acquisition_date": date(2025, 5, 15)}
    else:
        arguments = {"disposal_date": date(2025, 10, 24), "gross_proceeds": Decimal("5600")}
    with pytest.raises(ValueError, match="only support trading accounts"):
        transaction_type(account_name=account_name, quantity=Decimal("800"), **arguments)


@pytest.mark.parametrize("foreign_transaction", ["acquisition", "disposal"])
def test_report_rejects_transactions_belonging_to_another_taxpayer(foreign_transaction: str) -> None:
    acquisition = CapitalGainsAcquisition(
        acquisition_date=date(2025, 5, 15),
        account_name="trading_thiago" if foreign_transaction == "acquisition" else "trading_kirill",
        quantity=Decimal("500"),
    )
    disposal = CapitalGainsDisposal(
        disposal_date=date(2025, 10, 24),
        account_name="trading_thiago" if foreign_transaction == "disposal" else "trading_kirill",
        quantity=Decimal("800"),
        gross_proceeds=Decimal("5600"),
    )
    asset = CapitalGainsAssetComputation(
        asset=CapitalGainsAsset(name="Example plc"),
        acquisitions=(acquisition,),
        disposals=(CapitalGainsDisposalComputation(disposal=disposal),),
    )
    with pytest.raises(ValueError, match="does not belong to owner"):
        CapitalGainsReport(CapitalGainsTaxpayer(owner="kirill"), TAX_YEAR, assets=(asset,))


def test_report_preserves_cross_account_matching_and_post_year_acquisitions() -> None:
    acquisitions = (
        CapitalGainsAcquisition(
            acquisition_date=date(2025, 3, 1),
            account_name="trading_ii_kirill",
            quantity=Decimal("1000.125"),
            purchase_value=Decimal("8000.1234"),
        ),
        CapitalGainsAcquisition(
            acquisition_date=date(2026, 4, 20),
            account_name="trading_other_kirill",
            quantity=Decimal("100"),
            purchase_value=Decimal("700"),
            transaction_id="post_year_purchase",
        ),
    )
    disposal = CapitalGainsDisposal(
        disposal_date=TAX_YEAR.end_date,
        account_name="trading_ii_kirill",
        quantity=Decimal("800"),
        gross_proceeds=Decimal("5600"),
    )
    computation = CapitalGainsDisposalComputation(
        disposal=disposal,
        matches=(
            ShareIdentificationMatch(
                rule=ShareMatchRule.FOLLOWING_30_DAYS,
                quantity=Decimal("100"),
                allocated_acquisition_cost=Decimal("700"),
                acquisition_date=date(2026, 4, 20),
                acquisition_transaction_ids=("post_year_purchase",),
            ),
            ShareIdentificationMatch(
                rule=ShareMatchRule.SECTION_104,
                quantity=Decimal("700"),
                allocated_acquisition_cost=Decimal("5600"),
            ),
        ),
    )
    asset = CapitalGainsAssetComputation(
        asset=CapitalGainsAsset(name="Example plc", share_class="Ordinary"),
        acquisitions=acquisitions,
        disposals=(computation,),
    )
    report = CapitalGainsReport(CapitalGainsTaxpayer(owner="kirill"), TAX_YEAR, assets=(asset,))

    assert report.assets[0].acquisitions[0].purchase_value == Decimal("8000.1234")
    assert report.assets[0].disposals[0].matches[0].acquisition_date > TAX_YEAR.end_date
    assert acquisitions[0].fees_and_taxes == disposal.fees == Decimal("0")
    # Creating containers must not silently run a computation or make a claim.
    assert computation.gain_or_loss is None
    assert asset.share_identification.following_30_day_acquisitions_found is None
    assert report.annual_summary.capital_losses_carried_forward is None


@pytest.mark.parametrize("disposal_date", [date(2025, 4, 5), date(2026, 4, 6)])
def test_report_rejects_disposals_outside_its_tax_year(disposal_date: date) -> None:
    disposal = CapitalGainsDisposal(
        disposal_date=disposal_date,
        account_name="trading_kirill",
        quantity=Decimal("1"),
        gross_proceeds=Decimal("1"),
    )
    asset = CapitalGainsAssetComputation(
        asset=CapitalGainsAsset(name="Example plc"),
        disposals=(CapitalGainsDisposalComputation(disposal=disposal),),
    )
    with pytest.raises(ValueError, match="Disposal date must fall within"):
        CapitalGainsReport(CapitalGainsTaxpayer(owner="kirill"), TAX_YEAR, assets=(asset,))


def test_report_accepts_first_day_disposal_but_requires_gbp_amounts() -> None:
    disposal = CapitalGainsDisposal(
        disposal_date=TAX_YEAR.start_date,
        account_name="trading_kirill",
        quantity=Decimal("1"),
        gross_proceeds=Decimal("1"),
    )
    asset = CapitalGainsAssetComputation(
        asset=CapitalGainsAsset(name="Example plc"),
        disposals=(CapitalGainsDisposalComputation(disposal=disposal),),
    )
    taxpayer = CapitalGainsTaxpayer(owner="kirill")
    CapitalGainsReport(taxpayer, TAX_YEAR, assets=(asset,))
    with pytest.raises(ValueError, match="must be expressed in GBP"):
        CapitalGainsReport(taxpayer, TAX_YEAR, assets=(asset,), currency="USD")
