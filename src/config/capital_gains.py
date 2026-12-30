"""Load taxpayer details and manually configured opening capital losses.

This module only prepares report containers. It does not read transactions,
match shares, allocate losses, or generate reports.
"""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Dict

from src.reporting.capital_gains_report import (
    BroughtForwardCapitalLoss,
    CapitalGainsAnnualSummary,
    CapitalGainsReport,
    CapitalGainsTaxpayer,
)
from src.reporting.tax_report import TaxYearWindow, _is_trading_account, _owner_for_account


DEFAULT_TAXPAYERS_PATH = Path(__file__).with_name("taxpayers.json")
DEFAULT_CAPITAL_GAINS_LOSSES_PATH = Path(__file__).with_name("capital_gains_losses.json")


def _load_mapping(path: Path, key: str) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get(key), dict):
        raise ValueError(f"{key} must be a mapping in {path}")
    return data[key]


def load_capital_gains_taxpayers(
    config_path: Path = DEFAULT_TAXPAYERS_PATH,
) -> Dict[str, CapitalGainsTaxpayer]:
    taxpayers: Dict[str, CapitalGainsTaxpayer] = {}
    for owner, details in _load_mapping(config_path, "taxpayers").items():
        owner = owner.strip().casefold()
        if not owner or owner in taxpayers or not isinstance(details, dict):
            raise ValueError("Taxpayer owners must be unique non-empty names with detail mappings")
        full_name = details.get("full_name", "")
        utr = details.get("utr", "")
        if not isinstance(full_name, str) or not isinstance(utr, str):
            raise ValueError("Taxpayer full_name and utr must be strings")
        taxpayers[owner] = CapitalGainsTaxpayer(owner=owner, full_name=full_name, utr=utr)
    return taxpayers


def parse_tax_year(label: str) -> TaxYearWindow:
    try:
        start_year, end_year = (int(part) for part in label.split("-"))
        if end_year != start_year + 1 or label != f"{start_year:04d}-{end_year:04d}":
            raise ValueError
        return TaxYearWindow(date(start_year, 4, 6), date(end_year, 4, 5))
    except ValueError as exc:
        raise ValueError(f"Invalid tax year {label!r}; use consecutive years such as '2025-2026'") from exc


def load_brought_forward_capital_losses(
    config_path: Path = DEFAULT_CAPITAL_GAINS_LOSSES_PATH,
) -> tuple[BroughtForwardCapitalLoss, ...]:
    losses: list[BroughtForwardCapitalLoss] = []
    seen_keys = set()
    for label, accounts in _load_mapping(config_path, "losses_brought_forward").items():
        tax_year = parse_tax_year(label)
        if not isinstance(accounts, dict):
            raise ValueError(f"Loss accounts for {label} must be a mapping")
        for account_name, codes in accounts.items():
            account_name = account_name.strip().casefold()
            if not _is_trading_account(account_name):
                raise ValueError(f"Brought-forward losses only support trading accounts: {account_name!r}")
            if not isinstance(codes, dict):
                raise ValueError(f"Broker codes for {account_name!r} must be a mapping")
            for broker_code, value in codes.items():
                broker_code = broker_code.strip()
                key = (label, account_name, broker_code)
                if key in seen_keys:
                    raise ValueError("Duplicate brought-forward loss for the same year, account and broker code")
                seen_keys.add(key)
                comment = ""
                if isinstance(value, dict):
                    comment = value.get("comment", "")
                    value = value.get("amount")
                    if not isinstance(comment, str):
                        raise ValueError("Brought-forward loss comments must be strings")
                if not isinstance(value, str):
                    raise ValueError("Brought-forward loss amounts must be decimal strings, e.g. '123.45'")
                try:
                    amount = Decimal(value)
                except InvalidOperation as exc:
                    raise ValueError(f"Invalid brought-forward loss amount for {broker_code!r}") from exc
                losses.append(BroughtForwardCapitalLoss(account_name, tax_year, broker_code, amount, comment))
    return tuple(losses)


def load_capital_gains_template(
    owner: str,
    tax_year: TaxYearWindow,
    *,
    taxpayers_path: Path = DEFAULT_TAXPAYERS_PATH,
    losses_path: Path = DEFAULT_CAPITAL_GAINS_LOSSES_PATH,
) -> CapitalGainsReport:
    """Prepare an empty report with configured identity, assumptions and losses.

    A loss is an opening balance for the requested year; it is never copied
    automatically to another year. Missing entries mean zero opening losses.
    Configured amounts are summed once at taxpayer level without calculating
    loss utilisation or a closing carry-forward balance.
    """
    normalized_owner = owner.strip().casefold()
    taxpayers = load_capital_gains_taxpayers(taxpayers_path)
    if normalized_owner not in taxpayers:
        raise ValueError(f"No taxpayer configured for owner {owner!r}")
    losses = tuple(
        loss
        for loss in load_brought_forward_capital_losses(losses_path)
        if loss.tax_year == tax_year
        and _owner_for_account(loss.account_name, [normalized_owner]) is not None
    )
    return CapitalGainsReport(
        taxpayer=taxpayers[normalized_owner],
        tax_year=tax_year,
        brought_forward_losses=losses,
        annual_summary=CapitalGainsAnnualSummary(
            capital_losses_brought_forward=sum((loss.amount for loss in losses), Decimal("0")),
        ),
    )
