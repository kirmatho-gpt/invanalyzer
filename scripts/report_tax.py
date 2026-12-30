#!/usr/bin/env python3
from __future__ import annotations

import argparse
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path

# Add project root to sys.path so 'src' can be imported when running directly
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config.capital_gains import DEFAULT_CAPITAL_GAINS_LOSSES_PATH, DEFAULT_TAXPAYERS_PATH, parse_tax_year
from src.config import DEFAULT_ACCOUNTS_PATH
from src.reporting.tax_reporting import generate_tax_reports


def parse_allowance(value: str) -> Decimal:
    try:
        amount = Decimal(value)
        if not amount.is_finite() or amount < 0:
            raise InvalidOperation
        return amount
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("Annual exempt amount must be a finite, non-negative number") from exc


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Generate tax reports by owner for the previous UK tax year. "
            "Includes sell events with realized gains plus dividend and account interest events "
            "from trading accounts only. Also writes a separate capital gains computation PDF for each owner."
        )
    )
    parser.add_argument(
        "--transactions",
        dest="transactions_root",
        type=Path,
        required=True,
        help="Root directory containing normalized transaction CSVs.",
    )
    parser.add_argument(
        "--output",
        dest="output_root",
        type=Path,
        required=True,
        help="Directory for tax_report_<owner>.csv and capital_gains_<owner>.pdf.",
    )
    parser.add_argument(
        "--owners",
        nargs="*",
        default=["kirill", "thiago"],
        help=(
            "Owners to generate tax reports for. "
            "Only trading accounts are considered; owner is matched by suffix, e.g. 'trading_kirill'."
        ),
    )
    parser.add_argument("--tax-year", type=parse_tax_year, default=None,
                        help="Tax year such as 2025-2026; defaults to the previous UK tax year.")
    parser.add_argument("--taxpayers-config", type=Path, default=DEFAULT_TAXPAYERS_PATH)
    parser.add_argument("--accounts-config", type=Path, default=DEFAULT_ACCOUNTS_PATH,
                        help="Broker and account number settings for PDF labels.")
    parser.add_argument("--capital-losses-config", type=Path, default=DEFAULT_CAPITAL_GAINS_LOSSES_PATH)
    parser.add_argument("--annual-exempt-amount", type=parse_allowance, default=None,
                        help="Override the standard individual annual exempt amount in GBP.")
    args = parser.parse_args()

    paths = generate_tax_reports(
        transactions_root=args.transactions_root,
        output_root=args.output_root,
        owners=args.owners,
        tax_year=args.tax_year,
        taxpayers_path=args.taxpayers_config,
        losses_path=args.capital_losses_config,
        annual_exempt_amount=args.annual_exempt_amount,
        accounts_path=args.accounts_config,
    )
    for path in paths:
        print(path)


if __name__ == "__main__":
    main()
