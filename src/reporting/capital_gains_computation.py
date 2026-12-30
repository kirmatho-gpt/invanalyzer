"""GBP share computations: same-day, following 30 days, then Section 104.

Same-day acquisitions are reserved before any 30-day matching. Remaining buys
enter the pool, and remaining disposals draw on that pool chronologically.
Daily acquisitions/disposals are aggregated across each owner's trading
accounts; results are apportioned back to their original disposal records.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Optional, Sequence

from src.config.capital_gains import (
    DEFAULT_CAPITAL_GAINS_LOSSES_PATH,
    DEFAULT_TAXPAYERS_PATH,
    load_capital_gains_template,
)
from src.ingestion.normalized import read_normalized_transactions
from src.normalization.transactions import TransactionRecord
from src.reporting.capital_gains_report import (
    CapitalGainsAcquisition, CapitalGainsAnnualSummary, CapitalGainsAsset,
    CapitalGainsAssetComputation, CapitalGainsDisposal,
    CapitalGainsDisposalComputation, CapitalGainsReport, PoolTransactionType,
    Section104Holding, Section104PoolMovement, ShareIdentificationMatch,
    ShareIdentificationReview, ShareMatchRule,
)
from src.reporting.tax_report import TaxYearWindow, _is_trading_account, _owner_for_account, previous_uk_tax_year


ZERO = Decimal("0")
PENNY = Decimal("0.01")
# Standard individual AEA; an explicit override supports other circumstances.
ANNUAL_EXEMPT_AMOUNTS = {
    2021: Decimal("12300"), 2022: Decimal("12300"), 2023: Decimal("6000"),
    2024: Decimal("3000"), 2025: Decimal("3000"), 2026: Decimal("3000"),
}


def money(value: Decimal) -> Decimal:
    return value.quantize(PENNY)


@dataclass(frozen=True)
class _Trade:
    record: TransactionRecord
    day: date
    quantity: Decimal
    amount: Decimal


@dataclass
class _BuyDay:
    trades: list[_Trade]
    quantity: Decimal
    cost: Decimal

    def take(self, quantity: Decimal) -> Decimal:
        cost = self.cost if quantity == self.quantity else self.cost * quantity / self.quantity
        self.quantity -= quantity
        self.cost -= cost
        return cost


@dataclass
class _SellDay:
    trades: list[_Trade]
    remaining: Decimal
    matches: list[ShareIdentificationMatch] = field(default_factory=list)
    pool_quantity_before: Decimal = ZERO
    pool_cost_before: Decimal = ZERO


def _trade(record: TransactionRecord) -> _Trade:
    if record.trade_date is None:
        raise ValueError(f"Missing trade date for {record.account_name}: {record.transaction_id}")
    if record.quantity is None or not record.quantity.is_finite() or record.quantity <= ZERO:
        raise ValueError(f"Missing or invalid quantity: {record.transaction_id}")
    if record.currency and record.currency.upper() != "GBP":
        raise ValueError(f"GBP amounts required for {record.transaction_id}; got {record.currency}")
    if record.description == "buy" and record.debit is not None:
        amount = record.debit  # Includes acquisition tax and broker fees.
    elif record.price is not None:
        amount = record.price * record.quantity
    elif record.description == "sell" and record.credit is not None:
        amount = record.credit
    else:
        amount = ZERO if record.description == "buy" else None
    if amount is None or not amount.is_finite() or amount < ZERO:
        raise ValueError(f"Missing or invalid transaction amount: {record.transaction_id}")
    return _Trade(record, record.trade_date, record.quantity, amount)


def _holding(day: date, quantity: Decimal, cost: Decimal) -> Section104Holding:
    return Section104Holding(day, quantity, cost, cost / quantity if quantity else ZERO)


def _summary(disposals: Sequence[CapitalGainsDisposalComputation]) -> CapitalGainsAnnualSummary:
    return CapitalGainsAnnualSummary(
        number_of_disposals=len(disposals),
        total_gross_disposal_proceeds=sum((item.disposal.gross_proceeds for item in disposals), ZERO),
        total_allocated_acquisition_costs=sum((item.allocated_acquisition_cost for item in disposals), ZERO),
        total_incidental_disposal_costs=sum((item.disposal.fees for item in disposals), ZERO),
        total_allowable_expenditure=sum((item.total_allowable_expenditure for item in disposals), ZERO),
        capital_gains_before_losses=sum((max(item.gain_or_loss, ZERO) for item in disposals), ZERO),
        total_allowable_capital_losses=sum((-min(item.gain_or_loss, ZERO) for item in disposals), ZERO),
    )


def _compute_asset(code: str, trades: list[_Trade], tax_year: TaxYearWindow) -> CapitalGainsAssetComputation:
    buys_by_day: dict[date, list[_Trade]] = defaultdict(list)
    sells_by_day: dict[date, list[_Trade]] = defaultdict(list)
    for trade in trades:
        (buys_by_day if trade.record.description == "buy" else sells_by_day)[trade.day].append(trade)
    buys = {
        day: _BuyDay(rows, sum((r.quantity for r in rows), ZERO), sum((r.amount for r in rows), ZERO))
        for day, rows in buys_by_day.items()
    }
    sells = {day: _SellDay(rows, sum((r.quantity for r in rows), ZERO)) for day, rows in sells_by_day.items()}

    def match(sale: _SellDay, acquisition_day: date, rule: ShareMatchRule) -> None:
        buy = buys[acquisition_day]
        quantity = min(sale.remaining, buy.quantity)
        if quantity:
            cost = buy.take(quantity)
            sale.remaining -= quantity
            sale.matches.append(ShareIdentificationMatch(
                rule, quantity, cost, acquisition_day,
                tuple(row.record.transaction_id for row in buy.trades),
            ))

    for day in sorted(sells):
        if day in buys:
            match(sells[day], day, ShareMatchRule.SAME_DAY)
    for day, sale in sorted(sells.items()):
        for buy_day in sorted(buys):
            if day < buy_day <= day + timedelta(days=30) and sale.remaining:
                match(sale, buy_day, ShareMatchRule.FOLLOWING_30_DAYS)

    pool_quantity = pool_cost = ZERO
    opening_quantity = opening_cost = ZERO
    movements: list[Section104PoolMovement] = []
    for day in sorted(set(buys) | set(sells)):
        if day > tax_year.end_date:
            break
        in_year = tax_year.contains(day)
        if day in buys:
            buy = buys[day]
            pool_quantity += buy.quantity
            pool_cost += buy.cost
            if in_year:
                movements.append(Section104PoolMovement(
                    day, PoolTransactionType.BUY, buy.quantity, buy.cost, pool_quantity, pool_cost,
                    notes="Only shares not identified with a disposal enter the pool.",
                ))
        if day in sells:
            sale = sells[day]
            sale.pool_quantity_before, sale.pool_cost_before = pool_quantity, pool_cost
            if sale.remaining > pool_quantity:
                raise ValueError(
                    f"Insufficient Section 104 holding for {code} on {day}: "
                    f"need {sale.remaining}, have {pool_quantity}. Check complete acquisition history."
                )
            pool_disposal_quantity = sale.remaining
            pool_disposal_cost = ZERO
            if sale.remaining:
                pool_disposal_cost = (
                    pool_cost if sale.remaining == pool_quantity else pool_cost * sale.remaining / pool_quantity
                )
                sale.matches.append(ShareIdentificationMatch(
                    ShareMatchRule.SECTION_104, sale.remaining, pool_disposal_cost,
                ))
                pool_quantity -= sale.remaining
                pool_cost -= pool_disposal_cost
                sale.remaining = ZERO
            if in_year:
                movements.append(Section104PoolMovement(
                    day, PoolTransactionType.SELL, -pool_disposal_quantity, -pool_disposal_cost,
                    pool_quantity, pool_cost,
                    notes="Same-day and 30-day matches do not reduce the Section 104 pool.",
                ))
        if day < tax_year.start_date:
            opening_quantity, opening_cost = pool_quantity, pool_cost

    computations: list[CapitalGainsDisposalComputation] = []
    for day, sale in sorted(sells.items()):
        if not tax_year.contains(day):
            continue
        total_quantity = sum((row.quantity for row in sale.trades), ZERO)
        allocated_quantities = [ZERO for _ in sale.matches]
        allocated_costs = [ZERO for _ in sale.matches]
        for index, trade in enumerate(sale.trades):
            parts = []
            for i, part in enumerate(sale.matches):
                last = index == len(sale.trades) - 1
                quantity = part.quantity - allocated_quantities[i] if last else part.quantity * trade.quantity / total_quantity
                cost = part.allocated_acquisition_cost - allocated_costs[i] if last else part.allocated_acquisition_cost * trade.quantity / total_quantity
                allocated_quantities[i] += quantity
                allocated_costs[i] += cost
                parts.append(replace(part, quantity=quantity, allocated_acquisition_cost=cost))
            cost = money(sum((part.allocated_acquisition_cost for part in parts), ZERO))
            # Match rows must sum to the displayed disposal cost. Put any penny
            # rounding residual on the largest match, keeping the pool exact.
            rounded_parts = [replace(part, allocated_acquisition_cost=money(part.allocated_acquisition_cost)) for part in parts]
            rounding_difference = cost - sum((part.allocated_acquisition_cost for part in rounded_parts), ZERO)
            if rounding_difference:
                largest = max(range(len(parts)), key=lambda i: parts[i].allocated_acquisition_cost)
                rounded_parts[largest] = replace(
                    rounded_parts[largest],
                    allocated_acquisition_cost=rounded_parts[largest].allocated_acquisition_cost + rounding_difference,
                )
            proceeds = money(trade.amount)
            pool_shares = sum((part.quantity for part in parts if part.rule == ShareMatchRule.SECTION_104), ZERO)
            computations.append(CapitalGainsDisposalComputation(
                disposal=CapitalGainsDisposal(
                    day, trade.record.account_name, trade.quantity, proceeds,
                    fees=ZERO, net_proceeds=proceeds,
                    transaction_id=trade.record.transaction_id, source_file=trade.record.source_file,
                ),
                shares_held_before_disposal=sale.pool_quantity_before,
                section104_pool_cost_before_disposal=sale.pool_cost_before,
                holding_proportion=pool_shares / sale.pool_quantity_before if sale.pool_quantity_before else None,
                allocated_acquisition_cost=cost, total_allowable_expenditure=cost,
                gain_or_loss=proceeds - cost, matches=tuple(rounded_parts),
            ))

    matching_dates = {
        part.acquisition_date for item in computations for part in item.matches
        if part.acquisition_date is not None
    }
    all_acquisitions = tuple(
        CapitalGainsAcquisition(
            trade.day, trade.record.account_name, trade.quantity, trade.amount,
            total_cost=trade.amount, transaction_id=trade.record.transaction_id,
            source_file=trade.record.source_file,
        )
        for trade in sorted(trades, key=lambda row: (row.day, row.record.account_name, row.record.transaction_id))
        if trade.record.description == "buy"
    )
    acquisitions = tuple(row for row in all_acquisitions if tax_year.contains(row.acquisition_date) or row.acquisition_date in matching_dates)
    current_acquisitions = [row for row in acquisitions if tax_year.contains(row.acquisition_date)]
    same_day = any(day in buys for day in sells if tax_year.contains(day))
    following = any(
        day < buy_day <= day + timedelta(days=30)
        for day in sells if tax_year.contains(day) for buy_day in buys
    )
    return CapitalGainsAssetComputation(
        asset=CapitalGainsAsset(
            broker_code=code,
            broker_codes=tuple(sorted({value.strip().upper() for trade in trades for value in (trade.record.symbol, trade.record.sedol) if value and value.strip()})),
        ),
        opening_holding=_holding(tax_year.start_date, opening_quantity, opening_cost),
        acquisitions=acquisitions, disposals=tuple(computations),
        pool_movements=(
            Section104PoolMovement(tax_year.start_date, PoolTransactionType.OPENING, ZERO, ZERO, opening_quantity, opening_cost),
            *movements,
            Section104PoolMovement(tax_year.end_date, PoolTransactionType.CLOSING, ZERO, ZERO, pool_quantity, pool_cost),
        ),
        share_identification=ShareIdentificationReview(
            same_day, following,
            max(sells[day].trades[0].day for day in sells if tax_year.contains(day)) + timedelta(days=30),
            "Matching uses the supplied transaction history, assumed complete, including the 30-day look-ahead.",
        ),
        annual_summary=_summary(computations),
        closing_holding=_holding(tax_year.end_date, pool_quantity, pool_cost),
        acquisition_quantity_total=sum((row.quantity for row in current_acquisitions), ZERO),
        acquisition_purchase_value_total=sum((row.purchase_value for row in current_acquisitions), ZERO),
        acquisition_fees_and_taxes_total=ZERO,
        acquisition_total_cost=sum((row.total_cost for row in current_acquisitions), ZERO),
        disposal_quantity_total=sum((item.disposal.quantity for item in computations), ZERO),
        disposal_net_proceeds_total=sum((item.disposal.net_proceeds for item in computations), ZERO),
        account_names=tuple(sorted({trade.record.account_name for trade in trades})),
        opening_acquisitions=tuple(row for row in all_acquisitions if row.acquisition_date < tax_year.start_date),
    )


def summarize_capital_gains_reports(
    transactions_root: Path,
    *,
    owners: Optional[Sequence[str]] = None,
    today: Optional[date] = None,
    tax_year: Optional[TaxYearWindow] = None,
    taxpayers_path: Path = DEFAULT_TAXPAYERS_PATH,
    losses_path: Path = DEFAULT_CAPITAL_GAINS_LOSSES_PATH,
    annual_exempt_amount: Optional[Decimal] = None,
) -> dict[str, CapitalGainsReport]:
    if not transactions_root.is_dir():
        raise ValueError(f"Transaction root does not exist: {transactions_root}")
    year = tax_year or previous_uk_tax_year(today)
    if year.start_date != date(year.start_date.year, 4, 6) or year.end_date != date(year.start_date.year + 1, 4, 5):
        raise ValueError("A tax year must run from 6 April through the following 5 April")
    allowance = annual_exempt_amount
    if allowance is None:
        allowance = ANNUAL_EXEMPT_AMOUNTS.get(year.start_date.year)
    if allowance is None or not allowance.is_finite() or allowance < ZERO:
        raise ValueError("Supply a finite, non-negative annual exempt amount for this tax year")
    owner_names = list(dict.fromkeys(name.strip().casefold() for name in (owners or ["kirill", "thiago"]) if name.strip()))
    templates = {
        owner: load_capital_gains_template(owner, year, taxpayers_path=taxpayers_path, losses_path=losses_path)
        for owner in owner_names
    }
    grouped: dict[tuple[str, str], list[_Trade]] = defaultdict(list)
    candidates: list[tuple[str, _Trade]] = []
    matching_accounts: dict[str, set[str]] = defaultdict(set)
    seen: dict[tuple[str, str], TransactionRecord] = {}
    cutoff = year.end_date + timedelta(days=30)
    for path in sorted(transactions_root.rglob("transactions_normalized.csv")):
        account = path.parent.name
        if not _is_trading_account(account):
            continue
        owner = _owner_for_account(account, owner_names)
        if owner is None:
            continue
        matching_accounts[owner].add(account)
        for record in read_normalized_transactions(path):
            if record.description not in {"buy", "sell"}:
                continue
            if record.trade_date is not None and record.trade_date > cutoff:
                continue
            if record.account_name.strip().casefold() != account.strip().casefold():
                raise ValueError(f"Transaction account does not match directory: {path}")
            code = (record.symbol or record.sedol or "").strip()
            if not code:
                raise ValueError(f"Missing broker asset code: {record.transaction_id}")
            if record.transaction_id:
                key = (account, record.transaction_id)
                if key in seen:
                    if seen[key] != record:
                        raise ValueError(f"Conflicting duplicate transaction: {record.transaction_id}")
                    continue
                seen[key] = record
            candidates.append((owner, _trade(record)))

    # Reuse broker-supplied SEDOLs to join the same security even when different
    # accounts use a ticker in one export and an asset code in another. Never
    # merge different taxpayers, or guess between ambiguous identifiers.
    symbol_sedols: dict[tuple[str, str], set[str]] = defaultdict(set)
    known_sedols: dict[str, set[str]] = defaultdict(set)
    for owner, trade in candidates:
        symbol = (trade.record.symbol or "").strip().upper()
        sedol = (trade.record.sedol or "").strip().upper()
        if sedol:
            known_sedols[owner].add(sedol)
            if symbol:
                symbol_sedols[(owner, symbol)].add(sedol)
    for owner, trade in candidates:
        symbol = (trade.record.symbol or "").strip().upper()
        sedol = (trade.record.sedol or "").strip().upper()
        alternatives = symbol_sedols.get((owner, symbol), set())
        if not sedol and len(alternatives) > 1:
            raise ValueError(f"Ambiguous broker code {symbol!r}; supply a SEDOL to identify the security")
        if not sedol:
            sedol = next(iter(alternatives)) if alternatives else symbol if symbol in known_sedols[owner] else ""
        identity = f"SEDOL:{sedol}" if sedol else f"CODE:{symbol}"
        grouped[(owner, identity)].append(trade)

    def display_code(rows):
        sedols = {(row.record.sedol or "").strip().upper() for row in rows} - {""}
        symbols = {(row.record.symbol or "").strip().upper() for row in rows} - {""}
        preferred = symbols - sedols
        return sorted(preferred or symbols or sedols)[0]

    reports = {}
    for owner, template in templates.items():
        assets = tuple(
            _compute_asset(display_code(rows), rows, year)
            for (asset_owner, identity), rows in sorted(grouped.items())
            if asset_owner == owner and any(row.record.description == "sell" and year.contains(row.day) for row in rows)
        )
        summary = _summary([item for asset in assets for item in asset.disposals])
        brought = template.annual_summary.capital_losses_brought_forward
        current_used = min(summary.capital_gains_before_losses, summary.total_allowable_capital_losses)
        remaining_gains = summary.capital_gains_before_losses - current_used
        brought_used = min(brought, max(remaining_gains - allowance, ZERO))
        reports[owner] = replace(
            template, assets=tuple(sorted(assets, key=lambda asset: asset.asset.broker_code)),
            matching_accounts=tuple(sorted(matching_accounts[owner])),
            annual_summary=replace(
                summary, capital_losses_brought_forward=brought,
                losses_utilised=current_used + brought_used,
                current_year_losses_utilised=current_used,
                brought_forward_losses_utilised=brought_used,
                capital_losses_carried_forward=brought - brought_used + summary.total_allowable_capital_losses - current_used,
                annual_exempt_amount=allowance,
                taxable_gains_after_losses_and_allowance=max(remaining_gains - brought_used - allowance, ZERO),
            ),
        )
    return reports
