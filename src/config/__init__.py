"""Configuration helpers for invanalyzer."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Dict


DEFAULT_ACCOUNTS_PATH = Path(__file__).with_name("accounts.json")


def load_account_brokers(config_path: Path) -> Dict[str, str]:
    """Load account-to-broker mappings from a JSON configuration file."""
    data = json.loads(config_path.read_text(encoding="utf-8"))
    accounts = data.get("accounts", {})
    default_broker = data.get("default_broker")

    if not isinstance(accounts, dict):
        raise ValueError("accounts must be a mapping of account name to broker")

    if default_broker:
        accounts.setdefault("*", default_broker)

    return accounts


def load_account_display_names(config_path: Path = DEFAULT_ACCOUNTS_PATH) -> Dict[str, str]:
    """Build document labels from broker, account type and configured number."""
    data = json.loads(config_path.read_text(encoding="utf-8"))
    numbers = data.get("account_numbers", {})
    if not isinstance(numbers, dict) or any(not isinstance(number, str) for number in numbers.values()):
        raise ValueError("account_numbers must map account names to account number strings")
    broker_names = {"ii": "Interactive Investor", "hsbc": "HSBC"}
    labels = {}
    for account, broker in load_account_brokers(config_path).items():
        if account == "*":
            continue
        kind = account.split("_", 1)[0].casefold()
        account_type = "Trading" if kind == "trading" else "ISA" if kind.startswith("isa") else kind.title()
        provider = broker_names.get(broker, broker)
        number = numbers.get(account, "").strip()
        labels[account] = f"{provider} {account_type} Account {number}".strip()
    return labels
