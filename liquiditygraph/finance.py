"""Version 1 synthetic financial contracts and closed-system settlement."""

from dataclasses import dataclass, replace
from datetime import datetime


@dataclass(frozen=True)
class Institution:
    institution_id: str
    category: str
    initial_liquidity: int
    currency: str

    def __post_init__(self):
        if (
            not self.institution_id
            or not self.category
            or self.initial_liquidity < 0
            or self.currency != "USD"
        ):
            raise ValueError("invalid institution")


@dataclass(frozen=True)
class Transaction:
    event_id: str
    schema_version: int
    timestamp: datetime
    sender: str
    receiver: str
    amount: int
    currency: str
    category: str
    outcome: str
    scenario: str

    def __post_init__(self):
        if (
            not self.event_id
            or self.schema_version != 1
            or self.timestamp.tzinfo is None
            or self.timestamp.utcoffset() is None
            or not self.sender
            or not self.receiver
            or self.sender == self.receiver
            or self.amount <= 0
            or isinstance(self.amount, bool)
            or self.currency != "USD"
            or not self.category
            or not self.scenario
            or self.outcome
            not in {"pending", "settled", "rejected_insufficient_liquidity"}
        ):
            raise ValueError("invalid transaction")


def settle(
    event: Transaction, institutions: dict[str, Institution], balances: dict[str, int]
) -> Transaction:
    """Settle once against a balance snapshot; caller supplies unique pending events."""
    if (
        event.outcome != "pending"
        or event.sender not in institutions
        or event.receiver not in institutions
    ):
        raise ValueError("invalid settlement institutions or outcome")
    if (
        event.sender not in balances
        or event.receiver not in balances
        or min(balances.values()) < 0
    ):
        raise ValueError("invalid balances")
    if balances[event.sender] < event.amount:
        return replace(event, outcome="rejected_insufficient_liquidity")
    balances[event.sender] -= event.amount
    balances[event.receiver] += event.amount
    return replace(event, outcome="settled")
