from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Literal

EventType = Literal["deposit", "withdraw", "transfer"]


@dataclass
class BankEvent:
    event_id: str
    account_id: str
    type: EventType
    amount: float
    currency: str
    timestamp: str

    @staticmethod
    def create(
        account_id: str,
        type: EventType,
        amount: float,
        currency: str = "IRR",
    ) -> "BankEvent":
        return BankEvent(
            event_id=str(uuid.uuid4()),
            account_id=account_id,
            type=type,
            amount=amount,
            currency=currency,
            timestamp=datetime.now(timezone.utc).isoformat(),
        )

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False)

    @staticmethod
    def from_json(raw: str) -> "BankEvent":
        data = json.loads(raw)
        return BankEvent(**data)

    def validate(self) -> None:
        if not self.event_id or not self.account_id:
            raise ValueError("missing event_id or account_id")
        if self.amount <= 0:
            raise ValueError("amount must be > 0")
        if self.type not in ("deposit", "withdraw", "transfer"):
            raise ValueError(f"bad type: {self.type}")    