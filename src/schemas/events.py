
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field, ConfigDict, field_validator


class EventType(str, Enum):
    SALE = "SALE"
    CANCELLATION = "CANCELLATION"
    RETURN = "RETURN"


class RetailEvent(BaseModel):
    """
    Represents one retail transaction line from the
    UK Online Retail dataset.
    """

    model_config = ConfigDict(
        str_strip_whitespace=True,
        extra="forbid"
    )

    # Unique identifier for this source row
    event_id: str = Field(min_length=1)

    # Original dataset fields
    invoice_no: str = Field(min_length=1)
    stock_code: str = Field(min_length=1)
    description: Optional[str] = None

    quantity: int
    unit_price: Decimal = Field(decimal_places=2)

    customer_id: Optional[int] = None
    country: str = Field(min_length=1)

    # Original transaction timestamp
    event_time: datetime

    # Business classification
    event_type: EventType

    @field_validator("event_time")
    @classmethod
    def validate_event_time(cls, value: datetime) -> datetime:
        if value.tzinfo is not None:
            raise ValueError("event_time must be timezone-naive")
        return value

    @property
    def total_amount(self) -> Decimal:
        return self.unit_price * self.quantity
