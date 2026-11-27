
from datetime import datetime
from decimal import Decimal

from src.schemas.events import RetailEvent, EventType


def test_valid_retail_event():
    event = RetailEvent(
        event_id="retail-000001",
        invoice_no="536365",
        stock_code="85123A",
        description="WHITE HANGING HEART T-LIGHT HOLDER",
        quantity=6,
        unit_price=Decimal("2.55"),
        customer_id=17850,
        country="United Kingdom",
        event_time=datetime(2010, 12, 1, 8, 26),
        event_type=EventType.SALE,
    )

    assert event.total_amount == Decimal("15.30")
    assert event.event_type == EventType.SALE


def test_missing_customer_is_allowed():
    event = RetailEvent(
        event_id="retail-000002",
        invoice_no="536366",
        stock_code="22633",
        description=None,
        quantity=8,
        unit_price=Decimal("1.85"),
        customer_id=None,
        country="United Kingdom",
        event_time=datetime(2010, 12, 1, 8, 28),
        event_type=EventType.SALE,
    )

    assert event.customer_id is None
    assert event.description is None
