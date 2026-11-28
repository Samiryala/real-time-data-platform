
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

from src.schemas.events import EventType, RetailEvent


CENT = Decimal("0.01")


def transform_event(event: RetailEvent) -> dict:
    """
    Apply business rules and enrich one validated retail event.

    Returns:
        A dictionary containing either:
        - status='valid' and the transformed event
        - status='quarantine' and the original event with a reason
    """

    data = event.model_dump(mode="json")

    # 1. Required business-field validation.
    required_fields = (
        "invoice_no",
        "stock_code",
        "country",
    )

    for field in required_fields:
        if not data.get(field) or not str(data[field]).strip():
            return {
                "status": "quarantine",
                "data": data,
                "reason": f"missing_required_field:{field}",
            }

    # 2. Quantity validation.
    if event.quantity == 0:
        return {
            "status": "quarantine",
            "data": data,
            "reason": "zero_quantity",
        }

    # 3. Unit-price validation.
    if event.unit_price < 0:
        return {
            "status": "quarantine",
            "data": data,
            "reason": "negative_unit_price",
        }

    # 4. Validate event classification.
    invoice_is_cancellation = event.invoice_no.startswith("C")

    if invoice_is_cancellation:
        expected_type = EventType.CANCELLATION
    elif event.quantity < 0:
        expected_type = EventType.RETURN
    else:
        expected_type = EventType.SALE

    if event.event_type != expected_type:
        return {
            "status": "quarantine",
            "data": data,
            "reason": "event_type_mismatch",
        }

    # 5. Calculate financial values using explicit rounding.
    total_amount = (
        event.unit_price * abs(event.quantity)
    ).quantize(CENT, rounding=ROUND_HALF_UP)

    # 6. Enrich the event.
    data.update({
        "total_amount": str(total_amount),
        "event_date": event.event_time.date().isoformat(),
        "is_zero_price": event.unit_price == 0,
        "is_return": event.event_type == EventType.RETURN,
        "is_cancellation": event.event_type == EventType.CANCELLATION,
        "is_sale": event.event_type == EventType.SALE,
        "has_customer_id": event.customer_id is not None,
        "has_description": bool(event.description),
    })

    return {
        "status": "valid",
        "data": data,
        "reason": None,
    }
