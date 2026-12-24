"""Validation rules shared by the Order Loader, the Sales Aggregator and the Replay tool."""
import json

from shopstream.config import ZONES

EVENT_TYPES = {
    "ORDER_CREATED", 
    "ORDER_PAID",
    "ORDER_SHIPPED",
    "ORDER_DELIVERED",
    "ORDER_CANCELLED"
}

def validate(raw_bytes):
    if raw_bytes is None:
        return None, "empty message"

    try:
        event = json.loads(raw_bytes)
    except (ValueError, UnicodeDecodeError):
        return None, "not valid JSON"

    if not isinstance(event, dict):
        return None, "not a JSON Object"

    for field in ("event_id", "event_type", "order_id", "zone"):
        if not event.get(field):
            return None, f"missing {field}"

    if event["event_type"] not in EVENT_TYPES:
        return None, f"unknown event_type: {event['event_type']}"

    if event["zone"] not in ZONES:
        return None, f"unknown zone: {event['zone']}"

    if event["event_type"] == "ORDER_CREATED":
        if not event.get("customer_id"):
            return None, "missing customer_id"
        amount = event.get("amount")
        if isinstance(amount, bool) or not isinstance(amount, (int, float)):
            return None, f"amount is not a number: {amount!r}"
        if amount <= 0:
            return None, f"amount must be greater than 0: {amount}"

    return event, None
