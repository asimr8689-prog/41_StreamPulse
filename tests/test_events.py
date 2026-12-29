from streampulse.events import normalize_event, validate_event


def test_valid_order_created_event_passes():
    event = {
        "event_id": "e1",
        "event_type": "order_created",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "customer_id": "CUST-00001",
        "product_id": "PROD-0001",
        "order_id": "ORD-00000001",
        "quantity": 2,
        "unit_price": 10.0,
        "transaction_value": 20.0,
    }
    assert validate_event(event) == []


def test_missing_required_field_is_rejected():
    event = {
        "event_id": "e1",
        "event_type": "order_created",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "product_id": "PROD-0001",
    }
    errors = validate_event(event)
    assert any("customer_id" in e for e in errors)


def test_unknown_event_type_is_rejected():
    event = {
        "event_id": "e1",
        "event_type": "something_else",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
    }
    errors = validate_event(event)
    assert any("unknown event_type" in e for e in errors)


def test_bad_timestamp_is_rejected():
    event = {
        "event_id": "e1",
        "event_type": "order_cancelled",
        "timestamp": "not-a-date",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "order_id": "ORD-1",
    }
    errors = validate_event(event)
    assert any("timestamp" in e for e in errors)


def test_negative_quantity_is_rejected():
    event = {
        "event_id": "e1",
        "event_type": "order_created",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "order_id": "ORD-1",
        "quantity": -1,
        "unit_price": 5,
    }
    errors = validate_event(event)
    assert any("quantity" in e for e in errors)


def test_missing_order_id_for_order_created_is_rejected():
    event = {
        "event_id": "e1",
        "event_type": "order_created",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "quantity": 1,
        "unit_price": 5,
    }
    errors = validate_event(event)
    assert any("order_id" in e for e in errors)


def test_normalize_computes_missing_transaction_value():
    event = {
        "event_id": "e1",
        "event_type": "order_created",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "order_id": "ORD-1",
        "quantity": 3,
        "unit_price": 2.5,
    }
    normalized = normalize_event(event)
    assert normalized["transaction_value"] == 7.5


def test_normalize_converts_timestamp_to_utc():
    event = {
        "event_id": "e1",
        "event_type": "order_cancelled",
        "timestamp": "2026-01-01T05:00:00+05:00",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "order_id": "ORD-1",
    }
    normalized = normalize_event(event)
    assert normalized["timestamp"].startswith("2026-01-01T00:00:00")


def test_normalize_coerces_numeric_types():
    event = {
        "event_id": "e1",
        "event_type": "order_created",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "customer_id": "CUST-1",
        "product_id": "PROD-1",
        "order_id": "ORD-1",
        "quantity": "3",
        "unit_price": "2.5",
    }
    normalized = normalize_event(event)
    assert normalized["quantity"] == 3
    assert isinstance(normalized["quantity"], int)
    assert normalized["unit_price"] == 2.5
