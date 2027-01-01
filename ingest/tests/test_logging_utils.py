from __future__ import annotations

import json
import logging

from ingest.logging_utils import RedactedJSONFormatter, hash_identifier, log_safe


def test_redacted_logger_strips_phi_fields() -> None:
    records = []

    class CaptureHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(RedactedJSONFormatter().format(record))

    logger = logging.getLogger("test_phi_redaction")
    logger.setLevel(logging.INFO)
    logger.handlers = [CaptureHandler()]
    logger.propagate = False

    log_safe(
        logger,
        logging.INFO,
        "Test event",
        event="ingest_completed",
        tenant_id="cobalt-springs",
        first_name="Maya",
        phone="555-100-9999",
        dob="1974-05-10",
        raw_payload={"secret": "phi"},
        field_names=["experimental_extra_field"],
    )

    assert len(records) == 1
    parsed = json.loads(records[0])
    assert parsed["event"] == "ingest_completed"
    assert parsed["tenant_id"] == "cobalt-springs"
    assert parsed["field_names"] == ["experimental_extra_field"]
    for forbidden in ("first_name", "phone", "dob", "raw_payload", "Maya", "555-100-9999"):
        assert forbidden not in records[0]


def test_hash_identifier_is_deterministic_and_truncated() -> None:
    h1 = hash_identifier("SYN-M-000101")
    h2 = hash_identifier("SYN-M-000101")
    assert h1 == h2
    assert len(h1) == 16
    assert "SYN-M" not in h1
