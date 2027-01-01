from __future__ import annotations

from datetime import date

import pytest

from ingest.adapters.orchard_adapter import (
    AdapterValidationError,
    build_exact_match_key,
    normalize_phone,
    parse_claim_record,
    parse_member_record,
)


def test_parse_member_preserves_unknown_additive_field_names_only() -> None:
    rec = parse_member_record(
        {
            "member_key": "SYN-M-1",
            "event_time": "2026-12-20T09:00:00-05:00",
            "first_name": "Maya",
            "last_name": "Rao",
            "dob": "1974-05-10",
            "phone": "+1 (555) 100-9999",
            "experimental_notes": "do-not-expose",
            "contact_prefs": {"do_not_contact": False, "new_pref": True},
        }
    )
    assert rec.phone == "5551009999"
    assert rec.match_key_exact == "rao|maya|1974-05-10"
    assert rec.unknown_fields == ("contact_prefs.new_pref", "experimental_notes")


def test_parse_member_rejects_naive_timestamp_and_non_bool_dnc() -> None:
    with pytest.raises(AdapterValidationError) as exc_info:
        parse_member_record({"member_key": "SYN-M-1", "event_time": "2026-12-20T09:00:00"})
    assert exc_info.value.failing_field == "event_time"

    with pytest.raises(AdapterValidationError) as exc_info:
        parse_member_record(
            {
                "member_key": "SYN-M-1",
                "event_time": "2026-12-20T09:00:00Z",
                "contact_prefs": {"do_not_contact": "yes"},
            }
        )
    assert exc_info.value.failing_field == "contact_prefs.do_not_contact"


def test_parse_member_ignores_out_of_scope_measure() -> None:
    rec = parse_member_record(
        {
            "member_key": "SYN-M-1",
            "event_time": "2026-12-20T09:00:00Z",
            "care_gaps": [
                {"measure": "OTHER-99", "status": "open"},
                {"measure": "COL-E", "status": "open"},
            ],
        }
    )
    assert [g.measure_code for g in rec.care_gaps] == ["COL-E"]


def test_exact_match_key_never_uses_phone_only() -> None:
    assert build_exact_match_key("", "Rao", date(1974, 5, 10)) == ""
    assert build_exact_match_key("Maya", "Rao", None) == ""
    assert normalize_phone("1-555-222-3333") == "5552223333"


def test_parse_claim_rejects_invalid_status_and_measure() -> None:
    with pytest.raises(AdapterValidationError) as exc_info:
        parse_claim_record(
            {
                "claim_id": "C1",
                "member_key": "M1",
                "measure": "BCS-E",
                "claim_status": "mystery",
                "event_time": "2026-12-20T09:00:00Z",
            }
        )
    assert exc_info.value.error_code == "invalid_enum"

    with pytest.raises(AdapterValidationError) as exc_info:
        parse_claim_record(
            {
                "claim_id": "C1",
                "member_key": "M1",
                "measure": "A1C",
                "claim_status": "paid",
                "event_time": "2026-12-20T09:00:00Z",
            }
        )
    assert exc_info.value.error_code == "unsupported_measure"


def test_missing_enrollment_status_and_qualifying_stay_conservative() -> None:
    member = parse_member_record(
        {
            "member_key": "SYN-M-2",
            "event_time": "2026-12-20T09:00:00Z",
        }
    )
    assert member.enrollment_status == ""

    claim = parse_claim_record(
        {
            "claim_id": "C2",
            "member_key": "M1",
            "measure": "BCS-E",
            "claim_status": "paid",
            "event_time": "2026-12-20T09:00:00Z",
        }
    )
    assert claim.qualifying is False


def test_real_dirty_phones_and_informational_claims_and_pending_status() -> None:
    for dirty in ("N/A", "", "(713) 555-01", "000-000-0000", "5550100"):
        assert normalize_phone(dirty) == ""
    assert normalize_phone("(713) 555-0174") == "7135550174"

    m = parse_member_record(
        {
            "member_key": "SYN-M-545864",
            "snapshot_date": "2026-12-21",
            "first_name": "Leon",
            "last_name": "Galvan",
            "sex": "F",
            "birth_year": 1978,
            "phone": "000-000-0000",
            "open_gaps": ["COL-E"],
            "last_contact_at": "2026-10-13T15:58:00-05:00",
            "last_contact_outcome": "wrong_number",
            "contact_prefs": {"phone": True, "sms": False, "do_not_contact": False},
            "enrollment_status": "pending",
        }
    )
    assert m.enrollment_status == "pending"
    assert m.phone == ""
    assert m.phone_valid is False
    assert m.birth_year == 1978
    assert m.match_key_exact == "galvan|leon|y1978"
    assert [g.measure_code for g in m.care_gaps] == ["COL-E"]

    c = parse_claim_record(
        {
            "member_key": "SYN-M-837361",
            "code": "AWV",
            "service_date": "2026-11-03",
            "received_date": "2026-12-09",
            "note": "informational",
        }
    )
    assert c.claim_status == "informational"
    assert c.qualifying is False
    assert c.measure_code == "AWV"
