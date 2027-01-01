"""Single boundary mapping Orchard JSON payloads to canonical internal models.

Supports the real attached Cobalt Springs exports:
- members_page_1..5.json (snapshot_date, birth_year, sex, care_manager, risk_level,
  open_gaps, last_contact_at, last_contact_outcome, contact_prefs.{phone,sms,do_not_contact},
  enrollment_status: active|pending|deceased)
- recent_claims.json (member_key, code, service_date, received_date, note="informational")
- Plus event-level delta payloads with explicit `event_time`, `dob`, `care_gaps`, and `claim_status`.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from ingest.time_utils import TimestampParseError, parse_to_utc

ALLOWED_MEASURES = frozenset({"BCS-E", "COL-E"})
ALLOWED_ENROLLMENT_STATUSES = frozenset({"active", "inactive", "pending", "deceased"})
ALLOWED_CLAIM_STATUSES = frozenset(
    {"paid", "denied", "reversed", "voided", "pending", "informational"}
)
ALLOWED_OUTCOMES = frozenset({"reached", "voicemail", "no_answer", "wrong_number", "declined"})

KNOWN_MEMBER_KEYS = frozenset(
    {
        "member_key",
        "source",
        "event_time",
        "snapshot_date",
        "first_name",
        "last_name",
        "sex",
        "birth_year",
        "dob",
        "phone",
        "email",
        "address",
        "preferred_language",
        "care_manager",
        "risk_level",
        "last_contact_at",
        "last_contact_outcome",
        "enrollment_status",
        "contact_prefs",
        "care_gaps",
        "open_gaps",
    }
)
KNOWN_ADDRESS_KEYS = frozenset({"line1", "city", "state", "postal_code"})
KNOWN_CONTACT_PREFS_KEYS = frozenset({"phone", "sms", "do_not_contact"})
KNOWN_CARE_GAP_KEYS = frozenset({"measure", "status", "event_time"})

KNOWN_CLAIM_KEYS = frozenset(
    {
        "claim_id",
        "member_key",
        "source",
        "measure",
        "code",
        "claim_status",
        "qualifying",
        "service_date",
        "received_date",
        "note",
        "event_time",
    }
)


class AdapterValidationError(ValueError):
    """Raised when a record violates the required source schema (routed to DLQ)."""

    def __init__(self, error_code: str, failing_field: str, detail: str) -> None:
        super().__init__(detail)
        self.error_code = error_code
        self.failing_field = failing_field
        self.detail = detail


@dataclass(frozen=True)
class CanonicalGapSignal:
    measure_code: str
    status: str  # open | closed
    event_time_utc: datetime


@dataclass(frozen=True)
class CanonicalMemberRecord:
    source: str
    member_key: str
    event_time_utc: datetime
    payload_hash: str
    first_name: str
    last_name: str
    sex: str
    birth_year: Optional[int]
    dob: Optional[date]
    phone: str
    phone_valid: bool
    email: str
    address_line1: str
    city: str
    state: str
    postal_code: str
    preferred_language: str
    care_manager: str
    risk_level: str
    last_contact_at_utc: Optional[datetime]
    last_contact_outcome: str
    pref_phone: bool
    pref_sms: bool
    enrollment_status: str
    do_not_contact: bool
    care_gaps: Tuple[CanonicalGapSignal, ...]
    match_key_exact: str
    unknown_fields: Tuple[str, ...] = field(default_factory=tuple)
    raw_payload: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CanonicalClaimRecord:
    source: str
    claim_id: str
    member_key: str
    measure_code: str
    claim_status: str  # paid | denied | reversed | voided | pending | informational
    qualifying: bool
    service_date: Optional[date]
    event_time_utc: datetime
    payload_hash: str
    unknown_fields: Tuple[str, ...] = field(default_factory=tuple)
    raw_payload: Dict[str, Any] = field(default_factory=dict)


def compute_payload_hash(payload: Dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def summarize_payload_shape(payload: Any) -> Dict[str, str]:
    """Return field names mapped to JSON type names only (never raw PHI values)."""
    if not isinstance(payload, dict):
        return {"_root": type(payload).__name__}
    return {str(k): type(v).__name__ for k, v in payload.items()}


def normalize_name(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = re.sub(r"[^a-z0-9 ]+", " ", value.strip().lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def normalize_phone(value: Any) -> str:
    """Return 10-digit normalized phone string, or '' for missing/invalid/dummy values."""
    if not isinstance(value, str):
        return ""
    raw = value.strip().lower()
    if not raw or raw in ("n/a", "na", "none", "null", "unknown"):
        return ""
    digits = re.sub(r"\D+", "", raw)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10 or len(set(digits)) == 1:
        return ""
    return digits


def normalize_postal(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    digits = re.sub(r"\D+", "", value)
    return digits[:5] if len(digits) >= 5 else digits


def build_exact_match_key(
    first_name: str,
    last_name: str,
    dob: Optional[date],
    birth_year: Optional[int] = None,
) -> str:
    """
    Conservative deterministic cross-source key: requires normalized first name,
    last name, AND full DOB (or birth_year when full DOB is absent in export).
    Never matches on phone or address alone so household members are never falsely merged.
    """
    fn = normalize_name(first_name)
    ln = normalize_name(last_name)
    if not fn or not ln:
        return ""
    if dob is not None:
        return f"{ln}|{fn}|{dob.isoformat()}"
    if birth_year is not None:
        return f"{ln}|{fn}|y{birth_year}"
    return ""


def _parse_iso_date(value: Any, field_name: str) -> Optional[date]:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise AdapterValidationError("invalid_type", field_name, f"{field_name} must be a date string.")
    try:
        return date.fromisoformat(value.strip())
    except ValueError as exc:
        raise AdapterValidationError(
            "invalid_date", field_name, f"{field_name} must be YYYY-MM-DD."
        ) from exc


def _require_non_empty_str(payload: Dict[str, Any], field_name: str) -> str:
    val = payload.get(field_name)
    if not isinstance(val, str) or not val.strip():
        raise AdapterValidationError(
            "missing_required_field", field_name, f"{field_name} is required and must be non-empty."
        )
    return val.strip()


def _parse_timestamp_field(payload: Dict[str, Any], field_name: str) -> datetime:
    raw = payload.get(field_name)
    if raw is None:
        raise AdapterValidationError(
            "missing_required_field", field_name, f"{field_name} is required."
        )
    try:
        return parse_to_utc(raw)
    except TimestampParseError as exc:
        raise AdapterValidationError("invalid_timestamp", field_name, str(exc)) from exc


def parse_member_record(payload: Any, default_source: str = "orchard") -> CanonicalMemberRecord:
    if not isinstance(payload, dict):
        raise AdapterValidationError("invalid_type", "_root", "Member record must be a JSON object.")

    unknown: List[str] = sorted(str(k) for k in payload.keys() if k not in KNOWN_MEMBER_KEYS)

    member_key = _require_non_empty_str(payload, "member_key")
    source_raw = payload.get("source")
    source = source_raw.strip() if isinstance(source_raw, str) and source_raw.strip() else default_source

    if payload.get("event_time") is not None:
        event_time_utc = _parse_timestamp_field(payload, "event_time")
    elif payload.get("snapshot_date"):
        snap_date = _parse_iso_date(payload.get("snapshot_date"), "snapshot_date")
        assert snap_date is not None
        event_time_utc = datetime(snap_date.year, snap_date.month, snap_date.day, tzinfo=timezone.utc)
    else:
        raise AdapterValidationError(
            "missing_required_field", "event_time", "event_time or snapshot_date is required."
        )

    first_name = str(payload.get("first_name") or "").strip()
    last_name = str(payload.get("last_name") or "").strip()
    sex = str(payload.get("sex") or "").strip().upper()
    dob = _parse_iso_date(payload.get("dob"), "dob")

    birth_year_raw = payload.get("birth_year")
    if birth_year_raw is None or birth_year_raw == "":
        birth_year: Optional[int] = dob.year if dob else None
    elif isinstance(birth_year_raw, int) and not isinstance(birth_year_raw, bool):
        birth_year = birth_year_raw
    else:
        raise AdapterValidationError("invalid_type", "birth_year", "birth_year must be an integer.")

    phone_raw = payload.get("phone")
    phone = normalize_phone(phone_raw)
    phone_valid = bool(phone)
    email = str(payload.get("email") or "").strip().lower()
    preferred_language = str(payload.get("preferred_language") or "en").strip().lower() or "en"
    care_manager = str(payload.get("care_manager") or "").strip()
    risk_level = str(payload.get("risk_level") or "").strip()

    last_contact_at_raw = payload.get("last_contact_at")
    last_contact_at_utc = (
        _parse_timestamp_field(payload, "last_contact_at")
        if last_contact_at_raw is not None and last_contact_at_raw != ""
        else None
    )
    last_contact_outcome = str(payload.get("last_contact_outcome") or "").strip().lower()

    address = payload.get("address") or {}
    if not isinstance(address, dict):
        raise AdapterValidationError("invalid_type", "address", "address must be an object.")
    for key in sorted(address.keys()):
        if key not in KNOWN_ADDRESS_KEYS:
            unknown.append(f"address.{key}")

    address_line1 = str(address.get("line1") or "").strip()
    city = str(address.get("city") or "").strip()
    state = str(address.get("state") or "").strip().upper()
    postal_code = normalize_postal(address.get("postal_code"))

    enrollment_status_raw = payload.get("enrollment_status")
    if enrollment_status_raw is None or (
        isinstance(enrollment_status_raw, str) and not enrollment_status_raw.strip()
    ):
        enrollment_status = ""
    else:
        if not isinstance(enrollment_status_raw, str):
            raise AdapterValidationError(
                "invalid_type", "enrollment_status", "enrollment_status must be a string."
            )
        enrollment_status = enrollment_status_raw.strip().lower()
        if enrollment_status not in ALLOWED_ENROLLMENT_STATUSES:
            raise AdapterValidationError(
                "invalid_enum", "enrollment_status", "Unsupported enrollment_status."
            )

    contact_prefs = payload.get("contact_prefs")
    pref_phone = True
    pref_sms = False
    if contact_prefs is None:
        do_not_contact = False
    else:
        if not isinstance(contact_prefs, dict):
            raise AdapterValidationError(
                "invalid_type", "contact_prefs", "contact_prefs must be an object."
            )
        for key in sorted(contact_prefs.keys()):
            if key not in KNOWN_CONTACT_PREFS_KEYS:
                unknown.append(f"contact_prefs.{key}")
        dnc_raw = contact_prefs.get("do_not_contact", False)
        if not isinstance(dnc_raw, bool):
            raise AdapterValidationError(
                "invalid_type",
                "contact_prefs.do_not_contact",
                "contact_prefs.do_not_contact must be a boolean.",
            )
        do_not_contact = dnc_raw

        pref_phone_raw = contact_prefs.get("phone", True)
        if not isinstance(pref_phone_raw, bool):
            raise AdapterValidationError(
                "invalid_type", "contact_prefs.phone", "contact_prefs.phone must be a boolean."
            )
        pref_phone = pref_phone_raw

        pref_sms_raw = contact_prefs.get("sms", False)
        if not isinstance(pref_sms_raw, bool):
            raise AdapterValidationError(
                "invalid_type", "contact_prefs.sms", "contact_prefs.sms must be a boolean."
            )
        pref_sms = pref_sms_raw

    # Support both real Orchard `open_gaps: ["COL-E", "BCS-E"]` and delta `care_gaps: [{...}]`.
    parsed_gaps: List[CanonicalGapSignal] = []
    open_gaps_raw = payload.get("open_gaps")
    if open_gaps_raw is not None:
        if not isinstance(open_gaps_raw, list):
            raise AdapterValidationError("invalid_type", "open_gaps", "open_gaps must be a list.")
        for item in open_gaps_raw:
            if not isinstance(item, str):
                raise AdapterValidationError("invalid_type", "open_gaps", "open_gaps entries must be strings.")
            measure_code = item.strip().upper()
            if measure_code in ALLOWED_MEASURES:
                parsed_gaps.append(
                    CanonicalGapSignal(
                        measure_code=measure_code,
                        status="open",
                        event_time_utc=event_time_utc,
                    )
                )

    gaps_raw = payload.get("care_gaps", [])
    if not isinstance(gaps_raw, list):
        raise AdapterValidationError("invalid_type", "care_gaps", "care_gaps must be a list.")
    for idx, item in enumerate(gaps_raw):
        if not isinstance(item, dict):
            raise AdapterValidationError(
                "invalid_type", f"care_gaps[{idx}]", "Each care gap entry must be an object."
            )
        for key in sorted(item.keys()):
            if key not in KNOWN_CARE_GAP_KEYS:
                unknown.append(f"care_gaps.{key}")
        measure = item.get("measure")
        if not isinstance(measure, str) or measure.strip().upper() not in ALLOWED_MEASURES:
            continue
        measure_code = measure.strip().upper()
        gap_status_raw = item.get("status", "open")
        if not isinstance(gap_status_raw, str) or gap_status_raw.strip().lower() not in ("open", "closed"):
            raise AdapterValidationError(
                "invalid_enum", "care_gaps.status", "care_gaps.status must be 'open' or 'closed'."
            )
        gap_time = (
            _parse_timestamp_field(item, "event_time")
            if item.get("event_time") is not None
            else event_time_utc
        )
        parsed_gaps.append(
            CanonicalGapSignal(
                measure_code=measure_code,
                status=gap_status_raw.strip().lower(),
                event_time_utc=gap_time,
            )
        )

    return CanonicalMemberRecord(
        source=source,
        member_key=member_key,
        event_time_utc=event_time_utc,
        payload_hash=compute_payload_hash(payload),
        first_name=first_name,
        last_name=last_name,
        sex=sex,
        birth_year=birth_year,
        dob=dob,
        phone=phone,
        phone_valid=phone_valid,
        email=email,
        address_line1=address_line1,
        city=city,
        state=state,
        postal_code=postal_code,
        preferred_language=preferred_language,
        care_manager=care_manager,
        risk_level=risk_level,
        last_contact_at_utc=last_contact_at_utc,
        last_contact_outcome=last_contact_outcome,
        pref_phone=pref_phone,
        pref_sms=pref_sms,
        enrollment_status=enrollment_status,
        do_not_contact=do_not_contact,
        care_gaps=tuple(parsed_gaps),
        match_key_exact=build_exact_match_key(first_name, last_name, dob, birth_year),
        unknown_fields=tuple(sorted(set(unknown))),
        raw_payload=payload,
    )


def parse_claim_record(payload: Any, default_source: str = "orchard") -> CanonicalClaimRecord:
    if not isinstance(payload, dict):
        raise AdapterValidationError("invalid_type", "_root", "Claim record must be a JSON object.")

    unknown = tuple(sorted(str(k) for k in payload.keys() if k not in KNOWN_CLAIM_KEYS))
    member_key = _require_non_empty_str(payload, "member_key")
    source_raw = payload.get("source")
    source = source_raw.strip() if isinstance(source_raw, str) and source_raw.strip() else default_source

    # Support real `recent_claims.json` informational shape: {member_key, code, service_date, received_date, note}
    if "code" in payload and "claim_status" not in payload:
        code = _require_non_empty_str(payload, "code").upper()
        service_date = _parse_iso_date(payload.get("service_date"), "service_date")
        received_date = _parse_iso_date(payload.get("received_date"), "received_date")
        if payload.get("event_time") is not None:
            event_time_utc = _parse_timestamp_field(payload, "event_time")
        elif received_date is not None:
            event_time_utc = datetime(
                received_date.year, received_date.month, received_date.day, tzinfo=timezone.utc
            )
        elif service_date is not None:
            event_time_utc = datetime(
                service_date.year, service_date.month, service_date.day, tzinfo=timezone.utc
            )
        else:
            raise AdapterValidationError(
                "missing_required_field", "received_date", "received_date or event_time is required."
            )
        claim_id = f"{member_key}:{code}:{service_date or ''}:{received_date or ''}"
        return CanonicalClaimRecord(
            source=source,
            claim_id=claim_id,
            member_key=member_key,
            measure_code=code,
            claim_status="informational",
            qualifying=False,
            service_date=service_date,
            event_time_utc=event_time_utc,
            payload_hash=compute_payload_hash(payload),
            unknown_fields=unknown,
            raw_payload=payload,
        )

    claim_id = _require_non_empty_str(payload, "claim_id")
    event_time_utc = _parse_timestamp_field(payload, "event_time")

    measure_raw = _require_non_empty_str(payload, "measure").upper()
    if measure_raw not in ALLOWED_MEASURES:
        raise AdapterValidationError(
            "unsupported_measure", "measure", "Claim measure is outside v1 scope (BCS-E/COL-E)."
        )

    status_raw = _require_non_empty_str(payload, "claim_status").lower()
    if status_raw not in ALLOWED_CLAIM_STATUSES:
        raise AdapterValidationError(
            "invalid_enum", "claim_status", "Unsupported claim_status."
        )

    qualifying_raw = payload.get("qualifying", False)
    if not isinstance(qualifying_raw, bool):
        raise AdapterValidationError("invalid_type", "qualifying", "qualifying must be a boolean.")

    service_date = _parse_iso_date(payload.get("service_date"), "service_date")

    return CanonicalClaimRecord(
        source=source,
        claim_id=claim_id,
        member_key=member_key,
        measure_code=measure_raw,
        claim_status=status_raw,
        qualifying=qualifying_raw,
        service_date=service_date,
        event_time_utc=event_time_utc,
        payload_hash=compute_payload_hash(payload),
        unknown_fields=unknown,
        raw_payload=payload,
    )
