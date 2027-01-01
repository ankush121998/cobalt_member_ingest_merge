"""Explicit allowlist DRF serializers.

Unknown additive fields stored in RawRecord.raw_payload are never exposed here,
preventing accidental PHI leaks to downstream outreach agents.
"""
from __future__ import annotations

from rest_framework import serializers


class AddressSerializer(serializers.Serializer):
    line1 = serializers.CharField(allow_blank=True)
    city = serializers.CharField(allow_blank=True)
    state = serializers.CharField(allow_blank=True)
    postal_code = serializers.CharField(allow_blank=True)


class CareGapSerializer(serializers.Serializer):
    measure = serializers.CharField()
    status = serializers.ChoiceField(choices=["open", "closed"])
    last_event_time_utc = serializers.CharField()
    qualifying_claim_id = serializers.CharField(allow_null=True, allow_blank=True)


class ContactPrefsSerializer(serializers.Serializer):
    phone = serializers.BooleanField()
    sms = serializers.BooleanField()
    do_not_contact = serializers.BooleanField()


class MemberResponseSerializer(serializers.Serializer):
    golden_id = serializers.UUIDField()
    first_name = serializers.CharField(allow_blank=True)
    last_name = serializers.CharField(allow_blank=True)
    sex = serializers.CharField(allow_blank=True)
    birth_year = serializers.IntegerField(allow_null=True)
    dob = serializers.CharField(allow_null=True)
    phone = serializers.CharField(allow_blank=True)
    phone_valid = serializers.BooleanField()
    email = serializers.CharField(allow_blank=True)
    address = AddressSerializer()
    preferred_language = serializers.CharField()
    care_manager = serializers.CharField(allow_blank=True)
    risk_level = serializers.CharField(allow_blank=True)
    last_contact_at_utc = serializers.CharField(allow_null=True)
    last_contact_outcome = serializers.CharField(allow_null=True)
    contact_prefs = ContactPrefsSerializer()
    enrollment_status = serializers.CharField()
    do_not_contact = serializers.BooleanField()
    outreach_eligible = serializers.BooleanField()
    suppression_reasons = serializers.ListField(child=serializers.CharField())
    data_quality_flags = serializers.ListField(child=serializers.CharField())
    care_gaps = CareGapSerializer(many=True)
    provenance = serializers.DictField()


class EligibleQueueSerializer(serializers.Serializer):
    results = MemberResponseSerializer(many=True)
    next_cursor = serializers.CharField(allow_null=True)
    has_more = serializers.BooleanField()


class ConsentRequestSerializer(serializers.Serializer):
    action = serializers.ChoiceField(choices=["opt_out", "re_opt_in"])
    channel = serializers.CharField(max_length=64, required=False, default="api")
    reason = serializers.CharField(max_length=255, required=False, allow_blank=True, default="")
    event_time = serializers.CharField(required=False, allow_null=True, default=None)

    def validate(self, attrs: dict) -> dict:
        if attrs["action"] == "re_opt_in" and not str(attrs.get("reason", "")).strip():
            raise serializers.ValidationError(
                {"reason": "An explicit reason is required to clear a sticky opt-out."}
            )
        return attrs


class ConsentResponseSerializer(serializers.Serializer):
    golden_id = serializers.UUIDField()
    do_not_contact = serializers.BooleanField()
    consent_updated_at_utc = serializers.CharField()
    action = serializers.CharField()


class IngestRunRequestSerializer(serializers.Serializer):
    mode = serializers.ChoiceField(choices=["file", "api"], default="file")
    data_dir = serializers.CharField(required=False, default="sample_data")
    since_utc = serializers.CharField(required=False, allow_null=True, default=None)
    source_name = serializers.CharField(max_length=64, required=False, default="orchard")


class IngestRunResponseSerializer(serializers.Serializer):
    run_id = serializers.UUIDField()
    status = serializers.CharField()
    counts = serializers.DictField()


class MemberSearchRequestSerializer(serializers.Serializer):
    first_name = serializers.CharField(max_length=128, required=False, allow_blank=True)
    last_name = serializers.CharField(max_length=128, required=False, allow_blank=True)
    dob = serializers.DateField(required=False, allow_null=True)
    phone = serializers.CharField(max_length=32, required=False, allow_blank=True)
    email = serializers.EmailField(required=False, allow_blank=True)
    enrollment_status = serializers.ChoiceField(
        choices=["active", "inactive", "pending", "deceased"], required=False
    )
    measure = serializers.ChoiceField(choices=["BCS-E", "COL-E"], required=False)
    outreach_eligible = serializers.BooleanField(required=False)
    limit = serializers.IntegerField(min_value=1, max_value=200, required=False, default=50)
    cursor = serializers.UUIDField(required=False, allow_null=True, default=None)


class OutreachOutcomeRequestSerializer(serializers.Serializer):
    outcome = serializers.ChoiceField(
        choices=["reached", "voicemail", "no_answer", "wrong_number", "declined"]
    )
    channel = serializers.CharField(max_length=32, required=False, default="phone")
    measure = serializers.ChoiceField(choices=["BCS-E", "COL-E"], required=False, default="")
    occurred_at = serializers.CharField(required=False, allow_null=True, default=None)


class OutreachOutcomeResponseSerializer(serializers.Serializer):
    id = serializers.IntegerField()
    golden_id = serializers.UUIDField()
    outcome = serializers.CharField()
    channel = serializers.CharField()
    measure = serializers.CharField(allow_blank=True)
    occurred_at_utc = serializers.CharField()
