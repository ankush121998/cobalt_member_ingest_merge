from __future__ import annotations

from pathlib import Path
from uuid import UUID

from django.conf import settings
from django.db import connection
from django.http import HttpResponse
from rest_framework import permissions, status
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from ingest.adapters.orchard_adapter import ALLOWED_MEASURES
from ingest.authentication import IsAdminRole, TenantPrincipal
from ingest.logging_utils import new_correlation_id
from ingest.serializers import (
    ConsentRequestSerializer,
    ConsentResponseSerializer,
    EligibleQueueSerializer,
    IngestRunRequestSerializer,
    IngestRunResponseSerializer,
    MemberResponseSerializer,
    MemberSearchRequestSerializer,
    OutreachOutcomeRequestSerializer,
    OutreachOutcomeResponseSerializer,
)
from ingest.services.consent import (
    ConsentConflictError,
    ConsentMemberNotFoundError,
    ConsentValidationError,
    apply_consent_event,
    record_outreach_outcome,
)
from ingest.services.ingest_pipeline import run_ingest_pipeline
from ingest.services.orchard_client import OrchardFileClient, build_orchard_http_client
from ingest.services.query import (
    get_admin_status,
    get_member_for_agent,
    list_eligible_outreach,
    render_prometheus_metrics,
    search_members_for_agent,
)
from ingest.time_utils import TimestampParseError, parse_to_utc


class RootInfoView(APIView):
    """PHI-free landing endpoint describing available service routes."""

    authentication_classes = []
    permission_classes = [permissions.AllowAny]

    def get(self, request: Request) -> Response:
        return Response(
            {
                "service": "Cobalt Springs Member Ingest & Merge Service",
                "status": "ok",
                "endpoints": {
                    "health": "GET /health",
                    "ready": "GET /ready",
                    "member_lookup": "GET /v1/members/<golden_id>",
                    "member_search": "POST /v1/members/search",
                    "eligible_outreach": "GET /v1/outreach/eligible?measure=BCS-E|COL-E",
                    "consent": "POST /v1/members/<golden_id>/consent",
                    "outcomes": "POST /v1/members/<golden_id>/outcomes",
                    "admin_status": "GET /v1/admin/status",
                    "metrics": "GET /metrics",
                    "ingest_run": "POST /v1/ingest/run",
                },
            },
            status=status.HTTP_200_OK,
        )


class HealthView(APIView):
    """Liveness probe (unauthenticated, no DB hit, zero PHI)."""

    authentication_classes = []
    permission_classes = [permissions.AllowAny]

    def get(self, request: Request) -> Response:
        return Response({"status": "ok"}, status=status.HTTP_200_OK)


class ReadinessView(APIView):
    """Readiness probe verifying PostgreSQL connectivity (unauthenticated, zero PHI)."""

    authentication_classes = []
    permission_classes = [permissions.AllowAny]

    def get(self, request: Request) -> Response:
        try:
            with connection.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        except Exception:
            return Response(
                {"status": "degraded", "database": "unavailable"},
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )
        return Response({"status": "ready", "database": "ok"}, status=status.HTTP_200_OK)


class MemberSearchView(APIView):
    """Tenant-scoped search via POST body so no PHI ever appears in URLs or access logs."""

    def post(self, request: Request) -> Response:
        principal: TenantPrincipal = request.user
        corr_id = request.META.get("HTTP_X_CORRELATION_ID") or new_correlation_id()

        req_ser = MemberSearchRequestSerializer(data=request.data)
        req_ser.is_valid(raise_exception=True)
        validated = req_ser.validated_data

        payload = search_members_for_agent(
            tenant_id=principal.tenant_id,
            filters=validated,
            limit=validated["limit"],
            cursor=validated.get("cursor"),
            actor=principal.actor,
            correlation_id=corr_id,
        )
        serializer = EligibleQueueSerializer(payload)
        return Response(serializer.data, status=status.HTTP_200_OK)


class AdminStatusView(APIView):
    """Minimal admin-only operational status view (strictly PHI-free aggregates)."""

    permission_classes = [permissions.IsAuthenticated, IsAdminRole]

    def get(self, request: Request) -> Response:
        principal: TenantPrincipal = request.user
        return Response(get_admin_status(tenant_id=principal.tenant_id), status=status.HTTP_200_OK)


class MetricsView(APIView):
    """Stretch: tenant-scoped Prometheus metrics endpoint (admin-only, zero PHI)."""

    permission_classes = [permissions.IsAuthenticated, IsAdminRole]

    def get(self, request: Request) -> HttpResponse:
        principal: TenantPrincipal = request.user
        body = render_prometheus_metrics(tenant_id=principal.tenant_id)
        return HttpResponse(body, content_type="text/plain; version=0.0.4; charset=utf-8")


class MemberDetailView(APIView):
    """Tenant-scoped single-member lookup by opaque golden_id (no PHI in URL)."""

    def get(self, request: Request, golden_id: UUID) -> Response:
        principal: TenantPrincipal = request.user
        corr_id = request.META.get("HTTP_X_CORRELATION_ID") or new_correlation_id()
        data = get_member_for_agent(
            tenant_id=principal.tenant_id,
            golden_id=golden_id,
            actor=principal.actor,
            correlation_id=corr_id,
        )
        if data is None:
            return Response({"detail": "Member not found."}, status=status.HTTP_404_NOT_FOUND)
        serializer = MemberResponseSerializer(data)
        return Response(serializer.data, status=status.HTTP_200_OK)


class EligibleOutreachView(APIView):
    """Keyset-paginated queue of outreach-safe members for BCS-E or COL-E."""

    def get(self, request: Request) -> Response:
        principal: TenantPrincipal = request.user
        corr_id = request.META.get("HTTP_X_CORRELATION_ID") or new_correlation_id()

        measure = str(request.query_params.get("measure", "BCS-E")).strip().upper()
        if measure not in ALLOWED_MEASURES:
            return Response(
                {"detail": "measure must be BCS-E or COL-E."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        raw_limit = request.query_params.get("limit", "50")
        try:
            limit = int(raw_limit)
        except ValueError:
            return Response(
                {"detail": "limit must be an integer."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        cursor_uuid = None
        raw_cursor = request.query_params.get("cursor")
        if raw_cursor:
            try:
                cursor_uuid = UUID(str(raw_cursor).strip())
            except ValueError:
                return Response(
                    {"detail": "cursor must be a valid opaque UUID."},
                    status=status.HTTP_400_BAD_REQUEST,
                )

        payload = list_eligible_outreach(
            tenant_id=principal.tenant_id,
            measure_code=measure,
            limit=limit,
            cursor=cursor_uuid,
            actor=principal.actor,
            correlation_id=corr_id,
        )
        serializer = EligibleQueueSerializer(payload)
        return Response(serializer.data, status=status.HTTP_200_OK)


class ConsentUpdateView(APIView):
    """Real-time synchronous opt-out / explicit audited re-opt-in write path."""

    def post(self, request: Request, golden_id: UUID) -> Response:
        principal: TenantPrincipal = request.user
        corr_id = request.META.get("HTTP_X_CORRELATION_ID") or new_correlation_id()

        req_ser = ConsentRequestSerializer(data=request.data)
        req_ser.is_valid(raise_exception=True)
        validated = req_ser.validated_data

        event_time_utc = None
        if validated.get("event_time"):
            try:
                event_time_utc = parse_to_utc(validated["event_time"])
            except TimestampParseError as exc:
                return Response({"detail": str(exc)}, status=status.HTTP_400_BAD_REQUEST)

        try:
            member = apply_consent_event(
                tenant_id=principal.tenant_id,
                golden_id=golden_id,
                action=validated["action"],
                channel=validated["channel"],
                actor=principal.actor,
                reason=validated["reason"],
                correlation_id=corr_id,
                event_time_utc=event_time_utc,
            )
        except ConsentMemberNotFoundError:
            return Response({"detail": "Member not found."}, status=status.HTTP_404_NOT_FOUND)
        except ConsentConflictError as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_409_CONFLICT)
        except ConsentValidationError as exc:
            return Response({"detail": str(exc)}, status=status.HTTP_400_BAD_REQUEST)

        resp = ConsentResponseSerializer(
            {
                "golden_id": member.golden_id,
                "do_not_contact": member.do_not_contact,
                "consent_updated_at_utc": member.consent_updated_at_utc.isoformat()
                if member.consent_updated_at_utc
                else "",
                "action": validated["action"],
            }
        )
        return Response(resp.data, status=status.HTTP_200_OK)


class OutreachOutcomeView(APIView):
    """Persist outreach outcomes (fulfills metadata.json POST /v1/outcomes note)."""

    def post(self, request: Request, golden_id: UUID) -> Response:
        principal: TenantPrincipal = request.user
        corr_id = request.META.get("HTTP_X_CORRELATION_ID") or new_correlation_id()

        req_ser = OutreachOutcomeRequestSerializer(data=request.data)
        req_ser.is_valid(raise_exception=True)
        validated = req_ser.validated_data

        occurred_at_utc = None
        if validated.get("occurred_at"):
            try:
                occurred_at_utc = parse_to_utc(validated["occurred_at"])
            except TimestampParseError as exc:
                return Response({"detail": str(exc)}, status=status.HTTP_400_BAD_REQUEST)

        try:
            entry = record_outreach_outcome(
                tenant_id=principal.tenant_id,
                golden_id=golden_id,
                outcome=validated["outcome"],
                channel=validated["channel"],
                measure_code=validated.get("measure", ""),
                actor=principal.actor,
                correlation_id=corr_id,
                occurred_at_utc=occurred_at_utc,
            )
        except ConsentMemberNotFoundError:
            return Response({"detail": "Member not found."}, status=status.HTTP_404_NOT_FOUND)

        resp = OutreachOutcomeResponseSerializer(
            {
                "id": entry.id,
                "golden_id": golden_id,
                "outcome": entry.outcome,
                "channel": entry.channel,
                "measure": entry.measure_code,
                "occurred_at_utc": entry.occurred_at_utc.isoformat(),
            }
        )
        return Response(resp.data, status=status.HTTP_201_CREATED)


class IngestRunView(APIView):
    """Admin-scoped endpoint to trigger an idempotent ingest batch (returns metrics only)."""

    permission_classes = [permissions.IsAuthenticated, IsAdminRole]

    def post(self, request: Request) -> Response:
        principal: TenantPrincipal = request.user
        corr_id = request.META.get("HTTP_X_CORRELATION_ID") or new_correlation_id()

        req_ser = IngestRunRequestSerializer(data=request.data)
        req_ser.is_valid(raise_exception=True)
        validated = req_ser.validated_data

        if validated["mode"] == "file":
            candidate = (settings.BASE_DIR / validated["data_dir"]).resolve()
            allowed_roots = settings.INGEST_ALLOWED_DATA_DIRS
            is_allowed = any(
                candidate == root or root in candidate.parents for root in allowed_roots
            )
            if not is_allowed:
                return Response(
                    {"detail": "data_dir is not in the allowed ingest directories."},
                    status=status.HTTP_400_BAD_REQUEST,
                )
            if not candidate.is_dir():
                return Response(
                    {"detail": "data_dir does not exist."},
                    status=status.HTTP_400_BAD_REQUEST,
                )
            client = OrchardFileClient(candidate)
            result = run_ingest_pipeline(
                tenant_id=principal.tenant_id,
                client=client,
                source_name=validated["source_name"],
                mode=validated["mode"],
                since_utc=validated.get("since_utc"),
                actor=principal.actor,
                correlation_id=corr_id,
            )
        else:
            with build_orchard_http_client() as client:
                result = run_ingest_pipeline(
                    tenant_id=principal.tenant_id,
                    client=client,
                    source_name=validated["source_name"],
                    mode=validated["mode"],
                    since_utc=validated.get("since_utc"),
                    actor=principal.actor,
                    correlation_id=corr_id,
                )
        resp = IngestRunResponseSerializer(result)
        return Response(resp.data, status=status.HTTP_200_OK)
