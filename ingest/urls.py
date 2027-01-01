from __future__ import annotations

from django.urls import path

from ingest.views import (
    AdminStatusView,
    ConsentUpdateView,
    EligibleOutreachView,
    HealthView,
    IngestRunView,
    MemberDetailView,
    MemberSearchView,
    MetricsView,
    OutreachOutcomeView,
    ReadinessView,
    RootInfoView,
)

urlpatterns = [
    path("", RootInfoView.as_view(), name="root-info"),
    path("health", HealthView.as_view(), name="health"),
    path("ready", ReadinessView.as_view(), name="ready"),
    path("metrics", MetricsView.as_view(), name="metrics"),
    path("v1/members/search", MemberSearchView.as_view(), name="member-search"),
    path("v1/members/<uuid:golden_id>", MemberDetailView.as_view(), name="member-detail"),
    path(
        "v1/members/<uuid:golden_id>/consent",
        ConsentUpdateView.as_view(),
        name="member-consent",
    ),
    path(
        "v1/members/<uuid:golden_id>/outcomes",
        OutreachOutcomeView.as_view(),
        name="member-outcomes",
    ),
    path("v1/outreach/eligible", EligibleOutreachView.as_view(), name="outreach-eligible"),
    path("v1/admin/status", AdminStatusView.as_view(), name="admin-status"),
    path("v1/ingest/run", IngestRunView.as_view(), name="ingest-run"),
]
