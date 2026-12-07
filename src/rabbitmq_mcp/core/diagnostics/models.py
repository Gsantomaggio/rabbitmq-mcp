"""Diagnostic result model: observations (facts) are kept apart from hypotheses."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class Severity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class Confidence(StrEnum):
    HIGH = "high"  # directly observed, unambiguous
    MEDIUM = "medium"  # heuristic threshold on observed data
    LOW = "low"  # plausible but needs more data


class Finding(BaseModel):
    id: str
    title: str
    severity: Severity
    confidence: Confidence
    observations: list[str] = Field(description="Facts read from the cluster.")
    possible_causes: list[str] = Field(default_factory=list, description="HYPOTHESES, not facts.")
    investigation_steps: list[str] = Field(default_factory=list)


class DiagnosticReport(BaseModel):
    subject: str
    findings: list[Finding]
    evidence: dict[str, Any] = Field(default_factory=dict)
    limitations: list[str]
    heuristic_note: str = (
        "Thresholds are fixed heuristics, not RabbitMQ-documented limits; they flag items worth "
        "a look. No historical data is used unless stated."
    )

    @property
    def worst(self) -> Severity:
        order = [Severity.INFO, Severity.WARNING, Severity.CRITICAL]
        return max((f.severity for f in self.findings), key=order.index, default=Severity.INFO)
