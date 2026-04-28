"""Shared data models across all agents."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class IssueSeverity(str, Enum):
    SIMPLE = "simple"
    MODERATE = "moderate"
    COMPLEX = "complex"
    CRITICAL = "critical"


class ServicePath(str, Enum):
    IN_STORE_SAME_DAY = "in-store-same-day"
    IN_STORE_SCHEDULED = "in-store-scheduled"
    DEPOT_REPAIR = "depot-repair"
    EXPRESS_REPLACEMENT = "express-replacement"
    SOFTWARE_ONLY = "software-only"


class EscalationLevel(str, Enum):
    STANDARD = "standard"
    SENIOR = "senior"
    SPECIALIST = "specialist"


@dataclass
class AppointmentContext:
    appointment_id: str
    store: str
    device_model: str
    serial_prefix: str
    serial_number: str
    appointment_type: str
    symptom_description: str
    customer_description: str
    slot_time: str
    warranty_status: str


@dataclass
class DeviceContext:
    serial_number: str
    diagnostics: dict | None = None
    repair_history: list[dict] = field(default_factory=list)
    parts_availability: dict | None = None
    has_prior_repair_same_component: bool = False
    prior_repair_count: int = 0


@dataclass
class TriageResult:
    appointment_id: str
    issue_category: str
    repair_complexity: IssueSeverity
    recommended_service_path: ServicePath
    estimated_turnaround_hours: float
    escalation_level: EscalationLevel
    escalation_reason: str | None
    confidence: float
    chain_of_thought: str


@dataclass
class TechnicianBrief:
    appointment_id: str
    store: str
    slot_time: str
    device_model: str
    serial_number: str
    warranty_status: str
    customer_symptom: str
    issue_category: str
    likely_component: str | None
    repair_complexity: str
    recommended_service_path: str
    estimated_turnaround: str
    escalation_level: str
    escalation_reason: str | None
    prior_repairs_summary: str
    diagnostics_summary: str
    parts_status: str
    technician_slots: dict | None
    chain_of_thought: str
