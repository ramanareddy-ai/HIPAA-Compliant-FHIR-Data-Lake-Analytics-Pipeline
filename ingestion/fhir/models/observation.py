"""FHIR R4 Observation resource - Lab results with LOINC coding."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Optional

# LOINC coding system for lab observations
LOINC_SYSTEM = "http://loinc.org"

# SNOMED CT for interpretation
SNOMED_SYSTEM = "http://snomed.info/sct"

# Observation interpretation codes
INTERP_NORMAL   = "N"
INTERP_HIGH     = "H"
INTERP_LOW      = "L"
INTERP_CRITICAL = "HH"
INTERP_PANIC    = "LL"


@dataclass
class ObservationComponent:
    """Component for panel observations (e.g., CBC components)."""
    loinc_code: str
    loinc_display: str
    value: Decimal
    unit: str
    unit_system: str = "http://unitsofmeasure.org"
    reference_range_low: Optional[Decimal] = None
    reference_range_high: Optional[Decimal] = None
    interpretation: Optional[str] = None


@dataclass
class FHIRObservation:
    """
    FHIR R4 Observation resource for lab results.
    Ref: https://hl7.org/fhir/R4/observation.html
    Uses LOINC codes per US Core Lab Result profile.
    """
    id: str
    patient_id: str
    encounter_id: Optional[str]

    # LOINC-coded test
    loinc_code: str
    loinc_display: str

    # Result value
    value: Optional[Decimal] = None
    value_string: Optional[str] = None     # for qualitative results
    unit: Optional[str] = None
    unit_system: str = "http://unitsofmeasure.org"

    # Reference range (normal values)
    reference_range_low: Optional[Decimal] = None
    reference_range_high: Optional[Decimal] = None

    # Clinical interpretation
    interpretation: Optional[str] = None    # N | H | L | HH | LL
    interpretation_text: Optional[str] = None

    # Status
    status: str = "final"               # registered | preliminary | final | amended

    # Timing
    effective_datetime: datetime = field(default_factory=datetime.utcnow)
    issued_datetime: Optional[datetime] = None

    # Ordering provider
    ordering_provider_npi: Optional[str] = None
    performing_lab_id: Optional[str] = None

    # Panel components (for multi-result panels like CBC, BMP)
    components: list[ObservationComponent] = field(default_factory=list)

    # Optional SNOMED method/body site codes
    method_snomed: Optional[str] = None
    body_site_snomed: Optional[str] = None

    resource_type: str = "Observation"
    ingested_at: datetime = field(default_factory=datetime.utcnow)
    source_system: str = "laboratory"

    @property
    def is_abnormal(self) -> bool:
        """True if result falls outside reference range or is marked abnormal."""
        if self.interpretation in (INTERP_HIGH, INTERP_LOW, INTERP_CRITICAL, INTERP_PANIC):
            return True
        if self.value and self.reference_range_high and self.value > self.reference_range_high:
            return True
        if self.value and self.reference_range_low and self.value < self.reference_range_low:
            return True
        return False

    def to_fhir_dict(self) -> dict:
        """Serialize to FHIR R4 Observation JSON."""
        resource = {
            "resourceType": self.resource_type,
            "id": self.id,
            "meta": {
                "profile": ["http://hl7.org/fhir/us/core/StructureDefinition/us-core-observation-lab"],
                "lastUpdated": self.ingested_at.isoformat()
            },
            "status": self.status,
            "category": [
                {"coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/observation-category",
                    "code": "laboratory",
                    "display": "Laboratory"
                }]}
            ],
            "code": {
                "coding": [{
                    "system": LOINC_SYSTEM,
                    "code": self.loinc_code,
                    "display": self.loinc_display
                }],
                "text": self.loinc_display
            },
            "subject": {"reference": f"Patient/{self.patient_id}"},
            "effectiveDateTime": self.effective_datetime.isoformat(),
            "issued": (self.issued_datetime or self.ingested_at).isoformat(),
        }

        if self.encounter_id:
            resource["encounter"] = {"reference": f"Encounter/{self.encounter_id}"}

        # Numeric value
        if self.value is not None and self.unit:
            resource["valueQuantity"] = {
                "value": float(self.value),
                "unit": self.unit,
                "system": self.unit_system,
                "code": self.unit
            }
        elif self.value_string:
            resource["valueString"] = self.value_string

        # Interpretation
        if self.interpretation:
            resource["interpretation"] = [{
                "coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/v3-ObservationInterpretation",
                    "code": self.interpretation,
                    "display": self.interpretation_text or self.interpretation
                }]
            }]

        # Reference range
        if self.reference_range_low is not None or self.reference_range_high is not None:
            ref_range = {}
            if self.reference_range_low:
                ref_range["low"] = {"value": float(self.reference_range_low), "unit": self.unit}
            if self.reference_range_high:
                ref_range["high"] = {"value": float(self.reference_range_high), "unit": self.unit}
            resource["referenceRange"] = [ref_range]

        # Panel components
        if self.components:
            resource["component"] = [
                {
                    "code": {"coding": [{"system": LOINC_SYSTEM, "code": c.loinc_code, "display": c.loinc_display}]},
                    "valueQuantity": {
                        "value": float(c.value),
                        "unit": c.unit,
                        "system": c.unit_system,
                    },
                    "interpretation": [
                        {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/v3-ObservationInterpretation",
                                     "code": c.interpretation}]}
                    ] if c.interpretation else []
                }
                for c in self.components
            ]

        if self.method_snomed:
            resource["method"] = {
                "coding": [{"system": SNOMED_SYSTEM, "code": self.method_snomed}]
            }

        return resource
