"""FHIR R4 MedicationRequest resource - Pharmacy feed with RxNorm coding."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Optional

# RxNorm coding system for medications
RXNORM_SYSTEM = "http://www.nlm.nih.gov/research/umls/rxnorm"

# SNOMED CT for routes and body sites
SNOMED_SYSTEM = "http://snomed.info/sct"

# NDC drug codes
NDC_SYSTEM = "http://hl7.org/fhir/sid/ndc"

# MedicationRequest status
STATUS_ACTIVE    = "active"
STATUS_COMPLETED = "completed"
STATUS_CANCELLED = "cancelled"
STATUS_STOPPED   = "stopped"
STATUS_ON_HOLD   = "on-hold"

# Dispensing status
DISPENSE_DISPENSED      = "dispensed"
DISPENSE_NOT_DISPENSED  = "not-dispensed"
DISPENSE_PARTIAL        = "partial"


@dataclass
class Dosage:
    """Medication dosage instructions."""
    text: str
    dose_value: Decimal
    dose_unit: str
    frequency_code: str    # e.g., "QD" | "BID" | "TID" | "QID" | "PRN"
    frequency_display: str
    route_snomed: Optional[str] = None
    route_display: Optional[str] = None
    as_needed: bool = False
    max_dose_per_period: Optional[Decimal] = None


@dataclass
class DispenseRequest:
    """Dispense authorization details."""
    quantity: Decimal
    quantity_unit: str
    days_supply: int
    number_of_refills: int = 0
    validity_period_start: Optional[date] = None
    validity_period_end: Optional[date] = None
    pharmacy_npi: Optional[str] = None


@dataclass
class FHIRMedicationRequest:
    """
    FHIR R4 MedicationRequest resource for pharmacy feeds.
    Ref: https://hl7.org/fhir/R4/medicationrequest.html
    """
    id: str
    patient_id: str
    prescriber_npi: str

    # Drug coding (RxNorm preferred per US Core)
    rxnorm_code: str
    rxnorm_display: str
    ndc_code: Optional[str] = None      # NDC from dispensing
    brand_name: Optional[str] = None
    generic_name: Optional[str] = None

    # Status & intent
    status: str = STATUS_ACTIVE
    intent: str = "order"               # proposal | plan | order | original-order

    # Clinical context
    encounter_id: Optional[str] = None
    indication_icd10: Optional[str] = None  # reason for prescribing

    # Dosage & dispense
    dosage: Optional[Dosage] = None
    dispense_request: Optional[DispenseRequest] = None

    # Dates
    authored_on: datetime = field(default_factory=datetime.utcnow)
    effective_date: Optional[date] = None

    # Prior authorization
    prior_auth_number: Optional[str] = None
    formulary_tier: Optional[str] = None    # 1 | 2 | 3 | specialty

    # Cost
    copay_amount: Optional[Decimal] = None
    ingredient_cost: Optional[Decimal] = None

    resource_type: str = "MedicationRequest"
    ingested_at: datetime = field(default_factory=datetime.utcnow)
    source_system: str = "pharmacy"

    def to_fhir_dict(self) -> dict:
        """Serialize to FHIR R4 MedicationRequest JSON."""
        resource = {
            "resourceType": self.resource_type,
            "id": self.id,
            "meta": {
                "profile": ["http://hl7.org/fhir/us/core/StructureDefinition/us-core-medicationrequest"],
                "lastUpdated": self.ingested_at.isoformat()
            },
            "status": self.status,
            "intent": self.intent,
            "medicationCodeableConcept": {
                "coding": [
                    {"system": RXNORM_SYSTEM, "code": self.rxnorm_code, "display": self.rxnorm_display}
                ],
                "text": self.brand_name or self.rxnorm_display
            },
            "subject": {"reference": f"Patient/{self.patient_id}"},
            "authoredOn": self.authored_on.isoformat(),
            "requester": {
                "identifier": {"system": "http://hl7.org/fhir/sid/us-npi", "value": self.prescriber_npi}
            }
        }

        if self.ndc_code:
            resource["medicationCodeableConcept"]["coding"].append(
                {"system": NDC_SYSTEM, "code": self.ndc_code}
            )

        if self.encounter_id:
            resource["encounter"] = {"reference": f"Encounter/{self.encounter_id}"}

        if self.indication_icd10:
            resource["reasonCode"] = [{
                "coding": [{"system": "http://hl7.org/fhir/sid/icd-10-cm", "code": self.indication_icd10}]
            }]

        if self.dosage:
            dose_instruction = {
                "text": self.dosage.text,
                "timing": {
                    "code": {
                        "coding": [{"system": "http://terminology.hl7.org/CodeSystem/v3-GTSAbbreviation",
                                    "code": self.dosage.frequency_code,
                                    "display": self.dosage.frequency_display}]
                    }
                },
                "doseAndRate": [{
                    "doseQuantity": {
                        "value": float(self.dosage.dose_value),
                        "unit": self.dosage.dose_unit,
                        "system": "http://unitsofmeasure.org"
                    }
                }],
                "asNeededBoolean": self.dosage.as_needed
            }
            if self.dosage.route_snomed:
                dose_instruction["route"] = {
                    "coding": [{"system": SNOMED_SYSTEM, "code": self.dosage.route_snomed,
                                "display": self.dosage.route_display}]
                }
            resource["dosageInstruction"] = [dose_instruction]

        if self.dispense_request:
            dr = self.dispense_request
            resource["dispenseRequest"] = {
                "quantity": {"value": float(dr.quantity), "unit": dr.quantity_unit},
                "expectedSupplyDuration": {
                    "value": dr.days_supply, "unit": "days",
                    "system": "http://unitsofmeasure.org", "code": "d"
                },
                "numberOfRepeatsAllowed": dr.number_of_refills
            }
            if dr.validity_period_start:
                resource["dispenseRequest"]["validityPeriod"] = {
                    "start": dr.validity_period_start.isoformat()
                }
                if dr.validity_period_end:
                    resource["dispenseRequest"]["validityPeriod"]["end"] = dr.validity_period_end.isoformat()

        return resource
