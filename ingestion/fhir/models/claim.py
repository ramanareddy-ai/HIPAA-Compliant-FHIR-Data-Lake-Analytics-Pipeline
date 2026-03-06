"""FHIR R4 Claim resource model - Healthcare claims with ICD-10 coding."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Optional


# ICD-10-CM diagnosis coding system
ICD10_SYSTEM = "http://hl7.org/fhir/sid/icd-10-cm"

# CPT / HCPCS procedure coding
CPT_SYSTEM = "http://www.ama-assn.org/go/cpt"
HCPCS_SYSTEM = "https://www.cms.gov/Medicare/Coding/HCPCSReleaseCodeSets"

# Claim type codes
CLAIM_TYPE_PROFESSIONAL  = "professional"
CLAIM_TYPE_INSTITUTIONAL = "institutional"
CLAIM_TYPE_PHARMACY      = "pharmacy"

# Claim status
CLAIM_STATUS_ACTIVE         = "active"
CLAIM_STATUS_CANCELLED      = "cancelled"
CLAIM_STATUS_ENTERED_IN_ERR = "entered-in-error"


@dataclass
class DiagnosisCode:
    """ICD-10-CM diagnosis entry."""
    sequence: int
    icd10_code: str
    description: str
    type: str = "principal"  # principal | admitting | additional | discharge


@dataclass
class ProcedureCode:
    """CPT/HCPCS procedure entry."""
    sequence: int
    code: str
    system: str
    description: str
    quantity: int = 1
    unit_price: Decimal = Decimal("0.00")
    modifier_codes: list[str] = field(default_factory=list)


@dataclass
class FHIRClaim:
    """
    FHIR R4 Claim resource.
    Ref: https://hl7.org/fhir/R4/claim.html
    Supports professional, institutional, and pharmacy claim types.
    """
    # Core identifiers
    id: str
    claim_id: str
    patient_id: str
    provider_npi: str           # National Provider Identifier

    # Dates
    service_date: date
    service_end_date: Optional[date] = None
    submitted_date: Optional[date] = None

    # Clinical coding
    diagnoses: list[DiagnosisCode] = field(default_factory=list)
    procedures: list[ProcedureCode] = field(default_factory=list)

    # Claim financials
    total_charge_amount: Decimal = Decimal("0.00")
    insurance_paid: Optional[Decimal] = None
    patient_responsibility: Optional[Decimal] = None
    adjustment_amount: Decimal = Decimal("0.00")

    # Classification
    claim_type: str = CLAIM_TYPE_PROFESSIONAL
    status: str = CLAIM_STATUS_ACTIVE
    use: str = "claim"          # claim | preauthorization | predetermination

    # Payer information
    payer_id: Optional[str] = None
    plan_id: Optional[str] = None
    group_number: Optional[str] = None

    # Place of service
    facility_npi: Optional[str] = None
    place_of_service_code: Optional[str] = None

    # Metadata
    resource_type: str = "Claim"
    ingested_at: datetime = field(default_factory=datetime.utcnow)
    source_system: str = "claims_clearinghouse"

    @property
    def primary_icd10(self) -> Optional[str]:
        """Return primary (sequence=1) ICD-10 diagnosis code."""
        principal = [d for d in self.diagnoses if d.sequence == 1]
        return principal[0].icd10_code if principal else None

    def to_fhir_dict(self) -> dict:
        """Serialize to FHIR R4 Claim JSON."""
        resource = {
            "resourceType": self.resource_type,
            "id": self.id,
            "meta": {"lastUpdated": self.ingested_at.isoformat()},
            "status": self.status,
            "type": {
                "coding": [{"system": "http://terminology.hl7.org/CodeSystem/claim-type",
                            "code": self.claim_type}]
            },
            "use": self.use,
            "patient": {"reference": f"Patient/{self.patient_id}"},
            "created": self.ingested_at.isoformat(),
            "provider": {
                "identifier": {"system": "http://hl7.org/fhir/sid/us-npi", "value": self.provider_npi}
            },
            "billablePeriod": {
                "start": self.service_date.isoformat(),
                "end": (self.service_end_date or self.service_date).isoformat()
            },
            "diagnosis": [
                {
                    "sequence": d.sequence,
                    "type": [{"coding": [{"system": "http://terminology.hl7.org/CodeSystem/ex-diagnosistype",
                                          "code": d.type}]}],
                    "diagnosisCodeableConcept": {
                        "coding": [{"system": ICD10_SYSTEM, "code": d.icd10_code, "display": d.description}]
                    }
                }
                for d in self.diagnoses
            ],
            "procedure": [
                {
                    "sequence": p.sequence,
                    "procedureCodeableConcept": {
                        "coding": [{"system": p.system, "code": p.code, "display": p.description}]
                    }
                }
                for p in self.procedures
            ],
            "item": [
                {
                    "sequence": p.sequence,
                    "procedureSequence": [p.sequence],
                    "diagnosisSequence": [1],
                    "productOrService": {
                        "coding": [{"system": p.system, "code": p.code, "display": p.description}]
                    },
                    "quantity": {"value": p.quantity},
                    "unitPrice": {"value": str(p.unit_price), "currency": "USD"},
                    "net": {"value": str(p.unit_price * p.quantity), "currency": "USD"},
                    "modifier": [
                        {"coding": [{"code": m}]} for m in p.modifier_codes
                    ]
                }
                for p in self.procedures
            ],
            "total": {"value": str(self.total_charge_amount), "currency": "USD"}
        }

        if self.payer_id:
            resource["insurer"] = {
                "identifier": {"system": "http://example.com/payer-ids", "value": self.payer_id}
            }

        return resource

    @classmethod
    def from_fhir_dict(cls, data: dict) -> "FHIRClaim":
        diagnoses = [
            DiagnosisCode(
                sequence=d["sequence"],
                icd10_code=d["diagnosisCodeableConcept"]["coding"][0]["code"],
                description=d["diagnosisCodeableConcept"]["coding"][0].get("display", ""),
            )
            for d in data.get("diagnosis", [])
        ]

        procedures = [
            ProcedureCode(
                sequence=item["sequence"],
                code=item["productOrService"]["coding"][0]["code"],
                system=item["productOrService"]["coding"][0].get("system", CPT_SYSTEM),
                description=item["productOrService"]["coding"][0].get("display", ""),
                quantity=int(item.get("quantity", {}).get("value", 1)),
                unit_price=Decimal(str(item.get("unitPrice", {}).get("value", "0.00"))),
            )
            for item in data.get("item", [])
        ]

        bill_period = data.get("billablePeriod", {})

        return cls(
            id=data["id"],
            claim_id=data["id"],
            patient_id=data["patient"]["reference"].split("/")[-1],
            provider_npi=data["provider"]["identifier"]["value"],
            service_date=date.fromisoformat(bill_period.get("start", datetime.utcnow().date().isoformat())),
            service_end_date=date.fromisoformat(bill_period["end"]) if "end" in bill_period else None,
            diagnoses=diagnoses,
            procedures=procedures,
            total_charge_amount=Decimal(str(data.get("total", {}).get("value", "0.00"))),
            status=data.get("status", CLAIM_STATUS_ACTIVE),
            claim_type=data.get("type", {}).get("coding", [{}])[0].get("code", CLAIM_TYPE_PROFESSIONAL),
        )
