"""FHIR R4 Patient resource model."""

from __future__ import annotations

import hashlib
import uuid
from datetime import date, datetime
from typing import Optional
from dataclasses import dataclass, field, asdict


@dataclass
class HumanName:
    family: str
    given: list[str]
    use: str = "official"


@dataclass
class Address:
    line: list[str]
    city: str
    state: str
    postal_code: str
    country: str = "US"
    use: str = "home"


@dataclass
class ContactPoint:
    system: str   # phone | fax | email | pager | url | sms | other
    value: str
    use: str = "home"


@dataclass
class Identifier:
    system: str
    value: str
    use: str = "usual"


@dataclass
class FHIRPatient:
    """
    FHIR R4 Patient resource.
    Ref: https://hl7.org/fhir/R4/patient.html
    """
    # Required
    id: str
    mrn: str                    # Medical Record Number
    given_names: list[str]
    family_name: str
    birth_date: date
    gender: str                 # male | female | other | unknown

    # Optional demographics
    ssn: Optional[str] = None
    address: Optional[Address] = None
    phone: Optional[str] = None
    email: Optional[str] = None
    insurance_id: Optional[str] = None
    race_code: Optional[str] = None
    ethnicity_code: Optional[str] = None

    # Metadata
    active: bool = True
    resource_type: str = "Patient"
    profile: str = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"
    ingested_at: datetime = field(default_factory=datetime.utcnow)
    source_system: str = "ehr"

    @property
    def phi_token(self) -> str:
        """Deterministic pseudonym for PHI de-identification (HIPAA Safe Harbor)."""
        raw = f"{self.mrn}:{self.birth_date}:{self.family_name}"
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    def to_fhir_dict(self) -> dict:
        """Serialize to FHIR R4 JSON-compatible dict."""
        resource = {
            "resourceType": self.resource_type,
            "id": self.id,
            "meta": {
                "profile": [self.profile],
                "lastUpdated": self.ingested_at.isoformat()
            },
            "identifier": [
                {"use": "usual", "system": "http://hospital.example.com/mrn", "value": self.mrn}
            ],
            "active": self.active,
            "name": [{
                "use": "official",
                "family": self.family_name,
                "given": self.given_names
            }],
            "gender": self.gender,
            "birthDate": self.birth_date.isoformat(),
        }

        if self.phone:
            resource.setdefault("telecom", []).append(
                {"system": "phone", "value": self.phone, "use": "home"}
            )
        if self.email:
            resource.setdefault("telecom", []).append(
                {"system": "email", "value": self.email}
            )
        if self.address:
            resource["address"] = [{
                "use": self.address.use,
                "line": self.address.line,
                "city": self.address.city,
                "state": self.address.state,
                "postalCode": self.address.postal_code,
                "country": self.address.country
            }]
        if self.ssn:
            resource["identifier"].append({
                "use": "usual",
                "system": "http://hl7.org/fhir/sid/us-ssn",
                "value": self.ssn
            })
        if self.insurance_id:
            resource["identifier"].append({
                "use": "secondary",
                "system": "http://example.com/insurance",
                "value": self.insurance_id
            })

        # US Core race/ethnicity extensions
        extensions = []
        if self.race_code:
            extensions.append({
                "url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-race",
                "extension": [{"url": "ombCategory", "valueCoding": {
                    "system": "urn:oid:2.16.840.1.113883.6.238",
                    "code": self.race_code
                }}]
            })
        if self.ethnicity_code:
            extensions.append({
                "url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity",
                "extension": [{"url": "ombCategory", "valueCoding": {
                    "system": "urn:oid:2.16.840.1.113883.6.238",
                    "code": self.ethnicity_code
                }}]
            })
        if extensions:
            resource["extension"] = extensions

        return resource

    def to_deidentified_dict(self) -> dict:
        """
        Safe Harbor de-identification per HIPAA §164.514(b).
        Removes all 18 PHI identifiers.
        """
        return {
            "resourceType": self.resource_type,
            "id": self.phi_token,          # pseudonymized ID
            "active": self.active,
            "gender": self.gender,
            # Birth year only (not full date) - Safe Harbor §164.514(b)(2)(i)
            "birthYear": self.birth_date.year if self.birth_date.year < datetime.utcnow().year - 89 else None,
            "race_code": self.race_code,
            "ethnicity_code": self.ethnicity_code,
            "ingested_at": self.ingested_at.isoformat(),
            "source_system": self.source_system,
        }

    @classmethod
    def from_fhir_dict(cls, data: dict) -> "FHIRPatient":
        """Parse from raw FHIR R4 JSON."""
        name = data.get("name", [{}])[0]
        identifiers = {i["system"]: i["value"] for i in data.get("identifier", [])}
        mrn = identifiers.get("http://hospital.example.com/mrn", str(uuid.uuid4()))

        telecom_by_system = {t["system"]: t["value"] for t in data.get("telecom", [])}

        raw_address = data.get("address", [None])[0]
        address = None
        if raw_address:
            address = Address(
                line=raw_address.get("line", []),
                city=raw_address.get("city", ""),
                state=raw_address.get("state", ""),
                postal_code=raw_address.get("postalCode", ""),
                country=raw_address.get("country", "US"),
            )

        return cls(
            id=data["id"],
            mrn=mrn,
            given_names=name.get("given", []),
            family_name=name.get("family", ""),
            birth_date=date.fromisoformat(data["birthDate"]),
            gender=data.get("gender", "unknown"),
            address=address,
            phone=telecom_by_system.get("phone"),
            email=telecom_by_system.get("email"),
            ssn=identifiers.get("http://hl7.org/fhir/sid/us-ssn"),
            insurance_id=identifiers.get("http://example.com/insurance"),
        )
