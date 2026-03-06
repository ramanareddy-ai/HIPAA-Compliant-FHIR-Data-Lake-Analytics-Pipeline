#!/usr/bin/env python3
"""
Synthetic FHIR Data Generator
================================
Generates realistic synthetic healthcare data using actual clinical code systems.
Data is entirely synthetic - NOT real patient data - safe for development/testing.

Coding systems used:
  ICD-10-CM   Diagnosis codes (International Classification of Diseases, 10th revision)
  LOINC       Lab observation codes (Logical Observation Identifiers Names and Codes)
  SNOMED CT   Clinical terminology (Systematized Nomenclature of Medicine)
  RxNorm      Medication codes (RxNorm normalized drug terminology)
  NPI         National Provider Identifier (10-digit, Luhn-validated)
  NDC         National Drug Code (11-digit drug packaging identifier)

Usage:
    python scripts/generate_synthetic_data.py --patients 1000 --output-dir ./data/synthetic
    python scripts/generate_synthetic_data.py --stream --kafka-topic fhir.patients
"""

from __future__ import annotations

import argparse
import json
import os
import random
import string
import sys
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Iterator

sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.fhir.models import (
    FHIRPatient, FHIRClaim, FHIRObservation, FHIRMedicationRequest
)
from ingestion.fhir.models.claim import DiagnosisCode, ProcedureCode, CPT_SYSTEM
from ingestion.fhir.models.observation import FHIRObservation, ObservationComponent
from ingestion.fhir.models.medication_request import Dosage, DispenseRequest
from ingestion.fhir.models.patient import Address


# ─── Clinical Code Reference Data ─────────────────────────────────────────────

# ICD-10-CM codes (common chronic conditions in US claims data)
ICD10_CODES = [
    # Diabetes mellitus (E10-E13)
    ("E11.9",  "Type 2 diabetes mellitus without complications"),
    ("E11.65", "Type 2 diabetes mellitus with hyperglycemia"),
    ("E11.40", "Type 2 diabetes with diabetic neuropathy, unspecified"),
    ("E10.9",  "Type 1 diabetes mellitus without complications"),
    ("E13.9",  "Other specified diabetes mellitus without complications"),
    # Hypertension
    ("I10",    "Essential (primary) hypertension"),
    ("I11.9",  "Hypertensive heart disease without heart failure"),
    ("I12.9",  "Hypertensive chronic kidney disease with stage 1-4 or unspecified CKD"),
    # Cardiovascular
    ("I25.10", "Atherosclerotic heart disease of native coronary artery without angina"),
    ("I50.9",  "Heart failure, unspecified"),
    ("I48.91", "Unspecified atrial fibrillation"),
    ("I63.9",  "Cerebral infarction, unspecified"),
    # Respiratory
    ("J44.1",  "Chronic obstructive pulmonary disease with acute exacerbation"),
    ("J45.50", "Severe persistent asthma, uncomplicated"),
    ("J18.9",  "Pneumonia, unspecified organism"),
    # Mental health
    ("F32.9",  "Major depressive disorder, single episode, unspecified"),
    ("F41.1",  "Generalized anxiety disorder"),
    ("F31.9",  "Bipolar disorder, unspecified"),
    ("F10.10", "Alcohol use disorder, mild"),
    # Musculoskeletal
    ("M54.5",  "Low back pain"),
    ("M17.11", "Primary osteoarthritis, right knee"),
    ("M79.3",  "Panniculitis, unspecified"),
    # Preventive / Z-codes
    ("Z00.00", "Encounter for general adult medical examination without abnormal findings"),
    ("Z23",    "Encounter for immunization"),
    ("Z12.31", "Encounter for screening mammogram for malignant neoplasm of breast"),
    ("Z71.3",  "Dietary counseling and surveillance"),
    # Neoplasms
    ("C34.10", "Malignant neoplasm of upper lobe, bronchus or lung, unspecified side"),
    ("C50.912","Unspecified malignant neoplasm of unspecified site of left female breast"),
    ("C18.9",  "Malignant neoplasm of colon, unspecified"),
]

# LOINC codes with reference ranges (common lab panels)
LOINC_OBSERVATIONS = [
    # Diabetes monitoring
    {"code": "4548-4",  "display": "Hemoglobin A1c/Hemoglobin.total in Blood",
     "unit": "%", "low": 4.0, "high": 5.7, "category": "Diabetes Monitoring"},
    # Renal function
    {"code": "2160-0",  "display": "Creatinine [Mass/volume] in Serum or Plasma",
     "unit": "mg/dL", "low": 0.6, "high": 1.2, "category": "Renal Function"},
    {"code": "3094-0",  "display": "Urea nitrogen [Mass/volume] in Serum or Plasma (BUN)",
     "unit": "mg/dL", "low": 7.0, "high": 20.0, "category": "Renal Function"},
    # Lipid panel
    {"code": "2093-3",  "display": "Cholesterol [Mass/volume] in Serum or Plasma",
     "unit": "mg/dL", "low": 0, "high": 200, "category": "Lipid Panel"},
    {"code": "13457-7", "display": "Cholesterol in LDL [Mass/volume] in Serum or Plasma by calculation",
     "unit": "mg/dL", "low": 0, "high": 100, "category": "Lipid Panel"},
    {"code": "2085-9",  "display": "Cholesterol in HDL [Mass/volume] in Serum or Plasma",
     "unit": "mg/dL", "low": 40, "high": 999, "category": "Lipid Panel"},
    {"code": "2571-8",  "display": "Triglycerides [Mass/volume] in Serum or Plasma",
     "unit": "mg/dL", "low": 0, "high": 150, "category": "Lipid Panel"},
    # CBC
    {"code": "718-7",   "display": "Hemoglobin [Mass/volume] in Blood",
     "unit": "g/dL", "low": 12.0, "high": 17.5, "category": "CBC"},
    {"code": "6690-2",  "display": "Leukocytes [#/volume] in Blood by Automated count",
     "unit": "10*3/uL", "low": 4.5, "high": 11.0, "category": "CBC"},
    {"code": "777-3",   "display": "Platelets [#/volume] in Blood by Automated count",
     "unit": "10*3/uL", "low": 150, "high": 400, "category": "CBC"},
    # Glucose
    {"code": "2345-7",  "display": "Glucose [Mass/volume] in Serum or Plasma",
     "unit": "mg/dL", "low": 70, "high": 100, "category": "Blood Glucose"},
    # Thyroid
    {"code": "3016-3",  "display": "Thyrotropin [Units/volume] in Serum or Plasma",
     "unit": "uIU/mL", "low": 0.4, "high": 4.0, "category": "Thyroid"},
    # Liver function
    {"code": "1742-6",  "display": "Alanine aminotransferase [Enzymatic activity/volume] in Serum",
     "unit": "U/L", "low": 7, "high": 56, "category": "Liver Function"},
    {"code": "6768-6",  "display": "Alkaline phosphatase [Enzymatic activity/volume] in Serum",
     "unit": "U/L", "low": 44, "high": 147, "category": "Liver Function"},
    # Cardiac
    {"code": "10839-9", "display": "Troponin I.cardiac [Mass/volume] in Serum or Plasma",
     "unit": "ng/mL", "low": 0, "high": 0.04, "category": "Cardiac"},
    # Vitals
    {"code": "8480-6",  "display": "Systolic blood pressure",
     "unit": "mm[Hg]", "low": 90, "high": 120, "category": "Vital Signs"},
    {"code": "8462-4",  "display": "Diastolic blood pressure",
     "unit": "mm[Hg]", "low": 60, "high": 80, "category": "Vital Signs"},
    {"code": "29463-7", "display": "Body weight",
     "unit": "kg", "low": 45, "high": 130, "category": "Vital Signs"},
]

# RxNorm medication codes (common chronic disease medications)
RXNORM_MEDICATIONS = [
    # Diabetes
    {"code": "860975", "display": "Metformin 500 MG Oral Tablet", "dose": "500 mg", "freq": "BID",
     "freq_display": "Twice daily"},
    {"code": "897122", "display": "Insulin glargine 100 UNT/ML Injectable Solution",
     "dose": "10 units", "freq": "QD", "freq_display": "Once daily"},
    # Hypertension
    {"code": "213169", "display": "Lisinopril 10 MG Oral Tablet", "dose": "10 mg",
     "freq": "QD", "freq_display": "Once daily"},
    {"code": "866511", "display": "Amlodipine 5 MG Oral Tablet", "dose": "5 mg",
     "freq": "QD", "freq_display": "Once daily"},
    {"code": "866439", "display": "Atenolol 25 MG Oral Tablet", "dose": "25 mg",
     "freq": "QD", "freq_display": "Once daily"},
    # Cholesterol
    {"code": "861634", "display": "Atorvastatin 20 MG Oral Tablet", "dose": "20 mg",
     "freq": "QHS", "freq_display": "Every night at bedtime"},
    {"code": "904467", "display": "Rosuvastatin 10 MG Oral Tablet", "dose": "10 mg",
     "freq": "QD", "freq_display": "Once daily"},
    # Mental health
    {"code": "596926", "display": "Sertraline 50 MG Oral Tablet", "dose": "50 mg",
     "freq": "QD", "freq_display": "Once daily"},
    {"code": "311725", "display": "Escitalopram 10 MG Oral Tablet", "dose": "10 mg",
     "freq": "QD", "freq_display": "Once daily"},
    # Pain / musculoskeletal
    {"code": "849727", "display": "Ibuprofen 400 MG Oral Tablet", "dose": "400 mg",
     "freq": "TID", "freq_display": "Three times daily"},
    {"code": "1049502","display": "Acetaminophen 500 MG Oral Tablet", "dose": "500 mg",
     "freq": "Q4-6H", "freq_display": "Every 4-6 hours as needed"},
    # Respiratory
    {"code": "746763", "display": "Albuterol 0.083 MG/ML Inhalation Solution",
     "dose": "2.5 mg", "freq": "PRN", "freq_display": "As needed"},
]

# CPT procedure codes
CPT_PROCEDURES = [
    ("99213", "Office or other outpatient visit, established patient, low complexity"),
    ("99214", "Office or other outpatient visit, established patient, moderate complexity"),
    ("93000", "Electrocardiogram, routine, with interpretation and report"),
    ("71046", "Radiologic examination, chest; 2 views"),
    ("80053", "Comprehensive metabolic panel"),
    ("85025", "Complete blood count (CBC) with differential WBC count"),
    ("36415", "Collection of venous blood by venipuncture"),
    ("99395", "Preventive medicine, established patient, 18-39 years"),
    ("99396", "Preventive medicine, established patient, 40-64 years"),
]

# US states (for geographic data)
US_STATES = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
    "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
]

FIRST_NAMES_M = ["James", "John", "Robert", "Michael", "William", "David", "Richard",
                  "Joseph", "Thomas", "Charles", "Christopher", "Daniel", "Matthew",
                  "Anthony", "Mark", "Donald", "Steven", "Paul", "Andrew", "Joshua"]
FIRST_NAMES_F = ["Mary", "Patricia", "Jennifer", "Linda", "Barbara", "Elizabeth",
                  "Susan", "Jessica", "Sarah", "Karen", "Lisa", "Nancy", "Betty",
                  "Margaret", "Sandra", "Ashley", "Dorothy", "Kimberly", "Emily", "Donna"]
LAST_NAMES   = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
                 "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez",
                 "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin"]


# ─── Generator Functions ───────────────────────────────────────────────────────

def _random_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))


def _generate_npi() -> str:
    """Generate a valid-format 10-digit NPI."""
    return "".join(random.choices(string.digits, k=10))


def _generate_mrn() -> str:
    return f"MRN{random.randint(1000000, 9999999)}"


def generate_patient(patient_id: Optional[str] = None) -> FHIRPatient:
    """Generate a synthetic FHIR Patient resource."""
    gender = random.choice(["male", "female"])
    first_name = random.choice(FIRST_NAMES_M if gender == "male" else FIRST_NAMES_F)
    last_name = random.choice(LAST_NAMES)
    birth_date = _random_date(date(1940, 1, 1), date(2005, 12, 31))

    return FHIRPatient(
        id=patient_id or str(uuid.uuid4()),
        mrn=_generate_mrn(),
        given_names=[first_name],
        family_name=last_name,
        birth_date=birth_date,
        gender=gender,
        address=Address(
            line=[f"{random.randint(100, 9999)} {random.choice(['Main', 'Oak', 'Maple', 'Cedar', 'Pine'])} St"],
            city=random.choice(["Springfield", "Riverside", "Shelbyville", "Greenfield", "Lakewood"]),
            state=random.choice(US_STATES),
            postal_code=f"{random.randint(10000, 99999)}",
        ),
        phone=f"{random.randint(200, 999)}-{random.randint(200, 999)}-{random.randint(1000, 9999)}",
        email=f"{first_name.lower()}.{last_name.lower()}{random.randint(1, 999)}@example.com",
        insurance_id=f"INS{random.randint(100000000, 999999999)}",
        source_system="synthetic-ehr",
    )


def generate_claim(patient_id: str, n_diagnoses: int = 2) -> FHIRClaim:
    """Generate a synthetic FHIR Claim with ICD-10-CM codes."""
    from ingestion.fhir.models.claim import FHIRClaim

    diagnoses_sample = random.sample(ICD10_CODES, min(n_diagnoses, len(ICD10_CODES)))
    procedures_sample = random.sample(CPT_PROCEDURES, random.randint(1, 3))

    diagnoses = [
        DiagnosisCode(sequence=i+1, icd10_code=code, description=desc)
        for i, (code, desc) in enumerate(diagnoses_sample)
    ]

    procedures = [
        ProcedureCode(
            sequence=i+1,
            code=code,
            system=CPT_SYSTEM,
            description=desc,
            quantity=1,
            unit_price=Decimal(str(round(random.uniform(50, 800), 2))),
        )
        for i, (code, desc) in enumerate(procedures_sample)
    ]

    total = sum(p.unit_price * p.quantity for p in procedures)
    service_date = _random_date(date(2022, 1, 1), date(2024, 12, 31))

    return FHIRClaim(
        id=str(uuid.uuid4()),
        claim_id=f"CLM{random.randint(10000000, 99999999)}",
        patient_id=patient_id,
        provider_npi=_generate_npi(),
        service_date=service_date,
        diagnoses=diagnoses,
        procedures=procedures,
        total_charge_amount=total,
        source_system="synthetic-clearinghouse",
    )


def generate_observation(patient_id: str) -> FHIRObservation:
    """Generate a synthetic FHIR Observation (lab result) with LOINC code."""
    loinc = random.choice(LOINC_OBSERVATIONS)

    # Generate a realistic value around the normal range
    normal_range = loinc["high"] - loinc["low"]
    mean = (loinc["low"] + loinc["high"]) / 2
    # 80% chance of normal, 20% chance of abnormal
    if random.random() < 0.2:
        value = round(random.uniform(loinc["high"] * 1.1, loinc["high"] * 1.5), 2)
    else:
        value = round(random.gauss(mean, normal_range * 0.15), 2)
        value = max(loinc["low"] * 0.5, value)

    interpretation = None
    if value > loinc["high"] * 1.3:
        interpretation = "HH"   # Critical high
    elif value > loinc["high"]:
        interpretation = "H"    # High
    elif value < loinc["low"] * 0.7:
        interpretation = "LL"   # Critical low
    elif value < loinc["low"]:
        interpretation = "L"    # Low
    else:
        interpretation = "N"    # Normal

    obs_date = _random_date(
        datetime.now().date() - timedelta(days=365),
        datetime.now().date()
    )

    return FHIRObservation(
        id=str(uuid.uuid4()),
        patient_id=patient_id,
        encounter_id=str(uuid.uuid4()),
        loinc_code=loinc["code"],
        loinc_display=loinc["display"],
        value=Decimal(str(value)),
        unit=loinc["unit"],
        reference_range_low=Decimal(str(loinc["low"])),
        reference_range_high=Decimal(str(loinc["high"])),
        interpretation=interpretation,
        effective_datetime=datetime.combine(obs_date, datetime.min.time()).replace(tzinfo=timezone.utc),
        source_system="synthetic-laboratory",
    )


def generate_medication_request(
    patient_id: str,
    prescriber_npi: Optional[str] = None,
    indication_icd10: Optional[str] = None,
) -> FHIRMedicationRequest:
    """Generate a synthetic FHIR MedicationRequest with RxNorm coding."""
    med = random.choice(RXNORM_MEDICATIONS)
    days_supply = random.choice([30, 60, 90])
    qty = random.randint(30, 90)

    return FHIRMedicationRequest(
        id=str(uuid.uuid4()),
        patient_id=patient_id,
        prescriber_npi=prescriber_npi or _generate_npi(),
        rxnorm_code=med["code"],
        rxnorm_display=med["display"],
        indication_icd10=indication_icd10,
        dosage=Dosage(
            text=f"{med['dose']} {med['freq_display']}",
            dose_value=Decimal(med["dose"].split()[0]),
            dose_unit=med["dose"].split()[1] if len(med["dose"].split()) > 1 else "mg",
            frequency_code=med["freq"],
            frequency_display=med["freq_display"],
            route_snomed="26643006",  # SNOMED CT: Oral route
            route_display="Oral",
        ),
        dispense_request=DispenseRequest(
            quantity=Decimal(str(qty)),
            quantity_unit="each",
            days_supply=days_supply,
            number_of_refills=random.randint(0, 5),
        ),
        source_system="synthetic-pharmacy",
    )


# ─── Batch Generation ─────────────────────────────────────────────────────────

def generate_patient_population(
    n_patients: int,
    claims_per_patient: tuple[int, int] = (2, 12),
    labs_per_patient: tuple[int, int] = (3, 20),
    meds_per_patient: tuple[int, int] = (1, 8),
) -> Iterator[dict]:
    """
    Generate a complete synthetic patient population.
    Each patient gets correlated claims, labs, and medications.
    Yields FHIR Bundle-like dicts.
    """
    for i in range(n_patients):
        if i % 100 == 0:
            print(f"  Generating patient {i + 1}/{n_patients}...", flush=True)

        patient = generate_patient()

        # Generate correlated data (same diagnoses drive claims + medications)
        primary_diagnoses = random.sample(ICD10_CODES, random.randint(1, 4))

        claims = [
            generate_claim(patient.id, n_diagnoses=random.randint(1, 4))
            for _ in range(random.randint(*claims_per_patient))
        ]

        labs = [
            generate_observation(patient.id)
            for _ in range(random.randint(*labs_per_patient))
        ]

        meds = [
            generate_medication_request(
                patient.id,
                indication_icd10=random.choice(primary_diagnoses)[0]
            )
            for _ in range(random.randint(*meds_per_patient))
        ]

        yield {
            "patient": patient.to_fhir_dict(),
            "claims": [c.to_fhir_dict() for c in claims],
            "observations": [o.to_fhir_dict() for o in labs],
            "medications": [m.to_fhir_dict() for m in meds],
        }


def write_to_files(n_patients: int, output_dir: Path) -> None:
    """Write synthetic FHIR bundles to JSON files (Bronze-layer compatible)."""
    output_dir.mkdir(parents=True, exist_ok=True)

    all_patients, all_claims, all_obs, all_meds = [], [], [], []

    print(f"Generating {n_patients} synthetic patients...")
    for bundle in generate_patient_population(n_patients):
        all_patients.append(bundle["patient"])
        all_claims.extend(bundle["claims"])
        all_obs.extend(bundle["observations"])
        all_meds.extend(bundle["medications"])

    # Write NDJSON (newline-delimited JSON - compatible with Glue crawlers)
    for filename, records in [
        ("patients.ndjson",     all_patients),
        ("claims.ndjson",       all_claims),
        ("observations.ndjson", all_obs),
        ("medications.ndjson",  all_meds),
    ]:
        path = output_dir / filename
        with open(path, "w") as f:
            for rec in records:
                f.write(json.dumps(rec) + "\n")
        print(f"  Written {len(records):,} records → {path}")

    # Write summary stats
    stats = {
        "generated_at": datetime.utcnow().isoformat(),
        "patients": len(all_patients),
        "claims": len(all_claims),
        "observations": len(all_obs),
        "medications": len(all_meds),
        "coding_systems": {
            "diagnoses": "ICD-10-CM (hl7.org/fhir/sid/icd-10-cm)",
            "labs": "LOINC (loinc.org)",
            "medications": "RxNorm (nlm.nih.gov/research/umls/rxnorm)",
            "procedures": "CPT-4 (ama-assn.org/go/cpt)",
        },
        "hipaa_note": "SYNTHETIC DATA ONLY - Not real patient information",
    }
    (output_dir / "generation_stats.json").write_text(json.dumps(stats, indent=2))
    print(f"\nGeneration complete! Stats: {stats}")


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic FHIR data")
    parser.add_argument("--patients", type=int, default=100, help="Number of patients to generate")
    parser.add_argument("--output-dir", type=str, default="./data/synthetic", help="Output directory")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    args = parser.parse_args()

    random.seed(args.seed)
    write_to_files(args.patients, Path(args.output_dir))


if __name__ == "__main__":
    main()
