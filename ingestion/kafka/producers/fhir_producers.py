"""
FHIR-specific Kafka producers for claims, lab results, and pharmacy feeds.
Each producer writes to a dedicated topic partitioned by patient_id for ordering.
"""

from __future__ import annotations

import logging
import os

from .base_producer import HIPAAKafkaProducer, ProducerConfig
from ingestion.fhir.models import FHIRPatient, FHIRClaim, FHIRObservation, FHIRMedicationRequest

logger = logging.getLogger(__name__)


def _make_config(topic_env: str, topic_default: str) -> ProducerConfig:
    return ProducerConfig(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        topic=os.getenv(topic_env, topic_default),
        aws_region=os.getenv("AWS_REGION", "us-east-1"),
        kms_key_arn=os.getenv("KMS_PHI_KEY_ARN"),
        sasl_username=os.getenv("KAFKA_SASL_USERNAME"),
        sasl_password=os.getenv("KAFKA_SASL_PASSWORD"),
    )


class PatientProducer(HIPAAKafkaProducer):
    """
    Produces FHIR Patient resources to fhir.patients topic.
    Triggered on new patient registration or demographic updates.
    """

    def __init__(self):
        super().__init__(_make_config("KAFKA_TOPIC_PATIENTS", "fhir.patients"))

    def produce_resource(self, patient: FHIRPatient) -> None:
        payload = patient.to_fhir_dict()
        self.produce(
            payload=payload,
            resource_type="Patient",
            key=patient.id,                     # partition by patient ID
            headers={
                "mrn-token": patient.phi_token,  # pseudonymized for routing
                "source": patient.source_system,
            },
        )
        logger.info("PATIENT_PRODUCED patient_id=%s phi_token=%s", patient.id, patient.phi_token)


class ClaimsProducer(HIPAAKafkaProducer):
    """
    Produces FHIR Claim resources to fhir.claims topic.
    Integrates with clearinghouse EDI 837 → FHIR pipeline.
    """

    def __init__(self):
        super().__init__(_make_config("KAFKA_TOPIC_CLAIMS", "fhir.claims"))

    def produce_resource(self, claim: FHIRClaim) -> None:
        payload = claim.to_fhir_dict()
        self.produce(
            payload=payload,
            resource_type="Claim",
            key=claim.patient_id,               # co-locate by patient for ordering
            headers={
                "claim-id": claim.claim_id,
                "claim-type": claim.claim_type,
                "primary-icd10": claim.primary_icd10 or "unknown",
                "source": claim.source_system,
            },
        )
        logger.info(
            "CLAIM_PRODUCED claim_id=%s patient_id=%s icd10=%s amount=%s",
            claim.claim_id, claim.patient_id, claim.primary_icd10, claim.total_charge_amount
        )


class LabResultProducer(HIPAAKafkaProducer):
    """
    Produces FHIR Observation (lab result) resources to fhir.observations topic.
    Handles critical value alerting via headers for downstream consumers.
    """

    def __init__(self):
        super().__init__(_make_config("KAFKA_TOPIC_LABS", "fhir.observations"))

    def produce_resource(self, observation: FHIRObservation) -> None:
        payload = observation.to_fhir_dict()
        self.produce(
            payload=payload,
            resource_type="Observation",
            key=observation.patient_id,
            headers={
                "loinc-code": observation.loinc_code,
                "abnormal": str(observation.is_abnormal).lower(),
                "interpretation": observation.interpretation or "N",
                "source": observation.source_system,
            },
        )
        if observation.is_abnormal:
            logger.warning(
                "CRITICAL_LAB_RESULT patient_id=%s loinc=%s value=%s interpretation=%s",
                observation.patient_id, observation.loinc_code,
                observation.value, observation.interpretation
            )


class PharmacyProducer(HIPAAKafkaProducer):
    """
    Produces FHIR MedicationRequest resources to fhir.medications topic.
    Integrates with pharmacy dispensing system for fill/refill events.
    """

    def __init__(self):
        super().__init__(_make_config("KAFKA_TOPIC_PHARMACY", "fhir.medications"))

    def produce_resource(self, med_request: FHIRMedicationRequest) -> None:
        payload = med_request.to_fhir_dict()
        self.produce(
            payload=payload,
            resource_type="MedicationRequest",
            key=med_request.patient_id,
            headers={
                "rxnorm": med_request.rxnorm_code,
                "status": med_request.status,
                "intent": med_request.intent,
                "source": med_request.source_system,
            },
        )
        logger.info(
            "MEDICATION_PRODUCED patient_id=%s rxnorm=%s drug=%s",
            med_request.patient_id, med_request.rxnorm_code, med_request.rxnorm_display
        )
