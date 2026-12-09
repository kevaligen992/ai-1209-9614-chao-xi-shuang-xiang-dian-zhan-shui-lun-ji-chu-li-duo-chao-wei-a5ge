"""Top-level admission alias module.

Canonical implementation lives in :mod:`tidal_turbine_revert.batch_admission`;
this module exposes the same public API for callers that import
``tidal_turbine_revert.admission`` directly.
"""

from .batch_admission.contracts import (  # noqa: F401
    ADMISSION_DECISIONS,
    AdmissionConfig,
    AdmissionPolicy,
    BatchAdmissionReport,
    CandidateItem,
    PhaseAdmissionScope,
    DECISION_ADMITTED,
    DECISION_DEFERRED,
    DECISION_EMPTY,
    DECISION_PARTIAL,
)
from .batch_admission.service import (  # noqa: F401
    AdmissionGate,
    BatchAdmissionGate,
    CandidateQueue,
    admit_batch,
    admit_telemetry_batch,
    assess_batch_admission,
    evaluate_batch_admission,
    run_admission_perf_probe,
)

__all__ = [
    "ADMISSION_DECISIONS",
    "AdmissionConfig",
    "AdmissionPolicy",
    "AdmissionGate",
    "BatchAdmissionGate",
    "BatchAdmissionReport",
    "CandidateItem",
    "CandidateQueue",
    "PhaseAdmissionScope",
    "DECISION_ADMITTED",
    "DECISION_DEFERRED",
    "DECISION_EMPTY",
    "DECISION_PARTIAL",
    "admit_batch",
    "admit_telemetry_batch",
    "assess_batch_admission",
    "evaluate_batch_admission",
    "run_admission_perf_probe",
]
