"""Candidate-queue alias package (canonical admission implementation: ``batch_admission``)."""

from tidal_turbine_revert.batch_admission import (  # noqa: F401
    AdmissionConfig,
    AdmissionPolicy,
    BatchAdmissionGate,
    BatchAdmissionReport,
    CandidateItem,
    CandidateQueue,
    DECISION_ADMITTED,
    DECISION_DEFERRED,
    DECISION_EMPTY,
    DECISION_PARTIAL,
    admit_batch,
    evaluate_batch_admission,
)
from tidal_turbine_revert.batch_admission.service import (  # noqa: F401
    AdmissionGate,
    run_admission_perf_probe,
)

__all__ = [
    "AdmissionConfig",
    "AdmissionPolicy",
    "BatchAdmissionGate",
    "BatchAdmissionReport",
    "CandidateItem",
    "CandidateQueue",
    "admit_batch",
    "evaluate_batch_admission",
    "run_admission_perf_probe",
]
