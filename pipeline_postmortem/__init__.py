# Pipeline Postmortem - Package __init__
# Core package initialization for the Pipeline Postmortem project

__version__ = "0.1.0"
__author__ = "Pipeline Postmortem Team"
__description__ = "Automated forensic autopsy tool for dead data pipelines"

# Import key components for convenience
from pipeline_postmortem.main import main
from pipeline_postmortem.storage.models import (
    DataProfile,
    ColumnProfile,
    NumericStats,
    CategoricalStats,
    DriftFinding,
    AutopsyCase,
    SystemVitals,
)

__all__ = [
    "main",
    "DataProfile",
    "ColumnProfile",
    "NumericStats",
    "CategoricalStats",
    "DriftFinding",
    "AutopsyCase",
    "SystemVitals",
]
