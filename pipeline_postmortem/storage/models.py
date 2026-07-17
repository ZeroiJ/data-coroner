# Storage models for Pipeline Postmortem
# Pydantic models for data profiles, autopsy cases, and findings

import json
from datetime import datetime
from enum import Enum
from typing import Dict, List, Optional, Tuple

from pydantic import BaseModel, Field, validator

# Core Data Models
class ColumnProfile(BaseModel):
    """Profile of a single column in a dataset."""
    
    name: str = Field(..., description="Column name")
    dtype: str = Field(..., description="Data type (e.g., 'int64', 'float64', 'object')")
    null_count: int = Field(0, description="Number of null values")
    null_ratio: float = Field(0.0, description="Ratio of null values (0.0 to 1.0)")
    numeric_stats: Optional[Dict] = Field(None, description="Numeric column statistics")
    categorical_stats: Optional[Dict] = Field(None, description="Categorical column statistics")

class DataProfile(BaseModel):
    """Profile of a dataset (CSV or Parquet file)."""
    
    pipeline_name: str = Field(..., description="Pipeline name")
    run_timestamp: datetime = Field(..., description="Timestamp when the pipeline run occurred")
    row_count: int = Field(..., description="Number of rows in the dataset")
    columns: List[ColumnProfile] = Field(..., description="Column profiles")
    total_memory_bytes: int = Field(0, description="Total memory usage in bytes")
    
    @validator("null_ratio")
    def validate_null_ratio(cls, v):
        if not 0.0 <= v <= 1.0:
            raise ValueError("null_ratio must be between 0.0 and 1.0")
        return v

class DriftFinding(BaseModel):
    """Statistical drift finding for a column or dataset."""
    
    column: str = Field(..., description="Column name (empty string for row-level findings)")
    test_type: str = Field(..., description="Type of statistical test (e.g., 'ks_test', 'js_divergence')")
    statistic: float = Field(..., description="Test statistic (p-value, divergence, etc.)")
    p_value: Optional[float] = Field(None, description="P-value for hypothesis test")
    drifted: bool = Field(..., description="Whether drift was detected")
    severity: str = Field("low", description="Severity level: low, medium, high, critical")
    description: str = Field(..., description="Human-readable description of the finding")

class DriftReport(BaseModel):
    """Report of statistical drift between two data profiles."""
    
    # Per-column findings
    numeric_drift_findings: List[DriftFinding] = Field(default_factory=list)
    categorical_drift_findings: List[DriftFinding] = Field(default_factory=list)
    null_ratio_findings: List[DriftFinding] = Field(default_factory=list)
    schema_changes: List[Dict] = Field(default_factory=list)
    
    # Row-level findings
    row_count_delta: Optional[DriftFinding] = Field(None)
    
    # Overall verdict
    overall_verdict: str = Field("NORMAL", description="Overall verdict (NORMAL, DRIFT_DETECTED, etc.)")
    
    def add_finding(self, finding: DriftFinding):
        """Add a finding to the appropriate category."""
        if finding.column:
            if finding.test_type in ["ks_test", "numeric_change"]:
                self.numeric_drift_findings.append(finding)
            elif finding.test_type in ["js_divergence", "categorical_change"]:
                self.categorical_drift_findings.append(finding)
            elif finding.test_type == "null_ratio":
                self.null_ratio_findings.append(finding)
        else:
            if finding.description.startswith("Row count change"):
                self.row_count_delta = finding

class SystemVitals(BaseModel):
    """System metrics at the time of pipeline failure."""
    
    oom_killed: bool = Field(False, description="Whether out-of-memory killed occurred")
    disk_usage_percent: float = Field(0.0, description="Disk usage percentage (0.0 to 100.0)")
    memory_available_mb: int = Field(0, description="Available memory in MB")
    kernel_errors: List[str] = Field(default_factory=list, description="Kernel errors around timestamp")
    
    @validator("disk_usage_percent")
    def validate_disk_usage(cls, v):
        if not 0.0 <= v <= 100.0:
            raise ValueError("disk_usage_percent must be between 0.0 and 100.0")
        return v

class AutopsyCase(BaseModel):
    """Complete autopsy case for a failed pipeline."""
    
    case_id: str = Field(..., description="Unique case identifier")
    pipeline_name: str = Field(..., description="Pipeline name")
    time_of_death: datetime = Field(..., description="Time of pipeline failure")
    cause_of_death: str = Field(..., description="Primary cause of failure")
    verdict: str = Field(..., description="Overall verdict (e.g., 'NULL_EXPLOSION')")
    baseline_profile: DataProfile = Field(..., description="Data profile of last successful run")
    target_profile: DataProfile = Field(..., description="Data profile of failed run")
    drift_report: DriftReport = Field(..., description="Statistical drift analysis")
    system_vitals: SystemVitals = Field(..., description="System metrics at failure")
    recommendations: List[str] = Field(default_factory=list, description="Recommended fixes")
    created_at: datetime = Field(default_factory=datetime.now, description="Autopsy creation timestamp")
    report_html_path: Optional[str] = Field(None, description="Path to generated HTML report")

    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
        }

    def to_json(self) -> str:
        """Convert the autopsy case to JSON string."""
        return json.dumps(self.dict(exclude_none=True), indent=2)

    @classmethod
    def from_json(cls, json_str: str) -> "AutopsyCase":
        """Create an autopsy case from JSON string."""
        data = json.loads(json_str)
        
        # Convert datetime fields
        for key, value in data.items():
            if isinstance(value, str) and "T" in value:
                try:
                    data[key] = datetime.fromisoformat(value.replace('Z', '+00:00'))
                except ValueError:
                    pass
        
        return cls(**data)

# Verdict Enum for consistency
class Verdict(str, Enum):
    """Possible verdicts for pipeline failures."""
    
    NORMAL = "NORMAL"
    DRIFT_DETECTED = "DRIFT_DETECTED"
    SCHEMA_CHANGED = "SCHEMA_CHANGED"
    NULL_EXPLOSION = "NULL_EXPLOSION"
    ROW_COLLAPSE = "ROW_COLLAPSE"

    @classmethod
    def get_verdict_from_findings(cls, drift_report: DriftReport, target_profile: DataProfile) -> str:
        """Determine overall verdict based on drift findings and target profile."""
        if drift_report.row_count_delta and drift_report.row_count_delta.drifted:
            return cls.ROW_COLLAPSE.value
        
        for finding in drift_report.null_ratio_findings:
            if finding.drifted and finding.statistic > 20.0:
                return cls.NULL_EXPLOSION.value
        
        has_schema_change = any(
            finding.test_type == "schema_change" and finding.drifted 
            for finding in drift_report.numeric_drift_findings + drift_report.categorical_drift_findings
        )
        if has_schema_change:
            return cls.SCHEMA_CHANGED.value
        
        has_drift = (
            any(finding.drifted for finding in drift_report.numeric_drift_findings) or
            any(finding.drifted for finding in drift_report.categorical_drift_findings)
        )
        
        return cls.DRIFT_DETECTED.value if has_drift else cls.NORMAL.value
