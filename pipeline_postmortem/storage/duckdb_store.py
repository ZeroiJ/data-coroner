# DuckDB storage backend for Pipeline Postmortem
# Handles persistence of autopsy cases, data profiles, and findings

import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

import duckdb
from pydantic import BaseModel

from pipeline_postmortem.storage.models import (
    AutopsyCase,
    DataProfile,
    ColumnProfile,
    DriftFinding,
    DriftReport,
    SystemVitals,
)

class DuckDBStore:
    """DuckDB storage backend for Pipeline Postmortem cases and findings."""
    
    def __init__(self, db_path: Path = Path("~/.local/share/pipeline_postmortem.duckdb")):
        """Initialize the DuckDB store.
        
        Args:
            db_path: Path to the DuckDB database file
        """
        self.db_path = Path(db_path).expanduser()
        
        # Ensure the database directory exists
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Initialize DuckDB connection
        self.conn = duckdb.connect(str(self.db_path))
        
        # Set up database schema
        self._setup_schema()
        
    def _setup_schema(self):
        """Set up the database schema if it doesn't exist."""
        # Create cases table
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS cases (
                case_id VARCHAR PRIMARY KEY,
                pipeline_name VARCHAR,
                time_of_death TIMESTAMP,
                cause_of_death VARCHAR,
                verdict VARCHAR,
                baseline_profile JSON,
                target_profile JSON,
                drift_report JSON,
                system_vitals JSON,
                recommendations JSON,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                report_html_path VARCHAR
            )
        """)
        
        # Create drift_findings table for detailed findings
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS drift_findings (
                finding_id INTEGER PRIMARY KEY AUTOINCREMENT,
                case_id VARCHAR REFERENCES cases(case_id),
                column VARCHAR,
                test_type VARCHAR,
                statistic FLOAT,
                p_value FLOAT,
                drifted BOOLEAN,
                severity VARCHAR,
                description TEXT,
                FOREIGN KEY (case_id) REFERENCES cases(case_id)
            )
        """)
        
        # Create profiles table (detailed column-level information)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS profiles (
                profile_id INTEGER PRIMARY KEY AUTOINCREMENT,
                case_id VARCHAR REFERENCES cases(case_id),
                profile_type VARCHAR,
                pipeline_name VARCHAR,
                run_timestamp TIMESTAMP,
                row_count INTEGER,
                columns JSON,
                total_memory_bytes BIGINT,
                FOREIGN KEY (case_id) REFERENCES cases(case_id)
            )
        """)
        
        # Create indexes for better query performance
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_cases_pipeline_name ON cases(pipeline_name)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_cases_time_of_death ON cases(time_of_death)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_cases_verdict ON cases(verdict)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_findings_case_id ON drift_findings(case_id)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_profiles_case_id ON profiles(case_id)")
        
    def create_case(self, case: AutopsyCase) -> bool:
        """Create a new autopsy case.
        
        Args:
            case: The autopsy case to create
            
        Returns:
            True if case was created, False if it already exists
        """
        try:
            # Check if case already exists
            existing_cases = self.conn.execute(
                "SELECT case_id FROM cases WHERE case_id = ?", [case.case_id]
            ).fetchall()
            
            if existing_cases:
                return False
            
            # Insert case data
            self.conn.execute(
                """
                INSERT INTO cases (
                    case_id, pipeline_name, time_of_death, cause_of_death, verdict,
                    baseline_profile, target_profile, drift_report, system_vitals,
                    recommendations, report_html_path
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    case.case_id,
                    case.pipeline_name,
                    case.time_of_death.isoformat(),
                    case.cause_of_death,
                    case.verdict,
                    case.baseline_profile.json(exclude_none=True),
                    case.target_profile.json(exclude_none=True),
                    self._serialize_drift_report(case.drift_report),
                    case.system_vitals.json(exclude_none=True),
                    json.dumps(case.recommendations),
                    case.report_html_path,
                ]
            )
            
            # Store detailed profiles
            self._store_profile(case.case_id, "baseline", case.baseline_profile)
            self._store_profile(case.case_id, "target", case.target_profile)
            
            # Store findings
            for finding in case.drift_report.numeric_drift_findings:
                self._store_finding(case.case_id, finding)
                
            for finding in case.drift_report.categorical_drift_findings:
                self._store_finding(case.case_id, finding)
                
            for finding in case.drift_report.null_ratio_findings:
                self._store_finding(case.case_id, finding)
                
            for finding in case.drift_report.schema_changes:
                self._store_finding(case.case_id, finding)
                
            if case.drift_report.row_count_delta:
                self._store_finding(case.case_id, case.drift_report.row_count_delta)
            
            return True
            
        except Exception as e:
            self.conn.execute("ROLLBACK")
            raise RuntimeError(f"Failed to create case: {e}")
        
    def _serialize_drift_report(self, report: DriftReport) -> str:
        """Serialize a drift report to JSON string.
        
        Args:
            report: The drift report to serialize
            
        Returns:
            JSON string representation of the drift report
        """
        data = {
            "numeric_drift_findings": [f.dict() for f in report.numeric_drift_findings],
            "categorical_drift_findings": [f.dict() for f in report.categorical_drift_findings],
            "null_ratio_findings": [f.dict() for f in report.null_ratio_findings],
            "schema_changes": report.schema_changes,
            "row_count_delta": report.row_count_delta.dict() if report.row_count_delta else None,
            "overall_verdict": report.overall_verdict,
        }
        return json.dumps(data, indent=2)
        
    def _store_profile(self, case_id: str, profile_type: str, profile: DataProfile):
        """Store a data profile in the database.
        
        Args:
            case_id: The case ID the profile belongs to
            profile_type: Either "baseline" or "target"
            profile: The data profile to store
        """
        self.conn.execute(
            """
            INSERT INTO profiles (
                case_id, profile_type, pipeline_name, run_timestamp,
                row_count, columns, total_memory_bytes
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                case_id,
                profile_type,
                profile.pipeline_name,
                profile.run_timestamp.isoformat(),
                profile.row_count,
                json.dumps([col.dict() for col in profile.columns], indent=2),
                profile.total_memory_bytes,
            ]
        )
        
    def _store_finding(self, case_id: str, finding: DriftFinding):
        """Store a drift finding in the database.
        
        Args:
            case_id: The case ID the finding belongs to
            finding: The drift finding to store
        """
        self.conn.execute(
            """
            INSERT INTO drift_findings (
                case_id, column, test_type, statistic, p_value,
                drifted, severity, description
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                case_id,
                finding.column,
                finding.test_type,
                finding.statistic,
                finding.p_value,
                finding.drifted,
                finding.severity,
                finding.description,
            ]
        )
        
    def get_case(self, case_id: str) -> Optional[AutopsyCase]:
        """Get an autopsy case by its ID.
        
        Args:
            case_id: The case ID to retrieve
            
        Returns:
            The autopsy case, or None if not found
        """
        try:
            # Get case data
            case_result = self.conn.execute(
                "SELECT * FROM cases WHERE case_id = ?", [case_id]
            ).fetchone()
            
            if not case_result:
                return None
            
            # Reconstruct the case from database data
            return self._reconstruct_case(case_result)
            
        except Exception as e:
            raise RuntimeError(f"Failed to get case {case_id}: {e}")
        
    def _reconstruct_case(self, case_data: tuple) -> AutopsyCase:
        """Reconstruct an AutopsyCase from database tuple.
        
        Args:
            case_data: Tuple with case data from database
            
        Returns:
            Reconstructed AutopsyCase
        """
        case_id, pipeline_name, time_of_death, cause_of_death, verdict, \
        baseline_profile_json, target_profile_json, drift_report_json, \
        system_vitals_json, recommendations_json, created_at, report_html_path = case_data
        
        # Parse JSON fields
        baseline_profile = DataProfile.parse_raw(baseline_profile_json)
        target_profile = DataProfile.parse_raw(target_profile_json)
        
        # Parse drift report
        drift_report_data = json.loads(drift_report_json) if drift_report_json else {}
        
        # Create drift report
        drift_report = DriftReport(
            numeric_drift_findings=[DriftFinding(**f) for f in drift_report_data.get("numeric_drift_findings", [])],
            categorical_drift_findings=[DriftFinding(**f) for f in drift_report_data.get("categorical_drift_findings", [])],
            null_ratio_findings=[DriftFinding(**f) for f in drift_report_data.get("null_ratio_findings", [])],
            schema_changes=drift_report_data.get("schema_changes", []),
            row_count_delta=DriftFinding(**drift_report_data.get("row_count_delta", {})) if drift_report_data.get("row_count_delta") else None,
            overall_verdict=drift_report_data.get("overall_verdict", "NORMAL"),
        )
        
        # Parse system vitals
        system_vitals = SystemVitals.parse_raw(system_vitals_json) if system_vitals_json else SystemVitals()
        
        # Parse recommendations
        recommendations = json.loads(recommendations_json) if recommendations_json else []
        
        # Convert time strings to datetime
        time_of_death = datetime.fromisoformat(time_of_death.replace("Z", "+00:00")) if isinstance(time_of_death, str) else time_of_death
        
        return AutopsyCase(
            case_id=case_id,
            pipeline_name=pipeline_name,
            time_of_death=time_of_death,
            cause_of_death=cause_of_death,
            verdict=verdict,
            baseline_profile=baseline_profile,
            target_profile=target_profile,
            drift_report=drift_report,
            system_vitals=system_vitals,
            recommendations=recommendations,
            created_at=created_at,
            report_html_path=report_html_path,
        )
        
    def list_cases(self, limit: int = 50, offset: int = 0, verdict: Optional[str] = None, 
                   pipeline_name: Optional[str] = None, from_date: Optional[datetime] = None,
                   to_date: Optional[datetime] = None) -> List[Dict]:
        """List autopsy cases with pagination and optional filtering.
        
        Args:
            limit: Maximum number of cases to return (default: 50)
            offset: Number of cases to skip (default: 0)
            verdict: Filter by verdict (e.g., "DRIFT_DETECTED")
            pipeline_name: Filter by pipeline name
            from_date: Filter cases from this date (inclusive)
            to_date: Filter cases to this date (inclusive)
            
        Returns:
            List of case metadata dictionaries
        """
        query = "SELECT * FROM cases WHERE 1=1"
        params = []
        
        if verdict:
            query += " AND verdict = ?"
            params.append(verdict)
            
        if pipeline_name:
            query += " AND pipeline_name = ?"
            params.append(pipeline_name)
            
        if from_date:
            query += " AND time_of_death >= ?"
            params.append(from_date.isoformat())
            
        if to_date:
            query += " AND time_of_death <= ?"
            params.append(to_date.isoformat())
            
        query += " ORDER BY time_of_death DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        
        result = self.conn.execute(query, params).fetchall()
        
        cases = []
        for row in result:
            (case_id, pipeline_name, time_of_death, cause_of_death, verdict, 
             baseline_profile, target_profile, drift_report, system_vitals,
             recommendations, created_at, report_html_path) = row
            
            cases.append({
                "case_id": case_id,
                "pipeline_name": pipeline_name,
                "time_of_death": time_of_death,
                "cause_of_death": cause_of_death,
                "verdict": verdict,
                "created_at": created_at,
                "report_html_path": report_html_path,
            })
            
        return cases
        
    def get_statistics(self) -> Dict:
        """Get statistics about stored cases.
        
        Returns:
            Dictionary with statistics about cases
        """
        stats = {}
        
        # Total cases
        total_result = self.conn.execute("SELECT COUNT(*) FROM cases").fetchone()
        stats["total_cases"] = total_result[0] if total_result else 0
        
        # Cases by verdict
        for verdict in ["NORMAL", "DRIFT_DETECTED", "SCHEMA_CHANGED", "NULL_EXPLOSION", "ROW_COLLAPSE"]:
            result = self.conn.execute(
                "SELECT COUNT(*) FROM cases WHERE verdict = ?", [verdict]
            ).fetchone()
            stats[f"cases_by_{verdict.lower()}"] = result[0] if result else 0
            
        # Cases by pipeline
        pipeline_result = self.conn.execute("""
            SELECT pipeline_name, COUNT(*) as count 
            FROM cases 
            GROUP BY pipeline_name 
            ORDER BY count DESC 
            LIMIT 10
        """).fetchall()
        stats["top_pipelines"] = [
            {"pipeline_name": row[0], "case_count": row[1]} 
            for row in pipeline_result
        ]
        
        # Date range
        date_range_result = self.conn.execute("""
            SELECT MIN(time_of_death), MAX(time_of_death) 
            FROM cases
        """).fetchone()
        if date_range_result and date_range_result[0] and date_range_result[1]:
            stats["date_range"] = {
                "earliest": date_range_result[0],
                "latest": date_range_result[1]
            }
        
        # Recent cases (last 24 hours)
        from datetime import datetime, timedelta
        yesterday = datetime.now() - timedelta(hours=24)
        
        recent_result = self.conn.execute(
            "SELECT COUNT(*) FROM cases WHERE time_of_death >= ?", 
            [yesterday.isoformat()]
        ).fetchone()
        stats["recent_cases_last_24h"] = recent_result[0] if recent_result else 0
        
        return stats
        
    def delete_case(self, case_id: str) -> bool:
        """Delete an autopsy case by its ID.
        
        Args:
            case_id: The case ID to delete
            
        Returns:
            True if case was deleted, False if it wasn't found
        """
        # Delete related findings first (foreign key constraint)
        self.conn.execute("DELETE FROM drift_findings WHERE case_id = ?", [case_id])
        
        # Delete related profiles
        self.conn.execute("DELETE FROM profiles WHERE case_id = ?", [case_id])
        
        # Delete the case
        result = self.conn.execute(
            "DELETE FROM cases WHERE case_id = ?", [case_id]
        ).fetchone()
        
        return result and result[0] > 0
        
    def close(self):
        """Close the database connection."""
        self.conn.close()

    def __enter__(self):
        """Context manager entry."""
        return self
        
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()