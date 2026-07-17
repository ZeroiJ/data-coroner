# Event triggers for Pipeline Postmortem
# Parse pipeline event files and detect failure conditions

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict

from pipeline_postmortem.storage.models import AutopsyCase, DataProfile, DriftReport, SystemVitals

class EventParser:
    """Parser for pipeline event files (.evt format)."""
    
    # Expected event file format
    EXPECTED_FIELDS = {
        'pipeline_name': str,
        'status': str,
        'timestamp': str,
        'error': str,
        'input_data_path': str,
        'output_data_path': str,
        'last_successful_output': str,
    }
    
    # Supported pipeline status values
    SUPPORTED_STATUSES = {'success', 'failed'}
    
    def __init__(self, data_dir: Path = Path.home() / ".local" / "share" / "pipeline_postmortem"):
        """Initialize the event parser.
        
        Args:
            data_dir: Data directory for loading event files
        """
        self.data_dir = Path(data_dir).expanduser()
        
    def parse_event_file(self, event_path: Path) -> Dict[str, Any]:
        """Parse a pipeline event file (.evt format).
        
        Args:
            event_path: Path to the event file
            
        Returns:
            Parsed event data as a dictionary
            
        Raises:
            json.JSONDecodeError: If the file is not valid JSON
            ValueError: If the event data is invalid
        """
        # Read the event file
        with open(event_path, 'r') as f:
            event_data = json.load(f)
        
        # Validate the event data
        self._validate_event_data(event_data, event_path)
        
        # Convert timestamp to datetime object
        if 'timestamp' in event_data:
            try:
                # Handle ISO format with timezone (e.g., "2026-07-18T02:34:12Z")
                if event_data['timestamp'].endswith('Z'):
                    event_data['timestamp'] = datetime.fromisoformat(
                        event_data['timestamp'].replace('Z', '+00:00')
                    )
                else:
                    event_data['timestamp'] = datetime.fromisoformat(event_data['timestamp'])
            except ValueError:
                # If timestamp parsing fails, create a datetime from file modification time
                event_data['timestamp'] = datetime.fromtimestamp(event_path.stat().st_mtime)
        
        # Extract system metrics if present
        if 'system_metrics' not in event_data:
            event_data['system_metrics'] = self._extract_default_system_metrics(event_data.get('timestamp'))
        
        return event_data
        
    def _validate_event_data(self, event_data: Dict[str, Any], event_path: Path):
        """Validate the parsed event data.
        
        Args:
            event_data: Parsed event data
            event_path: Path to the event file
            
        Raises:
            ValueError: If event data is invalid
        """
        # Check for required fields
        if not isinstance(event_data, dict):
            raise ValueError(f"Event file {event_path} does not contain a JSON object")
        
        # Check required fields
        required_fields = ['pipeline_name', 'status']
        missing_fields = [field for field in required_fields if field not in event_data]
        if missing_fields:
            raise ValueError(
                f"Event file {event_path} is missing required fields: {', '.join(missing_fields)}"
            )
        
        # Validate pipeline_name
        if not isinstance(event_data['pipeline_name'], str) or not event_data['pipeline_name'].strip():
            raise ValueError(f"Event file {event_path} has invalid pipeline_name")
        
        # Validate status
        if not isinstance(event_data['status'], str) or event_data['status'].lower() not in self.SUPPORTED_STATUSES:
            raise ValueError(
                f"Event file {event_path} has invalid status: {event_data.get('status')}. "
                f"Must be one of: {', '.join(self.SUPPORTED_STATUSES)}"
            )
        
        # Validate timestamp if present
        if 'timestamp' in event_data:
            timestamp = event_data['timestamp']
            if not isinstance(timestamp, str):
                raise ValueError(f"Event file {event_path} has invalid timestamp type")
        
    def _extract_default_system_metrics(self, timestamp: datetime = None) -> Dict[str, Any]:
        """Extract default system metrics for events that don't include them.
        
        Args:
            timestamp: Timestamp for which to extract system metrics
            
        Returns:
            Dictionary of system metrics
        """
        # Import here to avoid circular imports
        from pipeline_postmortem.autopsy.system_vitals import get_system_vitals
        
        return get_system_vitals(timestamp)
class FailureDetector:
    """Detector for pipeline failures from event data."""
    
    def __init__(self):
        """Initialize the failure detector."""
        pass
        
    def is_pipeline_failure(self, event_data: Dict[str, Any]) -> bool:
        """Check if the pipeline event indicates a failure.
        
        Args:
            event_data: Parsed event data
            
        Returns:
            True if the pipeline failed, False otherwise
        """
        return event_data.get('status', '').lower() == 'failed'
        
    def is_success(self, event_data: Dict[str, Any]) -> bool:
        """Check if the pipeline event indicates success.
        
        Args:
            event_data: Parsed event data
            
        Returns:
            True if the pipeline succeeded, False otherwise
        """
        return event_data.get('status', '').lower() == 'success'
        
    def get_failure_info(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Extract failure information from an event.
        
        Args:
            event_data: Parsed event data
            
        Returns:
            Dictionary with failure information
        """
        return {
            'pipeline_name': event_data.get('pipeline_name'),
            'status': event_data.get('status'),
            'error': event_data.get('error', 'Unknown error'),
            'timestamp': event_data.get('timestamp'),
            'is_failure': self.is_pipeline_failure(event_data),
        }
        
    def validate_event_paths(self, event_data: Dict[str, Any]) -> bool:
        """Validate that event paths exist.
        
        Args:
            event_data: Parsed event data
            
        Returns:
            True if all paths are valid, False otherwise
        """
        path_fields = [
            'input_data_path',
            'output_data_path',
            'last_successful_output',
        ]
        
        # Check if all required paths are present
        for field in path_fields:
            if field not in event_data or not event_data[field]:
                return False
        
        # Check if paths exist (optional, can be slow for large directories)
        for field in path_fields:
            path = Path(event_data[field])
            if not path.exists():
                return False
        
        return True
class EventProcessor:
    """Processor for pipeline events with comprehensive validation."""
    
    def __init__(self, data_dir: Path = Path.home() / ".local" / "share" / "pipeline_postmortem"):
        """Initialize the event processor.
        
        Args:
            data_dir: Data directory for loading event files
        """
        self.parser = EventParser(data_dir)
        self.detector = FailureDetector()
        
    def process_event_file(self, event_path: Path) -> Dict[str, Any]:
        """Process a pipeline event file.
        
        Args:
            event_path: Path to the event file
            
        Returns:
            Processed event data
            
        Raises:
            ValueError: If event data is invalid
            json.JSONDecodeError: If event file is not valid JSON
        """
        # Parse the event file
        event_data = self.parser.parse_event_file(event_path)
        
        # Validate the event
        self._validate_event(event_data, event_path)
        
        # Add processing metadata
        event_data['processed_at'] = datetime.now()
        event_data['processed_by'] = 'pipeline_postmortem'
        
        return event_data
        
    def _validate_event(self, event_data: Dict[str, Any], event_path: Path):
        """Validate the event data.
        
        Args:
            event_data: Parsed event data
            event_path: Path to the event file
            
        Raises:
            ValueError: If event data is invalid
        """
        # Check if event represents a failure
        if not self.detector.is_pipeline_failure(event_data):
            # Success events don't need as much validation
            return
        
        # For failure events, validate required fields
        failure_validators = [
            ('pipeline_name', str, "Pipeline name"),
            ('status', str, "Status"),
            ('timestamp', (str, datetime), "Timestamp"),
            ('input_data_path', str, "Input data path"),
            ('output_data_path', str, "Output data path"),
            ('last_successful_output', str, "Last successful output path"),
        ]
        
        for field, expected_type, description in failure_validators:
            if field not in event_data:
                raise ValueError(f"Failure event {event_path} missing required field: {description}")
            
            value = event_data[field]
            if expected_type is str and not isinstance(value, str):
                raise ValueError(f"Failure event {event_path} has invalid {description}: expected string, got {type(value).__name__}")
            
            if expected_type == datetime and not isinstance(value, datetime):
                # Convert string to datetime if needed
                if isinstance(value, str):
                    try:
                        if value.endswith('Z'):
                            event_data[field] = datetime.fromisoformat(value.replace('Z', '+00:00'))
                        else:
                            event_data[field] = datetime.fromisoformat(value)
                    except ValueError:
                        raise ValueError(f"Failure event {event_path} has invalid timestamp format")
    
    def extract_autopsy_info(self, event_data: Dict[str, Any], case_id: str = None) -> Dict[str, Any]:
        """Extract autopsy information from an event.
        
        Args:
            event_data: Processed event data
            case_id: Optional case ID
            
        Returns:
            Dictionary with autopsy information
        """
        case_id = case_id or f"PL-{int(datetime.now().timestamp()) % 100000:05d}"
        
        # Determine cause of death based on event data
        cause_of_death = self._determine_cause_of_death(event_data)
        
        return {
            'case_id': case_id,
            'pipeline_name': event_data.get('pipeline_name'),
            'time_of_death': event_data.get('timestamp'),
            'cause_of_death': cause_of_death,
            'event_data': event_data,
        }
        
    def _determine_cause_of_death(self, event_data: Dict[str, Any]) -> str:
        """Determine the cause of death from event data.
        
        Args:
            event_data: Event data
            
        Returns:
            String describing the cause of death
        """
        # Check error message for clues
        error = event_data.get('error', '').lower()
        
        if 'null' in error or 'empty' in error or 'missing' in error:
            return "NULL_EXPLOSION"
        elif 'schema' in error or 'column' in error or 'type' in error:
            return "SCHEMA_CHANGED"
        elif 'memory' in error or 'oom' in error:
            return "MEMORY_EXHAUSTION"
        elif 'row' in error or 'record' in error or 'count' in error:
            return "ROW_COLLAPSE"
        elif 'distribution' in error or 'ks-test' in error or 'drift' in error:
            return "DISTRIBUTION_DRIFT"
        else:
            return "UNKNOWN_FAILURE"
    
    def validate_event_quality(self, event_data: Dict[str, Any]) -> bool:
        """Validate the quality of the event data.
        
        Args:
            event_data: Event data to validate
            
        Returns:
            True if event data is of good quality, False otherwise
        """
        # Check if event represents a failure
        if not self.detector.is_pipeline_failure(event_data):
            return True
        
        # Validate required data paths for failure events
        path_fields = [
            'input_data_path',
            'output_data_path',
            'last_successful_output',
        ]
        
        for field in path_fields:
            path = Path(event_data.get(field, ''))
            if not path.exists():
                return False
        
        # Validate that we have a reasonable timestamp
        timestamp = event_data.get('timestamp')
        if timestamp:
            # Check if timestamp is too far in the future (system clock issues)
            now = datetime.now()
            if isinstance(timestamp, datetime) and (timestamp > now):
                return False
            
            # Check if timestamp is too old (more than 30 days)
            if isinstance(timestamp, datetime) and (now - timestamp).days > 30:
                return False
        
        return True

# Helper function to maintain backward compatibility
def parse_event_file(event_path: Path) -> Dict[str, Any]:
    """Parse a pipeline event file.
    
    Args:
        event_path: Path to the event file
        
    Returns:
        Parsed event data
    """
    processor = EventProcessor()
    return processor.process_event_file(event_path)

# Export main classes for external use
__all__ = [
    "EventParser",
    "FailureDetector",
    "EventProcessor",
    "parse_event_file",
]