# Watcher daemon for Pipeline Postmortem
# Inotify-based directory watcher for pipeline failure detection

import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Callable

from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

from pipeline_postmortem.autopsy.coroner import perform_autopsy
from pipeline_postmortem.watcher.triggers import parse_event_file

# Configure logging
logger = logging.getLogger(__name__)

class EventFileHandler(FileSystemEventHandler):
    """Handler for pipeline event file creation events."""
    
    def __init__(self, autopsy_callback: Callable[[Path], None]):
        """Initialize the event file handler.
        
        Args:
            autopsy_callback: Callback function to call when an autopsy is triggered
        """
        self.autopsy_callback = autopsy_callback
        super().__init__()
        
    def on_created(self, event):
        """Handle file creation events."""
        if event.is_directory:
            return
            
        # Check if this is a pipeline event file (.evt extension)
        if event.src_path.endswith('.evt'):
            logger.info(f"Detected pipeline event file: {event.src_path}")
            
            try:
                # Parse the event file
                event_path = Path(event.src_path)
                event_data = parse_event_file(event_path)
                
                # Validate event data
                if not self._is_valid_event(event_data):
                    logger.warning(f"Invalid event file format: {event_path}")
                    return
                
                # Check if the event indicates a failure
                if event_data.get('status') == 'failed':
                    logger.info(f"Pipeline failure detected: {event_data.get('pipeline_name')}")
                    logger.info(f"Error: {event_data.get('error', 'Unknown')}")
                    
                    # Trigger autopsy
                    self.autopsy_callback(event_path)
                    
                    # Move processed event to completed directory
                    self._move_processed_event(event_path)
                else:
                    logger.info(f"Pipeline event indicates success: {event_data.get('pipeline_name')}")
                    # Move successful events to completed directory
                    self._move_processed_event(event_path)
                    
            except json.JSONDecodeError as e:
                logger.error(f"Invalid JSON in event file {event_path}: {e}")
                self._move_failed_event(event_path)
            except Exception as e:
                logger.error(f"Error processing event file {event_path}: {e}")
                self._move_failed_event(event_path)
                
    def _is_valid_event(self, event_data: dict) -> bool:
        """Check if event data has required fields.
        
        Args:
            event_data: Parsed event data
            
        Returns:
            True if event is valid, False otherwise
        """
        required_fields = ['pipeline_name', 'status', 'timestamp']
        
        # At minimum, we need the pipeline name and status
        return all(field in event_data for field in ['pipeline_name', 'status'])
        
    def _move_processed_event(self, event_path: Path, failure: bool = False):
        """Move processed event file to completed/failed directory.
        
        Args:
            event_path: Path to the event file
            failure: Whether the event indicates a failure
        """
        try:
            # Parse the event to determine the pipeline name
            with open(event_path, 'r') as f:
                event_data = json.load(f)
                
            pipeline_name = event_data.get('pipeline_name', 'unknown_pipeline')
            
            # Determine destination directory
            base_dir = event_path.parent
            destination_dir = base_dir / 'processed'
            if failure:
                destination_dir = base_dir / 'failed'
            
            destination_dir.mkdir(exist_ok=True)
            
            # Move the file
            destination_path = destination_dir / event_path.name
            event_path.rename(destination_path)
            
            status = "failure" if failure else "success"
            logger.info(f"Moved processed {status} event to {destination_path}")
            
        except Exception as e:
            logger.error(f"Error moving event file {event_path}: {e}")
            
    def _move_failed_event(self, event_path: Path):
        """Move event file that failed to processed (failure directory).
        
        Args:
            event_path: Path to the event file
        """
        self._move_processed_event(event_path, failure=True)

class WatcherDaemon:
    """Daemon that watches for pipeline failure events."""
    
    def __init__(self, events_dir: Path, autopsy_callback: Callable[[Path], None] = None):
        """Initialize the watcher daemon.
        
        Args:
            events_dir: Directory to watch for pipeline event files
            autopsy_callback: Callback function to call when an autopsy is triggered
        """
        self.events_dir = Path(events_dir)
        self.autopsy_callback = autopsy_callback or perform_autopsy
        
        # Create necessary directories
        self.events_dir.mkdir(parents=True, exist_ok=True)
        
        # Create subdirectories for processing
        (self.events_dir / 'processed').mkdir(exist_ok=True)
        (self.events_dir / 'failed').mkdir(exist_ok=True)
        
        # Initialize observer
        self.observer = Observer()
        
        # Create event handler
        self.event_handler = EventFileHandler(self.autopsy_callback)
        
        logger.info(f"Initialized watcher for directory: {self.events_dir}")
        
    def run(self, oneshot: bool = False, poll_interval: float = 1.0):
        """Start the watcher daemon.
        
        Args:
            oneshot: If True, watch for one event and exit (default: False)
            poll_interval: Polling interval in seconds for the observer (default: 1.0)
        """
        logger.info(f"Starting watcher daemon (oneshot={oneshot}, poll_interval={poll_interval}s)")
        
        # Schedule the observer
        self.observer.schedule(self.event_handler, self.events_dir, recursive=False)
        
        try:
            if oneshot:
                # Wait for events, then stop
                self.observer.join(timeout=60)
                logger.info("Oneshot mode completed")
            else:
                # Run continuously until interrupted
                self.observer.join()
                
        except KeyboardInterrupt:
            logger.info("Watcher daemon stopped by user")
        finally:
            self.stop()
            
    def stop(self):
        """Stop the watcher daemon."""
        logger.info("Stopping watcher daemon")
        self.observer.stop()
        self.observer.join(timeout=10)
        
    def run_oneshot(self, timeout: int = 60):
        """Run the watcher in oneshot mode.
        
        Args:
            timeout: Maximum time to wait for events in seconds (default: 60)
        """
        self.run(oneshot=True, poll_interval=1.0)
        
    def get_stats(self) -> dict:
        """Get watcher statistics.
        
        Returns:
            Dictionary with watcher statistics
        """
        events_dir = self.events_dir
        
        stats = {
            'events_dir': str(events_dir),
            'processed_count': len(list((events_dir / 'processed').glob('*.evt'))),
            'failed_count': len(list((events_dir / 'failed').glob('*.evt'))),
            'watched': True,
        }
        
        return stats

def start_watcher(events_dir: Path, autopsy_callback: Callable[[Path], None] = None):
    """Start the watcher daemon.
    
    Args:
        events_dir: Directory to watch for pipeline event files
        autopsy_callback: Callback function to call when an autopsy is triggered
    """
    # Create the daemon
    daemon = WatcherDaemon(events_dir, autopsy_callback)
    
    # Run the daemon
    daemon.run()
    
    return daemon

# For direct execution
if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Pipeline Postmortem watcher daemon")
    parser.add_argument(
        "events_dir",
        type=Path,
        help="Directory to watch for pipeline event files",
        default=Path.home() / ".local" / "share" / "pipeline_events"
    )
    parser.add_argument(
        "--oneshot",
        action="store_true",
        help="Run in oneshot mode (watch for one event and exit)"
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=60,
        help="Maximum time to wait for events in seconds (default: 60)"
    )
    
    args = parser.parse_args()
    
    # Set up logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    
    if args.oneshot:
        start_watcher(args.events_dir, perform_autopsy)
    else:
        start_watcher(args.events_dir, perform_autopsy)