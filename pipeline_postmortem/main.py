# Pipeline Postmortem Main Entry Point
# Provides CLI interface for daemon, autopsy, web, and seed operations

import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

from pipeline_postmortem.autopsy.coroner import perform_autopsy
from pipeline_postmortem.storage.duckdb_store import DuckDBStore
from pipeline_postmortem.demo.seed_data import seed_data
from pipeline_postmortem.web.server import app

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# Global configuration
DEFAULT_CONFIG = {
    "data_dir": Path.home() / ".local" / "share" / "pipeline_postmortem",
    "events_dir": Path.home() / ".local" / "share" / "pipeline_events",
    "reports_dir": Path.home() / ".local" / "share" / "pipeline_postmortem_reports",
    "db_path": Path.home() / ".local" / "share" / "pipeline_postmortem.duckdb",
    "port": 8765,
    "host": "0.0.0.0",
}

def setup_directories():
    """Create necessary directories for the application."""
    for key, path in DEFAULT_CONFIG.items():
        if key.endswith("_dir") or key.endswith("_path"):
            Path(path).mkdir(parents=True, exist_ok=True)
            logger.info(f"Created directory: {path}")

def setup_logging():
    """Set up logging configuration."""
    log_file = DEFAULT_CONFIG["data_dir"] / "pipeline_postmortem.log"
    file_handler = logging.FileHandler(log_file)
    file_handler.setLevel(logging.DEBUG)
    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

def load_config(config_path: Path = None) -> dict:
    """Load configuration from file or use defaults."""
    if config_path and config_path.exists():
        with open(config_path) as f:
            return json.load(f)
    return DEFAULT_CONFIG.copy()

def daemon_mode(config: dict):
    """Start the pipeline failure watcher daemon."""
    from pipeline_postmortem.watcher.daemon import start_watcher
    
    events_dir = Path(config["events_dir"])
    logger.info(f"Starting Pipeline Postmortem daemon watching {events_dir}")
    logger.info("Press Ctrl+C to stop")
    
    try:
        start_watcher(events_dir, perform_autopsy)
    except KeyboardInterrupt:
        logger.info("Daemon stopped by user")
    except Exception as e:
        logger.error(f"Daemon error: {e}")
        sys.exit(1)

def autopsy_mode(config: dict, case_id: str = None):
    """Generate autopsy report for a specific case or rerun all cases."""
    store = DuckDBStore(config["db_path"])
    
    if case_id:
        logger.info(f"Generating autopsy for case: {case_id}")
        case = store.get_case(case_id)
        if not case:
            logger.error(f"Case not found: {case_id}")
            sys.exit(1)
        
        # Re-generate autopsy report
        autopsy_data = perform_autopsy_from_case(case)
        report = autopsy_data.generate_report()
        
        # Save report
        report_path = config["reports_dir"] / f"{case_id}_report.html"
        with open(report_path, "w") as f:
            f.write(report)
        
        logger.info(f"Autopsy report saved to: {report_path}")
    else:
        logger.info("Rerunning all autopsies...")
        cases = store.list_cases()
        
        for case in cases:
            logger.info(f"Processing case: {case['case_id']}")
            autopsy_data = perform_autopsy_from_case(case)
            report = autopsy_data.generate_report()
            
            report_path = config["reports_dir"] / f"{case['case_id']}_report.html"
            with open(report_path, "w") as f:
                f.write(report)
        
        logger.info(f"Generated autopsy reports for {len(cases)} cases")

def perform_autopsy_from_case(case: dict):
    """Reconstruct autopsy data from a case for report generation."""
    from pipeline_postmortem.autopsy.coroner import reconstruct_autopsy_data
    return reconstruct_autopsy_data(case)

def web_mode(config: dict):
    """Start the web server."""
    host = config["host"]
    port = config["port"]
    
    logger.info(f"Starting web server on {host}:{port}")
    logger.info(f"Access the dashboard at: http://{host}:{port}")
    
    # Store config for modules to use
    import pipeline_postmortem.web.server as server_module
    server_module.GLOBAL_CONFIG = config
    
    uvicorn.run(app, host=host, port=port)

def seed_mode(config: dict):
    """Seed the system with demo data."""
    logger.info("Seeding system with demo data...")
    seed_data(
        events_dir=config["events_dir"],
        data_dir=config["data_dir"]
    )
    logger.info("Seeding complete")

def main():
    """Main entry point for the CLI."""
    parser = argparse.ArgumentParser(
        description="Pipeline Postmortem - Automated forensic autopsy tool for dead data pipelines",
        epilog="Use 'python main.py <command> --help' for command-specific options"
    )
    
    parser.add_argument(
        "command",
        choices=["daemon", "web", "seed", "autopsy"],
        help="Command to execute"
    )
    
    parser.add_argument(
        "--config",
        type=Path,
        help="Path to configuration file"
    )
    
    parser.add_argument(
        "--data-dir",
        type=Path,
        help="Data directory path (overrides config)"
    )
    
    # autopsy subcommand arguments
    autopsy_parser = argparse.ArgumentParser(add_help=False)
    autopsy_parser.add_argument(
        "case_id",
        nargs="?",
        help="Case ID to regenerate autopsy report (optional)"
    )
    
    # Parse subparsers for autopsy command
    parser_subparsers = parser.add_subparsers(dest="subcommand")
    parser_subparsers.add_parser("autopsy", help="Autopsy generation", parents=[autopsy_parser])
    
    args = parser.parse_args()
    
    # Load configuration
    config = load_config(args.config if args.config else None)
    
    # Override config if provided
    if args.data_dir:
        config["data_dir"] = args.data_dir
    
    setup_directories()
    setup_logging()
    
    # Execute command
    if args.command == "daemon":
        daemon_mode(config)
    elif args.command == "web":
        web_mode(config)
    elif args.command == "seed":
        seed_mode(config)
    elif args.command == "autopsy":
        autopsy_mode(config, args.case_id)

if __name__ == "__main__":
    main()
