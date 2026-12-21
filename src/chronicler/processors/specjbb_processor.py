"""
SpecJBB (SPECjbb2005) Java Benchmark Processor

Processes SpecJBB results including:
- Multiple warehouse configurations (2, 4, 6, 8, 10, 12, 14, 16)
- Throughput (Bops - Business Operations per Second) for each
- Overall benchmark score
- Peak throughput identification

Expects CSV with Start_Date and End_Date columns (ISO 8601). Legacy
colon-delimited format without timestamps is not supported.
"""

import re
from typing import Dict, Any, List, Optional, Tuple
from pathlib import Path
import logging

from .base_processor import BaseProcessor, ProcessorError
from .timestamp_utils import validate_iso8601_timestamp
from ..schema import Run, TimeSeriesPoint, PrimaryMetric, StatisticalSummary, create_run_key, create_sequence_key

logger = logging.getLogger(__name__)


def _validate_specjbb_timestamp(value: str, context: str) -> str:
    """Validate ISO 8601 timestamp for SpecJBB. Raises ProcessorError if invalid."""
    return validate_iso8601_timestamp(value, context, test_name="SpecJBB")


class SpecJBBProcessor(BaseProcessor):
    """Processor for SpecJBB Java benchmark results."""

    def __init__(self, result_directory: str):
        super().__init__(result_directory)
        self._benchmark_version = None  # Stores benchmark version from CSV comments

    def get_test_name(self) -> str:
        return "specjbb"

    def parse_runs(self, extracted_result: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse SpecJBB runs into object-based structure.

        Resolves CSV path via extracted_result["files"] (e.g. results_specjbb_csv)
        when provided, otherwise from extracted_path (direct or specjbb_* subdir).
        Requires CSV to include Start_Date and End_Date columns (ISO 8601).
        Raises ProcessorError if timestamps are missing or malformed.

        Returns:
            {
                "run_1": {
                    "run_number": 1,
                    "status": "PASS",
                    "metrics": {...},
                    "timeseries": {
                        "sequence_0": {"timestamp": "...", "metrics": {...}},
                        ...
                    }
                }
            }
        """
        # Reset benchmark version state to prevent stale version from previous parse
        self._benchmark_version = None

        csv_file: Optional[Path] = None
        result_dir: Optional[Path] = None

        files = extracted_result.get("files") or {}
        if files.get("results_specjbb_csv"):
            csv_file = Path(files["results_specjbb_csv"])
            result_dir = csv_file.parent
        else:
            extracted_path = extracted_result.get("extracted_path")
            if not extracted_path:
                logger.warning(
                    "SpecJBB results require either extracted_result['files']['results_specjbb_csv'] "
                    "or extracted_result['extracted_path']."
                )
                return {}
            result_dir = Path(extracted_path)
            direct_csv = result_dir / "results_specjbb.csv"
            if direct_csv.exists():
                csv_file = direct_csv
            else:
                csv_file = self._find_csv_file(result_dir)

        if not csv_file or not csv_file.exists():
            logger.warning(f"SpecJBB CSV file not found: {csv_file}")
            return {}

        # Extract benchmark version from CSV comments before parsing
        self._extract_benchmark_version_from_csv(csv_file)

        warehouse_data, num_jvms = self._parse_csv(csv_file)

        # Parse detailed results from .txt file for overall score (optional)
        txt_file = None
        if result_dir:
            txt_file = self._find_txt_file(result_dir)
        overall_score = None
        if txt_file:
            overall_score = self._extract_overall_score(txt_file)
        if num_jvms is None:
            num_jvms = self._extract_num_jvms(csv_file)

        runs = {}
        if warehouse_data:
            run_key = create_run_key(0)
            runs[run_key] = self._build_run_object(
                run_number=0,
                warehouse_data=warehouse_data,
                overall_score=overall_score,
                num_jvms=num_jvms or 1,
            )

        logger.info(f"Parsed {len(runs)} SpecJBB runs")
        return runs

    def _extract_benchmark_version_from_csv(self, csv_file: Path) -> None:
        """
        Extract SpecJBB benchmark version from CSV comments.

        Looks for pattern: # Results version: 1.0
        Sets self._benchmark_version if found.
        """
        try:
            with open(csv_file, 'r') as f:
                for line in f:
                    if line.startswith('#') and 'Results version:' in line:
                        match = re.search(r'Results version:\s*(\S+)', line)
                        if match:
                            self._benchmark_version = match.group(1)
                            logger.debug(f"Extracted SpecJBB version: {self._benchmark_version}")
                            return
        except Exception as e:
            logger.warning(f"Failed to extract benchmark version from {csv_file}: {e}")

    def build_test_info(self):
        """Override to use benchmark version from CSV instead of wrapper version.

        Extracts SpecJBB benchmark version from CSV comments
        (e.g., "# Results version: 1.0") and uses it for test.version,
        while preserving wrapper_version from base implementation.
        """
        from ..schema import TestInfo

        base_info = super().build_test_info()

        # Use benchmark version if extracted, otherwise fall back to wrapper version
        return TestInfo(
            name=self.get_test_name(),
            version=self._benchmark_version or base_info.version,
            wrapper_version=base_info.wrapper_version
        )

    def _find_csv_file(self, specjbb_dir: Path) -> Optional[Path]:
        """Find the CSV file in the SpecJBB results directory."""
        # Look for results_specjbb.csv
        csv_files = list(specjbb_dir.rglob("results_specjbb.csv"))
        if csv_files:
            return csv_files[0]

        # Fallback: any CSV file
        csv_files = list(specjbb_dir.rglob("*.csv"))
        if csv_files:
            return csv_files[0]

        return None

    def _find_txt_file(self, specjbb_dir: Path) -> Optional[Path]:
        """Find the detailed results .txt file."""
        txt_files = list(specjbb_dir.rglob("SPECjbb*.txt"))
        if txt_files:
            return txt_files[0]
        return None

    def _parse_csv(self, csv_file: Path) -> Tuple[List[Dict[str, Any]], Optional[int]]:
        """
        Parse SpecJBB CSV file.

        Supported format (required): comma-delimited with header
        Warehouses,Bops,Numb_JVMs,Start_Date,End_Date and ISO 8601 timestamps.
        Legacy format (Warehouses:Bops without timestamps) is not supported;
        raises ProcessorError with a clear message.

        Returns:
            (warehouse_data, num_jvms). Each warehouse_data item has
            warehouses, throughput_bops, start_timestamp, end_timestamp.
            num_jvms from first data row or None.
        """
        warehouse_data: List[Dict[str, Any]] = []
        num_jvms: Optional[int] = None
        header_seen = False
        has_timestamp_columns = False

        try:
            with open(csv_file, "r") as f:
                lines = f.readlines()
        except OSError as e:
            raise ProcessorError(f"SpecJBB: cannot read CSV file {csv_file}: {e}") from e

        for line in lines:
            line_stripped = line.strip()

            if not line_stripped:
                continue

            if line_stripped.startswith("#"):
                continue

            # Expect header: Warehouses,Bops,Numb_JVMs,Start_Date,End_Date
            if not header_seen:
                if "," in line_stripped:
                    tokens = [t.strip() for t in line_stripped.split(",")]
                    if (
                        len(tokens) >= 5
                        and tokens[0] == "Warehouses"
                        and tokens[1] == "Bops"
                        and tokens[2] == "Numb_JVMs"
                        and tokens[3] == "Start_Date"
                        and tokens[4] == "End_Date"
                    ):
                        header_seen = True
                        has_timestamp_columns = True
                        continue
                    raise ProcessorError(
                        "SpecJBB results require timestamps. The CSV header must be "
                        "Warehouses,Bops,Numb_JVMs,Start_Date,End_Date (comma-delimited). "
                        f"Got: {line_stripped[:80]!r}."
                    )
                if line_stripped == "Warehouses:Bops" or (
                    ":" in line_stripped and line_stripped.split(":")[0].strip() == "Warehouses"
                ):
                    raise ProcessorError(
                        "SpecJBB results require timestamps. The CSV must use comma-delimited "
                        "format with Start_Date and End_Date columns. "
                        "Legacy colon-delimited format (Warehouses:Bops) without timestamps is not supported."
                    )
                continue

            if not has_timestamp_columns:
                continue

            parts = [p.strip() for p in line_stripped.split(",")]
            if len(parts) < 5:
                raise ProcessorError(
                    f"SpecJBB CSV row must have at least 5 columns (Warehouses,Bops,Numb_JVMs,Start_Date,End_Date). "
                    f"Got {len(parts)}: {line_stripped[:80]!r}."
                )
            try:
                warehouses = int(parts[0])
                throughput_bops = int(parts[1])
                n_jvms = int(parts[2])
                if num_jvms is None:
                    num_jvms = n_jvms
            except ValueError as e:
                raise ProcessorError(
                    f"SpecJBB CSV: invalid numeric value in row (Warehouses,Bops,Numb_JVMs). "
                    f"Row: {line_stripped[:80]!r}. {e}"
                ) from e

            start_ts = _validate_specjbb_timestamp(
                parts[3], f"Row Warehouses={warehouses}:"
            )
            end_ts = _validate_specjbb_timestamp(
                parts[4], f"Row Warehouses={warehouses}:"
            )

            warehouse_data.append({
                "warehouses": warehouses,
                "throughput_bops": throughput_bops,
                "start_timestamp": start_ts,
                "end_timestamp": end_ts,
            })
        if not has_timestamp_columns and not warehouse_data:
            raise ProcessorError(
                "SpecJBB results require timestamps. No header line with "
                "Warehouses,Bops,Numb_JVMs,Start_Date,End_Date was found."
            )
        return warehouse_data, num_jvms

    def _extract_overall_score(self, txt_file: Path) -> Optional[int]:
        """
        Extract overall SpecJBB score from .txt file.

        Looks for lines like:
        SPECjbb2005 bops = 293941, SPECjbb2005 bops/JVM = 293941
        or
        Throughput      293941
        """
        try:
            with open(txt_file, 'r') as f:
                content = f.read()

                # Try pattern 1: SPECjbb2005 bops = <score>
                match = re.search(r'SPECjbb\d+\s+bops\s*=\s*(\d+)', content)
                if match:
                    return int(match.group(1))

                # Try pattern 2: Throughput      <score>
                match = re.search(r'Throughput\s+(\d+)', content)
                if match:
                    return int(match.group(1))

        except Exception as e:
            logger.warning(f"Failed to extract overall score from {txt_file}: {e}")

        return None

    def _extract_num_jvms(self, csv_file: Path) -> int:
        """Extract number of JVMs from CSV header comments."""
        try:
            with open(csv_file, 'r') as f:
                for line in f:
                    if 'Number of jvms:' in line:
                        match = re.search(r'Number of jvms:\s*(\d+)', line)
                        if match:
                            return int(match.group(1))
        except Exception as e:
            logger.warning(f"Failed to extract num JVMs: {e}")

        return 1  # Default

    def _build_run_object(
        self,
        run_number: int,
        warehouse_data: List[Dict[str, Any]],
        overall_score: Optional[int],
        num_jvms: int
    ) -> Run:
        """Convert raw warehouse data to Run dataclass object."""

        # Calculate metrics from warehouse data
        metrics = {}
        peak_warehouses = None
        peak_throughput = None

        if warehouse_data:
            # Find peak throughput
            peak_data = max(warehouse_data, key=lambda x: x['throughput_bops'])
            peak_warehouses = peak_data['warehouses']
            peak_throughput = peak_data['throughput_bops']

            # Store aggregate metrics
            metrics['peak_warehouse_config'] = peak_warehouses
            metrics['peak_throughput_bops'] = peak_throughput

            if overall_score:
                metrics['overall_score_bops'] = overall_score

            # Store throughput for each warehouse configuration
            for data in warehouse_data:
                warehouses = data['warehouses']
                throughput = data['throughput_bops']
                metrics[f'throughput_warehouses_{warehouses}_bops'] = throughput

        # Build time series from warehouse configurations using timestamps from CSV
        timeseries = {}
        for idx, data in enumerate(warehouse_data):
            ts = data.get("start_timestamp")
            if not ts:
                raise ProcessorError(
                    f"SpecJBB run {run_number} sequence {idx} (warehouses={data.get('warehouses')}) "
                    "is missing start_timestamp from the CSV."
                )
            _validate_specjbb_timestamp(ts, f"Run {run_number}, sequence {idx}:")
            seq_key = create_sequence_key(idx)
            timeseries[seq_key] = TimeSeriesPoint(
                timestamp=ts,
                metrics={
                    "warehouses": data["warehouses"],
                    "throughput_bops": data["throughput_bops"],
                },
            )

        # Build configuration
        config = {
            'num_jvms': num_jvms,
            'warehouse_configurations': [d['warehouses'] for d in warehouse_data]
        }

        return Run(
            run_number=run_number,
            status="PASS",  # SpecJBB doesn't provide explicit pass/fail
            metrics=metrics,
            configuration=config,
            timeseries=timeseries if timeseries else None
        )

    def _extract_primary_metrics(
        self, runs: Dict[str, Any],
        overall_stats: Optional[StatisticalSummary]
    ) -> Optional[List[PrimaryMetric]]:
        """
        Extract Overall-Score and Peak-Throughput as coequal primary metrics.

        SpecJBB (SPECjbb2005) is a multi-metric benchmark reporting two key throughput metrics:
        - Overall-Score: overall_score_bops from detailed .txt file (if available)
          (the "SPECjbb2005 bops = N" value from the raw report)
        - Peak-Throughput: peak_throughput_bops from CSV warehouse configurations

        Note: Critical-jOPS and Max-jOPS are SPECjbb2015 metrics and must not be
        emitted for SPECjbb2005 results (see issue #68).

        Both metrics are important for Java performance characterization.

        Returns list of PrimaryMetric objects for available metrics.
        """
        if not runs:
            return None

        # Get first run to extract metrics
        first_run = list(runs.values())[0]

        # Handle both dict and Run dataclass objects
        metrics = None
        if isinstance(first_run, dict) and 'metrics' in first_run:
            metrics = first_run['metrics']
        elif hasattr(first_run, 'metrics') and first_run.metrics:
            metrics = first_run.metrics

        if not metrics:
            return None

        # Build list of primary metrics (only include metrics with data)
        primary_metrics = []

        # Overall-Score from overall_score_bops (from .txt file)
        if 'overall_score_bops' in metrics and metrics['overall_score_bops'] is not None:
            primary_metrics.append(
                PrimaryMetric(
                    name='Overall-Score',
                    value=float(metrics['overall_score_bops']),
                    unit='Bops'
                )
            )

        # Peak-Throughput from peak_throughput_bops (from CSV)
        if 'peak_throughput_bops' in metrics and metrics['peak_throughput_bops'] is not None:
            primary_metrics.append(
                PrimaryMetric(
                    name='Peak-Throughput',
                    value=float(metrics['peak_throughput_bops']),
                    unit='Bops'
                )
            )

        return primary_metrics if primary_metrics else None
