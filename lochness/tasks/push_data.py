#!/usr/bin/env python
"""
Pushes data from the local file system to configured data sinks.
"""

import sys
from pathlib import Path

file = Path(__file__).resolve()
parent = file.parent
root_dir = None  # pylint: disable=invalid-name
for parent in file.parents:
    if parent.name == "lochness_v2":
        root_dir = parent

sys.path.append(str(root_dir))

# remove current directory from path
try:
    sys.path.remove(str(parent))
except ValueError:
    pass

import argparse
import logging
import shutil
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from rich.logging import RichHandler

from lochness.helpers import config, db, fs, logs, utils
from lochness.models.data_pulls import DataPull
from lochness.models.data_push import DataPush
from lochness.models.data_sinks import DataSink
from lochness.models.files import File
from lochness.models.logs import Logs
from lochness.sinks.azure_blob_storage.blob_sink import AzureBlobSink
from lochness.sinks.data_sink_i import DataSinkI, SinkUnreachableError
from lochness.sinks.filesystem.filesystem_sink import FilesystemSink
from lochness.sinks.minio_object_store.minio_sink import MinioSink

MODULE_NAME = "lochness.tasks.push_data"

console = utils.get_console()

logger = logging.getLogger(MODULE_NAME)
logargs: Dict[str, Any] = {
    "level": logging.DEBUG,
    "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    # "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)
NOISY_MODULES = [
    "azure.core.pipeline.policies.http_logging_policy",
    "urllib3.connectionpool",
]
logs.silence_logs(
    NOISY_MODULES,
    target_level=logging.WARNING,
)

LOG_FREQUENCY = 10  # Log every N files pushed

# Transport failures in a row before a sink endpoint is treated as down for
# the rest of the run.
MAX_CONSECUTIVE_FAILURES = 3

# Exit code when the run finished but some files could not be pushed
# (e.g. a sink was unreachable). Lets Airflow alert and retry.
EXIT_CODE_INCOMPLETE_PUSH = 2

PUSH_OUTCOME_PUSHED = "pushed"
PUSH_OUTCOME_FAILED = "failed"
PUSH_OUTCOME_SKIPPED = "skipped"


@dataclass
class SinkRunStats:
    """Per-sink file counts for one push run."""

    pushed: int = 0
    failed: int = 0
    deferred: int = 0
    skipped: int = 0


class SinkHealthTracker:
    """
    Track which sink endpoints are usable during one push run.

    Each endpoint (e.g. one SSH host shared by many sinks) is probed once,
    the first time a sink behind it has work. A failed probe, or
    `max_consecutive_failures` transport errors in a row, marks the endpoint
    down for the rest of the run: its sinks' files are deferred, not failed
    one by one, and stay pending in the database for the next run.
    """

    def __init__(
        self,
        config_file: Path,
        max_consecutive_failures: int = MAX_CONSECUTIVE_FAILURES,
    ):
        self.config_file = config_file
        self.max_consecutive_failures = max_consecutive_failures
        self._endpoint_by_sink: Dict[str, str] = {}
        self._probed: Dict[str, Tuple[bool, str]] = {}
        self._down: Dict[str, str] = {}
        self._consecutive_failures: Dict[str, int] = {}
        self.stats: Dict[str, SinkRunStats] = {}
        self.run_errors: List[str] = []

    def endpoint_for(self, data_sink: DataSink) -> str:
        """Return (and cache) the endpoint key of a data sink."""
        name = data_sink.data_sink_name
        if name not in self._endpoint_by_sink:
            key = f"sink:{name}"
            try:
                sink_i = get_sink_instance(data_sink)
                if sink_i is not None:
                    key = sink_i.endpoint_key(self.config_file)
            except Exception as e:  # pylint: disable=broad-except
                logger.warning(f"Could not resolve endpoint for sink {name}: {e}")
            self._endpoint_by_sink[name] = key
        return self._endpoint_by_sink[name]

    def is_available(self, data_sink: DataSink) -> bool:
        """
        Whether work should be sent to this sink now.

        Probes the sink's endpoint on first use; later calls are answered
        from the cache, so this is cheap enough to call before every file.
        """
        endpoint = self.endpoint_for(data_sink)
        if endpoint in self._down:
            return False

        if endpoint not in self._probed:
            healthy, reason = True, ""
            sink_i = get_sink_instance(data_sink)
            if sink_i is not None:
                try:
                    healthy, reason = sink_i.check_health(self.config_file)
                except Exception as e:  # pylint: disable=broad-except
                    healthy, reason = False, f"Health check raised: {e}"
            self._probed[endpoint] = (healthy, reason)
            if healthy:
                logger.info(
                    f"Data sink endpoint {endpoint} is reachable "
                    f"(checked via {data_sink.data_sink_name})."
                )
            else:
                self._mark_down(endpoint, data_sink, reason)

        return endpoint not in self._down

    def record_success(self, data_sink: DataSink) -> None:
        """Reset the consecutive-failure count of the sink's endpoint."""
        self._consecutive_failures[self.endpoint_for(data_sink)] = 0

    def record_failure(self, data_sink: DataSink, error: Exception) -> None:
        """
        Count a transport failure; mark the endpoint down at the threshold.
        """
        endpoint = self.endpoint_for(data_sink)
        count = self._consecutive_failures.get(endpoint, 0) + 1
        self._consecutive_failures[endpoint] = count
        if count >= self.max_consecutive_failures:
            self._mark_down(
                endpoint,
                data_sink,
                f"{count} consecutive transport failures; last: {error}",
            )

    def _mark_down(self, endpoint: str, data_sink: DataSink, reason: str) -> None:
        if endpoint in self._down:
            return
        self._down[endpoint] = reason
        logger.warning(
            f"Data sink endpoint {endpoint} is unreachable; skipping every sink "
            f"behind it for the rest of this run. Reason: {reason}"
        )
        Logs(
            log_level="WARN",
            log_message={
                "event": "data_sink_unreachable",
                "message": (
                    f"Data sink endpoint {endpoint} is unreachable; its pushes "
                    "are deferred to a later run."
                ),
                "endpoint": endpoint,
                "reason": reason,
                "data_sink_name": data_sink.data_sink_name,
                "project_id": data_sink.project_id,
                "site_id": data_sink.site_id,
            },
        ).insert(self.config_file)

    def stats_for(self, data_sink: DataSink) -> SinkRunStats:
        """Return the run counters of a data sink."""
        return self.stats.setdefault(data_sink.data_sink_name, SinkRunStats())

    @property
    def unreachable_endpoints(self) -> Dict[str, str]:
        """Endpoints marked down in this run, with the reason."""
        return dict(self._down)

    def has_problems(self) -> bool:
        """
        Whether any file could not be pushed this run (failed or deferred),
        or a sink could not be processed at all.
        """
        return bool(self.run_errors) or any(
            stats.failed or stats.deferred for stats in self.stats.values()
        )

    def summary(self) -> Dict[str, Any]:
        """A JSON-serializable summary of the run."""
        return {
            "sinks": {
                name: asdict(stats)
                for name, stats in sorted(self.stats.items())
                if stats != SinkRunStats()
            },
            "unreachable_endpoints": self.unreachable_endpoints,
            "run_errors": list(self.run_errors),
        }


class FileSourceResult:
    """
    Result of file source resolution.

    Attributes:
        source_type (str): One of "local", "remote", or "skip"
        file_path (Optional[Path]): Path to the local file (for "local" source type)
        remote_candidates (List[Tuple[DataSink, DataPush]]): Data sinks holding
            this file version, in the order to try them (for "remote" source type)
        skip_reason (Optional[str]): Reason for skipping (for "skip" source type)
    """

    def __init__(
        self,
        source_type: str,
        file_path: Optional[Path] = None,
        remote_candidates: Optional[List[Tuple[DataSink, DataPush]]] = None,
        skip_reason: Optional[str] = None,
    ):
        """
        Initialize FileSourceResult.

        Args:
            source_type: One of "local", "remote", or "skip"
            file_path: Path to the local file (for "local" source type)
            remote_candidates: (DataSink, DataPush) pairs to pull from, in
                order (for "remote" source type)
            skip_reason: Reason for skipping (for "skip" source type)
        """
        self.source_type = source_type
        self.file_path = file_path
        self.remote_candidates: List[Tuple[DataSink, DataPush]] = (
            remote_candidates or []
        )
        self.skip_reason = skip_reason

    @property
    def source_data_sink(self) -> Optional[DataSink]:
        """The first remote candidate's data sink, if any."""
        return self.remote_candidates[0][0] if self.remote_candidates else None

    @property
    def source_data_push(self) -> Optional[DataPush]:
        """The first remote candidate's DataPush record, if any."""
        return self.remote_candidates[0][1] if self.remote_candidates else None


def _forget_stale_local_copy(
    file_obj: File,
    hostname_key: str,
    config_file: Path,
) -> None:
    """
    Drop this host from a file's available_at when the file is gone from disk.

    Without this, the file would keep resolving to a local path that no
    longer exists and could never be back-filled from another data sink.
    """
    logger.warning(
        f"File {file_obj.file_path} is listed as available at {hostname_key} "
        "but is missing on disk; falling back to other data sinks."
    )
    update_query = file_obj.remove_location_from_current_file_query(hostname_key)
    if update_query:
        db.execute_queries(
            config_file,
            [update_query],
            show_commands=False,
            silent=True,
        )
    Logs(
        log_level="WARN",
        log_message={
            "event": "data_push_stale_local_availability",
            "message": (
                "File listed as locally available is missing on disk; "
                "removed the local location."
            ),
            "file_path": str(file_obj.file_path),
            "hostname_location": hostname_key,
        },
    ).insert(config_file)


def resolve_file_source(
    file_obj: File,
    config_file: Path,
    target_data_sink_id: int,
) -> FileSourceResult:
    """
    Determine where to source a file from based on its available_at metadata.

    Resolution order:
    1. If file is available locally (hn:<current_hostname>) and present on
       disk, use the local path. If it is listed but missing on disk, the
       stale entry is removed and resolution continues.
    2. If file is available in other active data sinks (ds:<id>), return all
       of them as candidates, to be tried in order.
    3. If no valid sources, skip the file (another instance will handle it)

    Args:
        file_obj: The File object to resolve source for
        config_file: Path to the configuration file
        target_data_sink_id: The ID of the target data sink we're pushing to

    Returns:
        FileSourceResult with source_type "local", "remote", or "skip"
    """
    current_hostname = utils.get_hostname()
    hostname_key = f"hn:{current_hostname}"

    available_at = file_obj.file_metadata.get("available_at", [])
    if isinstance(available_at, str):
        available_at = [available_at]
    elif not isinstance(available_at, list):
        available_at = []

    # Check for local availability first
    if hostname_key in available_at:
        if file_obj.file_path.exists():
            logger.debug(
                f"File {file_obj.file_name} is available locally at {file_obj.file_path}"
            )
            return FileSourceResult(
                source_type="local",
                file_path=file_obj.file_path,
            )
        _forget_stale_local_copy(file_obj, hostname_key, config_file)
        available_at = [entry for entry in available_at if entry != hostname_key]

    # Check for availability in other data sinks
    data_sink_ids = []
    for location in available_at:
        if location.startswith("ds:"):
            try:
                sink_id = int(location.split(":")[1])
                # Don't pull from the sink we're pushing to
                if sink_id != target_data_sink_id:
                    data_sink_ids.append(sink_id)
            except (ValueError, IndexError):
                logger.warning(f"Invalid data sink location format: {location}")
                continue

    # Collect every valid source data sink, so a failed pull can fall back
    remote_candidates: List[Tuple[DataSink, DataPush]] = []
    for sink_id in data_sink_ids:
        source_sink = DataSink.get_data_sink_by_id(config_file, sink_id)
        if source_sink is None:
            logger.warning(f"Data sink with ID {sink_id} not found, skipping")
            continue

        if not source_sink.is_active:
            logger.debug(f"Data sink {sink_id} is not active, skipping")
            continue

        # Get the DataPush record for this file from the source sink
        source_push = DataPush.get_data_push(
            config_file=config_file,
            data_sink_id=sink_id,
            file_path=str(file_obj.file_path),
            file_md5=file_obj.md5,  # type: ignore
        )

        if source_push is None:
            logger.warning(
                f"No DataPush record found for file {file_obj.file_name} "
                f"in data sink {sink_id}, skipping"
            )
            continue

        remote_candidates.append((source_sink, source_push))

    if remote_candidates:
        candidate_names = ", ".join(
            f"{sink.data_sink_name} (ID: {push.data_sink_id})"
            for sink, push in remote_candidates
        )
        logger.info(
            f"File {file_obj.file_name} will be sourced from "
            f"data sink {candidate_names}"
        )
        return FileSourceResult(
            source_type="remote",
            remote_candidates=remote_candidates,
        )

    # No valid sources found - skip file
    skip_reason = (
        f"File {file_obj.file_name} is not available locally "
        f"(hostname: {current_hostname}) and no valid remote sources found. "
        f"available_at: {available_at}"
    )
    logger.info(skip_reason)
    return FileSourceResult(
        source_type="skip",
        skip_reason=skip_reason,
    )


def get_sink_instance(data_sink: DataSink) -> Optional[DataSinkI]:
    """
    Create a DataSinkI instance based on the sink type.

    Args:
        data_sink: The DataSink object

    Returns:
        DataSinkI instance or None if type is not supported
    """
    sink_type = data_sink.data_sink_metadata.get("type")
    if sink_type == "minio":
        return MinioSink(data_sink=data_sink)
    elif sink_type == "azure_blob":
        return AzureBlobSink(data_sink=data_sink)
    elif sink_type == "filesystem":
        return FilesystemSink(data_sink=data_sink)
    return None


def _pull_from_sink(
    source_sink: DataSink,
    source_push: DataPush,
    config_file: Path,
    tracker: Optional[SinkHealthTracker],
) -> Optional[Path]:
    """
    Pull one file version from one data sink into a new temporary directory.

    Returns:
        Path to the local temporary file, or None if the pull failed (the
        temporary directory is removed in that case).
    """
    sink_instance = get_sink_instance(source_sink)
    if sink_instance is None:
        sink_type = source_sink.data_sink_metadata.get("type")
        logger.error(f"No pull handler found for sink type: {sink_type}")
        return None

    # Create a temporary file to store the pulled data
    # Use the original file name with Data Sink Name prefix
    original_file_name = Path(source_push.file_path).name
    temp_dir = tempfile.mkdtemp(prefix=f"lochness_pull_{source_sink.data_sink_name}_")
    temp_file_path = Path(temp_dir) / original_file_name

    try:
        pulled_path = sink_instance.pull(
            data_push=source_push,
            destination_path=temp_file_path,
            config_file=config_file,
        )
        if pulled_path and pulled_path.exists():
            logger.info(f"Successfully pulled file to {pulled_path}")
            if tracker is not None:
                tracker.record_success(source_sink)
            return pulled_path

        logger.error(f"Failed to pull file from {source_sink.data_sink_name}")
    except Exception as e:  # pylint: disable=broad-except
        if tracker is not None and isinstance(e, SinkUnreachableError):
            tracker.record_failure(source_sink, e)
        logger.error(f"Error pulling file from {source_sink.data_sink_name}: {e}")
        Logs(
            log_level="ERROR",
            log_message={
                "event": "data_pull_from_sink_error",
                "message": f"Failed to pull file from source sink: {e}",
                "source_sink_name": source_sink.data_sink_name,
                "file_path": source_push.file_path,
            },
        ).insert(config_file)

    shutil.rmtree(temp_dir, ignore_errors=True)
    return None


def pull_file_from_source(
    source_result: FileSourceResult,
    config_file: Path,
    tracker: Optional[SinkHealthTracker] = None,
) -> Optional[Path]:
    """
    Pull a file from a remote data sink to a local temporary location.

    Candidates are tried in order until one pull succeeds. With a tracker,
    candidates whose endpoint is down in this run are skipped, and transport
    failures count towards marking an endpoint down.

    Args:
        source_result: FileSourceResult with source_type="remote"
        config_file: Path to the configuration file
        tracker: Optional per-run sink health tracker

    Returns:
        Path to the local temporary file, or None if every candidate failed
    """
    if source_result.source_type != "remote":
        raise ValueError("source_result must have source_type='remote'")

    if not source_result.remote_candidates:
        raise ValueError("source_result has no remote candidates")

    for source_sink, source_push in source_result.remote_candidates:
        if tracker is not None and not tracker.is_available(source_sink):
            logger.info(
                f"Not pulling from {source_sink.data_sink_name}: its endpoint "
                "is unreachable in this run"
            )
            continue

        pulled_path = _pull_from_sink(
            source_sink=source_sink,
            source_push=source_push,
            config_file=config_file,
            tracker=tracker,
        )
        if pulled_path is not None:
            return pulled_path

    return None


def push_file_to_sink(
    file_obj: File,
    data_sink: DataSink,
    data_source_name: str,
    project_id: str,
    site_id: str,
    modality: str,
    subject_id: str,
    config_file: Path,
    source_file_path: Optional[Path] = None,
    relative_path: Optional[str] = None,
) -> bool:
    """
    Dispatches the file push to the appropriate sink-specific handler.
    Only pushes if the file (by path and md5) has not already been
    pushed to this sink.

    Args:
        file_obj: The File object representing the file to push
        data_sink: The target DataSink
        data_source_name: Name of the data source
        project_id: Project ID
        site_id: Site ID
        modality: Data modality
        subject_id: Subject ID
        config_file: Path to the configuration file
        source_file_path: Optional path to use as source file. If None,
            uses file_obj.file_path. This allows pushing from a temporary
            file pulled from another data sink.
        relative_path: Optional relative path (from lochness_root) recorded
            at pull time. When provided, sinks use it to preserve the full
            PHOENIX directory structure (e.g. nested assets/ paths).
    """
    # Use provided source path or fall back to file_obj.file_path
    actual_file_path = source_file_path if source_file_path else file_obj.file_path

    sink_type = data_sink.data_sink_metadata.get("type")
    if not sink_type:
        msg = (
            f"Data sink {data_sink.data_sink_name} "
            "has no 'type' defined in its metadata."
        )
        logger.error(msg)
        Logs(
            log_level="ERROR",
            log_message={
                "event": "data_push_missing_sink_type",
                "message": msg,
                "data_sink_name": data_sink.data_sink_name,
                "project_id": data_sink.project_id,
                "site_id": data_sink.site_id,
            },
        ).insert(config_file)
        return False

    try:
        data_sink_i: Optional[DataSinkI] = get_sink_instance(data_sink)
        if data_sink_i is None:
            raise ModuleNotFoundError

        # Build push metadata, including the relative_path recorded at pull
        # time so sinks preserve the full PHOENIX directory structure
        # (e.g. nested assets/ paths from REDCap file attachments)
        push_metadata: Dict[str, Any] = {
            "data_source_name": data_source_name,
            "subject_id": subject_id,
            "site_id": site_id,
            "project_id": project_id,
            "file_name": file_obj.file_name,
            "file_size_mb": file_obj.file_size_mb,  # type: ignore
            "modality": modality,
        }

        if relative_path:
            push_metadata["relative_path"] = relative_path

        start_time = datetime.now()
        data_push: Optional[DataPush] = data_sink_i.push(
            file_to_push=actual_file_path,
            config_file=config_file,
            push_metadata=push_metadata,
        )
        end_time = datetime.now()
        push_time_s = int((end_time - start_time).total_seconds())

        if data_push:
            # Replace data_push's file_path and file_md5 with the original values
            data_push.file_path = str(file_obj.file_path)
            data_push.file_md5 = file_obj.md5  # type: ignore

            # Update file metadata to track data sink availability
            data_sink_id: int = data_sink.get_data_sink_id(config_file)  # type: ignore
            ds_location = f"ds:{data_sink_id}"

            # Build list of queries to execute in a single transaction
            queries: List[str] = []

            # 1. Record successful push in data_pushes table
            queries.append(data_push.to_sql_query())

            # 2. Remove the data sink location from old versions of this file
            # (the previous file at this path is no longer available at this sink)
            remove_old_query = File.remove_location_from_previous_versions_query(
                file_path=file_obj.file_path,
                current_md5=file_obj.md5,  # type: ignore
                location=ds_location,
            )
            queries.append(remove_old_query)

            # 3. Add the data sink location to the current file
            update_query = file_obj.add_available_at_query(ds_location)
            if update_query:
                queries.append(update_query)

            # Execute all queries in a single transaction
            db.execute_queries(
                config_file,
                queries,
                show_commands=False,
                silent=True,
            )

            Logs(
                log_level="INFO",
                log_message={
                    "event": "data_push_success",
                    "message": (
                        f"Successfully pushed {file_obj.file_name} to "
                        f"{data_sink.data_sink_name}."
                    ),
                    "file_path": str(file_obj.file_path),
                    "data_sink_name": data_sink.data_sink_name,
                    "project_id": data_sink.project_id,
                    "site_id": data_sink.site_id,
                    "push_time_s": push_time_s,
                },
            ).insert(config_file)
            return True
        else:
            Logs(
                log_level="ERROR",
                log_message={
                    "event": "data_push_failed",
                    "message": (
                        f"Failed to push {file_obj.file_name} to "
                        f"{data_sink.data_sink_name}."
                    ),
                    "file_path": str(file_obj.file_path),
                    "data_sink_name": data_sink.data_sink_name,
                    "project_id": data_sink.project_id,
                    "site_id": data_sink.site_id,
                },
            ).insert(config_file)
            return False

    except ModuleNotFoundError:
        logger.error(f"No push handler found for sink type: {sink_type}")
        Logs(
            log_level="ERROR",
            log_message={
                "event": "data_push_handler_not_found",
                "message": f"No push handler found for sink type: {sink_type}.",
                "sink_type": sink_type,
                "data_sink_name": data_sink.data_sink_name,
            },
        ).insert(config_file)
        return False

    except SinkUnreachableError:
        # The sink itself is down: let the caller count it towards marking
        # the endpoint unreachable.
        raise

    except Exception as e:  # pylint: disable=broad-except
        logger.error(
            f"Error pushing file {file_obj.file_name} to "
            f"{data_sink.data_sink_name}: {e}"
        )
        Logs(
            log_level="ERROR",
            log_message={
                "event": "data_push_exception",
                "message": (
                    f"Exception during push of {file_obj.file_name} to "
                    f"{data_sink.data_sink_name}."
                ),
                "file_path": str(file_obj.file_path),
                "data_sink_name": data_sink.data_sink_name,
                "error": str(e),
            },
        ).insert(config_file)
        return False


def cleanup_local_file_after_push(file_obj: File, config_file: Path) -> None:
    """
    Remove a locally sourced file after all required sink pushes succeed.

    Also removes the current hostname from the file's available_at metadata.
    """
    hostname_location = f"hn:{utils.get_hostname()}"

    if file_obj.file_path.exists():
        try:
            fs.remove(file_obj.file_path)
            logger.info(f"Removed local source file {file_obj.file_path}")
        except OSError as cleanup_error:
            logger.warning(
                f"Failed to remove local file {file_obj.file_path}: {cleanup_error}"
            )
            Logs(
                log_level="WARN",
                log_message={
                    "event": "data_push_local_file_cleanup_failed",
                    "message": "Failed to remove local source file after push.",
                    "file_path": str(file_obj.file_path),
                    "hostname_location": hostname_location,
                    "error": str(cleanup_error),
                },
            ).insert(config_file)
            return
    else:
        logger.warning(
            f"Local source file {file_obj.file_path} was already absent during cleanup"
        )

    update_query = file_obj.remove_location_from_current_file_query(
        hostname_location
    )
    if update_query:
        db.execute_queries(
            config_file,
            [update_query],
            show_commands=False,
            silent=True,
        )

    Logs(
        log_level="INFO",
        log_message={
            "event": "data_push_local_file_removed",
            "message": "Removed local source file after final sink push.",
            "file_path": str(file_obj.file_path),
            "hostname_location": hostname_location,
        },
    ).insert(config_file)


def resolve_file_scope(
    file_obj: File,
    config_file: Path,
) -> Tuple[Optional[str], Optional[str]]:
    """
    Determine project/site scope for a file version.

    Prefer DataPull scope for the matching file version. Fall back to
    file metadata when needed.
    """
    if file_obj.md5 is not None:
        data_pull = DataPull.get_most_recent_data_pull(
            config_file=config_file,
            file_path=str(file_obj.file_path),
            file_md5=file_obj.md5,
        )
        if data_pull is not None:
            return data_pull.project_id, data_pull.site_id

    project_id = file_obj.file_metadata.get("project_id")
    site_id = file_obj.file_metadata.get("site_id")
    return project_id, site_id


def cleanup_completed_local_files(
    config_file: Path,
    project_id: Optional[str] = None,
    site_id: Optional[str] = None,
) -> int:
    """
    Remove locally available files that are already fully pushed.

    This catches re-downloaded files (such as MindLAMP duplicates) whose
    file versions are already present in all active sinks and therefore do not
    appear in the normal files-to-push query.
    """
    hostname_location = f"hn:{utils.get_hostname()}"
    candidates = File.get_files_with_available_location(
        config_file=config_file,
        location=hostname_location,
    )

    cleaned_count = 0
    skipped_missing_scope = 0
    skipped_no_pushes = 0
    skipped_pending = 0

    for file_obj in candidates:
        file_project_id, file_site_id = resolve_file_scope(file_obj, config_file)

        if not file_project_id or not file_site_id:
            skipped_missing_scope += 1
            continue

        if project_id and file_project_id != project_id:
            continue
        if site_id and file_site_id != site_id:
            continue

        if not file_obj.has_any_pushes(config_file):
            skipped_no_pushes += 1
            continue

        if file_obj.has_pending_pushes(
            config_file=config_file,
            project_id=file_project_id,
            site_id=file_site_id,
        ):
            skipped_pending += 1
            continue

        cleanup_local_file_after_push(file_obj=file_obj, config_file=config_file)
        cleaned_count += 1

    logger.info(
        "Local cleanup sweep summary: "
        f"cleaned={cleaned_count}, "
        f"skipped_missing_scope={skipped_missing_scope}, "
        f"skipped_no_pushes={skipped_no_pushes}, "
        f"skipped_pending={skipped_pending}"
    )
    Logs(
        log_level="INFO",
        log_message={
            "event": "data_push_local_cleanup_sweep_complete",
            "message": "Finished cleanup sweep for locally available files.",
            "cleaned_count": cleaned_count,
            "skipped_missing_scope": skipped_missing_scope,
            "skipped_no_pushes": skipped_no_pushes,
            "skipped_pending": skipped_pending,
            "project_id": project_id,
            "site_id": site_id,
            "hostname_location": hostname_location,
        },
    ).insert(config_file)

    return cleaned_count


def simple_push_file_to_sink(file_path: Path):
    """
    Push a file to the appropriate data sink.

    This function retrieves the most recent file object and data pull related
    to the specified file path from the configuration file. It then identifies
    the matching data sink for the project's site, encrypts the file using the
    passphrase from the configuration, and pushes the file to the data sink.

    Parameters:
    - file_path (Path): The path of the file.

    Returns:
    - result: The result of the push operation, indicating success or failure.
    """

    config_file = utils.get_config_file_path()

    file_obj = File.get_most_recent_file_obj(config_file, file_path)

    if file_obj is None:
        raise FileNotFoundError(f"File {file_path} not found in the database.")

    data_pull = DataPull.get_most_recent_data_pull(
        config_file, str(file_obj.file_path), file_obj.md5  # type: ignore
    )

    if data_pull is None:
        raise ValueError(
            f"No data pull associated with file {file_obj.file_name} "
            f"(md5={file_obj.md5})."
        )

    data_sink = DataSink.get_matching_data_sink(
        config_file=config_file,
        site_id=data_pull.site_id,
        project_id=data_pull.project_id,
    )

    if data_sink is None:
        raise ValueError(
            f"No matching data sink found for site {data_pull.site_id} "
            f"and project {data_pull.project_id}."
        )

    result = push_file_to_sink(
        file_obj=file_obj,
        modality="unknown",
        data_sink=data_sink,
        data_source_name="unknown",
        project_id=data_pull.project_id,
        site_id=data_pull.site_id,
        subject_id=data_pull.subject_id,
        config_file=config_file,
        relative_path=data_pull.pull_metadata.get("relative_path"),
    )
    return result


def get_matching_data_sink_list(
    config_file: Path, project_id: Optional[str], site_id: Optional[str]
) -> List[DataSink]:
    """
    Retrieves a list of active data sinks based on the provided project and site IDs.

    Args:
        config_file (Path): Path to the configuration file.
        project_id (Optional[str]): Project ID to filter data sinks.
        site_id (Optional[str]): Site ID to filter data sinks.

    Returns:
        List[DataSink]: A list of active DataSink objects that match the criteria.
    """
    active_data_sinks = DataSink.get_all_data_sinks(
        config_file=config_file,
        active_only=True,
    )

    if project_id:
        active_data_sinks = [
            ds for ds in active_data_sinks if ds.project_id == project_id
        ]
    if site_id:
        active_data_sinks = [ds for ds in active_data_sinks if ds.site_id == site_id]

    if not active_data_sinks:
        logger.info("No active data sinks found.")
        Logs(
            log_level="INFO",
            log_message={
                "event": "data_push_no_active_sinks",
                "message": "No active data sinks found for push.",
                "project_id": project_id,
                "site_id": site_id,
            },
        ).insert(config_file)
        return []

    project_id_display = project_id or "ALL"
    site_id_display = site_id or "ALL"
    logger.info(
        f"Found {len(active_data_sinks)} active data sinks for "
        f"{project_id_display}::{site_id_display}."
    )
    Logs(
        log_level="INFO",
        log_message={
            "event": "data_push_active_sinks_found",
            "message": f"Found {len(active_data_sinks)} active data sinks.",
            "count": len(active_data_sinks),
            "project_id": project_id,
            "site_id": site_id,
        },
    ).insert(config_file)

    return active_data_sinks


def push_single_file(
    file_obj: File,
    data_sink: DataSink,
    data_sink_id: int,
    config_file: Path,
    project_id: Optional[str],
    site_id: Optional[str],
    tracker: Optional[SinkHealthTracker] = None,
) -> str:
    """
    Push one file version to one data sink, sourcing it locally or from
    another data sink.

    Returns:
        str: PUSH_OUTCOME_PUSHED, PUSH_OUTCOME_FAILED or PUSH_OUTCOME_SKIPPED.

    Raises:
        SinkUnreachableError: If the target data sink cannot be reached.
    """
    # Resolve where to source the file from
    source_result = resolve_file_source(
        file_obj=file_obj,
        config_file=config_file,
        target_data_sink_id=data_sink_id,
    )

    # Handle skip case - file not available on this instance
    if source_result.source_type == "skip":
        logger.info(f"Skipping file {file_obj.file_name}: {source_result.skip_reason}")
        Logs(
            log_level="INFO",
            log_message={
                "event": "data_push_file_skipped",
                "message": source_result.skip_reason,
                "file_path": str(file_obj.file_path),
                "data_sink_name": data_sink.data_sink_name,
                "project_id": project_id,
                "site_id": site_id,
            },
        ).insert(config_file)
        return PUSH_OUTCOME_SKIPPED

    # Determine source file path
    source_file_path: Optional[Path] = None
    temp_file_path: Optional[Path] = None

    if source_result.source_type == "local":
        source_file_path = source_result.file_path
    elif source_result.source_type == "remote":
        # Pull file from remote data sink
        temp_file_path = pull_file_from_source(
            source_result=source_result,
            config_file=config_file,
            tracker=tracker,
        )
        if temp_file_path is None:
            logger.error(
                f"Failed to pull file {file_obj.file_name} from remote source, skipping"
            )
            Logs(
                log_level="ERROR",
                log_message={
                    "event": "data_push_remote_pull_failed",
                    "message": "Failed to pull file from remote source",
                    "file_path": str(file_obj.file_path),
                    "source_sink_names": [
                        sink.data_sink_name
                        for sink, _ in source_result.remote_candidates
                    ],
                    "data_sink_name": data_sink.data_sink_name,
                },
            ).insert(config_file)
            return PUSH_OUTCOME_FAILED
        source_file_path = temp_file_path

    try:
        associated_data_pull = File.get_recent_data_pull(
            config_file=config_file,
            file_path=file_obj.file_path,
        )

        if associated_data_pull is None:
            logger.warning(
                f"No associated data pull found for file {file_obj.file_name}."
            )
            Logs(
                log_level="WARN",
                log_message={
                    "event": "data_push_no_associated_data_pull",
                    "message": (
                        f"No associated data pull found for file "
                        f"{file_obj.file_name}."
                    ),
                    "file_path": str(file_obj.file_path),
                    "data_sink_name": data_sink.data_sink_name,
                    "project_id": project_id,
                    "site_id": site_id,
                },
            ).insert(config_file)
            subject_id = "unknown"
            associated_modality = "unknown"
            associated_data_source_name = "unknown"
        else:
            associated_data_source = associated_data_pull.get_associated_data_source(
                config_file=config_file
            )
            subject_id = associated_data_pull.subject_id
            associated_data_source_name = associated_data_source.data_source_name
            associated_modality = associated_data_source.data_source_metadata.get(
                "modality", "unknown"
            )

        relative_path = None
        if associated_data_pull:
            relative_path = associated_data_pull.pull_metadata.get("relative_path")
        elif subject_id == "unknown":
            lochness_root: Path = config.parse(config_file, "general")[
                "lochness_root"
            ]  # type: ignore
            relative_path = str(file_obj.file_path.relative_to(lochness_root))

        push_succeeded = push_file_to_sink(
            file_obj=file_obj,
            data_sink=data_sink,
            data_source_name=associated_data_source_name,
            modality=associated_modality,
            project_id=data_sink.project_id,
            site_id=data_sink.site_id,
            subject_id=subject_id,
            config_file=config_file,
            source_file_path=source_file_path,
            relative_path=relative_path,
        )

        # The local copy is kept while any active sink (including one that is
        # down right now) still lacks this file version.
        if (
            push_succeeded
            and source_result.source_type == "local"
            and not file_obj.has_pending_pushes(
                config_file=config_file,
                project_id=data_sink.project_id,
                site_id=data_sink.site_id,
            )
        ):
            cleanup_local_file_after_push(
                file_obj=file_obj,
                config_file=config_file,
            )
    finally:
        # Clean up temporary file if we pulled from remote
        if temp_file_path and temp_file_path.exists():
            try:
                temp_dir = temp_file_path.parent
                fs.remove(temp_dir)
                logger.debug(f"Cleaned up temporary directory: {temp_dir}")
            except Exception as cleanup_error:  # pylint: disable=broad-except
                logger.warning(
                    f"Failed to clean up temp file {temp_file_path}: {cleanup_error}"
                )

    return PUSH_OUTCOME_PUSHED if push_succeeded else PUSH_OUTCOME_FAILED


def _defer_files(
    data_sink: DataSink,
    data_sink_id: int,
    deferred_count: int,
    tracker: SinkHealthTracker,
    config_file: Path,
) -> None:
    """Record that a down sink's remaining files are left for a later run."""
    tracker.stats_for(data_sink).deferred += deferred_count
    endpoint = tracker.endpoint_for(data_sink)
    logger.warning(
        f"Deferring {deferred_count} files for {data_sink.data_sink_name}: "
        f"endpoint {endpoint} is unreachable. They stay pending and will be "
        "pushed once it is back."
    )
    Logs(
        log_level="WARN",
        log_message={
            "event": "data_push_sink_deferred",
            "message": (
                f"Deferred {deferred_count} files: data sink endpoint is "
                "unreachable."
            ),
            "count": deferred_count,
            "endpoint": endpoint,
            "reason": tracker.unreachable_endpoints.get(endpoint),
            "data_sink_name": data_sink.data_sink_name,
            "data_sink_id": data_sink_id,
            "project_id": data_sink.project_id,
            "site_id": data_sink.site_id,
        },
    ).insert(config_file)


def push_to_data_sink(
    data_sink: DataSink,
    config_file: Path,
    project_id: Optional[str],
    site_id: Optional[str],
    tracker: SinkHealthTracker,
) -> None:
    """
    Push every pending file to one data sink.

    Files are isolated from each other: an error on one file is logged and
    counted, and the loop moves on. If the sink's endpoint is (or becomes)
    unreachable, the remaining files are deferred to a later run.
    """
    data_sink_id: int = data_sink.get_data_sink_id(config_file)  # type: ignore

    logger.debug(
        f"Processing data sink: {data_sink_id} "
        f"(Project ID: {data_sink.project_id}, "
        f"Site ID: {data_sink.site_id})"
    )

    files_to_push = File.get_files_to_push(
        config_file=config_file,
        project_id=data_sink.project_id,
        site_id=data_sink.site_id,
        data_sink_id=data_sink_id,
    )

    if not files_to_push:
        logger.info("No files found to push.")
        Logs(
            log_level="INFO",
            log_message={
                "event": "data_push_no_files_to_push",
                "message": "No files found in the database to push.",
                "project_id": project_id,
                "site_id": site_id,
                "data_sink_name": data_sink.data_sink_name,
                "data_sink_id": data_sink_id,
            },
        ).insert(config_file)
        return

    logger.info(f"Found {len(files_to_push)} files to push.")
    Logs(
        log_level="INFO",
        log_message={
            "event": "data_push_files_found_to_push",
            "message": f"Found {len(files_to_push)} files to push.",
            "count": len(files_to_push),
            "project_id": project_id,
            "site_id": site_id,
            "data_sink_name": data_sink.data_sink_name,
            "data_sink_id": data_sink_id,
        },
    ).insert(config_file)

    stats = tracker.stats_for(data_sink)

    for idx, file_obj in enumerate(files_to_push):
        # Probes the endpoint on first use; afterwards this is a cache lookup
        # that also catches a circuit breaker tripped by earlier files.
        if not tracker.is_available(data_sink):
            _defer_files(
                data_sink=data_sink,
                data_sink_id=data_sink_id,
                deferred_count=len(files_to_push) - idx,
                tracker=tracker,
                config_file=config_file,
            )
            break

        if idx % LOG_FREQUENCY == 0:
            logger.info(
                f"Attempting to push {file_obj.file_name} to "
                f"{data_sink.data_sink_name}..."
            )

        try:
            outcome = push_single_file(
                file_obj=file_obj,
                data_sink=data_sink,
                data_sink_id=data_sink_id,
                config_file=config_file,
                project_id=project_id,
                site_id=site_id,
                tracker=tracker,
            )
        except SinkUnreachableError as e:
            stats.failed += 1
            tracker.record_failure(data_sink, e)
            continue
        except Exception as e:  # pylint: disable=broad-except
            stats.failed += 1
            logger.exception(
                f"Unexpected error pushing {file_obj.file_name} to "
                f"{data_sink.data_sink_name}: {e}"
            )
            Logs(
                log_level="ERROR",
                log_message={
                    "event": "data_push_exception",
                    "message": (
                        f"Exception during push of {file_obj.file_name} to "
                        f"{data_sink.data_sink_name}."
                    ),
                    "file_path": str(file_obj.file_path),
                    "data_sink_name": data_sink.data_sink_name,
                    "error": str(e),
                },
            ).insert(config_file)
            continue

        if outcome == PUSH_OUTCOME_PUSHED:
            stats.pushed += 1
            tracker.record_success(data_sink)
        elif outcome == PUSH_OUTCOME_SKIPPED:
            stats.skipped += 1
        else:
            stats.failed += 1

    Logs(
        log_level="INFO",
        log_message={
            "event": "data_push_complete",
            "message": "Finished data push process.",
            "project_id": project_id,
            "site_id": site_id,
            "data_sink_name": data_sink.data_sink_name,
            "data_sink_id": data_sink_id,
            **asdict(stats),
        },
    ).insert(config_file)


def push_all_data(
    config_file: Path,
    project_id: Optional[str],
    site_id: Optional[str],
) -> SinkHealthTracker:
    """
    Function to push data to all active data sinks.

    A sink that is down, or that errors, does not stop the others: its files
    stay pending in the database and are pushed on a later run, from the local
    copy or from another data sink holding them.

    Args:
        config_file (Path): Path to the configuration file.
        project_id (Optional[str]): Project ID to filter data sinks.
            If None, all projects are processed.
        site_id (Optional[str]): Site ID to filter data sinks.
            If None, all sites are processed.

    Returns:
        SinkHealthTracker: Per-sink outcome of the run. Use `has_problems()`
            to tell whether any file was left unpushed.
    """
    Logs(
        log_level="INFO",
        log_message={
            "event": "data_push_start",
            "message": "Starting data push process.",
            "project_id": project_id,
            "site_id": site_id,
        },
    ).insert(config_file)

    tracker = SinkHealthTracker(config_file=config_file)

    active_data_sinks = get_matching_data_sink_list(config_file, project_id, site_id)
    if not active_data_sinks:
        logger.info("No active data sinks found, skipping data push.")
        return tracker

    for active_data_sink in active_data_sinks:
        try:
            push_to_data_sink(
                data_sink=active_data_sink,
                config_file=config_file,
                project_id=project_id,
                site_id=site_id,
                tracker=tracker,
            )
        except Exception as e:  # pylint: disable=broad-except
            sink_name = getattr(active_data_sink, "data_sink_name", "unknown")
            tracker.run_errors.append(f"{sink_name}: {e}")
            logger.exception(f"Error processing data sink {sink_name}: {e}")
            Logs(
                log_level="ERROR",
                log_message={
                    "event": "data_push_sink_error",
                    "message": f"Error processing data sink {sink_name}.",
                    "data_sink_name": sink_name,
                    "project_id": project_id,
                    "site_id": site_id,
                    "error": str(e),
                },
            ).insert(config_file)

    try:
        cleaned_count = cleanup_completed_local_files(
            config_file=config_file,
            project_id=project_id,
            site_id=site_id,
        )
        if cleaned_count > 0:
            logger.info(
                f"Post-push cleanup sweep removed {cleaned_count} local files "
                "that were already fully pushed."
            )
    except Exception as e:  # pylint: disable=broad-except
        tracker.run_errors.append(f"cleanup sweep: {e}")
        logger.exception(f"Post-push cleanup sweep failed: {e}")

    summary = tracker.summary()
    logger.info(f"Data push run summary: {summary}")
    Logs(
        log_level="WARN" if tracker.has_problems() else "INFO",
        log_message={
            "event": "data_push_run_summary",
            "message": "Finished pushing to all data sinks.",
            "project_id": project_id,
            "site_id": site_id,
            "has_problems": tracker.has_problems(),
            **summary,
        },
    ).insert(config_file)

    return tracker


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Push data to all or specific data sinks."
    )
    parser.add_argument(
        "--project_id",
        "-p",
        type=str,
        default=None,
        help="Project ID to push data for (optional, defaults to all projects)",
    )
    parser.add_argument(
        "--site_id",
        "-s",
        type=str,
        default=None,
        help="Site ID to push data for (optional, defaults to all sites)",
    )
    args = parser.parse_args()

    config_file = utils.get_config_file_path()
    if not config_file.exists():
        logger.error(f"Configuration file {config_file} does not exist.")
        sys.exit(1)

    logs.configure_logging(
        config_file=config_file,
        module_name=MODULE_NAME,
        logger=logger,
        noisy_modules=NOISY_MODULES,
    )

    logger.info("Starting data push...")
    logger.debug(f"Using configuration file: {config_file}")

    project_id: Optional[str] = args.project_id
    site_id: Optional[str] = args.site_id

    logger.debug(f"Project ID: {project_id or 'ALL'}, Site ID: {site_id or 'ALL'}")

    run_tracker = push_all_data(
        config_file=config_file, project_id=project_id, site_id=site_id
    )

    logger.info("Finished data push.")

    if run_tracker.has_problems():
        logger.error(
            "Some files could not be pushed; they stay pending for the next run. "
            f"Summary: {run_tracker.summary()}"
        )
        sys.exit(EXIT_CODE_INCOMPLETE_PUSH)
