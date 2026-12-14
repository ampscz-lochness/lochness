"""
Implementation of a data sink for local and remote filesystems using rsync.
"""

import json
import logging
import shlex
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from lochness.helpers import hash as hash_helper
from lochness.helpers.timer import Timer
from lochness.models.data_push import DataPush
from lochness.models.keystore import KeyStore
from lochness.models.logs import Logs
from lochness.sinks.data_sink_i import DataSinkI, SinkUnreachableError

logger = logging.getLogger(__name__)

# Fail fast on a dead SSH host instead of waiting for the kernel's TCP
# timeout (~2 minutes per file).
SSH_CONNECT_TIMEOUT_S = 30
# Upper bound for the health probe (ssh + `test` on the destination).
HEALTH_CHECK_TIMEOUT_S = 60
# Backstop for a single rsync process. rsync's own --timeout only covers
# I/O inactivity; this also covers hangs such as a stalled CIFS mount.
RSYNC_PROCESS_TIMEOUT_S = 60 * 60

# rsync exit codes that mean "could not talk to the other side", as opposed
# to a problem with the file being transferred:
#   5  error starting client-server protocol
#   10 error in socket I/O
#   12 error in rsync protocol data stream (e.g. ssh could not connect)
#   30 timeout in data send/receive
#   35 timeout waiting for daemon connection
#   255 remote shell (ssh) failed
RSYNC_UNREACHABLE_EXIT_CODES = {5, 10, 12, 30, 35, 255}

# Health probe run (locally, or over SSH) against a sink's base directory.
# It checks reachability only: the directory exists and can be traversed, or
# does not exist yet but its parent does (rsync --mkpath / mkdir create it).
# It deliberately does NOT require the base directory to be writable: pushes
# write into project subdirectories below it, which can have different owners
# (e.g. a base owned by another user, with drwxr-x--- for the group). Write
# permission problems surface per file as ordinary rsync failures instead.
# Exits _PROBE_FAILED_EXIT_CODE with the reason on stderr; any other non-zero
# code comes from sh or ssh themselves.
_PROBE_FAILED_EXIT_CODE = 3
_REACHABLE_DIR_SCRIPT = (
    'if [ -e "$1" ]; then '
    '[ -d "$1" ] || { echo "exists but is not a directory" >&2; exit 3; }; '
    '[ -x "$1" ] || { echo "directory cannot be traversed (no search permission)" >&2; exit 3; }; '
    'else '
    '[ -d "$(dirname "$1")" ] || { echo "neither the directory nor its parent exists" >&2; exit 3; }; '
    'fi'
)


@dataclass
class _ConnectionInfo:
    """Where and how a FilesystemSink writes, from its keystore entry."""

    destination_path: str
    ssh_host: Optional[str]
    ssh_user: Optional[str]
    ssh_key_path: Optional[str]
    ssh_port: int
    remote_rsync_bin_path: Optional[str]

    @property
    def is_remote(self) -> bool:
        """True when the destination is reached over SSH."""
        return bool(self.ssh_host and self.ssh_user)


def build_ssh_options(ssh_key_path: Optional[str], ssh_port: int) -> List[str]:
    """
    Build the ssh arguments shared by rsync transfers and health probes.

    BatchMode stops ssh from ever waiting on a password prompt, and the
    keepalive options drop a connection that silently stops responding.
    """
    options = ["ssh"]
    if ssh_key_path:
        options.extend(["-i", ssh_key_path])
    options.extend(
        [
            "-p",
            str(ssh_port),
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={SSH_CONNECT_TIMEOUT_S}",
            "-o",
            "ServerAliveInterval=30",
            "-o",
            "ServerAliveCountMax=4",
        ]
    )
    return options


class FilesystemSink(DataSinkI):
    """
    A concrete implementation of a data sink for local/remote filesystems.

    This class implements the abstract methods defined in DataSinkI
    to push data to a filesystem destination using rsync. Rsync is chosen
    because it handles both small and large files efficiently, supports
    incremental transfers, and works seamlessly with both local and
    remote (SSH) destinations.
    """

    def _validate_rsync_available(self) -> None:
        """
        Validates that rsync is available on the system.

        Raises:
            RuntimeError: If rsync is not found in the system PATH.
        """
        if shutil.which("rsync") is None:
            raise RuntimeError(
                "rsync is not available on this system. "
                "Please install rsync to use the FilesystemSink."
            )

    def _get_connection_info(self, config_file: Path) -> _ConnectionInfo:
        """
        Read the sink's destination and SSH settings from the keystore.

        Raises:
            ValueError: If the sink metadata or keystore entry is incomplete.
        """
        filesystem_metadata = self.data_sink.data_sink_metadata
        keystore_name: Optional[str] = filesystem_metadata.get("keystore_name")

        if not keystore_name:
            logger.error(
                f"Missing filesystem configuration (keystore_name) "
                f"for sink {self.data_sink.data_sink_name}"
            )
            logger.debug(f"Data sink metadata: {filesystem_metadata}")
            raise ValueError("Missing filesystem configuration in data sink metadata.")

        keystore_data = KeyStore.retrieve_keystore(
            key_name=keystore_name,
            project_id=self.data_sink.project_id,
            config_file=config_file,
        )

        if not keystore_data:
            logger.error(
                f"Failed to retrieve keystore data for {keystore_name} "
                f"in project {self.data_sink.project_id}"
            )
            raise ValueError("Keystore data not found for the specified keystore name.")

        logger.debug(f"Retrieved keystore data for {keystore_name}")

        keystore_value: Dict[str, Any] = json.loads(keystore_data.key_value)
        destination_path: Optional[str] = keystore_value.get("destination_path")

        if not destination_path:
            logger.error(
                f"Missing destination_path in keystore for sink "
                f"{self.data_sink.data_sink_name}"
            )
            raise ValueError("Missing destination_path in filesystem credentials.")

        return _ConnectionInfo(
            destination_path=destination_path,
            ssh_host=keystore_value.get("ssh_host"),
            ssh_user=keystore_value.get("ssh_user"),
            ssh_key_path=keystore_value.get("ssh_key_path"),
            ssh_port=int(keystore_value.get("ssh_port", 22)),
            remote_rsync_bin_path=keystore_value.get("remote_rsync_bin_path"),
        )

    def endpoint_key(self, config_file: Path) -> str:
        """
        Identify the host and destination directory this sink writes to.

        Sinks writing to the same directory on one SSH host share a key, so a
        run checks it once and treats an outage as affecting all of them.
        """
        try:
            info = self._get_connection_info(config_file)
        except Exception:  # pylint: disable=broad-except
            return super().endpoint_key(config_file)

        if info.is_remote:
            return (
                f"ssh:{info.ssh_user}@{info.ssh_host}:{info.ssh_port}"
                f":{info.destination_path}"
            )
        return f"local:{info.destination_path}"

    def check_health(self, config_file: Path) -> Tuple[bool, str]:
        """
        Check that the destination is reachable.

        Remote sinks are probed over SSH with the same options rsync uses;
        local sinks are probed in a subprocess, so a stalled network mount
        times out instead of hanging this process.
        """
        try:
            info = self._get_connection_info(config_file)
        except Exception as e:  # pylint: disable=broad-except
            return False, f"Sink configuration error: {e}"

        if info.is_remote:
            remote_command = (
                f"sh -c {shlex.quote(_REACHABLE_DIR_SCRIPT)} "
                f"sh {shlex.quote(info.destination_path)}"
            )
            command = build_ssh_options(info.ssh_key_path, info.ssh_port) + [
                f"{info.ssh_user}@{info.ssh_host}",
                remote_command,
            ]
            target = f"{info.ssh_user}@{info.ssh_host}:{info.destination_path}"
        else:
            command = ["sh", "-c", _REACHABLE_DIR_SCRIPT, "sh", info.destination_path]
            target = info.destination_path

        try:
            result = subprocess.run(
                command,
                shell=False,
                capture_output=True,
                text=True,
                check=False,
                timeout=HEALTH_CHECK_TIMEOUT_S,
            )
        except subprocess.TimeoutExpired:
            return False, (
                f"Health check of {target} timed out after {HEALTH_CHECK_TIMEOUT_S}s"
            )
        except OSError as e:
            return False, f"Health check of {target} could not run: {e}"

        if result.returncode == 0:
            return True, ""

        if info.is_remote and result.returncode == 255:
            return False, f"SSH to {target} failed: {result.stderr.strip()}"

        if result.returncode == _PROBE_FAILED_EXIT_CODE:
            return False, f"Destination {target}: {result.stderr.strip()}"

        return False, (
            f"Health check of {target} failed "
            f"(exit code {result.returncode}): {result.stderr.strip()}"
        )

    def _build_rsync_command(
        self,
        source_path: Path | str,
        destination: str,
        ssh_key_path: Optional[str] = None,
        ssh_port: int = 22,
        remote_rsync_bin_path: Optional[str] = None,
    ) -> List[str]:
        """
        Builds the rsync command with appropriate options.

        Args:
            source_path (Path | str): The local path, or the remote
                `user@host:path`, to sync from.
            destination (str): The destination path (local or remote).
            ssh_key_path (Optional[str]): Path to SSH private key for remote.
            ssh_port (int): SSH port number for remote destinations.
            remote_rsync_bin_path (Optional[str]): Path to rsync binary on remote system.

        Returns:
            List[str]: The rsync command as a list of arguments.
        """
        command = [
            "rsync",
            "-avz",  # archive, verbose, compress
            "--mkpath",  # create destination path (rsync 3.2.3+)
            "--progress",
            "--partial",  # keep partially transferred files
            "--timeout=300",  # 5 minute I/O timeout
            "--chmod=D775,F644",  # set directories to 775, files to 644
        ]

        # Set umask 002 on the remote side so that directories created by
        # --mkpath get group-write (775).  --mkpath-created directories are
        # not part of the file list, so --chmod has no effect on them
        rsync_bin = remote_rsync_bin_path or "rsync"
        command.append(f"--rsync-path=umask 002 && {rsync_bin}")

        # Always set the remote shell, so connect timeouts and BatchMode apply
        # to every remote transfer. rsync ignores it for local-only copies.
        command.extend(["-e", " ".join(build_ssh_options(ssh_key_path, ssh_port))])

        command.extend([str(source_path), destination])

        return command

    def _execute_rsync(
        self,
        command: List[str],
    ) -> subprocess.CompletedProcess:
        """
        Executes the rsync command.

        Args:
            command (List[str]): The rsync command to execute.

        Returns:
            subprocess.CompletedProcess: The result of the rsync execution.

        Raises:
            SinkUnreachableError: If rsync could not reach the other side
                (connection, protocol or timeout failure).
            RuntimeError: If rsync fails for any other reason.
        """
        logger.debug(f"Executing rsync command: {' '.join(command)}")

        try:
            result = subprocess.run(
                command,
                shell=False,
                capture_output=True,
                text=True,
                check=False,
                timeout=RSYNC_PROCESS_TIMEOUT_S,
            )
        except subprocess.TimeoutExpired as e:
            error_msg = f"rsync did not finish within {RSYNC_PROCESS_TIMEOUT_S}s"
            logger.error(error_msg)
            raise SinkUnreachableError(error_msg) from e

        if result.returncode != 0:
            error_msg = (
                f"rsync failed with return code {result.returncode}: "
                f"{result.stderr}"
            )
            logger.error(error_msg)
            if result.returncode in RSYNC_UNREACHABLE_EXIT_CODES:
                raise SinkUnreachableError(error_msg)
            raise RuntimeError(error_msg)

        logger.debug(f"rsync stdout: {result.stdout}")
        return result

    def push(
        self,
        file_to_push: Path,
        push_metadata: Dict[str, str],
        config_file: Path,
    ) -> DataPush:
        """
        Pushes data to the filesystem sink using rsync.

        Args:
            file_to_push (Path): The path to the file to be pushed.
            push_metadata (Dict[str, str]): Metadata associated with the push.
            config_file (Path): Path to the configuration file.

        Returns:
            DataPush: An instance of DataPush if successful.

        Raises:
            ValueError: If required configuration is missing.
            SinkUnreachableError: If the destination cannot be reached.
            RuntimeError: If rsync is not available or fails.
        """
        self._validate_rsync_available()

        info = self._get_connection_info(config_file)
        destination_path = info.destination_path

        # Build the destination directory structure.
        # Use the pre-computed relative path when available (preserves nested
        # PHOENIX directory structure, e.g. REDCap assets/ subdirectories).
        # Fall back to constructing the path from individual metadata fields.
        if push_metadata.get("relative_path"):
            # relative_path already includes the filename
            object_name = push_metadata["relative_path"]
            # Destination directory is the parent of the full relative path
            dest_relative_dir = str(Path(object_name).parent)
        else:
            project_name_cap = (
                self.data_sink.project_id[:1].upper()
                + self.data_sink.project_id[1:].lower()
            )
            dest_relative_dir = (
                f"{project_name_cap}/PHOENIX/PROTECTED/"
                f"{project_name_cap}{self.data_sink.site_id}/raw/"
                f"{push_metadata.get('subject_id', 'unknown')}/"
                f"{push_metadata.get('modality', 'unknown')}/"
            )
            object_name = f"{dest_relative_dir}{file_to_push.name}"

        # Construct full destination path
        if info.is_remote:
            # Remote destination via SSH
            full_destination = (
                f"{info.ssh_user}@{info.ssh_host}:"
                f"{destination_path}/{dest_relative_dir}/"
            )
        else:
            # Local destination
            full_destination_path = Path(destination_path) / dest_relative_dir
            full_destination_path.mkdir(parents=True, exist_ok=True)
            full_destination = str(full_destination_path) + "/"

        try:
            with Timer() as timer:
                command = self._build_rsync_command(
                    source_path=file_to_push,
                    destination=full_destination,
                    ssh_key_path=info.ssh_key_path,
                    ssh_port=info.ssh_port,
                    remote_rsync_bin_path=info.remote_rsync_bin_path,
                )
                self._execute_rsync(command)

        except Exception as e:
            log_message = (
                f"Failed to push file {file_to_push} to filesystem "
                f"destination {full_destination}: {e}"
            )
            logger.error(log_message)
            logger.debug(f"destination_path: {destination_path}")
            Logs(
                log_level="ERROR",
                log_message={
                    "event": "filesystem_push_error",
                    "message": log_message,
                    "data_sink_name": self.data_sink.data_sink_name,
                    "project_id": self.data_sink.project_id,
                    "site_id": self.data_sink.site_id,
                    "file_path": str(file_to_push),
                    "sink_unreachable": isinstance(e, SinkUnreachableError),
                },
            ).insert(config_file)
            raise

        merged_push_metadata = {
            **push_metadata,
            "object_name": object_name,
            "destination_path": destination_path,
            "ssh_host": info.ssh_host if info.ssh_host else "local",
            "is_remote": bool(info.ssh_host),
        }

        data_push = DataPush(
            data_sink_id=self.data_sink.get_data_sink_id(  # type: ignore
                config_file=config_file
            ),
            file_path=str(file_to_push),
            file_md5=hash_helper.compute_fingerprint(file_to_push),
            push_time_s=int(timer.duration) if timer.duration is not None else 0,
            push_metadata=merged_push_metadata,
            push_timestamp=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        )

        return data_push

    def pull(
        self,
        data_push: DataPush,
        destination_path: Path,
        config_file: Path,
    ) -> Optional[Path]:
        """
        Pulls data from the filesystem sink using rsync.

        Args:
            data_push (DataPush): The DataPush object containing push metadata.
            destination_path (Path): The local path where the file will be saved.
            config_file (Path): Path to the configuration file.

        Returns:
            Optional[Path]: The path to the downloaded file if successful, None otherwise.

        Raises:
            SinkUnreachableError: If the sink cannot be reached.
        """
        # Validate that the DataPush is associated with this DataSink
        current_data_sink_id = self.data_sink.get_data_sink_id(config_file=config_file)
        if data_push.data_sink_id != current_data_sink_id:
            error_msg = (
                f"DataPush (data_sink_id={data_push.data_sink_id}) is not associated "
                f"with this DataSink (data_sink_id={current_data_sink_id}, "
                f"name='{self.data_sink.data_sink_name}'). Cannot pull file."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

        self._validate_rsync_available()

        info = self._get_connection_info(config_file)
        destination_base_path = info.destination_path

        # Extract object name from push metadata
        object_name: Optional[str] = data_push.push_metadata.get("object_name")

        if not object_name:
            logger.error(
                f"Missing object_name in DataPush metadata for data_push {data_push}"
            )
            raise ValueError("Missing object_name in DataPush metadata.")

        # Construct source path (where the file was pushed)
        source_path: Path | str
        if info.is_remote:
            # Remote source via SSH
            source_path = (
                f"{info.ssh_user}@{info.ssh_host}:"
                f"{destination_base_path}/{object_name}"
            )
        else:
            # Local source
            source_path = Path(destination_base_path) / object_name

        # Ensure the destination directory exists
        destination_path.parent.mkdir(parents=True, exist_ok=True)

        try:
            with Timer() as timer:
                command = self._build_rsync_command(
                    source_path=source_path,
                    destination=str(destination_path),
                    ssh_key_path=info.ssh_key_path,
                    ssh_port=info.ssh_port,
                    remote_rsync_bin_path=info.remote_rsync_bin_path,
                )
                self._execute_rsync(command)

            logger.info(
                f"Successfully pulled file from filesystem to "
                f"{destination_path} in {timer.duration:.2f}s"
            )
            return destination_path

        except Exception as e:
            log_message = (
                f"Failed to pull file from filesystem source {source_path}: {e}"
            )
            logger.error(log_message)

            Logs(
                log_level="ERROR",
                log_message={
                    "event": "filesystem_pull_error",
                    "message": log_message,
                    "data_sink_name": self.data_sink.data_sink_name,
                    "project_id": self.data_sink.project_id,
                    "site_id": self.data_sink.site_id,
                    "destination_path": str(destination_path),
                    "sink_unreachable": isinstance(e, SinkUnreachableError),
                },
            ).insert(config_file)
            raise
