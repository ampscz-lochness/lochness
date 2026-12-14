"""
Implementation of a data sink for MinIO object storage.
"""
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

import certifi
import urllib3
from minio import Minio
from minio.error import S3Error, ServerError

from lochness.helpers import hash as hash_helper
from lochness.helpers.timer import Timer
from lochness.models.data_push import DataPush
from lochness.models.keystore import KeyStore
from lochness.models.logs import Logs
from lochness.sinks.data_sink_i import DataSinkI, SinkUnreachableError

logger = logging.getLogger(__name__)

# The MinIO client defaults to a 300s connect timeout with 5 retries, i.e. up
# to ~30 minutes per file against a dead server. Fail much faster instead.
MINIO_CONNECT_TIMEOUT_S = 30
MINIO_READ_TIMEOUT_S = 300
MINIO_HEALTH_CHECK_CONNECT_TIMEOUT_S = 15
MINIO_HEALTH_CHECK_READ_TIMEOUT_S = 30


def is_minio_transport_error(error: BaseException) -> bool:
    """
    Whether an error means the MinIO server could not be reached.

    Network failures surface as urllib3 errors (e.g. MaxRetryError wrapping a
    connect timeout); a server that keeps answering 5xx is treated the same.
    S3 errors such as AccessDenied or NoSuchKey are not transport errors.
    """
    if isinstance(error, urllib3.exceptions.HTTPError):
        return True
    if isinstance(error, ServerError):
        return error.status_code >= 500
    return False


@dataclass
class _MinioConnectionInfo:
    """Where and how a MinioSink writes, from its metadata and keystore."""

    endpoint_url: str
    access_key: str
    secret_key: str
    bucket_name: str

    @property
    def host(self) -> str:
        """host[:port] as the Minio client expects it."""
        parsed_url = urlparse(self.endpoint_url)
        endpoint = parsed_url.hostname or ""
        if parsed_url.port:
            endpoint = f"{endpoint}:{parsed_url.port}"
        return endpoint

    @property
    def secure(self) -> bool:
        """Whether to use TLS."""
        return urlparse(self.endpoint_url).scheme == "https"


def _build_http_client(
    connect_timeout: float,
    read_timeout: float,
    connect_retries: int,
    total_retries: int,
) -> urllib3.PoolManager:
    """
    Same HTTP client the Minio library builds by default, with bounded
    timeouts and connection retries.
    """
    return urllib3.PoolManager(
        timeout=urllib3.Timeout(connect=connect_timeout, read=read_timeout),
        maxsize=10,
        cert_reqs="CERT_REQUIRED",
        ca_certs=os.environ.get("SSL_CERT_FILE") or certifi.where(),
        retries=urllib3.Retry(
            total=total_retries,
            connect=connect_retries,
            backoff_factor=0.2,
            status_forcelist=[500, 502, 503, 504],
        ),
    )


class MinioSink(DataSinkI):
    """
    A concrete implementation of a data sink for MinIO.

    This class implements the abstract methods defined in DataSinkI
    to push data to a MinIO server.
    """

    def _get_connection_info(self, config_file: Path) -> _MinioConnectionInfo:
        """
        Read the bucket from the sink metadata and credentials from the keystore.

        Raises:
            ValueError: If the configuration or credentials are incomplete.
        """
        minio_metadata = self.data_sink.data_sink_metadata
        bucket_name: Optional[str] = minio_metadata.get("bucket_name")
        keystore_name: Optional[str] = minio_metadata.get("keystore_name")

        if not all([bucket_name, keystore_name]):
            logger.error(
                f"Missing MinIO configuration (bucket_name, or "
                f"keystore_name) for sink {self.data_sink.data_sink_name}"
            )
            logger.debug(
                f"Data sink metadata: {minio_metadata}"
            )
            raise ValueError(
                "Missing MinIO configuration in data sink metadata."
            )

        keystore_data = KeyStore.retrieve_keystore(
            key_name=keystore_name,  # type: ignore
            project_id=self.data_sink.project_id,
            config_file=config_file,
        )

        if not keystore_data:
            logger.error(
                f"Failed to retrieve keystore data for {keystore_name} "
                f"in project {self.data_sink.project_id}"
            )
            raise ValueError(
                "Keystore data not found for the specified keystore name."
            )

        logger.debug(
            f"Retrieved keystore data for {keystore_name} "
        )

        keystore_value: Dict[str, Any] = json.loads(keystore_data.key_value)
        access_key: Optional[str] = keystore_value.get("access_key", None)
        secret_key: Optional[str] = keystore_value.get("secret_key", None)
        endpoint_url: Optional[str] = keystore_value.get("endpoint_url", None)

        if not all([access_key, secret_key, endpoint_url]):
            logger.error(
                "Missing MinIO credentials (access_key, secret_key, or endpoint_url) in "
                f"KeyStore for sink {self.data_sink.data_sink_name}"
            )
            raise ValueError(
                "Missing MinIO credentials in KeyStore."
            )

        return _MinioConnectionInfo(
            endpoint_url=endpoint_url,  # type: ignore
            access_key=access_key,  # type: ignore
            secret_key=secret_key,  # type: ignore
            bucket_name=bucket_name,  # type: ignore
        )

    def _client(self, info: _MinioConnectionInfo, probe: bool = False) -> Minio:
        """
        Build a Minio client with bounded timeouts.

        Args:
            info: Connection settings.
            probe: Use the short timeouts and no retries of a health check.
        """
        if probe:
            http_client = _build_http_client(
                connect_timeout=MINIO_HEALTH_CHECK_CONNECT_TIMEOUT_S,
                read_timeout=MINIO_HEALTH_CHECK_READ_TIMEOUT_S,
                connect_retries=0,
                total_retries=0,
            )
        else:
            http_client = _build_http_client(
                connect_timeout=MINIO_CONNECT_TIMEOUT_S,
                read_timeout=MINIO_READ_TIMEOUT_S,
                connect_retries=1,
                total_retries=5,
            )
        return Minio(
            endpoint=info.host,
            access_key=info.access_key,
            secret_key=info.secret_key,
            secure=info.secure,
            http_client=http_client,
        )

    def endpoint_key(self, config_file: Path) -> str:
        """Identify the server and bucket this sink writes to."""
        try:
            info = self._get_connection_info(config_file)
        except Exception:  # pylint: disable=broad-except
            return super().endpoint_key(config_file)
        return f"minio:{info.host}/{info.bucket_name}"

    def check_health(self, config_file: Path) -> Tuple[bool, str]:
        """Check that the server answers and the bucket exists."""
        try:
            info = self._get_connection_info(config_file)
        except Exception as e:  # pylint: disable=broad-except
            return False, f"Sink configuration error: {e}"

        target = f"{info.endpoint_url} (bucket {info.bucket_name})"
        try:
            if self._client(info, probe=True).bucket_exists(info.bucket_name):
                return True, ""
            return False, f"Bucket does not exist on {target}"
        except S3Error as e:
            return False, f"MinIO refused the health check on {target}: {e.code}"
        except Exception as e:  # pylint: disable=broad-except
            if is_minio_transport_error(e):
                return False, f"MinIO server {target} is unreachable: {e}"
            return False, f"Health check of {target} failed: {e}"

    def push(
        self,
        file_to_push: Path,
        push_metadata: Dict[str, str],
        config_file: Path,
    ) -> DataPush:
        """
        Pushes data to the MinIO sink.

        Args:
            file_to_push (Path): The path to the file to be pushed.
            push_metadata (Dict[str, str]): Metadata associated with the push.
            config_file (str): Path to the configuration file.

        Returns:
            DataPush: An instance of DataPush if successful, None otherwise.

        Raises:
            SinkUnreachableError: If the MinIO server cannot be reached.
        """
        info = self._get_connection_info(config_file)
        bucket_name = info.bucket_name
        endpoint_url = info.endpoint_url

        # Use the pre-computed relative path when available (preserves nested
        # PHOENIX directory structure, e.g. REDCap assets/ subdirectories).
        # Fall back to constructing the path from individual metadata fields.
        object_name: str
        if push_metadata.get("relative_path"):
            object_name = push_metadata["relative_path"]
        else:
            project_name_cap = (
                self.data_sink.project_id[:1].upper() + self.data_sink.project_id[1:].lower()
            )
            object_name = (
                f"{project_name_cap}/PHOENIX/PROTECTED/"
                f"{project_name_cap}{self.data_sink.site_id}/raw/"
                f"{push_metadata.get('subject_id', 'unknown')}/"
                f"{push_metadata.get('modality', 'unknown')}/"
                f"{file_to_push.name}"
            )

        try:
            with Timer() as timer:
                client = self._client(info)
                client.fput_object(bucket_name, object_name, str(file_to_push))
        except Exception as e:  # pylint: disable=broad-except
            unreachable = is_minio_transport_error(e)
            log_message = (
                f"Failed to push file {file_to_push} to MinIO bucket {bucket_name}: {e}"
            )
            logger.error(log_message)
            logger.debug(
                f"endpoint_url: {endpoint_url}"
            )
            Logs(
                log_level="ERROR",
                log_message={
                    "event": "minio_push_error",
                    "message": log_message,
                    "data_sink_name": self.data_sink.data_sink_name,
                    "project_id": self.data_sink.project_id,
                    "site_id": self.data_sink.site_id,
                    "file_path": str(file_to_push),
                    "sink_unreachable": unreachable,
                },
            ).insert(config_file)
            if unreachable:
                raise SinkUnreachableError(log_message) from e
            raise e

        data_push = DataPush(
            data_sink_id=self.data_sink.get_data_sink_id(config_file=config_file),  # type: ignore
            file_path=str(file_to_push),
            file_md5=hash_helper.compute_fingerprint(file_to_push),
            push_time_s=int(timer.duration) if timer.duration is not None else 0,
            push_metadata={
                "object_name": object_name,
                "bucket_name": bucket_name,
                "endpoint_url": endpoint_url,
            },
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
        Pulls data from the MinIO sink.

        Args:
            data_push (DataPush): The DataPush object containing push metadata.
            destination_path (Path): The local path where the file will be saved.
            config_file (Path): Path to the configuration file.

        Returns:
            Optional[Path]: The path to the downloaded file if successful, None otherwise.

        Raises:
            SinkUnreachableError: If the MinIO server cannot be reached.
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

        info = self._get_connection_info(config_file)
        bucket_name = info.bucket_name

        # Extract object name from push metadata
        object_name: Optional[str] = data_push.push_metadata.get("object_name")

        if not object_name:
            logger.error(
                f"Missing object_name in DataPush metadata for data_push {data_push}"
            )
            raise ValueError("Missing object_name in DataPush metadata.")

        # Ensure the destination directory exists
        destination_path.parent.mkdir(parents=True, exist_ok=True)

        try:
            with Timer() as timer:
                client = self._client(info)
                client.fget_object(
                    bucket_name,
                    object_name,
                    str(destination_path),
                )

            logger.info(
                f"Successfully pulled file from MinIO to "
                f"{destination_path} in {timer.duration:.2f}s"
            )
            return destination_path

        except Exception as e:  # pylint: disable=broad-except
            unreachable = is_minio_transport_error(e)
            log_message = (
                f"Failed to pull file from MinIO bucket {bucket_name}, "
                f"object {object_name}: {e}"
            )
            logger.error(log_message)

            Logs(
                log_level="ERROR",
                log_message={
                    "event": "minio_pull_error",
                    "message": log_message,
                    "data_sink_name": self.data_sink.data_sink_name,
                    "project_id": self.data_sink.project_id,
                    "site_id": self.data_sink.site_id,
                    "destination_path": str(destination_path),
                    "sink_unreachable": unreachable,
                },
            ).insert(config_file)
            if unreachable:
                raise SinkUnreachableError(log_message) from e
            raise e
