"""
Defines the abstract base class for data sinks.

This class serves as a contract for all data sink implementations,
ensuring they provide the necessary methods for
pushing data.
"""

import abc
from pathlib import Path
from typing import Dict, Optional, Tuple

from lochness.models.data_push import DataPush
from lochness.models.data_sinks import DataSink


class SinkUnreachableError(RuntimeError):
    """
    Raised when a sink cannot be reached (network, SSH, timeout, stalled mount).

    Unlike other push/pull errors, this one says nothing about the file being
    transferred: it means the sink itself is down, so callers should stop
    sending work to it for the rest of the run and retry on a later run.
    """


class DataSinkI(abc.ABC):
    """
    An abstract base class for data sinks.

    It defines a contract that all concrete data sinks must follow.
    """

    data_sink: DataSink

    def __init__(self, data_sink: DataSink):
        self.data_sink = data_sink

    @abc.abstractmethod
    def push(
        self,
        file_to_push: Path,
        push_metadata: Dict[str, str],
        config_file: Path,
    ) -> Optional[DataPush]:
        """
        Pushes data to the sink.

        This is an abstract method and MUST be implemented by any subclass.
        """

    @abc.abstractmethod
    def pull(
        self,
        data_push: DataPush,
        destination_path: Path,
        config_file: Path,
    ) -> Optional[Path]:
        """
        Pulls data from the sink.

        This is an abstract method and MUST be implemented by any subclass.
        """

    def endpoint_key(self, config_file: Path) -> str:  # pylint: disable=unused-argument
        """
        Identify the physical endpoint behind this sink.

        Sinks that share an endpoint (e.g. one SSH host serving many sites)
        share health: one probe covers all of them, and one outage takes all
        of them down. Subclasses should override this when several sinks can
        point at the same host.
        """
        return f"sink:{self.data_sink.data_sink_name}"

    def check_health(
        self, config_file: Path  # pylint: disable=unused-argument
    ) -> Tuple[bool, str]:
        """
        Cheaply check that the sink is reachable and writable.

        Returns:
            Tuple[bool, str]: (healthy, reason). The reason explains a failure.
        """
        return True, ""

    def __str__(self):
        return f"<{self.__class__.__name__}>"
