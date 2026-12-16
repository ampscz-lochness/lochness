"""
Runs MindLAMP subject-date downloads in parallel without letting one stuck
subject directory stall the whole pull.

Downloads write into a per-subject directory on a network filesystem. When
that filesystem misbehaves, a single directory can wedge: a kernel call holds
the directory's lock and never returns, and every later open/rename/readdir in
that directory blocks forever in uninterruptible sleep. Such threads cannot be
cancelled or joined. The scheduler therefore:

* spreads work across subjects (least-loaded subject first, round-robin among
  ties), and gives a subject more than one worker only while it is visibly
  making progress: one of its downloads finished within the last tenth of the
  stall timeout. A wedged directory never returns anything, so it ties up a
  single worker, while a healthy subject (e.g. a one-subject backfill) still
  ramps up to all `jobs` after its first date finishes; and
* quarantines a subject once one of its downloads runs past the stall timeout:
  the stuck download is abandoned (its thread no longer counts toward `jobs`),
  the subject's remaining dates are skipped for this run, and the pull carries
  on with the other subjects.

Abandoned threads are tracked across runs of the same scheduler. Once
`max_stuck_downloads` of them are still alive, the scheduler gives up with
DownloadsStalledError: at that point the filesystem is most likely hung as a
whole, and continuing would only leave more stuck threads behind.
"""

import queue
import threading
import time
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import (
    Any,
    Callable,
    Deque,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
)

TaskKey = Tuple[str, datetime]


class DownloadsStalledError(RuntimeError):
    """
    Raised when too many downloads are stuck to keep going.

    The stuck threads are usually blocked in an uninterruptible filesystem
    call and cannot be cancelled or joined, so the caller must exit the
    process without waiting for them (os._exit).
    """


@dataclass(frozen=True)
class DownloadTask:
    """One subject-date to download."""

    subject_id: str
    mindlamp_id: str
    data_root: Path
    date_dt: datetime

    @property
    def key(self) -> TaskKey:
        """Identifies the task within a run."""
        return (self.subject_id, self.date_dt)

    def describe(self) -> str:
        """Short human-readable form for log messages."""
        return f"{self.subject_id} {self.date_dt.date()}"


@dataclass(frozen=True)
class TaskFinished:
    """A download returned (result set) or raised (error set)."""

    task: DownloadTask
    result: Optional[List[Any]]
    error: Optional[BaseException]


@dataclass(frozen=True)
class TaskAbandoned:
    """
    A download ran past the stall timeout and was abandoned.

    If `newly_quarantined`, this is the first stuck download of its subject in
    this run, and `skipped` lists the subject's dates that will not be started.
    A later TaskFinished for the same task is still possible if the download
    was only slow rather than stuck.
    """

    task: DownloadTask
    running_seconds: float
    newly_quarantined: bool
    skipped: List[DownloadTask]


SchedulerEvent = TaskFinished | TaskAbandoned

# What a worker reports back: the task, then its result or its exception.
_Outcome = Tuple[DownloadTask, Optional[List[Any]], Optional[BaseException]]


@dataclass
class _Running:
    task: DownloadTask
    thread: threading.Thread
    started: float


class DownloadScheduler:
    """
    Runs download tasks on worker threads, quarantining stuck subjects.

    One scheduler should be used for a whole process, so that stuck threads
    left behind by one run still count against `max_stuck_downloads` in the
    next.
    """

    def __init__(
        self,
        jobs: int,
        stall_timeout_seconds: float,
        max_stuck_downloads: int,
        poll_interval_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if jobs < 1:
            raise ValueError(f"jobs must be at least 1, got {jobs}")
        if stall_timeout_seconds <= 0:
            raise ValueError("stall_timeout_seconds must be positive")
        if max_stuck_downloads < 1:
            raise ValueError("max_stuck_downloads must be at least 1")
        self._jobs = jobs
        self._stall_timeout_seconds = stall_timeout_seconds
        self._progress_window_seconds = stall_timeout_seconds / 10
        self._max_stuck_downloads = max_stuck_downloads
        self._poll_interval_seconds = min(poll_interval_seconds, stall_timeout_seconds)
        self._clock = clock
        self._abandoned: List[_Running] = []

    def stuck_downloads(self) -> List[Tuple[DownloadTask, float]]:
        """Abandoned downloads whose threads are still alive, with run time."""
        self._abandoned = [r for r in self._abandoned if r.thread.is_alive()]
        now = self._clock()
        return [(r.task, now - r.started) for r in self._abandoned]

    def run(
        self,
        tasks: Sequence[DownloadTask],
        run_task: Callable[[DownloadTask], List[Any]],
        label: str,
    ) -> Iterator[SchedulerEvent]:
        """
        Run `run_task` on each of `tasks`, yielding an event as each one
        finishes or is abandoned. `label` names the run in error messages.

        Subjects are quarantined for this run only.

        Returns once every task has finished, been abandoned or been skipped.
        Raises DownloadsStalledError once `max_stuck_downloads` abandoned
        downloads are still stuck.
        """
        pending: Dict[str, Deque[DownloadTask]] = {}
        for task in tasks:
            pending.setdefault(task.subject_id, deque()).append(task)
        subject_order = list(pending)
        next_subject_index = 0
        load: Dict[str, int] = Counter()
        last_finished: Dict[str, float] = {}
        running: Dict[TaskKey, _Running] = {}
        abandoned_here: Dict[TaskKey, _Running] = {}
        results: queue.Queue[_Outcome] = queue.Queue()
        quarantined: Set[str] = set()

        def eligible_subjects() -> Set[str]:
            progress_cutoff = self._clock() - self._progress_window_seconds
            return {
                s
                for s in subject_order
                if pending[s]
                and s not in quarantined
                and (
                    load[s] == 0
                    or last_finished.get(s, float("-inf")) >= progress_cutoff
                )
            }

        def pick_next() -> Optional[DownloadTask]:
            nonlocal next_subject_index
            candidates = eligible_subjects()
            if not candidates:
                return None
            min_load = min(load[s] for s in candidates)
            count = len(subject_order)
            for offset in range(count):
                index = (next_subject_index + offset) % count
                subject_id = subject_order[index]
                if subject_id in candidates and load[subject_id] == min_load:
                    next_subject_index = (index + 1) % count
                    return pending[subject_id].popleft()
            return None  # unreachable: candidates is non-empty

        def worker(task: DownloadTask) -> None:
            try:
                result = run_task(task)
            # Every failure must be reported: an unreported one would look
            # like a stuck download and only be noticed at the stall timeout.
            except BaseException as e:  # noqa: BLE001  # pylint: disable=broad-except
                results.put((task, None, e))
            else:
                results.put((task, result, None))

        while True:
            while len(running) < self._jobs:
                task = pick_next()
                if task is None:
                    break
                # Daemon, so a stuck thread never blocks interpreter shutdown.
                thread = threading.Thread(
                    target=worker,
                    args=(task,),
                    name=f"mindlamp-{task.subject_id}-{task.date_dt.date()}",
                    daemon=True,
                )
                running[task.key] = _Running(task, thread, self._clock())
                load[task.subject_id] += 1
                thread.start()

            if not running:
                return

            try:
                task, result, error = results.get(timeout=self._poll_interval_seconds)
            except queue.Empty:
                pass
            else:
                finished = running.pop(task.key, None) or abandoned_here.pop(
                    task.key, None
                )
                if finished is not None:
                    load[task.subject_id] -= 1
                    last_finished[task.subject_id] = self._clock()
                yield TaskFinished(task=task, result=result, error=error)

            now = self._clock()
            for key, entry in list(running.items()):
                running_seconds = now - entry.started
                if running_seconds < self._stall_timeout_seconds:
                    continue
                del running[key]
                abandoned_here[key] = entry
                self._abandoned.append(entry)
                subject_id = entry.task.subject_id
                newly_quarantined = subject_id not in quarantined
                skipped: List[DownloadTask] = []
                if newly_quarantined:
                    quarantined.add(subject_id)
                    skipped = list(pending[subject_id])
                    pending[subject_id].clear()
                yield TaskAbandoned(
                    task=entry.task,
                    running_seconds=running_seconds,
                    newly_quarantined=newly_quarantined,
                    skipped=skipped,
                )

                stuck = self.stuck_downloads()
                if len(stuck) >= self._max_stuck_downloads:
                    not_started = sum(len(q) for q in pending.values())
                    raise DownloadsStalledError(
                        f"{len(stuck)} MindLAMP download(s) stuck for {label}, "
                        f"reaching the limit of {self._max_stuck_downloads}: "
                        + "; ".join(
                            f"{t.describe()} ({seconds / 60:.0f} min, {t.data_root})"
                            for t, seconds in sorted(stuck, key=lambda s: -s[1])
                        )
                        + f". {len(running)} other download(s) in flight, "
                        f"{not_started} subject-date(s) not started. The output "
                        "filesystem is likely hung (look for D-state threads with "
                        "`ps -eLo pid,tid,stat,comm`). Aborting."
                    )
