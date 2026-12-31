from __future__ import annotations

from ._records import ErrorRecord, ExitCode, ResultRecord


class BurstError(Exception):
    """The SDK itself failed: a wrong argument, no binary, a broken stream, or an observer that raised.

    An exit code other than 0 is no BurstError, it is a normal outcome.
    """

    def __init__(
        self,
        message: str,
        *,
        exit: ExitCode | None = None,
        debt: bool = False,
        results: tuple[ResultRecord, ...] = (),
        problem: ErrorRecord | None = None,
        stderr_tail: str = "",
    ) -> None:
        super().__init__(message)
        #: Exit code of burst. None when it never started or was killed.
        self.exit = exit
        #: A sandbox may still exist and cost money. Run reap.
        self.debt = debt
        #: The jobs that had ended by then.
        self.results = results
        #: What burst itself said about its failure.
        self.problem = problem
        #: The end of stderr. It is for people, so never parse it.
        self.stderr_tail = stderr_tail
