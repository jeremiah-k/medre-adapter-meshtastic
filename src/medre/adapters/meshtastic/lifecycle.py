"""Single-owner construction and retirement of native Meshtastic interfaces."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import inspect
import logging
import threading
from collections.abc import Callable
from typing import Any

_CLOSE_BUDGET_SECONDS = 5.0


def accepts_keyword(fn: Callable[..., Any], name: str) -> bool:
    """Opt into optional SDK cancellation/timeout support only when declared."""
    try:
        parameter = inspect.signature(fn).parameters.get(name)
    except (TypeError, ValueError):
        return False
    return parameter is not None and parameter.kind in (
        inspect.Parameter.KEYWORD_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    )


class _Publication:
    """Transfer a single constructor result, atomically with abandonment."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.cancel = threading.Event()
        self.client: Any = None

    def publish(self, client: Any) -> bool:
        with self.lock:
            if self.cancel.is_set():
                return False
            self.client = client
            return True

    def take(self, *, abandon: bool = False) -> Any:
        with self.lock:
            if abandon:
                self.cancel.set()
            client, self.client = self.client, None
            return client


class NativeLifecycle:
    """One session's native worker; only the owning loop submits or shuts down.

    Submissions are serial. The last native future therefore fences all earlier
    work, including a close queued after publication. Unlike an asyncio task it
    can also be observed from a new loop after the original session stops.
    """

    def __init__(
        self,
        adapter_id: str,
        logger: logging.Logger,
        previous: concurrent.futures.Future[None] | None = None,
    ) -> None:
        self._adapter_id = adapter_id
        self._logger = logger
        self._executor: concurrent.futures.ThreadPoolExecutor | None = None
        self._last = previous
        self._observer: asyncio.Future[None] | None = None
        self._building: _Publication | None = None

    @property
    def retirement(self) -> concurrent.futures.Future[None] | None:
        last = self._last
        return last if last is not None and not last.done() else None

    def _observe(self, native: concurrent.futures.Future[None]) -> asyncio.Future[None]:
        observer = asyncio.wrap_future(native)
        self._observer = observer

        def finished(done: asyncio.Future[None]) -> None:
            # A cancelled owner cannot retrieve a late native failure itself.
            if not done.cancelled():
                done.exception()
            if self._observer is done:
                self._last = self._observer = None

        observer.add_done_callback(finished)
        return observer

    def _submit(self, fn: Callable[..., None], *args: Any) -> asyncio.Future[None]:
        if self._executor is None:
            self._executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix=f"meshtastic-lifecycle-{self._adapter_id}",
            )
        self._last = self._executor.submit(contextvars.copy_context().run, fn, *args)
        return self._observe(self._last)

    async def wait(self, timeout: float) -> bool:
        """Wait for retirement without transferring cancellation to the worker."""
        pending = self.retirement
        if pending is not None:
            observer = self._observer
            if (
                observer is None
                or observer.get_loop() is not asyncio.get_running_loop()
            ):
                observer = self._observe(pending)
            await asyncio.wait((observer,), timeout=timeout)
        return self.retirement is None

    def _close(self, client: Any, context: str, timeout: float) -> None:
        """Run only on the lifecycle worker. Never retry an SDK-internal TypeError."""
        try:
            close = getattr(client, "close", None)
            if not callable(close):
                return
            if accepts_keyword(close, "timeout"):
                close(timeout=timeout)
            else:
                close()
        except Exception:
            self._logger.warning(
                "MeshtasticSession %s failed disposing %s during close",
                self._adapter_id,
                context,
                exc_info=True,
            )

    def dispose(
        self, client: Any, context: str, *, timeout: float = _CLOSE_BUDGET_SECONDS
    ) -> None:
        self._submit(self._close, client, context, min(_CLOSE_BUDGET_SECONDS, timeout))

    def _abandon(self, publication: _Publication) -> None:
        if self._building is not publication:
            return
        self._building = None
        client = publication.take(abandon=True)
        if client is not None:
            self.dispose(client, "cancelled connection")
        elif self.retirement is not None:
            self._logger.warning(
                "MeshtasticSession %s native connection setup is still running; "
                "process exit may wait for its SDK timeout. Any late client "
                "will be closed without reactivating the session.",
                self._adapter_id,
            )

    async def construct(self, factory: Callable[..., Any]) -> Any:
        """Keep ownership until actual adoption, not merely worker completion."""
        publication = _Publication()
        self._building = publication

        def build() -> None:
            if publication.cancel.is_set():
                return
            if accepts_keyword(factory, "cancel_event"):
                client = factory(cancel_event=publication.cancel)
            else:
                client = factory()
            if not publication.publish(client):
                # The owner may already have closed its event loop and executor.
                self._close(client, "cancelled connection", _CLOSE_BUDGET_SECONDS)

        try:
            worker = self._submit(build)
            await asyncio.wait((worker,))
            if self._building is not publication:
                raise asyncio.CancelledError
            worker.result()
            return publication.take()
        except asyncio.CancelledError:
            self._abandon(publication)
            raise
        finally:
            if self._building is publication:
                self._building = None

    def shutdown(self) -> None:
        """Claim publication before fencing submissions; queued closes still run."""
        if self._building is not None:
            self._abandon(self._building)
        executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=False)
