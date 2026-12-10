import asyncio
from typing import Any, Optional

from . import connection as conn_impl

from ydb import issues, _apis
from ydb.driver import DriverConfig
from ydb.resolver import (
    DiscoveryUnchanged as DiscoveryUnchanged,
    DiscoveryResult,
    DiscoveryEndpointsResolver as _DiscoveryEndpointsResolver,
    _list_endpoints_request_factory,
)


class _FakeLock:
    """No-op lock for async context where threading locks aren't needed."""

    def __init__(self) -> None:
        pass

    def __enter__(self) -> "_FakeLock":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        pass


class DiscoveryEndpointsResolver(_DiscoveryEndpointsResolver):
    def __init__(self, driver_config: DriverConfig) -> None:
        super().__init__(driver_config)
        self._lock = _FakeLock()

    async def resolve(self) -> Optional[DiscoveryResult]:  # type: ignore[override]  # async override of sync method
        self.logger.debug("Preparing initial endpoint to resolve endpoints")
        endpoint = next(self._endpoints_iter)
        connection = conn_impl.Connection(endpoint, self._driver_config)
        try:
            await connection.connection_ready()
        except asyncio.CancelledError:
            await connection.close()
            raise
        except Exception:
            await connection.close()
            self._add_debug_details(
                'Failed to establish connection to YDB discovery endpoint: "%s". Check endpoint correctness.' % endpoint
            )
            return None
        self.logger.debug("Resolving endpoints for database %s", self._driver_config.database)

        generation, sent = self._generation, self.snapshot_hash
        try:
            call = connection(
                _list_endpoints_request_factory(self._driver_config, sent),
                _apis.DiscoveryService.Stub,
                _apis.DiscoveryService.ListEndpoints,
                DiscoveryResult.from_response,
                settings=self._request_settings(sent),
                wrap_args=(self._driver_config.use_all_nodes, self._driver_config.prefer_primary_pile),
            )

            if sent:
                task = asyncio.create_task(call)
                self._cancel_poll = task.cancel
                resolved = await task
            else:
                resolved = await call
            self._accept_snapshot(generation, sent, resolved.snapshot_hash)
            self._add_debug_details(
                "Resolved endpoints for database %s: %s",
                self._driver_config.database,
                resolved,
            )

            return resolved
        except asyncio.CancelledError:
            if generation == self._generation:
                raise
            return None
        except Exception as e:
            if sent and isinstance(e, issues.DeadlineExceed):
                raise DiscoveryUnchanged from e

            self._add_debug_details(
                'Failed to resolve endpoints for database %s. Endpoint: "%s". Error details:\n %s',
                self._driver_config.database,
                endpoint,
                e,
            )

        finally:
            self._cancel_poll = None
            await connection.close()

        return None
