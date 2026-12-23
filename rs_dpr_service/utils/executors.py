# Copyright 2023-2026 Airbus, CS Group
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Isolate blocking I/O from the API's default thread pool.

Each service process lazily creates separate, reusable Kubernetes and Dask pools. A monitor only
occupies a Kubernetes thread while a synchronous API call runs, not while it sleeps between polls.
The Dask pool isolates potentially long tasktable and Gateway operations from both polling and
the default pool used by other API work.
"""

import asyncio
import contextvars
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Literal, ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")
PoolName = Literal["kubernetes", "dask"]
_pools: dict[PoolName, ThreadPoolExecutor] = {}


async def run_blocking(pool_name: PoolName, function: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    """Run a synchronous callable in the named pool without blocking the asyncio event loop.

    At most eight calls execute concurrently per pool; additional calls wait in the executor
    queue. Awaiting this function suspends the calling task while other tasks can run. This does
    not impose a timeout on the callable: network operations must set their own timeouts.

    Args:
        pool_name: ``kubernetes`` for Kubernetes API calls, or ``dask`` for Dask/Gateway I/O.
        function: Synchronous callable to run in a worker thread.
        *args: Positional arguments passed to the callable.
        **kwargs: Keyword arguments passed to the callable.

    Returns:
        The callable's result. Its exceptions propagate to the awaiting task.

    Cancelling the awaiting task cannot stop a callable already running in a thread. Context
    variables are copied so tracing and other request context remain available in that thread.
    """
    pool = _pools.get(pool_name)
    if pool is None:
        pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix=f"dpr-{pool_name}")
        _pools[pool_name] = pool
    # run_in_executor does not copy contextvars automatically, unlike asyncio.to_thread.
    context = contextvars.copy_context()
    return await asyncio.get_running_loop().run_in_executor(pool, context.run, partial(function, *args, **kwargs))


def shutdown_blocking_pools():
    """Shut down the current process's pools after its monitors have been cancelled.

    Queued calls are cancelled; already-running calls continue until they finish or time out.
    Shutdown does not wait for them or cancel the Kubernetes Jobs being monitored.
    """
    pools = list(_pools.values())
    _pools.clear()
    for pool in pools:
        pool.shutdown(wait=False, cancel_futures=True)
