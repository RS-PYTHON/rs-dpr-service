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

"""Keep Kubernetes calls and Dask waits out of the API's default thread pool."""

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
    """Run blocking I/O with bounded concurrency and preserve the tracing context."""
    pool = _pools.get(pool_name)
    if pool is None:
        pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix=f"dpr-{pool_name}")
        _pools[pool_name] = pool
    context = contextvars.copy_context()
    return await asyncio.get_running_loop().run_in_executor(pool, context.run, partial(function, *args, **kwargs))


def shutdown_blocking_pools():
    """Cancel queued calls without blocking application shutdown on running network I/O."""
    pools = list(_pools.values())
    _pools.clear()
    for pool in pools:
        pool.shutdown(wait=False, cancel_futures=True)
