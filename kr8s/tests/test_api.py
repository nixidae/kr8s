# SPDX-FileCopyrightText: Copyright (c) 2023-2026, Kr8s Developers (See LICENSE for list)
# SPDX-License-Identifier: BSD 3-Clause License
import contextlib
import copy
import importlib
import json
import logging
import queue
import re
import ssl
import sys
import threading
import uuid
import warnings
from contextlib import asynccontextmanager, contextmanager
from unittest.mock import AsyncMock, Mock, patch

import anyio
import httpx
import httpx_ws
import pytest
from packaging.version import parse as parse_version

import kr8s
import kr8s.asyncio
from kr8s._api import Api
from kr8s._async_utils import anext
from kr8s._constants import (
    KUBERNETES_MAXIMUM_SUPPORTED_VERSION,
    KUBERNETES_MINIMUM_SUPPORTED_VERSION,
)
from kr8s._exceptions import APITimeoutError, ExecError, ServerError
from kr8s._objects import APIObject
from kr8s.asyncio.objects import DaemonSet, Namespace, Pod, Service, Table, new_class
from kr8s.objects import Pod as SyncPod
from kr8s.objects import Service as SyncService

if sys.version_info < (3, 11):
    from exceptiongroup import BaseExceptionGroup


@pytest.mark.parametrize("httpx_ws_version, unwrap", [("0.8", False), ("0.9", True)])
def test_httpx_ws_exceptions(httpx_ws_version, unwrap):
    api_module = importlib.import_module("kr8s._api")
    error = ExecError("command failed")
    exception_group = BaseExceptionGroup("websocket errors", [error])
    expected = error if unwrap else exception_group

    with patch.object(api_module, "_HTTPX_WS_VERSION", parse_version(httpx_ws_version)):
        with pytest.raises(type(expected)) as exc_info:
            with api_module._httpx_ws_exception_fixer():
                raise exception_group

    assert exc_info.value is expected


@pytest.fixture
async def example_crd(example_crd_spec):
    async with create_delete_crd(example_crd_spec) as example:
        yield example


@asynccontextmanager
async def create_delete_crd(spec):
    example = await kr8s.asyncio.objects.CustomResourceDefinition(spec)

    # Clean up any existing CRD if it exists from a previous failed test run
    if await example.exists():
        await example.delete()
    while await example.exists():
        await anyio.sleep(0.1)

    # Create the CRD
    if not await example.exists():
        await example.create()
    while not await example.exists():
        await anyio.sleep(0.1)
    # Discovery lists the new resource only once the CRD is Established.
    while not any(
        c["type"] == "Established" and c["status"] == "True"
        for c in (example.raw.get("status") or {}).get("conditions") or []
    ):
        await anyio.sleep(0.1)
        await example.refresh()

    # Check that the CRD gets returned
    assert example in [
        crd async for crd in kr8s.asyncio.get("customresourcedefinitions")
    ]
    yield example

    # Clean up the CRD
    await example.delete()
    while await example.exists():
        await anyio.sleep(0.1)


async def test_factory_bypass() -> None:
    with pytest.raises(ValueError, match="kr8s.api()"):
        _ = kr8s.Api()
    _ = kr8s.api()


async def test_api_factory(serviceaccount) -> None:
    k1 = await kr8s.asyncio.api()
    k2 = await kr8s.asyncio.api()
    assert k1 is k2

    k3 = await kr8s.asyncio.api(serviceaccount=serviceaccount)
    k4 = await kr8s.asyncio.api(serviceaccount=serviceaccount)
    assert k1 is not k3
    assert k3 is k4

    p = await Pod({"metadata": {"name": "foo"}})
    assert p.api is k1
    assert p.api is not k3


def test_api_factory_threaded():
    assert len(kr8s.Api._instances) == 0

    q = queue.Queue()

    def run_in_thread(q):
        async def create_api(q):
            k = await kr8s.asyncio.api()
            q.put(k)

        anyio.run(create_api, q)

    t1 = threading.Thread(
        target=run_in_thread,
        args=(q,),
    )
    t2 = threading.Thread(
        target=run_in_thread,
        args=(q,),
    )
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    k1 = q.get()
    k2 = q.get()

    assert k1 is not k2
    assert type(k1) is type(k2)


def test_api_factory_multi_event_loop() -> None:
    assert len(kr8s.Api._instances) == 0

    async def create_api():
        return await kr8s.asyncio.api()

    k1 = anyio.run(create_api)
    k2 = anyio.run(create_api)
    assert k1 is not k2


async def test_api_factory_with_kubeconfig(k8s_cluster, serviceaccount) -> None:
    k1 = await kr8s.asyncio.api(kubeconfig=k8s_cluster.kubeconfig_path)
    k2 = await kr8s.asyncio.api(serviceaccount=serviceaccount)
    k3 = await kr8s.asyncio.api()
    assert k1 is not k2
    assert k3 is k1
    assert k3 is not k2

    p = await Pod({"metadata": {"name": "foo"}})
    assert p.api is k1

    p2 = await Pod({"metadata": {"name": "bar"}}, api=k2)
    assert p2.api is k2

    p3 = await Pod({"metadata": {"name": "baz"}}, api=k3)
    assert p3.api is k3
    assert p3.api is not k2


async def test_api_factory_reuses_ready_api():
    api = await kr8s.asyncio.api()
    with patch.object(api, "async_version", wraps=api.async_version) as version:
        for _ in range(3):
            assert await kr8s.asyncio.api() is api
    version.assert_not_called()


async def test_api_failed_await_is_retried():
    api = await kr8s.asyncio.api()
    api._ready = False
    with patch.object(
        api, "_check_version", side_effect=[RuntimeError("boom"), None]
    ) as check:
        with pytest.raises(RuntimeError, match="boom"):
            await api
        await api
        await api
    assert check.call_count == 2


def test_version_sync():
    api = kr8s.api()
    version = api.version()
    assert "major" in version


async def test_version_sync_in_async():
    api = kr8s.api()
    version = api.version()
    assert "major" in version


async def test_version() -> None:
    api = await kr8s.asyncio.api()
    version = await api.version()
    assert "major" in version


def test_helper_version() -> None:
    version = kr8s.version()
    assert "major" in version


@pytest.mark.parametrize("path", ["/readyz", "/livez", "/healthz"])
async def test_call_api_health_endpoint(path) -> None:
    # The API server answers 404 for these paths with a trailing slash.
    api = await kr8s.asyncio.api()
    async with api.call_api("GET", version="", base=path) as response:
        assert response.text == "ok"


@pytest.mark.parametrize(
    "kwargs,expected",
    [
        ({"version": "", "base": "/readyz"}, "/readyz"),
        ({"version": "v1"}, "/api/v1"),
        ({"version": "v1", "url": "pods"}, "/api/v1/pods"),
        (
            {"version": "apps/v1", "namespace": "ns", "url": "deployments"},
            "/apis/apps/v1/namespaces/ns/deployments",
        ),
    ],
)
async def test_construct_url(kwargs, expected) -> None:
    api = await kr8s.asyncio.api()
    assert api._construct_url(**kwargs) == expected


async def test_concurrent_api_creation() -> None:
    async def get_api():
        api = await kr8s.asyncio.api()
        await api.version()

    async with anyio.create_task_group() as tg:
        for _ in range(10):
            tg.start_soon(get_api)


async def test_both_api_creation_methods_together():
    async_api = await kr8s.asyncio.api()
    api = kr8s.api()

    assert await kr8s.asyncio.api() is async_api
    assert kr8s.api() is api
    assert async_api is not api

    assert await async_api.version() == api.version()
    assert await async_api.whoami() == api.whoami()

    assert (await anext(async_api.get("ns")))._asyncio is True
    assert next(api.get("ns"))._asyncio is False


async def test_bad_api_version() -> None:
    api = await kr8s.asyncio.api()
    with pytest.raises(ValueError):
        async with api.call_api("GET", version="foo"):
            pass  # pragma: no cover


@pytest.mark.parametrize("namespace", [kr8s.ALL, "kube-system"])
async def test_get_pods(namespace) -> None:
    pods = [po async for po in kr8s.asyncio.get("pods", namespace=namespace)]
    assert isinstance(pods, list)
    assert len(pods) > 0
    assert isinstance(pods[0], Pod)


async def test_get_by_name_does_not_need_list(
    example_pod_spec, ns, get_only_serviceaccount
) -> None:
    """Getting one Pod by name must ask for `get`, not `list`.

    The `pytest-get-only` service account is granted `get` on Pods and
    nothing else. See https://github.com/kr8s-org/kr8s/issues/680.
    """
    pod = await Pod(example_pod_spec)
    await pod.create()
    api = await kr8s.asyncio.api(
        serviceaccount=get_only_serviceaccount, kubeconfig="/no/file/here"
    )
    assert (await Pod.get(pod.name, namespace=ns, api=api)).name == pod.name
    [found] = [p async for p in api.get("pods", pod.name, namespace=ns)]
    assert found.name == pod.name
    with pytest.raises(kr8s.ServerError):
        [p async for p in api.get("pods", namespace=ns)]
    assert [p async for p in api.get("pods", "does-not-exist", namespace=ns)] == []


async def test_get_custom_resouces(example_crd) -> None:
    async for shirt in kr8s.asyncio.get(example_crd.name):
        assert shirt


async def test_get_pods_as_table() -> None:
    api = await kr8s.asyncio.api()
    async for pods in api.get("pods", namespace="kube-system", as_object=Table):
        assert isinstance(pods, Table)
        assert len(pods.rows) > 0
        assert not await pods.exists()  # Cannot exist in the Kubernetes API


async def test_watch_pods(example_pod_spec, ns) -> None:
    pod = await Pod(example_pod_spec)
    await pod.create()
    while not await pod.ready():
        await anyio.sleep(0.1)
    async for event, obj in kr8s.asyncio.watch("pods", namespace=ns):
        assert event in ["ADDED", "MODIFIED", "DELETED"]
        assert isinstance(obj, Pod)
        if obj.name == pod.name:
            if event == "ADDED":
                await obj.patch({"metadata": {"labels": {"test": "test"}}})
            elif event == "MODIFIED" and "test" in obj.labels and await obj.exists():
                await obj.delete()
                while await obj.exists():
                    await anyio.sleep(0.1)
            elif event == "DELETED":
                break


async def test_watch_raw() -> None:
    """Test watching with raw=True yields dictionaries, not APIObject instances."""
    async for event, obj in kr8s.asyncio.watch(
        "pods", namespace="kube-system", raw=True
    ):
        assert event == "ADDED"
        assert isinstance(obj, dict)
        assert not isinstance(obj, Pod)
        assert obj["metadata"]["namespace"] == "kube-system"
        break


def test_watch_raw_sync() -> None:
    """Test the sync version (kr8s.watch()) with raw=True."""
    for event, obj in kr8s.watch("pods", namespace="kube-system", raw=True):
        assert event == "ADDED"
        assert isinstance(obj, dict)
        assert not isinstance(obj, SyncPod)
        break
    api = kr8s.api()
    for event, obj in api.watch("pods", namespace="kube-system", raw=True):
        assert isinstance(obj, dict)
        break


async def test_watch_raw_resumes_after_410() -> None:
    pod = {"kind": "Pod", "metadata": {"name": "a", "resourceVersion": "7"}}
    gone = {"type": "ERROR", "object": {"kind": "Status", "code": 410}}
    streams = [
        [{"type": "ADDED", "object": pod}, gone],
        [{"type": "MODIFIED", "object": pod}],
    ]
    params = []

    class Response:
        def __init__(self, events):
            self.events = events

        async def aiter_lines(self):
            for event in self.events:
                yield json.dumps(event)

    @asynccontextmanager
    async def get_kind(kind, **kwargs):
        params.append(kwargs["params"])
        yield None, Response(streams.pop(0))

    api = await kr8s.asyncio.api()
    with patch.object(api, "async_get_kind", get_kind):
        events = [(t, o) async for t, o in api.async_watch("pods", raw=True)]
    assert [t for t, _ in events] == ["ADDED", "MODIFIED"]
    assert all(type(o) is dict for _, o in events)
    # After a 410 Gone the watch restarts from the current state.
    assert params == [None, None]


@contextmanager
def _fake_watch_streams(api, streams):
    """Mock call_api to serve one list of Pod watch events per request."""
    requests: list[dict] = []

    @asynccontextmanager
    async def call_api(**kwargs):
        requests.append(dict(kwargs.get("params") or {}))
        if len(requests) > len(streams):
            raise AssertionError(f"Unexpected watch request {requests[-1]}")
        lines = [json.dumps(event) for event in streams[len(requests) - 1]]

        async def aiter_lines():
            for line in lines:
                yield line

        response = AsyncMock()
        response.aiter_lines = aiter_lines
        yield response

    lookup_kind = AsyncMock(return_value=("pod/v1", "pods", True))
    with patch.object(api, "async_lookup_kind", lookup_kind):
        with patch.object(api, "call_api", call_api):
            yield requests


def _pod_event(resource_version):
    return {
        "type": "ADDED",
        "object": {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "foo", "resourceVersion": resource_version},
        },
    }


def _error_event(code, reason, message):
    return {
        "type": "ERROR",
        "object": {
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "message": message,
            "reason": reason,
            "code": code,
        },
    }


async def test_watch_restarts_without_resource_version_after_gone() -> None:
    api = await kr8s.asyncio.api()
    streams = [
        [_error_event(410, "Expired", "too old resource version: 1 (5)")],
        [_pod_event("7")],
    ]
    with _fake_watch_streams(api, streams) as requests:
        events = [(e, o) async for e, o in api.async_watch("pods", since="1")]
    assert [r.get("resourceVersion") for r in requests] == ["1", None]
    assert [(e, o.metadata.resourceVersion) for e, o in events] == [("ADDED", "7")]


async def test_watch_restarts_without_seen_resource_version_after_gone() -> None:
    api = await kr8s.asyncio.api()
    streams = [
        [_pod_event("5"), _error_event(410, "Expired", "too old resource version")],
        [_pod_event("7")],
    ]
    with _fake_watch_streams(api, streams) as requests:
        events = [(e, o) async for e, o in api.async_watch("pods")]
    assert [r.get("resourceVersion") for r in requests] == [None, None]
    assert [o.metadata.resourceVersion for _, o in events] == ["5", "7"]


async def test_watch_gone_without_resource_version_raises() -> None:
    api = await kr8s.asyncio.api()
    streams = [[_error_event(410, "Expired", "gone")]]
    with _fake_watch_streams(api, streams) as requests:
        with pytest.raises(ServerError, match="gone"):
            [e async for e in api.async_watch("pods")]
    assert len(requests) == 1


async def test_watch_error_event_raises_server_error() -> None:
    api = await kr8s.asyncio.api()
    streams = [[_pod_event("5"), _error_event(500, "InternalError", "etcd is unhappy")]]
    with _fake_watch_streams(api, streams) as requests:
        with pytest.raises(ServerError, match="etcd is unhappy") as exc_info:
            [e async for e in api.async_watch("pods")]
    assert exc_info.value.status["code"] == 500
    assert len(requests) == 1


async def test_get_deployments() -> None:
    api = await kr8s.asyncio.api()
    deployments = [dply async for dply in api.get("deployments")]
    assert isinstance(deployments, list)


async def test_get_class() -> None:
    api = await kr8s.asyncio.api()
    pods = [pod async for pod in api.get(Pod, namespace=kr8s.ALL)]
    assert isinstance(pods, list)
    assert len(pods) > 0
    assert isinstance(pods[0], Pod)


async def test_api_versions() -> None:
    api = await kr8s.asyncio.api()
    versions = [version async for version in api.api_versions()]
    assert "apps/v1" in versions


def test_api_versions_sync():
    api = kr8s.api()
    versions = [*api.api_versions()]
    assert "apps/v1" in versions


async def test_api_resources() -> None:
    resources = await kr8s.asyncio.api_resources()

    names = [r["name"] for r in resources]
    assert "nodes" in names
    assert "pods" in names
    assert "services" in names
    assert "namespaces" in names

    [pods] = [r for r in resources if r["name"] == "pods"]
    assert pods["namespaced"]
    assert pods["kind"] == "Pod"
    assert pods["version"] == "v1"
    assert "get" in pods["verbs"]

    [deployment] = [d for d in resources if d["name"] == "deployments"]
    assert deployment["namespaced"]
    assert deployment["kind"] == "Deployment"
    assert deployment["version"] == "apps/v1"
    assert "get" in deployment["verbs"]
    assert "deploy" in deployment["shortNames"]


def legacy_discovery(api):
    """Make discovery ask for the per group version format, not aggregated discovery."""
    call_api = api.call_api

    def call_api_legacy(*args, **kwargs):
        kwargs["headers"] = {**kwargs.get("headers", {}), "Accept": "application/json"}
        return call_api(*args, **kwargs)

    return patch.object(api, "call_api", call_api_legacy)


async def test_api_resources_skips_unserved_group_version() -> None:
    api = await kr8s.asyncio.api()
    call_api = api.call_api

    # /apis lists a group the server does not serve, as it does for a few
    # seconds after a CustomResourceDefinition is created. The server's own
    # 404 for that group version is what the discovery has to survive.
    @asynccontextmanager
    async def listing_an_unserved_group(**kwargs):
        kwargs["headers"] = {**kwargs.get("headers", {}), "Accept": "application/json"}
        async with call_api(**kwargs) as response:
            if kwargs.get("base") == "/apis" and not kwargs.get("url"):
                listing = response.json()
                version = {"groupVersion": "unserved.kr8s.org/v1", "version": "v1"}
                listing["groups"].append(
                    {
                        "name": "unserved.kr8s.org",
                        "versions": [version],
                        "preferredVersion": version,
                    }
                )
                response = httpx.Response(200, json=listing)
            yield response

    with patch.object(api, "call_api", listing_an_unserved_group):
        resources = await api.async_api_resources_uncached()

    names = [r["name"] for r in resources]
    assert "deployments" in names
    assert not [r for r in resources if r["version"] == "unserved.kr8s.org/v1"]


async def test_api_resources_skips_unavailable_aggregated_api() -> None:
    api = await kr8s.asyncio.api()
    group_version = "unavailable.kr8s.org/v1"
    # An APIService whose Service does not exist: the aggregator lists its
    # group in /apis and answers 503 for it, as for an extension API server
    # that is still starting.
    APIService = new_class(
        "APIService.apiregistration.k8s.io/v1", namespaced=False, asyncio=True
    )
    service = await APIService(
        {
            "metadata": {"name": "v1.unavailable.kr8s.org"},
            "spec": {
                "group": "unavailable.kr8s.org",
                "version": "v1",
                "service": {"name": "absent", "namespace": "default"},
                "insecureSkipTLSVerify": True,
                "groupPriorityMinimum": 1000,
                "versionPriority": 15,
            },
        }
    )
    await service.create()
    try:
        with anyio.fail_after(60):
            while True:
                try:
                    async with api.call_api(
                        method="GET", version="", base="/apis", url=group_version
                    ):
                        pass  # pragma: no cover
                except kr8s.ServerError as e:
                    if e.response is not None and e.response.status_code == 503:
                        break
                await anyio.sleep(0.5)  # pragma: no cover

        with legacy_discovery(api):
            resources = await api.async_api_resources_uncached()
    finally:
        await service.delete()

    names = [r["name"] for r in resources]
    assert "deployments" in names
    assert not [r for r in resources if r["version"] == group_version]


async def test_api_resources_raises_other_errors() -> None:
    api = await kr8s.asyncio.api()
    assert api._session
    send = api._session.request

    async def request(**kwargs) -> httpx.Response:
        if kwargs["url"] == "/apis/apps/v1":
            return httpx.Response(500, request=httpx.Request("GET", kwargs["url"]))
        return await send(**kwargs)

    with legacy_discovery(api), patch.object(api._session, "request", request):
        with pytest.raises(kr8s.ServerError, match="500 Internal Server Error"):
            await api.async_api_resources_uncached()


async def test_ns(ns) -> None:
    api = await kr8s.asyncio.api(namespace=ns)
    assert ns == api.namespace

    api.namespace = "foo"
    assert api.namespace == "foo"


async def test_async_get_returns_async_objects() -> None:
    pods = [po async for po in kr8s.asyncio.get("pods", namespace=kr8s.ALL)]
    assert pods[0]._asyncio is True


def test_sync_get_returns_sync_objects() -> None:
    pods = list(kr8s.get("pods", namespace=kr8s.ALL))
    assert pods[0]._asyncio is False
    pods[0].refresh()


def test_sync_api_returns_sync_objects():
    api = kr8s.api()
    pods = api.get("pods", namespace=kr8s.ALL)
    pod = next(pods)
    assert pod._asyncio is False
    pod.refresh()


async def test_api_names(example_pod_spec: dict, ns: str) -> None:
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert pod in [pod async for pod in kr8s.asyncio.get("pods", namespace=ns)]
    assert pod in [pod async for pod in kr8s.asyncio.get("pods/v1", namespace=ns)]
    assert pod in [pod async for pod in kr8s.asyncio.get("Pod", namespace=ns)]
    assert pod in [pod async for pod in kr8s.asyncio.get("pod", namespace=ns)]
    assert pod in [pod async for pod in kr8s.asyncio.get("po", namespace=ns)]
    await pod.delete()

    [role async for role in kr8s.asyncio.get("roles", namespace=ns)]
    [
        role
        async for role in kr8s.asyncio.get(
            "roles.rbac.authorization.k8s.io", namespace=ns
        )
    ]
    [
        role
        async for role in kr8s.asyncio.get(
            "roles.v1.rbac.authorization.k8s.io", namespace=ns
        )
    ]
    [
        role
        async for role in kr8s.asyncio.get(
            "roles.rbac.authorization.k8s.io/v1", namespace=ns
        )
    ]


async def test_whoami() -> None:
    api = await kr8s.asyncio.api()
    assert await kr8s.asyncio.whoami() == await api.whoami()


async def test_whoami_sync() -> None:
    api = kr8s.api()
    assert kr8s.whoami() == api.whoami()


async def test_api_resources_cache(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level("INFO")
    api = await kr8s.asyncio.api()
    await api.api_resources()
    assert caplog.text.count('/apis "HTTP/1.1 200 OK"') == 1
    await api.api_resources()
    assert caplog.text.count('/apis "HTTP/1.1 200 OK"') == 1


@contextmanager
def discovery_requests():
    send = httpx.AsyncClient.send
    paths = []

    async def counting_send(self, request, **kwargs):
        if request.url.path in ("/api", "/apis"):
            paths.append(request.url.path)
        return await send(self, request, **kwargs)

    with patch.object(httpx.AsyncClient, "send", counting_send):
        yield paths


async def test_api_resources_concurrent_lookups() -> None:
    api = await kr8s.asyncio.api()
    with discovery_requests() as paths:
        async with anyio.create_task_group() as tg:
            for _ in range(5):
                tg.start_soon(api.lookup_kind, "pods")
    assert paths == ["/api", "/apis"]


async def test_api_resources_cache_per_server() -> None:
    api = await kr8s.asyncio.api()
    other = await kr8s.asyncio.api(namespace="kube-system")
    assert api is not other
    with discovery_requests() as paths:
        for _ in range(2):
            await api.api_resources()
            await other.api_resources()
    assert paths == ["/api", "/apis"]

    # The cache key is the server, so this stands for a second cluster.
    other.auth.server += "/"
    with discovery_requests() as paths:
        for _ in range(2):
            await api.api_resources()
            await other.api_resources()
    assert paths == ["/api", "/apis"]


async def test_api_resources_cache_without_server() -> None:
    api = await kr8s.asyncio.api()
    server = api.auth.server
    fetch = api.async_api_resources_uncached

    async def fetch_during_reauthenticate():
        # reauthenticate() empties the server while it reloads the credentials.
        api.auth.server = ""
        return await fetch()

    with patch.object(api, "async_api_resources_uncached", fetch_during_reauthenticate):
        await api.api_resources()
    assert list(api._api_resources_cache) == [server]
    api._api_resources_cache.clear()

    with discovery_requests() as paths:
        for _ in range(2):
            assert await api.api_resources()
    assert paths == ["/api", "/apis"] * 2
    assert not api._api_resources_cache


async def test_api_resources_cache_between_helper_calls() -> None:
    with discovery_requests() as paths:
        for _ in range(3):
            assert [node async for node in kr8s.asyncio.get("nodes")]
            assert list(kr8s.get("nodes"))
    assert paths == ["/api", "/apis"]


async def test_lookup_kind_miss_fetches_once() -> None:
    api = await kr8s.asyncio.api()
    with discovery_requests() as paths:
        for _ in range(2):
            with pytest.raises(ValueError, match="not found"):
                await api.lookup_kind("nonexistentkind")
    # The first lookup fills the cache and uses that fresh list. The second one fetches again.
    assert paths == ["/api", "/apis"] * 2


async def test_lookup_kind_concurrent_misses() -> None:
    api = await kr8s.asyncio.api()
    await api.api_resources()

    async def lookup_missing():
        with pytest.raises(ValueError, match="not found"):
            await api.lookup_kind("nonexistentkind")

    with discovery_requests() as paths:
        async with anyio.create_task_group() as tg:
            for _ in range(5):
                tg.start_soon(lookup_missing)
    assert paths == ["/api", "/apis"]


async def test_lookup_kind_retry_uses_fetch_started_during_lookup() -> None:
    api = await kr8s.asyncio.api()
    await api.api_resources()
    api_resources = api.async_api_resources

    async def stale_copy_after_fetch():
        # Another caller fetches after this lookup began.
        await api._async_api_resources_since(api._next_api_resources_generation())
        return list(await api_resources())

    with patch.object(api, "async_api_resources", stale_copy_after_fetch):
        with discovery_requests() as paths:
            with pytest.raises(ValueError, match="not found"):
                await api.lookup_kind("nonexistentkind")
    assert paths == ["/api", "/apis"]


async def test_lookup_kind_miss_skips_fetch_started_before() -> None:
    api = await kr8s.asyncio.api()
    await api.api_resources()
    fetch = api.async_api_resources_uncached
    started = anyio.Event()
    appeared = anyio.Event()
    fetches = 0

    async def fetch_then_add_kind():
        nonlocal fetches
        fetches += 1
        resources = await fetch()
        if fetches == 1:
            started.set()
            # This fetch read the server before the new kind existed.
            await appeared.wait()
            return resources
        gizmo = {
            "version": "gizmo.example.com/v1",
            "name": "gizmos",
            "singularName": "gizmo",
            "kind": "Gizmo",
            "namespaced": False,
            "verbs": [],
        }
        return [*resources, gizmo]

    async def lookup_missing():
        with pytest.raises(ValueError, match="not found"):
            await api.lookup_kind("nonexistentkind")

    with patch.object(api, "async_api_resources_uncached", fetch_then_add_kind):
        async with anyio.create_task_group() as tg:
            tg.start_soon(lookup_missing)
            await started.wait()
            # The kind appears while the first fetch runs, before this lookup starts.
            appeared.set()
            assert await api.lookup_kind("gizmos.gizmo.example.com") == (
                "Gizmo.gizmo.example.com/v1",
                "gizmos",
                False,
            )
    assert fetches == 2


async def test_lookup_kind_miss_caches_new_kind() -> None:
    api = await kr8s.asyncio.api()
    await api.api_resources()
    group = f"kr8s{uuid.uuid4().hex[:10]}.example.com"
    crd = await kr8s.asyncio.objects.CustomResourceDefinition(
        {
            "metadata": {"name": f"gizmos.{group}"},
            "spec": {
                "group": group,
                "scope": "Cluster",
                "names": {"plural": "gizmos", "singular": "gizmo", "kind": "Gizmo"},
                "versions": [
                    {
                        "name": "v1",
                        "served": True,
                        "storage": True,
                        "schema": {"openAPIV3Schema": {"type": "object"}},
                    }
                ],
            },
        }
    )
    await crd.create()
    try:
        with anyio.fail_after(60):
            while not any(
                r["version"] == f"{group}/v1"
                for r in await api.async_api_resources_uncached()
            ):
                await anyio.sleep(0.5)  # pragma: no cover

        with discovery_requests() as paths:
            for _ in range(2):
                assert await api.lookup_kind(f"gizmos.{group}") == (
                    f"Gizmo.{group}/v1",
                    "gizmos",
                    False,
                )
        assert paths == ["/api", "/apis"]
    finally:
        await crd.delete()
        # Other tests read each listed group version, so wait until /apis drops it.
        with anyio.fail_after(60):
            while f"{group}/v1" in [v async for v in api.api_versions()]:
                await anyio.sleep(0.5)  # pragma: no cover


async def test_api_resources_aggregated_discovery() -> None:
    api = await kr8s.asyncio.api()
    send = httpx.AsyncClient.send
    paths = []

    async def counting_send(self, request, **kwargs):
        paths.append(request.url.path)
        return await send(self, request, **kwargs)

    async def legacy_send(self, request, **kwargs):
        request.headers["Accept"] = "application/json"
        return await counting_send(self, request, **kwargs)

    with patch.object(httpx.AsyncClient, "send", counting_send):
        aggregated = await api.async_api_resources_uncached()
    assert paths == ["/api", "/apis"]

    paths.clear()
    with patch.object(httpx.AsyncClient, "send", legacy_send):
        legacy = await api.async_api_resources_uncached()
    assert len(paths) > 2

    # Other tests may add CRDs at the same time, so compare the built-in groups only.
    # The per group version format also has storageVersionHash, aggregated discovery does not.
    def builtin(group):
        return "." not in group or group.endswith(".k8s.io")

    def builtin_resources(resources):
        return [
            {k: v for k, v in r.items() if k != "storageVersionHash"}
            for r in resources
            if builtin(r["version"].rpartition("/")[0])
        ]

    assert builtin_resources(aggregated) == builtin_resources(legacy)
    assert {r["version"] for r in builtin_resources(aggregated)} >= {
        "v1",
        "apps/v1",
        "autoscaling/v1",
        "autoscaling/v2",
    }


def _discovery_response(request, body, content_type="application/json"):
    return httpx.Response(
        200,
        content=json.dumps(body),
        headers={"content-type": content_type},
        request=request,
    )


async def test_api_resources_legacy_discovery() -> None:
    api = await kr8s.asyncio.api()
    bodies = {
        "/api": {"kind": "APIVersions", "versions": ["v1"]},
        "/api/v1": {
            "resources": [
                {"name": "pods", "singularName": "pod", "namespaced": True},
                {"name": "pods/log", "singularName": "", "namespaced": True},
            ]
        },
        "/apis": {
            "kind": "APIGroupList",
            "groups": [
                {
                    "name": "example.com",
                    "versions": [
                        {"groupVersion": "example.com/v1", "version": "v1"},
                        {"groupVersion": "example.com/v2", "version": "v2"},
                    ],
                },
            ],
        },
        "/apis/example.com/v1": {"resources": [{"name": "foos", "namespaced": False}]},
        "/apis/example.com/v2": {"resources": [{"name": "foos", "namespaced": True}]},
    }

    async def send(self, request, **kwargs):
        return _discovery_response(request, bodies[request.url.path])

    with patch.object(httpx.AsyncClient, "send", send):
        resources = await api.async_api_resources_uncached()
    assert resources == [
        {"version": "v1", "name": "pods", "singularName": "pod", "namespaced": True},
        {"version": "example.com/v1", "name": "foos", "namespaced": False},
        {"version": "example.com/v2", "name": "foos", "namespaced": True},
    ]


async def test_api_resources_aggregated_discovery_stale(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("DEBUG", logger="kr8s")
    api = await kr8s.asyncio.api()
    aggregated = "application/json; g=apidiscovery.k8s.io;as=APIGroupDiscoveryList;v=v2"

    def foos(scope, **extra):
        return {
            "resource": "foos",
            "responseKind": {"group": "", "version": "", "kind": "Foo"},
            "scope": scope,
            "singularResource": "foo",
            "verbs": ["get"],
            **extra,
        }

    bodies = {
        "/api": {"kind": "APIGroupDiscoveryList", "items": []},
        "/apis": {
            "kind": "APIGroupDiscoveryList",
            "items": [
                {
                    "metadata": {"name": "example.com"},
                    "versions": [
                        {
                            "version": "v2",
                            "freshness": "Stale",
                            "resources": [foos("Namespaced")],
                        },
                        {
                            "version": "v1",
                            "freshness": "Current",
                            "resources": [
                                foos("Cluster", shortNames=["fo"], categories=["all"]),
                                {"resource": "bars", "responseKind": {}},
                            ],
                        },
                    ],
                },
            ],
        },
    }

    async def send(self, request, **kwargs):
        return _discovery_response(request, bodies[request.url.path], aggregated)

    with patch.object(httpx.AsyncClient, "send", send):
        resources = await api.async_api_resources_uncached()
    assert "Skipping stale API group version example.com/v2" in caplog.text
    assert resources == [
        {
            "version": "example.com/v1",
            "name": "foos",
            "singularName": "foo",
            "namespaced": False,
            "kind": "Foo",
            "verbs": ["get"],
            "shortNames": ["fo"],
            "categories": ["all"],
        }
    ]


async def test_api_timeout(ns) -> None:
    from httpx import Timeout

    api = await kr8s.asyncio.api()
    api.timeout = 10
    await api.version()
    assert api._session
    assert api._session.timeout.read == 10
    api.timeout = 20
    await api.version()
    assert api._session.timeout.read == 20
    api.timeout = Timeout(30)
    await api.version()
    assert api._session.timeout.read == 30

    # A fast response can arrive inside a tiny timeout. A watch in an
    # empty namespace sends nothing, so the read always times out.
    api.timeout = 0.5
    with pytest.raises(APITimeoutError):
        async with api.call_api(
            "GET", url="pods", namespace=ns, params={"watch": "true"}
        ):
            pass  # pragma: no cover


async def test_get_retried_after_dropped_connection() -> None:
    api = await kr8s.asyncio.api()
    assert api._session
    send = api._session.request
    calls = 0

    async def flaky_request(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ReadError("connection dropped")
        return await send(**kwargs)

    with patch.object(api._session, "request", flaky_request):
        with patch("anyio.sleep", AsyncMock()):
            assert "gitVersion" in await api.version()
    assert calls == 2


async def test_get_gives_up_after_retries() -> None:
    api = await kr8s.asyncio.api()
    dropped = AsyncMock(side_effect=httpx.ReadError("connection dropped"))
    with patch.object(api._session, "request", dropped):
        with patch("anyio.sleep", AsyncMock()):
            with pytest.raises(httpx.ReadError):
                await api.version()
    assert dropped.await_count == 4


async def test_post_not_retried_after_dropped_connection() -> None:
    api = await kr8s.asyncio.api()
    dropped = AsyncMock(side_effect=httpx.ReadError("connection dropped"))
    with patch.object(api._session, "request", dropped):
        with pytest.raises(httpx.ReadError):
            async with api.call_api("POST", version="v1", url="namespaces"):
                pass  # pragma: no cover
    assert dropped.await_count == 1


async def test_error_in_caller_block_not_retried() -> None:
    api = await kr8s.asyncio.api()
    assert api._session
    send = AsyncMock(wraps=api._session.request)
    with patch.object(api._session, "request", send):
        with pytest.raises(httpx.ReadError):
            async with api.call_api("GET", version="", base="/version"):
                raise httpx.ReadError("raised in the caller's block")
    assert send.await_count == 1


async def test_api_factory_timeout() -> None:
    from httpx import Timeout

    api = await kr8s.asyncio.api(timeout=10)
    assert api._session
    assert api._session.timeout.read == 10
    assert await kr8s.asyncio.api(timeout=10) is api

    api = await kr8s.asyncio.api(timeout=Timeout(20, connect=5))
    assert api._session
    assert api._session.timeout.read == 20
    assert api._session.timeout.connect == 5

    # The factory's own version check uses the timeout too.
    with pytest.raises(APITimeoutError):
        await kr8s.asyncio.api(timeout=0.00001)


def test_api_factory_timeout_sync() -> None:
    api = kr8s.api(timeout=10)
    assert api._session
    assert api._session.timeout.read == 10


def _response(status, retry_after=None):
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    return httpx.Response(
        status,
        headers=headers,
        json={"message": f"status {status}"},
        request=httpx.Request("GET", "https://example.com"),
    )


async def test_retry_after_429_is_retried() -> None:
    api = await kr8s.asyncio.api()
    ok = httpx.Response(200, json={"items": []}, request=httpx.Request("GET", "/"))
    request = AsyncMock(side_effect=[_response(429, "2"), ok])
    with patch.object(api._session, "request", request):
        with patch("anyio.sleep", AsyncMock()) as sleep:
            async with api.call_api("GET", version="v1", url="pods") as response:
                assert response.status_code == 200
    assert request.await_count == 2
    sleep.assert_awaited_once_with(2)


@pytest.mark.parametrize("retry_after", ["0", "-1"])
async def test_retry_after_503_is_retried(retry_after) -> None:
    api = await kr8s.asyncio.api()
    ok = httpx.Response(200, json={}, request=httpx.Request("GET", "/"))
    request = AsyncMock(side_effect=[_response(503, retry_after), ok])
    with patch.object(api._session, "request", request):
        async with api.call_api("GET", version="v1", url="pods") as response:
            assert response.status_code == 200
    assert request.await_count == 2


@pytest.mark.parametrize(
    "status, retry_after",
    [
        (503, None),
        (429, None),
        (429, "Wed, 21 Oct 2026 07:28:00 GMT"),
        (429, "1_0"),
        (429, " 1"),
        (429, "１".encode()),
        (409, "0"),
    ],
)
async def test_retry_after_not_retried(status, retry_after) -> None:
    api = await kr8s.asyncio.api()
    request = AsyncMock(return_value=_response(status, retry_after))
    with patch.object(api._session, "request", request):
        with pytest.raises(kr8s.ServerError):
            async with api.call_api("GET", version="v1", url="pods"):
                pass  # pragma: no cover
    assert request.await_count == 1


async def test_retry_after_streamed_body_not_retried() -> None:
    api = await kr8s.asyncio.api()

    async def body():
        yield b"{}"  # pragma: no cover

    request = AsyncMock(return_value=_response(429, "0"))
    with patch.object(api._session, "request", request):
        with pytest.raises(kr8s.ServerError):
            async with api.call_api("POST", version="v1", url="pods", content=body()):
                pass  # pragma: no cover
    assert request.await_count == 1


async def test_retry_after_post_is_retried() -> None:
    api = await kr8s.asyncio.api()
    ok = httpx.Response(201, json={}, request=httpx.Request("POST", "/"))
    request = AsyncMock(side_effect=[_response(429, "0"), ok])
    with patch.object(api._session, "request", request):
        async with api.call_api(
            "POST", version="v1", url="pods", content=json.dumps({"kind": "Pod"})
        ) as response:
            assert response.status_code == 201
    assert request.await_count == 2
    assert request.await_args_list[1].kwargs["content"] == '{"kind": "Pod"}'


async def test_retry_after_stream_is_retried() -> None:
    api = await kr8s.asyncio.api()
    responses = [
        _response(429, "0"),
        httpx.Response(200, content=b"ok", request=httpx.Request("GET", "/")),
    ]
    calls = 0

    @asynccontextmanager
    async def stream(**kwargs):
        nonlocal calls
        calls += 1
        yield responses.pop(0)

    with patch.object(api._session, "stream", stream):
        async with api.call_api(
            "GET", version="v1", url="pods", stream=True
        ) as response:
            assert response.status_code == 200
    assert calls == 2


async def test_retry_after_error_in_caller_block_not_retried() -> None:
    api = await kr8s.asyncio.api()
    ok = httpx.Response(201, json={}, request=httpx.Request("POST", "/"))
    request = AsyncMock(return_value=ok)
    with patch.object(api._session, "request", request):
        with pytest.raises(kr8s.ServerError, match="status 429"):
            async with api.call_api("POST", version="v1", url="pods", content="{}"):
                _response(429, "0").raise_for_status()
    assert request.await_count == 1


async def test_retry_after_gives_up() -> None:
    from kr8s._api import MAX_RETRY_AFTER_ATTEMPTS

    api = await kr8s.asyncio.api()
    request = AsyncMock(return_value=_response(429, "0"))
    with patch.object(api._session, "request", request):
        with pytest.raises(kr8s.ServerError, match="status 429"):
            async with api.call_api("GET", version="v1", url="pods"):
                pass  # pragma: no cover
    assert request.await_count == MAX_RETRY_AFTER_ATTEMPTS + 1


async def test_forbidden_does_not_reauthenticate() -> None:
    api = await kr8s.asyncio.api()
    forbidden = httpx.Response(
        403,
        json={"message": "denied by webhook"},
        request=httpx.Request("GET", "https://example.com"),
    )
    with patch.object(
        api._session, "request", AsyncMock(return_value=forbidden)
    ) as request:
        with patch.object(api.auth, "reauthenticate", AsyncMock()) as reauthenticate:
            with pytest.raises(kr8s.ServerError, match="denied by webhook"):
                async with api.call_api("GET", version="v1", url="pods"):
                    pass  # pragma: no cover
    assert request.await_count == 1
    reauthenticate.assert_not_awaited()


async def test_unauthorized_in_caller_block_not_retried() -> None:
    api = await kr8s.asyncio.api()
    unauthorized = httpx.Response(
        401, request=httpx.Request("GET", "https://example.com")
    )
    assert api._session
    send = AsyncMock(wraps=api._session.request)
    with patch.object(api._session, "request", send):
        with patch.object(api.auth, "reauthenticate", AsyncMock()) as reauthenticate:
            with pytest.raises(kr8s.ServerError):
                async with api.call_api("GET", version="", base="/version"):
                    unauthorized.raise_for_status()
    assert send.await_count == 1
    reauthenticate.assert_not_awaited()


def _unauthorized(**kwargs) -> httpx.Response:
    return httpx.Response(401, request=httpx.Request("GET", "https://example.com"))


async def test_reauthenticate_keeps_requests_in_flight() -> None:
    api = await kr8s.asyncio.api()
    held = api._session
    assert held is not None
    send = held.request
    arrived, release = anyio.Event(), anyio.Event()

    async def request(**kwargs) -> httpx.Response:
        if arrived.is_set():
            return _unauthorized()
        arrived.set()
        await release.wait()
        return await send(**kwargs)

    with patch.object(held, "request", request):
        async with anyio.create_task_group() as tg:
            tg.start_soon(api.version)
            await arrived.wait()
            await api.version()
            assert api._session is not held
            assert not held.is_closed
            release.set()
    assert held.is_closed


async def test_concurrent_401s_reauthenticate_once() -> None:
    api = await kr8s.asyncio.api()
    arrived = 0
    all_arrived = anyio.Event()

    async def unauthorized(**kwargs) -> httpx.Response:
        nonlocal arrived
        arrived += 1
        if arrived == 4:
            all_arrived.set()
        await all_arrived.wait()
        return _unauthorized()

    with patch.object(api._session, "request", unauthorized):
        with patch.object(api.auth, "reauthenticate", AsyncMock()) as reauthenticate:
            async with anyio.create_task_group() as tg:
                for _ in range(4):
                    tg.start_soon(api.version)
    assert reauthenticate.await_count == 1


async def test_ssl_verification_error_renews_session() -> None:
    api = await kr8s.asyncio.api()
    held = api._session
    assert held is not None
    failing = AsyncMock(side_effect=ssl.SSLCertVerificationError())
    with patch.object(held, "request", failing):
        assert await api.version()
    assert failing.await_count == 1
    assert api._session is not held
    assert held.is_closed


async def test_stream_error_raises_server_error() -> None:
    api = await kr8s.asyncio.api()
    with pytest.raises(kr8s.ServerError, match="not found") as e:
        async with api.call_api(
            "GET",
            version="v1",
            namespace="default",
            url="pods/kr8s-absent/log",
            stream=True,
        ):
            pass  # pragma: no cover
    assert e.value.response.status_code == 404


def _fake_aconnect_ws(statuses, seen_tokens):
    @asynccontextmanager
    async def aconnect_ws(client, url, **kwargs):
        # The headers the upgrade request is sent with, auth flow included.
        request = client.build_request("GET", url)
        if client.auth is not None:
            request = await anext(client.auth.async_auth_flow(request))
        seen_tokens.append(request.headers.get("Authorization"))
        status = statuses.pop(0)
        if status != 101:
            raise httpx_ws.WebSocketUpgradeError(
                httpx.Response(status, request=httpx.Request("GET", url))
            )
        yield "websocket"

    return aconnect_ws


async def test_open_websocket_reauthenticates_on_upgrade_401() -> None:
    api = await kr8s.asyncio.api()

    async def reauthenticate():
        api.auth.token = "renewed"

    seen_tokens: list = []
    try:
        with (
            patch.object(api.auth, "token", "expired"),
            patch.object(
                api.auth, "reauthenticate", AsyncMock(side_effect=reauthenticate)
            ) as reauth,
            patch.object(
                httpx_ws, "aconnect_ws", _fake_aconnect_ws([401, 101], seen_tokens)
            ),
        ):
            await api._create_session()
            async with api.open_websocket(version="v1", url="pods") as ws:
                assert ws == "websocket"
    finally:
        await api._create_session()
    reauth.assert_awaited_once()
    assert seen_tokens == ["Bearer expired", "Bearer renewed"]


@pytest.mark.parametrize(
    "statuses, reauths",
    [([400], 0), ([403], 0), ([500], 0), ([401] * 4, 3)],
)
async def test_open_websocket_upgrade_error_raises(statuses, reauths) -> None:
    api = await kr8s.asyncio.api()
    attempts = len(statuses)
    seen_tokens: list = []
    with (
        patch.object(api.auth, "reauthenticate", AsyncMock()) as reauth,
        patch.object(api, "_create_session", AsyncMock()),
        patch.object(httpx_ws, "aconnect_ws", _fake_aconnect_ws(statuses, seen_tokens)),
    ):
        with pytest.raises(httpx_ws.WebSocketUpgradeError):
            async with api.open_websocket(version="v1", url="pods"):
                pass  # pragma: no cover
    assert reauth.await_count == reauths
    assert len(seen_tokens) == attempts


async def test_open_websocket_does_not_retry_after_connecting() -> None:
    api = await kr8s.asyncio.api()
    seen_tokens: list = []
    with (
        patch.object(api.auth, "reauthenticate", AsyncMock()) as reauth,
        patch.object(httpx_ws, "aconnect_ws", _fake_aconnect_ws([101], seen_tokens)),
    ):
        with pytest.raises(httpx_ws.WebSocketUpgradeError):
            async with api.open_websocket(version="v1", url="pods"):
                raise httpx_ws.WebSocketUpgradeError(
                    httpx.Response(401, request=httpx.Request("GET", "pods"))
                )
    reauth.assert_not_awaited()
    assert len(seen_tokens) == 1


async def test_open_websocket_disconnect_error_raises() -> None:
    api = await kr8s.asyncio.api()

    @asynccontextmanager
    async def aconnect_ws(client, url, **kwargs):
        raise httpx_ws.WebSocketDisconnect(code=1011)
        yield  # pragma: no cover

    with (
        patch.object(api.auth, "reauthenticate", AsyncMock()) as reauth,
        patch.object(httpx_ws, "aconnect_ws", aconnect_ws),
    ):
        with pytest.raises(httpx_ws.WebSocketDisconnect):
            async with api.open_websocket(version="v1", url="pods"):
                pass  # pragma: no cover
    reauth.assert_not_awaited()


async def test_lookup_kind():
    api = await kr8s.asyncio.api()

    assert await api.lookup_kind("no") == ("Node/v1", "nodes", False)
    assert await api.lookup_kind("nodes") == ("Node/v1", "nodes", False)
    assert await api.lookup_kind("po") == ("Pod/v1", "pods", True)
    assert await api.lookup_kind("pods/v1") == ("Pod/v1", "pods", True)
    assert await api.lookup_kind("CSIStorageCapacity") == (
        "CSIStorageCapacity.storage.k8s.io/v1",
        "csistoragecapacities",
        True,
    )
    assert await api.lookup_kind("role") == (
        "Role.rbac.authorization.k8s.io/v1",
        "roles",
        True,
    )
    assert await api.lookup_kind("roles") == (
        "Role.rbac.authorization.k8s.io/v1",
        "roles",
        True,
    )
    assert await api.lookup_kind("roles.v1.rbac.authorization.k8s.io") == (
        "Role.rbac.authorization.k8s.io/v1",
        "roles",
        True,
    )
    assert await api.lookup_kind("roles.rbac.authorization.k8s.io") == (
        "Role.rbac.authorization.k8s.io/v1",
        "roles",
        True,
    )


async def test_lookup_kind_with_a_hyphenated_singular():
    api = await kr8s.asyncio.api()
    resources = AsyncMock(
        return_value=[
            {
                "version": "k8s.cni.cncf.io/v1",
                "name": "network-attachment-definitions",
                "singularName": "network-attachment-definition",
                "kind": "NetworkAttachmentDefinition",
                "namespaced": True,
            }
        ]
    )
    with patch.object(api, "async_api_resources", resources):
        with patch.object(api, "async_api_resources_uncached", resources):
            assert await api.lookup_kind("NetworkAttachmentDefinition") == (
                "NetworkAttachmentDefinition.k8s.cni.cncf.io/v1",
                "network-attachment-definitions",
                True,
            )


async def test_lookup_kind_keeps_kind_case(example_crd, ensure_gc):
    api = await kr8s.asyncio.api()
    kind, plural, namespaced = await api.lookup_kind("shirt")
    assert kind == "Shirt.stable.example.com/v1"
    assert new_class(kind, namespaced=namespaced, plural=plural).kind == "Shirt"


async def test_lookup_kind_group_prefix_and_version():
    api = await kr8s.asyncio.api()

    assert await api.lookup_kind("storageclasses.storage") == (
        "StorageClass.storage.k8s.io/v1",
        "storageclasses",
        False,
    )
    assert await api.lookup_kind("deployments/v1") == (
        "Deployment.apps/v1",
        "deployments",
        True,
    )


def _discovered(version, name, singular, kind):
    return {
        "version": version,
        "name": name,
        "singularName": singular,
        "kind": kind,
        "namespaced": True,
    }


@pytest.mark.parametrize(
    "lookup,expected",
    [
        ("networkpolicies.projectcalico.org", "projectcalico.org/v3"),
        ("networkpolicies.crd.projectcalico.org", "crd.projectcalico.org/v1"),
        ("storageclasses.storage", "storage.k8s.io/v1"),
        ("widgets/v1", "example.com/v1"),
        ("widgets.example.com/v1", "example.com/v1"),
        ("gadgets.example.com", "example.com/v1"),
    ],
)
async def test_lookup_kind_matches_group_and_version_exactly(lookup, expected):
    api = await kr8s.asyncio.api()
    resources = AsyncMock(
        return_value=[
            _discovered(
                "crd.projectcalico.org/v1",
                "networkpolicies",
                "networkpolicy",
                "NetworkPolicy",
            ),
            _discovered(
                "projectcalico.org/v3",
                "networkpolicies",
                "networkpolicy",
                "NetworkPolicy",
            ),
            _discovered(
                "decoy.example.com/v1", "storageclasses", "storageclass", "StorageClass"
            ),
            _discovered(
                "storage.k8s.io/v1", "storageclasses", "storageclass", "StorageClass"
            ),
            _discovered("example.com/v1beta1", "widgets", "widget", "Widget"),
            _discovered("example.com/v1", "widgets", "widget", "Widget"),
            _discovered("example.com.au/v1", "gadgets", "gadget", "Gadget"),
            _discovered("example.com/v1", "gadgets", "gadget", "Gadget"),
        ]
    )
    with patch.object(api, "async_api_resources", resources):
        with patch.object(api, "async_api_resources_uncached", resources):
            kind, _, _ = await api.lookup_kind(lookup)
    assert kind.split(".", 1)[1] == expected


@pytest.mark.parametrize(
    "lookup,expected",
    [
        ("networkpolicies.projectcalico.org", "NetworkPolicy.projectcalico.org/v3"),
        ("networkpolicies.example.com", None),
        ("networkpolicies.networking.k8s.io/v2", None),
        ("networkpolicies.v1", None),
    ],
)
async def test_lookup_kind_cache_miss_keeps_group_and_version(lookup, expected):
    api = await kr8s.asyncio.api()
    cached = [
        _discovered(
            "networking.k8s.io/v1", "networkpolicies", "networkpolicy", "NetworkPolicy"
        )
    ]
    uncached = cached + [
        _discovered(
            "projectcalico.org/v3", "networkpolicies", "networkpolicy", "NetworkPolicy"
        )
    ]
    with patch.object(api, "async_api_resources", AsyncMock(return_value=cached)):
        with patch.object(
            api, "async_api_resources_uncached", AsyncMock(return_value=uncached)
        ):
            if expected is None:
                with pytest.raises(
                    ValueError, match=re.escape(f"Kind {lookup} not found")
                ):
                    await api.lookup_kind(lookup)
            else:
                kind, _, _ = await api.lookup_kind(lookup)
                assert kind == expected


# Like kubectl, "pods.v1" names the group "v1", not the version.
@pytest.mark.parametrize(
    "lookup", ["pods.v1", "deployments.extensions", "deployments.apps/v1beta1"]
)
async def test_lookup_kind_rejects_unknown_group_or_version(lookup):
    api = await kr8s.asyncio.api()
    with pytest.raises(ValueError, match=re.escape(f"Kind {lookup} not found")):
        await api.lookup_kind(lookup)


async def test_nonexisting_resource_type():
    api = await kr8s.asyncio.api()

    with pytest.raises(ValueError):
        async for _ in api.get("foo.bar.baz/v1"):
            pass


async def test_get_kind_discovery_error():
    api = await kr8s.asyncio.api()
    error = ServerError("the server is currently unable to handle the request")
    with patch.object(api, "async_lookup_kind", side_effect=error):
        with pytest.warns(UserWarning, match="unable to handle"):
            with pytest.raises(ValueError, match="Unknown API version"):
                [_ async for _ in api.get("shirts.stable.example.com")]


@pytest.mark.parametrize(
    "code, body, message, status",
    [
        (
            500,
            {"kind": "Status", "message": "webhook failed"},
            "webhook failed",
            {"kind": "Status", "message": "webhook failed"},
        ),
        (
            409,
            {"kind": "Status", "reason": "AlreadyExists"},
            "409 Conflict",
            {"kind": "Status", "reason": "AlreadyExists"},
        ),
        (
            502,
            "<html>Bad Gateway</html>",
            "502 Bad Gateway",
            "<html>Bad Gateway</html>",
        ),
    ],
)
async def test_server_error_reads_the_body(code, body, message, status):
    api = await kr8s.asyncio.api()
    content = {"json": body} if isinstance(body, dict) else {"text": body}
    response = httpx.Response(
        code, request=httpx.Request("GET", "https://example.com"), **content
    )
    with patch.object(api._session, "request", AsyncMock(return_value=response)):
        with pytest.raises(kr8s.ServerError, match=message) as e:
            async with api.call_api("GET", version="v1", url="pods"):
                pass  # pragma: no cover
    assert e.value.status == status


@pytest.mark.parametrize(
    "kind",
    [
        "csr",
        "certificatesigningrequest",
        "certificatesigningrequests",
        "certificatesigningrequest.certificates.k8s.io",
        "certificatesigningrequests.certificates.k8s.io",
        "certificatesigningrequest.v1.certificates.k8s.io",
        "certificatesigningrequests.v1.certificates.k8s.io",
        "certificatesigningrequest.certificates.k8s.io/v1",
        "certificatesigningrequests.certificates.k8s.io/v1",
    ],
)
async def test_dynamic_classes(kind, ensure_gc):
    from kr8s.asyncio.objects import get_class

    api = await kr8s.asyncio.api()

    with pytest.raises(KeyError):
        get_class("certificatesigningrequest", "certificates.k8s.io/v1")

    with pytest.raises(KeyError):
        async for _ in api.get(kind, allow_unknown_type=False):
            pass

    async for _ in api.get(kind):
        pass


@pytest.mark.parametrize(
    "kind",
    [
        "ingress.networking.k8s.io",
        "networkpolicies.networking.k8s.io",
        "csistoragecapacities.storage.k8s.io",
        "CSIStorageCapacity",
    ],
)
async def test_get_dynamic_plurals(kind, ensure_gc):
    api = await kr8s.asyncio.api()
    assert isinstance([resource async for resource in api.get(kind)], list)


async def test_get_reads_scope_of_guessed_kind(example_crd_spec):
    from kr8s.asyncio.objects import CustomResourceDefinition, object_from_spec

    api = await kr8s.asyncio.api()
    group = f"guessed-get-{uuid.uuid4().hex[:8]}.example.com"
    spec = copy.deepcopy(example_crd_spec)
    spec["metadata"]["name"] = f"gizmoes.{group}"
    spec["spec"]["group"] = group
    spec["spec"]["scope"] = "Cluster"
    spec["spec"]["names"] = {"plural": "gizmoes", "singular": "gizmo", "kind": "Gizmo"}
    crd = await CustomResourceDefinition(spec)
    await crd.create()
    try:
        guessed = object_from_spec(
            {"apiVersion": f"{group}/v1", "kind": "Gizmo", "metadata": {"name": "a"}},
            allow_unknown_type=True,
        )
        assert guessed.namespaced is True
        assert guessed.plural == "gizmos"
        # Discovery answers 404 for a moment after the CRD is created.
        with anyio.fail_after(60):
            while True:
                with contextlib.suppress(ValueError, kr8s.ServerError):
                    await api.async_lookup_kind(f"gizmoes.{group}")
                    break
                await anyio.sleep(0.1)  # pragma: no cover
        assert [g async for g in api.get(f"gizmoes.{group}")] == []
        async with api.async_get_kind(f"gizmoes.{group}") as (cls, _):
            assert cls.namespaced is False
            assert cls.endpoint == "gizmoes"
    finally:
        await crd.delete()


async def test_two_pods(ns, pause_image):
    gen_kwargs = {
        "generate_name": "example-",
        "image": pause_image,
        "namespace": ns,
    }
    pods = [await Pod.gen(**gen_kwargs), await Pod.gen(**gen_kwargs)]

    async with anyio.create_task_group() as tg:
        for pod in pods:
            tg.start_soon(pod.create)

    async with anyio.create_task_group() as tg:
        for pod in pods:
            tg.start_soon(pod.wait, "condition=Ready")

    pods_api = [
        pod
        async for pod in kr8s.asyncio.get(
            "Pod", pods[0].name, pods[1].name, namespace=ns
        )
    ]
    assert len(pods_api) == 2

    async with anyio.create_task_group() as tg:
        for pod in pods:
            tg.start_soon(pod.delete)


async def test_create(example_pod_spec, example_service_spec):
    pod = await Pod(example_pod_spec)
    service = await Service(example_service_spec)
    resources = [pod, service]
    await kr8s.asyncio.create(resources)
    assert await pod.exists(), "Pod should exist after creation"
    assert await service.exists(), "Service should exist after creation"
    await pod.delete()
    await service.delete()


async def test_create_with_api(example_pod_spec, ns):
    pod = await Pod(example_pod_spec)
    del pod.raw["metadata"]["namespace"]
    other = await kr8s.asyncio.api(namespace=ns)
    assert pod.api is not other
    with patch.object(other, "call_api", wraps=other.call_api) as call_api:
        await kr8s.asyncio.create([pod], api=other)
    call_api.assert_called_once()
    assert pod.api is other
    assert pod.namespace == ns
    await pod.delete()


async def test_create_keeps_bound_api(example_pod_spec):
    default = await kr8s.asyncio.api()
    bound = await kr8s.asyncio.api(namespace="default")
    assert bound is not default
    pod = await Pod(example_pod_spec, api=bound)
    with patch.object(bound, "call_api", wraps=bound.call_api) as call_api:
        await kr8s.asyncio.create([pod])
    call_api.assert_called_once()
    assert pod.api is bound
    await pod.delete()


def test_create_with_api_sync(example_pod_spec, ns):
    pod = SyncPod(example_pod_spec)
    other = kr8s.api(namespace=ns)
    assert pod.api is not other
    with patch.object(other, "call_api", wraps=other.call_api) as call_api:
        kr8s.create([pod], api=other)
    call_api.assert_called_once()
    pod.delete()


def test_create_sync(example_pod_spec, example_service_spec):
    pod = SyncPod(example_pod_spec)
    service = SyncService(example_service_spec)
    assert pod._asyncio is False
    assert service._asyncio is False
    resources = [pod, service]
    kr8s.create(resources)
    assert pod.exists(), "Pod should exist after creation"
    assert service.exists(), "Service should exist after creation"
    pod.delete()
    service.delete()


async def test_create_with_apply(example_pod_spec, example_service_spec):
    pod = await Pod(example_pod_spec)
    service = await Service(example_service_spec)
    resources = [pod, service]
    await kr8s.asyncio.apply(resources)
    assert await pod.exists(), "Pod should exist after creation"
    assert await service.exists(), "Service should exist after creation"
    await pod.delete()
    await service.delete()


async def test_update_with_apply(example_pod_spec, example_service_spec):
    pod = await Pod(example_pod_spec)
    service = await Service(example_service_spec)
    resources = [pod, service]
    await kr8s.asyncio.create(resources)
    pod.labels["foo"] = "bar"
    await kr8s.asyncio.apply([pod])
    assert pod.labels["foo"] == "bar", "Apply should send updated resource"
    updated_pod = await Pod.get(pod.name, namespace=pod.namespace)
    assert (
        updated_pod.labels["foo"] == "bar"
    ), "Pod we got by re-fetching should have updated labels"
    await pod.delete()


async def test_apply_update_with_ssa(example_pod_spec, example_service_spec):
    pod = await Pod(example_pod_spec)
    service = await Service(example_service_spec)
    resources = [pod, service]
    await kr8s.asyncio.apply(resources, server_side=True)

    pod.labels["foo"] = "bar"
    await pod.apply(server_side=True)
    assert pod.labels["foo"] == "bar", "SSA update should send updated resource"
    assert await pod.exists(), "Pod should exist after creation"
    assert pod.labels["foo"] == "bar", "SSA update should send updated resource"


async def test_apply_update_with_ssa_force(example_pod_spec, example_service_spec):
    """
    SSA has semantics about modifying fields owned by other managers.

    We would need to use the force option to override this.
    """
    pod = await Pod(example_pod_spec)
    pod.labels["my_field"] = "other-manager"
    service = await Service(example_service_spec)
    resources = [pod, service]

    other_api = await kr8s.asyncio.api(field_manager="other-manager")
    pod.api = other_api  # api param in helpers is ignored
    await kr8s.asyncio.apply(resources, server_side=True)
    assert await pod.exists(), "Pod should exist after creation"

    api = await kr8s.asyncio.api(field_manager="kr8s")
    pod.api = api  # api param in helpers is ignored
    with pytest.RaisesGroup(ServerError):
        pod.labels["my_field"] = "changed"
        await kr8s.asyncio.apply([pod], server_side=True)

    await kr8s.asyncio.apply([pod], server_side=True, force_conflicts=True)
    assert await pod.exists(), "Pod should exist after creation"
    assert (
        pod.labels["my_field"] == "changed"
    ), "SSA update should send updated resource"


async def test_apply_creates_if_not_exists(example_pod_spec):
    pod = await Pod(example_pod_spec)
    assert not await pod.exists()
    await pod.apply()
    assert await pod.exists(), "Pod should exist after creation"


async def test_apply_uses_the_api_it_is_given(example_pod_spec):
    """`Api.async_apply` delegates to the resource, so without passing itself
    the request goes through `resource.api` and the `api` argument decides
    nothing. Same defect as `create` had, same consequence: with two clusters
    the object lands in the wrong one."""
    pod = await Pod(example_pod_spec)
    other = await kr8s.asyncio.api(field_manager="other-manager")
    assert pod.api is not other

    await kr8s.asyncio.apply([pod], api=other, server_side=True)

    managers = {e["manager"] for e in pod.raw["metadata"]["managedFields"]}
    assert (
        "other-manager" in managers
    ), f"apply used the pod's own api, not the one passed in; managers={managers}"
    await pod.delete()


async def test_client_side_apply_creates_through_the_api_it_is_given(
    example_pod_spec,
):
    """A client-side apply of a missing object creates it, and the create
    goes through the same api as the patch that found it missing."""
    bound = await kr8s.asyncio.api(field_manager="bound-to-the-object")
    other = await kr8s.asyncio.api(field_manager="other-manager")
    pod = await Pod(example_pod_spec, api=bound)

    with patch.object(bound, "call_api", wraps=bound.call_api) as bound_spy:
        with patch.object(other, "call_api", wraps=other.call_api) as other_spy:
            await kr8s.asyncio.apply([pod], api=other)

    assert [c.args[0] for c in other_spy.call_args_list] == ["PATCH", "POST"]
    assert not bound_spy.called
    assert await pod.exists()
    await pod.delete()


async def test_create_through_the_api_it_is_given(example_pod_spec):
    bound = await kr8s.asyncio.api(field_manager="bound-to-the-object")
    other = await kr8s.asyncio.api(field_manager="other-manager")
    pod = await Pod(example_pod_spec, api=bound)

    with patch.object(bound, "call_api", wraps=bound.call_api) as bound_spy:
        with patch.object(other, "call_api", wraps=other.call_api) as other_spy:
            await pod.create(api=other)

    assert [c.args[0] for c in other_spy.call_args_list] == ["POST"]
    assert not bound_spy.called
    assert pod.api is bound
    await pod.delete()


def test_create_through_the_api_it_is_given_sync(example_pod_spec):
    bound = kr8s.api(field_manager="bound-to-the-object")
    other = kr8s.api(field_manager="other-manager")
    pod = SyncPod(example_pod_spec, api=bound)

    with patch.object(bound, "call_api", wraps=bound.call_api) as bound_spy:
        with patch.object(other, "call_api", wraps=other.call_api) as other_spy:
            pod.create(api=other)

    assert [c.args[0] for c in other_spy.call_args_list] == ["POST"]
    assert not bound_spy.called
    pod.delete()


async def test_apply_without_an_api_keeps_the_objects_binding(example_pod_spec):
    """With no argument each resource keeps the api it is bound to, so
    `apply([obj])` and `obj.apply()` reach the same cluster."""
    default = await kr8s.asyncio.api()
    bound = await kr8s.asyncio.api(field_manager="bound-to-the-object")
    assert bound is not default

    pod = await Pod(example_pod_spec, api=bound)
    await kr8s.asyncio.apply([pod], server_side=True)

    managers = {e["manager"] for e in pod.raw["metadata"]["managedFields"]}
    assert (
        "bound-to-the-object" in managers
    ), f"apply ignored the api the pod is bound to; managers={managers}"
    await pod.delete()


@pytest.mark.parametrize("given_api", [False, True])
@pytest.mark.parametrize("ordered", [False, True])
async def test_apply_ordered_sends_one_at_a_time(
    example_pod_spec, example_service_spec, given_api, ordered
):
    resources = [await Pod(example_pod_spec), await Service(example_service_spec)]
    started = []
    in_flight = []

    async def fake_apply(self, **kwargs):
        started.append(self.kind)
        in_flight.append(self)
        await anyio.lowlevel.checkpoint()
        assert len(in_flight) == (1 if ordered else len(resources))
        await anyio.lowlevel.checkpoint()
        in_flight.remove(self)

    api = await kr8s.asyncio.api() if given_api else None
    with patch.object(APIObject, "async_apply", fake_apply):
        await kr8s.asyncio.apply(resources, api=api, server_side=True, ordered=ordered)
    assert started == ["Pod", "Service"]


async def test_apply_ordered_namespace_first(example_pod_spec):
    name = "kr8s-ordered-" + uuid.uuid4().hex[:10]
    namespace = await Namespace(
        {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name}}
    )
    spec = copy.deepcopy(example_pod_spec)
    spec["metadata"]["namespace"] = name
    pod = await Pod(spec)
    try:
        api = await kr8s.asyncio.api()
        await api.apply(
            [namespace, pod], server_side=True, force_conflicts=True, ordered=True
        )
        assert await pod.exists()
    finally:
        await namespace.delete()


async def test_apply_ordered_stops_at_first_error(example_pod_spec):
    bad_spec = copy.deepcopy(example_pod_spec)
    bad_spec["metadata"]["name"] = "Not_A_Valid_Name"
    bad = await Pod(bad_spec)
    good = await Pod(example_pod_spec)
    with pytest.raises(ServerError) as exc_info:
        await kr8s.asyncio.apply([bad, good], server_side=True, ordered=True)
    assert exc_info.value.response.status_code == 422
    assert not await good.exists()


def test_apply_ordered_sync(example_pod_spec, example_service_spec):
    bad_spec = copy.deepcopy(example_pod_spec)
    bad_spec["metadata"]["name"] = "Not_A_Valid_Name"
    with pytest.raises(ServerError):
        kr8s.apply(
            [SyncPod(bad_spec), SyncPod(example_pod_spec)],
            server_side=True,
            ordered=True,
        )
    assert not SyncPod(example_pod_spec).exists()

    pod = SyncPod(example_pod_spec)
    service = SyncService(example_service_spec)
    kr8s.api().apply([pod, service], server_side=True, ordered=True)
    assert pod.exists()
    assert service.exists()
    pod.delete()
    service.delete()


async def test_apply_takes_a_field_manager_per_call(example_pod_spec):
    """The client-wide binding cannot express a caller that applies objects
    under several managers in one run, so the argument overrides it."""
    api = await kr8s.asyncio.api(field_manager="bound-to-the-client")
    pod = await Pod(example_pod_spec, api=api)

    await pod.apply(server_side=True, field_manager="per-call")

    managers = {e["manager"] for e in pod.raw["metadata"]["managedFields"]}
    assert "per-call" in managers
    assert "bound-to-the-client" not in managers
    await pod.delete()


async def test_create_and_patch_write_as_the_clients_field_manager(example_pod_spec):
    """A client bound to a field manager writes under it on every verb, not
    only on apply. Without `fieldManager` the API server names the writer
    after the User-Agent, so one client shows up as two managers."""
    api = await kr8s.asyncio.api(field_manager="bound-writer")
    pod = await Pod(example_pod_spec, api=api)

    await pod.create()
    created = {
        e["manager"]
        for e in pod.raw["metadata"]["managedFields"]
        if e["operation"] == "Update" and "subresource" not in e
    }
    await pod.patch({"metadata": {"labels": {"patched": "yes"}}})
    patched = {
        e["manager"]
        for e in pod.raw["metadata"]["managedFields"]
        if e["operation"] == "Update" and "subresource" not in e
    }

    assert created == {"bound-writer"}, f"create wrote as {created}"
    assert patched == {"bound-writer"}, f"patch wrote as {patched}"
    await pod.delete()


async def test_a_client_without_a_field_manager_sends_none(example_pod_spec):
    """Unbound clients keep upstream's behaviour: the server picks the name."""
    pod = await Pod(example_pod_spec)
    assert not pod.api.field_manager

    await pod.create()
    await pod.patch({"metadata": {"labels": {"patched": "yes"}}})

    managers = {e["manager"] for e in pod.raw["metadata"]["managedFields"]}
    assert managers
    assert "bound-writer" not in managers
    await pod.delete()


async def test_apply_returns_the_merged_object(example_pod_spec):
    """A dry run stores nothing, so what it returns is the only way to see
    the result. `ekn clusterdiff` is built on exactly this."""
    pod = await Pod(example_pod_spec)

    merged = await pod.apply(server_side=True, dry_run="server")

    assert merged["metadata"]["name"] == pod.name
    # Defaulted by the API server, so it proves the answer came from there
    # rather than being the object we sent.
    assert merged["spec"]["restartPolicy"]
    assert not await pod.exists()


@pytest.mark.parametrize("server_side", [False, True])
async def test_apply_a_character_outside_the_bmp(example_pod_spec, server_side):
    """The server parses a server-side apply body as YAML, which refuses the
    surrogate pair escape of a character such as 🏆."""
    pod = await Pod(example_pod_spec)
    pod.annotations = {"kr8s.io/trophy": "🏆"}

    merged = await pod.apply(server_side=server_side, dry_run="server")

    assert merged["metadata"]["annotations"]["kr8s.io/trophy"] == "🏆"


async def test_a_failed_apply_leaves_managed_fields_alone(example_pod_spec):
    """The apply body is built from a copy, so a request that never succeeds
    does not leave the caller's object stripped of a field it had."""
    pod = await Pod(example_pod_spec)
    await pod.apply()
    assert pod.raw["metadata"]["managedFields"]

    pod["my_field"] = "value"
    with pytest.raises(ServerError):
        await pod.apply(validate="strict")

    assert pod.raw["metadata"][
        "managedFields"
    ], "a failed apply destroyed managedFields on the object"


@pytest.mark.parametrize("server_side", [False, True])
async def test_apply_twice_over_the_same_object(example_pod_spec, server_side):
    """An apply stores the API server's answer in ``raw``, so a second apply
    of the same object sends back whatever that answer carried.

    Two fields in it are refused. ``metadata.managedFields`` comes back with
    "must be nil", and ``metadata.resourceVersion`` makes the request an
    optimistic lock, so it answers 409 as soon as anything else has written
    to the object. Neither is a field the caller asked to send.

    ``async_apply`` drops the first and ``raw_template`` drops the second.
    This covers both, because nothing else applies the same object twice.
    """
    pod = await Pod(example_pod_spec)
    await pod.apply(server_side=server_side)
    assert "managedFields" in pod.raw["metadata"]
    assert "resourceVersion" in pod.raw["metadata"]

    # Move the object on through a second handle, so the resourceVersion this
    # one holds is stale -- what another writer does to it in the meantime.
    other = await Pod.get(pod.name, namespace=pod.namespace)
    await other.patch({"metadata": {"labels": {"bump": "1"}}})

    await pod.apply(server_side=server_side)
    assert await pod.exists(), "Pod should still exist after a second apply"


async def test_apply_custom_resource(example_crd, ns):
    """A custom resource takes no strategic merge patch, so the API server
    refuses one with 415 before it looks the object up. Client-side apply
    has to send a merge patch, as kubectl does for a type it does not know."""
    await example_crd.wait("condition=Established", timeout=60)
    Shirt = kr8s.asyncio.objects.new_class(
        "Shirt", version="stable.example.com/v1", plural="shirts"
    )
    spec = {
        "apiVersion": "stable.example.com/v1",
        "kind": "Shirt",
        "metadata": {"name": "applied", "namespace": ns},
        "spec": {"color": "red"},
    }
    shirt = await Shirt(spec)
    await shirt.apply()
    assert await shirt.exists(), "apply should create the custom resource"

    spec["spec"]["color"] = "blue"
    await (await Shirt(spec)).apply()
    shirt = await Shirt.get("applied", namespace=ns)
    assert shirt.spec.color == "blue", "apply should update the custom resource"


async def test_apply_merges_lists_of_builtin_objects(example_deployment_spec):
    """A built-in kind still gets a strategic merge patch, which merges
    containers by name. A container that another client added survives a
    second apply of the same manifest."""
    spec = copy.deepcopy(example_deployment_spec)
    spec["spec"]["replicas"] = 0
    deployment = await kr8s.asyncio.objects.Deployment(spec)
    await deployment.create()
    sidecar = {**spec["spec"]["template"]["spec"]["containers"][0], "name": "sidecar"}
    await deployment.patch(
        [{"op": "add", "path": "/spec/template/spec/containers/-", "value": sidecar}],
        type="json",
    )

    await (await kr8s.asyncio.objects.Deployment(spec)).apply()
    await deployment.refresh()
    assert [c.name for c in deployment.spec.template.spec.containers] == [
        "pause",
        "sidecar",
    ]
    await deployment.delete()


@pytest.mark.parametrize("dry_run", ["server", True])
async def test_apply_dry_run_does_not_persist(example_pod_spec, dry_run):
    pod = await Pod(example_pod_spec)
    await pod.apply(dry_run=dry_run)
    assert not await pod.exists(), "A dry run must not create the object"


async def test_apply_dry_run_leaves_raw_alone(example_pod_spec):
    """A dry run stores nothing, so keeping its answer would leave the object
    holding a resourceVersion and a uid that no stored object has."""
    pod = await Pod(example_pod_spec)
    await pod.apply()
    before = copy.deepcopy(pod.raw.to_dict())

    await pod.apply(dry_run="server")

    assert pod.raw.to_dict() == before


async def test_apply_dry_run_still_validates(example_pod_spec):
    """The point of a server dry run: admission and validation run, so this
    is refused without anything being stored."""
    pod = await Pod(example_pod_spec)
    pod["my_field"] = "value"
    with pytest.raises(ServerError):
        await pod.apply(dry_run="server", validate="strict")
    assert not await pod.exists()


@pytest.mark.parametrize("dry_run", ["none", False])
async def test_apply_without_dry_run_persists(example_pod_spec, dry_run):
    pod = await Pod(example_pod_spec)
    await pod.apply(dry_run=dry_run)
    assert await pod.exists()


async def test_apply_rejects_an_unknown_dry_run_strategy(example_pod_spec):
    """`kubectl` also takes `--dry-run=client`, which has nothing to print
    here. Accepting it as a no-op would make a caller who asked for a dry run
    get a real write, so it is refused instead."""
    pod = await Pod(example_pod_spec)
    with pytest.raises(ValueError, match="Invalid dry_run option"):
        await pod.apply(dry_run="client")
    assert not await pod.exists()


async def test_apply_validate_strict(example_pod_spec):
    pod = await Pod(example_pod_spec)
    pod["my_field"] = "value"
    with pytest.raises(ServerError):
        await pod.apply(validate="strict")


async def test_apply_validate_warn(example_pod_spec, caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.WARNING)
    pod = await Pod(example_pod_spec)
    pod["my_field0"] = "value"
    pod["my_field1"] = "value"
    await pod.apply(validate="warn")
    assert any(
        r"unknown field \"my_field0\"" in record.msg for record in caplog.records
    )
    assert any(
        r"unknown field \"my_field1\"" in record.msg for record in caplog.records
    )


async def test_apply_validate_ignore(
    example_pod_spec, caplog: pytest.LogCaptureFixture
):
    caplog.set_level(logging.WARNING)
    pod = await Pod(example_pod_spec)
    pod["my_field0"] = "value"
    pod["my_field1"] = "value"
    await pod.apply(validate="ignore")
    assert all(r"unknown field" not in record.msg for record in caplog.records)


@pytest.mark.parametrize("given_api", [False, True])
@pytest.mark.parametrize("ordered", [False, True])
async def test_create_ordered_sends_one_at_a_time(
    example_pod_spec, example_service_spec, given_api, ordered
):
    resources = [await Pod(example_pod_spec), await Service(example_service_spec)]
    started = []
    in_flight = []

    async def fake_create(self, **kwargs):
        started.append(self.kind)
        in_flight.append(self)
        await anyio.lowlevel.checkpoint()
        assert len(in_flight) == (1 if ordered else len(resources))
        await anyio.lowlevel.checkpoint()
        in_flight.remove(self)

    api = await kr8s.asyncio.api() if given_api else None
    with patch.object(APIObject, "async_create", fake_create):
        await kr8s.asyncio.create(resources, api=api, ordered=ordered)
    assert started == ["Pod", "Service"]


async def test_create_ordered_namespace_first(example_pod_spec):
    name = "kr8s-ordered-" + uuid.uuid4().hex[:10]
    namespace = await Namespace(
        {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name}}
    )
    spec = copy.deepcopy(example_pod_spec)
    spec["metadata"]["namespace"] = name
    pod = await Pod(spec)
    try:
        api = await kr8s.asyncio.api()
        await api.create([namespace, pod], ordered=True)
        assert await pod.exists()
    finally:
        await namespace.delete()


async def test_create_ordered_stops_at_first_error(example_pod_spec):
    bad_spec = copy.deepcopy(example_pod_spec)
    bad_spec["metadata"]["name"] = "Not_A_Valid_Name"
    bad = await Pod(bad_spec)
    good = await Pod(example_pod_spec)
    with pytest.raises(kr8s.ServerError) as exc_info:
        await kr8s.asyncio.create([bad, good], ordered=True)
    assert exc_info.value.response.status_code == 422
    assert not await good.exists()


def test_create_ordered_sync(example_pod_spec, example_service_spec):
    bad_spec = copy.deepcopy(example_pod_spec)
    bad_spec["metadata"]["name"] = "Not_A_Valid_Name"
    with pytest.raises(kr8s.ServerError):
        kr8s.create([SyncPod(bad_spec), SyncPod(example_pod_spec)], ordered=True)
    assert not SyncPod(example_pod_spec).exists()

    pod = SyncPod(example_pod_spec)
    service = SyncService(example_service_spec)
    kr8s.api().create([pod, service], ordered=True)
    assert pod.exists()
    assert service.exists()
    pod.delete()
    service.delete()


@pytest.mark.parametrize(
    "version",
    [
        "1.27.0",
        "v1.27.0",
        "1.27.0-eks-113cf36",
        "v1.27.0-eks-113cf36",
        f"{KUBERNETES_MAXIMUM_SUPPORTED_VERSION.major}.{KUBERNETES_MAXIMUM_SUPPORTED_VERSION.minor + 1}",
        "asdkjhaskdjhasd",
    ],
)
async def test_bad_kubernetes_version(version):
    api = await kr8s.asyncio.api()
    keep = api.async_version
    api.async_version = AsyncMock(return_value={"gitVersion": version})
    with pytest.warns(UserWarning, match=version):
        await api._check_version()
    api.async_version = keep


@pytest.mark.parametrize(
    "version",
    [
        str(KUBERNETES_MINIMUM_SUPPORTED_VERSION),
        str(KUBERNETES_MAXIMUM_SUPPORTED_VERSION),
        f"{KUBERNETES_MAXIMUM_SUPPORTED_VERSION.major}.{KUBERNETES_MAXIMUM_SUPPORTED_VERSION.minor}.15",
        f"{KUBERNETES_MINIMUM_SUPPORTED_VERSION}-eks-113cf36",
    ],
)
async def test_good_kubernetes_version(version):
    api = await kr8s.asyncio.api()
    keep = api.async_version
    api.async_version = AsyncMock(return_value={"gitVersion": version})
    with warnings.catch_warnings(record=True) as w:
        await api._check_version()
        assert w == []
    api.async_version = keep


async def test_crd_caching(example_crd_spec):
    api = await kr8s.asyncio.api()

    # Populate the cache
    [r async for r in api.get("pods")]

    # Register a new CRD
    async with create_delete_crd(example_crd_spec) as example_crd:
        # Try to get the new CRD (which isn't in the cache, so the cache should be bypassed)
        [r async for r in api.get(example_crd.name)]


async def test_get_raw_basic() -> None:
    """Test getting resources with raw=True returns dictionaries, not APIObject instances."""
    api = await kr8s.asyncio.api()
    pods = [pod async for pod in api.get("pods", namespace="kube-system", raw=True)]
    assert isinstance(pods, list)
    assert len(pods) > 0
    # Should be dictionaries, not Pod objects
    assert isinstance(pods[0], dict)
    assert "metadata" in pods[0]
    assert "name" in pods[0]["metadata"]


async def test_get_raw_false_default() -> None:
    """Test that default behavior (without raw parameter) returns APIObject instances."""
    api = await kr8s.asyncio.api()
    pods = [pod async for pod in api.get("pods", namespace="kube-system")]
    assert isinstance(pods, list)
    assert len(pods) > 0
    # Should be Pod objects, not dictionaries
    assert isinstance(pods[0], Pod)
    assert not isinstance(pods[0], dict)


async def test_get_raw_with_as_object() -> None:
    """Test that when both as_object and raw=True are specified, yields the raw dictionary."""
    api = await kr8s.asyncio.api()
    async for result in api.get(
        "pods", namespace="kube-system", as_object=Table, raw=True
    ):
        # Should be a dictionary, not a Table object
        assert isinstance(result, dict)
        assert "kind" in result
        assert result["kind"] == "Table"
        # When as_object is specified, the API returns a single object (Table format)
        break


async def test_get_raw_with_label_selector() -> None:
    """Test that label selectors work with raw=True."""
    selector = {"component": "kube-apiserver"}
    pods = [
        pod
        async for pod in kr8s.asyncio.get(
            "pods", namespace="kube-system", label_selector=selector, raw=True
        )
    ]
    # Should get dictionaries
    for pod in pods:
        assert isinstance(pod, dict)
        assert "metadata" in pod
        if "labels" in pod["metadata"]:
            # If labels exist, verify the selector matches
            assert pod["metadata"]["labels"].get("component") == "kube-apiserver"


async def test_get_raw_with_field_selector() -> None:
    """Test that field selectors work with raw=True."""
    pods = [
        pod
        async for pod in kr8s.asyncio.get(
            "pods",
            namespace="kube-system",
            field_selector="status.phase=Running",
            raw=True,
        )
    ]
    # Should get dictionaries
    assert len(pods) > 0
    for pod in pods:
        assert isinstance(pod, dict)
        assert pod["status"]["phase"] == "Running"


def test_get_raw_sync() -> None:
    """Test the sync version (kr8s.get()) with raw=True."""
    pods = list(kr8s.get("pods", namespace="kube-system", raw=True))
    assert isinstance(pods, list)
    assert len(pods) > 0
    # Should be dictionaries, not Pod objects
    assert isinstance(pods[0], dict)
    assert "metadata" in pods[0]
    assert not isinstance(pods[0], SyncPod)


async def test_list_raw() -> None:
    """Test the APIObject.list() classmethod with raw=True returns dictionaries."""
    pods = [pod async for pod in Pod.list(namespace="kube-system", raw=True)]
    assert isinstance(pods, list)
    assert len(pods) > 0
    # Should be dictionaries, not Pod objects
    assert isinstance(pods[0], dict)
    assert "metadata" in pods[0]
    assert not isinstance(pods[0], Pod)


def _mock_api(captured, response=None, error=None):
    api = object.__new__(Api)
    api.auth = Mock()
    api.auth.namespace = "default"

    @asynccontextmanager
    async def fake_call_api(**kwargs):
        captured.update(kwargs)
        if error is not None:
            raise error
        yield response

    api.call_api = fake_call_api
    return api


async def test_named_get_uses_direct_endpoint():
    """Named get must GET endpoint/<name>, not list+fieldSelector (#680)."""
    captured = {}
    payload = {
        "apiVersion": "apps/v1",
        "kind": "DaemonSet",
        "metadata": {"name": "my-ds", "namespace": "default"},
    }
    api = _mock_api(captured, response=httpx.Response(200, json=payload))
    resources = [
        resource
        async for resource in api.async_get(DaemonSet, "my-ds", namespace="default")
    ]
    assert len(resources) == 1
    assert resources[0].name == "my-ds"
    assert captured["url"] == "daemonsets/my-ds"
    assert not captured.get("params")


async def test_named_get_404_yields_nothing():
    """Direct named get preserves old behaviour: 404 yields no resources."""
    captured = {}
    error = ServerError(
        "not found",
        response=httpx.Response(404, json={"message": "not found"}),
    )
    api = _mock_api(captured, error=error)
    resources = [
        resource
        async for resource in api.async_get(DaemonSet, "missing", namespace="default")
    ]
    assert resources == []
    assert captured["url"] == "daemonsets/missing"


async def test_named_get_with_selector_uses_collection():
    """Named get combined with a selector keeps the collection path."""
    captured = {}
    payload = {
        "apiVersion": "apps/v1",
        "kind": "DaemonSetList",
        "metadata": {},
        "items": [
            {
                "apiVersion": "apps/v1",
                "kind": "DaemonSet",
                "metadata": {"name": "my-ds", "namespace": "default"},
            }
        ],
    }
    api = _mock_api(captured, response=httpx.Response(200, json=payload))
    resources = [
        resource
        async for resource in api.async_get(
            DaemonSet,
            "my-ds",
            namespace="default",
            label_selector={"app": "my-ds"},
        )
    ]
    assert len(resources) == 1
    assert captured["url"] == "daemonsets"
    assert captured["params"]["labelSelector"] == "app=my-ds"
    assert captured["params"]["fieldSelector"].startswith("metadata.name=my-ds")


async def test_daemonset_get_name_uses_direct_endpoint():
    """DaemonSet.get(name) must GET daemonsets/<name>, not list (#680).

    Regression test for the review on #783: APIObject.async_get used to pass
    field_selector={"metadata.name": name}, which forced the collection
    (list) path even though api.async_get could do a direct GET.
    """
    captured = {}
    payload = {
        "apiVersion": "apps/v1",
        "kind": "DaemonSet",
        "metadata": {"name": "my-ds", "namespace": "default"},
    }
    api = _mock_api(captured, response=httpx.Response(200, json=payload))
    resource = await DaemonSet.get("my-ds", namespace="default", api=api)
    assert resource.name == "my-ds"
    assert captured["method"] == "GET"
    assert captured["url"] == "daemonsets/my-ds"
    assert captured["namespace"] == "default"
    assert not captured.get("params")
    assert "fieldSelector" not in (captured.get("params") or {})


async def test_daemonset_get_all_namespaces_uses_collection():
    """DaemonSet.get(name, namespace=kr8s.ALL) stays on the collection.

    A namespaced kind has no single URL across all namespaces, so this case
    must keep listing with a metadata.name fieldSelector.
    """
    captured = {}
    payload = {
        "apiVersion": "apps/v1",
        "kind": "DaemonSetList",
        "metadata": {},
        "items": [
            {
                "apiVersion": "apps/v1",
                "kind": "DaemonSet",
                "metadata": {"name": "my-ds", "namespace": "other"},
            }
        ],
    }
    api = _mock_api(captured, response=httpx.Response(200, json=payload))
    resource = await DaemonSet.get("my-ds", namespace=kr8s.ALL, api=api)
    assert resource.name == "my-ds"
    assert captured["url"] == "daemonsets"
    assert captured["params"]["fieldSelector"].startswith("metadata.name=my-ds")
