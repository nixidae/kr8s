# SPDX-FileCopyrightText: Copyright (c) 2023-2026, Kr8s Developers (See LICENSE for list)
# SPDX-License-Identifier: BSD 3-Clause License
import asyncio
import copy
import datetime
import errno
import inspect
import json
import pathlib
import platform
import socket
import tempfile
import time
import uuid
import warnings
from contextlib import asynccontextmanager, suppress
from unittest import mock

import anyio
import httpx
import httpx_ws
import pytest
import yaml

import kr8s
from kr8s._api import Api
from kr8s._async_utils import anext
from kr8s._data_utils import dict_to_selector
from kr8s._exceptions import NotFoundError, ServerError, TaintNotFoundError
from kr8s._exec import CompletedExec, Exec, ExecError
from kr8s._objects import (
    TAINT_ATTEMPTS,
    _drain_evicts,
    _drain_refuses,
    _event_time,
    _evict_until_gone,
)
from kr8s.asyncio.objects import (
    APIObject,
    ConfigMap,
    CustomResourceDefinition,
    DaemonSet,
    Deployment,
    Event,
    Ingress,
    Job,
    Node,
    PersistentVolume,
    Pod,
    PodDisruptionBudget,
    Role,
    RoleBinding,
    Secret,
    Service,
    ServiceAccount,
    StatefulSet,
    get_class,
    new_class,
    object_from_name_type,
    object_from_spec,
    objects_from_files,
)
from kr8s.asyncio.portforward import PortForward
from kr8s.objects import APIObject as SyncAPIObject
from kr8s.objects import ConfigMap as SyncConfigMap
from kr8s.objects import Deployment as SyncDeployment
from kr8s.objects import Event as SyncEvent
from kr8s.objects import Node as SyncNode
from kr8s.objects import Pod as SyncPod
from kr8s.objects import ReplicationController as SyncReplicationController
from kr8s.objects import Service as SyncService
from kr8s.objects import (
    get_class as sync_get_class,
)
from kr8s.objects import (
    new_class as sync_new_class,
)
from kr8s.objects import (
    object_from_spec as sync_object_from_spec,
)
from kr8s.objects import objects_from_files as sync_objects_from_files
from kr8s.portforward import PortForward as SyncPortForward

DEFAULT_TIMEOUT = httpx.Timeout(30)
CURRENT_DIR = pathlib.Path(__file__).parent


@pytest.fixture
async def nginx_pod(k8s_cluster, example_pod_spec):
    example_pod_spec["metadata"]["name"] = (
        "nginx-" + example_pod_spec["metadata"]["name"]
    )
    example_pod_spec["spec"]["containers"][0]["image"] = "nginx:latest"
    example_pod_spec["spec"]["containers"][0]["ports"] = [
        {"containerPort": 80, "name": "http"}
    ]
    example_pod_spec["spec"]["containers"][0]["readinessProbe"] = {
        "httpGet": {"path": "/", "port": 80},
        "initialDelaySeconds": 0,
        "periodSeconds": 1,
        "timeoutSeconds": 1,
        "successThreshold": 2,
    }
    example_pod_spec["metadata"]["labels"]["app"] = example_pod_spec["metadata"]["name"]
    pod = await Pod(example_pod_spec)
    await pod.create()
    while not await pod.ready():
        await anyio.sleep(0.1)
    await pod.exec(
        [
            "dd",
            "if=/dev/random",
            "of=/usr/share/nginx/html/foo.dat",
            "bs=4M",
            "count=10",
        ]
    )
    yield pod
    try:
        await pod.delete()
    except kr8s.NotFoundError:
        pass


@pytest.fixture
async def ubuntu_pod(k8s_cluster, example_pod_spec, ns):
    example_pod_spec["spec"]["containers"][0]["name"] = "ubuntu"
    example_pod_spec["spec"]["containers"][0]["image"] = "ubuntu:latest"
    example_pod_spec["spec"]["containers"][0]["command"] = ["sleep", "3600"]
    pod = await Pod(example_pod_spec)
    await pod.create()
    while not await pod.ready():
        await anyio.sleep(0.1)
    yield pod
    await pod.delete()


@pytest.fixture
async def nginx_service(example_service_spec, nginx_pod):
    example_service_spec["metadata"]["name"] = nginx_pod.name
    example_service_spec["spec"]["selector"] = nginx_pod.labels
    service = await Service(example_service_spec)
    await service.create()
    while not await service.ready():
        await anyio.sleep(0.1)  # pragma: no cover
    yield service
    try:
        await service.delete()
    except kr8s.NotFoundError:
        pass


async def test_pod_create_and_delete(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    with pytest.raises(NotImplementedError):
        pod.replicas
    assert await pod.exists()
    while not await pod.ready():
        await anyio.sleep(0.1)
    await pod.delete()
    while await pod.exists():
        await anyio.sleep(0.1)
    assert not await pod.exists()


async def test_pod_force_delete(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    while not await pod.exists():
        await anyio.sleep(0.1)
    await pod.delete(force=True)
    await anyio.sleep(0.1)
    assert not await pod.exists()


async def test_pod_create_validate(example_pod_spec):
    pod = await Pod(example_pod_spec)
    pod["unknown"] = "value"
    with pytest.raises(ServerError):
        await pod.create(validate="strict")


def test_pod_force_delete_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    while not pod.exists():
        time.sleep(0.1)
    pod.delete(force=True)
    time.sleep(0.1)
    assert not pod.exists()


@pytest.mark.parametrize(
    "force",
    [
        pytest.param(False, id="grace_period_only"),
        # kubectl delete --grace-period=0 --force is allowed; keep it allowed.
        pytest.param(True, id="with_force_guard"),
    ],
)
async def test_pod_delete_grace_period_zero(example_pod_spec, force):
    example_pod_spec["spec"]["terminationGracePeriodSeconds"] = 30
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait("condition=Ready")
    # With a grace period of 0 the API server removes the Pod at once,
    # without waiting for the kubelet to stop it.
    await pod.delete(grace_period=0, force=force)
    assert not await pod.exists()


async def test_pod_delete_grace_period_and_force(example_pod_spec):
    pod = await Pod(example_pod_spec)
    with pytest.raises(ValueError, match="Cannot set both"):
        await pod.delete(grace_period=5, force=True)


async def test_pod_object_from_name_type(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert await pod.exists()
    pod2 = await object_from_name_type(f"pod/{pod.name}", namespace=pod.namespace)
    pod3 = await object_from_name_type(f"pod.v1/{pod.name}", namespace=pod.namespace)
    assert pod2.name == pod.name
    assert type(pod2) is type(pod)
    assert pod3.name == pod.name
    assert type(pod3) is type(pod)
    await pod.delete()


async def test_pod_events(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait("condition=Ready")
    other_spec = copy.deepcopy(example_pod_spec)
    other_spec["metadata"]["name"] = pod.name + "-other"
    other = await Pod(other_spec)
    await other.create()
    # The kubelet can record Started just after the Pod turns Ready.
    with anyio.fail_after(30):
        while "Started" not in [e.raw.reason for e in await pod.events()]:
            await anyio.sleep(0.5)  # pragma: no cover
    events = await pod.events()
    assert all(isinstance(e, Event) for e in events)
    assert {e.raw.involvedObject.uid for e in events} == {pod.metadata.uid}
    assert "Scheduled" in [e.raw.reason for e in events]
    times = [_event_time(e) for e in events]
    assert times == sorted(times)
    await other.delete()
    await pod.delete()


@pytest.mark.parametrize(
    "condition, generation, status, met",
    [
        pytest.param(
            "condition=ready",
            None,
            {"conditions": [{"type": "Ready", "status": "True"}]},
            True,
            id="type-case",
        ),
        pytest.param(
            "condition=Ready=FALSE",
            None,
            {"conditions": [{"type": "Ready", "status": "False"}]},
            True,
            id="status-case",
        ),
        pytest.param(
            "condition=Ready",
            None,
            {"conditions": [{"type": "Ready"}]},
            False,
            id="no-status",
        ),
        pytest.param(
            "condition=Ready",
            None,
            {"conditions": [{"type": "Other", "status": "True"}]},
            False,
            id="no-type",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {"conditions": [{"type": "Ready", "status": "True"}]},
            True,
            id="no-observed",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {
                "conditions": [
                    {"type": "Ready", "status": "True", "observedGeneration": 1}
                ]
            },
            False,
            id="condition-stale",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {
                "conditions": [
                    {"type": "Ready", "status": "True", "observedGeneration": 2}
                ]
            },
            True,
            id="condition-current",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {
                "observedGeneration": 1,
                "conditions": [{"type": "Ready", "status": "True"}],
            },
            False,
            id="status-stale",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {
                "observedGeneration": 2,
                "conditions": [{"type": "Ready", "status": "True"}],
            },
            True,
            id="status-current",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {
                "observedGeneration": 1,
                "conditions": [
                    {"type": "Ready", "status": "True", "observedGeneration": 2}
                ],
            },
            True,
            id="condition-wins",
        ),
        pytest.param(
            "condition=Ready",
            1,
            {
                "conditions": [
                    {"type": "Ready", "status": "True", "observedGeneration": 2}
                ]
            },
            True,
            id="observed-ahead",
        ),
        pytest.param(
            "condition=Ready",
            2,
            {
                "observedGeneration": "1",
                "conditions": [
                    {"type": "Ready", "status": "True", "observedGeneration": 1.0}
                ],
            },
            True,
            id="observed-not-int",
        ),
        pytest.param(
            "condition=Ready",
            None,
            {
                "conditions": [
                    {"type": "Ready", "status": "False"},
                    {"type": "Ready", "status": "True"},
                ]
            },
            False,
            id="first-duplicate-decides",
        ),
        pytest.param(
            "condition=Ready",
            None,
            {
                "conditions": [
                    {"type": "Ready"},
                    {"type": "Ready", "status": "True"},
                ]
            },
            True,
            id="skip-no-status",
        ),
        pytest.param(
            "condition=Ready",
            None,
            {
                "conditions": [
                    {"type": "Ready", "status": True},
                    {"type": "Ready", "status": "True"},
                ]
            },
            True,
            id="skip-non-str-status",
        ),
    ],
)
async def test_wait_condition_matches_kubectl(condition, generation, status, met):
    metadata = {"name": "foo"}
    if generation is not None:
        metadata["generation"] = generation
    pod = Pod({"metadata": metadata, "status": status})
    assert await pod._test_conditions([condition]) is met


def test_pod_events_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    pod.wait("condition=PodScheduled")
    deadline = time.monotonic() + 30
    while "Scheduled" not in [e.raw.reason for e in pod.events()]:
        assert time.monotonic() < deadline  # pragma: no cover
        time.sleep(0.5)  # pragma: no cover
    assert all(isinstance(e, SyncEvent) for e in pod.events())
    pod.delete()


async def _create_event(namespace, kind, name, uid):
    event = await Event(
        {
            "metadata": {
                "name": f"kr8s-test-{uuid.uuid4().hex[:10]}",
                "namespace": namespace,
            },
            "involvedObject": {
                "apiVersion": "v1",
                "kind": kind,
                "name": name,
                "namespace": namespace,
                "uid": uid,
            },
            "reason": "Kr8sTest",
            "message": "from the kr8s tests",
            "type": "Normal",
            "firstTimestamp": "2026-01-01T00:00:00Z",
            "lastTimestamp": "2026-01-01T00:00:00Z",
        }
    )
    await event.create()
    return event


async def test_node_events():
    node = await anext(Node.list())
    # The Events of a cluster-scoped object are in the "default" namespace,
    # where the kubelet writes them, not in a namespace of the object.
    by_controller = await _create_event("default", "Node", node.name, node.metadata.uid)
    # The kubelet uses the node's name as its uid.
    by_kubelet = await _create_event("default", "Node", node.name, node.name)
    # An earlier Node with the same name.
    earlier = await _create_event("default", "Node", node.name, str(uuid.uuid4()))
    try:
        names = [e.name for e in await node.events()]
        assert by_controller.name in names
        assert by_kubelet.name in names
        assert earlier.name not in names
    finally:
        for event in (by_controller, by_kubelet, earlier):
            await event.delete()


async def test_mirror_pod_events():
    mirror = [
        pod
        async for pod in Pod.list(namespace="kube-system")
        if "kubernetes.io/config.mirror" in pod.annotations
    ][0]
    mirror_uid = mirror.annotations["kubernetes.io/config.mirror"]
    # The kubelet records the static Pod's Events with the static Pod's uid.
    by_kubelet = await _create_event("kube-system", "Pod", mirror.name, mirror_uid)
    try:
        assert by_kubelet.name in [e.name for e in await mirror.events()]
    finally:
        await by_kubelet.delete()


def test_event_time_order():
    def event(**fields):
        return Event(
            {"metadata": {"creationTimestamp": "2026-01-01T00:00:09Z"}, **fields}
        )

    events = [
        event(series={"lastObservedTime": "2026-01-01T00:00:05.000000Z"}),
        event(lastTimestamp="2026-01-01T00:00:04Z"),
        event(eventTime="2026-01-01T00:00:03.500000Z"),
        event(firstTimestamp="2026-01-01T00:00:02Z"),
        event(),
    ]
    assert sorted(events, key=_event_time) == [
        events[3],
        events[2],
        events[1],
        events[0],
        events[4],
    ]


async def test_pod_wait_ready(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait("condition=Ready")
    with pytest.raises(TimeoutError):
        await pod.wait("jsonpath='{.status.phase}'=Foo", timeout=0.1)
    await pod.wait("condition=Ready=true")
    await pod.wait("condition=Ready=True")
    await pod.wait("jsonpath='{.status.phase}'=Running")
    with pytest.raises(ValueError):
        await pod.wait("foo=NotARealCondition")
    await pod.delete(grace_period=10)
    await pod.wait("condition=Ready=False")
    await pod.wait("delete")


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(None, id="no-status"),
        pytest.param({"conditions": None}, id="null-conditions"),
        pytest.param({}, id="empty-status"),
        pytest.param({"conditions": []}, id="empty-conditions"),
    ],
)
async def test_wait_condition_empty_status(example_pod_spec, status):
    pod = await Pod(example_pod_spec)
    if status is not None:
        pod.raw["status"] = status
    assert not await pod._test_conditions(["condition=Established"])


async def test_pod_missing_await_error(example_pod_spec):
    pod = Pod(example_pod_spec)  # We intentionally forget to await here
    assert pod._api is None
    with pytest.raises(RuntimeError, match="forget to await it"):
        await pod.create()


async def test_pod_wait_multiple_conditions(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait(conditions=["condition=Failed", "condition=Ready"])
    with pytest.raises(TimeoutError):
        await pod.wait(
            conditions=["condition=Failed", "condition=Ready"], mode="all", timeout=0.1
        )
    await pod.wait(
        conditions=[
            "condition=Initialized",
            "condition=ContainersReady",
        ],
        mode="all",
    )
    with pytest.raises(ValueError):
        await pod.wait(conditions=["condition=Failed", "condition=Ready"], mode="foo")
    await pod.delete()


async def test_wait_jsonpath_missing_field(example_pod_spec):
    pod = await Pod(example_pod_spec)
    assert not await pod._test_conditions(["jsonpath='{.status.phase}'=Running"])
    pod.raw["status"] = {"phase": "Running"}
    assert await pod._test_conditions(["jsonpath='{.status.phase}'=Running"])


async def test_wait_jsonpath_multiple_matches(example_pod_spec):
    pod = await Pod(example_pod_spec)
    pod.raw["spec"]["containers"].append({"name": "second", "image": "pause"})
    with pytest.raises(ValueError, match="more than one value"):
        await pod._test_conditions(["jsonpath='{.spec.containers[*].name}'=pause"])


@pytest.mark.parametrize(
    "value,expected,unexpected",
    [
        (True, "true", "True"),
        (False, "false", "False"),
        (None, "<nil>", "None"),
        (3, "3", "3.0"),
        (3.0, "3", "3.0"),
        (1.5, "1.5", "1.50"),
        (100000.0, "100000", "1e+05"),
        (1e6, "1e+06", "1000000.0"),
        (123456789.0, "1.23456789e+08", "123456789.0"),
        (2.5e-5, "2.5e-05", "2.5e-5"),
        (0.0001, "0.0001", "1e-04"),
        (" Running ", "Running", "Foo"),
    ],
)
async def test_wait_jsonpath_formats_like_kubectl(
    example_pod_spec, value, expected, unexpected
):
    pod = await Pod(example_pod_spec)
    pod.raw["status"] = {"value": value}
    assert await pod._test_conditions([f"jsonpath='{{.status.value}}'={expected}"])
    assert await pod._test_conditions([f"jsonpath='{{.status.value}}'= {expected} "])
    assert await pod._test_conditions([f"jsonpath='{{.status.value}}'='{expected}'"])
    assert await pod._test_conditions([f"jsonpath='{{.status.value}}'=\"{expected}\""])
    assert not await pod._test_conditions(
        [f"jsonpath='{{.status.value}}'={unexpected}"]
    )


@pytest.mark.parametrize("value", [{"a": "b"}, ["a"]])
async def test_wait_jsonpath_nested_value(example_pod_spec, value):
    pod = await Pod(example_pod_spec)
    pod.raw["status"] = {"value": value}
    with pytest.raises(ValueError, match="nested object or list"):
        await pod._test_conditions([f"jsonpath='{{.status.value}}'={value}"])


async def test_wait_jsonpath_boolean(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    try:
        await pod.wait("jsonpath='{.spec.enableServiceLinks}'=true", timeout=10)
    finally:
        await pod.delete()
        await pod.wait("delete")


async def test_wait_delete_replaced_before_wait(ns):
    spec = {"metadata": {"name": "wait-delete-replaced", "namespace": ns}}
    old = await ConfigMap(spec)
    await old.create()
    await old.delete()
    await old.wait("delete")
    new = await ConfigMap(spec)
    await new.create()
    try:
        with anyio.fail_after(10):
            await old.wait("delete")
    finally:
        await new.delete()


async def test_wait_delete_replaced_during_wait(ns):
    spec = {
        "metadata": {
            "name": "wait-delete-replaced",
            "namespace": ns,
            "finalizers": ["kr8s.test/hold"],
        }
    }
    old = await ConfigMap(spec)
    await old.create()
    await old.delete()
    new = await ConfigMap({"metadata": {"name": old.name, "namespace": ns}})
    watching = anyio.Event()
    watch = old.async_watch

    # Create the replacement before wait() sees the DELETED event, so that a
    # GET by name finds the new object.
    async def watch_and_replace():
        watching.set()
        async for event, obj in watch():
            if event == "DELETED":
                await new.create()
            yield event, obj

    try:
        with mock.patch.object(old, "async_watch", watch_and_replace):
            with anyio.fail_after(10):
                async with anyio.create_task_group() as tg:
                    tg.start_soon(old.wait, "delete")
                    await watching.wait()
                    await old.patch({"metadata": {"finalizers": None}})
    finally:
        with suppress(NotFoundError):
            await old.patch({"metadata": {"finalizers": None}})
        with suppress(NotFoundError):
            await new.delete()


async def test_wait_delete_ignores_object_without_uid(ns):
    cm = await ConfigMap({"metadata": {"name": "wait-delete-no-uid", "namespace": ns}})
    await cm.create()
    try:
        uid = cm.metadata.uid
        del cm.raw["metadata"]["uid"]
        assert not await cm._test_conditions(["delete"], event="MODIFIED", uid=uid)
    finally:
        await cm.delete()


async def test_wait_delete_by_name_replaced_before_wait(ns):
    spec = {"metadata": {"name": "wait-delete-by-name", "namespace": ns}}
    created = await ConfigMap(spec)
    await created.create()
    old = await ConfigMap(spec)
    await old.delete()
    assert old.metadata.uid == created.metadata.uid
    new = await ConfigMap(spec)
    await new.create()
    try:
        with anyio.fail_after(10):
            await old.wait("delete")
    finally:
        await new.delete()


async def test_delete_keeps_uid_from_deleted_object(ns):
    spec = {
        "metadata": {
            "name": "delete-keeps-uid",
            "namespace": ns,
            "finalizers": ["kr8s.test/hold"],
        }
    }
    created = await ConfigMap(spec)
    await created.create()
    old = await ConfigMap({"metadata": {"name": created.name, "namespace": ns}})
    try:
        await old.delete()
        assert old.metadata.uid == created.metadata.uid
    finally:
        await created.patch({"metadata": {"finalizers": None}})


async def test_delete_without_uid_in_response():
    # kubectl delete skips a response that names no UID; kube-apiserver always
    # sends one, so only a mock reaches this case.
    pod = await Pod({"metadata": {"name": "absent", "namespace": "default"}})
    response = httpx.Response(
        200,
        json={"kind": "Status", "status": "Success"},
        request=httpx.Request("DELETE", "https://kr8s.test"),
    )
    with mock.patch.object(httpx.AsyncClient, "request", return_value=response):
        await pod.delete()
    assert "uid" not in pod.metadata


def test_pod_wait_ready_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    pod.wait("condition=Ready")
    with pytest.raises(TimeoutError):
        pod.wait("jsonpath='{.status.phase}'=Foo", timeout=0.1)
    pod.wait("condition=Ready=true")
    pod.wait("condition=Ready=True")
    pod.wait("jsonpath='{.status.phase}'=Running")
    with pytest.raises(ValueError):
        pod.wait("foo=NotARealCondition")
    pod.delete()
    pod.wait("condition=Ready=False")
    pod.wait("delete")


def test_wait_replicas(ns):
    from kr8s.objects import StatefulSet

    ss = StatefulSet(
        {
            "metadata": {
                "name": "test-wait-replicas",
                "namespace": ns,
            },
            "spec": {
                "replicas": 3,
                "selector": {
                    "matchLabels": {
                        "app": "test-wait-replicas",
                    }
                },
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "test-wait-replicas",
                        }
                    },
                    "spec": {
                        "containers": [
                            {
                                "name": "test-wait-replicas",
                                "image": "nginx:latest",
                            }
                        ]
                    },
                },
            },
        }
    )
    ss.create()
    try:
        ss.wait("jsonpath='{.status.availableReplicas}'=3", timeout=30)
    finally:
        ss.delete()


def test_pod_refresh_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    pod.refresh()
    pod.delete()


def test_pod_create_and_delete_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    with pytest.raises(NotImplementedError):
        pod.replicas
    assert pod.exists()
    while not pod.ready():
        time.sleep(0.1)
    pod.delete()
    while pod.exists():
        time.sleep(0.1)
    assert not pod.exists()


async def test_list_and_ensure():
    api = await kr8s.asyncio.api()
    pods = [pod async for pod in api.get("pods", namespace=kr8s.ALL)]
    assert len(pods) > 0
    for pod in pods:
        await pod.refresh()
        assert await pod.exists(ensure=True)


async def test_nonexistant():
    pod = await Pod(
        {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "nonexistant",
                "namespace": "nonexistant",
            },
        }
    )
    assert not await pod.exists()
    with pytest.raises(kr8s.NotFoundError):
        await pod.exists(ensure=True)


async def test_exists_unresolved_generate_name():
    pod = await Pod.gen(generate_name="nonexistant-", image="nginx:latest")
    assert not await pod.exists()


async def test_exists_forbidden(k8s_cluster, ns):
    k8s_cluster.kubectl("create", "serviceaccount", "no-rbac", "-n", ns)
    token = k8s_cluster.kubectl("create", "token", "no-rbac", "-n", ns).strip()
    kubeconfig = yaml.safe_load(k8s_cluster.kubeconfig_path.read_text())
    kubeconfig["users"][0]["user"] = {"token": token}
    api = await kr8s.asyncio.api(kubeconfig=kubeconfig)
    secret = await Secret({"metadata": {"name": "absent", "namespace": ns}}, api=api)
    with pytest.raises(kr8s.ServerError) as excinfo:
        await secret.exists()
    assert excinfo.value.response.status_code == 403
    with pytest.raises(kr8s.ServerError) as excinfo:
        await secret.exists(ensure=True)
    assert excinfo.value.response.status_code == 403


async def test_exists_unauthorized_reauthenticates(k8s_cluster):
    kubeconfig = yaml.safe_load(k8s_cluster.kubeconfig_path.read_text())
    kubeconfig["users"][0]["user"] = {"token": "invalid-token-12345"}
    with mock.patch.object(Api, "_check_version", new_callable=mock.AsyncMock):
        api = await kr8s.asyncio.api(kubeconfig=kubeconfig)
    pod = await Pod({"metadata": {"name": "absent", "namespace": "default"}}, api=api)
    with (
        mock.patch.object(api.auth, "reauthenticate") as reauthenticate,
        pytest.raises(kr8s.ServerError) as excinfo,
    ):
        await pod.exists()
    assert excinfo.value.response.status_code == 401
    assert reauthenticate.await_count == 3


async def test_exists_server_unavailable():
    pod = await Pod({"metadata": {"name": "absent", "namespace": "default"}})
    response = httpx.Response(503, request=httpx.Request("GET", "https://kr8s.test"))
    with (
        mock.patch.object(httpx.AsyncClient, "request", return_value=response),
        pytest.raises(kr8s.ServerError) as excinfo,
    ):
        await pod.exists()
    assert excinfo.value.response.status_code == 503


async def test_pod_kind_api_raw():
    pod = await Pod(
        {
            "metadata": {"name": "foo"},
            "spec": {"containers": [{"name": "foo", "image": "nginx"}]},
        }
    )
    assert "kind" in pod.raw
    assert "apiVersion" in pod.raw
    assert pod.raw["kind"] == "Pod"
    assert pod.raw["apiVersion"] == "v1"


async def test_pod_metadata(example_pod_spec, ns):
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert "name" in pod.metadata
    assert "hello" in pod.labels
    assert "foo" in pod.annotations
    assert ns == pod.namespace
    assert "example-" in pod.name
    assert "containers" in pod.spec
    assert "phase" in pod.status
    await pod.delete()


async def test_pod_missing_labels_annotations(example_pod_spec):
    del example_pod_spec["metadata"]["labels"]
    del example_pod_spec["metadata"]["annotations"]
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert not pod.labels
    assert not pod.annotations
    await pod.delete()


async def test_pod_get(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    with pytest.raises(kr8s.NotFoundError):
        await Pod.get(f"{pod.name}-foo", namespace=pod.namespace, timeout=0.1)
    pod2 = await Pod.get(pod.name, namespace=pod.namespace)
    assert pod2.name == pod.name
    assert pod2.namespace == pod.namespace
    await pod.delete()
    while await pod.exists():
        await anyio.sleep(0.1)
    with pytest.raises(kr8s.NotFoundError):
        await pod2.delete()


def test_pod_get_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    with pytest.raises(kr8s.NotFoundError):
        SyncPod.get(f"{pod.name}-foo", namespace=pod.namespace, timeout=0.1)
    pod2 = SyncPod.get(pod.name, namespace=pod.namespace)
    assert pod2.name == pod.name
    assert pod2.namespace == pod.namespace
    pod.delete()
    while pod.exists():
        time.sleep(0.1)
    with pytest.raises(kr8s.NotFoundError):
        pod2.delete()


@pytest.fixture
async def example_pod(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    yield pod
    await pod.delete()


async def test_pod_tolerate(example_pod):
    await example_pod.tolerate("key1", operator="Exists", effect="NoSchedule")
    await example_pod.tolerate(
        "key2",
        operator="Equal",
        effect="NoExecute",
        value="value1",
        toleration_seconds=600,
    )
    pod2 = await Pod.get(example_pod.name, namespace=example_pod.namespace)

    pod_objects_to_check = [example_pod, pod2]
    for pod in pod_objects_to_check:
        key_to_toleration = {}
        for toleration in pod.tolerations:
            if toleration["key"] in ("key1", "key2"):
                key_to_toleration[toleration["key"]] = toleration

        assert len(key_to_toleration) == 2
        assert key_to_toleration["key1"]["operator"] == "Exists"
        assert key_to_toleration["key1"]["effect"] == "NoSchedule"

        assert key_to_toleration["key2"]["operator"] == "Equal"
        assert key_to_toleration["key2"]["effect"] == "NoExecute"
        assert key_to_toleration["key2"]["value"] == "value1"
        assert key_to_toleration["key2"]["tolerationSeconds"] == 600


async def test_pod_from_name(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    pod2 = await Pod(
        pod.name, namespace=pod.namespace
    )  # Note: Does not call the Kubernetes API
    assert pod2.name == pod.name
    assert pod2.namespace == pod.namespace
    await pod.delete()
    while await pod.exists():
        await anyio.sleep(0.1)
    with pytest.raises(kr8s.NotFoundError):
        await pod2.delete()


async def test_pod_get_timeout(example_pod_spec):
    async def create_pod():
        await anyio.sleep(0.1)
        pod = await Pod(example_pod_spec)
        await pod.create()
        return pod

    async def get_pod():
        pod = await Pod.get(
            example_pod_spec["metadata"]["name"],
            namespace=example_pod_spec["metadata"]["namespace"],
            timeout=1,
        )
        return pod

    async with anyio.create_task_group() as tg:
        tg.start_soon(create_pod)
        tg.start_soon(get_pod)
    pod = await get_pod()
    await pod.delete()


async def test_missing_pod():
    with pytest.raises(kr8s.NotFoundError):
        await Pod.get("nonexistant", namespace="default")


@pytest.mark.parametrize("selector", ["abc=123def", {"abc": "123def"}])
async def test_label_selector(example_pod_spec, selector):
    example_pod_spec["metadata"]["labels"]["abc"] = "123def"
    pod = await Pod(example_pod_spec)
    await pod.create()

    api = await kr8s.asyncio.api()
    pods = [
        pod
        async for pod in api.get("pods", namespace=kr8s.ALL, label_selector=selector)
    ]
    assert len(pods) >= 0

    await pod.delete()


async def test_field_selector(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()

    api = await kr8s.asyncio.api()
    pods = [
        pod
        async for pod in api.get(
            "pods", namespace=kr8s.ALL, field_selector={"metadata.name": pod.name}
        )
    ]
    assert len(pods) == 1

    pods = [
        pod
        async for pod in api.get(
            "pods", namespace=kr8s.ALL, field_selector="metadata.name=" + "foo-bar-baz"
        )
    ]
    assert len(pods) == 0

    await pod.delete()


async def test_get_with_label_selector(example_pod_spec, ns):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.label(test="test_get_with_label_selector")

    pod2 = await Pod.get(label_selector=pod.labels, namespace=ns)
    assert pod == pod2

    pod3 = await Pod.get(field_selector={"metadata.name": pod.name}, namespace=ns)
    assert pod == pod3

    await pod.delete()


async def test_pod_watch(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    async for event, obj in pod.watch():
        assert event in ("ADDED", "MODIFIED", "DELETED")
        assert obj.name == pod.name
        break
    await pod.delete()


async def test_pod_annotate(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.annotate({"foo": "bar"})
    await pod.annotate(fizz="buzz")
    assert "foo" in pod.annotations
    assert "fizz" in pod.annotations
    with pytest.raises(ValueError):
        await pod.annotate({})
    await pod.delete()


async def test_pod_label(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.label({"foo": "bar"})
    assert "foo" in pod.labels
    with pytest.raises(ValueError):
        await pod.label({})
    await pod.label("foo-")
    assert "foo" not in pod.labels
    await pod.label(fizz="buzz")
    assert "fizz" in pod.labels
    await pod.remove_label("fizz")
    assert "fizz" not in pod.labels
    await pod.label({"foo/bar": "baz"})
    assert "foo/bar" in pod.labels
    await pod.label("foo/bar-")
    assert "foo/bar" not in pod.labels
    await pod.label(foo1="bar1", foo2="bar2")
    assert "foo1" in pod.labels
    assert "foo2" in pod.labels
    await pod.label("foo1-", "foo2-")
    assert "foo1" not in pod.labels
    assert "foo2" not in pod.labels
    await pod.delete()


def test_pod_label_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    pod.label({"foo": "bar"})
    assert "foo" in pod.labels
    with pytest.raises(ValueError):
        pod.label({})
    pod.label("foo-")
    assert "foo" not in pod.labels
    pod.label(fizz="buzz")
    assert "fizz" in pod.labels
    pod.remove_label("fizz")
    assert "fizz" not in pod.labels
    pod.label({"foo/bar": "baz"})
    assert "foo/bar" in pod.labels
    pod.label("foo/bar-")
    assert "foo/bar" not in pod.labels
    pod.label(foo1="bar1", foo2="bar2")
    assert "foo1" in pod.labels
    assert "foo2" in pod.labels
    pod.label("foo1-", "foo2-")
    assert "foo1" not in pod.labels
    assert "foo2" not in pod.labels
    pod.delete()


async def test_pod_remove_absent_label(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    try:
        await pod.remove_label("absent")
        assert "hello" in pod.labels
        await pod.remove_label("hello", "absent")
        assert "hello" not in pod.labels
    finally:
        await pod.delete()


async def test_pod_remove_label_without_labels(example_pod_spec):
    del example_pod_spec["metadata"]["labels"]
    pod = await Pod(example_pod_spec)
    await pod.create()
    try:
        assert "labels" not in pod.raw["metadata"]
        await pod.remove_label("absent")
        assert not pod.labels
    finally:
        await pod.delete()


def test_pod_watch_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    for event, obj in pod.watch():
        assert event in ("ADDED", "MODIFIED", "DELETED")
        assert obj.name == pod.name
        break
    pod.delete()


async def test_patch_pod(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert "patched" not in pod.labels
    await pod.patch({"metadata": {"labels": {"patched": "true"}}})
    assert "patched" in pod.labels
    await pod.delete()


async def test_patch_pod_json(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert "patched" not in pod.labels
    await pod.patch(
        [{"op": "replace", "path": "/metadata/labels", "value": {"patched": "true"}}],
        type="json",
    )
    assert set(pod.labels) == {"patched"}
    await pod.delete()


async def test_patch_pod_validate(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    assert "patched" not in pod.labels
    with pytest.raises(ServerError):
        await pod.patch({"unknown": "value"}, validate="strict")


@pytest.mark.parametrize(
    "type, names",
    [
        (None, ["pause"]),
        ("merge", ["pause"]),
        ("strategic", ["pause", "sidecar"]),
    ],
)
async def test_patch_deployment_containers(example_deployment_spec, type, names):
    spec = copy.deepcopy(example_deployment_spec)
    spec["spec"]["replicas"] = 0
    containers = spec["spec"]["template"]["spec"]["containers"]
    containers.append({**containers[0], "name": "sidecar"})
    deployment = await Deployment(spec)
    await deployment.create()
    # A merge patch replaces the list. A strategic merge patch merges its
    # entries by name, so the sidecar stays.
    await deployment.patch(
        {"spec": {"template": {"spec": {"containers": [containers[0]]}}}},
        type=type,
    )
    assert [c.name for c in deployment.spec.template.spec.containers] == names
    await deployment.delete()


async def test_patch_unknown_type(example_pod_spec):
    pod = await Pod(example_pod_spec)
    with pytest.raises(ValueError, match="Unknown patch type 'yaml'"):
        await pod.patch(
            {"metadata": {"labels": {"patched": "true"}}},
            type="yaml",  # type: ignore[arg-type]
        )


@pytest.fixture
def example_config_map_spec(ns):
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "replace-test", "namespace": ns},
        "data": {"original": "yes"},
    }


async def test_replace_removes_keys(example_config_map_spec):
    cm = await ConfigMap(example_config_map_spec)
    await cm.create()
    try:
        await cm.patch({"data": {"kept": "yes"}})
        assert cm.raw["data"]["kept"] == "yes"
        old_version = cm.metadata.resourceVersion
        cm.raw["data"] = {"replaced": "yes"}
        await cm.replace()
        assert set(cm.raw["data"]) == {"replaced"}
        assert cm.metadata.resourceVersion != old_version
        await cm.refresh()
        assert set(cm.raw["data"]) == {"replaced"}
    finally:
        await cm.delete()


async def test_replace_stale_resource_version(example_config_map_spec):
    cm = await ConfigMap(example_config_map_spec)
    await cm.create()
    try:
        stale = await ConfigMap.get(cm.name, namespace=cm.namespace)
        await cm.patch({"data": {"changed": "yes"}})
        stale.raw["data"] = {"stale": "yes"}
        with pytest.raises(kr8s.ServerError) as exc_info:
            await stale.replace()
        assert exc_info.value.response.status_code == 409
        await cm.refresh()
        assert "stale" not in cm.raw["data"]
    finally:
        await cm.delete()


async def test_replace_fills_missing_resource_version(ns):
    # A Lease refuses an update without a resourceVersion.
    Lease = new_class("Lease", "coordination.k8s.io/v1", namespaced=True)
    spec = {
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {"name": "replace-test", "namespace": ns},
        "spec": {"holderIdentity": "first"},
    }
    lease = await Lease(copy.deepcopy(spec))
    await lease.create()
    try:
        await lease.patch({"spec": {"holderIdentity": "second"}})
        spec["spec"] = {"holderIdentity": "replaced"}
        fresh = await Lease(spec)
        await fresh.replace()
        assert fresh.raw["spec"] == {"holderIdentity": "replaced"}
        assert "resourceVersion" not in spec["metadata"]
    finally:
        await lease.delete()


async def test_replace_not_found(example_config_map_spec):
    cm = await ConfigMap(example_config_map_spec)
    with pytest.raises(NotFoundError):
        await cm.replace()


async def test_replace_creates_lease(ns):
    # A Lease, unlike a ConfigMap, is created by a PUT when it does not exist.
    Lease = new_class("Lease", "coordination.k8s.io/v1", namespaced=True)
    lease = await Lease(
        {
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {"name": "replace-create", "namespace": ns},
            "spec": {"holderIdentity": "created"},
        }
    )
    await lease.replace()
    try:
        assert await lease.exists()
        assert lease.raw["spec"]["holderIdentity"] == "created"
    finally:
        await lease.delete()


async def test_replace_status_subresource(example_service_spec):
    service = await Service(example_service_spec)
    await service.create()
    try:
        service.raw["spec"]["selector"] = {"app": "Replaced"}
        del service.raw["metadata"]["resourceVersion"]
        service.raw["status"] = {
            "conditions": [
                {
                    "type": "Replaced",
                    "status": "True",
                    "reason": "Test",
                    "message": "",
                    "lastTransitionTime": "2024-01-01T00:00:00Z",
                }
            ]
        }
        await service.replace(subresource="status")
        assert service.raw["status"]["conditions"][0]["type"] == "Replaced"
        assert service.raw["spec"]["selector"] == {"app": "MyApp"}
    finally:
        await service.delete()


def test_replace_sync(example_config_map_spec):
    cm = SyncConfigMap(example_config_map_spec)
    cm.create()
    try:
        cm.patch({"data": {"kept": "yes"}})
        cm.raw["data"] = {"replaced": "yes"}
        cm.replace()
        cm.refresh()
        assert set(cm.raw["data"]) == {"replaced"}
    finally:
        cm.delete()


async def test_all_v1_objects_represented():
    api = await kr8s.asyncio.api()
    k8s_objects = await api.api_resources()
    supported_apis = (
        "v1",
        "apps/v1",
        "autoscaling/v2",
        "batch/v1",
        "networking.k8s.io/v1",
        "policy/v1",
        "rbac.authorization.k8s.io/v1",
        "apiextensions.k8s.io/v1",
    )
    objects = [obj for obj in k8s_objects if obj["version"] in supported_apis]
    failures = []
    for obj in objects:
        try:
            assert get_class(obj["kind"], obj["version"])
        except KeyError:
            failures.append(f"{obj['kind']} ({obj['name']}.{obj['version']})")
    assert not failures, f"Failed to find {len(failures)} objects: {failures}"


async def test_object_from_spec(example_pod_spec, example_service_spec):
    pod = object_from_spec(example_pod_spec)
    assert isinstance(pod, Pod)
    assert pod.name == example_pod_spec["metadata"]["name"]
    assert pod.spec == example_pod_spec["spec"]
    assert pod._asyncio

    service = object_from_spec(example_service_spec)
    assert isinstance(service, Service)
    assert service.name == example_service_spec["metadata"]["name"]
    assert service.spec == example_service_spec["spec"]
    assert service._asyncio


async def test_object_from_spec_sync(example_pod_spec, example_service_spec):
    pod = sync_object_from_spec(example_pod_spec)
    assert isinstance(pod, Pod)
    assert pod.name == example_pod_spec["metadata"]["name"]
    assert pod.spec == example_pod_spec["spec"]
    assert not pod._asyncio

    service = sync_object_from_spec(example_service_spec)
    assert isinstance(service, Service)
    assert service.name == example_service_spec["metadata"]["name"]
    assert service.spec == example_service_spec["spec"]
    assert not service._asyncio


async def test_subclass_registration():
    with pytest.raises(KeyError):
        get_class("MyResource", "foo.kr8s.org/v1alpha1")

    class MyResource(APIObject):
        version = "foo.kr8s.org/v1alpha1"
        endpoint = "myresources"
        kind = "MyResource"
        plural = "myresources"
        singular = "myresource"
        namespaced = True

    get_class("MyResource", "foo.kr8s.org/v1alpha1")


async def test_new_class_registration():
    with pytest.raises(KeyError):
        get_class("MyOtherResource", "foo.kr8s.org/v1alpha1")

    MyOtherResource = new_class("MyOtherResource.foo.kr8s.org/v1alpha1")  # noqa: F841

    get_class("MyOtherResource", "foo.kr8s.org/v1alpha1")
    assert MyOtherResource._asyncio


async def test_new_sync_class_registration() -> None:
    with pytest.raises(KeyError):
        sync_get_class("MyOtherSyncResource", "foo.kr8s.org/v1alpha1")

    MyOtherSyncResource: type[SyncAPIObject] = sync_new_class(
        "MyOtherSyncResource.foo.kr8s.org/v1alpha1"
    )  # noqa: F841

    sync_get_class("MyOtherSyncResource", "foo.kr8s.org/v1alpha1")
    assert not MyOtherSyncResource._asyncio


async def test_new_class_registration_from_spec():
    my_async_resource_instance = await object_from_spec(
        {
            "kind": "MyAsyncResource",
            "apiVersion": "foo.kr8s.org/v1alpha1",
            "metadata": {"name": "foo"},
            "spec": {},
        },
        allow_unknown_type=True,
    )  # noqa: F841

    assert my_async_resource_instance._asyncio


async def test_new_sync_class_registration_from_spec():
    my_sync_resource_instance = sync_object_from_spec(
        {
            "kind": "MySyncResource",
            "apiVersion": "foo.kr8s.org/v1alpha1",
            "metadata": {"name": "foo"},
            "spec": {},
        },
        allow_unknown_type=True,
    )  # noqa: F841

    assert not my_sync_resource_instance._asyncio


async def test_class_registration_multiple_subclass():
    class MyResource(new_class("MyResource.foo.kr8s.org/v1alpha1")):
        def my_custom_method(self) -> str:
            return "foo"

    assert get_class("MyResource", "foo.kr8s.org/v1alpha1") is MyResource

    r = MyResource({})
    assert r.my_custom_method() == "foo"


async def test_deployment_scale(example_deployment_spec):
    deployment = await Deployment(example_deployment_spec)
    await deployment.create()
    assert deployment.replicas == 1
    await deployment.scale(2)
    assert deployment.replicas == 2
    while not await deployment.ready():
        await anyio.sleep(0.1)
    pods = await deployment.pods()
    assert len(pods) == 2
    await deployment.scale(1)
    assert deployment.replicas == 1
    await deployment.delete()


def _workload_spec(deployment_spec, kind):
    spec = copy.deepcopy(deployment_spec)
    spec["kind"] = kind
    if kind == "DaemonSet":
        del spec["spec"]["replicas"]
    if kind == "StatefulSet":
        spec["spec"]["serviceName"] = spec["metadata"]["name"]
    return spec


@pytest.mark.parametrize("cls", [Deployment, DaemonSet, StatefulSet])
async def test_rollout_restart(example_deployment_spec, cls):
    workload = await cls(_workload_spec(example_deployment_spec, cls.kind))
    await workload.create()
    await workload.wait_rolled_out(timeout=120)
    assert await workload.rolled_out()
    # A finished rollout returns at once.
    await workload.wait_rolled_out(timeout=5)

    async def pod_uids():
        return {
            p.metadata.uid
            async for p in Pod.list(
                namespace=workload.namespace,
                label_selector=dict_to_selector(workload.spec.selector.matchLabels),
            )
        }

    before = await pod_uids()
    assert before
    await workload.restart()
    annotations = workload.spec.template.metadata.annotations
    assert "kubectl.kubernetes.io/restartedAt" in annotations
    await workload.wait_rolled_out(timeout=120)
    after = await pod_uids()
    assert after - before, "restart started no new Pod"
    await workload.delete()


def test_rollout_restart_sync(example_deployment_spec):
    deployment = SyncDeployment(example_deployment_spec)
    deployment.create()
    deployment.wait_rolled_out(timeout=120)
    assert deployment.rolled_out()
    deployment.restart()
    deployment.wait_rolled_out(timeout=120)
    assert deployment.rolled_out()
    deployment.delete()


async def test_wait_rolled_out_times_out(example_deployment_spec):
    spec = copy.deepcopy(example_deployment_spec)
    spec["spec"]["template"]["spec"]["containers"][0]["image"] = "kr8s.invalid/none"
    deployment = await Deployment(spec)
    await deployment.create()
    with pytest.raises(TimeoutError):
        await deployment.wait_rolled_out(timeout=2)
    await deployment.delete()


async def test_wait_rolled_out_outlasts_an_ended_watch():
    deployment = _workload(Deployment, {"replicas": 1}, {"observedGeneration": 1})

    async def watch_ends_at_once():
        return
        yield  # pragma: no cover

    with mock.patch.object(deployment, "async_watch", watch_ends_at_once):
        with mock.patch.object(deployment, "async_refresh") as refresh:
            with pytest.raises(TimeoutError):
                await deployment.wait_rolled_out(timeout=2)
    # Watches that end with no event wait between attempts, not spin.
    assert 1 < refresh.await_count <= 3


async def test_restart_refuses_a_paused_deployment(example_deployment_spec):
    spec = copy.deepcopy(example_deployment_spec)
    spec["spec"]["paused"] = True
    deployment = await Deployment(spec)
    await deployment.create()
    try:
        with pytest.raises(ValueError, match="paused"):
            await deployment.restart()
        assert "annotations" not in deployment.spec.template.metadata
    finally:
        await deployment.delete()


def _workload(cls, spec=None, status=None, generation=2):
    return cls(
        {
            "metadata": {"name": "x", "namespace": "default", "generation": generation},
            "spec": spec or {},
            "status": status or {},
        }
    )


@pytest.mark.parametrize(
    "spec, status, done",
    [
        ({"replicas": 2}, {"observedGeneration": 1}, False),
        ({"replicas": 2}, {"observedGeneration": 2, "updatedReplicas": 1}, False),
        # Old replicas still terminating.
        (
            {"replicas": 2},
            {"observedGeneration": 2, "updatedReplicas": 2, "replicas": 3},
            False,
        ),
        (
            {"replicas": 2},
            {
                "observedGeneration": 2,
                "updatedReplicas": 2,
                "replicas": 2,
                "availableReplicas": 1,
            },
            False,
        ),
        (
            {"replicas": 2},
            {
                "observedGeneration": 2,
                "updatedReplicas": 2,
                "replicas": 2,
                "availableReplicas": 2,
            },
            True,
        ),
    ],
)
def test_deployment_rollout_rules(spec, status, done):
    assert _workload(Deployment, spec, status)._rollout_done() is done


def test_deployment_rollout_deadline():
    status = {
        "observedGeneration": 2,
        "conditions": [
            {
                "type": "Progressing",
                "status": "False",
                "reason": "ProgressDeadlineExceeded",
            }
        ],
    }
    with pytest.raises(kr8s.ProgressDeadlineExceededError, match="progress deadline"):
        _workload(Deployment, {"replicas": 1}, status)._rollout_done()


@pytest.mark.parametrize(
    "status, done",
    [
        ({"observedGeneration": 1}, False),
        (
            {
                "observedGeneration": 2,
                "desiredNumberScheduled": 2,
                "updatedNumberScheduled": 1,
                "numberAvailable": 2,
            },
            False,
        ),
        (
            {
                "observedGeneration": 2,
                "desiredNumberScheduled": 2,
                "updatedNumberScheduled": 2,
                "numberAvailable": 1,
            },
            False,
        ),
        (
            {
                "observedGeneration": 2,
                "desiredNumberScheduled": 2,
                "updatedNumberScheduled": 2,
                "numberAvailable": 2,
            },
            True,
        ),
    ],
)
def test_daemonset_rollout_rules(status, done):
    spec = {"updateStrategy": {"type": "RollingUpdate"}}
    assert _workload(DaemonSet, spec, status)._rollout_done() is done


@pytest.mark.parametrize(
    "rolling_update, status, done",
    [
        (None, {"observedGeneration": 1, "readyReplicas": 2}, False),
        (None, {"observedGeneration": 2, "readyReplicas": 1}, False),
        # Without rollingUpdate, kubectl compares the revisions.
        (
            None,
            {
                "observedGeneration": 2,
                "readyReplicas": 2,
                "updateRevision": "b",
                "currentRevision": "a",
            },
            False,
        ),
        (
            None,
            {
                "observedGeneration": 2,
                "readyReplicas": 2,
                "updateRevision": "b",
                "currentRevision": "b",
            },
            True,
        ),
        # With rollingUpdate but no partition, kubectl is done once all
        # replicas are ready, whatever the revisions.
        (
            {},
            {
                "observedGeneration": 2,
                "readyReplicas": 2,
                "updateRevision": "b",
                "currentRevision": "a",
            },
            True,
        ),
        # A partition updates only the replicas at or above it.
        (
            {"partition": 1},
            {"observedGeneration": 2, "readyReplicas": 2, "updatedReplicas": 0},
            False,
        ),
        (
            {"partition": 1},
            {"observedGeneration": 2, "readyReplicas": 2, "updatedReplicas": 1},
            True,
        ),
    ],
)
def test_statefulset_rollout_rules(rolling_update, status, done):
    strategy: dict = {"type": "RollingUpdate"}
    if rolling_update is not None:
        strategy["rollingUpdate"] = rolling_update
    spec = {"replicas": 2, "updateStrategy": strategy}
    assert _workload(StatefulSet, spec, status)._rollout_done() is done


@pytest.mark.parametrize("cls", [DaemonSet, StatefulSet])
def test_rollout_needs_rolling_update(cls):
    workload = _workload(cls, {"updateStrategy": {"type": "OnDelete"}})
    with pytest.raises(ValueError, match="RollingUpdate"):
        workload._rollout_done()


async def test_deployment_scale_requires_replicas(example_deployment_spec):
    example_deployment_spec["spec"]["replicas"] = 2
    deployment = await Deployment(example_deployment_spec)
    await deployment.create()
    try:
        with anyio.fail_after(5):
            with pytest.raises(ValueError, match="No replicas provided"):
                await deployment.scale()
        await deployment.refresh()
        assert deployment.replicas == 2
    finally:
        await deployment.delete()


async def _deployment_as_serviceaccount(deployment, rules, k8s_cluster, ns, tmp_path):
    """Return ``deployment`` seen by a new service account that has only ``rules``."""
    sa = await ServiceAccount({"metadata": {"name": "scaler", "namespace": ns}})
    await sa.create()
    role = await Role({"metadata": {"name": "scaler", "namespace": ns}, "rules": rules})
    await role.create()
    binding = await RoleBinding(
        {
            "metadata": {"name": "scaler", "namespace": ns},
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "Role",
                "name": "scaler",
            },
            "subjects": [{"kind": "ServiceAccount", "name": "scaler", "namespace": ns}],
        }
    )
    await binding.create()

    kubeconfig = yaml.safe_load(k8s_cluster.kubeconfig_path.read_text())
    token = k8s_cluster.kubectl("create", "token", "scaler", "-n", ns).strip()
    kubeconfig["users"][0]["user"] = {"token": token}
    kubeconfig_path = tmp_path / "kubeconfig"
    kubeconfig_path.write_text(yaml.safe_dump(kubeconfig))
    api = await kr8s.asyncio.api(kubeconfig=kubeconfig_path)

    view = await Deployment(deployment.name, namespace=ns, api=api)
    await view.refresh()
    return view


async def test_deployment_scale_with_scale_rbac_only(
    example_deployment_spec, k8s_cluster, ns, tmp_path
):
    deployment = await Deployment(example_deployment_spec)
    await deployment.create()
    try:
        rules = [
            {"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get"]},
            {
                "apiGroups": ["apps"],
                "resources": ["deployments/scale"],
                "verbs": ["patch"],
            },
        ]
        scaler_view = await _deployment_as_serviceaccount(
            deployment, rules, k8s_cluster, ns, tmp_path
        )
        with pytest.raises(kr8s.ServerError, match="forbidden"):
            await scaler_view.patch({"spec": {"replicas": 3}})
        await scaler_view.scale(2)
        assert scaler_view.replicas == 2
        await deployment.refresh()
        assert deployment.replicas == 2
    finally:
        await deployment.delete()


async def test_deployment_scale_forbidden(
    example_deployment_spec, k8s_cluster, ns, tmp_path
):
    deployment = await Deployment(example_deployment_spec)
    await deployment.create()
    try:
        rules = [
            {
                "apiGroups": ["apps"],
                "resources": ["deployments"],
                "verbs": ["get", "patch"],
            }
        ]
        view = await _deployment_as_serviceaccount(
            deployment, rules, k8s_cluster, ns, tmp_path
        )
        # A 403 from the scale subresource must not fall back to a main resource patch.
        with pytest.raises(kr8s.ServerError, match="deployments/scale"):
            await view.scale(2)
        await deployment.refresh()
        assert deployment.replicas == 1
    finally:
        await deployment.delete()


async def test_custom_resource_scale_subresource(ns):
    # A CRD is cluster-wide: name its group after the test namespace, so that a
    # CRD a killed run left behind cannot collide with this one.
    group = f"{ns}.kr8s.org"
    crd = await CustomResourceDefinition(
        {
            "metadata": {"name": f"widgets.{group}"},
            "spec": {
                "group": group,
                "scope": "Namespaced",
                "names": {"plural": "widgets", "singular": "widget", "kind": "Widget"},
                "versions": [
                    {
                        "name": "v1",
                        "served": True,
                        "storage": True,
                        "subresources": {
                            "scale": {
                                "specReplicasPath": ".spec.size",
                                "statusReplicasPath": ".status.size",
                            }
                        },
                        "schema": {
                            "openAPIV3Schema": {
                                "type": "object",
                                "properties": {
                                    "spec": {
                                        "type": "object",
                                        "properties": {"size": {"type": "integer"}},
                                    },
                                    "status": {
                                        "type": "object",
                                        "properties": {"size": {"type": "integer"}},
                                    },
                                },
                            }
                        },
                    }
                ],
            },
        }
    )
    await crd.create()
    try:
        with anyio.fail_after(30):
            while not any(
                c["type"] == "Established" and c["status"] == "True"
                for c in crd.raw.get("status", {}).get("conditions") or []
            ):
                await anyio.sleep(0.1)
                await crd.refresh()

        # The default scalable_spec ("replicas") is not where this resource keeps
        # its replica count. The scale subresource knows the real path.
        Widget = new_class(
            kind="Widget",
            version=f"{group}/v1",
            namespaced=True,
            scalable=True,
        )
        widget = await Widget(
            {"metadata": {"name": "foo", "namespace": ns}, "spec": {"size": 1}}
        )
        await widget.create()
        with anyio.fail_after(30):
            await widget.scale(3)
        assert widget.spec.size == 3
    finally:
        await crd.delete()
        with anyio.fail_after(30):
            while await crd.exists():
                await anyio.sleep(0.1)


async def test_job_scale_without_scale_subresource(ns, pause_image):
    job = await Job(
        {
            "metadata": {"name": "scale-job", "namespace": ns},
            "spec": {
                "parallelism": 1,
                "template": {
                    "spec": {
                        "restartPolicy": "Never",
                        "containers": [{"name": "pause", "image": pause_image}],
                    }
                },
            },
        }
    )
    await job.create()
    try:
        await job.scale(2)
        assert job.replicas == 2
    finally:
        await job.delete(propagation_policy="Foreground")


@pytest.mark.parametrize("match_labels", [False, True])
async def test_deployment_pods_match_expressions(
    example_deployment_spec, example_pod_spec, match_labels
):
    app = example_deployment_spec["metadata"]["name"]
    selector = {"matchExpressions": [{"key": "tier", "operator": "Exists"}]}
    if match_labels:
        selector["matchLabels"] = {"app": app}
    else:
        selector["matchExpressions"].append(
            {"key": "app", "operator": "In", "values": [app]}
        )
    example_deployment_spec["spec"]["selector"] = selector
    example_deployment_spec["spec"]["template"]["metadata"]["labels"] = {
        "app": app,
        "tier": "web",
    }
    example_pod_spec["metadata"]["labels"]["app"] = app
    decoy = await Pod(example_pod_spec)
    await decoy.create()
    deployment = await Deployment(example_deployment_spec)
    await deployment.create()
    try:
        while not await deployment.ready():
            await anyio.sleep(0.1)
        pods = await deployment.pods()
        assert len(pods) == 1
        assert pods[0].labels["tier"] == "web"
        assert decoy.name not in [pod.name for pod in pods]
    finally:
        await deployment.delete()
        await decoy.delete()


async def test_job_delete_cascades_to_pods(example_job_spec):
    # The server default for a Job is Orphan, so delete() must send Background.
    job = await Job(example_job_spec)
    await job.create()
    pod = await Pod.get(
        namespace=job.namespace, label_selector={"job-name": job.name}, timeout=60
    )
    await job.delete()
    with anyio.move_on_after(60) as scope:
        while "deletionTimestamp" not in pod.metadata:
            await anyio.sleep(0.1)
            try:
                await pod.refresh()
            except NotFoundError:
                break
    assert not scope.cancelled_caught, "Pod was orphaned"


async def test_job_delete_orphan(example_job_spec):
    job = await Job(example_job_spec)
    await job.create()
    pod = await Pod.get(
        namespace=job.namespace, label_selector={"job-name": job.name}, timeout=60
    )
    try:
        await job.delete(propagation_policy="Orphan")
        await job.wait("delete", timeout=60)
        await pod.refresh()
        assert "deletionTimestamp" not in pod.metadata
        assert not pod.metadata.get("ownerReferences")
    finally:
        await pod.delete(force=True)


def test_replicationcontroller_delete_cascades_to_pods_sync(ns, pause_image):
    # The server default for a ReplicationController is Orphan.
    name = "example-" + uuid.uuid4().hex[:10]
    rc = SyncReplicationController(
        {
            "apiVersion": "v1",
            "kind": "ReplicationController",
            "metadata": {"name": name, "namespace": ns},
            "spec": {
                "replicas": 1,
                "selector": {"app": name},
                "template": {
                    "metadata": {"labels": {"app": name}},
                    "spec": {"containers": [{"name": "pause", "image": pause_image}]},
                },
            },
        }
    )
    rc.create()
    pod = SyncPod.get(namespace=ns, label_selector={"app": name}, timeout=60)
    rc.delete()
    deadline = time.monotonic() + 60
    while "deletionTimestamp" not in pod.metadata:
        assert time.monotonic() < deadline, "Pod was orphaned"
        time.sleep(0.1)
        try:
            pod.refresh()
        except NotFoundError:
            break


async def test_node():
    api = await kr8s.asyncio.api()
    nodes = [node async for node in api.get("nodes")]
    assert len(nodes) > 0
    for node in nodes:
        assert isinstance(node, Node)
        assert node.unschedulable is False
        await node.cordon()
        assert node.unschedulable is True
        await node.uncordon()


async def test_node_taint():
    api = await kr8s.asyncio.api()
    nodes = [node async for node in api.get("nodes")]
    assert len(nodes) > 0
    node = nodes[0]
    assert isinstance(node, Node)

    # Remove our taints even on failure; a leftover NoSchedule taint blocks later pods.
    ours = {"key1", "key2"}

    async def remove_ours():
        for key in ours & {taint["key"] for taint in node.taints}:
            await node.taint(key=key, value="", effect="NoSchedule-")

    await remove_ours()
    try:
        await node.taint(key="key1", value="value1", effect="NoSchedule")
        await node.taint(key="key2", value="value2", effect="NoSchedule")
        assert ours <= {taint["key"] for taint in node.taints}
    finally:
        await remove_ours()
    assert not ours & {taint["key"] for taint in node.taints}

    with pytest.raises(NotFoundError):
        await node.taint(key="key123", value="value1", effect="NoSchedule-")


def _own_taints(node, key):
    return sorted((t["effect"], t.get("value")) for t in node.taints if t["key"] == key)


async def test_node_taint_like_kubectl():
    node = await anext(Node.list())
    key = f"kr8s.test/{uuid.uuid4().hex[:10]}"
    try:
        # A taint needs no value.
        await node.taint(key, effect="NoSchedule")
        await node.taint(key, "one", effect="PreferNoSchedule")
        assert _own_taints(node, key) == [
            ("NoSchedule", None),
            ("PreferNoSchedule", "one"),
        ]

        # The same key and effect again replaces only with overwrite.
        with pytest.raises(ValueError, match="overwrite"):
            await node.taint(key, "two", effect="PreferNoSchedule")
        await node.taint(key, "two", effect="PreferNoSchedule", overwrite=True)
        assert _own_taints(node, key) == [
            ("NoSchedule", None),
            ("PreferNoSchedule", "two"),
        ]

        # "effect-" removes that effect only, "-" every effect of the key.
        await node.taint(key, effect="NoSchedule-")
        assert _own_taints(node, key) == [("PreferNoSchedule", "two")]
        with pytest.raises(TaintNotFoundError, match="effect: NoSchedule"):
            await node.taint(key, effect="NoSchedule-")
        await node.taint(key, effect="NoSchedule")
        await node.taint(key, effect="-")
        assert _own_taints(node, key) == []
        with pytest.raises(TaintNotFoundError):
            await node.taint(key, effect="-")
    finally:
        with suppress(TaintNotFoundError):
            await node.taint(key, effect="-")


async def test_node_taint_missing_node():
    node = await Node({"metadata": {"name": f"kr8s-missing-{uuid.uuid4().hex[:10]}"}})
    # A missing node is not a missing taint, so a caller that ignores
    # TaintNotFoundError still sees it.
    with pytest.raises(NotFoundError) as excinfo:
        await node.taint("kr8s.test/missing", effect="-")
    assert not isinstance(excinfo.value, TaintNotFoundError)


def test_node_taint_sync():
    node = next(SyncNode.list())
    key = f"kr8s.test/{uuid.uuid4().hex[:10]}"
    try:
        node.taint(key, effect="PreferNoSchedule")
        assert _own_taints(node, key) == [("PreferNoSchedule", None)]
        node.taint(key, "v", effect="PreferNoSchedule", overwrite=True)
        assert _own_taints(node, key) == [("PreferNoSchedule", "v")]
        node.taint(key, effect="-")
        assert _own_taints(node, key) == []
    finally:
        with suppress(TaintNotFoundError):
            node.taint(key, effect="-")


async def test_node_taint_keeps_a_concurrent_taint():
    node = await anext(Node.list())
    other = await Node.get(node.name)
    key = f"kr8s.test/{uuid.uuid4().hex[:10]}"
    refresh = node.async_refresh
    refreshes = 0

    async def refresh_then_race():
        # Another writer, such as the node lifecycle controller, adds a taint
        # between our read of the taints and our write of them.
        nonlocal refreshes
        refreshes += 1
        await refresh()
        if refreshes == 1:
            await other.taint(f"{key}-other", effect="PreferNoSchedule")

    try:
        with mock.patch.object(node, "async_refresh", refresh_then_race):
            await node.taint(key, effect="PreferNoSchedule")
        assert refreshes >= 2
        assert _own_taints(node, key) == [("PreferNoSchedule", None)]
        assert _own_taints(node, f"{key}-other") == [("PreferNoSchedule", None)]
    finally:
        for k in (key, f"{key}-other"):
            with suppress(TaintNotFoundError):
                await node.taint(k, effect="-")


async def test_node_taint_gives_up_after_repeated_conflicts():
    node = await anext(Node.list())
    response = httpx.Response(409, request=httpx.Request("PATCH", "http://x"))
    conflict = kr8s.ServerError("Conflict", response=response)
    with mock.patch.object(node, "async_patch", side_effect=conflict) as patch:
        with pytest.raises(kr8s.ServerError):
            await node.taint("kr8s.test/never", effect="PreferNoSchedule")
    assert patch.call_count == TAINT_ATTEMPTS


async def test_pod_evict(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait("condition=Ready")
    await pod.evict(grace_period=0)
    await pod.wait("delete", timeout=30)
    with pytest.raises(NotFoundError):
        await pod.evict()


async def test_pod_evict_names_its_uid(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    stale = await Pod(pod.raw)
    await pod.delete(grace_period=0)
    await pod.wait("delete", timeout=30)
    replacement = await Pod(example_pod_spec)
    await replacement.create()
    try:
        with pytest.raises(kr8s.ServerError) as e:
            await stale.evict(grace_period=0)
        assert e.value.response is not None
        assert e.value.response.status_code == 409
        await replacement.async_refresh()
        assert "deletionTimestamp" not in replacement.metadata
    finally:
        await replacement.delete(grace_period=0)


def test_pod_evict_sync(example_pod_spec):
    pod = SyncPod(example_pod_spec)
    pod.create()
    pod.evict(grace_period=0)
    pod.wait("delete", timeout=30)


async def test_pod_evict_refused_by_pdb(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait("condition=Ready")
    pdb = await PodDisruptionBudget(
        {
            "apiVersion": "policy/v1",
            "kind": "PodDisruptionBudget",
            "metadata": {"name": pod.name, "namespace": pod.namespace},
            "spec": {
                "minAvailable": 1,
                "selector": {"matchLabels": {"hello": "world"}},
            },
        }
    )
    await pdb.create()
    await pdb.wait("jsonpath='{.status.currentHealthy}'=1", timeout=30)
    with pytest.raises(kr8s.ServerError) as e:
        await pod.evict()
    assert e.value.response is not None
    assert e.value.response.status_code == 429
    await pdb.delete()
    await pod.delete(force=True)


@pytest.fixture
async def kubeletless_node():
    # A Node object with no kubelet behind it: drain() can empty it without
    # stopping the Pods of the one real node of the test cluster. Its Pods
    # must go with a grace period of 0, as no kubelet confirms a deletion.
    name = f"kr8s-test-{uuid.uuid4().hex[:10]}"
    node = await Node({"metadata": {"name": name, "labels": {"kr8s-test": name}}})
    await node.create()
    yield node
    await node.delete()


async def _pod_on(node, spec, name):
    spec = copy.deepcopy(spec)
    spec["metadata"]["name"] = name
    spec["spec"]["nodeName"] = node.name
    pod = await Pod(spec)
    await pod.create()
    return pod


async def test_node_drain(example_pod_spec, kubeletless_node):
    node = kubeletless_node
    one = await _pod_on(node, example_pod_spec, f"{node.name}-one")
    two = await _pod_on(node, example_pod_spec, f"{node.name}-two")
    daemonset = await DaemonSet(
        {
            "apiVersion": "apps/v1",
            "kind": "DaemonSet",
            "metadata": {"name": node.name, "namespace": one.namespace},
            "spec": {
                "selector": {"matchLabels": {"kr8s-test": node.name}},
                "template": {
                    "metadata": {"labels": {"kr8s-test": node.name}},
                    "spec": {
                        "nodeSelector": {"kr8s-test": node.name},
                        "containers": example_pod_spec["spec"]["containers"],
                    },
                },
            },
        }
    )
    await daemonset.create()
    # No kubelet runs a Pod on this node, so a Pod that the DaemonSet
    # controls is bound to it by hand.
    ds_spec = copy.deepcopy(example_pod_spec)
    ds_spec["metadata"]["labels"] = {"kr8s-test": node.name}
    ds_spec["metadata"]["ownerReferences"] = [
        {
            "apiVersion": "apps/v1",
            "kind": "DaemonSet",
            "name": daemonset.name,
            "uid": daemonset.metadata.uid,
            "controller": True,
        }
    ]
    ds_pod = await _pod_on(node, ds_spec, f"{node.name}-daemon")

    # Pods with no controller are evicted only with force, as in kubectl.
    with pytest.raises(ValueError, match=f"{one.name} declares no controller"):
        await node.drain(timeout=60, grace_period=0)
    assert await one.exists()
    assert await two.exists()

    await node.drain(timeout=60, grace_period=0, force=True)

    assert node.unschedulable
    assert not await one.exists()
    assert not await two.exists()
    assert await ds_pod.exists(), "drain evicted a DaemonSet Pod"
    await daemonset.delete()
    await ds_pod.delete(grace_period=0)


def test_node_drain_sync(example_pod_spec, kubeletless_node):
    spec = copy.deepcopy(example_pod_spec)
    spec["spec"]["nodeName"] = kubeletless_node.name
    pod = SyncPod(spec)
    pod.create()
    node = SyncNode.get(kubeletless_node.name)
    node.drain(timeout=60, grace_period=0, force=True)
    assert not pod.exists()


async def test_drain_retries_a_refused_eviction(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    response = httpx.Response(429, request=httpx.Request("POST", "http://x"))
    evict = pod.async_evict
    calls = 0

    async def refuse_once(grace_period=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise kr8s.ServerError("Too Many Requests", response=response)
        await evict(grace_period=grace_period)

    with mock.patch.object(pod, "async_evict", refuse_once):
        with mock.patch("kr8s._objects.EVICTION_RETRY_SECONDS", 0.1):
            await _evict_until_gone(pod, 0)
    assert calls == 2
    assert not await pod.exists()


async def test_drain_leaves_a_new_pod_with_the_same_name(example_pod_spec):
    # A PodDisruptionBudget refuses the first eviction. While drain waits to
    # try again, the Pod goes and a new Pod takes its name, as a StatefulSet
    # does. The budget does not select the new Pod, so only the uid
    # precondition keeps the retry from evicting it.
    pod = await Pod(example_pod_spec)
    await pod.create()
    await pod.wait("condition=Ready")
    pdb = await PodDisruptionBudget(
        {
            "apiVersion": "policy/v1",
            "kind": "PodDisruptionBudget",
            "metadata": {"name": pod.name, "namespace": pod.namespace},
            "spec": {
                "minAvailable": 1,
                "selector": {"matchLabels": {"hello": "world"}},
            },
        }
    )
    await pdb.create()
    await pdb.wait("jsonpath='{.status.currentHealthy}'=1", timeout=30)
    replacement_spec = copy.deepcopy(example_pod_spec)
    replacement_spec["metadata"]["labels"] = {"kr8s-test": "replacement"}
    replacement = await Pod(replacement_spec)
    evict = pod.async_evict
    calls = 0

    async def replace_after_refusal(grace_period=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            with pytest.raises(kr8s.ServerError) as refused:
                await evict(grace_period=grace_period)
            old = await Pod.get(pod.name, namespace=pod.namespace)
            await old.delete(grace_period=0)
            await old.wait("delete", timeout=30)
            await replacement.create()
            raise refused.value
        await evict(grace_period=grace_period)

    try:
        with mock.patch.object(pod, "async_evict", replace_after_refusal):
            with mock.patch("kr8s._objects.EVICTION_RETRY_SECONDS", 0.1):
                with anyio.fail_after(60):
                    await _evict_until_gone(pod, 0)
        assert calls == 2
        await replacement.async_refresh()
        assert "deletionTimestamp" not in replacement.metadata
    finally:
        await pdb.delete()
        if await replacement.exists():
            await replacement.delete(grace_period=0)


async def test_drain_skips_a_pod_already_gone(example_pod_spec):
    pod = await Pod(example_pod_spec)
    with anyio.fail_after(10):
        await _evict_until_gone(pod, 0)


async def test_drain_raises_other_errors(example_pod_spec):
    pod = await Pod(example_pod_spec)
    response = httpx.Response(500, request=httpx.Request("POST", "http://x"))
    failure = kr8s.ServerError("Internal Server Error", response=response)
    with mock.patch.object(pod, "async_evict", side_effect=failure):
        with pytest.raises(kr8s.ServerError):
            await _evict_until_gone(pod, 0)


def test_drain_leaves_mirror_and_daemonset_pods():
    def pod(**metadata):
        return Pod({"metadata": {"name": "x", "namespace": "default", **metadata}})

    assert _drain_evicts(pod())
    assert _drain_evicts(
        pod(ownerReferences=[{"kind": "ReplicaSet", "controller": True}])
    )
    assert not _drain_evicts(
        pod(ownerReferences=[{"kind": "DaemonSet", "controller": True}])
    )
    assert not _drain_evicts(pod(annotations={"kubernetes.io/config.mirror": "x"}))


def test_drain_refuses_like_kubectl():
    def pod(owners=(), volumes=(), phase="Running"):
        return Pod(
            {
                "metadata": {
                    "name": "x",
                    "namespace": "default",
                    "ownerReferences": list(owners),
                },
                "spec": {"volumes": list(volumes)},
                "status": {"phase": phase},
            }
        )

    managed = [{"kind": "ReplicaSet", "controller": True}]
    scratch = [{"name": "scratch", "emptyDir": {}}]
    assert "force=True" in _drain_refuses(pod(), False, False)
    assert _drain_refuses(pod(), True, False) is None
    # An owner that is not the controller does not recreate the Pod.
    assert _drain_refuses(pod([{"kind": "ConfigMap"}]), False, False)
    assert "delete_emptydir_data" in _drain_refuses(pod(managed, scratch), False, False)
    assert _drain_refuses(pod(managed, scratch), False, True) is None
    # A finished Pod holds nothing worth keeping.
    assert _drain_refuses(pod(phase="Succeeded"), False, False) is None
    assert _drain_refuses(pod(scratch, phase="Failed"), False, False) is None


async def test_drain_evicts_every_pod_then_raises_the_first_error(
    example_pod_spec, kubeletless_node
):
    node = kubeletless_node
    one = await _pod_on(node, example_pod_spec, f"{node.name}-one")
    two = await _pod_on(node, example_pod_spec, f"{node.name}-two")
    response = httpx.Response(500, request=httpx.Request("POST", "http://x"))
    evicted = []

    async def fail_one(pod, grace_period, on_eviction):
        if pod.name == one.name:
            raise kr8s.ServerError("Internal Server Error", response=response)
        await anyio.sleep(0.5)
        evicted.append(pod.name)

    with mock.patch("kr8s._objects._evict_until_gone", fail_one):
        with pytest.raises(kr8s.ServerError, match="Internal Server Error"):
            await node.drain(timeout=60, force=True)
    assert evicted == [two.name]
    for pod in (one, two):
        await pod.delete(grace_period=0)


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectError("Connection refused"),
        kr8s.APITimeoutError("Timeout while waiting for the Kubernetes API server"),
    ],
)
async def test_drain_raises_a_non_server_error_as_is(
    example_pod_spec, kubeletless_node, failure
):
    # A real cluster cannot fail the connection on demand.
    node = kubeletless_node
    pod = await _pod_on(node, example_pod_spec, f"{node.name}-one")
    try:
        with mock.patch.object(Pod, "async_evict", side_effect=failure):
            with pytest.raises(type(failure)):
                await node.drain(timeout=60, force=True)
    finally:
        await pod.delete(grace_period=0)


async def test_drain_timeout_names_the_pods_left(example_pod_spec, kubeletless_node):
    node = kubeletless_node
    pod = await _pod_on(node, example_pod_spec, f"{node.name}-one")
    # No kubelet runs the Pod. The eviction ignores budgets for a Pending
    # Pod, so the Pod is marked as running.
    await pod.patch({"status": {"phase": "Running"}}, subresource="status")
    # The budget does not select this Pod, whose eviction fails.
    failing_spec = copy.deepcopy(example_pod_spec)
    failing_spec["metadata"]["labels"] = {"kr8s-test": "fails"}
    failing = await _pod_on(node, failing_spec, f"{node.name}-fails")
    failure = httpx.ConnectError("Connection refused")
    evict = Pod.async_evict

    async def fail_one(self, grace_period=None):
        if self.name == failing.name:
            raise failure
        await evict(self, grace_period=grace_period)

    pdb = await PodDisruptionBudget(
        {
            "apiVersion": "policy/v1",
            "kind": "PodDisruptionBudget",
            "metadata": {"name": pod.name, "namespace": pod.namespace},
            "spec": {
                "minAvailable": 1,
                "selector": {"matchLabels": {"hello": "world"}},
            },
        }
    )
    await pdb.create()
    try:
        await pdb.wait("jsonpath='{.status.expectedPods}'=1", timeout=30)
        with mock.patch("kr8s._objects.EVICTION_RETRY_SECONDS", 0.1):
            with mock.patch.object(Pod, "async_evict", fail_one):
                with pytest.raises(TimeoutError) as e:
                    await node.drain(timeout=3, force=True)
        message = str(e.value)
        assert f"{pod.namespace}/{pod.name}" in message
        assert f"The disruption budget {pdb.name} needs" in message
        assert f"{failing.namespace}/{failing.name} (ConnectError" in message
        assert e.value.__cause__ is failure
    finally:
        await pdb.delete()
        await pod.delete(grace_period=0)
        await failing.delete(grace_period=0)


async def test_drain_timeout_before_the_pods_are_listed(kubeletless_node):
    async def hang(*args, **kwargs):
        await anyio.sleep_forever()
        yield

    with mock.patch.object(Api, "async_get", hang):
        with pytest.raises(TimeoutError, match="before its Pods were listed"):
            await kubeletless_node.drain(timeout=0.1)


async def test_drain_waits_for_the_evicted_pod_not_its_name(example_pod_spec):
    # A StatefulSet creates a Pod with the same name as soon as the old one
    # is gone. The drain must not wait for that one.
    pod = await Pod(example_pod_spec)
    await pod.create()
    old_uid = pod.metadata.uid

    async def evict_and_replace(grace_period=None):
        old = await Pod.get(pod.name, namespace=pod.namespace)
        await old.delete(grace_period=0)
        await old.wait("delete", timeout=30)
        await (await Pod(example_pod_spec)).create()

    try:
        with mock.patch.object(pod, "async_evict", evict_and_replace):
            with anyio.fail_after(30):
                await _evict_until_gone(pod, 0)
        assert pod.metadata.uid != old_uid
    finally:
        await pod.delete(grace_period=0)


async def test_drain_waits_while_the_evicted_pod_terminates(example_pod_spec):
    pod = await Pod(example_pod_spec)
    evict = mock.AsyncMock()
    # The Pod is still there at the first look, and gone at the second.
    refresh = mock.AsyncMock(side_effect=[None, NotFoundError])
    with mock.patch.object(pod, "async_evict", evict):
        with mock.patch.object(pod, "async_refresh", refresh):
            with mock.patch("kr8s._objects.DRAIN_POLL_SECONDS", 0.1):
                await _evict_until_gone(pod, 0)
    assert evict.await_count == 1
    assert refresh.await_count == 2


def _namespace_terminating_error():
    status = {
        "kind": "Status",
        "message": "namespace is being terminated",
        "details": {"causes": [{"type": "NamespaceTerminating"}]},
    }
    response = httpx.Response(403, request=httpx.Request("POST", "http://x"))
    return kr8s.ServerError(status["message"], status=status, response=response)


@pytest.mark.parametrize("deleting, calls", [(False, 2), (True, 1)])
async def test_drain_in_a_terminating_namespace(example_pod_spec, deleting, calls):
    # As in kubectl: a Pod that is being deleted is only waited for, and
    # any other Pod is evicted again until the namespace controller
    # deletes it.
    spec = copy.deepcopy(example_pod_spec)
    if deleting:
        spec["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
    pod = await Pod(spec)
    evict = mock.AsyncMock(side_effect=[_namespace_terminating_error(), NotFoundError])
    with mock.patch.object(pod, "async_evict", evict):
        with mock.patch("kr8s._objects.EVICTION_RETRY_SECONDS", 0.1):
            with anyio.fail_after(10):
                await _evict_until_gone(pod, 0)
    assert evict.await_count == calls


async def test_drain_raises_other_forbidden_errors(example_pod_spec):
    pod = await Pod(example_pod_spec)
    response = httpx.Response(403, request=httpx.Request("POST", "http://x"))
    forbidden = kr8s.ServerError("Forbidden", status={}, response=response)
    with mock.patch.object(pod, "async_evict", side_effect=forbidden):
        with pytest.raises(kr8s.ServerError, match="Forbidden"):
            await _evict_until_gone(pod, 0)


async def test_service_proxy():
    api = await kr8s.asyncio.api()
    service = await anext(api.get("services", "kubernetes"))
    assert isinstance(service, Service)
    assert service.name == "kubernetes"
    data = await service.proxy_http_get("/version", raise_for_status=False)
    assert isinstance(data, httpx.Response)


async def test_pod_logs(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    while not await pod.ready():
        await anyio.sleep(0.1)
    log = "\n".join([line async for line in pod.logs(container="pause")])
    assert isinstance(log, str)
    await pod.delete()


async def test_pod_logs_default_container(example_pod_spec):
    example_pod_spec["spec"]["containers"] = [
        {
            "name": name,
            "image": "ubuntu:latest",
            "command": ["sh", "-c", f"echo {name}; sleep 3600"],
        }
        for name in ("first", "second")
    ]
    example_pod_spec["spec"]["terminationGracePeriodSeconds"] = 0
    pod = await Pod(example_pod_spec)
    await pod.create()
    try:
        with anyio.fail_after(120):
            while not await pod.ready():
                await anyio.sleep(0.1)
            for name in ("first", "second"):
                while not [line async for line in pod.logs(container=name)]:
                    await anyio.sleep(0.1)  # pragma: no cover
        assert [line async for line in pod.logs()] == ["first"]
        assert [line async for line in pod.logs(container="second")] == ["second"]
        unloaded = await Pod(pod.name, namespace=pod.namespace)
        assert [line async for line in unloaded.logs()] == ["first"]
    finally:
        await pod.delete()


@pytest.fixture
async def annotated_pod(example_pod_spec, request):
    example_pod_spec["metadata"]["annotations"] = {
        "kubectl.kubernetes.io/default-container": request.param
    }
    example_pod_spec["spec"]["containers"] = [
        {
            "name": name,
            "image": "ubuntu:latest",
            "command": ["sh", "-c", f"echo {name}; sleep 3600"],
            "env": [{"name": "NAME", "value": name}],
        }
        for name in ("first", "second")
    ]
    example_pod_spec["spec"]["terminationGracePeriodSeconds"] = 0
    pod = await Pod(example_pod_spec)
    await pod.create()
    try:
        with anyio.fail_after(120):
            while not await pod.ready():
                await anyio.sleep(0.1)
            for name in ("first", "second"):
                while not [line async for line in pod.logs(container=name)]:
                    await anyio.sleep(0.1)  # pragma: no cover
        yield pod
    finally:
        await pod.delete()


@pytest.mark.parametrize("annotated_pod", ["second"], indirect=True)
async def test_pod_default_container_annotation(annotated_pod):
    pod = annotated_pod
    assert [line async for line in pod.logs()] == ["second"]
    assert [line async for line in pod.logs(container="first")] == ["first"]
    unloaded = await Pod(pod.name, namespace=pod.namespace)
    assert [line async for line in unloaded.logs()] == ["second"]

    ex = await pod.exec(["sh", "-c", "echo $NAME"])
    assert ex.stdout == b"second\n"
    ex = await pod.exec(["sh", "-c", "echo $NAME"], container="first")
    assert ex.stdout == b"first\n"


@pytest.mark.parametrize("annotated_pod", ["missing"], indirect=True)
async def test_pod_default_container_annotation_missing(annotated_pod):
    pod = annotated_pod
    # kubectl logs warns and falls back to the first container,
    # while kubectl exec fails.
    with pytest.warns(UserWarning, match="Default container missing not found"):
        assert [line async for line in pod.logs()] == ["first"]
    with pytest.raises(httpx_ws.WebSocketUpgradeError):
        await pod.exec(["true"])


async def test_pod_logs_follow_timeout_quiet(example_pod_spec):
    pod = await Pod(example_pod_spec)
    await pod.create()
    try:
        while not await pod.ready():
            await anyio.sleep(0.1)
        with anyio.fail_after(30):
            lines = [line async for line in pod.logs(follow=True, timeout=2)]
        assert lines == []
    finally:
        await pod.delete()


@pytest.fixture
async def chatty_pod(example_pod_spec):
    example_pod_spec["spec"]["containers"][0]["name"] = "ubuntu"
    example_pod_spec["spec"]["containers"][0]["image"] = "ubuntu:latest"
    example_pod_spec["spec"]["containers"][0]["command"] = [
        "sh",
        "-c",
        "while true; do date; sleep 0.2; done",
    ]
    pod = await Pod(example_pod_spec)
    await pod.create()
    while not await pod.ready():
        await anyio.sleep(0.1)
    yield pod
    await pod.delete()


async def test_pod_logs_follow_timeout_chatty(chatty_pod):
    lines = []
    start = time.monotonic()
    with anyio.fail_after(30):
        async for line in chatty_pod.logs(follow=True, timeout=2):
            lines.append(line)
    elapsed = time.monotonic() - start
    assert lines
    assert 2 <= elapsed < 10


def test_pod_logs_follow_timeout_chatty_sync(chatty_pod):
    pod = SyncPod.get(chatty_pod.name, namespace=chatty_pod.namespace)
    lines = []
    start = time.monotonic()
    for line in pod.logs(follow=True, timeout=2):
        lines.append(line)
        if time.monotonic() - start > 30:
            pytest.fail("logs(follow=True, timeout=2) did not stop")
    elapsed = time.monotonic() - start
    assert lines
    assert 2 <= elapsed < 10


async def test_pod_port_forward_context_manager(nginx_service):
    [nginx_pod, *_] = await nginx_service.ready_pods()
    async with nginx_pod.portforward(80, local_port=None) as port:
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as session:
            resp = await session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200
            resp = await session.get(f"http://localhost:{port}/foo")
            assert resp.status_code == 404
            resp = await session.get(f"http://localhost:{port}/foo.dat")
            assert resp.status_code == 200
            resp.read()


def test_pod_port_forward_context_manager_sync(nginx_service):
    nginx_service = SyncService.get(
        nginx_service.name, namespace=nginx_service.namespace
    )
    with nginx_service.portforward(80, local_port=None) as port:
        with httpx.Client(timeout=DEFAULT_TIMEOUT) as session:
            resp = session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200
            resp = session.get(f"http://localhost:{port}/foo")
            assert resp.status_code == 404
            resp = session.get(f"http://localhost:{port}/foo.dat")
            assert resp.status_code == 200
            resp.read()


@pytest.mark.skip(reason="For manual testing only")
async def test_pod_port_forward_context_manager_manual(nginx_service):
    [nginx_pod, *_] = await nginx_service.ready_pods()
    pf = nginx_pod.portforward(80, 8184)
    async with pf:
        done = False
        while not done:
            # Put a breakpoint here and set done = True when you're finished.
            await anyio.sleep(1)


async def test_pod_port_forward_start_stop(nginx_service):
    [nginx_pod, *_] = await nginx_service.ready_pods()
    for _ in range(5):
        pf = nginx_pod.portforward(80, local_port=None)
        assert pf._bg_task is None
        port = await pf.start()
        assert pf._bg_task is not None
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as session:
            resp = await session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200
            resp = await session.get(f"http://localhost:{port}/foo")
            assert resp.status_code == 404
            resp = await session.get(f"http://localhost:{port}/foo.dat")
            assert resp.status_code == 200
            resp.read()
        await pf.stop()
        assert pf._bg_task is None


async def test_service_port_forward_context_manager(nginx_service):
    async with nginx_service.portforward(80, local_port=None) as port:
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as session:
            resp = await session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200
            resp = await session.get(f"http://localhost:{port}/foo")
            assert resp.status_code == 404


async def test_service_port_forward_closes_open_connections(nginx_service):
    client = None
    try:
        async with nginx_service.portforward(80, local_port=None) as port:
            client = await anyio.connect_tcp("127.0.0.1", port)
            await client.send(b"HEAD / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            response = b""
            while b"\r\n\r\n" not in response:
                response += await client.receive()
            assert response.startswith(b"HTTP/1.1 200")
            # nginx keeps the connection alive, so the client stays connected on exit.
            start = time.monotonic()
        assert time.monotonic() - start < 5
        with anyio.fail_after(5), pytest.raises(anyio.EndOfStream):
            await client.receive()
    finally:
        if client is not None:
            await client.aclose()


def test_service_port_forward_closes_open_connections_sync(nginx_service):
    nginx_service = SyncService.get(
        nginx_service.name, namespace=nginx_service.namespace
    )
    client = None
    try:
        with nginx_service.portforward(80, local_port=None) as port:
            client = socket.create_connection(("127.0.0.1", port), timeout=5)
            client.sendall(b"HEAD / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            response = b""
            while b"\r\n\r\n" not in response:
                chunk = client.recv(65536)
                assert chunk
                response += chunk
            assert response.startswith(b"HTTP/1.1 200")
            # nginx keeps the connection alive, so the client stays connected on exit.
            start = time.monotonic()
        assert time.monotonic() - start < 5
        assert client.recv(65536) == b""
    finally:
        if client is not None:
            client.close()


async def test_service_port_forward_start_stop(nginx_service):
    pf = nginx_service.portforward(80, local_port=None)
    assert pf._bg_task is None
    port = await pf.start()
    assert pf._bg_task is not None

    async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as session:
        resp = await session.get(f"http://localhost:{port}/")
        assert resp.status_code == 200
        resp = await session.get(f"http://localhost:{port}/foo")
        assert resp.status_code == 404

    await pf.stop()
    assert pf._bg_task is None


def test_service_port_forward_start_stop_sync(nginx_service):
    nginx_service = SyncService.get(
        nginx_service.name, namespace=nginx_service.namespace
    )
    pf = nginx_service.portforward(80, local_port=None)
    port = pf.start()
    try:
        with httpx.Client(timeout=DEFAULT_TIMEOUT) as session:
            resp = session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200
    finally:
        pf.stop()
    with pytest.raises(OSError):
        socket.create_connection(("127.0.0.1", port), timeout=5)
    pf.stop()
    assert pf._bg_task is None


@pytest.mark.parametrize("target_port", [80, "http"])
async def test_service_port_forward_service_port(nginx_service, target_port):
    await nginx_service.patch(
        {"spec": {"ports": [{"port": 8080, "targetPort": target_port}]}}
    )
    pf = nginx_service.portforward(8080, map_service_port=True)
    assert pf.local_port == 8080
    pf = nginx_service.portforward(8080, local_port=None, map_service_port=True)
    async with pf as port:
        async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as session:
            resp = await session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200


def test_service_port_forward_service_port_sync(nginx_service):
    nginx_service = SyncService.get(
        nginx_service.name, namespace=nginx_service.namespace
    )
    nginx_service.patch({"spec": {"ports": [{"port": 8080, "targetPort": 80}]}})
    with nginx_service.portforward(
        8080, local_port=None, map_service_port=True
    ) as port:
        with httpx.Client(timeout=DEFAULT_TIMEOUT) as session:
            resp = session.get(f"http://localhost:{port}/")
            assert resp.status_code == 200


@pytest.mark.parametrize(
    "service_spec,expected",
    [
        ({"ports": [{"port": 80, "targetPort": 9376}]}, 9376),
        ({"ports": [{"port": 80}]}, 80),
        ({"ports": [{"port": 80, "targetPort": 0}]}, 80),
        ({"ports": [{"port": 80, "targetPort": "http"}]}, 8080),
        ({"ports": [{"port": 80, "targetPort": "init"}]}, 9000),
        ({"clusterIP": "None", "ports": [{"port": 80, "targetPort": 9376}]}, 80),
    ],
)
def test_service_port_forward_target_port(service_spec, expected):
    service = Service({"metadata": {"name": "foo"}, "spec": service_spec})
    pod = Pod(
        {
            "metadata": {"name": "foo"},
            "spec": {
                "containers": [
                    {"name": "sidecar"},
                    {"name": "web", "ports": [{"containerPort": 8080, "name": "http"}]},
                ],
                "initContainers": [
                    {"name": "init", "ports": [{"containerPort": 9000, "name": "init"}]}
                ],
            },
        }
    )
    pf = PortForward(service, 80, map_service_port=True)
    assert pf._pod_port(pod) == expected
    assert PortForward(service, 80)._pod_port(pod) == 80


async def test_service_port_forward_target_port_errors():
    service = Service(
        {
            "metadata": {"name": "foo"},
            "spec": {"ports": [{"port": 80, "targetPort": "http"}]},
        }
    )
    pod = Pod({"metadata": {"name": "foo"}, "spec": {"containers": [{"name": "c"}]}})
    with pytest.raises(ValueError, match="does not have a service port 8080"):
        PortForward(service, 8080, map_service_port=True)
    with pytest.raises(ValueError, match="does not have a service port 80"):
        PortForward(Service({"metadata": {"name": "foo"}}), 80, map_service_port=True)
    with pytest.raises(ValueError, match="can only be used with a Service"):
        PortForward(pod, 80, map_service_port=True)
    pf = PortForward(service, 80, map_service_port=True)
    pf.pod = pod
    with pytest.raises(ValueError, match="does not have a named port http"):
        async with pf._connect_websocket():
            pass  # pragma: no cover
    assert pf.pod is None


async def test_service_port_forward_str_port_without_mapping():
    service = Service({"metadata": {"name": "foo"}, "spec": {"ports": []}})
    pod = Pod({"metadata": {"name": "foo"}, "spec": {"containers": [{"name": "c"}]}})
    pf = PortForward(service, "8080", local_port=None)  # type: ignore[arg-type]
    async with pf:
        assert pf.pod is None
    assert pf._pod_port(pod) == "8080"


def test_service_port_forward_udp():
    udp = {"port": 53, "targetPort": 5353, "protocol": "UDP"}
    tcp = {"port": 53, "targetPort": 5353, "protocol": "TCP"}
    service = Service({"metadata": {"name": "foo"}, "spec": {"ports": [udp]}})
    with pytest.raises(ValueError, match="UDP protocol is not supported for 53"):
        PortForward(service, 53, map_service_port=True)
    service = Service({"metadata": {"name": "foo"}, "spec": {"ports": [udp, tcp]}})
    assert PortForward(service, 53, map_service_port=True)._target_port == 5353


async def test_service_port_forward_named_target_port_missing(nginx_service):
    await nginx_service.patch(
        {"spec": {"ports": [{"port": 8080, "targetPort": "missing"}]}}
    )
    pf = nginx_service.portforward(8080, local_port=None, map_service_port=True)
    with pytest.raises(ValueError, match="does not have a named port missing"):
        async with pf:
            pass  # pragma: no cover
    assert not pf.servers


async def test_unsupported_port_forward():
    pv = await PersistentVolume({"metadata": {"name": "foo"}})
    with pytest.raises(AttributeError):
        await pv.portforward(80, local_port=None)  # type: ignore
    with pytest.raises(ValueError):
        await PortForward(pv, 80, local_port=None).start()


@pytest.mark.skipif(
    "macOS" in platform.platform(),
    reason="Hangs on macOS, see https://github.com/kr8s-org/kr8s/issues/380",
)
async def test_multiple_bind_addresses_port_forward(nginx_service):
    [nginx_pod, *_] = await nginx_service.ready_pods()

    # Example multiple addresses
    multiple_addresses = ["127.0.0.2", "127.0.0.3"]

    pf = nginx_pod.portforward(80, local_port=None, address=multiple_addresses)

    # Start the port forwarding
    await pf.start()
    async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as session:
        for address in multiple_addresses:
            resp = await session.get(f"http://{address}:{pf.local_port}/")
            assert resp.status_code == 200

    # Stop the port forwarding
    await pf.stop()


@pytest.mark.skipif(
    "macOS" in platform.platform(),
    reason="Only 127.0.0.1 is bound by default on macOS, see https://github.com/kr8s-org/kr8s/issues/380",
)
async def test_port_forward_closes_every_bind_address():
    def bound(port):
        listening = []
        for address in addresses:
            with socket.socket() as probe:
                probe.settimeout(5)
                if probe.connect_ex((address, port)) == 0:
                    listening.append(address)
        return listening

    addresses = ["127.0.0.1", "127.0.0.2"]
    # _run only binds local listeners; it never contacts the Pod.
    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto", address=addresses)

    async with pf._run() as port:
        assert bound(port) == addresses

    assert bound(port) == []
    assert pf.servers == []


async def test_port_forward_aborts_client_that_stops_reading():
    class FloodWebsocket:
        async def send_bytes(self, data):
            pass  # pragma: no cover

        async def receive_bytes(self):
            await anyio.sleep(0)
            return b"\x00" + b"x" * 1024 * 1024

    @asynccontextmanager
    async def connect_websocket():
        yield FloodWebsocket()

    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto")
    client = None
    try:
        with mock.patch.object(pf, "_connect_websocket", connect_websocket):
            with anyio.fail_after(5):
                async with pf as port:
                    client = await anyio.connect_tcp("127.0.0.1", port)
                    # The client never reads, so the forward cannot flush its buffer.
                    while not any(
                        w.transport.get_write_buffer_size() for w in pf._writers
                    ):
                        await anyio.sleep(0.01)
    finally:
        if client is not None:
            await client.aclose()


async def test_port_forward_start_raises_bind_error():
    with socket.socket() as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen()
        port = holder.getsockname()[1]
        pod = Pod({"metadata": {"name": "nonexistent"}})
        pf = PortForward(pod, 80, local_port=port)
        with anyio.fail_after(5), pytest.raises(OSError):
            await pf.start()
    assert pf._bg_task is None
    assert pf.servers == []


# 192.0.2.1 is in TEST-NET-1 (RFC 5737). No interface has it, so with the default
# net.ipv4.ip_nonlocal_bind=0 a bind to it fails.
UNBINDABLE = "192.0.2.1"


def no_probe(*args):  # pragma: no cover
    raise AssertionError("probing a port blocks the event loop")


async def test_port_forward_start_closes_bound_addresses_on_error():
    with socket.socket() as holder:
        # Reserve the port without listening: the forward can still bind it
        # (SO_REUSEADDR), but no other program can take it.
        holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        holder.bind(("127.0.0.1", 0))
        port = holder.getsockname()[1]
        pod = Pod({"metadata": {"name": "nonexistent"}})
        pf = PortForward(pod, 80, local_port=port, address=["127.0.0.1", UNBINDABLE])
        with anyio.fail_after(5), pytest.raises(OSError):
            await pf.start()
        with pytest.raises(OSError):
            await anyio.connect_tcp("127.0.0.1", port)
        assert pf.servers == []


@pytest.mark.parametrize("address", [["localhost"], [""]], ids=["localhost", "any"])
async def test_port_forward_auto_port_binds_one_port_without_probing(address):
    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto", address=address)
    with mock.patch.object(socket.socket, "connect_ex", no_probe), anyio.fail_after(5):
        port = await pf.start()
        # A host name can resolve to an IPv4 and an IPv6 address, both use one port.
        ports = {s.getsockname()[1] for srv in pf.servers for s in srv.sockets}
        await pf.stop()
    assert ports == {port}


@pytest.mark.parametrize(
    "address", [["127.0.0.1", UNBINDABLE], [UNBINDABLE]], ids=["second", "first"]
)
async def test_port_forward_auto_port_raises_bind_error_without_probing(address):
    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto", address=address)
    with mock.patch.object(socket.socket, "connect_ex", no_probe), anyio.fail_after(5):
        with pytest.raises(OSError):
            await pf.start()
    assert pf.servers == []


@pytest.mark.parametrize(
    "order", [1, -1], ids=["unavailable-first", "unavailable-last"]
)
@pytest.mark.parametrize("failure", ["native", "eaddrnotavail", "no-sockets"])
async def test_port_forward_auto_port_skips_unavailable_address(order, failure):
    async def getaddrinfo(host, port, **kwargs):
        assert host == "kr8s-test-host"
        # Like localhost on a host with IPv6 off: ::1 resolves but cannot be bound.
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 0))
            for address in (UNBINDABLE, "127.0.0.1")[::order]
        ]

    real_start_server = asyncio.start_server

    async def start_server(*args, host, **kwargs):
        # How Python 3.9 and 3.10 fail on an unavailable address family.
        if host == UNBINDABLE and failure == "eaddrnotavail":
            raise OSError(errno.EADDRNOTAVAIL, "cannot assign requested address")
        if host == UNBINDABLE and failure == "no-sockets":
            return mock.Mock(sockets=())
        return await real_start_server(*args, host=host, **kwargs)

    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto", address="kr8s-test-host")
    with mock.patch("anyio.getaddrinfo", getaddrinfo):
        with mock.patch("asyncio.start_server", start_server), anyio.fail_after(5):
            port = await pf.start()
        sockets = [
            (srv.is_serving(), s.getsockname())
            for srv in pf.servers
            for s in srv.sockets
        ]
        await pf.stop()
    assert sockets == [(True, ("127.0.0.1", port))]


@pytest.mark.skipif(
    "macOS" in platform.platform(),
    reason="Only 127.0.0.1 is bound by default on macOS, see https://github.com/kr8s-org/kr8s/issues/380",
)
async def test_port_forward_auto_port_skips_busy_address():
    async def getaddrinfo(host, port, **kwargs):
        assert host == "kr8s-test-host"
        # Like localhost, where another program holds the port on ::1.
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 0))
            for address in ("127.0.0.1", "127.0.0.2")
        ]

    holders = []
    real_start_server = asyncio.start_server

    async def start_server(*args, host, port, **kwargs):
        if host == "127.0.0.2":
            holder = socket.socket()
            holders.append(holder)
            holder.bind((host, port))
            holder.listen()
        return await real_start_server(*args, host=host, port=port, **kwargs)

    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto", address="kr8s-test-host")
    try:
        with mock.patch("anyio.getaddrinfo", getaddrinfo):
            with mock.patch("asyncio.start_server", start_server), anyio.fail_after(5):
                port = await pf.start()
            sockets = [s.getsockname() for srv in pf.servers for s in srv.sockets]
            await pf.stop()
    finally:
        for holder in holders:
            holder.close()
    assert len(holders) == 1
    assert sockets == [("127.0.0.1", port)]


async def test_port_forward_stop_closes_listeners_and_is_idempotent():
    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto")
    with anyio.fail_after(5):
        port = await pf.start()
        await pf.stop()
        # A blocking connect, so the loop cannot close the listener in the meantime.
        with pytest.raises(OSError):
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
        await pf.stop()
    assert pf._bg_task is None


async def test_port_forward_concurrent_start_returns_bound_port():
    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto")
    ports = []

    async def start():
        ports.append(await pf.start())

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(start)
            tg.start_soon(start)
        await pf.stop()
    assert ports[0] == ports[1] != 0


async def test_port_forward_cancelled_start_stops_background_task():
    resolving = anyio.Event()
    tasks = []

    async def getaddrinfo(*args, **kwargs):
        tasks.append(asyncio.current_task())
        resolving.set()
        await anyio.sleep_forever()

    pod = Pod({"metadata": {"name": "nonexistent"}})
    pf = PortForward(pod, 80, local_port="auto")
    with mock.patch("anyio.getaddrinfo", getaddrinfo), anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(pf.start)
            await resolving.wait()
            tg.cancel_scope.cancel()
        await asyncio.wait(tasks)
    assert tasks[0].cancelled()
    assert pf._bg_task is None


def test_port_forward_sync_start_raises_bind_error():
    pod = SyncPod({"metadata": {"name": "nonexistent"}})
    with socket.socket() as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen()
        pf = SyncPortForward(pod, 80, local_port=holder.getsockname()[1])
        with pytest.raises(OSError):
            pf.start()
    assert pf._bg_task is None


async def test_port_forward_requires_an_address():
    pod = Pod({"metadata": {"name": "nonexistent"}})
    with pytest.raises(ValueError):
        PortForward(pod, 80, address=[])


async def test_scalable_dot_notation():
    class Foo(APIObject):
        version = "foo.kr8s.org/v1alpha1"
        endpoint = "foos"
        kind = "Foo"
        plural = "foos"
        singular = "foo"
        namespaced = True
        scalable = True
        scalable_spec = "nested.replicas"

    foo = await Foo({"metadata": {"name": "foo"}, "spec": {"nested": {"replicas": 1}}})
    assert foo.replicas == 1


async def test_object_from_file():
    api = await kr8s.asyncio.api()
    objects = await objects_from_files(
        CURRENT_DIR / "resources" / "simple" / "nginx_pod.yaml", api=api
    )
    assert len(objects) == 1
    assert isinstance(objects[0], Pod)
    assert objects[0].kind == "Pod"
    assert objects[0].name == "nginx"
    assert len(objects[0].spec.containers) == 1


async def test_objects_from_file():
    objects = await objects_from_files(
        CURRENT_DIR / "resources" / "simple" / "nginx_pod_service.yaml"
    )
    assert len(objects) == 2
    assert isinstance(objects[0], Pod)
    assert isinstance(objects[1], Service)
    assert len(objects[1].spec.ports) == 1


def test_objects_from_file_sync():
    objects = list(
        sync_objects_from_files(
            CURRENT_DIR / "resources" / "simple" / "nginx_pod_service.yaml"
        )
    )
    assert len(objects) == 2
    assert isinstance(objects[0], Pod)
    assert isinstance(objects[1], Service)
    assert not objects[0]._asyncio
    assert objects[0].api
    assert not objects[0].api._asyncio
    assert len(objects[1].spec.ports) == 1


async def test_objects_from_files():
    simple_dir = CURRENT_DIR / "resources" / "simple"
    objects = await objects_from_files(simple_dir)
    assert len(objects) > 1


async def test_objects_from_files_extensions(tmp_path):
    def cm(name):
        return {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}}

    # Files are written out of name order, so the order read back is tested.
    (tmp_path / "e").mkdir()
    (tmp_path / "e" / "f.yaml").write_text(yaml.dump(cm("f")))
    (tmp_path / "b.yml").write_text(yaml.dump(cm("b")))
    (tmp_path / "c.json").write_text(json.dumps(cm("c"), indent=4))
    (tmp_path / "a.yaml").write_text(yaml.dump(cm("a")))
    (tmp_path / "d.txt").write_text(yaml.dump(cm("d")))

    objects = await objects_from_files(tmp_path)
    assert [o.name for o in objects] == ["a", "b", "c"]
    assert all(isinstance(o, ConfigMap) for o in objects)

    # kubectl walks each directory in name order, depth first. A sort on
    # whole path strings puts a-b/ before a/, and a.yaml between them.
    (tmp_path / "a-b").mkdir()
    (tmp_path / "a-b" / "g.yaml").write_text(yaml.dump(cm("g")))
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "h.yaml").write_text(yaml.dump(cm("h")))
    objects = await objects_from_files(tmp_path, recursive=True)
    assert [o.name for o in objects] == ["h", "g", "a", "b", "c", "f"]

    # A file named explicitly is read whatever its extension.
    [obj] = await objects_from_files(tmp_path / "d.txt")
    assert obj.name == "d"


async def test_objects_from_files_json_stream(tmp_path):
    def cm(name):
        return {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}}

    # YAML refuses both a tab in indentation and a second JSON object.
    manifest = tmp_path / "stream.json"
    manifest.write_text(
        json.dumps(cm("a"), indent="\t") + "\n" + json.dumps(cm("b"), indent="\t")
    )
    objects = await objects_from_files(manifest)
    assert [o.name for o in objects] == ["a", "b"]
    assert all(isinstance(o, ConfigMap) for o in objects)

    # A YAML flow mapping also starts with "{", and is not JSON.
    manifest = tmp_path / "flow.yaml"
    manifest.write_text("{apiVersion: v1, kind: ConfigMap, metadata: {name: c}}\n")
    [obj] = await objects_from_files(manifest)
    assert isinstance(obj, ConfigMap)
    assert obj.name == "c"

    # After two JSON values the stream is JSON, so a bad value raises.
    manifest = tmp_path / "bad.json"
    manifest.write_text(json.dumps(cm("d")) + json.dumps(cm("e")) + "{name: f}")
    with pytest.raises(json.JSONDecodeError):
        await objects_from_files(manifest)


async def test_objects_from_files_list(tmp_path):
    def cm(name):
        return {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}}

    manifest = tmp_path / "lists.yaml"
    manifest.write_text(
        yaml.safe_dump_all(
            [
                {
                    "apiVersion": "v1",
                    "kind": "List",
                    "items": [
                        cm("a"),
                        {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "b"}},
                    ],
                },
                {
                    "apiVersion": "v1",
                    "kind": "ConfigMapList",
                    # Items of a typed list have no kind or apiVersion.
                    "items": [{"metadata": {"name": "c"}}],
                },
                {"apiVersion": "v1", "kind": "List", "items": []},
                {
                    "apiVersion": "v1",
                    "kind": "List",
                    "items": [
                        {
                            "apiVersion": "v1",
                            "kind": "ConfigMapList",
                            "items": [{"metadata": {"name": "d"}}],
                        }
                    ],
                },
                # As in kubectl, the items of an inner list come last.
                {
                    "apiVersion": "v1",
                    "kind": "List",
                    "items": [
                        {"apiVersion": "v1", "kind": "List", "items": [cm("f")]},
                        cm("g"),
                    ],
                },
                cm("e"),
            ]
        )
    )
    objects = await objects_from_files(manifest)
    assert [o.kind for o in objects] == ["ConfigMap", "Pod"] + ["ConfigMap"] * 5
    assert [o.name for o in objects] == ["a", "b", "c", "d", "g", "f", "e"]
    assert isinstance(objects[0], ConfigMap)
    assert isinstance(objects[1], Pod)
    assert isinstance(objects[2], ConfigMap)
    assert isinstance(objects[3], ConfigMap)
    assert objects[2].version == "v1"

    # A List says nothing about the kind of its items.
    manifest.write_text(
        yaml.safe_dump(
            {"apiVersion": "v1", "kind": "List", "items": [{"metadata": {"name": "e"}}]}
        )
    )
    with pytest.raises(KeyError, match="kind"):
        await objects_from_files(manifest)


async def test_objects_from_files_nested():
    simple_dir = CURRENT_DIR / "resources" / "simple"

    objects = await objects_from_files(simple_dir)
    assert not any(isinstance(o, Ingress) for o in objects)

    objects = await objects_from_files(simple_dir, recursive=True)
    assert any(isinstance(o, Ingress) for o in objects)


async def test_custom_object_from_file():
    simple_dir = CURRENT_DIR / "resources" / "custom" / "evc.yaml"
    # No CustomResourceDefinition serves this kind, so the scope and plural
    # cannot be resolved and the guess stands.
    with pytest.warns(UserWarning, match="(?i)ephemeralvolumeclaim"):
        objects = await objects_from_files(simple_dir)
    assert len(objects) == 1


async def test_custom_object_from_file_reads_its_scope(example_crd_spec, tmp_path):
    api = await kr8s.asyncio.api()
    spec = copy.deepcopy(example_crd_spec)
    spec["metadata"]["name"] = "fezzes.stable.example.com"
    spec["spec"]["scope"] = "Cluster"
    spec["spec"]["names"] = {"plural": "fezzes", "singular": "fez", "kind": "Fez"}
    crd = await CustomResourceDefinition(spec)
    await crd.create()
    try:
        # Discovery answers 404 for a moment after the CRD is created.
        with anyio.fail_after(60):
            while True:
                with suppress(ValueError, kr8s.ServerError):
                    await api.async_lookup_kind("Fez.stable.example.com/v1")
                    break
                await anyio.sleep(0.1)  # pragma: no cover

        manifest = tmp_path / "fez.yaml"
        manifest.write_text(
            yaml.dump(
                {
                    "apiVersion": "stable.example.com/v1",
                    "kind": "Fez",
                    "metadata": {"name": "red"},
                }
            )
        )
        [fez] = await objects_from_files(manifest)
        assert fez.kind == "Fez"
        assert fez.namespaced is False
        assert fez.plural == "fezzes"
        assert fez.endpoint == "fezzes"
    finally:
        await crd.delete()


async def test_custom_object_from_file_reads_its_scope_once_served(
    example_crd_spec, tmp_path
):
    group = f"guessed-scope-{uuid.uuid4().hex[:8]}.example.com"
    fezzes = [
        {"apiVersion": f"{group}/v1", "kind": "Fez", "metadata": {"name": name}}
        for name in ("red", "blue")
    ]
    manifest = tmp_path / "fez.yaml"
    manifest.write_text(yaml.dump_all(fezzes))
    guessed = object_from_spec(fezzes[0], allow_unknown_type=True)
    assert guessed.namespaced is True
    assert guessed.plural == "fezs"
    with warnings.catch_warnings(record=True) as guesses:
        warnings.simplefilter("always", UserWarning)
        red, blue = await objects_from_files(manifest)
    # Discovery is asked once per kind, not once per document.
    assert [w.category for w in guesses].count(UserWarning) == 1
    assert type(red) is type(guessed)
    assert type(blue) is type(guessed)

    spec = copy.deepcopy(example_crd_spec)
    spec["metadata"]["name"] = f"fezzes.{group}"
    spec["spec"]["group"] = group
    spec["spec"]["scope"] = "Cluster"
    spec["spec"]["names"] = {"plural": "fezzes", "singular": "fez", "kind": "Fez"}
    crd = await CustomResourceDefinition(spec)
    await crd.create()
    try:
        # Discovery answers 404 for a moment after the CRD is created.
        with anyio.fail_after(60):
            while True:
                with warnings.catch_warnings(record=True) as guesses:
                    warnings.simplefilter("always", UserWarning)
                    fez, blue = await objects_from_files(manifest)
                if UserWarning not in [w.category for w in guesses]:
                    break
                await anyio.sleep(0.1)  # pragma: no cover
        assert fez.namespaced is False
        assert fez.plural == "fezzes"
        assert type(blue) is type(fez)
        again, _ = await objects_from_files(manifest)
        assert type(again) is type(fez)
        await fez.create()
        assert await fez.exists()
        await fez.delete()
    finally:
        await crd.delete()


async def test_custom_object_from_file_keeps_subclass_of_guess(tmp_path):
    group = f"guessed-subclass-{uuid.uuid4().hex[:8]}.example.com"
    spec = {"apiVersion": f"{group}/v1", "kind": "Fez", "metadata": {"name": "red"}}
    manifest = tmp_path / "fez.yaml"
    manifest.write_text(yaml.dump(spec))
    guessed = type(object_from_spec(spec, allow_unknown_type=True))

    class MyFez(guessed):
        pass

    with warnings.catch_warnings(record=True) as guesses:
        warnings.simplefilter("always", UserWarning)
        [fez] = await objects_from_files(manifest)
    assert UserWarning not in [w.category for w in guesses]
    assert type(fez) is MyFez


async def test_custom_object_from_file_ignores_other_groups(tmp_path, ensure_gc):
    manifest = tmp_path / "node.yaml"
    manifest.write_text(
        yaml.dump(
            {
                "apiVersion": "example.com/v1",
                "kind": "Node",
                "metadata": {"name": "red"},
            }
        )
    )
    with pytest.warns(UserWarning, match="Assuming Node is namespaced"):
        [node] = await objects_from_files(manifest)
    assert node.namespaced is True
    assert node.version == "example.com/v1"


async def test_pod_to_dict(example_pod_spec):
    pod = Pod(example_pod_spec)
    assert dict(pod) == example_pod_spec
    assert dict(pod) == pod.raw


async def test_pod_to_yaml(example_pod_spec):
    pod = Pod(example_pod_spec)
    assert f"name: {pod.name}" in pod.to_yaml()
    assert yaml.safe_load(pod.to_yaml()) == example_pod_spec


async def test_adoption(nginx_service):
    [nginx_pod, *_] = await nginx_service.ready_pods()
    await nginx_service.adopt(nginx_pod)
    assert "ownerReferences" in nginx_pod.metadata
    assert nginx_pod.metadata["ownerReferences"][0]["name"] == nginx_service.name
    await nginx_service.delete()
    while await nginx_pod.exists():
        await anyio.sleep(0.1)


async def test_cast_to_from_lightkube(example_pod_spec):
    pytest.importorskip("lightkube")
    from lightkube import codecs
    from lightkube.resources.core_v1 import Pod as LightkubePod

    starting_pod = codecs.from_dict(example_pod_spec)

    kr8s_pod = await Pod(starting_pod)
    assert isinstance(kr8s_pod, Pod)
    assert kr8s_pod.name == example_pod_spec["metadata"]["name"]
    assert kr8s_pod.namespace == example_pod_spec["metadata"]["namespace"]
    assert kr8s_pod.kind == "Pod"
    assert kr8s_pod.version == "v1"

    lightkube_pod = kr8s_pod.to_lightkube()
    assert isinstance(lightkube_pod, LightkubePod)
    assert lightkube_pod.metadata
    assert lightkube_pod.metadata.name == example_pod_spec["metadata"]["name"]
    assert lightkube_pod.metadata.namespace == example_pod_spec["metadata"]["namespace"]


async def test_cast_to_from_kubernetes(example_pod_spec):
    kubernetes = pytest.importorskip("kubernetes")

    starting_pod = kubernetes.client.models.V1Pod(
        api_version=example_pod_spec["apiVersion"],
        kind=example_pod_spec["kind"],
        metadata=example_pod_spec["metadata"],
        spec=example_pod_spec["spec"],
    )

    kr8s_pod = await Pod(starting_pod)
    assert isinstance(kr8s_pod, Pod)
    assert kr8s_pod.name == example_pod_spec["metadata"]["name"]
    assert kr8s_pod.namespace == example_pod_spec["metadata"]["namespace"]
    assert kr8s_pod.kind == "Pod"
    assert kr8s_pod.version == "v1"


async def test_cast_to_from_kubernetes_asyncio(example_pod_spec):
    kubernetes_asyncio = pytest.importorskip("kubernetes_asyncio")

    starting_pod = kubernetes_asyncio.client.models.v1_pod.V1Pod(
        api_version=example_pod_spec["apiVersion"],
        kind=example_pod_spec["kind"],
        metadata=example_pod_spec["metadata"],
        spec=example_pod_spec["spec"],
    )

    kr8s_pod = await Pod(starting_pod)
    assert isinstance(kr8s_pod, Pod)
    assert kr8s_pod.name == example_pod_spec["metadata"]["name"]
    assert kr8s_pod.namespace == example_pod_spec["metadata"]["namespace"]
    assert kr8s_pod.kind == "Pod"
    assert kr8s_pod.version == "v1"


async def test_cast_to_from_pykube_ng(example_pod_spec):
    pykube = pytest.importorskip("pykube")

    starting_pod = pykube.objects.Pod(None, example_pod_spec)

    kr8s_pod = await Pod(starting_pod)
    assert isinstance(kr8s_pod, Pod)
    assert kr8s_pod.name == example_pod_spec["metadata"]["name"]
    assert kr8s_pod.namespace == example_pod_spec["metadata"]["namespace"]
    assert kr8s_pod.kind == "Pod"
    assert kr8s_pod.version == "v1"

    pykube_pod = kr8s_pod.to_pykube(None)
    assert isinstance(pykube_pod, pykube.objects.Pod)
    assert pykube_pod.name == example_pod_spec["metadata"]["name"]
    assert pykube_pod.namespace == example_pod_spec["metadata"]["namespace"]


async def test_to_dict(example_pod_spec):
    pod = await Pod(example_pod_spec)
    to_spec = pod.to_dict()
    assert to_spec == example_pod_spec
    assert isinstance(to_spec, dict)


async def test_pod_exec(ubuntu_pod):
    ex = await ubuntu_pod.exec(["date"])
    assert isinstance(ex, CompletedExec)
    assert str(datetime.datetime.now().year) in ex.stdout.decode()
    assert ex.args == ["date"]
    assert ex.stderr == b""
    assert ex.returncode == 0


async def test_pod_exec_timeout(ubuntu_pod):
    ex = await ubuntu_pod.exec(["date"], timeout=2)
    assert isinstance(ex, CompletedExec)
    assert str(datetime.datetime.now().year) in ex.stdout.decode()
    assert ex.args == ["date"]
    assert ex.stderr == b""
    assert ex.returncode == 0


async def test_pod_exec_error(ubuntu_pod):
    with pytest.raises(ExecError):
        await ubuntu_pod.exec(["date", "foo"])

    ex = await ubuntu_pod.exec(["date", "foo"], check=False)
    assert ex.args == ["date", "foo"]
    assert b"invalid date" in ex.stderr
    assert ex.returncode == 1
    assert ex.error and "non-zero exit code" in ex.error

    with pytest.raises(ExecError, match="status 1: .*non-zero exit code"):
        ex.check_returncode()


async def test_pod_exec_not_found_keeps_the_reason(ubuntu_pod):
    # A command that cannot start writes nothing to stdout or stderr: the
    # API server says why only on the error channel.
    ex = await ubuntu_pod.exec(["no-such-command"], check=False)
    assert ex.stdout == b""
    assert ex.stderr == b""
    assert ex.returncode != 0
    assert ex.error and "no-such-command" in ex.error
    with pytest.raises(ExecError, match="no-such-command"):
        ex.check_returncode()

    ex = await ubuntu_pod.exec(["true"])
    assert ex.error is None


def test_completed_exec_check_returncode_without_error():
    ex = CompletedExec(args=["false"], stdout=b"", stderr=b"", returncode=2)
    with pytest.raises(ExecError, match=r"exited with status 2$"):
        ex.check_returncode()


async def test_pod_exec_to_file(ubuntu_pod):
    with tempfile.TemporaryFile(mode="w+b") as tmp:
        exc = await ubuntu_pod.exec(["date"], stdout=tmp, capture_output=False)
        tmp.seek(0)
        assert str(datetime.datetime.now().year) in tmp.read().decode()
        assert exc.stdout == b""

    with tempfile.TemporaryFile(mode="w+b") as tmp:
        with pytest.raises(ExecError):
            await ubuntu_pod.exec(["date", "foo"], stderr=tmp)
        tmp.seek(0)
        assert b"invalid date" in tmp.read()


async def test_pod_exec_stdin(ubuntu_pod):
    ex = await ubuntu_pod.exec(["cat"], stdin="foo")
    assert b"foo" in ex.stdout


@pytest.mark.parametrize(
    "stdin,expected_stdout,expected_sent",
    [
        ("foo", b"foo", [b"\x00foo", b"\xff\x00"]),
        ("", b"", [b"\x00", b"\xff\x00"]),
    ],
)
async def test_exec_stdin_offers_v5_and_closes_stdin(
    stdin, expected_stdout, expected_sent
):
    ws = mock.Mock()
    ws.subprotocol = "v5.channel.k8s.io"
    ws.send_bytes = mock.AsyncMock()
    ws.receive_bytes = mock.AsyncMock(
        side_effect=[
            b"\x01" + stdin.encode(),
            b"\x03" + json.dumps({"status": "Success"}).encode(),
        ]
    )
    offered = {}

    @asynccontextmanager
    async def open_websocket(**kwargs):
        offered.update(kwargs)
        yield ws

    resource = mock.Mock()
    resource.api.open_websocket = open_websocket
    resource.version = "v1"
    resource.endpoint = "pods"
    resource.name = "mypod"
    resource.namespace = "default"

    async with Exec(resource, ["cat"], container="nginx", stdin=stdin).run() as ex:
        assert ex.stdout == expected_stdout
        assert ex.returncode == 0

    assert offered["subprotocols"] == ("v5.channel.k8s.io", "v4.channel.k8s.io")
    assert ws.send_bytes.await_args_list == [
        mock.call(frame) for frame in expected_sent
    ]


async def test_exec_stdin_raises_when_server_negotiates_v4():
    ws = mock.Mock()
    ws.subprotocol = "v4.channel.k8s.io"
    ws.send_bytes = mock.AsyncMock()
    ws.receive_bytes = mock.AsyncMock()
    offered = {}

    @asynccontextmanager
    async def open_websocket(**kwargs):
        offered.update(kwargs)
        yield ws

    resource = mock.Mock()
    resource.api.open_websocket = open_websocket
    resource.version = "v1"
    resource.endpoint = "pods"
    resource.name = "mypod"
    resource.namespace = "default"

    with pytest.raises(ExecError, match="Stdin is not supported with protocol v4"):
        async with Exec(resource, ["cat"], container="nginx", stdin="foo").run():
            pass

    assert offered["subprotocols"] == ("v5.channel.k8s.io", "v4.channel.k8s.io")
    ws.send_bytes.assert_not_awaited()


async def test_pod_exec_not_ready(ns):
    pod = await Pod.gen(name="nginx", namespace=ns, image="nginx:latest")
    await pod.create()
    try:
        assert not await pod.ready()
        await pod.exec(["date"])
        assert pod.status.phase == "Running"
    finally:
        await pod.delete()


async def test_pod_exec_running_not_ready(ns):
    pod = await Pod.gen(
        name="not-ready", namespace=ns, image="ubuntu:latest", command=["sleep", "3600"]
    )
    pod.spec.containers[0].readinessProbe = {
        "exec": {"command": ["false"]},
        "periodSeconds": 1,
    }
    await pod.create()
    try:
        with anyio.fail_after(60):
            ex = await pod.exec(["date"])
        assert ex.returncode == 0
        assert not await pod.ready()
    finally:
        await pod.delete()


async def test_pod_exec_completed(ns):
    pod = await Pod.gen(
        name="completed",
        namespace=ns,
        image="ubuntu:latest",
        command=["true"],
        restart="Never",
    )
    await pod.create()
    try:
        await pod.wait("jsonpath='{.status.phase}'=Succeeded", timeout=60)
        with anyio.fail_after(10), pytest.raises(ExecError, match="Succeeded"):
            await pod.exec(["date"])
    finally:
        await pod.delete()


async def test_pod_exec_pending_timeout(ns):
    pod = await Pod.gen(name="pending", namespace=ns, image="ubuntu:latest")
    pod.spec.nodeSelector = {"kr8s.org/no-such-node": "true"}
    await pod.create()
    try:
        with anyio.fail_after(10), pytest.raises(TimeoutError):
            await pod.exec(["date"], timeout=1)
    finally:
        await pod.delete()


async def test_service_exec(nginx_service):
    ex = await nginx_service.exec(["date"])
    assert isinstance(ex, CompletedExec)
    assert str(datetime.datetime.now().year) in ex.stdout.decode()
    assert ex.args == ["date"]
    assert ex.stderr == b""
    assert ex.returncode == 0


def test_service_exec_sync(nginx_service):
    service = SyncService.get(nginx_service.name, namespace=nginx_service.namespace)
    ex = service.exec(["date"])
    assert isinstance(ex, CompletedExec)
    assert ex.returncode == 0


def test_deployment_exec_sync(example_deployment_spec):
    example_deployment_spec["spec"]["template"]["spec"]["containers"][0][
        "image"
    ] = "nginx:latest"
    deployment = SyncDeployment(example_deployment_spec)
    deployment.create()
    try:
        deployment.wait("condition=Available", timeout=60)
        [pod] = deployment.ready_pods()
        assert isinstance(pod, SyncPod)
        ex = deployment.exec(["date"])
        assert isinstance(ex, CompletedExec)
        assert ex.returncode == 0
    finally:
        deployment.delete()


async def test_configmap_exec_raises():
    cm = await ConfigMap(
        {"metadata": {"name": "nginx", "namespace": "default"}, "data": {"foo": "bar"}}
    )
    with pytest.raises(NotImplementedError):
        await cm.exec(["date"])


async def test_wait_outlasts_an_ended_watch(ns):
    cm = await ConfigMap(
        {
            "metadata": {
                "name": f"wait-watch-end-{uuid.uuid4().hex[:8]}",
                "namespace": ns,
                "labels": {"ready": "false"},
            }
        }
    )
    await cm.create()
    try:
        await _wait_outlasts_an_ended_watch(cm)
    finally:
        await cm.delete()
    await cm.wait("delete", timeout=10)


async def _wait_outlasts_an_ended_watch(cm):
    other = await ConfigMap.get(cm.name, namespace=cm.namespace)
    watches = 0

    # What async_wait sees when the API server ends the watch.
    async def watch_ends_at_once():
        return
        yield  # pragma: no cover

    async def watch_ends_then_label():
        nonlocal watches
        watches += 1
        if watches == 2:
            await other.label(ready="true")
        return
        yield  # pragma: no cover

    with mock.patch.object(cm, "async_watch", watch_ends_at_once):
        with mock.patch.object(cm, "async_refresh", wraps=cm.async_refresh) as refresh:
            with pytest.raises(TimeoutError):
                await cm.wait("jsonpath='{.metadata.labels.ready}'=never", timeout=2)
    # Watches that end with no event wait between attempts, not spin.
    assert 1 <= refresh.await_count <= 3
    with mock.patch.object(cm, "async_watch", watch_ends_then_label):
        with mock.patch.object(cm, "async_refresh", wraps=cm.async_refresh) as refresh:
            await cm.wait("jsonpath='{.metadata.labels.ready}'=true", timeout=10)
    assert watches == 2
    # One refresh before each watch, and one after the second watch ends.
    assert refresh.await_count == 3


async def test_configmap_data(ns):
    [cm] = await objects_from_files(CURRENT_DIR / "resources" / "configmap.yaml")
    assert isinstance(cm, ConfigMap)
    cm.namespace = ns
    await cm.create()
    assert "game.properties" in cm.data
    assert cm.data.player_initial_lives == "3"
    assert "color.good=purple" in cm.data["user-interface.properties"]
    await cm.delete()


async def test_secret_data(ns):
    [secret] = await objects_from_files(CURRENT_DIR / "resources" / "secret.yaml")
    assert isinstance(secret, Secret)
    secret.namespace = ns
    await secret.create()
    assert "tls.crt" in secret.data
    await secret.delete()


async def test_secret_create_delete_not_changed(ns):
    [secret] = await objects_from_files(CURRENT_DIR / "resources" / "secret.yaml")
    secret.namespace = ns
    await secret.create()
    await secret.delete()
    exists = await secret.exists()
    assert not exists


async def test_validate_pod(example_pod_spec):
    kubernetes_validate = pytest.importorskip("kubernetes_validate")
    pod = await Pod(example_pod_spec)
    kubernetes_validate.validate(pod.raw, "1.28", strict=True)


async def test_validate_pod_fail(bad_pod_spec):
    kubernetes_validate = pytest.importorskip("kubernetes_validate")
    pod = await Pod(bad_pod_spec)
    with pytest.raises(kubernetes_validate.ValidationError):
        kubernetes_validate.validate(pod.raw, "1.28", strict=True)


async def test_pod_errors(bad_pod_spec):
    pod = await Pod(bad_pod_spec)
    with pytest.raises(kr8s.ServerError, match="Required value"):
        await pod.create()


def _system_pod_names(pods):
    # Pods of earlier tests' namespaces terminate between the two calls.
    return sorted(p.name for p in pods if p.namespace == "kube-system")


async def test_pod_list():
    pods1 = [pod async for pod in kr8s.asyncio.get("pods", namespace=kr8s.ALL)]
    pods2 = [pod async for pod in Pod.list(namespace=kr8s.ALL)]
    assert all(isinstance(p, Pod) for p in pods1)
    assert all(isinstance(p, Pod) for p in pods2)
    assert _system_pod_names(pods1)
    assert _system_pod_names(pods1) == _system_pod_names(pods2)


def test_pod_list_sync():
    pods1 = [*kr8s.get("pods", namespace=kr8s.ALL)]
    pods2 = [*SyncPod.list(namespace=kr8s.ALL)]
    assert all(isinstance(p, SyncPod) for p in pods1)
    assert all(isinstance(p, SyncPod) for p in pods2)
    assert _system_pod_names(pods1)
    assert _system_pod_names(pods1) == _system_pod_names(pods2)


async def test_pod_list_api():
    api = await kr8s.asyncio.api()
    pods = [pod async for pod in Pod.list(namespace=kr8s.ALL, api=api)]
    assert pods
    assert pods[0].api
    assert pods[0].api == api
    assert pods[0].api._asyncio


async def test_pod_list_api_sync():
    api = kr8s.api()
    pods = [*SyncPod.list(namespace=kr8s.ALL, api=api)]
    assert pods
    assert pods[0].api
    assert pods[0].api == api
    assert not pods[0].api._asyncio


@pytest.mark.parametrize(
    "ports",
    [
        80,
        [80],
        [80, 81],
        [{"containerPort": 80}],
        [{"containerPort": 80}, {"containerPort": 81}],
    ],
)
async def test_pod_gen_ports(ns, ports):
    pod = await Pod.gen(name="nginx", namespace=ns, image="nginx:latest", ports=ports)
    try:
        await pod.create()  # This should succeed
    finally:
        with suppress(kr8s.NotFoundError):
            await pod.delete()


def test_sync_new_class_is_sync():
    MyResource = new_class(
        kind="MyResource",
        version="newclass.example.com/v1",
        namespaced=True,
        asyncio=False,
    )
    instance = MyResource({})
    assert not instance._asyncio
    assert not inspect.iscoroutinefunction(instance.create)


def _public_async_methods(cls):
    return {
        name: getattr(cls, name)
        for name in dir(cls)
        if not name.startswith(("_", "async_"))
        and (
            inspect.iscoroutinefunction(getattr(cls, name))
            or inspect.isasyncgenfunction(getattr(cls, name))
        )
    }


def _parameters(func):
    return [
        (p.name, p.kind.name, p.default)
        for p in inspect.signature(func).parameters.values()
    ]


def test_sync_classes_wrap_every_async_method():
    sync_classes = [
        cls
        for cls in vars(kr8s.objects).values()
        if inspect.isclass(cls)
        and issubclass(cls, kr8s._objects.APIObjectSyncMixin)
        and cls.__module__ == "kr8s.objects"
        # A private mixin such as _RolloutSyncMixin has no async counterpart.
        and not cls.__name__.startswith("_")
    ]
    assert sync_classes
    # A public coroutine on a sync class is either an unwrapped async method or a stray one.
    still_async = [
        f"{cls.__name__}.{name}"
        for cls in sync_classes
        for name in _public_async_methods(cls)
    ]
    mismatched = [
        f"{cls.__name__}.{name}: sync {_parameters(getattr(cls, name))}"
        f" != async {_parameters(method)}"
        for cls in sync_classes
        for name, method in _public_async_methods(
            getattr(kr8s._objects, cls.__name__)
        ).items()
        if _parameters(getattr(cls, name)) != _parameters(method)
    ]
    assert not still_async and not mismatched, (
        f"still async on the sync API: {still_async}; "
        f"signature mismatches: {mismatched}"
    )


def test_new_class_plural_suffix():
    MyFoo = new_class(
        kind="MyFoo",
        version="newclass.example.com/v1",
        namespaced=True,
    )
    instance = MyFoo({})
    assert instance.plural == "myfoos"
    assert instance.endpoint == "myfoos"

    MyClass = new_class(
        kind="MyClass",
        plural="MyClasses",
        version="newclass.example.com/v1",
        namespaced=True,
    )
    instance = MyClass({})
    assert instance.plural == "myclasses"
    assert instance.endpoint == "myclasses"

    MyPolicy = new_class(
        kind="MyPolicy",
        plural="MyPolicies",
        version="newclass.example.com/v1",
        namespaced=True,
    )
    instance = MyPolicy({})
    assert instance.plural == "mypolicies"
    assert instance.endpoint == "mypolicies"


def test_object_setter(example_pod_spec):
    po = Pod(example_pod_spec)

    assert po.name != "foo"
    po.raw["metadata"]["name"] = "foo"
    assert po.name == "foo"

    assert po.raw["spec"]["containers"][0]["name"] != "bar"
    po.raw["spec"]["containers"][0]["name"] = "bar"
    assert po.raw["spec"]["containers"][0]["name"] == "bar"


def test_object_setter_from_old_spec(example_pod_spec):
    spec = copy.deepcopy(example_pod_spec)

    po = Pod(example_pod_spec)

    assert po.raw["spec"]["containers"][0]["name"] != "bar"
    po.raw["spec"]["containers"][0]["name"] = "bar"
    assert po.raw["spec"]["containers"][0]["name"] == "bar"

    new_po = Pod(spec)
    assert new_po.raw["spec"]["containers"][0]["name"] != "bar"
    new_po.raw["spec"] = po.raw["spec"]
    assert new_po.raw["spec"]["containers"][0]["name"] == "bar"


def test_parse_kind():
    from kr8s._objects import parse_kind

    assert parse_kind("Pod") == ("pod", "", "")
    assert parse_kind("Pods") == ("pods", "", "")
    assert parse_kind("pod/v1") == ("pod", "", "v1")
    assert parse_kind("deploy") == ("deploy", "", "")
    assert parse_kind("gateway") == ("gateway", "", "")
    assert parse_kind("gateways") == ("gateways", "", "")
    assert parse_kind("gateway.networking.istio.io") == (
        "gateway",
        "networking.istio.io",
        "",
    )
    assert parse_kind("gateways.networking.istio.io") == (
        "gateways",
        "networking.istio.io",
        "",
    )
    assert parse_kind("gateway.v1.networking.istio.io") == (
        "gateway",
        "networking.istio.io",
        "v1",
    )
    assert parse_kind("gateways.v1.networking.istio.io") == (
        "gateways",
        "networking.istio.io",
        "v1",
    )
    assert parse_kind("gateway.networking.istio.io/v1") == (
        "gateway",
        "networking.istio.io",
        "v1",
    )
    assert parse_kind("gateways.networking.istio.io/v1") == (
        "gateways",
        "networking.istio.io",
        "v1",
    )


async def test_setting_attributes():
    po = await Pod.gen(name="nginx", image="nginx:latest")
    po.metadata.labels = {"foo": "bar"}
    assert po.metadata.labels == {"foo": "bar"}

    po.metadata.generateName = po.metadata.pop("name") + "-"
    assert "generateName" in po.metadata
    assert "name" not in po.metadata

    po.name = "abc123"
    assert po.name == "abc123"
    po.namespace = "bar"
    assert po.namespace == "bar"
    po.metadata = {"name": "def", "namespace": "buzz"}
    assert po.name == "def"
    po["metadata"] = {"name": "ghi", "namespace": "buzz"}
    assert po.name == "ghi"

    po.spec.containers[0].image = "wordpress:latest"
    assert po.spec.containers[0].image == "wordpress:latest"

    with pytest.raises(NotImplementedError):
        po.replicas = 2


async def test_generate_name(ns):
    po = await kr8s.asyncio.objects.Pod.gen(
        generate_name="nginx-", image="nginx:latest", namespace=ns
    )

    assert "generateName" in po.metadata
    assert po.metadata.generateName == "nginx-"
    assert "name" not in po.metadata
    with pytest.raises(ValueError):
        assert po.name

    assert "generateName(nginx-)" in po.__repr__()

    await po.create()
    try:
        assert po.name
        assert po.name.startswith("nginx-")
        assert len(po.name) > len(po.metadata.generateName)
        assert po.metadata.generateName in po.name
    finally:
        await po.delete()


async def test_recreate_pod(ns):
    po = await kr8s.asyncio.objects.Pod.gen(
        generate_name="nginx-", image="nginx:latest", namespace=ns
    )
    await po.create()
    await po.delete()
    while await po.exists():
        await anyio.sleep(0.1)
    await po.create()
    while not await po.exists():
        await anyio.sleep(0.1)
    assert await po.exists()
    await po.delete()


async def test_create_existing_pod_fails():
    po = await kr8s.asyncio.objects.Pod.gen(
        generate_name="nginx-", image="nginx:latest"
    )
    await po.create()
    with pytest.raises(kr8s.ServerError, match="already exists"):
        await po.create()


async def test_portforward_invalid_token(k8s_cluster):
    # Create a temporary kubeconfig with an INVALID token
    kubeconfig_data = yaml.safe_load(k8s_cluster.kubeconfig_path.read_text())

    # Replace the user entry with a simple token user
    kubeconfig_data["users"] = [
        {"name": "invalid-user", "user": {"token": "invalid-token-12345"}}
    ]
    # Update context to use this user
    current_context = kubeconfig_data.get("current-context")
    if not current_context and kubeconfig_data["contexts"]:
        current_context = kubeconfig_data["contexts"][0]["name"]  # pragma: no cover

    if current_context:
        for ctx in kubeconfig_data["contexts"]:
            if ctx["name"] == current_context:
                ctx["context"]["user"] = "invalid-user"
                break

    # Initialize a new API with the invalid kubeconfig
    # We mock _check_version because the invalid token will cause it to fail
    with mock.patch.object(Api, "_check_version", new_callable=mock.AsyncMock):
        api_invalid = await kr8s.asyncio.api(kubeconfig=kubeconfig_data)

    # Create a Pod object bound to this invalid API
    pod_invalid = kr8s.asyncio.objects.Pod(
        {"metadata": {"name": "test-portforward-auth", "namespace": "default"}},
        api=api_invalid,
    )

    # Attempt portforward and expect ServerError (Unauthorized)
    pf = pod_invalid.portforward(80, local_port=None)

    with pytest.raises(kr8s.ServerError) as excinfo:
        async with pf._connect_websocket() as _:
            pass

    # Verify it is a 401 or 403 (likely 401 for invalid token)
    assert excinfo.value.response.status_code in (401, 403)
