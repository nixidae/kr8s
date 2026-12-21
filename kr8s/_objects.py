# SPDX-FileCopyrightText: Copyright (c) 2023-2026, Kr8s Developers (See LICENSE for list)
# SPDX-License-Identifier: BSD 3-Clause License
from __future__ import annotations

import contextlib
import datetime
import decimal
import json
import logging
import pathlib
import re
import sys
import time
import warnings
import weakref
from collections.abc import AsyncGenerator, Callable, Generator
from typing import (
    Any,
    BinaryIO,
    Literal,
    TextIO,
    cast,
)

import anyio
import httpx
import jsonpath
import yaml
from box import Box
from httpx import Response

if sys.version_info >= (3, 11):
    from typing import Self
else:
    from typing_extensions import Self

import kr8s
import kr8s.asyncio
from kr8s._api import (
    Api,
    ApplyOpTypes,
    DryRunOption,
    ValidateOption,
    _apply_op_content_type,
    _dry_run_param,
)
from kr8s._async_utils import as_sync_func, as_sync_generator
from kr8s._data_utils import (
    dict_to_selector,
    dot_to_nested_dict,
    label_selector_to_selector,
    list_dict_unpack,
    xdict,
)
from kr8s._exceptions import (
    ExecError,
    NotFoundError,
    ProgressDeadlineExceededError,
    ServerError,
    TaintNotFoundError,
)
from kr8s._exec import CompletedExec, Exec
from kr8s._types import APIObjectWithPods, SpecType, SupportsKeysAndGetItem
from kr8s.asyncio.portforward import PortForward as AsyncPortForward
from kr8s.portforward import LocalPortType
from kr8s.portforward import PortForward as SyncPortForward

logger = logging.getLogger(__name__)

JSONPATH_CONDITION_EXPRESSION = r"jsonpath='{(?P<expression>.*?)}'=(?P<condition>.*)"
PATCH_CONTENT_TYPES = {
    "json": "application/json-patch+json",
    "merge": "application/merge-patch+json",
    "strategic": "application/strategic-merge-patch+json",
}
WAIT_REWATCH_DELAY = 1
TAINT_ATTEMPTS = 5
ROLLOUT_REWATCH_DELAY = 1
# kubectl drain waits 5 seconds before it tries a refused eviction again,
# and looks every second whether an evicted Pod is gone.
EVICTION_RETRY_SECONDS = 5
DRAIN_POLL_SECONDS = 1


def _conditions_of(raw: dict) -> list[dict]:
    """Return status.conditions, or [] when status or conditions is missing or null."""
    return (raw.get("status") or {}).get("conditions") or []


# The API groups built into the API server: those in
# client-go/kubernetes/scheme/register.go, plus apiextensions.k8s.io and
# apiregistration.k8s.io. Client-side apply sends these a strategic merge
# patch and any other group a JSON merge patch. Without OpenAPI, kubectl sends
# a strategic merge patch to the types in its scheme and a merge patch to the
# rest (kubectl/pkg/cmd/apply/patcher.go). The API server also serves the two
# extra groups as built-in types that take one. The API server refuses a
# strategic merge patch for a custom resource with 415. Update this set when
# Kubernetes adds a group: a missing group gets a merge patch, which replaces
# lists instead of merging them.
STRATEGIC_MERGE_PATCH_GROUPS = frozenset(
    {
        "",
        "admissionregistration.k8s.io",
        "apiextensions.k8s.io",
        "apiregistration.k8s.io",
        "apps",
        "authentication.k8s.io",
        "authorization.k8s.io",
        "autoscaling",
        "batch",
        "certificates.k8s.io",
        "coordination.k8s.io",
        "discovery.k8s.io",
        "events.k8s.io",
        "extensions",
        "flowcontrol.apiserver.k8s.io",
        "internal.apiserver.k8s.io",
        "lifecycle.k8s.io",
        "networking.k8s.io",
        "node.k8s.io",
        "policy",
        "rbac.authorization.k8s.io",
        "resource.k8s.io",
        "scheduling.k8s.io",
        "storage.k8s.io",
        "storagemigration.k8s.io",
    }
)


def _format_jsonpath_value(expression: str, value: Any) -> str:
    """Format a JSON value the way ``kubectl wait --for=jsonpath`` does.

    kubectl formats the value with Go's ``fmt.Sprintf("%v")``, so booleans
    are ``true``/``false``, null is ``<nil>`` and floats use Go's shortest
    ``%g`` form (``3``, ``1e+06``).

    Raises:
        ValueError: If the value is a map or a list, as kubectl does.
    """
    if isinstance(value, (dict, list)):
        raise ValueError(
            f"jsonpath expression '{expression}' leads to a nested object or list "
            "which is not supported"
        )
    if value is None:
        return "<nil>"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        shortest = decimal.Decimal(repr(value)).normalize()
        precision = len(shortest.as_tuple().digits) - 1
        exponent = shortest.adjusted()
        # Go's %v switches to exponent form outside -4 <= exponent < 6: for
        # the shortest precision, strconv uses eprec = 6 (not JavaScript's 21).
        if -4 <= exponent < 6:
            return f"{value:.{max(precision - exponent, 0)}f}"
        return f"{value:.{precision}e}"
    return str(value)


class APIObject:
    """Base class for Kubernetes objects."""

    version: str
    endpoint: str
    kind: str
    plural: str
    singular: str
    namespaced: bool = False
    scalable: bool = False
    scalable_spec: str = "replicas"
    _asyncio: bool = True

    def __init__(
        self, resource: SpecType, namespace: str | None = None, api: Api | None = None
    ) -> None:
        """Initialize an APIObject."""
        if isinstance(resource, dict):
            self.raw = resource
        elif isinstance(resource, SupportsKeysAndGetItem):
            self.raw = dict(resource)
        elif isinstance(resource, str):
            self.raw = {"metadata": {"name": resource}}
        elif hasattr(resource, "to_dict"):
            self.raw = resource.to_dict()
        elif hasattr(resource, "obj") and isinstance(resource.obj, dict):
            self.raw = resource.obj
        else:
            raise ValueError(
                "resource must be a dict, string, have a to_dict method or an obj attribute containing a dict"
            )
        if namespace is not None:
            self.raw["metadata"]["namespace"] = namespace  # type: ignore
        self._api = api
        if self._api is None and not self._asyncio:
            self._api = kr8s.api()

    def __await__(self):
        async def f():
            if self._api is None:
                self._api = await kr8s.asyncio.api()
            return self

        return f().__await__()

    def __repr__(self):
        """Return a string representation of the Kubernetes resource."""
        if "name" in self.metadata:
            return f"<{self.kind} {self.name}>"
        if "generateName" in self.metadata:
            return f"<{self.kind} generateName({self.metadata.generateName})>"
        return f"<{self.kind} UNKNOWN>"

    def __str__(self):
        """Return a string representation of the Kubernetes resource."""
        return self.name

    def __eq__(self, other):
        if self.version != other.version:
            return False
        if self.kind != other.kind:
            return False
        if self.name != other.name:
            return False
        if self.namespaced and self.namespace != other.namespace:
            return False
        return True

    @property
    def api(self):
        if self._api is None and self._asyncio:
            raise RuntimeError(
                f"{self.__repr__()} has not been initialized with an API object. "
                "Did you forget to await it?"
            )
        return self._api

    @api.setter
    def api(self, value):
        self._api = value

    @property
    def raw(self) -> Box:
        """Raw object returned from the Kubernetes API."""
        self._raw.update({"kind": self.kind, "apiVersion": self.version})
        return self._raw

    @raw.setter
    def raw(self, value: Any) -> None:
        self._raw = Box(value)

    @property
    def raw_template(self) -> Box:
        """Template representation of the Kubernetes resource without instance-specific data.

        Returns a copy of the raw object with metadata.resourceVersion and status removed.
        This is useful for creating new resources based on existing ones.
        """
        template = self.raw.copy()
        if "metadata" in template:
            template.metadata.pop("resourceVersion", None)
        return template

    @property
    def name(self) -> str:
        """Name of the Kubernetes resource."""
        if "name" in self.metadata:
            return self.metadata.name
        if "generateName" in self.metadata:
            raise ValueError("Resource has a generateName that has not been resolved")
        raise ValueError("Resource does not have a name")

    @name.setter
    def name(self, value: str) -> None:
        self.raw["metadata"]["name"] = value

    @property
    def namespace(self) -> str | None:
        """Namespace of the Kubernetes resource."""
        if self.namespaced:
            assert self.api
            return self.raw.get("metadata", {}).get("namespace", self.api.namespace)
        return None

    @namespace.setter
    def namespace(self, value: str) -> None:
        if self.namespaced:
            self.raw["metadata"]["namespace"] = value

    @property
    def metadata(self) -> Box:
        """Metadata of the Kubernetes resource."""
        return self.raw["metadata"]

    @metadata.setter
    def metadata(self, value: dict) -> None:
        self.raw["metadata"] = value

    @property
    def spec(self) -> Box:
        """Spec of the Kubernetes resource."""
        return self.raw["spec"]

    @spec.setter
    def spec(self, value: dict) -> None:
        self.raw["spec"] = value

    @property
    def status(self) -> Box:
        """Status of the Kubernetes resource."""
        return self.raw["status"]

    @status.setter
    def status(self, value: dict) -> None:
        self.raw["status"] = value

    @property
    def labels(self) -> Box:
        """Labels of the Kubernetes resource."""
        try:
            return self.raw["metadata"]["labels"]
        except KeyError:
            return Box({})

    @labels.setter
    def labels(self, value: dict) -> None:
        self.raw["metadata"]["labels"] = value

    @property
    def annotations(self) -> Box:
        """Annotations of the Kubernetes resource."""
        try:
            return self.raw["metadata"]["annotations"]
        except KeyError:
            return Box({})

    @annotations.setter
    def annotations(self, value: dict) -> None:
        self.raw["metadata"]["annotations"] = value

    @property
    def replicas(self) -> int:
        """Replicas of the Kubernetes resource."""
        if self.scalable:
            keys = self.scalable_spec.split(".")
            spec = self.raw["spec"]
            for key in keys:
                spec = spec[key]
            return spec
        raise NotImplementedError(f"{self.kind} is not scalable")

    @replicas.setter
    def replicas(self, value: int) -> None:
        if self.scalable:
            raise NotImplementedError(
                f"Use scale() method to set replicas for {self.kind}"
            )
        else:
            raise NotImplementedError(f"{self.kind} is not scalable")

    @classmethod
    async def get(
        cls,
        name: str | None = None,
        namespace: str | None = None,
        api: Api | None = None,
        label_selector: str | dict[str, str] | None = None,
        field_selector: str | dict[str, str] | None = None,
        timeout: int = 2,
        **kwargs,
    ) -> Self:
        """Get a Kubernetes resource by name or via selectors."""
        return await cls.async_get(
            name=name,
            namespace=namespace,
            api=api,
            label_selector=label_selector,
            field_selector=field_selector,
            timeout=timeout,
            **kwargs,
        )

    @classmethod
    async def async_get(
        cls,
        name: str | None = None,
        namespace: str | None = None,
        api: Api | None = None,
        label_selector: str | dict[str, str] | None = None,
        field_selector: str | dict[str, str] | None = None,
        timeout: int = 2,
        **kwargs,
    ) -> Self:
        """Get a Kubernetes resource by name or via selectors."""
        if api is None:
            if cls._asyncio:
                api = await kr8s.asyncio.api()
            else:
                api = await kr8s.asyncio.api(_asyncio=False)
        namespace = namespace if namespace else api.namespace
        start = time.time()
        backoff = 0.1
        while start + timeout > time.time():
            if name:
                try:
                    resources = [
                        resource
                        async for resource in api.async_get(
                            cls,
                            name,
                            namespace=namespace,
                            # No synthetic metadata.name field_selector here:
                            # api.async_get narrows by name itself, and a
                            # selector would force the collection (list)
                            # path, requiring the RBAC list verb (#680).
                            # Only selectors the caller asked for are passed.
                            label_selector=label_selector,
                            field_selector=field_selector,
                            **kwargs,
                        )
                    ]
                except ServerError as e:
                    if e.response and e.response.status_code == 404:
                        continue
                    raise e
            elif label_selector or field_selector:
                resources = [
                    resource
                    async for resource in api.async_get(
                        cls,
                        namespace=namespace,
                        label_selector=label_selector,
                        field_selector=field_selector,
                        **kwargs,
                    )
                ]
            else:
                raise ValueError("Must specify name or selector")
            if not isinstance(resources, list):
                resources = [resources]
            if len(resources) == 0:
                await anyio.sleep(backoff)
                backoff = min(backoff * 2, 1)
                continue
            if len(resources) > 1:
                raise ValueError(
                    f"Expected exactly one {cls.kind} object. Use selectors to narrow down the search."
                )
            assert isinstance(resources[0], cls)
            return resources[0]
        raise NotFoundError(
            f"Could not find {cls.kind} {name} in namespace {namespace}."
        )

    async def exists(self, ensure=False) -> bool:
        """Check if this object exists in Kubernetes.

        Args:
            ensure: Raise an error if the object does not exist.

        Returns:
            True if the object exists, False if it does not.

        Raises:
            NotFoundError: If ``ensure`` is True and the object does not exist.
            ServerError: If the API server returns any error other than 404.
        """
        return await self.async_exists(ensure=ensure)

    async def async_exists(self, ensure=False) -> bool:
        """Check if this object exists in Kubernetes."""
        try:
            assert self.api
            async with self.api.call_api(
                "GET",
                version=self.version,
                url=f"{self.endpoint}/{self.name}",
                namespace=self.namespace,
            ):
                return True
        except ServerError as e:
            if not (e.response and e.response.status_code == 404):
                raise e
        except ValueError:
            pass
        if ensure:
            raise NotFoundError(
                f"Object {self.name} does not exist in {self.namespace}"
            )
        return False

    async def async_create(
        self,
        *,
        validate: ValidateOption = "ignore",
        dry_run: DryRunOption = "none",
        api: Api | None = None,
    ) -> dict:
        """Create this object in Kubernetes.

        Args:
            validate: How the API server treats fields it does not know.
            dry_run: ``"server"`` (or ``True``) asks the API server what the
                create would do, without storing it.
            api: Send the request through this API client instead of the one
                bound to this object. The binding is not changed.

        Returns:
            The object as the API server stored it, or would have stored it
            for a dry run.
        """
        api = api or self.api
        assert api

        params = {"fieldValidation": self._field_validation_header(validate)}
        dry_run_param = _dry_run_param(dry_run)
        if dry_run_param:
            params["dryRun"] = dry_run_param
        async with api.call_api(
            "POST",
            version=self.version,
            url=self.endpoint,
            namespace=self.namespace,
            content=json.dumps(self.raw_template),
            params=params,
        ) as resp:
            created = resp.json()
            # A dry run stores nothing, so keeping its answer would leave this
            # object holding a resourceVersion and a uid that no object has.
            if not dry_run_param:
                self.raw = created
            self._warn_server_response(resp)
            return created

    async def create(
        self,
        *,
        validate: ValidateOption = "ignore",
        dry_run: DryRunOption = "none",
        api: Api | None = None,
    ) -> dict:
        """Create this object in Kubernetes.

        Args:
            validate: How the API server treats fields it does not know.
            dry_run: ``"server"`` (or ``True``) asks the API server what the
                create would do, without storing it.
            api: Send the request through this API client instead of the one
                bound to this object. The binding is not changed.

        Returns:
            The object as the API server stored it, or would have stored it
            for a dry run.
        """
        return await self.async_create(validate=validate, dry_run=dry_run, api=api)

    async def async_apply(
        self,
        *,
        server_side: bool = False,
        force_conflicts: bool = False,
        validate: ValidateOption = "strict",
        dry_run: DryRunOption = "none",
        field_manager: str | None = None,
        api: Api | None = None,
    ) -> dict:
        """Create or update this object in Kubernetes using server-side apply.

        Args:
            server_side: Use server-side apply, so the API server records
                which fields this manager owns.
            force_conflicts: Take a field another manager owns instead of
                getting a 409. Server-side apply only.
            validate: How the API server treats fields it does not know.
            dry_run: ``"server"`` (or ``True``) asks the API server what the
                apply would do, without storing it, so admission and
                validation still run. ``self.raw`` is left alone, because a
                dry run stores nothing to describe.
            field_manager: Own the fields as this manager, instead of the one
                bound to the API client. A caller that applies objects under
                several managers cannot express that with the binding alone.
            api: Send the request through this API client instead of the one
                bound to this object. The binding is not changed.

        Returns:
            The object as the API server merged it. For a dry run this is the
            only way to see the result, since nothing is stored.

        Example:
            >>> deployment = await Deployment.get("my-deployment")
            >>> merged = await deployment.async_apply(dry_run="server")
        """
        api = api or self.api
        assert api
        # `managedFields` must be nil in an apply body. Drop it from a copy
        # rather than from `self`: assigning `self.metadata.managedFields`
        # destroys the caller's copy of a field they did not ask us to touch.
        # A normal apply hides that by replacing `raw` with the response, so
        # it only becomes visible when nothing is stored.
        body = self.raw_template
        body["metadata"] = {
            k: v for k, v in body.get("metadata", {}).items() if k != "managedFields"
        }

        params = {}
        dry_run_param = _dry_run_param(dry_run)
        if dry_run_param:
            params["dryRun"] = dry_run_param
        # fieldManager: the argument wins over the client-wide binding, so a
        # caller can apply different objects under different managers.
        if field_manager is None:
            if api.field_manager:
                field_manager = api.field_manager
            elif server_side:
                field_manager = "kr8s"
            else:
                field_manager = "kr8s-client-side-apply"
        params["fieldManager"] = field_manager

        # validate
        params["fieldValidation"] = self._field_validation_header(validate)

        if force_conflicts:
            if server_side:
                params["force"] = "true"
            else:
                logger.warning(
                    "force_conflicts=True is ignored when not using server-side apply"
                )

        op_type: ApplyOpTypes
        if server_side:
            op_type = "ssa"
        elif self.version.rpartition("/")[0] in STRATEGIC_MERGE_PATCH_GROUPS:
            op_type = "strategic"
        else:
            op_type = "merge"

        try:
            async with api.call_api(
                "PATCH",
                version=self.version,
                url=f"{self.endpoint}/{self.name}",
                namespace=self.namespace,
                # The server parses an apply-patch body as YAML, and YAML
                # rejects the surrogate pair escapes that ensure_ascii writes
                # for a character outside the BMP, such as most emoji.
                content=json.dumps(body, ensure_ascii=False),
                headers={"Content-Type": _apply_op_content_type(op_type)},
                params=params,
            ) as resp:
                merged = resp.json()
                if not dry_run_param:
                    self.raw = merged
                self._warn_server_response(resp)
                return merged
        except ServerError as e:
            if e.response and e.response.status_code == 404:
                # The object does not exist yet, so the apply becomes a
                # create. `dry_run` has to come with it, or a dry run of an
                # apply that creates would create for real.
                return await self.async_create(
                    validate=validate, dry_run=dry_run, api=api
                )
            else:
                raise

    def _warn_server_response(self, resp: Response):
        """Log warnings from the Kubernetes server response."""
        warnings = resp.headers.get("Warning")
        if warnings:
            for warning in warnings.split(","):
                logger.warning(warning)

    def _field_validation_header(self, validate: ValidateOption | bool) -> str:
        if isinstance(validate, str):
            field_validation_header = validate.capitalize()
        else:
            field_validation_header = "Strict" if validate else "Ignore"
        return field_validation_header

    async def apply(
        self,
        *,
        server_side: bool = False,
        force_conflicts: bool = False,
        validate: ValidateOption = "strict",
        dry_run: DryRunOption = "none",
        field_manager: str | None = None,
        api: Api | None = None,
    ) -> dict:
        """Create or update this object in Kubernetes using server-side apply."""
        return await self.async_apply(
            server_side=server_side,
            force_conflicts=force_conflicts,
            validate=validate,
            dry_run=dry_run,
            field_manager=field_manager,
            api=api,
        )

    async def delete(
        self,
        propagation_policy: str | None = "Background",
        grace_period: int | None = None,
        force: bool = False,
    ) -> None:
        """Delete this object from Kubernetes.

        Args:
            propagation_policy: The deletion propagation policy. One of
                ``"Background"`` (the default, as in ``kubectl delete``),
                ``"Foreground"`` or ``"Orphan"``. Set to ``None`` to send no
                policy: the object's own finalizers, then the server's default
                for the resource, apply. The server default is ``"Orphan"``
                for batch/v1 Jobs and v1 ReplicationControllers.
            grace_period: The grace period for deletion, in seconds.
                ``0`` removes the object at once, as ``force`` does.
                ``kubectl delete --grace-period=0`` sends 1 instead,
                unless ``--force`` is also given.
            force: Force deletion. (Setting to ``True`` is equivelaent to setting grace_period to 0)
        """
        return await self.async_delete(
            propagation_policy=propagation_policy,
            grace_period=grace_period,
            force=force,
        )

    async def async_delete(
        self,
        propagation_policy: str | None = "Background",
        grace_period: int | None = None,
        force: bool = False,
    ) -> None:
        """Delete this object from Kubernetes."""
        data: dict[str, Any] = {}
        if propagation_policy:
            data["propagationPolicy"] = propagation_policy
        if grace_period and force:
            raise ValueError("Cannot set both grace_period and force")
        if grace_period is not None:
            data["gracePeriodSeconds"] = grace_period
        elif force:
            data["gracePeriodSeconds"] = 0
        try:
            assert self.api
            async with self.api.call_api(
                "DELETE",
                version=self.version,
                url=f"{self.endpoint}/{self.name}",
                namespace=self.namespace,
                content=json.dumps(data),
            ) as resp:
                deleted = resp.json()
        except ServerError as e:
            if e.response and e.response.status_code == 404:
                raise NotFoundError(
                    f"Object {self.name} does not exist in {self.namespace}"
                ) from e
            raise e
        # Keep the UID of the object that the API server deleted, as kubectl
        # delete does, so that wait("delete") does not wait for an object that
        # replaces it under the same name. The response is the object, or a
        # Status with the UID in its details.
        if deleted.get("kind") == "Status":
            uid = (deleted.get("details") or {}).get("uid")
        else:
            uid = deleted.get("metadata", {}).get("uid")
        if uid:
            self.raw["metadata"]["uid"] = uid

    async def refresh(self) -> None:
        """Refresh this object from Kubernetes."""
        await self.async_refresh()

    async def async_refresh(self) -> None:
        """Refresh this object from Kubernetes."""
        try:
            assert self.api
            async with self.api.call_api(
                "GET",
                version=self.version,
                url=f"{self.endpoint}/{self.name}",
                namespace=self.namespace,
            ) as resp:
                self.raw = resp.json()
        except ServerError as e:
            if e.response and e.response.status_code == 404:
                raise NotFoundError(
                    f"Object {self.name} does not exist in {self.namespace}"
                ) from e
            raise e

    async def patch(
        self,
        patch,
        *,
        validate: ValidateOption = "ignore",
        subresource=None,
        type: Literal["json", "merge", "strategic"] | None = None,
    ) -> None:
        """Patch this object in Kubernetes.

        Args:
            patch: The patch to apply.
            validate: How the API server treats fields it does not know.
            subresource: The subresource to patch, such as ``"status"``.
            type: The patch type, as for ``kubectl patch --type``.
                ``"merge"`` (the default) for a JSON merge patch,
                ``"json"`` for a JSON patch (a list of operations), or
                ``"strategic"`` for a strategic merge patch.
                Custom resources do not support ``"strategic"``.

        Raises:
            ValueError: If ``type`` is not one of the above.
        """
        await self.async_patch(
            patch, validate=validate, subresource=subresource, type=type
        )

    async def async_patch(
        self,
        patch: dict | list,
        *,
        validate: ValidateOption = "ignore",
        subresource=None,
        type: Literal["json", "merge", "strategic"] | None = None,
    ) -> None:
        """Patch this object in Kubernetes."""
        url = f"{self.endpoint}/{self.name}"
        try:
            content_type = PATCH_CONTENT_TYPES[type or "merge"]
        except KeyError:
            raise ValueError(
                f"Unknown patch type {type!r}, "
                f"expected one of {', '.join(sorted(PATCH_CONTENT_TYPES))}"
            ) from None
        headers = {"Content-Type": content_type}

        params = {"fieldValidation": self._field_validation_header(validate)}

        if subresource:
            url = f"{url}/{subresource}"
        try:
            assert self.api
            async with self.api.call_api(
                "PATCH",
                version=self.version,
                url=url,
                namespace=self.namespace,
                content=json.dumps(patch),
                headers=headers,
                params=params,
            ) as resp:
                self.raw = resp.json()
                self._warn_server_response(resp)
        except ServerError as e:
            if e.response and e.response.status_code == 404:
                raise NotFoundError(
                    f"Object {self.name} does not exist in {self.namespace}"
                ) from e
            raise e

    async def replace(self, *, subresource=None) -> None:
        """Replace this object in Kubernetes with an HTTP PUT of ``raw``.

        Unlike :meth:`patch`, keys that are absent from ``raw`` are removed
        from the object in Kubernetes.

        If ``raw`` has a ``metadata.resourceVersion``, Kubernetes rejects the
        replace with a 409 Conflict when the object has changed since that
        version. If it has none, the current version is fetched first and the
        replace overwrites the object, as ``kubectl replace`` does. Some kinds,
        such as Lease, are created when they do not exist.

        Args:
            subresource: The subresource to replace, for example ``"status"``.
        """
        await self.async_replace(subresource=subresource)

    async def async_replace(self, *, subresource=None) -> None:
        """Replace this object in Kubernetes."""
        url = f"{self.endpoint}/{self.name}"
        if subresource:
            url = f"{url}/{subresource}"
        body = dict(self.raw)
        assert self.api
        if not self.raw.get("metadata", {}).get("resourceVersion"):
            try:
                async with self.api.call_api(
                    "GET",
                    version=self.version,
                    url=url,
                    namespace=self.namespace,
                ) as resp:
                    body["metadata"] = {
                        **self.raw["metadata"],
                        "resourceVersion": resp.json()["metadata"]["resourceVersion"],
                    }
            except ServerError:
                # Send the PUT anyway, as kubectl does: some kinds, such as
                # Lease, create a missing object on a PUT.
                pass
        try:
            async with self.api.call_api(
                "PUT",
                version=self.version,
                url=url,
                namespace=self.namespace,
                content=json.dumps(body),
            ) as resp:
                self.raw = resp.json()
        except ServerError as e:
            if e.response and e.response.status_code == 404:
                raise NotFoundError(
                    f"Object {self.name} does not exist in {self.namespace}"
                ) from e
            raise e

    async def scale(self, replicas: int | None = None) -> None:
        """Scale this object in Kubernetes.

        Args:
            replicas: The number of replicas to scale to.

        Raises:
            NotImplementedError: If the object is not scalable.
            ValueError: If replicas is not provided.
            NotFoundError: If the object does not exist in Kubernetes.

        Example:
            >>> from kr8s.objects import Deployment
            >>> deployment = Deployment.get("my-deployment")
            >>> deployment.scale(3)
        """
        return await self.async_scale(replicas=replicas)

    async def async_scale(self, replicas: int | None = None) -> None:
        """Scale this object in Kubernetes.

        Args:
            replicas: The number of replicas to scale to.

        Raises:
            NotImplementedError: If the object is not scalable.
            ValueError: If replicas is not provided.
            NotFoundError: If the object does not exist in Kubernetes.
        """
        if not self.scalable:
            raise NotImplementedError(f"{self.kind} is not scalable")
        if replicas is None:
            raise ValueError("No replicas provided")
        await self.async_exists(ensure=True)
        try:
            # Like kubectl scale, patch the scale subresource. It has its own RBAC
            # and knows where a custom resource keeps its replica count.
            assert self.api
            async with self.api.call_api(
                "PATCH",
                version=self.version,
                url=f"{self.endpoint}/{self.name}/scale",
                namespace=self.namespace,
                content=json.dumps({"spec": {"replicas": replicas}}),
                headers={"Content-Type": "application/merge-patch+json"},
            ):
                pass
        except ServerError as e:
            # A 404 means the resource has no scale subresource (e.g. a Job), or the
            # object is gone. In the second case the patch below raises NotFoundError.
            if not (e.response and e.response.status_code == 404):
                raise e
        else:
            await self.async_refresh()
            return
        await self.async_patch(
            {"spec": dot_to_nested_dict(self.scalable_spec, replicas)}
        )
        while self.replicas != replicas:
            await self.async_refresh()
            await anyio.sleep(0.1)

    async def exec(
        self,
        command: list[str],
        *,
        container: str | None = None,
        stdin: str | BinaryIO | None = None,
        stdout: BinaryIO | None = None,
        stderr: BinaryIO | None = None,
        check: bool = True,
        capture_output: bool = True,
        timeout: int | None = None,
    ) -> CompletedExec:
        """Execute a command in this object."""
        return await self.async_exec(
            command,
            container=container,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            check=check,
            capture_output=capture_output,
            timeout=timeout,
        )

    async def async_exec(
        self,
        command: list[str],
        *,
        container: str | None = None,
        stdin: str | BinaryIO | None = None,
        stdout: BinaryIO | None = None,
        stderr: BinaryIO | None = None,
        check: bool = True,
        capture_output: bool = True,
        timeout: int | None = None,
    ) -> CompletedExec:
        """Execute a command in this object."""
        if not isinstance(self, APIObjectWithPods):
            raise NotImplementedError(f"{self.kind} does not support exec")
        pods = await self.async_ready_pods()
        if not pods:
            raise RuntimeError("No ready pods found")
        pod = pods[0]
        return await pod.async_exec(
            command,
            container=container,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            check=check,
            capture_output=capture_output,
            timeout=timeout,
        )

    async def async_watch(self) -> AsyncGenerator[tuple[str, Self]]:
        """Watch this object in Kubernetes."""
        since = self.metadata.get("resourceVersion")
        assert self.api
        async for event, obj in self.api.async_watch(
            self.endpoint,
            namespace=self.namespace,
            field_selector=f"metadata.name={self.name}",
            since=since,
        ):
            self.raw = obj.raw
            yield event, self

    async def watch(self) -> AsyncGenerator[tuple[str, Self]]:
        """Watch this object in Kubernetes."""
        async for event, obj in self.async_watch():
            yield event, obj

    async def events(self) -> list[Event]:
        """List the Events about this object, oldest first.

        These are the Events that ``kubectl describe`` shows. They hold
        reasons the object does not hold itself, such as why a Pod is
        Pending.

        Returns:
            The Events whose ``involvedObject`` is this object.

        Example:
            >>> pod = await Pod.get("my-pod")
            >>> for event in await pod.events():
            ...     print(event.reason, event.message)
        """
        return await self.async_events()

    async def async_events(self) -> list[Event]:
        """List the Events about this object, oldest first."""
        assert self.api
        event_cls = get_class("Event", "v1", _asyncio=self._asyncio)
        events: dict[str, APIObject] = {}
        for uid in self._event_uids():
            field_selector = {
                "involvedObject.kind": self.kind,
                "involvedObject.name": self.name,
            }
            # The uid tells this object from an earlier one with the same name.
            if uid:
                field_selector["involvedObject.uid"] = uid
            # kubectl describe looks in every namespace for a cluster-scoped
            # object: the Events of a Node, for example, are in "default".
            async for event in self.api.async_get(
                event_cls,
                namespace=self.namespace if self.namespaced else kr8s.ALL,
                field_selector=field_selector,
            ):
                events[event.metadata.uid] = event
        return sorted(events.values(), key=_event_time)  # type: ignore[arg-type]

    def _event_uids(self) -> list[str | None]:
        """The uids that Events about this object carry in ``involvedObject``."""
        return [self.metadata.get("uid")]

    def _condition_met(self, field: str, value: str) -> bool:
        """Test one status condition the way ``kubectl wait --for=condition`` does.

        Type and status match without case. A condition written for an older
        generation of the object is not met.
        """

        def as_int(v):
            # kubectl reads these with NestedInt64, which treats a non-integer as absent.
            return v if isinstance(v, int) and not isinstance(v, bool) else None

        for condition in _conditions_of(self.raw):
            type_, status = condition.get("type"), condition.get("status")
            if not isinstance(type_, str) or type_.casefold() != field.casefold():
                continue
            if not isinstance(status, str):
                continue
            generation = as_int((self.raw.get("metadata") or {}).get("generation"))
            observed_generation = as_int(condition.get("observedGeneration"))
            if observed_generation is None:
                observed_generation = as_int(
                    (self.raw.get("status") or {}).get("observedGeneration")
                )
            if (
                generation is not None
                and observed_generation is not None
                and observed_generation < generation
            ):
                return False
            return status.casefold() == value.casefold()
        return False

    async def _test_conditions(
        self,
        conditions: list,
        mode: Literal["any", "all"] = "any",
        event: str | None = None,
        uid: str | None = None,
    ) -> bool:
        """Test if conditions are met.

        Args:
            conditions: A list of conditions to test.
            mode: Match any condition with "any" or all conditions with "all". Defaults to "any".
            event: The type of the watch event that triggered this test, if any.
            uid: The UID of the object being waited for, if known.

        Returns:
            bool: True if any condition is met, False otherwise.
        """
        results = []
        for condition in conditions:
            if condition.startswith("condition"):
                condition = "=".join(condition.split("=")[1:])
                if "=" in condition:
                    field, value = condition.split("=")
                    value = str(value)
                else:
                    field = condition
                    value = str(True)
                results.append(self._condition_met(field, value))
            elif condition == "delete":
                # An object with the same name and another UID replaces the one
                # we wait for, so it counts as deleted, as kubectl delete --wait
                # does. An object without a UID is no replacement.
                current_uid = self.metadata.get("uid")
                results.append(
                    event == "DELETED"
                    or (
                        uid is not None
                        and current_uid is not None
                        and current_uid != uid
                    )
                    or not await self.async_exists()
                )
            elif condition.startswith("jsonpath"):
                matches = re.search(JSONPATH_CONDITION_EXPRESSION, condition)
                if not matches:
                    raise ValueError(
                        f"Invalid jsonpath condition expression '{condition}'"
                    )
                expression = matches.group("expression")
                condition = matches.group("condition")
                values = jsonpath.findall(expression, self.raw)
                if len(values) > 1:
                    raise ValueError(
                        f"jsonpath expression '{expression}' matches more than one value: {values}"
                    )
                results.append(
                    bool(values)
                    and _format_jsonpath_value(expression, values[0]).strip()
                    == condition.strip("'\"").strip()
                )
            else:
                raise ValueError(f"Unknown condition type {condition}")
        if mode == "any":
            return any(results)
        elif mode == "all":
            return all(results)
        else:
            raise ValueError(f"Unknown wait mode '{mode}', must be 'any' or 'all'")

    async def wait(
        self,
        conditions: list[str] | str,
        mode: Literal["any", "all"] = "any",
        timeout: int | None = None,
    ):
        """Wait for conditions to be met.

        Args:
            conditions: A list of conditions to wait for.
            mode: Match any condition with "any" or all conditions with "all". Defaults to "any".
            timeout: Timeout in seconds.

        Example:
            Wait for a Pod to be ready.

            >>> from kr8s.objects import Pod
            >>> pod = Pod.get("my-pod")
            >>> pod.wait("condition=Ready")

            Wait for a Job to either succeed or fail.

            >>> from kr8s.objects import Job
            >>> job = Job.get("my-jod")
            >>> job.wait(["condition=Complete", "condition=Failed"])

            Wait for a Pod to be initialized and ready to start containers.

            >>> from kr8s.objects import Pod
            >>> pod = Pod.get("my-pod")
            >>> pod.wait(["condition=Initialized", "condition=PodReadyToStartContainers"], mode="all")

        Note:
            As of the current Kubertenetes release when this function was written (1.29) kubectl doesn't support
            multiple conditions. There is a PR to implement this but it hasn't been merged yet
            https://github.com/kubernetes/kubernetes/pull/119205.

            Given that ``for`` is a reserved word anyway we can't exactly match the kubectl API so
            we use ``condition`` in combination with a ``mode`` instead.
        """
        return await self.async_wait(conditions, mode=mode, timeout=timeout)

    async def async_wait(
        self,
        conditions: list[str] | str,
        mode: Literal["any", "all"] = "any",
        timeout: int | float | None = None,
    ):
        if isinstance(conditions, str):
            conditions = [conditions]

        uid = self.metadata.get("uid")
        with anyio.fail_after(timeout):
            try:
                await self.async_refresh()
            except NotFoundError:
                if set(conditions) == {"delete"}:
                    return
            # Fixed before the loop: a refresh after a replacement must not
            # move the wait to the new object.
            uid = uid or self.metadata.get("uid")
            # The API server ends a watch after its request timeout and when
            # it restarts, so refresh and watch again until the conditions
            # hold or the timeout expires.
            while True:
                if await self._test_conditions(conditions, mode=mode, uid=uid):
                    return
                watched = False
                async for event, _ in self.async_watch():
                    watched = True
                    if await self._test_conditions(
                        conditions, mode=mode, event=event, uid=uid
                    ):
                        return
                if not watched:
                    # A watch that ends with no event at all would
                    # otherwise turn this loop into a busy loop.
                    await anyio.sleep(WAIT_REWATCH_DELAY)
                try:
                    await self.async_refresh()
                except NotFoundError:
                    if set(conditions) == {"delete"}:
                        return

    async def annotate(self, annotations: dict | None = None, **kwargs) -> None:
        """Annotate this object in Kubernetes."""
        return await self.async_annotate(annotations=annotations, **kwargs)

    async def async_annotate(self, annotations: dict | None = None, **kwargs) -> None:
        """Annotate this object in Kubernetes."""
        if annotations is None:
            annotations = kwargs
        if not annotations:
            raise ValueError("No annotations provided")
        await self.async_patch({"metadata": {"annotations": annotations}})

    async def label(self, *labels: dict | str, **kwargs) -> None:
        """Add labels to this object in Kubernetes.

        Labels can be passed as a dictionary or as keyword arguments.

        Args:
            labels:
                A dictionary of labels to set or string to remove.
            **kwargs:
                Labels to set.

        Example:
            >>> from kr8s.objects import Deployment
            >>> deployment = Deployment.get("my-deployment")
            >>> # Both of these are equivalent
            >>> deployment.label({"app": "my-app"})
            >>> deployment.label(app="my-app")

            >>> # You can also remove a label by passing it's name with a `-` on the end
            >>> deployment.label("app-")
        """
        return await self.async_label(*labels, **kwargs)

    async def async_label(self, *labels: dict | str, **kwargs) -> None:
        """Add labels to this object in Kubernetes."""
        if labels and all([isinstance(label, str) for label in labels]):
            labels_to_remove = []
            for label in labels:
                assert isinstance(label, str)
                assert label.endswith("-"), "Label must end with - to remove"
                labels_to_remove.append(label[:-1])
            await self.async_remove_label(*labels_to_remove)
        else:
            labels_dict = None
            if not labels:
                labels_dict = kwargs
            if labels and isinstance(labels[0], dict):
                labels_dict = labels[0]
            if not labels_dict:
                raise ValueError("No labels provided")
            await self.async_patch({"metadata": {"labels": labels_dict}})

    async def remove_label(self, *labels: str) -> None:
        """Remove labels from this object in Kubernetes.

        Labels can be passed as a list of strings.

        Args:
            labels: A list of labels to remove.

        Example:
            >>> from kr8s.objects import Deployment
            >>> deployment = Deployment.get("my-deployment")
            >>> deployment.remove_label("app")
        """
        return await self.async_remove_label(*labels)

    async def async_remove_label(self, *labels: str) -> None:
        """Remove labels from this object in Kubernetes."""
        if not labels:
            raise ValueError("No labels provided")

        # A merge patch skips an absent label; a JSON patch remove fails with 422.
        await self.async_patch(
            {"metadata": {"labels": {label: None for label in labels}}}
        )

    def keys(self) -> list:
        """Return the keys of this object."""
        return self.raw.keys()

    def __getitem__(self, key: str) -> Any:
        """Get an item from this object."""
        return self.raw[key]

    def __setitem__(self, key: str, value: Any) -> None:
        """Set an item in this object."""
        self.raw[key] = value

    async def set_owner(self, owner: APIObject) -> None:
        """Set the owner reference of this object.

        See https://kubernetes.io/docs/concepts/overview/working-with-objects/owners-dependents/

        Args:
            owner: The owner object to set a reference to.

        Example:
            >>> from kr8s.objects import Deployment, Pod
            >>> deployment = Deployment.get("my-deployment")
            >>> pod = Pod.get("my-pod")
            >>> pod.set_owner(deployment)
        """
        await self.async_set_owner(owner)

    async def async_set_owner(self, owner: APIObject) -> None:
        """Set the owner of this object."""
        await self.async_patch(
            {
                "metadata": {
                    "ownerReferences": [
                        {
                            "controller": True,
                            "blockOwnerDeletion": True,
                            "apiVersion": owner.version,
                            "kind": owner.kind,
                            "name": owner.name,
                            "uid": owner.metadata.uid,
                        }
                    ],
                }
            }
        )

    async def adopt(self, child: APIObject) -> None:
        """Adopt this object.

        This will set the owner reference of the child object to this object.

        See https://kubernetes.io/docs/concepts/overview/working-with-objects/owners-dependents/

        Args:
            child: The child object to adopt.

        Example:
            >>> from kr8s.objects import Deployment, Pod
            >>> deployment = Deployment.get("my-deployment")
            >>> pod = Pod.get("my-pod")
            >>> deployment.adopt(pod)

        """
        return await self.async_adopt(child)

    async def async_adopt(self, child: APIObject) -> None:
        await child.async_set_owner(self)

    def to_dict(self) -> dict:
        """Return a dictionary representation of this object."""
        return self.raw.to_dict()

    def to_yaml(self) -> str:
        """Return a YAML representation of this object."""
        return yaml.dump(self.to_dict())

    def to_lightkube(self) -> Any:
        """Return a lightkube representation of this object."""
        try:
            from lightkube import codecs
        except ImportError as e:
            raise ImportError("lightkube is not installed") from e
        return codecs.from_dict(self.raw)

    def to_pykube(self, api) -> Any:
        """Return a pykube representation of this object.

        Args:
            api: A pykube API object.

        Example:
            >>> from kr8s.objects import Deployment
            >>> deployment = Deployment.get("my-deployment")
            >>> # Create a pykube API object
            >>> from pykube import HTTPClient
            >>> api = HTTPClient()
            >>> pykube_deployment = deployment.to_pykube(api)

        """
        try:
            import pykube  # type: ignore
        except ImportError as e:
            raise ImportError("pykube is not installed") from e
        try:
            pykube_cls = getattr(pykube.objects, self.kind)
        except AttributeError:
            base = (
                pykube.objects.NamespacedAPIObject
                if self.namespaced
                else pykube.objects.APIObject
            )
            pykube_cls = type(
                self.kind,
                (base,),
                {"version": self.version, "endpoint": self.endpoint, "kind": self.kind},
            )
        return pykube_cls(api, self.raw)

    def pprint(self, use_rich: bool = True, theme: str = "ansi_dark") -> None:
        """Pretty print this object to stdout.

        Prints the object as YAML (using ``rich`` for syntax highlighting if available).

        Args:
            use_rich: Use ``rich`` to pretty print. If ``rich` is not installed this will be ignored.
            theme: The ``pygments`` theme for ``rich`` to use. Defaults to "ansi_dark" to use default terminal colors.

        """
        if use_rich:
            with contextlib.suppress(ImportError):
                from rich import print as rich_print
                from rich.syntax import Syntax

                rich_print(Syntax(code=self.to_yaml(), lexer="yaml", theme=theme))
                return
        print(self.to_yaml())

    @classmethod
    def gen(cls, *args, **kwargs):
        raise NotImplementedError("gen is not implemented for this object")

    @classmethod
    async def async_list(
        cls, api: Api | None = None, **kwargs
    ) -> AsyncGenerator[Self | dict]:
        if api is None:
            if cls._asyncio:
                api = await kr8s.asyncio.api()
            else:
                api = await kr8s.asyncio.api(_asyncio=False)
        async for resource in api.async_get(kind=cls, **kwargs):
            if isinstance(resource, dict) or isinstance(resource, cls):
                yield resource

    # Must be the last method defined due to https://github.com/python/mypy/issues/17517
    @classmethod
    async def list(cls, **kwargs) -> AsyncGenerator[Self | dict]:
        """List objects in Kubernetes.

        Args:
            api: An optional API object to use.
            **kwargs: Keyword arguments to pass to :func:`kr8s.get`.

        Returns:
            A list of objects or dictionaries (if raw=True).
        """
        async for resource in cls.async_list(**kwargs):
            yield resource


class APIObjectSyncMixin(APIObject):
    _asyncio = False

    @classmethod
    def get(  # type: ignore[override]
        cls,
        name: str | None = None,
        namespace: str | None = None,
        api: Api | None = None,
        label_selector: str | dict[str, str] | None = None,
        field_selector: str | dict[str, str] | None = None,
        timeout: int = 2,
        **kwargs,
    ) -> Self:
        return as_sync_func(cls.async_get)(
            name=name,
            namespace=namespace,
            api=api,
            label_selector=label_selector,
            field_selector=field_selector,
            timeout=timeout,
            **kwargs,
        )

    def exists(self, ensure=False) -> bool:  # type: ignore[override]
        return as_sync_func(self.async_exists)(ensure=ensure)

    def create(  # type: ignore[override]
        self,
        *,
        validate: ValidateOption = "ignore",
        dry_run: DryRunOption = "none",
        api: Api | None = None,
    ):
        return as_sync_func(self.async_create)(
            validate=validate, dry_run=dry_run, api=api
        )

    def apply(
        self,
        *,
        server_side: bool = False,
        force_conflicts: bool = False,
        validate: ValidateOption = "strict",
        dry_run: DryRunOption = "none",
        field_manager: str | None = None,
        api: Api | None = None,
    ):
        return as_sync_func(self.async_apply)(
            server_side=server_side,
            force_conflicts=force_conflicts,
            validate=validate,
            dry_run=dry_run,
            field_manager=field_manager,
            api=api,
        )

    def delete(  # type: ignore[override]
        self,
        propagation_policy: str | None = "Background",
        grace_period: int | None = None,
        force: bool = False,
    ) -> None:
        as_sync_func(self.async_delete)(
            propagation_policy=propagation_policy,
            grace_period=grace_period,
            force=force,
        )

    def refresh(self) -> None:  # type: ignore[override]
        return as_sync_func(self.async_refresh)()

    def patch(  # type: ignore[override]
        self,
        patch,
        *,
        validate: ValidateOption = "ignore",
        subresource=None,
        type: Literal["json", "merge", "strategic"] | None = None,
    ) -> None:
        return as_sync_func(self.async_patch)(
            patch, validate=validate, subresource=subresource, type=type
        )

    def replace(self, *, subresource=None) -> None:  # type: ignore[override]
        return as_sync_func(self.async_replace)(subresource=subresource)

    def scale(self, replicas=None) -> None:  # type: ignore[override]
        return as_sync_func(self.async_scale)(replicas=replicas)

    def exec(  # type: ignore[override]
        self,
        command: list[str],
        *,
        container: str | None = None,
        stdin: str | BinaryIO | None = None,
        stdout: BinaryIO | None = None,
        stderr: BinaryIO | None = None,
        check: bool = True,
        capture_output: bool = True,
        timeout: int | None = None,
    ) -> CompletedExec:
        return as_sync_func(self.async_exec)(
            command,
            container=container,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            check=check,
            capture_output=capture_output,
            timeout=timeout,
        )

    def watch(self) -> Generator[tuple[str, Self]]:  # type: ignore[override]
        yield from as_sync_generator(self.async_watch)()

    def events(self) -> list[Event]:  # type: ignore[override]
        return as_sync_func(self.async_events)()

    def wait(  # type: ignore[override]
        self,
        conditions: list[str] | str,
        mode: Literal["any", "all"] = "any",
        timeout: int | float | None = None,
    ) -> None:
        return as_sync_func(self.async_wait)(conditions, mode=mode, timeout=timeout)

    def annotate(self, annotations=None, **kwargs) -> None:  # type: ignore[override]
        return as_sync_func(self.async_annotate)(annotations, **kwargs)

    def label(self, *labels: dict | str, **kwargs) -> None:  # type: ignore[override]
        return as_sync_func(self.async_label)(*labels, **kwargs)

    def remove_label(self, *labels: str) -> None:  # type: ignore[override]
        return as_sync_func(self.async_remove_label)(*labels)

    def set_owner(self, owner) -> None:  # type: ignore[override]
        return as_sync_func(self.async_set_owner)(owner)

    def adopt(self, child) -> None:  # type: ignore[override]
        return as_sync_func(self.async_adopt)(child)

    @classmethod
    def list(cls, **kwargs) -> Generator[Self | dict]:  # type: ignore[override]
        yield from as_sync_generator(cls.async_list)(**kwargs)


## v1 objects


class Binding(APIObject):
    """A Kubernetes Binding."""

    version = "v1"
    endpoint = "bindings"
    kind = "Binding"
    plural = "bindings"
    singular = "binding"
    namespaced = True


class ComponentStatus(APIObject):
    """A Kubernetes ComponentStatus."""

    version = "v1"
    endpoint = "componentstatuses"
    kind = "ComponentStatus"
    plural = "componentstatuses"
    singular = "componentstatus"
    namespaced = False


class ConfigMap(APIObject):
    """A Kubernetes ConfigMap."""

    version = "v1"
    endpoint = "configmaps"
    kind = "ConfigMap"
    plural = "configmaps"
    singular = "configmap"
    namespaced = True

    @property
    def data(self) -> Box:
        """Data of the ConfigMap."""
        return self.raw["data"]

    @data.setter
    def data(self, value: dict) -> None:
        self.raw["data"] = value


class Endpoints(APIObject):
    """A Kubernetes Endpoints."""

    version = "v1"
    endpoint = "endpoints"
    kind = "Endpoints"
    plural = "endpoints"
    singular = "endpoint"
    namespaced = True


def _event_time(event: APIObject) -> datetime.datetime:
    """When an Event last happened, as ``kubectl describe`` sorts them."""
    raw = event.raw
    stamp = (
        (raw.get("series") or {}).get("lastObservedTime")
        or raw.get("lastTimestamp")
        or raw.get("eventTime")
        or raw.get("firstTimestamp")
        or raw["metadata"]["creationTimestamp"]
    )
    # fromisoformat() reads a trailing "Z" only from Python 3.11.
    return datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))


class Event(APIObject):
    """A Kubernetes Event."""

    version = "v1"
    endpoint = "events"
    kind = "Event"
    plural = "events"
    singular = "event"
    namespaced = True


class LimitRange(APIObject):
    """A Kubernetes LimitRange."""

    version = "v1"
    endpoint = "limitranges"
    kind = "LimitRange"
    plural = "limitranges"
    singular = "limitrange"
    namespaced = True


class Namespace(APIObject):
    """A Kubernetes Namespace."""

    version = "v1"
    endpoint = "namespaces"
    kind = "Namespace"
    plural = "namespaces"
    singular = "namespace"
    namespaced = False


def _edit_taints(
    taints: list[dict],
    key: str,
    value: str | None,
    effect: str,
    overwrite: bool,
) -> list[dict]:
    """Return ``taints`` with one taint added or removed, as ``kubectl taint``."""
    if effect.endswith("-"):
        effect = effect[:-1]
        kept = [
            t for t in taints if not (t["key"] == key and effect in ("", t["effect"]))
        ]
        if len(kept) == len(taints):
            raise TaintNotFoundError(
                f"Unable to find taint with key: {key}"
                + (f" and effect: {effect}" if effect else "")
            )
        return kept
    taint = {"key": key, "effect": effect}
    if value is not None:
        taint["value"] = value
    others = [t for t in taints if not (t["key"] == key and t["effect"] == effect)]
    if len(others) < len(taints) and not overwrite:
        raise ValueError(
            f"Node already has a taint with key {key} and effect {effect}, "
            "and overwrite is False"
        )
    return others + [taint]


def _drain_evicts(pod: APIObject) -> bool:
    """Whether ``Node.drain`` evicts this Pod."""
    if "kubernetes.io/config.mirror" in pod.metadata.get("annotations", {}):
        return False
    return not any(
        owner.get("controller") and owner["kind"] == "DaemonSet"
        for owner in pod.metadata.get("ownerReferences", [])
    )


def _drain_refuses(
    pod: APIObject, force: bool, delete_emptydir_data: bool
) -> str | None:
    """Why ``Node.drain`` refuses to evict this Pod, or ``None``."""
    if pod.raw.get("status", {}).get("phase") in ("Succeeded", "Failed"):
        return None
    owners = pod.metadata.get("ownerReferences", [])
    if not force and not any(owner.get("controller") for owner in owners):
        return "declares no controller (use force=True)"
    volumes = pod.raw.get("spec", {}).get("volumes", [])
    if not delete_emptydir_data and any("emptyDir" in v for v in volumes):
        return "has emptyDir data (use delete_emptydir_data=True)"
    return None


def _status_causes(error: ServerError) -> list:
    status: dict = error.status if isinstance(error.status, dict) else {}
    return status.get("details", {}).get("causes", [])


def _namespace_terminating(error: ServerError) -> bool:
    if not (error.response is not None and error.response.status_code == 403):
        return False
    causes = _status_causes(error)
    return any(cause.get("type") == "NamespaceTerminating" for cause in causes)


async def _evict_until_gone(
    pod: Pod,
    grace_period: int | None,
    on_eviction: Callable[[str | None], None] | None = None,
) -> None:
    uid = pod.metadata.get("uid")
    while True:
        try:
            await pod.async_evict(grace_period=grace_period)
            if on_eviction is not None:
                on_eviction(None)
            break
        except NotFoundError:
            return
        except ServerError as e:
            status = e.response.status_code if e.response is not None else None
            if status == 409:
                # The uid precondition failed: the Pod is gone, and another
                # Pod has its name.
                return
            refused = status == 429
            if _namespace_terminating(e):
                # An eviction in a namespace that is being deleted fails
                # until the namespace controller deletes the Pod.
                if pod.metadata.get("deletionTimestamp"):
                    break
            elif not refused:
                raise
            if on_eviction is not None:
                # The message is generic. Its causes name the budget.
                causes = _status_causes(e)
                on_eviction(" ".join([str(e), *(c.get("message", "") for c in causes)]))
            await anyio.sleep(EVICTION_RETRY_SECONDS)
    # A controller can create a Pod with the same name at once, as a
    # StatefulSet does, so the Pod is gone when its uid is.
    while True:
        try:
            await pod.async_refresh()
        except NotFoundError:
            return
        if pod.metadata.get("uid") != uid:
            return
        await anyio.sleep(DRAIN_POLL_SECONDS)


class Node(APIObject):
    """A Kubernetes Node."""

    version = "v1"
    endpoint = "nodes"
    kind = "Node"
    plural = "nodes"
    singular = "node"
    namespaced = False

    @property
    def unschedulable(self):
        if "unschedulable" in self.raw["spec"]:
            return self.raw["spec"]["unschedulable"]
        return False

    async def cordon(self) -> None:
        """Cordon the node.

        This will mark the node as unschedulable.
        """
        return await self.async_cordon()

    async def async_cordon(self) -> None:
        await self.async_patch({"spec": {"unschedulable": True}})

    async def uncordon(self) -> None:
        """Uncordon the node.

        This will mark the node as schedulable.
        """
        return await self.async_uncordon()

    async def async_uncordon(self) -> None:
        await self.async_patch({"spec": {"unschedulable": False}})

    async def taint(
        self,
        key: str,
        value: str | None = None,
        *,
        effect: str,
        overwrite: bool = False,
    ) -> None:
        """Add or remove a taint on the node, as ``kubectl taint`` does.

        Args:
            key: The taint key.
            value: The taint value. A taint does not need one.
            effect: The taint effect, such as ``"NoSchedule"``. A trailing
                ``-`` removes the taint with this key and effect instead,
                and ``"-"`` alone removes every taint with this key.
            overwrite: Replace the value of a taint with the same key and
                effect, instead of raising ``ValueError``.

        Raises:
            ValueError: If the node already has a taint with this key and
                effect, and ``overwrite`` is ``False``.
            TaintNotFoundError: If no taint matches the one to remove. It is
                a subclass of ``NotFoundError``.
            NotFoundError: If the node does not exist.

        Example:
            >>> node.taint("dedicated", "gpu", effect="NoSchedule")
            >>> node.taint("dedicated", effect="NoSchedule-")
        """
        return await self.async_taint(key, value, effect=effect, overwrite=overwrite)

    async def async_taint(
        self,
        key: str,
        value: str | None = None,
        *,
        effect: str,
        overwrite: bool = False,
    ) -> None:
        # The node lifecycle controller also writes the taints, so the patch
        # carries the resourceVersion it was computed from, and a conflict
        # makes us read the taints again.
        for attempt in range(TAINT_ATTEMPTS):
            await self.async_refresh()
            taints = _edit_taints(
                [dict(t) for t in self.taints], key, value, effect, overwrite
            )
            try:
                await self.async_patch(
                    {
                        "metadata": {"resourceVersion": self.metadata.resourceVersion},
                        "spec": {"taints": taints},
                    }
                )
                return
            except ServerError as e:
                conflict = e.response is not None and e.response.status_code == 409
                if not conflict or attempt == TAINT_ATTEMPTS - 1:
                    raise

    def _event_uids(self) -> list[str | None]:
        # The node controller records Node Events with the node's uid, and
        # the kubelet with the node's name, as kubectl describe node knows.
        return [self.metadata.get("uid"), self.name]

    async def drain(
        self,
        timeout: int | float | None = None,
        grace_period: int | None = None,
        *,
        force: bool = False,
        delete_emptydir_data: bool = False,
    ) -> None:
        """Cordon the node and evict its Pods, as ``kubectl drain`` does.

        DaemonSet Pods and static (mirror) Pods stay, as with ``kubectl
        drain --ignore-daemonsets``: evicting them achieves nothing. An
        eviction that a PodDisruptionBudget forbids is tried again every
        5 seconds. ``drain()`` returns when every evicted Pod is gone.

        Args:
            timeout: Seconds to wait before raising ``TimeoutError``.
                ``None`` waits with no limit.
            grace_period: Seconds each Pod has to stop. ``None`` uses each
                Pod's own ``terminationGracePeriodSeconds``.
            force: Also evict Pods that no controller manages, and so no
                controller recreates, as ``kubectl drain --force``.
            delete_emptydir_data: Also evict Pods with ``emptyDir`` volumes,
                whose data is lost, as ``kubectl drain --delete-emptydir-data``.

        Raises:
            ValueError: If a Pod needs ``force`` or ``delete_emptydir_data``.
                No Pod is evicted then, and the node stays cordoned, as
                with ``kubectl drain``.
            ServerError, APITimeoutError, httpx.HTTPError: If an eviction
                fails. The other evictions finish first, then the first
                failure is raised.
            TimeoutError: If the timeout expires. The message names each Pod
                that is left, why its last eviction was refused, and the
                Pods whose eviction failed. The first failure, if any, is
                its ``__cause__``.
        """
        return await self.async_drain(
            timeout=timeout,
            grace_period=grace_period,
            force=force,
            delete_emptydir_data=delete_emptydir_data,
        )

    async def async_drain(
        self,
        timeout: int | float | None = None,
        grace_period: int | None = None,
        *,
        force: bool = False,
        delete_emptydir_data: bool = False,
    ) -> None:
        await self.async_cordon()
        assert self.api
        # The Pods not gone yet, by "namespace/name", and what their last
        # eviction got.
        left: dict[str, str | None] = {}
        errors: list[Exception] = []
        listed = False
        with anyio.move_on_after(timeout) as scope:
            pods = [
                cast(Pod, pod)
                async for pod in self.api.async_get(
                    Pod,
                    namespace=kr8s.ALL,
                    field_selector={"spec.nodeName": self.name},
                )
                if _drain_evicts(pod)
            ]
            listed = True
            refused = [
                f"{pod.namespace}/{pod.name} {reason}"
                for pod in pods
                if (reason := _drain_refuses(pod, force, delete_emptydir_data))
            ]
            if refused:
                raise ValueError(
                    f"Cannot drain node {self.name}: " + "; ".join(refused)
                )

            async def evict(pod: Pod) -> None:
                key = f"{pod.namespace}/{pod.name}"
                left[key] = None

                def on_eviction(reason: str | None) -> None:
                    left[key] = reason or "evicted, waiting for it to go"

                try:
                    await _evict_until_gone(pod, grace_period, on_eviction)
                # Cancellation is not an Exception, so a Pod that the
                # timeout cuts off stays in left.
                except Exception as e:
                    errors.append(e)
                    left[key] = f"{type(e).__name__}: {e}"
                else:
                    del left[key]

            async with anyio.create_task_group() as tg:
                for pod in pods:
                    tg.start_soon(evict, pod)
            if errors:
                raise errors[0]
        if scope.cancelled_caught:
            if not listed:
                raise TimeoutError(
                    f"Timed out draining node {self.name} before its Pods were listed"
                )
            raise TimeoutError(
                f"Timed out draining node {self.name}. Pods left: "
                + ", ".join(
                    f"{key} ({reason})" if reason else key
                    for key, reason in left.items()
                )
            ) from (errors[0] if errors else None)

    @property
    def taints(self) -> Box:
        """Labels of the Kubernetes resource."""
        try:
            return self.raw["spec"]["taints"]
        except KeyError:
            return Box({})


class PersistentVolumeClaim(APIObject):
    """A Kubernetes PersistentVolumeClaim."""

    version = "v1"
    endpoint = "persistentvolumeclaims"
    kind = "PersistentVolumeClaim"
    plural = "persistentvolumeclaims"
    singular = "persistentvolumeclaim"
    namespaced = True


class PersistentVolume(APIObject):
    """A Kubernetes PersistentVolume."""

    version = "v1"
    endpoint = "persistentvolumes"
    kind = "PersistentVolume"
    plural = "persistentvolumes"
    singular = "persistentvolume"
    namespaced = False


class Pod(APIObject):
    """A Kubernetes Pod."""

    version = "v1"
    endpoint = "pods"
    kind = "Pod"
    plural = "pods"
    singular = "pod"
    namespaced = True

    def _event_uids(self) -> list[str | None]:
        # The kubelet records the Events of a static Pod with the uid of the
        # static Pod, which the mirror Pod holds in this annotation.
        mirror_uid = self.annotations.get("kubernetes.io/config.mirror")
        return [mirror_uid] if mirror_uid else super()._event_uids()

    async def evict(self, grace_period: int | None = None) -> None:
        """Evict this Pod, as ``kubectl drain`` does for each Pod.

        An eviction deletes the Pod only if no PodDisruptionBudget forbids it.
        It names the Pod's uid when kr8s knows it, so a new Pod that has
        taken the name stays.

        Args:
            grace_period: Seconds the Pod has to stop. ``None`` uses the
                Pod's own ``terminationGracePeriodSeconds``.

        Raises:
            ServerError: With status 429 if a PodDisruptionBudget forbids
                the eviction now. Try again later. With status 409 if the
                Pod is gone and another Pod has its name.
            NotFoundError: If the Pod does not exist.
        """
        return await self.async_evict(grace_period=grace_period)

    async def async_evict(self, grace_period: int | None = None) -> None:
        eviction: dict[str, Any] = {
            "apiVersion": "policy/v1",
            "kind": "Eviction",
            "metadata": {"name": self.name, "namespace": self.namespace},
        }
        delete_options: dict[str, Any] = {}
        if grace_period is not None:
            delete_options["gracePeriodSeconds"] = grace_period
        if uid := self.metadata.get("uid"):
            delete_options["preconditions"] = {"uid": uid}
        if delete_options:
            eviction["deleteOptions"] = delete_options
        try:
            assert self.api
            async with self.api.call_api(
                "POST",
                version=self.version,
                url=f"{self.endpoint}/{self.name}/eviction",
                namespace=self.namespace,
                content=json.dumps(eviction),
            ):
                pass
        except ServerError as e:
            if e.response and e.response.status_code == 404:
                raise NotFoundError(
                    f"Object {self.name} does not exist in {self.namespace}"
                ) from e
            raise

    async def async_ready(self) -> bool:
        """Check if the pod is ready."""
        await self.async_refresh()
        conditions = list_dict_unpack(
            self.status.get("conditions", []),
            key="type",
            value="status",
        )
        return (
            "Ready" in conditions
            and "ContainersReady" in conditions
            and conditions.get("Ready", "False") == "True"
            and conditions.get("ContainersReady", "False") == "True"
        )

    async def ready(self) -> bool:
        """Check if the pod is ready."""
        return await self.async_ready()

    def _default_container(self) -> str:
        """Name of the container to use when the caller names none.

        Like kubectl, this is the container named by the
        ``kubectl.kubernetes.io/default-container`` annotation, or else the
        first container in the Pod.
        """
        return (
            self.annotations.get("kubectl.kubernetes.io/default-container")
            or self.spec.containers[0].name
        )

    async def logs(
        self,
        container=None,
        pretty=None,
        previous=False,
        since_seconds=None,
        since_time=None,
        timestamps=False,
        tail_lines=None,
        limit_bytes=None,
        follow=False,
        timeout=3600,
    ) -> AsyncGenerator[str]:
        async for line in self.async_logs(
            container=container,
            pretty=pretty,
            previous=previous,
            since_seconds=since_seconds,
            since_time=since_time,
            timestamps=timestamps,
            tail_lines=tail_lines,
            limit_bytes=limit_bytes,
            follow=follow,
            timeout=timeout,
        ):
            yield line

    async def async_logs(
        self,
        container=None,
        pretty=None,
        previous=False,
        since_seconds=None,
        since_time=None,
        timestamps=False,
        tail_lines=None,
        limit_bytes=None,
        follow=False,
        timeout=3600,
    ) -> AsyncGenerator[str]:
        """Streams logs from a Pod.

        Args:
            container:
                The container to get logs from. Defaults to the container named by the
                ``kubectl.kubernetes.io/default-container`` annotation, or else the
                first container in the Pod.
            pretty:
                If True, return pretty logs. Defaults to False.
            previous:
                If True, return previous terminated container logs. Defaults to False.
            since_seconds:
                If set, return logs since this many seconds ago.
            since_time:
                If set, return logs since this time.
            timestamps:
                If True, prepend each log line with a timestamp. Defaults to False.
            tail_lines:
                If set, return this many lines from the end of the logs.
            limit_bytes:
                If set, return this many bytes from the end of the logs.
            follow:
                If True, follow the logs until the timeout is reached. Defaults to False.
            timeout:
                When following, stop after this many seconds in total and end the generator without an error.
                Set to None to follow until the Pod stops.

        Returns:
            An async generator yielding log lines.


        Example:
            >>> from kr8s.objects import Pod
            >>> pod = Pod.get("my-pod")
            >>> for line in pod.logs():
            ...     print(line)

            We can also follow logs as they are generated, the generator will yield a new log line as
            it is generated by the Pod. This blocks indefinitely so we can set a timeout to break
            after some period of time, the default is ``3600`` (1hr) but can be set to ``None`` to
            disable the timeout.

            >>> from kr8s.objects import Pod
            >>> pod = Pod.get("my-pod", namespace="ns")
            >>> for line in pod.logs(follow=True, timeout=60):
            ...     # Will continue streaming logs until 60 seconds or the Pod is terminated
            ...     print(line)

        """
        params: dict[Any, Any] = {}
        if follow:
            params["follow"] = "true"
        if container is None:
            if "spec" not in self.raw:
                await self.async_refresh()
            container = self._default_container()
            names = [
                c.name
                for key in ("containers", "initContainers", "ephemeralContainers")
                for c in self.spec.get(key, [])
            ]
            if container not in names:
                warnings.warn(
                    f"Default container {container} not found in Pod {self.name}",
                    UserWarning,
                    stacklevel=3,
                )
                container = self.spec.containers[0].name
        if container is not None:
            params["container"] = container
        if pretty is not None:
            params["pretty"] = pretty
        if previous:
            params["previous"] = "true"
        if since_seconds is not None and since_time is None:
            params["sinceSeconds"] = int(since_seconds)
        elif since_time is not None and since_seconds is None:
            params["sinceTime"] = since_time
        if timestamps:
            params["timestamps"] = "true"
        if tail_lines is not None:
            params["tailLines"] = int(tail_lines)
        if limit_bytes is not None:
            params["limitBytes"] = int(limit_bytes)

        deadline = float("inf")
        if follow and timeout is not None:
            deadline = anyio.current_time() + timeout
        assert self.api
        async with self.api.call_api(
            "GET",
            version=self.version,
            url=f"{self.endpoint}/{self.name}/log",
            namespace=self.namespace,
            params=params,
            stream=True,
            timeout=timeout,
        ) as resp:
            lines = resp.aiter_lines()
            while True:
                # The cancel scope must not span the yield, because the sync
                # wrapper runs each step of this generator in a new task.
                with anyio.CancelScope(deadline=deadline) as scope:
                    try:
                        line = await lines.__anext__()
                    except StopAsyncIteration:
                        return
                if scope.cancelled_caught:
                    return
                yield line

    def portforward(
        self,
        remote_port: int,
        local_port: LocalPortType = "match",
        address: list[str] | str = "127.0.0.1",
    ) -> AsyncPortForward:
        """Port forward a pod.

        Returns an instance of :class:`kr8s.portforward.PortForward` for this Pod.

        Args:
            remote_port:
                The port on the Pod to forward to.
            local_port:
                The local port to listen on. Defaults to ``"match"``, which will match the ``remote_port``.
                Set to ``"auto"`` or ``None`` to let the operating system pick a free port.
                Set to an ``int`` to specify a specific port.
            address:
                List of addresses or address to listen on. Defaults to ["127.0.0.1"], will listen only on 127.0.0.1.

        Example:
            This can be used as a an async context manager or with explicit start/stop methods.

            Context manager:

            >>> async with pod.portforward(8888) as port:
            ...     print(f"Forwarding to port {port}")
            ...     # Do something with port 8888


            Explict start/stop:

            >>> pf = pod.portforward(8888)
            >>> await pf.start()
            >>> print(f"Forwarding to port {pf.local_port}")
            >>> # Do something with port 8888
            >>> await pf.stop()

            Explict bind address:

            >>> async with pod.PortForward(8888, address=["127.0.0.1", "10.20.0.1"]) as port:
            ...     print(f"Forwarding to port {port}")
            ...     # Do something with port 8888 on the Pod, port will be bind to 127.0.0.1 and 10.20.0.1

        """
        if isinstance(address, str):
            address = [address]
        if self._asyncio:
            return AsyncPortForward(self, remote_port, local_port, address)
        return SyncPortForward(self, remote_port, local_port, address)

    async def async_exec(
        self,
        command: list[str],
        *,
        container: str | None = None,
        stdin: str | BinaryIO | None = None,
        stdout: BinaryIO | None = None,
        stderr: BinaryIO | None = None,
        check: bool = True,
        capture_output: bool = True,
        timeout: int | None = None,
    ) -> CompletedExec:
        with anyio.fail_after(timeout):
            while True:
                await self.async_refresh()
                phase = self.status.get("phase")
                if phase in ("Succeeded", "Failed"):
                    raise ExecError(
                        "cannot exec into a container in a completed pod; "
                        f"current phase is {phase}"
                    )
                if phase == "Running":
                    break
                await anyio.sleep(0.1)

        ex = Exec(
            self,
            command,
            container=container or self._default_container(),
            stdout=stdout,
            stderr=stderr,
            stdin=stdin,
            check=check,
            capture_output=capture_output,
            timeout=timeout,
        )
        async with ex.run() as process:
            await process.wait()
            return process.as_completed()

    async def exec(
        self,
        command: list[str],
        *,
        container: str | None = None,
        stdin: str | BinaryIO | None = None,
        stdout: BinaryIO | None = None,
        stderr: BinaryIO | None = None,
        check: bool = True,
        capture_output: bool = True,
        timeout: int | None = None,
    ) -> CompletedExec:
        """Run a command in a container and wait until it completes.

        Behaves like :func:`subprocess.run`.

        Args:
            command:
                Command to execute.
            container:
                Container to execute the command in. Defaults to the container named by
                the ``kubectl.kubernetes.io/default-container`` annotation, or else the
                first container in the Pod.
            stdin:
                If set, read stdin to the container.
            stdout:
                If set, write stdout to the provided writable stream object.
            stderr:
                If set, write stderr to the provided writable stream object.
            check:
                If True, raise an exception if the command fails.
            capture_output:
                If True, store stdout and stderr from the container in an attribute.
            timeout:
                If set, the most seconds to wait for the Pod to reach phase
                Running, and the most seconds to wait for each message from
                the container.

        Returns:
            A :class:`kr8s._exec.CompletedExec` object.

        Raises:
            ExecError: If the Pod has completed, or if ``check`` is True and the
                command fails.
            TimeoutError: If the Pod does not start running within ``timeout``.

        Example:
            >>> from kr8s.objects import Pod
            >>> pod = Pod.get("my-pod")
            >>> ex = await pod.exec(["ls", "-l"])
            >>> print(ex.stdout)
            >>> print(ex.stderr)
        """
        return await self.async_exec(
            command,
            container=container,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            check=check,
            capture_output=capture_output,
            timeout=timeout,
        )

    @classmethod
    def gen(
        cls,
        *,
        name=None,
        generate_name=None,
        image=None,
        namespace=None,
        annotations=None,
        command=None,
        env=None,
        resources=None,
        image_pull_policy=None,
        labels=None,
        ports=None,
        restart="Always",
    ):
        """Generate a pod definition.

        Args:
            name (str): The name of the pod.
            generate_name (str): Template for generating the name of the pod.
            namespace (str): The namespace of the pod.
            image (str): The image to use.
            annotations (dict): Annotations to add to the pod.
            command (list): Command to run in the container.
            env (dict): Environment variables to set in the container.
            resources (dict): Resources to set in the container.
            image_pull_policy (str): Image pull policy to use.
            labels (dict): Labels to add to the pod.
            ports (list|int): Ports to expose.
            restart (str): Restart policy to use.

        Returns:
            A :class:`kr8s.objects.Pod` object.

        Example:
            >>> from kr8s.objects import Pod
            >>> pod = Pod.gen(name="my-pod", image="my-image")
            >>> pod.create()

            Create an nginx Pod that exposes port 80.
            >>> from kr8s.objects import Pod
            >>> pod = Pod.gen(name="nginx", image="nginx:latest", ports=[80])
            >>> pod.create()

            Create an wordpress Pod that exposes port 80.
            >>> from kr8s.objects import Pod
            >>> pod = Pod.gen(name="wordpress", image="wordpress:latest", ports=[{"containerPort": 80}])
            >>> pod.create()

            Create a Pod that requires a GPU
            >>> from kr8s.objects import Pod
            >>> pod = Pod.gen(name="cuda-vectoradd",
            ...               image="nvidia/samples:vectoradd-cuda11.6.0-ubuntu18.04",
            ...               resources={"limits": {"nvidia.com/gpu": 1}})
        """
        if not image:
            raise ValueError("Image must be specified")
        if not name and not generate_name:
            raise ValueError("Name or generate_name must be specified")
        if ports:
            if isinstance(ports, int):
                ports = [ports]
            # Convert any integer ports to valid v1.ContainerPort format
            ports = [
                {"containerPort": port} if isinstance(port, int) else port
                for port in ports
            ]

        return cls(
            xdict(
                apiVersion="v1",
                kind="Pod",
                metadata=xdict(
                    name=name,
                    generateName=generate_name,
                    namespace=namespace,
                    annotations=annotations,
                    labels=labels,
                ),
                spec=xdict(
                    containers=[
                        xdict(
                            name=name if name else "container",
                            image=image,
                            command=command,
                            env=env,
                            resources=resources,
                            imagePullPolicy=image_pull_policy,
                            ports=ports,
                        )
                    ],
                    restartPolicy=restart,
                ),
            )
        )

    async def tolerate(
        self,
        key: str,
        *,
        operator: str,
        effect: str,
        value: str | None = None,
        toleration_seconds: int | None = None,
    ):
        """Add a toleration to the Pod.

        Args:
            key (str): Key of the taint to tolerate.
            operator (str): Toleration operator.
            effect (str): Specifies the effect of the taint to tolerate.
            value (str): Value of taint to tolerate.
            toleration_seconds (str): Toleration seconds.
        """
        return await self.async_tolerate(
            key,
            operator=operator,
            effect=effect,
            value=value,
            toleration_seconds=toleration_seconds,
        )

    async def async_tolerate(
        self,
        key: str,
        *,
        operator: str,
        effect: str,
        value: str | None = None,
        toleration_seconds: int | None = None,
    ):
        new_toleration: dict = {"key": key, "operator": operator, "effect": effect}
        if value is not None:
            new_toleration["value"] = value

        if toleration_seconds is not None:
            new_toleration["tolerationSeconds"] = toleration_seconds

        self.tolerations.append(new_toleration)

        await self.async_patch({"spec": {"tolerations": self.tolerations}})

    @property
    def tolerations(self) -> Box:
        """Tolerations for Pod."""
        try:
            return self.raw["spec"]["tolerations"]
        except KeyError:
            return Box([])


class PodTemplate(APIObject):
    """A Kubernetes PodTemplate."""

    version = "v1"
    endpoint = "podtemplates"
    kind = "PodTemplate"
    plural = "podtemplates"
    singular = "podtemplate"
    namespaced = True


class ReplicationController(APIObject):
    """A Kubernetes ReplicationController."""

    version = "v1"
    endpoint = "replicationcontrollers"
    kind = "ReplicationController"
    plural = "replicationcontrollers"
    singular = "replicationcontroller"
    namespaced = True
    scalable = True

    async def ready(self):
        """Check if the deployment is ready."""
        return await self.async_ready()

    async def async_ready(self):
        await self.async_refresh()
        return (
            self.raw["status"].get("observedGeneration", 0)
            >= self.raw["metadata"]["generation"]
            and self.raw["status"].get("readyReplicas", 0) == self.replicas
        )


class ResourceQuota(APIObject):
    """A Kubernetes ResourceQuota."""

    version = "v1"
    endpoint = "resourcequotas"
    kind = "ResourceQuota"
    plural = "resourcequotas"
    singular = "resourcequota"
    namespaced = True


class Secret(APIObject):
    """A Kubernetes Secret."""

    version = "v1"
    endpoint = "secrets"
    kind = "Secret"
    plural = "secrets"
    singular = "secret"
    namespaced = True

    @property
    def data(self) -> Box:
        """Data of the Secret."""
        return self.raw["data"]

    @data.setter
    def data(self, value: dict) -> None:
        self.raw["data"] = value


class ServiceAccount(APIObject):
    """A Kubernetes ServiceAccount."""

    version = "v1"
    endpoint = "serviceaccounts"
    kind = "ServiceAccount"
    plural = "serviceaccounts"
    singular = "serviceaccount"
    namespaced = True


class Service(APIObject):
    """A Kubernetes Service."""

    version = "v1"
    endpoint = "services"
    kind = "Service"
    plural = "services"
    singular = "service"
    namespaced = True

    async def proxy_http_request(
        self, method: str, path: str, port: int | None = None, **kwargs: Any
    ) -> httpx.Response:
        """Issue a HTTP request with specific HTTP method to proxy of a Service.

        Args:
            method: HTTP method to use.
            path: Path to proxy.
            port: Port to proxy to. If not specified, the first port in the
                Service's spec will be used.
            **kwargs: Additional keyword arguments to pass to the API call.
        """
        return await self.async_proxy_http_request(method, path, port, **kwargs)

    async def async_proxy_http_request(
        self, method: str, path: str, port: int | None = None, **kwargs: Any
    ) -> httpx.Response:
        if port is None:
            port = self.raw["spec"]["ports"][0]["port"]
        assert self.api
        async with self.api.call_api(
            method,
            version=self.version,
            url=f"{self.endpoint}/{self.name}:{port}/proxy/{path}",
            namespace=self.namespace,
            **kwargs,
        ) as response:
            return response

    async def proxy_http_get(
        self, path: str, port: int | None = None, **kwargs
    ) -> httpx.Response:
        return await self.async_proxy_http_request("GET", path, port, **kwargs)

    async def proxy_http_post(
        self, path: str, port: int | None = None, **kwargs
    ) -> None:
        await self.async_proxy_http_request("POST", path, port, **kwargs)

    async def proxy_http_put(
        self, path: str, port: int | None = None, **kwargs
    ) -> httpx.Response:
        return await self.async_proxy_http_request("PUT", path, port, **kwargs)

    async def proxy_http_delete(
        self, path: str, port: int | None = None, **kwargs
    ) -> httpx.Response:
        return await self.async_proxy_http_request("DELETE", path, port, **kwargs)

    async def ready_pods(self) -> list[Pod]:
        """Return a list of ready Pods for this Service."""
        return await self.async_ready_pods()

    async def async_ready_pods(self) -> list[Pod]:
        """Return a list of ready Pods for this Service."""
        assert self.api
        pods = [
            pod
            async for pod in self.api.async_get(
                "pods",
                label_selector=dict_to_selector(self.spec["selector"]),
                namespace=self.namespace,
            )
        ]
        if isinstance(pods, Pod):
            pods = [pods]
        elif isinstance(pods, list) and all(isinstance(pod, Pod) for pod in pods):
            # The all(isinstance(...) for ...) check doesn't seem to narrow the type
            # correctly in pyright so we need to explicitly use cast
            pods = cast(list[Pod], pods)
        else:
            raise TypeError(f"Unexpected type {type(pods)} returned from API")
        return [pod for pod in pods if await pod.async_ready()]

    async def ready(self) -> bool:
        """Check if the service is ready."""
        return await self.async_ready()

    async def async_ready(self) -> bool:
        await self.async_refresh()

        # If the service is of type LoadBalancer, check if it has endpoints
        if (
            self.spec.type == "LoadBalancer"
            and len(self.status.loadBalancer.ingress or []) == 0
        ):
            return False

        # Check there is at least one Pod in service
        pods = await self.async_ready_pods()
        return len(pods) > 0

    def portforward(
        self,
        remote_port: int,
        local_port: LocalPortType = "match",
        address: str | list[str] = "127.0.0.1",
        *,
        map_service_port: bool = False,
    ) -> AsyncPortForward:
        """Port forward a service.

        Returns an instance of :class:`kr8s.portforward.PortForward` for this Service.

        Args:
            remote_port:
                The port on the Pod to forward to, or the port of the Service if ``map_service_port`` is ``True``.
            local_port:
                The local port to listen on. Defaults to ``"match"``, which will match the ``remote_port``.
                Set to ``"auto"`` or ``None`` to let the operating system pick a free port.
                Set to an ``int`` to specify a specific port.
            address:
                List of addresses or address to listen on. Defaults to ["127.0.0.1"], will listen only on 127.0.0.1.
            map_service_port:
                If ``True``, map ``remote_port`` from a port of the Service to its ``targetPort``
                on the selected Pod, like ``kubectl port-forward svc/...``. Named target ports
                are looked up in the Pod. Raises ``ValueError`` if the Service does not have this port.
                Defaults to ``False``.

        Example:
            This can be used as a an async context manager or with explicit start/stop methods.

            Context manager:

            >>> async with service.portforward(8888) as port:
            ...     print(f"Forwarding to port {port}")
            ...     # Do something with port 8888


            Explict start/stop:

            >>> pf = service.portforward(8888)
            >>> await pf.start()
            >>> print(f"Forwarding to port {pf.local_port}")
            >>> # Do something with port 8888
            >>> await pf.stop()

            Forward to the ``targetPort`` of Service port 80:

            >>> async with service.portforward(80, map_service_port=True) as port:
            ...     print(f"Forwarding to port {port}")

        """
        if isinstance(address, str):
            address = [address]
        if self._asyncio:
            return AsyncPortForward(
                self,
                remote_port,
                local_port,
                address,
                map_service_port=map_service_port,
            )
        return SyncPortForward(
            self, remote_port, local_port, address, map_service_port=map_service_port
        )


## apps/v1 objects


class ControllerRevision(APIObject):
    """A Kubernetes ControllerRevision."""

    version = "apps/v1"
    endpoint = "controllerrevisions"
    kind = "ControllerRevision"
    plural = "controllerrevisions"
    singular = "controllerrevision"
    namespaced = True


class _RolloutMixin(APIObject):
    """Rollout status and restart, as ``kubectl rollout`` has them."""

    # Each workload kind defines its own rule, as kubectl's status viewers do.
    _rollout_done: Callable[[], bool]

    async def rolled_out(self) -> bool:
        """Check if the latest rollout has finished, as ``kubectl rollout status``.

        Every replica runs the current Pod template and is available, and the
        controller has seen the latest spec.

        Raises:
            ValueError: If the update strategy is not ``RollingUpdate``, which
                ``kubectl rollout status`` refuses too.
            ProgressDeadlineExceededError: If a Deployment exceeded its
                progress deadline.
        """
        return await self.async_rolled_out()

    async def async_rolled_out(self) -> bool:
        await self.async_refresh()
        return self._rollout_done()

    async def wait_rolled_out(self, timeout: int | float | None = None) -> None:
        """Wait for the latest rollout to finish, as ``kubectl rollout status``.

        Args:
            timeout: Seconds to wait before raising ``TimeoutError``.
                ``None`` waits with no limit.

        Raises:
            ValueError: If the update strategy is not ``RollingUpdate``.
            TimeoutError: If the timeout expires.
            ProgressDeadlineExceededError: If a Deployment exceeded its
                progress deadline. It is a subclass of ``TimeoutError``.
        """
        return await self.async_wait_rolled_out(timeout=timeout)

    async def async_wait_rolled_out(self, timeout: int | float | None = None) -> None:
        with anyio.fail_after(timeout):
            # The API server ends a watch after its request timeout, so
            # refresh and watch again until the rollout is done.
            while True:
                if await self.async_rolled_out():
                    return
                watched = False
                async for _ in self.async_watch():
                    watched = True
                    if self._rollout_done():
                        return
                if not watched:
                    # A watch that ends with no event at all would
                    # otherwise turn this loop into a busy loop.
                    await anyio.sleep(ROLLOUT_REWATCH_DELAY)

    async def restart(self) -> None:
        """Restart every Pod, as ``kubectl rollout restart`` does.

        This sets the ``kubectl.kubernetes.io/restartedAt`` annotation on
        the Pod template, which starts a new rollout.

        Raises:
            ValueError: If the Deployment is paused, which
                ``kubectl rollout restart`` refuses too.
        """
        return await self.async_restart()

    async def async_restart(self) -> None:
        await self.async_refresh()
        if self.raw["spec"].get("paused"):
            raise ValueError(
                f"Cannot restart paused {self.kind} {self.name}, resume it first"
            )
        now = datetime.datetime.now(datetime.timezone.utc)
        await self.async_patch(
            {
                "spec": {
                    "template": {
                        "metadata": {
                            "annotations": {
                                "kubectl.kubernetes.io/restartedAt": now.isoformat(
                                    timespec="seconds"
                                )
                            }
                        }
                    }
                }
            }
        )

    def _require_rolling_update(self) -> None:
        strategy = self.raw["spec"].get("updateStrategy", {}).get("type")
        if strategy != "RollingUpdate":
            raise ValueError(
                f"Rollout status is only available for the RollingUpdate "
                f"strategy, not {strategy}"
            )

    def _generation_observed(self) -> bool:
        observed = self.raw.get("status", {}).get("observedGeneration", 0)
        return observed > 0 and self.raw["metadata"]["generation"] <= observed


class DaemonSet(_RolloutMixin):
    """A Kubernetes DaemonSet."""

    version = "apps/v1"
    endpoint = "daemonsets"
    kind = "DaemonSet"
    plural = "daemonsets"
    singular = "daemonset"
    namespaced = True

    def _rollout_done(self) -> bool:
        # kubectl: DaemonSetStatusViewer in rollout_status.go
        self._require_rolling_update()
        status = self.raw.get("status", {})
        desired = status.get("desiredNumberScheduled", 0)
        return (
            self._generation_observed()
            and status.get("updatedNumberScheduled", 0) >= desired
            and status.get("numberAvailable", 0) >= desired
        )


class Deployment(_RolloutMixin):
    """A Kubernetes Deployment."""

    version = "apps/v1"
    endpoint = "deployments"
    kind = "Deployment"
    plural = "deployments"
    singular = "deployment"
    namespaced = True
    scalable = True

    def _rollout_done(self) -> bool:
        # kubectl: DeploymentStatusViewer in rollout_status.go
        if not self._generation_observed():
            return False
        status = self.raw.get("status", {})
        progressing = list_dict_unpack(
            status.get("conditions", []), key="type", value="reason"
        ).get("Progressing")
        if progressing == "ProgressDeadlineExceeded":
            raise ProgressDeadlineExceededError(
                f"Deployment {self.name} exceeded its progress deadline"
            )
        updated = status.get("updatedReplicas", 0)
        return (
            updated >= self.raw["spec"].get("replicas", 1)
            and status.get("replicas", 0) <= updated
            and status.get("availableReplicas", 0) >= updated
        )

    async def ready_pods(self) -> list[Pod]:
        """Return a list of Pods for this Deployment."""
        return await self.async_pods(ready=True)

    async def async_ready_pods(self) -> list[Pod]:
        return await self.async_pods(ready=True)

    async def pods(self) -> list[Pod]:
        """Return a list of Pods for this Deployment."""
        return await self.async_pods()

    async def async_pods(self, ready: bool = False) -> list[Pod]:
        """Return a list of Pods for this Deployment."""
        assert self.api
        pods = [
            pod
            async for pod in self.api.async_get(
                "pods",
                label_selector=label_selector_to_selector(self.spec["selector"]),
                namespace=self.namespace,
            )
        ]
        if all(isinstance(pod, Pod) for pod in pods):
            # The all(isinstance(...) for ...) check doesn't seem to narrow the type
            # correctly in pyright so we need to explicitly use cast
            pods = cast(list[Pod], pods)
        else:
            raise TypeError(f"Unexpected type {type(pods)} returned from API")
        if ready:
            return [pod for pod in pods if await pod.async_ready()]
        return pods

    async def ready(self) -> bool:
        """Check if the deployment is ready."""
        return await self.async_ready()

    async def async_ready(self) -> bool:
        await self.async_refresh()
        return (
            self.raw["status"].get("observedGeneration", 0)
            >= self.raw["metadata"]["generation"]
            and self.raw["status"].get("readyReplicas", 0) == self.replicas
        )


class ReplicaSet(APIObject):
    """A Kubernetes ReplicaSet."""

    version = "apps/v1"
    endpoint = "replicasets"
    kind = "ReplicaSet"
    plural = "replicasets"
    singular = "replicaset"
    namespaced = True
    scalable = True


class StatefulSet(_RolloutMixin):
    """A Kubernetes StatefulSet."""

    version = "apps/v1"
    endpoint = "statefulsets"
    kind = "StatefulSet"
    plural = "statefulsets"
    singular = "statefulset"
    namespaced = True
    scalable = True

    def _rollout_done(self) -> bool:
        # kubectl: StatefulSetStatusViewer in rollout_status.go
        self._require_rolling_update()
        if not self._generation_observed():
            return False
        spec, status = self.raw["spec"], self.raw.get("status", {})
        replicas = spec.get("replicas", 1)
        if status.get("readyReplicas", 0) < replicas:
            return False
        rolling_update = spec["updateStrategy"].get("rollingUpdate")
        if rolling_update is not None:
            partition = rolling_update.get("partition")
            if partition is None:
                return True
            return status.get("updatedReplicas", 0) >= replicas - partition
        return status.get("updateRevision") == status.get("currentRevision")


## autoscaling/v1 objects


class HorizontalPodAutoscaler(APIObject):
    """A Kubernetes HorizontalPodAutoscaler."""

    version = "autoscaling/v2"
    endpoint = "horizontalpodautoscalers"
    kind = "HorizontalPodAutoscaler"
    plural = "horizontalpodautoscalers"
    singular = "horizontalpodautoscaler"
    namespaced = True


## batch/v1 objects


class CronJob(APIObject):
    """A Kubernetes CronJob."""

    version = "batch/v1"
    endpoint = "cronjobs"
    kind = "CronJob"
    plural = "cronjobs"
    singular = "cronjob"
    namespaced = True


class Job(APIObject):
    """A Kubernetes Job."""

    version = "batch/v1"
    endpoint = "jobs"
    kind = "Job"
    plural = "jobs"
    singular = "job"
    namespaced = True
    scalable = True
    scalable_spec = "parallelism"


## networking.k8s.io/v1 objects


class IngressClass(APIObject):
    """A Kubernetes IngressClass."""

    version = "networking.k8s.io/v1"
    endpoint = "ingressclasses"
    kind = "IngressClass"
    plural = "ingressclasses"
    singular = "ingressclass"
    namespaced = False


class Ingress(APIObject):
    """A Kubernetes Ingress."""

    version = "networking.k8s.io/v1"
    endpoint = "ingresses"
    kind = "Ingress"
    plural = "ingresses"
    singular = "ingress"
    namespaced = True


class NetworkPolicy(APIObject):
    """A Kubernetes NetworkPolicy."""

    version = "networking.k8s.io/v1"
    endpoint = "networkpolicies"
    kind = "NetworkPolicy"
    plural = "networkpolicies"
    singular = "networkpolicy"
    namespaced = True


class IPAddress(APIObject):
    """A Kubernetes IPAddress."""

    version = "networking.k8s.io/v1"
    endpoint = "ipaddresses"
    kind = "IPAddress"
    plural = "ipaddresses"
    singular = "ipaddress"
    namespaced = False


class ServiceCIDR(APIObject):
    """A Kubernetes ServiceCIDR."""

    version = "networking.k8s.io/v1"
    endpoint = "servicecidrs"
    kind = "ServiceCIDR"
    plural = "servicecidrs"
    singular = "servicecidr"
    namespaced = False


## policy/v1 objects


class PodDisruptionBudget(APIObject):
    """A Kubernetes PodDisruptionBudget."""

    version = "policy/v1"
    endpoint = "poddisruptionbudgets"
    kind = "PodDisruptionBudget"
    plural = "poddisruptionbudgets"
    singular = "poddisruptionbudget"
    namespaced = True


## rbac.authorization.k8s.io/v1 objects


class ClusterRoleBinding(APIObject):
    """A Kubernetes ClusterRoleBinding."""

    version = "rbac.authorization.k8s.io/v1"
    endpoint = "clusterrolebindings"
    kind = "ClusterRoleBinding"
    plural = "clusterrolebindings"
    singular = "clusterrolebinding"
    namespaced = False


class ClusterRole(APIObject):
    """A Kubernetes ClusterRole."""

    version = "rbac.authorization.k8s.io/v1"
    endpoint = "clusterroles"
    kind = "ClusterRole"
    plural = "clusterroles"
    singular = "clusterrole"
    namespaced = False


class RoleBinding(APIObject):
    """A Kubernetes RoleBinding."""

    version = "rbac.authorization.k8s.io/v1"
    endpoint = "rolebindings"
    kind = "RoleBinding"
    plural = "rolebindings"
    singular = "rolebinding"
    namespaced = True


class Role(APIObject):
    """A Kubernetes Role."""

    version = "rbac.authorization.k8s.io/v1"
    endpoint = "roles"
    kind = "Role"
    plural = "roles"
    singular = "role"
    namespaced = True


## apiextensions.k8s.io/v1 objects


class CustomResourceDefinition(APIObject):
    """A Kubernetes CustomResourceDefinition."""

    version = "apiextensions.k8s.io/v1"
    endpoint = "customresourcedefinitions"
    kind = "CustomResourceDefinition"
    plural = "customresourcedefinitions"
    singular = "customresourcedefinition"
    namespaced = False


## meta.k8s.io/v1 objects


class Table(APIObject):
    """A Kubernetes Table."""

    version = "meta.k8s.io/v1"
    endpoint = "tables"
    kind = "Table"
    plural = "tables"
    singular = "table"
    namespaced = False

    @property
    def rows(self) -> list[dict]:
        """Table rows."""
        return self.raw["rows"]

    @property
    def column_definitions(self) -> list[dict]:
        """Table column definitions."""
        return self.raw["columnDefinitions"]


def get_class(
    kind: str,
    version: str | None = None,
    _asyncio: bool = True,
) -> type[APIObject]:
    """Get an APIObject subclass by kind and version.

    Args:
        kind: The Kubernetes resource kind.
        version: The Kubernetes API group/version.

    Returns:
        An APIObject subclass.

    Raises:
        KeyError: If no object is registered for the given kind and version.
    """
    result = None
    group = None
    if "/" in kind:
        kind, version = kind.split("/", 1)
    if "." in kind:
        kind, group = kind.split(".", 1)
    if version and "/" in version:
        if group:
            raise ValueError("Cannot specify group in both kind and version")
        group, version = version.split("/", 1)
    kind = kind.lower()

    def _walk_subclasses(cls):
        yield cls
        for subcls in cls.__subclasses__():
            yield from _walk_subclasses(subcls)

    for cls in _walk_subclasses(APIObject):
        if not hasattr(cls, "version"):
            continue
        if "/" in cls.version:
            cls_group, cls_version = cls.version.split("/")
        else:
            cls_group, cls_version = None, cls.version
        if (
            hasattr(cls, "kind")
            and cls._asyncio == _asyncio
            and (cls.kind == kind or cls.singular == kind or cls.plural == kind)
        ):
            if (group is None or cls_group == group) and (
                version is None or cls_version == version
            ):
                result = cls
            if (
                group
                and not version
                and "." in group
                and cls_group == group.split(".", 1)[1]
                and cls_version == group.split(".", 1)[0]
            ):
                result = cls

    if result:
        return result
    raise KeyError(
        f"No object registered for {kind}{'.' + group if group else ''}. "
        "See https://docs.kr8s.org/en/stable/object.html#extending-the-objects-api "
        "for more information on how to register a new object."
    )


def new_class(
    kind: str,
    version: str | None = None,
    asyncio: bool = True,
    namespaced=True,
    scalable: bool | None = None,
    scalable_spec: str | None = None,
    plural: str | None = None,
) -> type[APIObject]:
    """Create a new APIObject subclass.

    Args:
        kind: The Kubernetes resource kind.
        version: The Kubernetes API version.
        asyncio: Whether to use asyncio or not.
        namespaced: Whether the resource is namespaced or not.
        scalable: Whether the resource is scalable or not.
        scalable_spec: The name of the field to use for scaling.
        plural: The plural form of the resource.

    Returns:
        A new APIObject subclass.
    """
    if "." in kind:
        kind, version = kind.split(".", 1)
    if version is None:
        version = "v1"
    plural = plural or kind.lower() + "s"
    construct_args = {
        "kind": kind,
        "version": version,
        "_asyncio": asyncio,
        "endpoint": plural.lower(),
        "plural": plural.lower(),
        "singular": kind.lower(),
        "namespaced": namespaced,
        "scalable": scalable or False,
        "scalable_spec": scalable_spec or "replicas",
    }
    if asyncio:
        return type(kind, (APIObject,), construct_args)
    else:
        return type(
            kind,
            (
                APIObjectSyncMixin,
                APIObject,
            ),
            construct_args,
        )


# A set, not a class attribute: a subclass of a guessed class is not a guess.
_guessed_classes: weakref.WeakSet[type[APIObject]] = weakref.WeakSet()


def _new_guessed_class(kind: str, version: str, asyncio: bool) -> type[APIObject]:
    """`new_class` with the default scope and plural, marked as a guess."""
    cls = new_class(kind, version, asyncio=asyncio)
    _guessed_classes.add(cls)
    return cls


def object_from_spec(
    spec: dict,
    api: Api | None = None,
    allow_unknown_type: bool = False,
    _asyncio: bool = True,
) -> APIObject:
    """Create an APIObject from a Kubernetes resource spec.

    Args:
        spec: A Kubernetes resource spec.
        api: An optional API instance to use.
        allow_unknown_type: Whether to allow unknown resource types.
        _asyncio: Whether to use asyncio or not.

    Returns:
        A corresponding APIObject subclass instance.

    Raises:
        ValueError: If the resource kind or API version is not supported.
    """
    try:
        cls = get_class(spec["kind"], spec["apiVersion"], _asyncio=_asyncio)
    except KeyError:
        if allow_unknown_type:
            cls = _new_guessed_class(spec["kind"], spec["apiVersion"], _asyncio)
        else:
            raise
    return cls(spec, api=api)


async def _object_from_spec_discovered(
    spec: dict,
    api: Api,
    asked: set[type[APIObject]],
    _asyncio: bool = True,
) -> APIObject:
    """`object_from_spec`, with an unknown kind's scope and plural from discovery.

    A guessed class is asked about again, because its CRD may be served by now.
    ``asked`` holds the guessed classes that discovery has already failed for.
    """
    try:
        cls = get_class(spec["kind"], spec["apiVersion"], _asyncio=_asyncio)
    except KeyError:
        cls = None
    if cls is not None and (cls not in _guessed_classes or cls in asked):
        return cls(spec, api=api)
    kind, version = spec["kind"], spec["apiVersion"]
    lookup = f"{kind}.{version}" if "/" in version else f"{kind}/{version}"
    try:
        resolved, plural, namespaced = await api.async_lookup_kind(lookup)
        # The lookup may resolve the same Kind name in another group.
        if parse_kind(resolved)[1:] != parse_kind(lookup)[1:]:
            raise ValueError(f"Kind {lookup} not found.")
    except (ValueError, ServerError) as e:
        # A manifest is often loaded before its CRD is applied: guess, as before.
        warnings.warn(f"{e} Assuming {kind} is namespaced.", stacklevel=1)
        if cls is None:
            cls = _new_guessed_class(kind, version, _asyncio)
        asked.add(cls)
    else:
        cls = new_class(
            kind, version, asyncio=_asyncio, namespaced=namespaced, plural=plural
        )
    return cls(spec, api=api)


async def object_from_name_type(
    name: str,
    namespace: str | None = None,
    api: Api | None = None,
    _asyncio: bool = True,
) -> APIObject:
    """Create an APIObject from a Kubernetes resource name.

    Args:
        name: A Kubernetes resource name.
        namespace: The namespace of the resource.
        api: An optional API instance to use.
        _asyncio: Whether to use asyncio or not.

    Returns:
        A corresponding APIObject subclass instance.

    Raises:
        ValueError: If the resource kind or API version is not supported.
    """
    if "/" not in name:
        raise ValueError(f"Invalid name: {name}. Expecting format of 'resource/name'.")
    resource_type, name = name.split("/")
    if "." in resource_type:
        kind = resource_type.split(".")[0]
        version = ".".join(resource_type.split(".")[1:])
    else:
        kind = resource_type
        version = None
    cls = get_class(kind, version, _asyncio=_asyncio)
    return await cls.get(name, namespace=namespace, api=api)


def _flatten(doc: Any) -> Generator[Any]:
    """Expand a list document into its items, at every depth.

    A list is a document of a kind that ends in ``List`` with an ``items`` array,
    such as the output of ``kubectl get -o yaml``. As in ``kubectl``, an item of
    a typed list such as ``ConfigMapList`` that has no ``kind`` and no
    ``apiVersion`` takes them from the list, and the items of a list inside a
    list come after the other items of the outer list.
    """
    queue = [doc]
    i = 0
    while i < len(queue):
        current = queue[i]
        i += 1
        if not (
            isinstance(current, dict)
            and isinstance(current.get("items"), list)
            and str(current.get("kind", "")).endswith("List")
        ):
            yield current
            continue
        kind = current["kind"][: -len("List")]
        for item in current["items"]:
            if (
                kind
                and isinstance(item, dict)
                and not item.get("kind")
                and not item.get("apiVersion")
            ):
                item = {**item, "apiVersion": current.get("apiVersion"), "kind": kind}
            queue.append(item)


def _decode_all(text: str) -> Generator[Any]:
    """Decode a stream of JSON or YAML documents.

    As in ``kubectl``, the text is a stream of JSON values when its first
    character that is not whitespace is ``{``, whatever the file name. YAML
    cannot parse all JSON: it refuses a tab in indentation. When a value is
    not JSON and at most one value came before it, the rest is YAML, such as
    a flow mapping.
    """
    if not text.lstrip().startswith("{"):
        yield from yaml.safe_load_all(text)
        return
    decoder = json.JSONDecoder()
    rest = text.lstrip()
    count = 0
    while rest:
        try:
            doc, end = decoder.raw_decode(rest)
        except json.JSONDecodeError:
            if count > 1:
                raise
            yield from yaml.safe_load_all(rest)
            return
        yield doc
        count += 1
        rest = rest[end:].lstrip()


def _load_all(stream: TextIO) -> Generator[Any]:
    """Load the documents in a stream, with each list expanded into its items."""
    for doc in _decode_all(stream.read()):
        yield from _flatten(doc)


async def objects_from_files(
    path: str | pathlib.Path,
    api: Api | None = None,
    recursive: bool = False,
    _asyncio: bool = True,
) -> list[APIObject]:
    """Create APIObjects from Kubernetes resource files.

    In a directory, only files that end in ``.json``, ``.yaml`` or ``.yml``
    are read, in name order, as ``kubectl apply -f`` does. A list document,
    such as the output of ``kubectl get -o yaml``, gives one object per item.

    Args:
        path: A path to a Kubernetes resource file or directory of resource files.
        api: An optional API instance to use.
        recursive: Whether to recursively search for resource files in subdirectories.
        _asyncio: Whether to use asyncio or not.

    Returns:
        A list of APIObject subclass instances.

    Raises:
        ValueError: If the resource kind or API version is not supported.
    """
    path = pathlib.Path(path)
    if path.is_dir():
        pattern = "**/*" if recursive else "*"
        files = sorted(
            f
            for f in path.glob(pattern)
            if f.is_file() and f.suffix in (".json", ".yaml", ".yml")
        )
    else:
        files = [path]
    if not api:
        api = await kr8s.asyncio.api(_asyncio=_asyncio)
    objects = []
    asked: set[type[APIObject]] = set()
    for file in files:
        with open(file) as f:
            for doc in _load_all(f):
                if doc is not None:
                    obj = await _object_from_spec_discovered(
                        doc, api=api, asked=asked, _asyncio=_asyncio
                    )
                    if _asyncio:
                        await obj
                    objects.append(obj)
    return objects


def parse_kind(kind: str) -> tuple[str, str, str]:
    """Parse a Kubernetes resource kind into a tuple of (kind, group, version).

    Args:
        kind: The Kubernetes resource kind.

    Returns:
        A tuple of (kind, group, version).

    Example:
        >>> parse_kind("Pod")
        ("pod", "", "")
        >>> parse_kind("deployment")
        ("deployment", "", "")
        >>> parse_kind("services/v1")
        ("services", "", "v1")
        >>> parse_kind("ingress.networking.k8s.io/v1")
        ("ingress", "networking.k8s.io", "v1")
        >>> parse_kind("role.v1.rbac.authorization.k8s.io")
        ("role", "rbac.authorization.k8s.io", "v1")
    """
    if "/" in kind:
        kind, version = kind.split("/", 1)
    else:
        version = ""
    if "." in kind:
        kind, group = kind.split(".", 1)
    else:
        group = ""
    if "." in group:
        first, potential_group = group.split(".", 1)
        if re.match(r"v\d[a-z0-9]*", first):
            version = first
            group = potential_group
    return kind.lower(), group.lower(), version.lower()
