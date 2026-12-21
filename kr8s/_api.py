# SPDX-FileCopyrightText: Copyright (c) 2023-2026, Kr8s Developers (See LICENSE for list)
# SPDX-License-Identifier: BSD 3-Clause License
from __future__ import annotations

import asyncio
import collections
import contextlib
import copy
import functools
import itertools
import json
import logging
import re
import ssl
import sys
import threading
import warnings
import weakref
from collections.abc import AsyncGenerator
from contextlib import contextmanager
from importlib.metadata import version as metadata_version
from typing import TYPE_CHECKING, Literal, Union, overload

import anyio
import httpx
import httpx_ws
from cachetools import TTLCache  # type: ignore
from packaging.version import InvalidVersion
from packaging.version import parse as parse_version

from ._auth import KubeAuth
from ._constants import (
    KUBERNETES_MAXIMUM_SUPPORTED_VERSION,
    KUBERNETES_MINIMUM_SUPPORTED_VERSION,
)
from ._data_utils import dict_to_selector, sort_versions
from ._exceptions import APITimeoutError, ServerError
from ._version import __version__

if TYPE_CHECKING:
    from ._objects import APIObject

if sys.version_info < (3, 11):
    from exceptiongroup import BaseExceptionGroup

# The methods the API server records a field manager for.
_WRITE_METHODS = frozenset({"POST", "PUT", "PATCH"})
ALL = "all"
# client-go retries a 429 or 5xx with a Retry-After header up to 10 times.
# The timeout applies per attempt, so a call can wait 10 x Retry-After longer.
# A call with raise_for_status=False is not retried.
MAX_RETRY_AFTER_ATTEMPTS = 10
logger = logging.getLogger(__name__)
_HTTPX_WS_VERSION = parse_version(metadata_version("httpx-ws"))
# Go's strconv.Atoi: ASCII digits with an optional sign, no HTTP-date.
_RETRY_AFTER_SECONDS = re.compile(r"[+-]?[0-9]+")


def _retry_after_seconds(response: httpx.Response) -> int | None:
    """Return the seconds a 429 or 5xx response asks the client to wait, if any."""
    if response.status_code != 429 and response.status_code < 500:
        return None
    value = response.headers.get("Retry-After", "")
    if not _RETRY_AFTER_SECONDS.fullmatch(value):
        return None
    return max(int(value), 0)


# Ask for aggregated discovery first and the per group version format second, as client-go does
# https://github.com/kubernetes/client-go/blob/v0.37.3/discovery/discovery_client.go#L61-L68
DISCOVERY_ACCEPT_HEADERS = {
    "Accept": "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList,application/json"
}


def _is_aggregated_discovery(response: httpx.Response) -> bool:
    """Check whether a discovery response is an aggregated discovery document."""
    media_type, *params = response.headers.get("content-type", "").split(";")
    parameters = dict(p.strip().split("=", 1) for p in params if "=" in p)
    return (
        media_type.strip() == "application/json"
        and parameters.get("g") == "apidiscovery.k8s.io"
        and parameters.get("v") == "v2"
        and parameters.get("as") == "APIGroupDiscoveryList"
    )


def _aggregated_discovery_resources(groups: list[dict]) -> list[dict]:
    """Convert aggregated discovery groups into the per group version resource format.

    The groups and versions are sorted in the same order as the per group version
    requests. Stale group versions and resources without a kind are skipped, as
    client-go does.
    """
    resources = []

    def group_name(group: dict) -> str:
        return (group.get("metadata") or {}).get("name", "")

    for group in sorted(groups or [], key=group_name):
        name = group_name(group)
        group_versions = {}
        for v in group.get("versions") or []:
            gv = f"{name}/{v['version']}" if name else v["version"]
            if v.get("freshness") == "Stale":
                logger.debug(f"Skipping stale API group version {gv}")
                continue
            group_versions[gv] = v
        for group_version in sort_versions(list(group_versions)):
            for r in group_versions[group_version].get("resources") or []:
                kind = (r.get("responseKind") or {}).get("kind")
                if not kind:
                    continue
                resource = {
                    "version": group_version,
                    "name": r["resource"],
                    "singularName": r.get("singularResource", ""),
                    "namespaced": r.get("scope") == "Namespaced",
                    "kind": kind,
                    "verbs": r.get("verbs") or [],
                }
                for key in ("shortNames", "categories"):
                    if key in r:
                        resource[key] = r[key]
                resources.append(resource)
    return resources


@contextmanager
def _httpx_ws_exception_fixer():
    try:
        yield
    except BaseException as exc:
        if _HTTPX_WS_VERSION < parse_version("0.9"):
            raise
        while isinstance(exc, BaseExceptionGroup) and len(exc.exceptions) == 1:
            exc = exc.exceptions[0]
        raise exc


ApplyOpTypes = Literal["merge", "json", "strategic", "ssa"]
ValidateOption = Union[
    Literal["strict", "warn", "ignore", "Strict", "Warn", "Ignore"], bool
]
DryRunOption = Union[Literal["none", "server"], bool]


def _dry_run_param(dry_run: DryRunOption) -> str | None:
    """The `dryRun` query parameter, or None to make the request for real.

    `kubectl` also takes `--dry-run=client`, which prints the object it would
    have sent. A library call has nothing to print, so there is no useful
    thing for it to do. It is rejected rather than accepted as a no-op,
    because a caller who asks for a dry run and gets a real write has the
    worst outcome available here.
    """
    if dry_run is True or dry_run == "server":
        return "All"
    if dry_run is False or dry_run == "none":
        return None
    raise ValueError(
        f"Invalid dry_run option {dry_run!r}, expected 'none', 'server', True or False."
    )


def _apply_op_content_type(op: ApplyOpTypes) -> str:
    content_types = {
        "merge": "application/merge-patch+json",
        "json": "application/json-patch+json",
        "strategic": "application/strategic-merge-patch+json",
        "ssa": "application/apply-patch+yaml",
    }
    return content_types[op]


def _server_error(exc: httpx.HTTPStatusError) -> ServerError:
    """Build a ServerError from an error response and its Status body."""
    try:
        status = exc.response.json()
    except json.JSONDecodeError:
        status = None
    if not isinstance(status, dict):
        return ServerError(str(exc), status=exc.response.text, response=exc.response)
    message = status.get("message") or str(exc)
    return ServerError(message, status=status, response=exc.response)


class Api:
    """A kr8s object for interacting with the Kubernetes API.

    .. warning::
        This class is not intended to be instantiated directly. Instead, use the
        :func:`kr8s.api` function to get a singleton instance of the API.

        See https://docs.kr8s.org/en/stable/client.html#client-caching.

    """

    _asyncio = True
    _instances: dict[str, weakref.WeakValueDictionary] = {}
    # API resources per API server, cached for 6 hours because kubectl does
    # https://github.com/kubernetes/cli-runtime/blob/v0.37.3/pkg/genericclioptions/config_flags.go#L318-L320
    _api_resources_cache: TTLCache = TTLCache(16, 60 * 60 * 6)
    _api_resources_cache_lock = threading.Lock()
    _api_resources_generation = itertools.count()

    def __init__(self, **kwargs) -> None:
        if not kwargs.pop("bypass_factory", False):
            raise ValueError(
                "Use kr8s.api() to get an instance of Api. "
                "See https://docs.kr8s.org/en/stable/client.html#client-caching."
            )

        self._url = kwargs.get("url")
        self._kubeconfig = kwargs.get("kubeconfig")
        self._serviceaccount = kwargs.get("serviceaccount")
        self._session: httpx.AsyncClient | None = None
        # A replaced session stays open until its last request ends.
        self._session_users: collections.Counter[httpx.AsyncClient] = (
            collections.Counter()
        )
        self._renew_lock = anyio.Lock()
        self._timeout = kwargs.get("timeout")
        self._api_resources_lock = anyio.Lock()
        self.field_manager = kwargs.get(
            "field_manager", None
        )  # used in Server Side Apply
        # Set after the first successful await; a failed one is retried.
        self._ready = False

        self.auth = KubeAuth(
            url=self._url,
            kubeconfig=self._kubeconfig,
            serviceaccount=self._serviceaccount,
            namespace=kwargs.get("namespace"),
            context=kwargs.get("context"),
        )
        thread_id = threading.get_ident()
        try:
            loop_id = id(asyncio.get_running_loop())
        except RuntimeError:
            loop_id = 0
        thread_loop_id = f"{thread_id}.{loop_id}"
        if thread_loop_id not in Api._instances:
            Api._instances[thread_loop_id] = weakref.WeakValueDictionary()
        key = hash_kwargs(kwargs)
        Api._instances[thread_loop_id][key] = self

    def __await__(self):
        async def f():
            if not self._ready:
                await self.auth
                await self._check_version()
                self._ready = True
            return self

        return f().__await__()

    @property
    def timeout(self):
        return self._timeout

    @timeout.setter
    def timeout(self, value):
        self._timeout = value
        if self._session:
            self._session.timeout = value

    async def _create_session(self) -> None:
        headers = {"User-Agent": self.__version__, "content-type": "application/json"}
        session = httpx.AsyncClient(
            base_url=self.auth.server,
            headers=headers,
            auth=self.auth,
            verify=await self.auth.ssl_context(),
            timeout=self._timeout,
            follow_redirects=True,
            proxy=self.auth.proxy,
        )
        old, self._session = self._session, session
        if old is not None and not self._session_users[old]:
            await self._close_session(old)

    @staticmethod
    async def _close_session(session: httpx.AsyncClient) -> None:
        with anyio.CancelScope(shield=True), contextlib.suppress(RuntimeError):
            await session.aclose()

    @contextlib.asynccontextmanager
    async def _using_session(self) -> AsyncGenerator[httpx.AsyncClient]:
        """The current session, counted as in use until the block ends."""
        if not self._session or self._session.is_closed:
            await self._create_session()
        session = self._session
        assert session
        self._session_users[session] += 1
        try:
            yield session
        finally:
            self._session_users[session] -= 1
            if not self._session_users[session]:
                del self._session_users[session]
                if session is not self._session:
                    await self._close_session(session)

    async def _renew_session(self, stale: httpx.AsyncClient) -> None:
        """Reauthenticate and replace *stale*, unless another task already did."""
        async with self._renew_lock:
            if self._session is not stale:
                return
            await self.auth.reauthenticate()
            await self._create_session()

    def _construct_url(
        self,
        version: str = "v1",
        base: str = "",
        namespace: str | None = None,
        url: str = "",
    ) -> str:
        if not base:
            if version == "v1":
                base = "/api"
            elif "/" in version:
                base = "/apis"
            else:
                raise ValueError("Unknown API version, base must be specified.")
        parts = [base]
        if version:
            parts.append(version)
        if namespace:
            parts.extend(["namespaces", namespace])
        if url:
            parts.append(url)
        return "/".join(parts)

    @contextlib.asynccontextmanager
    async def call_api(
        self,
        method: str = "GET",
        version: str = "v1",
        base: str = "",
        namespace: str | None = None,
        url: str = "",
        raise_for_status: bool = True,
        stream: bool = False,
        **kwargs,
    ) -> AsyncGenerator[httpx.Response]:
        """Make a Kubernetes API request."""
        url = self._construct_url(version, base, namespace, url)
        kwargs.update(url=url, method=method)
        # Every write, not only apply. Without `fieldManager` the API server
        # names the writer after the User-Agent, so a client bound to a field
        # manager would apply under one name and create or patch under another.
        # A caller that names its own manager, as `apply` may, keeps it.
        if self.field_manager and method in _WRITE_METHODS:
            params = dict(kwargs.get("params") or {})
            params.setdefault("fieldManager", self.field_manager)
            kwargs["params"] = params
        if self.auth.tls_server_name:
            kwargs["extensions"] = {"sni_hostname": self.auth.tls_server_name}
        # A streamed body or a file upload cannot be sent a second time.
        can_resend = (
            isinstance(kwargs.get("content"), (str, bytes, type(None)))
            and "files" not in kwargs
        )
        retry_after_attempts = 0
        auth_attempts = 0
        ssl_attempts = 0
        transport_attempts = 0
        session: httpx.AsyncClient | None = None
        while True:
            yielded = False
            try:
                async with self._using_session() as session:
                    if stream:
                        async with session.stream(**kwargs) as response:
                            if response.is_error and raise_for_status:
                                # NOTE: Avoid `httpx.ResponseNotRead` w/ streaming requests
                                # https://github.com/encode/httpx/discussions/1856#discussioncomment-1316674
                                await response.aread()
                                response.raise_for_status()
                            yielded = True
                            yield response
                    else:
                        response = await session.request(**kwargs)
                        if raise_for_status:
                            response.raise_for_status()
                        yielded = True
                        yield response
            except (httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError) as e:
                # Never retry after yielding: a second yield breaks the context manager.
                if not yielded and method == "GET" and transport_attempts < 3:
                    transport_attempts += 1
                    logger.debug(f"{e!r} on GET {url}, retry {transport_attempts}")
                    await anyio.sleep(0.5 * 2 ** (transport_attempts - 1))
                    continue
                raise
            except httpx.HTTPStatusError as e:
                # A 401 may mean expired credentials: reauthenticate and retry.
                # A 403 is a denial (RBAC, an admission webhook): raise it.
                # Never retry after yielding: a second yield breaks the context manager.
                if (
                    e.response.status_code == 401
                    and auth_attempts < 3
                    and session
                    and not yielded
                ):
                    logger.debug(
                        f"Unauthorized {e.response.status_code} error, reauthenticating attempt {auth_attempts}"
                    )
                    auth_attempts += 1
                    await self._renew_session(session)
                    continue
                else:
                    retry_after = _retry_after_seconds(e.response)
                    if (
                        retry_after is not None
                        and not yielded
                        and can_resend
                        and retry_after_attempts < MAX_RETRY_AFTER_ATTEMPTS
                    ):
                        retry_after_attempts += 1
                        logger.debug(
                            f"{e.response.status_code} with Retry-After {retry_after}s, retry {retry_after_attempts}"
                        )
                        await anyio.sleep(retry_after)
                        continue
                    raise _server_error(e) from e
            except ssl.SSLCertVerificationError:
                # In some rare edge cases the SSL verification fails, so we try again
                # a few times before giving up.
                if ssl_attempts < 3 and session:
                    ssl_attempts += 1
                    await self._renew_session(session)
                    continue
                else:
                    raise
            except httpx.TimeoutException as e:
                raise APITimeoutError(
                    "Timeout while waiting for the Kubernetes API server"
                ) from e
            break

    @contextlib.asynccontextmanager
    async def open_websocket(
        self,
        version: str = "v1",
        base: str = "",
        namespace: str | None = None,
        url: str = "",
        **kwargs,
    ) -> AsyncGenerator[httpx_ws.AsyncWebSocketSession]:
        """Open a websocket connection to a Kubernetes API endpoint."""
        url = self._construct_url(version, base, namespace, url)
        kwargs.update(url=url)
        if self.auth.tls_server_name:
            kwargs["extensions"] = {"sni_hostname": self.auth.tls_server_name}
        auth_attempts = 0
        session: httpx.AsyncClient | None = None
        connected = False
        while True:
            try:
                with _httpx_ws_exception_fixer():
                    async with self._using_session() as session:
                        async with httpx_ws.aconnect_ws(
                            client=session, **kwargs
                        ) as response:
                            connected = True
                            yield response
            except httpx_ws.WebSocketUpgradeError as e:
                # A 401 may mean expired credentials: reauthenticate and retry.
                # A 403 is a denial (RBAC, an admission webhook): raise it.
                # Never retry once connected: the error came from the caller.
                if (
                    e.response.status_code == 401
                    and auth_attempts < 3
                    and session
                    and not connected
                ):
                    logger.debug(
                        f"Unauthorized {e.response.status_code} error, reauthenticating attempt {auth_attempts}"
                    )
                    auth_attempts += 1
                    await self._renew_session(session)
                    continue
                raise
            except httpx_ws.WebSocketDisconnect as e:
                if e.code and e.code != 1000:
                    raise
            break

    async def version(self) -> dict:
        """Get the Kubernetes version information from the API.

        Returns:
            The Kubernetes version information.

        """
        return await self.async_version()

    async def async_version(self) -> dict:
        async with self.call_api(method="GET", version="", base="/version") as response:
            return response.json()

    async def _check_version(self) -> None:
        version = await self.async_version()
        git_version = version["gitVersion"]

        supported_message = (
            f"Supported versions for kr8s {__version__} are "
            f"{KUBERNETES_MINIMUM_SUPPORTED_VERSION}"
            " to "
            f"{KUBERNETES_MAXIMUM_SUPPORTED_VERSION}."
        )

        try:
            # Remove variant suffix if present before parsing, e.g v1.32.9-eks-113cf36 -> v1.32.9
            version = parse_version(git_version.split("-")[0])
        except InvalidVersion:
            warnings.warn(
                f"Unable to parse Kubernetes version {git_version}. {supported_message}",
                UserWarning,
                stacklevel=2,
            )
            return

        # We only care about major/minor version differences, so we truncate the patch version
        version = parse_version(f"{version.major}.{version.minor}")
        if (
            version < KUBERNETES_MINIMUM_SUPPORTED_VERSION
            or version > KUBERNETES_MAXIMUM_SUPPORTED_VERSION
        ):
            warnings.warn(
                f"Kubernetes version {git_version} is not supported. {supported_message}",
                UserWarning,
                stacklevel=2,
            )

    async def reauthenticate(self) -> None:
        """Reauthenticate the API."""
        return await self.async_reauthenticate()

    async def async_reauthenticate(self) -> None:
        await self.auth.reauthenticate()

    async def whoami(self):
        """Retrieve the subject that's currently authenticated.

        Equivalent to `kubectl auth whoami`.

        Returns:
            str: The subject that's currently authenticated.
        """
        return await self.async_whoami()

    async def async_whoami(self):
        payload = {
            "apiVersion": "authentication.k8s.io/v1",
            "kind": "SelfSubjectReview",
        }
        async with self.call_api(
            "POST",
            version="authentication.k8s.io/v1",
            url="selfsubjectreviews",
            content=json.dumps(payload),
        ) as r:
            data = r.json()
            return data["status"]["userInfo"]["username"]

    async def lookup_kind(self, kind) -> tuple[str, str, bool]:
        """Lookup a Kubernetes resource kind.

        Check whether a resource kind exists on the remote server.

        Args:
            kind: The kind of resource to lookup.

        Returns:
            The kind of resource, the plural form and whether the resource is namespaced

        Raises:
            ValueError: If the kind is not found.
        """
        return await self.async_lookup_kind(kind)

    async def async_lookup_kind(
        self, kind, skip_cache: bool = False
    ) -> tuple[str, str, bool]:
        """Lookup a Kubernetes resource kind."""
        return await self._async_lookup_kind(
            kind, skip_cache, self._next_api_resources_generation()
        )

    async def _async_lookup_kind(
        self, kind, skip_cache: bool, generation: int
    ) -> tuple[str, str, bool]:
        from ._objects import parse_kind

        if skip_cache:
            _, resources = await self._async_api_resources_since(generation)
        else:
            resources = await self.async_api_resources()
        name, group, version = parse_kind(kind)
        if group:
            # Like kubectl's RESTMapper, try an exact group before a group prefix.
            resources = sorted(
                resources, key=lambda r: r["version"].rpartition("/")[0] != group
            )
        for resource in resources:
            resource_group, _, resource_version = resource["version"].rpartition("/")
            if version:
                api_matches = resource_version == version and (
                    not group or resource_group == group
                )
            else:
                api_matches = resource_group.startswith(group)
            # parse_kind lowercases the kind.
            if api_matches and (
                name == resource["name"]
                or name == resource["kind"].lower()
                or name == resource["singularName"]
                or ("shortNames" in resource and name in resource["shortNames"])
            ):
                # The Kind, not singularName: new_class() takes its kind from this.
                if "/" in resource["version"]:
                    return (
                        f"{resource['kind']}.{resource['version']}",
                        resource["name"],
                        resource["namespaced"],
                    )
                return (
                    f"{resource['kind']}/{resource['version']}",
                    resource["name"],
                    resource["namespaced"],
                )

        # Retry once; it fetches only if no fetch started after this lookup began,
        # like client-go's Fresh() check
        # https://github.com/kubernetes/client-go/blob/v0.37.3/restmapper/discovery.go#L300-L311
        if not skip_cache:
            return await self._async_lookup_kind(kind, True, generation)

        raise ValueError(f"Kind {kind} not found.")

    @contextlib.asynccontextmanager
    async def async_get_kind(
        self,
        kind: str | type[APIObject],
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        params: dict | None = None,
        watch: bool = False,
        allow_unknown_type: bool = True,
        name: str | None = None,
        **kwargs,
    ) -> AsyncGenerator[tuple[type[APIObject], httpx.Response]]:
        """Get a Kubernetes resource."""
        from ._objects import _guessed_classes, get_class, new_class

        if not namespace:
            namespace = self.namespace
        if namespace is ALL:
            namespace = ""
        if params is None:
            params = {}
        if label_selector:
            if isinstance(label_selector, dict):
                label_selector = dict_to_selector(label_selector)
            params["labelSelector"] = label_selector
        if field_selector:
            if isinstance(field_selector, dict):
                field_selector = dict_to_selector(field_selector)
            params["fieldSelector"] = field_selector
        if watch:
            params["watch"] = "true" if watch else "false"
            kwargs["stream"] = True
        if isinstance(kind, type):
            obj_cls = kind
        else:
            namespaced: bool | None = None
            # The lookup may fail before it assigns plural.
            plural: str | None = None
            try:
                kind, plural, namespaced = await self.async_lookup_kind(kind)
            except ServerError as e:
                warnings.warn(str(e), stacklevel=1)
            if isinstance(kind, str):
                try:
                    obj_cls = get_class(kind, _asyncio=self._asyncio)
                except KeyError as e:
                    if allow_unknown_type:
                        if namespaced is not None:
                            obj_cls = new_class(
                                kind,
                                namespaced=namespaced,
                                asyncio=self._asyncio,
                                plural=plural,
                            )
                        else:
                            obj_cls = new_class(
                                kind, asyncio=self._asyncio, plural=plural
                            )
                    else:
                        raise e
                else:
                    # A guess made before the kind was served must not hide it.
                    if namespaced is not None and obj_cls in _guessed_classes:
                        obj_cls = new_class(
                            kind,
                            namespaced=namespaced,
                            asyncio=self._asyncio,
                            plural=plural,
                        )
        params = params or None
        async with self.call_api(
            method="GET",
            url=f"{obj_cls.endpoint}/{name}" if name else obj_cls.endpoint,
            version=obj_cls.version,
            namespace=namespace if obj_cls.namespaced else None,
            params=params,
            **kwargs,
        ) as response:
            yield obj_cls, response

    async def get(
        self,
        kind: str | type,
        *names: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        as_object: type[APIObject] | None = None,
        allow_unknown_type: bool = True,
        raw: bool = False,
        **kwargs,
    ) -> AsyncGenerator[APIObject | dict]:
        """Get Kubernetes resources.

        Args:
            kind: The kind of resource to get.
            *names: The names of specific resources to get.
            namespace: The namespace to get the resource from.
            label_selector: The label selector to filter the resources by.
            field_selector: The field selector to filter the resources by.
            as_object: The object to return the resources as.
            allow_unknown_type: Automatically create a class for the resource if none exists, default True.
            raw: If True, return raw dictionaries instead of APIObject instances, default False.
            **kwargs: Additional keyword arguments to pass to the API call.

        Returns:
            The resources.
        """
        async for resource in self.async_get(
            kind,
            *names,
            namespace=namespace,
            label_selector=label_selector,
            field_selector=field_selector,
            as_object=as_object,
            allow_unknown_type=allow_unknown_type,
            raw=raw,
            **kwargs,
        ):
            yield resource

    async def async_get(
        self,
        kind: str | type,
        *names: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        as_object: type[APIObject] | None = None,
        allow_unknown_type: bool = True,
        raw: bool = False,
        **kwargs,
    ) -> AsyncGenerator[APIObject | dict]:
        names_list = [None] if not names else names
        for name in names_list:
            async for resource in self._async_get_single(
                kind,
                name,
                namespace=namespace,
                label_selector=label_selector,
                field_selector=field_selector,
                as_object=as_object,
                allow_unknown_type=allow_unknown_type,
                raw=raw,
                **kwargs,
            ):
                yield resource

    async def _async_get_single(
        self,
        kind: str | type,
        name: str | None = None,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        as_object: type[APIObject] | None = None,
        allow_unknown_type: bool = True,
        raw: bool = False,
        **kwargs,
    ) -> AsyncGenerator[APIObject | dict]:
        # Named get with no selectors: direct GET endpoint/<name> so only
        # the RBAC verb "get" is required, not "list" (#680). Selector and
        # as_object/Table requests keep the collection path below, as does
        # namespace=ALL: a namespaced kind has no single URL across all
        # namespaces, so that case must list with metadata.name=<name>.
        direct = (
            bool(name)
            and not label_selector
            and not field_selector
            and not as_object
            and namespace is not ALL
        )
        if direct:
            try:
                async with self.async_get_kind(
                    kind,
                    name=name,
                    namespace=namespace,
                    allow_unknown_type=allow_unknown_type,
                    **kwargs,
                ) as (obj_cls, response):
                    data = response.json()
            except ServerError as e:
                # Preserve old named-get behaviour: a missing object yields
                # nothing; APIObject.async_get retries then NotFoundError.
                if e.response is not None and e.response.status_code == 404:
                    return
                raise
            yield data if raw else obj_cls(data, api=self)
            return

        if name is not None:
            # Normalized field_selector to a string
            field_selector_str: str
            if isinstance(field_selector, dict):
                field_selector_str = dict_to_selector(field_selector)
            elif field_selector is None:
                field_selector_str = ""
            else:
                field_selector_str = field_selector
            field_selector = f"metadata.name={name},{field_selector_str}"

        headers = {}
        params = {}
        continue_paging = True
        if as_object:
            group, version = as_object.version.split("/")
            headers["Accept"] = (
                f"application/json;as={as_object.kind};v={version};g={group}"
            )
        else:
            params["limit"] = 100
        while continue_paging:
            async with self.async_get_kind(
                kind,
                namespace=namespace,
                label_selector=label_selector,
                field_selector=field_selector,
                headers=headers or None,
                allow_unknown_type=allow_unknown_type,
                params=params,
                **kwargs,
            ) as (obj_cls, response):
                resourcelist = response.json()
                if (
                    as_object
                    and "kind" in resourcelist
                    and resourcelist["kind"] == as_object.kind
                ):
                    if raw:
                        yield resourcelist
                    else:
                        yield as_object(resourcelist, api=self)
                else:
                    if "items" in resourcelist:
                        for item in resourcelist["items"]:
                            if name is None or item["metadata"]["name"] == name:
                                if raw:
                                    yield item
                                else:
                                    yield obj_cls(item, api=self)
                if (
                    "metadata" in resourcelist
                    and "continue" in resourcelist["metadata"]
                    and resourcelist["metadata"]["continue"]
                ):
                    continue_paging = True
                    params["continue"] = resourcelist["metadata"]["continue"]
                else:
                    continue_paging = False

    @overload
    def watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        raw: Literal[False] = False,
    ) -> AsyncGenerator[tuple[str, APIObject]]: ...

    @overload
    def watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        *,
        raw: Literal[True],
    ) -> AsyncGenerator[tuple[str, dict]]: ...

    @overload
    def watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        raw: bool = False,
    ) -> AsyncGenerator[tuple[str, APIObject | dict]]: ...

    async def watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        raw: bool = False,
    ) -> AsyncGenerator[tuple[str, APIObject | dict]]:
        """Watch a Kubernetes resource.

        After a 410 Gone the watch restarts from the current state, so existing
        objects arrive again as ``ADDED`` events and deletions during the gap are
        not reported. Any other ``ERROR`` event raises :class:`ServerError`.

        Args:
            kind: The kind of resource to watch.
            namespace: The namespace to watch the resource in.
            label_selector: The label selector to filter the resources by.
            field_selector: The field selector to filter the resources by.
            since: The resourceVersion to start the watch from.
            raw: If True, yield raw dictionaries instead of APIObject instances, default False.

        Returns:
            The event type and the resource of each event.
        """
        async for t, object in self.async_watch(
            kind,
            namespace=namespace,
            label_selector=label_selector,
            field_selector=field_selector,
            since=since,
            raw=raw,
        ):
            yield t, object

    @overload
    def async_watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        allow_unknown_type: bool = True,
        raw: Literal[False] = False,
    ) -> AsyncGenerator[tuple[str, APIObject]]: ...

    @overload
    def async_watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        allow_unknown_type: bool = True,
        *,
        raw: Literal[True],
    ) -> AsyncGenerator[tuple[str, dict]]: ...

    @overload
    def async_watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        allow_unknown_type: bool = True,
        raw: bool = False,
    ) -> AsyncGenerator[tuple[str, APIObject | dict]]: ...

    async def async_watch(
        self,
        kind: str,
        namespace: str | None = None,
        label_selector: str | dict | None = None,
        field_selector: str | dict | None = None,
        since: str | None = None,
        allow_unknown_type: bool = True,
        raw: bool = False,
    ) -> AsyncGenerator[tuple[str, APIObject | dict]]:
        """Watch a Kubernetes resource."""
        while True:
            restart_watch = False
            async with self.async_get_kind(
                kind,
                namespace=namespace,
                label_selector=label_selector,
                field_selector=field_selector,
                params={"resourceVersion": since} if since else None,
                watch=True,
                timeout=None,
                allow_unknown_type=allow_unknown_type,
            ) as (obj_cls, response):
                logger.debug(
                    f"Starting watch of {kind}{' at resourceVersion ' + since if since else ''}"
                )
                async for line in response.aiter_lines():
                    event = json.loads(line)
                    if event["type"] == "ERROR":
                        status = event["object"]
                        # A watch without a resourceVersion starts at the current
                        # state, so only a 410 for an explicit one can recover.
                        if status.get("code") == 410 and since:
                            restart_watch = True
                            logger.debug(
                                f"Got 410 Gone at resourceVersion {since}: "
                                f"restarting watch of {kind} from the current state"
                            )
                            since = None
                            break
                        raise ServerError(
                            status.get("message", "Watch failed"), status=status
                        )
                    if raw:
                        since = event["object"]["metadata"]["resourceVersion"]
                        yield event["type"], event["object"]
                        continue
                    obj = obj_cls(event["object"], api=self)
                    since = obj.metadata.resourceVersion
                    yield event["type"], obj
            if not restart_watch:
                return

    async def api_resources(self) -> list[dict]:
        """Get the Kubernetes API resources."""
        return await self.async_api_resources()

    async def async_api_resources(self) -> list[dict]:
        return (await self._async_api_resources_since(None))[1]

    def _next_api_resources_generation(self) -> int:
        with self._api_resources_cache_lock:
            return next(self._api_resources_generation)

    async def _async_api_resources_since(
        self, generation: int | None
    ) -> tuple[int, list[dict]]:
        """Get the API resources and the generation of their fetch.

        Fetch them again unless a fetch started after ``generation``.
        """
        # One lock per instance, so concurrent callers share one discovery, as client-go does
        # https://github.com/kubernetes/client-go/blob/v0.37.3/discovery/cached/memory/memcache.go#L112-L122
        # Not one per server: an anyio lock cannot be shared across event loops, so two
        # cold Api objects on one server, such as a sync and an async one, can both fetch.
        # Read the server once: reauthenticate() empties it while it runs.
        server = self.auth.server
        async with self._api_resources_lock:
            with self._api_resources_cache_lock:
                cached = self._api_resources_cache.get(server) if server else None
            if cached is None or (generation is not None and cached[0] <= generation):
                fetched = self._next_api_resources_generation()
                cached = (fetched, await self.async_api_resources_uncached())
                if server:
                    with self._api_resources_cache_lock:
                        current = self._api_resources_cache.get(server)
                        if current is None or current[0] < fetched:
                            self._api_resources_cache[server] = cached
            return cached

    async def async_api_resources_uncached(self) -> list[dict]:
        """Get the Kubernetes API resources."""
        resources = []
        async with self.call_api(
            method="GET", version="", base="/api", headers=DISCOVERY_ACCEPT_HEADERS
        ) as response:
            core_api_list = response.json()
        if _is_aggregated_discovery(response):
            resources.extend(_aggregated_discovery_resources(core_api_list["items"]))
        else:
            for version in core_api_list["versions"]:
                async with self.call_api(
                    method="GET", version="", base="/api", url=version
                ) as response:
                    resource = response.json()
                resources.extend(
                    [
                        {"version": version, **r}
                        for r in resource["resources"]
                        if "/" not in r["name"]
                    ]
                )
        async with self.call_api(
            method="GET", version="", base="/apis", headers=DISCOVERY_ACCEPT_HEADERS
        ) as response:
            api_list = response.json()
        if _is_aggregated_discovery(response):
            resources.extend(_aggregated_discovery_resources(api_list["items"]))
            return resources
        for api in sorted(api_list["groups"], key=lambda d: d["name"]):
            for api_version in sort_versions(
                api["versions"], key=lambda x: x["groupVersion"]
            ):
                version = api_version["groupVersion"]
                try:
                    async with self.call_api(
                        method="GET", version="", base="/apis", url=version
                    ) as response:
                        resource = response.json()
                except ServerError as e:
                    # 404: a new CRD's group is listed before it is served.
                    # 503: an aggregated API's backend is not ready.
                    if e.response is None or e.response.status_code not in (404, 503):
                        raise
                    logger.debug(f"Skipping unavailable API group {version}: {e}")
                    continue
                resources.extend(
                    [
                        {"version": version, **r}
                        for r in resource["resources"]
                        if "/" not in r["name"]
                    ]
                )
        return resources

    async def api_versions(self) -> AsyncGenerator[str]:
        """Get the Kubernetes API versions."""
        async for version in self.async_api_versions():
            yield version

    async def async_api_versions(self) -> AsyncGenerator[str]:
        async with self.call_api(method="GET", version="", base="/api") as response:
            core_api_list = response.json()
        for version in core_api_list["versions"]:
            yield version

        async with self.call_api(method="GET", version="", base="/apis") as response:
            api_list = response.json()
        for group in api_list["groups"]:
            for version in group["versions"]:
                yield version["groupVersion"]

    async def async_create(
        self,
        resources: list[APIObject],
        *,
        validate: ValidateOption = "ignore",
        dry_run: DryRunOption = "none",
        ordered: bool = False,
    ):
        creates = []
        for resource in resources:
            resource.api = self
            creates.append(
                functools.partial(
                    resource.async_create, validate=validate, dry_run=dry_run
                )
            )
        if ordered:
            for create_one in creates:
                await create_one()
            return
        async with anyio.create_task_group() as tg:
            for create_one in creates:
                tg.start_soon(create_one)

    async def create(
        self,
        resources: list[APIObject],
        *,
        validate: ValidateOption = "ignore",
        dry_run: DryRunOption = "none",
        ordered: bool = False,
    ):
        """Create resources in the Kubernetes cluster.

        Args:
            resources: The resources to create.
            ordered: Create one resource at a time, in list order, and stop at
                the first error. Use this when a resource needs one before it
                in the list, such as a Pod and its Namespace. By default all
                resources are created at the same time.

        Raises:
            ServerError: With ``ordered=True``, the error of the first
                resource that fails. The resources after it are not created.
        """
        # `validate` was dropped here rather than forwarded. Passing `dry_run`
        # through the same call has to fix that too, or a dry run through this
        # entry point would create for real.
        return await self.async_create(
            resources, validate=validate, dry_run=dry_run, ordered=ordered
        )

    async def async_apply(
        self,
        resources: list[APIObject],
        *,
        server_side: bool = False,
        force_conflicts: bool = False,
        validate: ValidateOption = "strict",
        dry_run: DryRunOption = "none",
        ordered: bool = False,
    ):
        """Use server-side apply to create or update resources."""
        # Pass `self`, for the same reason `async_create` does: the
        # request would otherwise go through whichever API the
        # resource is bound to, and the `api` argument of
        # `kr8s.apply()` would decide nothing.
        applies = [
            functools.partial(
                resource.async_apply,
                server_side=server_side,
                force_conflicts=force_conflicts,
                validate=validate,
                dry_run=dry_run,
                api=self,
            )
            for resource in resources
        ]
        if ordered:
            for apply_one in applies:
                await apply_one()
            return
        async with anyio.create_task_group() as tg:
            for apply_one in applies:
                tg.start_soon(apply_one)

    async def apply(
        self,
        resources: list[APIObject],
        *,
        server_side: bool = False,
        force_conflicts: bool = False,
        validate: ValidateOption = "strict",
        dry_run: DryRunOption = "none",
        ordered: bool = False,
    ):
        """Use server-side apply to create or update resources.

        Args:
            resources: The resources to apply.
            server_side: Use server-side apply.
            force_conflicts: Take ownership of fields another manager owns.
            validate: How the server treats unknown or duplicate fields.
            dry_run: Send the request as a dry run.
            ordered: Apply one resource at a time, in list order, and stop at
                the first error. Use this when a resource needs one before it
                in the list, such as a Pod and its Namespace. By default all
                resources are applied at the same time.

        Raises:
            ServerError: With ``ordered=True``, the error of the first
                resource that fails. The resources after it are not applied.
        """
        return await self.async_apply(
            resources,
            server_side=server_side,
            force_conflicts=force_conflicts,
            validate=validate,
            dry_run=dry_run,
            ordered=ordered,
        )

    @property
    def __version__(self) -> str:
        return f"kr8s/{__version__}"

    @property
    def namespace(self) -> str:
        """Get the default namespace."""
        assert self.auth.namespace
        return self.auth.namespace

    @namespace.setter
    def namespace(self, value):
        self.auth.namespace = value


def hash_kwargs(kwargs: dict):
    key_kwargs = copy.copy(kwargs)
    for key in key_kwargs:
        if isinstance(key_kwargs[key], dict):
            key_kwargs[key] = json.dumps(key_kwargs[key])
        elif isinstance(key_kwargs[key], httpx.Timeout):
            key_kwargs[key] = tuple(sorted(key_kwargs[key].as_dict().items()))
    return frozenset(key_kwargs.items())
