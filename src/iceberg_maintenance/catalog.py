"""The REST catalog this job talks to, with every HTTP call bounded in time.

PyIceberg's `RestCatalog` sends every request through a `requests.Session` and
passes no timeout, and `requests` has no default one: a connection the far end
stopped answering without closing (a half-open TCP connection after a node
stall, a proxy that accepted and went quiet) blocks the call forever. The
retries in `maintenance` (`CatalogPatience`, `commit_swap`) only act on an
exception, so a read that hangs never becomes one: the nightly run, and with
`concurrencyPolicy: Forbid` every night after it, stops there.

`BoundedRestCatalog` gives that session a default timeout
(`CATALOG_HTTP_TIMEOUT_SECONDS`), applied to connecting and to each wait for
the next bytes of a response. It is a wait for *silence*, not a cap on a slow
but progressing answer. When it fires, `requests` raises `Timeout` (or
`ConnectionError`, if the silence falls inside the body), both of which are
already `_UNAVAILABLE_CATALOG`, so the existing retries treat a hang exactly
like a refused connection.

The hook is `RestCatalog._config_headers`, a private method: it is the first
thing `_create_session` does to a new session, before the OAuth2 token request
that the same method makes while attaching the auth manager, so the timeout is
in place for the token call too, and for the separate session `_fetch_config`
opens. That is safe only because pyiceberg is pinned exactly (see
pyproject.toml); `tests/test_catalog_http.py` drives a real `RestCatalog`
against a local stub server and fails if a future version stops calling it.

What it does not bound: name resolution (`getaddrinfo` runs before the connect
timeout starts), and requests under SigV4 signing, which mounts its own adapter
on the catalog URI and would win over these (off on a box; do not turn it on
without bounding that adapter too).

Loading it through `py-catalog-impl` also changes one thing about
`load_catalog`: it hands the class the given properties only, without merging
`PYICEBERG_CATALOG__BOX__*` variables or `.pyiceberg.yaml`, and refuses a `type`
from them. This job is configured by its own variables (config.py), so nothing
is lost, but do not configure the catalog through PyIceberg's.
"""

from typing import Any

from pyiceberg.catalog.rest import RestCatalog
from requests import PreparedRequest, Response, Session
from requests.adapters import HTTPAdapter

from .config import Config

# The property this module reads its timeout from. Namespaced so it can never
# mean anything to PyIceberg or the catalog server.
HTTP_TIMEOUT = "iceberg-maintenance.http-timeout-seconds"
# Mirrors config.py, for a caller that builds the catalog without a Config.
DEFAULT_HTTP_TIMEOUT_SECONDS = 60.0


class _TimeoutAdapter(HTTPAdapter):
    """An adapter that supplies `timeout` when the caller passed none."""

    def __init__(self, timeout: float):
        super().__init__()
        self.timeout = timeout

    def send(
        self,
        request: PreparedRequest,
        stream: bool = False,
        timeout: Any = None,
        verify: bool | str = True,
        cert: Any = None,
        proxies: Any = None,
    ) -> Response:
        return super().send(
            request,
            stream=stream,
            timeout=self.timeout if timeout is None else timeout,
            verify=verify,
            cert=cert,
            proxies=proxies,
        )


class BoundedRestCatalog(RestCatalog):
    """`RestCatalog` whose HTTP calls give up after a bounded silence."""

    def __init__(self, name: str, **properties: str):
        # Read before `super().__init__`, which already makes requests (the
        # token and the config), and kept off `self.properties`, which the
        # server's config response may override.
        self._http_timeout = float(
            properties.get(HTTP_TIMEOUT, DEFAULT_HTTP_TIMEOUT_SECONDS)
        )
        super().__init__(name, **properties)

    def _config_headers(self, session: Session) -> None:
        super()._config_headers(session)
        adapter = _TimeoutAdapter(self._http_timeout)
        session.mount("http://", adapter)
        session.mount("https://", adapter)


def catalog_properties(cfg: Config) -> dict[str, str]:
    """What `load_catalog` is given to open the box's catalog."""
    return {
        "py-catalog-impl": f"{__name__}.{BoundedRestCatalog.__name__}",
        "uri": cfg.catalog_uri,
        "warehouse": cfg.warehouse,
        "credential": cfg.credential,
        "oauth2-server-uri": cfg.oidc_token_url,
        HTTP_TIMEOUT: str(cfg.catalog_http_timeout_seconds),
    }
