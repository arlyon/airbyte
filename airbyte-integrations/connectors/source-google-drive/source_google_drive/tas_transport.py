#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

"""HTTP transport for Google's discovery client; TAS delegates provider auth."""

import logging
import re
from typing import Mapping
from urllib.parse import urlsplit

import httplib2


_LOG = logging.getLogger(__name__)
_DRIVE_PATH = re.compile(r"/drive/v3/files(?:/[A-Za-z0-9_-]{1,128}(?:/export)?)?")
_GOOGLE_HOSTS = {"www.googleapis.com", "drive.googleapis.com"}
_REQUEST_HEADERS = {"accept", "content-type", "if-match", "if-none-match", "if-modified-since", "range", "user-agent"}
_RESPONSE_HEADERS = {
    "content-type",
    "content-range",
    "content-length",
    "accept-ranges",
    "etag",
    "last-modified",
    "retry-after",
    "link",
}


class TasTransport:
    """Implement the subset of httplib2.Http used by Drive's list and media requests."""

    def __init__(self, origin: str, token: str, client: httplib2.Http | None = None) -> None:
        parsed = urlsplit(origin)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in ("", "/")
            or parsed.query
            or parsed.fragment
            or re.search(r"[\s\\]", origin)
        ):
            raise ValueError("Invalid TAS proxy HTTPS origin")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{43,562}", token):
            raise ValueError("Invalid TAS proxy token")
        self._origin = f"https://{parsed.netloc}"
        self._token = token
        self._client = client if client is not None else httplib2.Http(timeout=30, proxy_info=None)
        self._client.follow_redirects = False

    def request(
        self,
        uri: str,
        method: str = "GET",
        body: bytes | str | None = None,
        headers: Mapping[str, str] | None = None,
        **kwargs: object,
    ) -> tuple[httplib2.Response, bytes]:
        upstream = urlsplit(uri)
        if (
            upstream.scheme != "https"
            or upstream.hostname not in _GOOGLE_HOSTS
            or upstream.port not in (None, 443)
            or upstream.username is not None
            or upstream.password is not None
            or upstream.fragment
            or not _DRIVE_PATH.fullmatch(upstream.path)
            or method not in ("GET", "HEAD")
            or body is not None
        ):
            raise ValueError("Drive request is outside the TAS transport contract")
        target = f"{self._origin}/proxy/google-drive{upstream.path}"
        if upstream.query:
            target += f"?{upstream.query}"
        outbound = {key.lower(): value for key, value in (headers or {}).items() if key.lower() in _REQUEST_HEADERS}
        outbound["authorization"] = f"Bearer {self._token}"
        outbound["accept-encoding"] = "identity"
        try:
            response, data = self._client.request(target, method=method, headers=outbound, redirections=0)
        except (httplib2.HttpLib2Error, OSError) as exc:
            # Do not propagate broker request details into Airbyte logs or error metadata.
            _LOG.debug("TAS Drive transport failed: %s", type(exc).__name__)
            raise OSError("TAS Drive transport failed") from None
        if 300 <= response.status < 400 and response.status != 304:
            raise OSError("Unexpected redirect from TAS Drive proxy")
        safe = httplib2.Response(
            {"status": str(response.status), **{key.lower(): value for key, value in response.items() if key.lower() in _RESPONSE_HEADERS}}
        )
        safe.reason = response.reason
        return safe, data

    def close(self) -> None:
        self._client.close()
