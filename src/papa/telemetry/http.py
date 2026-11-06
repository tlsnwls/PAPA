"""Small JSON HTTP transport. No redirects, automatic retries, or payload logging."""

import json
import ssl
import urllib.error
import urllib.request

from papa.errors import ObservationError


class HttpError(ObservationError):
    def __init__(self, status, method):
        self.status = status
        super().__init__(f"HTTP {status} during {method}")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class JsonTransport:
    def __init__(self, base_url, timeout=5, context=None, token_reader=None):
        self.base_url = base_url.rstrip("/")
        self.timeout, self.token_reader = timeout, token_reader
        self.opener = urllib.request.build_opener(NoRedirect(), urllib.request.HTTPSHandler(context=context or ssl.create_default_context()))

    def request(self, method, path, body=None, content_type="application/json"):
        headers = {"Accept": "application/json"}
        if self.token_reader:
            token = self.token_reader().strip()
            if not token or "\n" in token or "\r" in token:
                raise ObservationError("invalid bearer token file")
            headers["Authorization"] = f"Bearer {token}"
        data = None
        if body is not None:
            data = json.dumps(body, allow_nan=False).encode()
            headers["Content-Type"] = content_type
        request = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                raw = response.read(16 * 1024 * 1024 + 1)
            if len(raw) > 16 * 1024 * 1024:
                raise ObservationError("HTTP response size limit exceeded")
            result = json.loads(raw)
            if not isinstance(result, dict):
                raise ObservationError("expected JSON object response")
            return result
        except urllib.error.HTTPError as exc:
            exc.close()
            raise HttpError(exc.code, method) from None
        except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            # Exception text may contain credentials, query contents or host details.
            raise ObservationError(f"HTTP transport failed: {type(exc).__name__}") from None
