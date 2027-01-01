#!/usr/bin/env python3
"""Mint a GitHub App installation token for the S1 reviewer App.

Owner-operations tooling: it depends on the owner's local App sidecar
record and the private ``shimpeiws/coding-worker-smoke`` installation —
it cannot run for a public reader.

Reads the local App sidecar record
(``~/.config/coding-worker/github-apps/s1-reviewer.json`` by default,
overridable with ``--config <path>``), builds an RS256 App JWT signed
with the recorded private key via ``openssl``, exchanges it for an
installation token, and prints the minted credential envelope to
stdout:

.. code-block:: json

    {"kind":"github_app_installation","token":"ghs_…",
     "actor":"<app-slug>[bot]","permissions":{"pull_requests":"write",…},
     "expires_at":<unix-seconds>}

The envelope is the minted-credential form the ``command:`` provider
contract accepts (#836): an installation token cannot answer REST
``/user`` and cannot introspect its own permission set, so the mint
ships what the ``access_tokens`` response observed — the effective
permission map and expiry — beside the secret. ``actor`` is the App's
proven identity surface: the slug ``GET /app`` reports under the App
JWT, with the ``[bot]`` suffix the token's GraphQL ``viewer`` login
carries.

This is the resolver behind the ``review`` role's ``command:``
credential slot: the credential boundary runs this argv per
resolution, so every consumer receives a fresh token inside its
one-hour lifetime. Diagnostics go to stderr; only the envelope reaches
stdout. No key or token material is ever written to disk or logged.
"""

import argparse
import base64
import json
import subprocess
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

API = "https://api.github.com"
DEFAULT_CONFIG = Path.home() / ".config/coding-worker/github-apps/s1-reviewer.json"


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def die(msg: str) -> "SystemExit":
    print(f"mint-app-token: {msg}", file=sys.stderr)
    return SystemExit(1)


def app_jwt(app_id: str, private_key_path: Path) -> str:
    now = int(time.time())
    header = {"alg": "RS256", "typ": "JWT"}
    payload = {"iat": now - 60, "exp": now + 540, "iss": str(app_id)}
    signing_input = (
        b64url(json.dumps(header, separators=(",", ":")).encode())
        + "."
        + b64url(json.dumps(payload, separators=(",", ":")).encode())
    )
    proc = subprocess.run(
        [
            "openssl", "dgst", "-sha256", "-sign", str(private_key_path),
        ],
        input=signing_input.encode(),
        capture_output=True,
    )
    if proc.returncode != 0:
        raise die(f"openssl signing failed: {proc.stderr.decode(errors='replace').strip()}")
    return signing_input + "." + b64url(proc.stdout)


def api_request(method, path, authorization, data):
    req = urllib.request.Request(
        f"{API}{path}",
        method=method,
        headers={
            "Authorization": f"Bearer {authorization}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
        data=data,
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:300]
        raise die(f"{method} {path} failed: HTTP {e.code}: {detail}")


def app_slug(jwt: str) -> str:
    # `GET /app` under the App JWT is the App's own identity read —
    # the slug the installation token's `viewer` login carries as
    # `<slug>[bot]`.
    body = api_request("GET", "/app", jwt, None)
    slug = body.get("slug")
    if not isinstance(slug, str) or not slug:
        raise die("GET /app response carried no slug")
    return slug


def mint_token(jwt: str, installation_id: str) -> dict:
    body = api_request(
        "POST", f"/app/installations/{installation_id}/access_tokens", jwt, b"{}"
    )
    token = body.get("token")
    if not token:
        raise die("access_tokens response carried no token")
    return body


def envelope(body: dict, slug: str) -> dict:
    # `permissions` is the mint's grant assertion — the token's
    # effective permission set as the host minted it. `expires_at` is
    # the asserted expiry floor the probe checks before spending a
    # host call.
    permissions = body.get("permissions")
    if not isinstance(permissions, dict):
        raise die("access_tokens response carried no permissions map")
    granted = {
        domain: level
        for domain, level in permissions.items()
        if isinstance(level, str) and level != "none"
    }
    out = {
        "kind": "github_app_installation",
        "token": body["token"],
        "actor": f"{slug}[bot]",
        "permissions": granted,
    }
    expires_at = body.get("expires_at")
    if isinstance(expires_at, str) and expires_at:
        out["expires_at"] = int(
            datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
            .astimezone(timezone.utc)
            .timestamp()
        )
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = parser.parse_args()

    try:
        record = json.loads(args.config.read_text())
    except OSError as e:
        raise die(f"cannot read config {args.config}: {e}")
    except json.JSONDecodeError as e:
        raise die(f"config {args.config} is not valid JSON: {e}")

    app_id = record.get("app_id")
    installation_id = record.get("installation_id")
    key_path = record.get("private_key_path")
    if not all(isinstance(v, (str, int)) and str(v) for v in (app_id, installation_id)):
        raise die("config must carry app_id and installation_id")
    if not isinstance(key_path, str) or not key_path:
        raise die("config must carry private_key_path")
    # The sidecar convention records the PEM relative to the config
    # file's directory; an absolute path is accepted as recorded.
    pem = Path(key_path).expanduser()
    if not pem.is_absolute():
        pem = args.config.parent / pem
    if not pem.is_file():
        raise die(f"private key not found at {pem}")

    jwt = app_jwt(app_id, pem)
    slug = app_slug(jwt)
    body = mint_token(jwt, installation_id)
    print(json.dumps(envelope(body, slug), separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
