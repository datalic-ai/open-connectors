"""TLS contexts that check a certificate against a name other than the address dialled.

Through an SSH tunnel a driver dials ``127.0.0.1:<local port>``, but the database's certificate names its real host.
A context from :func:`named_context` sends that real name (SNI) and verifies the certificate against it, whatever
``server_hostname`` the driver passes when it wraps the socket.
"""
from __future__ import annotations

import ssl
from typing import Any, Optional


class _NamedContext(ssl.SSLContext):
    """An SSLContext whose wrapped sockets and memory BIOs always use ``server_name``."""

    server_name: Optional[str] = None

    def wrap_socket(self, sock: Any, *args: Any, server_hostname: Optional[str] = None, **kw: Any) -> Any:  # type: ignore[override]
        return super().wrap_socket(sock, *args, server_hostname=self.server_name or server_hostname, **kw)

    def wrap_bio(self, incoming: Any, outgoing: Any, server_side: bool = False,  # type: ignore[override]
                 server_hostname: Optional[str] = None, session: Any = None) -> Any:
        return super().wrap_bio(incoming, outgoing, server_side, self.server_name or server_hostname, session)


def named_context(server_name: Optional[str], cafile: Optional[str] = None, *, check_hostname: bool = True) -> ssl.SSLContext:
    """A verifying client context (system CAs, or ``cafile``) that checks the certificate against ``server_name``.

    With ``server_name`` None it behaves like :func:`ssl.create_default_context`.
    """
    ctx = _NamedContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.server_name = server_name or None
    ctx.check_hostname = check_hostname
    ctx.verify_mode = ssl.CERT_REQUIRED
    if cafile:
        ctx.load_verify_locations(cafile=cafile)
    else:
        ctx.load_default_certs(ssl.Purpose.SERVER_AUTH)
    return ctx
