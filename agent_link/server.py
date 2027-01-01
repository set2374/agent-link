"""Loopback-only HTTP service, one authenticated address per peer."""

import json
import ntpath
import os
import secrets
from contextlib import asynccontextmanager
from pathlib import Path, PureWindowsPath
from uuid import uuid4

from a2a.server.request_handlers import RequestHandler
from a2a.server.routes.common import DefaultServerCallContextBuilder
from a2a.server.routes.jsonrpc_routes import create_jsonrpc_routes
from a2a.types import a2a_pb2 as pb
from a2a.utils.errors import InvalidParamsError, UnsupportedOperationError
from filelock import FileLock
from google.protobuf.json_format import MessageToDict
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.responses import JSONResponse
from starlette.routing import Route

from .mailbox import NAME, Mailbox, Send
from .wake import WebhookWakeAdapter


def valid_peer(peer: str):
    # Device names remain reserved on Windows even with a .token suffix.
    if not isinstance(peer, str) or not NAME.fullmatch(peer):
        return False
    path = peer + ".token"
    if hasattr(ntpath, "isreserved"):
        return not ntpath.isreserved(path)
    return not PureWindowsPath(path).is_reserved()  # Python 3.12


def initialize(folder: Path, peers: list[str]):
    if (
        not 2 <= len(peers) <= 64
        or len(set(peers)) != len(peers)
        or not all(valid_peer(x) for x in peers)
    ):
        raise ValueError("Choose 2–64 distinct lowercase peer names")
    folder.mkdir(parents=True, mode=0o700, exist_ok=False)
    for peer in peers:
        with (folder / (peer + ".token")).open("x") as f:
            f.write(secrets.token_urlsafe(32))
    (folder / "peers.json").write_text(json.dumps(peers))


class Receive(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    after: int = Field(default=0, ge=0, le=2**63 - 1)
    seconds: int = Field(default=0, ge=0, le=60)
    reply_to: str | None = None


class Context(DefaultServerCallContextBuilder):
    def build(self, request):
        context = super().build(request)
        context.state["peer"] = request.state.peer
        context.state["headers"].pop("authorization", None)
        return context


class Delivery(RequestHandler):
    """A2A message-only skill. Return a receipt, not a model response."""

    def __init__(self, box, target):
        self.box, self.target = box, target

    async def on_message_send(self, params, context):
        m = params.message
        if (
            m.role != pb.ROLE_USER
            or m.task_id
            or len(m.parts) != 1
            or not m.parts[0].text
            or params.tenant
            or m.reference_task_ids
            or m.extensions
        ):
            raise InvalidParamsError(message="One text part and a user role required")
        if params.HasField("configuration") and params.configuration.HasField(
            "task_push_notification_config"
        ):
            raise UnsupportedOperationError()
        try:
            result = await self.box.send(
                context.state["peer"],
                Send(
                    to=[self.target],
                    request_id=m.message_id,
                    text=m.parts[0].text,
                    context=m.context_id or None,
                ),
            )
        except ValueError as e:
            raise InvalidParamsError(message="Invalid delivery or conflicting message ID") from e
        receipt = result["receipts"][0]
        return pb.Message(
            message_id=uuid4().hex,
            role=pb.ROLE_AGENT,
            context_id=receipt["context"],
            parts=[pb.Part(text="Stored for delivery. Receipt " + receipt["id"])],
            metadata={"deliveryId": receipt["id"]},
        )

    async def unsupported(self, *args, **kwargs):
        raise UnsupportedOperationError()

    async def no_stream(self, *args, **kwargs):
        raise UnsupportedOperationError()
        yield  # async generator required by the SDK

    on_message_send_stream = on_subscribe_to_task = no_stream
    on_get_task = on_list_tasks = on_cancel_task = on_get_extended_agent_card = unsupported
    on_create_task_push_notification_config = on_list_task_push_notification_configs = unsupported
    on_get_task_push_notification_config = on_delete_task_push_notification_config = unsupported


def card(peer, url):
    return MessageToDict(
        pb.AgentCard(
            name=peer,
            description="Local authenticated text mailbox",
            version="0.1.0",
            capabilities=pb.AgentCapabilities(),
            supported_interfaces=[
                pb.AgentInterface(url=url, protocol_binding="JSONRPC", protocol_version="1.0")
            ],
            security_schemes={
                "token": pb.SecurityScheme(
                    http_auth_security_scheme=pb.HTTPAuthSecurityScheme(scheme="Bearer")
                )
            },
            security_requirements=[pb.SecurityRequirement(schemes={"token": pb.StringList()})],
            default_input_modes=["text/plain"],
            default_output_modes=["text/plain"],
            skills=[
                pb.AgentSkill(
                    id="deliver",
                    name="Deliver text",
                    description="Store one message and issue a receipt",
                    tags=["messaging"],
                )
            ],
        )
    )


def create_app(
    folder: Path,
    port: int,
    *,
    wake_config: Path | None = None,
    wake_adapter: WebhookWakeAdapter | None = None,
):
    if os.name == "posix" and folder.stat().st_mode & 0o077:
        raise ValueError("State directory must be private (0700)")
    peers = json.loads((folder / "peers.json").read_text())
    if not all(valid_peer(p) for p in peers):
        raise ValueError("Invalid peer configuration")
    keys = {p: ("Bearer " + (folder / f"{p}.token").read_text().strip()).encode() for p in peers}
    if len(set(keys.values())) != len(peers) or any(len(v) < 40 for v in keys.values()):
        raise ValueError("Missing or duplicate credentials")
    resolved_adapter = wake_adapter
    if resolved_adapter is None:
        cfg_path = wake_config if wake_config is not None else folder / "wake.json"
        if cfg_path.exists():
            resolved_adapter = WebhookWakeAdapter.from_file(cfg_path)
        elif wake_config is not None:
            raise ValueError("Wake configuration file not found")
    box = Mailbox(folder / "mail.sqlite", set(peers), wake_adapter=resolved_adapter)

    @asynccontextmanager
    async def lifetime(app):
        with FileLock(str(folder / "server.lockfile"), timeout=0):
            try:
                yield
            finally:
                if resolved_adapter is not None:
                    await resolved_adapter.close()
                box.db.close()

    async def discovery(request):
        peer = request.path_params["peer"]
        if peer not in keys:
            return JSONResponse({"error": "No such destination"}, 404)
        return JSONResponse(card(peer, f"http://127.0.0.1:{port}/agents/{peer}/rpc"))

    async def api(request):
        who = request.state.peer
        op = request.path_params["op"]
        try:
            data = await request.json()
            if op == "agents":
                out = {"agents": sorted(peers), "self": who}
            elif op == "send":
                out = await box.send(who, Send.model_validate(data))
            elif op == "receive":
                req = Receive.model_validate(data)
                out = {"peer_data": await box.receive(who, **req.model_dump())}
            elif (
                op in ("ack", "status")
                and isinstance(data, dict)
                and isinstance(data.get("id"), str)
            ):
                out = (box.acknowledge if op == "ack" else box.status)(who, data["id"])
            elif op == "diagnostics":
                out = (
                    resolved_adapter.diagnostics.snapshot(peer=who)
                    if resolved_adapter is not None
                    else {"counters": {}, "deliveries": []}
                )
            else:
                raise ValueError("Invalid operation")
            return JSONResponse(out)
        except (ValidationError, json.JSONDecodeError, UnicodeError):
            return JSONResponse({"error": "Invalid parameters"}, 400)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, 400)

    routes = [
        Route("/v1/{op}", api, methods=["POST"]),
        Route("/agents/{peer}/.well-known/agent-card.json", discovery),
    ]
    for peer in peers:
        routes.extend(create_jsonrpc_routes(Delivery(box, peer), f"/agents/{peer}/rpc", Context()))
    app = Starlette(routes=routes, lifespan=lifetime)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])

    async def authenticate(request, call_next):
        headers = request.headers
        token = headers.get("authorization", "").encode("latin1")
        request.state.peer = next(
            (p for p, k in keys.items() if secrets.compare_digest(token, k)), None
        )
        if "origin" in headers or not request.state.peer:
            return JSONResponse(
                {"error": "Bearer credentials required"},
                401,
                headers={"WWW-Authenticate": "Bearer"},
            )
        if request.method == "POST":
            length = headers.get("content-length", "")
            if (
                "transfer-encoding" in headers
                or not length.isdigit()
                or len(length) > 6
                or int(length) > 65536
            ):
                return JSONResponse({"error": "Fixed length up to 64 KiB required"}, 413)
        result = await call_next(request)
        result.headers["Cache-Control"] = "no-store"
        return result

    app.add_middleware(BaseHTTPMiddleware, dispatch=authenticate)
    return app
