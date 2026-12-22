import json

from fastapi import APIRouter, Header, Request
from pydantic import BaseModel, ValidationError

from app.context import Ctx
from app.errors import ERROR_RESPONSES, AppError
from app.payments.service import PaymentEvent, process_event
from app.payments.signature import verify

router = APIRouter(prefix="/api/payments", tags=["payments"], responses=ERROR_RESPONSES)


def _inline_schema(model: type[BaseModel]) -> dict:
    """The handler parses the raw bytes itself (they are what was signed), so the request
    body is described to OpenAPI by hand, with nested models inlined."""
    schema = model.model_json_schema()
    definitions = schema.pop("$defs", {})

    def inline(node):
        if isinstance(node, dict):
            if "$ref" in node:
                return inline(definitions[node["$ref"].rsplit("/", 1)[-1]])
            return {key: inline(value) for key, value in node.items()}
        return [inline(value) for value in node] if isinstance(node, list) else node

    return inline(schema)


MAX_BODY = 64 * 1024


class WebhookOut(BaseModel):
    received: bool
    duplicate: bool
    order_id: str
    payment_status: str


@router.post(
    "/webhook",
    response_model=WebhookOut,
    summary="Signed payment events from the (mock) provider",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {
                "schema": _inline_schema(PaymentEvent),
                "example": {"id": "evt_123", "type": "payment.succeeded",
                            "data": {"order_id": "ord_...", "amount": 440}},
            }},
        }
    },
)
async def webhook(
    request: Request,
    ctx: Ctx,
    x_signature: str | None = Header(
        None, alias="X-Signature", description="t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw body>')>"
    ),
):
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_BODY:
            raise AppError(413, "PAYLOAD_TOO_LARGE", "Webhook body too large")
        body.extend(chunk)
    raw = bytes(body)
    s = ctx.settings
    signature = verify(x_signature, raw, s.payment_webhook_secret, s.payment_signature_tolerance_seconds)
    try:
        payload = json.loads(raw)
        event = PaymentEvent.model_validate(payload)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise AppError(400, "INVALID_JSON", "Request body is not valid JSON") from None
    except ValidationError as exc:
        details = [{"field": ".".join(map(str, e["loc"])), "message": e["msg"]} for e in exc.errors()]
        raise AppError(422, "VALIDATION_ERROR", "Invalid payment event", details) from None
    return await process_event(ctx, signature, event, payload)
