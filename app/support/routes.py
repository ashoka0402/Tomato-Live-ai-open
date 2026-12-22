from fastapi import APIRouter, Depends
from pydantic import AliasChoices, BaseModel, Field

from app.context import Ctx
from app.errors import ERROR_RESPONSES
from app.ratelimit import SUPPORT, rate_limit
from app.security import Principal, require_roles
from app.support.agent import answer
from app.support.tools import SupportTools

router = APIRouter(prefix="/api/support", tags=["support"], responses=ERROR_RESPONSES)


class AskIn(BaseModel):
    question: str = Field(min_length=2, max_length=1000,
                          validation_alias=AliasChoices("question", "message", "query"))
    order_id: str | None = Field(None, max_length=64, validation_alias=AliasChoices("order_id", "orderId"),
                                 description="Defaults to your latest active order")


class DelayOut(BaseModel):
    code: str
    reason: str
    is_late: bool
    minutes_past_promise: int


class AskOut(BaseModel):
    answer: str
    order_id: str | None
    status: str | None = Field(description="Read from the database, never from the model")
    intent: str
    source: str = Field(description="Intent source: 'llm' or 'rules'; all facts come from tools")
    delay: DelayOut | None
    eta_minutes: int | None
    tool_calls: list[dict]


@router.post("/ask", response_model=AskOut, summary="'Where is my order?' / 'Why is it late?'",
             dependencies=[rate_limit(SUPPORT)])
async def ask(body: AskIn, ctx: Ctx, user: Principal = Depends(require_roles("customer", "admin"))):
    return await answer(ctx, SupportTools(ctx, user), body.question, body.order_id)
