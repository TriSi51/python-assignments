import json
import logging
from collections.abc import AsyncIterator
from typing import Any

from core_engine.chat.citations import CitationFilter
from core_engine.chat.document import Document
from core_engine.chat.index import IndexCache
from core_engine.chat.llm import Llm, LlmError, RoundEnd
from core_engine.chat.tools import TOOLS, Toolbox
from core_engine.config import EngineSettings
from core_engine.schemas import ChatRequest

log = logging.getLogger("core_engine.chat")

Event = tuple[str, dict[str, Any]]
QUOTE_CHARS = 120
PREAMBLE_CHARS = 400

SYSTEM_PROMPT = """You answer questions about one scientific paper, which the user is reading \
next to this chat. You cannot see the paper until you use the tools:

- get_outline: the sections, with their ids and paragraph refs.
- search_document: where the paper talks about something (meaning or exact terms).
- read_passages: the actual text of paragraphs or of a section.

How to work:
1. If the place is clear from the outline (e.g. "the introduction"), read that section. If not, \
search. For a question that needs several places, look each one up and read it.
2. Answer only from paragraphs you have read. If they don't contain the answer, say so.
3. After each claim, cite the paragraph it comes from with its ref in brackets, e.g. [p_0012]. \
Cite only refs you have read.
4. Do not write anything before you have read the evidence: use the tools first.
5. Write Markdown. Put math in $...$ (inline) or $$...$$ (display). Be concise: the reader has \
the paper open."""


class ChatService:
    def __init__(self, settings: EngineSettings, llm: Llm, cache: IndexCache) -> None:
        """
        Settings: limits such as the maximum number of tool rounds,
        llm: client
        cache; search index of each paper, wont rebuilt on every question
        """

        self.settings = settings
        self.llm = llm
        self.cache = cache

    @staticmethod
    def _visible(cites: CitationFilter, text: str, answered: bool) -> str:
        return _strip_start(cites.feed(text), answered)

    async def answer(self, req: ChatRequest, doc: Document) -> AsyncIterator[Event]:
        index = await self.cache.get(req.document_ref, req.conversion_job_id, doc)
        tools = Toolbox(
            index,
            self.cache,
            results=self.settings.chat_search_results,
            read_chars=self.settings.chat_read_max_chars,
        )
        messages: list[dict[str, Any]] = [{"role": "system", "content": SYSTEM_PROMPT}]
        for m in req.messages[:-1]:
            messages.append({"role": m.role, "content": m.content})
        question = req.messages[-1].content
        if highlighted := tools.focus(req.focus_paragraph_refs):
            question += (
                "\n\nThe reader highlighted these paragraphs (already read for you):\n\n"
                + highlighted
            )
        messages.append({"role": "user", "content": question})

        cites = CitationFilter(lambda ref: doc.get(ref) is not None)
        usage = {"input_tokens": 0, "output_tokens": 0}
        rounds = self.settings.chat_max_tool_rounds
        answered = False
        try:
            for round_no in range(rounds + 1):
                last = round_no == rounds
                text: list[str] = []
                held: list[str] = [] 
                streaming = last
                end = RoundEnd()
                async for chunk in self.llm.stream(
                    messages, tools=None if last else TOOLS, max_tokens=req.options.max_tokens
                ):
                    if isinstance(chunk, RoundEnd):
                        end = chunk
                        break
                    text.append(chunk)
                    if not streaming:
                        held.append(chunk)
                        if sum(map(len, held)) < PREAMBLE_CHARS:
                            continue
                        streaming, chunk = True, "".join(held)
                    if visible := self._visible(cites, chunk, answered):
                        answered = True
                        yield "delta", {"text": visible}
                for k in usage:
                    usage[k] += end.usage.get(k, 0)
                if end.tool_calls and not last:
                    if held and not streaming:
                        log.info("chat.preamble_dropped %r", "".join(held)[:120])
                else:
                    tail = "".join(held) if held and not streaming else ""
                    if tail and (visible := self._visible(cites, tail, answered)):
                        answered = True
                        yield "delta", {"text": visible}
                    break
                messages.append(
                    {
                        "role": "assistant",
                        "content": "".join(text) or None,
                        "tool_calls": [
                            {
                                "id": c.id,
                                "type": "function",
                                "function": {"name": c.name, "arguments": c.arguments or "{}"},
                            }
                            for c in end.tool_calls
                        ],
                    }
                )
                for call in end.tool_calls:
                    result = await tools.call(call.name, call.arguments)
                    log.info("chat.tool name=%s args=%s", call.name, call.arguments[:200])
                    messages.append({"role": "tool", "tool_call_id": call.id, "content": result})
        except LlmError as exc:
            log.warning("chat.llm_failed code=%s: %s", exc.code, exc)
            if tail := cites.finish():
                yield "delta", {"text": tail}
            yield "error", {"code": exc.code, "message": str(exc)}
            return

        if tail := cites.finish():
            yield "delta", {"text": tail}
        citations = []
        for ref in cites.cited:
            if ref not in tools.read:
                log.info("chat.citation_dropped ref=%s (not read)", ref)
                continue
            p = doc.get(ref)
            if p is not None:
                quote = p.text if len(p.text) <= QUOTE_CHARS else p.text[: QUOTE_CHARS - 1] + "…"
                citations.append({"paragraph_ref": ref, "quote": quote})
        yield "done", {"citations": citations, "usage": usage}


def _strip_start(text: str, answered: bool) -> str:
    return text if answered else text.lstrip()


def sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
