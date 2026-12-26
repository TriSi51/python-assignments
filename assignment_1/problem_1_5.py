import asyncio
import hashlib
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from sciencechat.integrations.core_engine import (
    CoreEngine,
    CoreEngineNotFoundError,
    CoreEngineRejectedError,
    CoreEngineUnavailableError,
)
from sciencechat.integrations.core_engine.schemas import ConversionResult, WebhookEvent
from sciencechat.modules.documents.jobs import PROCESS_DOCUMENT, conversion_key, enqueue_ingest
from sciencechat.modules.documents.models import Document, DocumentStatus
from sciencechat.modules.documents.pages import UnreadablePdfError, count_pages
from sciencechat.modules.documents.repository import DocumentRepository
from sciencechat.modules.paragraphs.models import ParagraphKind
from sciencechat.modules.paragraphs.repository import ParagraphRepository
from sciencechat.modules.usage.models import UsageKind
from sciencechat.modules.usage.plans import PlanRepository
from sciencechat.modules.usage.service import UsageService
from sciencechat.shared.config import Settings
from sciencechat.shared.db import utcnow
from sciencechat.shared.events import EventPublisher, document_channel
from sciencechat.shared.ids import uuid7
from sciencechat.shared.jobs import JobQueue
from sciencechat.shared.logging import get_logger
from sciencechat.shared.metrics import DOCUMENTS
from sciencechat.shared.storage import Storage

log = get_logger(__name__)

STATUS_EVENT = "status"

# Engine/pipeline error code -> what the user sees.
USER_MESSAGES = {
    "pdf.encrypted": "This PDF is password-protected. Remove the password and upload it again.",
    "pdf.corrupt": "We couldn't read this PDF. It may be damaged or not a real PDF.",
    "pdf.too_many_pages": "This PDF has more pages than we can process.",
    "document.no_text": "We couldn't find any text in this PDF.",
    "core.unavailable": "The conversion service is unavailable right now. Please retry shortly.",
    "unavailable": "The conversion service is unavailable right now. Please retry shortly.",
    "core.timeout": "Conversion took too long and was stopped. Please retry.",
    "core.job_not_found": "The conversion was lost on the server side. Please retry.",
}
DEFAULT_MESSAGE = "Conversion failed. Please retry."


def status_payload(doc: Document) -> dict[str, Any]:
    return {
        "id": str(doc.id),
        "status": doc.status.value,
        "progress": doc.progress,
        "page_count": doc.page_count,
        "error_code": doc.error_code,
        "error_message": doc.error_message,
        "speech_requested_at": doc.speech_requested_at.isoformat()
        if doc.speech_requested_at
        else None,
    }


@dataclass(frozen=True)
class PollReport:
    requeued: int = 0
    ingest_enqueued: int = 0
    failed: int = 0
    still_running: int = 0


class ConversionPipeline:
    def __init__(
        self,
        session: AsyncSession,
        settings: Settings,
        storage: Storage,
        jobs: JobQueue,
        core: CoreEngine,
        events: EventPublisher,
    ) -> None:
        self.session = session
        self.settings = settings
        self.storage = storage
        self.jobs = jobs
        self.core = core
        self.events = events
        self.docs = DocumentRepository(session)

    # ------------------------------------------------------------ 1. submit
    async def submit(self, document_id: uuid.UUID) -> None:
        doc = await self.docs.get_internal(document_id)
        if doc is None or doc.status != DocumentStatus.QUEUED:
            log.info("conversion.submit_skipped", document_id=str(document_id))
            return
        key = conversion_key(doc)
        storage_key = doc.storage_key
        limit = (await PlanRepository(self.session).of_user(doc.owner_id)).max_pages_per_doc
        # Don't hold a transaction open across the HTTP calls (storage, engine). Rollback
        # expires loaded rows, so only plain values captured above are used until re-read.
        await self.session.rollback()

        if limit is not None and (problem := await self._over_page_limit(storage_key, limit)):
            await self.fail(document_id, *problem)
            return
        pdf_url = await self.storage.presign_get(storage_key, expires_in=3600, internal=True)

        try:
            job = await self.core.submit_conversion(
                pdf_url=pdf_url,
                external_ref=str(document_id),
                idempotency_key=key,
                callback_url=self.settings.core_callback_url,
                max_pages=self.settings.max_pages,
            )
        except CoreEngineRejectedError as exc:
            await self.fail(document_id, exc.code)
            return

        doc = await self.docs.get_internal(document_id, for_update=True)
        if doc is None or doc.status != DocumentStatus.QUEUED or conversion_key(doc) != key:
            await self.session.rollback()
            return 
        doc.status = DocumentStatus.PROCESSING
        doc.core_job_id = job.job_id
        doc.progress = job.progress
        doc.conversion_started_at = utcnow()
        doc.error_code = doc.error_message = None
        await self._commit_and_publish(doc)
        log.info("conversion.submitted", document_id=str(doc.id), core_job_id=job.job_id)

    async def _over_page_limit(self, storage_key: str, limit: int) -> tuple[str, str] | None:
        """The plan's pages-per-PDF limit, checked before any GPU time is spent: None if the
        PDF is within it, else (error code, message). A PDF whose pages can't be counted is
        refused too: it would fail on the converter anyway."""
        data = await self.storage.download(storage_key)
        try:
            pages = await asyncio.to_thread(count_pages, data)
        except UnreadablePdfError as exc:
            return exc.code, USER_MESSAGES[exc.code]
        if pages <= limit:
            return None
        return (
            "pdf.over_plan_pages",
            f"Free accounts can upload PDFs up to {limit} pages. This one has {pages}.",
        )

    # ------------------------------------------------------------ 2. webhook
    async def handle_webhook(self, event: WebhookEvent) -> None:
        doc = await self.docs.get_by_core_job_id(event.job_id, for_update=True)
        if doc is None or doc.status != DocumentStatus.PROCESSING:
            await self.session.rollback()
            log.info("conversion.webhook_ignored", core_job_id=event.job_id, type=event.type)
            return
        if event.type == "conversion.progress":
            doc.progress = max(doc.progress, min(event.progress, 99))
            doc.updated_at = utcnow()
            await self._commit_and_publish(doc)
        elif event.type == "conversion.succeeded":
            doc.progress = 99
            doc.updated_at = utcnow()
            await self._commit_and_publish(doc)
            await enqueue_ingest(self.jobs, doc, event.job_id)
        else:
            await self._fail_locked(doc, event.error.code if event.error else "core.failed")

    # ------------------------------------------------------------ 3. ingest
    async def ingest(self, document_id: uuid.UUID) -> None:
        doc = await self.docs.get_internal(document_id)
        if doc is None or doc.status != DocumentStatus.PROCESSING or not doc.core_job_id:
            log.info("conversion.ingest_skipped", document_id=str(document_id))
            return
        core_job_id = doc.core_job_id
        await self.session.rollback()

        try:
            result = await self.core.get_conversion_result(core_job_id)
        except CoreEngineRejectedError as exc:
            await self.fail(document_id, exc.code)
            return

        doc = await self.docs.get_internal(document_id, for_update=True)
        if doc is None or doc.status != DocumentStatus.PROCESSING or doc.core_job_id != core_job_id:
            await self.session.rollback()
            return
        if not result.paragraphs:
            await self._fail_locked(doc, "document.no_text")
            return

        paragraphs, formulas = build_rows(doc.id, result)
        await ParagraphRepository(self.session).replace_for_document(doc.id, paragraphs, formulas)
        UsageService(self.session).record(
            user_id=doc.owner_id,
            kind=UsageKind.PAGE_PROCESSED,
            amount=result.page_count,
            ref_id=doc.id,
        )
        doc.status = DocumentStatus.READY
        doc.progress = 100
        doc.page_count = result.page_count
        doc.core_engine_version = result.engine_version
        doc.processed_at = utcnow()
        doc.speech_requested_at = None 
        await self._commit_and_publish(doc)
        DOCUMENTS.labels("ready").inc()
        log.info(
            "conversion.ready",
            document_id=str(doc.id),
            paragraphs=len(paragraphs),
            formulas=len(formulas),
        )

    # ------------------------------------------------------------ 4. poller
    async def poll_stale(self, *, batch: int = 100) -> PollReport:
        now = utcnow()
        requeued = ingest = failed = running = 0

        # Lost process_document jobs (enqueue failed, worker crashed, unknown function...).
        for doc in await self.docs.stale_in_status(
            DocumentStatus.QUEUED, updated_before=now - timedelta(minutes=2), limit=batch
        ):
            await self.jobs.enqueue(PROCESS_DOCUMENT, str(doc.id))
            doc.updated_at = now
            requeued += 1
        await self.session.commit()


        stale = await self.docs.stale_in_status(
            DocumentStatus.PROCESSING,
            updated_before=now - timedelta(seconds=self.settings.conversion_stale_after_s),
            limit=batch,
        )
        stale_ids = [d.id for d in stale]
        await self.session.rollback()
        for doc_id in stale_ids:
            current = await self.docs.get_internal(doc_id, for_update=True)
            if (
                current is None
                or current.status != DocumentStatus.PROCESSING
                or not current.core_job_id
            ):
                await self.session.rollback()
                continue
            started = current.conversion_started_at or current.updated_at
            if now - started > timedelta(minutes=self.settings.conversion_timeout_min):
                await self._fail_locked(current, "core.timeout")
                failed += 1
                continue
            try:
                job = await self.core.get_conversion(current.core_job_id)
            except CoreEngineNotFoundError:
                await self._fail_locked(current, "core.job_not_found")
                failed += 1
                continue
            except CoreEngineUnavailableError:
                await self.session.rollback()
                log.warning("conversion.poll_engine_unavailable")
                break
            if job.status == "succeeded":
                current.updated_at = now
                await self.session.commit()
                await enqueue_ingest(self.jobs, current, job.job_id)
                ingest += 1
            elif job.status == "failed":
                await self._fail_locked(current, job.error.code if job.error else "core.failed")
                failed += 1
            else:
                current.progress = max(current.progress, min(job.progress, 99))
                current.updated_at = now
                await self._commit_and_publish(current)
                running += 1

        report = PollReport(requeued, ingest, failed, running)
        if any((requeued, ingest, failed, running)):
            log.info("conversion.poll", **report.__dict__)
        return report

    # ------------------------------------------------------------ failure
    async def fail(self, document_id: uuid.UUID, code: str, message: str | None = None) -> None:
        doc = await self.docs.get_internal(document_id, for_update=True)
        if doc is None or doc.status in (DocumentStatus.READY, DocumentStatus.FAILED):
            await self.session.rollback()
            return
        await self._fail_locked(doc, code, message)

    async def _fail_locked(self, doc: Document, code: str, message: str | None = None) -> None:
        doc.status = DocumentStatus.FAILED
        doc.error_code = code
        doc.error_message = message or USER_MESSAGES.get(code, DEFAULT_MESSAGE)
        await self._commit_and_publish(doc)
        DOCUMENTS.labels("failed").inc()
        log.warning("conversion.failed", document_id=str(doc.id), code=code)

    async def _commit_and_publish(self, doc: Document) -> None:
        payload = status_payload(doc)
        await self.session.commit()
        try:
            await self.events.publish(document_channel(doc.id), STATUS_EVENT, payload)
        except Exception:  # realtime is best-effort; clients also refetch
            log.exception("conversion.publish_failed", document_id=str(doc.id))


def build_rows(
    document_id: uuid.UUID, result: ConversionResult
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Map the engine result to insert rows, renumbering order 1..n (engine order may skip)."""
    paragraphs: list[dict[str, Any]] = []
    formulas: list[dict[str, Any]] = []
    kinds = {k.value for k in ParagraphKind}
    for index, p in enumerate(sorted(result.paragraphs, key=lambda p: p.order), start=1):
        paragraph_id = uuid7()
        paragraphs.append(
            {
                "id": paragraph_id,
                "document_id": document_id,
                "order_index": index,
                "page_number": p.page,
                "kind": ParagraphKind(p.kind) if p.kind in kinds else ParagraphKind.OTHER,
                "content_md": p.content_md,
                "plain_text": p.plain_text,
                "bbox": [b.model_dump() for b in p.bbox],
                "content_hash": hashlib.sha256(p.content_md.encode()).hexdigest(),
                "core_ref": p.ref[:64],
                "heading_level": p.heading_level if p.kind == ParagraphKind.HEADING.value else None,
                # Tables come out of OCR as LaTeX grids: not read unless the user turns them on.
                "spoken": p.kind != ParagraphKind.OTHER.value,
            }
        )
        for position, f in enumerate(p.formulas):
            formulas.append(
                {
                    "id": uuid7(),
                    "paragraph_id": paragraph_id,
                    "document_id": document_id,
                    "position": position,
                    "latex": f.latex,
                    "display": f.display,
                    "bbox": f.bbox.model_dump() if f.bbox else None,
                    "confidence": f.confidence,
                }
            )
    return paragraphs, formulas
