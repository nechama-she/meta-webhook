"""Messenger inbound-message handling. It sends nothing to the client itself: the welcome message is the CRM's, and the
chat's reply is handed to the CRM, which sends it."""

import re

from ai import chat_reply
from crm.moving_crm import get_company, post_chat_reply
from db import try_claim_dedupe_key, save_sender_info
from db.rds_client import get_facebook_lead
from pipeline import run_pipeline
from services.conversation_service import save_message

_PHONE_RE = re.compile(r"phone\s*(?:number)?\s*[:\-]\s*\+?([0-9\s\-().]+)", re.IGNORECASE)
_EMAIL_RE = re.compile(r"email\s*[:\-]\s*([\w.\-+]+@[\w.\-]+\.\w+)", re.IGNORECASE)
_NAME_RE = re.compile(r"full\s*name\s*[:\-]\s*(.+)", re.IGNORECASE)
# ── The lead form's answers ───────────────────────────────────────────

_STATE_RE = re.compile(
    r"are you moving within the state or out of state\?[:\s]*([a-zA-Z ]+)",
    re.IGNORECASE,
)

def _is_lead_form_answer(text: str, company: dict | None) -> bool:
    """Whether *text* is the lead form's answers (move size storage, or within / out of state), which skip
    follow-ups. These messages used to get a canned reply here; the welcome message is now the CRM's."""
    if "move size: storage" in text.lower():
        return True
    if not company or not company.get("name") or not company.get("phone"):
        return False
    match = _STATE_RE.search(text)
    return bool(match) and match.group(1).strip().lower() in ("out of state", "within the state")


# ── Sender-info cache ────────────────────────────────────────────────


def _cache_sender_info(sender_id: str, text: str) -> None:
    """Parse phone/email/name from message text and cache keyed by sender_id."""
    phone_match = _PHONE_RE.search(text)
    email_match = _EMAIL_RE.search(text)
    name_match = _NAME_RE.search(text)

    if not phone_match and not email_match and not name_match:
        return

    phone = re.sub(r"\D", "", phone_match.group(1)) if phone_match else ""
    email = email_match.group(1).strip().lower() if email_match else ""
    name = name_match.group(1).strip() if name_match else ""

    save_sender_info(sender_id, phone=phone, email=email, name=name)


def _is_duplicate_event(cache_key: str) -> bool:
    if not try_claim_dedupe_key(cache_key):
        print(f"Messenger: duplicate event skipped ({cache_key})")
        return True
    return False


# ── Core handler ──────────────────────────────────────────────────────

def handle_echo(messaging: dict, entry: dict, platform: str = "messenger") -> None:
    """Process a page-echo (admin/bot outbound) message."""
    message_data = messaging.get("message") or {}
    text = (message_data.get("text") or "").strip()
    attachments = message_data.get("attachments") or []
    mid = message_data.get("mid")
    if not mid or (not text and not attachments):
        print("Echo skipped: empty message or missing mid")
        return

    recipient = messaging["recipient"]["id"]
    dedupe_key = f"messenger:echo:{platform}:{recipient}:{mid}"
    if _is_duplicate_event(dedupe_key):
        return
    page_id = entry.get("id")
    print(f"Echo from page {page_id} to user {recipient}: {text!r}")

    save_message(
        user_id=recipient,
        message_id=mid,
        text=text,
        platform=platform,
        page_id=page_id,
        timestamp=messaging.get("timestamp", 0),
        role="sales",
        attachments=attachments,
    )

    if not text:
        print("Echo attachment saved; text pipeline skipped")
        return

    # Forward outbound message as a note to SmartMoving
    run_pipeline(
        "messenger_message",
        {
            "sender_id": recipient,
            "text": text,
            "direction": "sales",
            "platform": platform,
        },
    )


def _attachment_links(attachments: list[dict]) -> list[str]:
    """The files' links, as saved with the message: the CRM finds a file by its link. A shared location has none."""
    links = [str((item.get("payload") or {}).get("url") or item.get("url") or "").strip() for item in attachments]
    return [link for link in links if link]


def handle_user_message(messaging: dict, entry: dict, platform: str = "messenger") -> None:
    """Process an inbound user message - save, classify, reply."""
    sender_id = messaging["sender"]["id"]
    message_data = messaging.get("message") or {}
    text = (message_data.get("text") or "").strip()
    attachments = message_data.get("attachments") or []
    mid = message_data.get("mid")

    if not mid or (not text and not attachments):
        print(f"User message skipped: empty message or missing mid (sender={sender_id})")
        return

    dedupe_key = f"messenger:user:{platform}:{sender_id}:{mid}"
    if _is_duplicate_event(dedupe_key):
        return

    page_id = entry.get("id")
    print(f"\n══ User message from {sender_id} (page {page_id}) [{platform}] ══")
    print(f"Text: {text!r}")

    # 1. Persist the user message
    print("Step 1: Saving user message...")
    save_message(
        user_id=sender_id,
        message_id=mid,
        text=text,
        platform=platform,
        page_id=page_id,
        timestamp=messaging.get("timestamp", 0),
        role="user",
        attachments=attachments,
    )

    # 2. The chat's reply, handed to the CRM: the CRM sends it when every chat switch is on (Messenger and Instagram
    # alike) and saves it either way, with whether it was sent and why not. Every customer message is handed over, so
    # the chat always shows the reply or why there is none: no lead, or anything here failing.
    lead_id, error, answer = None, "", ""
    company = None
    try:
        company = get_company(page_id)
        lead_id, chat_enabled = get_facebook_lead(sender_id, (company or {}).get("id"), page_id, platform)
        print(f"Lead lookup: lead_id={lead_id} chat_enabled={chat_enabled}")
    except Exception as exc:  # noqa: BLE001 - shown on the reply
        error = f"meta-webhook could not look up the chat's lead ({exc!r})"
    try:
        # 1b. Cache sender contact info for leadgen lookup
        _cache_sender_info(sender_id, text)
        # 1c. Run messenger_message pipeline (SmartMoving note, etc.); the lead form's answers skip follow-ups.
        run_pipeline(
            "messenger_message",
            {
                "sender_id": sender_id,
                "text": text,
                "direction": "user",
                "platform": platform,
                "skip_followup": _is_lead_form_answer(text, company),
            },
        )
    except Exception as exc:  # noqa: BLE001 - the pipeline never stops the reply
        print(f"messenger_message pipeline error: {exc!r}")
    if lead_id and not error:
        print("Step 3: Calling chat API...")
        try:
            answer = (chat_reply(f"{lead_id}_{sender_id}", text, "messenger", _attachment_links(attachments)) or "").strip()
        except Exception as exc:  # noqa: BLE001 - shown on the reply
            answer = f"error: the chat API call failed ({exc!r})"
        if not answer:
            error = "the chat API returned an empty answer"
        elif answer.startswith("error: "):
            error, answer = answer[len("error: "):], ""
    elif not error:
        print("Chat API skipped: no lead for this chat")
    result = post_chat_reply({"lead_id": lead_id, "platform": platform, "user_id": sender_id, "page_id": page_id,
                              "text": answer, "ai_error": error, "reply_to": mid,
                              "timestamp": int(messaging.get("timestamp", 0))})
    print(f"Chat reply handed to the CRM: {result}")
    # Meta echoes what the page sends: the CRM saved the reply already, so its echo is not saved again as a sales message.
    if result and result.get("message_id"):
        try_claim_dedupe_key(f"messenger:echo:{platform}:{sender_id}:{result['message_id']}")
