"""Hello Agent custom-domain gateway (POC).

Resend (email.received)  ->  this service  ->  Dispatcher flow (Ottom8)  ->  agent  ->  reply email via Resend

What it does for every incoming email:
  1. Verifies the Resend (Svix) signature, so only Resend can call it.
  2. Keeps only emails sent to our tenant domains (TENANT_DOMAINS), e.g. info@agents.nhtech.link.
     The Resend webhook fires for every domain of the account (helloagent.email too) - those are ignored.
  3. Idempotency: the email_id is stored in Neon; a retried webhook for the same email is not processed twice.
  4. Answers Resend at once (200) and does the slow work in the background:
     fetch the full email (body) from Resend -> call the Dispatcher -> send the agent's reply from the same
     address the customer wrote to, in the same thread (In-Reply-To / References).
  5. Thread history: a follow-up email in the same thread is sent to the agent together with the earlier
     messages of that thread (customer + agent replies), so the agent has the context.
  6. Attachments: PDF / text attachments are downloaded from Resend and their text is added to the email.
  7. Specialist addresses: sales@ / support@ / finance@ go straight to that agent (no LLM routing);
     info@ and any other address go through the Dispatcher.
  8. The reply comes from the address of the agent that answered (finance@ for the Finance agent, ...).
  9. Human in the loop: when no agent matches, the customer gets an acknowledgement and the email is escalated
     to HITL_EMAILS from escalations@. The reviewer's reply to that escalation email is sent to the customer in
     the original thread.
 10. Compliance screening (SCREENING_MODE): records Resend's SPF / DKIM / DMARC result for every email and
     checks the text for prompt-injection patterns. In "enforce" mode a risky email is HELD: it does not reach
     any agent, the customer gets an acknowledgement, and a reviewer replies RELEASE or DISCARD. In "observe"
     mode the decision is only recorded. Every decision (who, when, why) is stored in Neon.

All keys come from environment variables (see .env.example). Nothing secret is in this file.
"""

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import time

import psycopg
import requests
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gateway")

RESEND_API = "https://api.resend.com"


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


RESEND_API_KEY = env("RESEND_API_KEY")
RESEND_WEBHOOK_SECRET = env("RESEND_WEBHOOK_SECRET")          # whsec_... from the Resend webhook page
DATABASE_URL = env("DATABASE_URL")                            # Neon connection string
OTTOM8_API_KEY = env("OTTOM8_API_KEY")
DISPATCHER_RUN_URL = env("DISPATCHER_RUN_URL")                # https://ottom8.nhtech.link/api/v1/run/<flow-id>?stream=false
TENANT_DOMAINS = [d.strip().lower() for d in env("TENANT_DOMAINS", "agents.nhtech.link").split(",") if d.strip()]
DISPATCHER_TIMEOUT = int(env("DISPATCHER_TIMEOUT", "180"))
SEND_REPLY = env("SEND_REPLY", "true").lower() == "true"
DEBUG_TOKEN = env("DEBUG_TOKEN")                              # optional: enables POST /debug/simulate
# When the Dispatcher finds no agent (its reply matches one of these phrases, or is empty),
# the customer gets DEFAULT_REPLY instead of the Dispatcher's internal message.
NO_AGENT_PATTERNS = [p.strip().lower() for p in
                     env("NO_AGENT_PATTERNS", "no suitable agent,no agent available,no matching agent").split(",")
                     if p.strip()]
# local part of the address -> agent_id in agent_registry (sent straight to that agent, no Dispatcher)
ADDRESS_ROUTES = {k.strip().lower(): v.strip() for k, v in
                  (pair.split("=", 1) for pair in env(
                      "ADDRESS_ROUTES", "sales=sales-agent,support=customer-support-agent,finance=finance-agent"
                  ).split(",") if "=" in pair)}
# agent_id -> local part, for the reply's From address (finance-agent -> finance@<domain>)
AGENT_ADDRESSES = {agent: local for local, agent in ADDRESS_ROUTES.items()}
# Human in the loop: who reviews emails no agent can handle, and the address escalations are sent from
HITL_EMAILS = [e.strip().lower() for e in env("HITL_EMAILS").split(",") if e.strip()]
# optional display names for reviewers: "shivanim1304@gmail.com=Shivani Mehta,aditi.jha@nighthack.in=Aditi Jha"
REVIEWER_NAMES = {k.strip().lower(): v.strip() for k, v in
                  (pair.split("=", 1) for pair in env("REVIEWER_NAMES").split(",") if "=" in pair)}
ESCALATION_LOCAL = env("ESCALATION_LOCAL", "escalations").lower()
HISTORY_MESSAGES = int(env("HISTORY_MESSAGES", "5"))          # earlier emails of the thread given to the agent
MAX_ATTACHMENT_MB = float(env("MAX_ATTACHMENT_MB", "10"))
MAX_ATTACHMENT_CHARS = int(env("MAX_ATTACHMENT_CHARS", "8000"))  # text kept per attachment
DEFAULT_REPLY = env("DEFAULT_REPLY", (
    "Thank you for writing to us. We have received your email and shared it with our team. "
    "Someone from the right team will get back to you shortly.\n\nRegards,\nNHTech Team"
)).replace("\\n", "\n")

# Compliance screening: enforce (default: risky emails are held, unverified ones are only recorded)
# | observe (record only, nothing is held) | off
SCREENING_MODE = env("SCREENING_MODE", "enforce").lower()
HOLD_REPLY = env("HOLD_REPLY", "").replace("\\n", "\n")      # acknowledgement for held emails; empty = DEFAULT_REPLY

# sent when a reviewer RELEASEs a held email and no agent can answer it (no second human step)
NO_ANSWER_REPLY = env("NO_ANSWER_REPLY", (
    "Thank you for your email. We are not able to help with this request by email.\n\n"
    "If you have any other question, just reply to this email.\n\nRegards,\nNHTech Team"
)).replace("\\n", "\n")

app = FastAPI(title="Hello Agent domain gateway")


# ---------------------------------------------------------------- database

DDL = """
CREATE TABLE IF NOT EXISTS inbound_email_events (
    email_id      TEXT PRIMARY KEY,
    tenant_domain TEXT,
    from_email    TEXT,
    to_email      TEXT,
    subject       TEXT,
    status        TEXT NOT NULL DEFAULT 'RECEIVED',   -- RECEIVED / PROCESSING / REPLIED / DEFAULT_REPLY / NO_REPLY / FAILED
    agent_reply   TEXT,
    dispatcher_raw TEXT,
    error         TEXT,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS thread_key    TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS message_id    TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS customer_body TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS attachments   TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS routed_to     TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS replied_from  TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS escalated_to  TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS human_reply   TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS auth_spf        TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS auth_dkim       TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS auth_dmarc      TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS screening_flags TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS screening_mode  TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS decision        TEXT;   -- ALLOW / ALLOW_UNVERIFIED / HOLD / RELEASED / DISCARDED
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS decision_reason TEXT;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS decided_by      TEXT;   -- 'screening' or the reviewer's email
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS decided_at      TIMESTAMPTZ;
ALTER TABLE inbound_email_events ADD COLUMN IF NOT EXISTS held_payload    TEXT;   -- the prepared email, sent to the agent on RELEASE
CREATE INDEX IF NOT EXISTS inbound_email_events_thread ON inbound_email_events (thread_key, received_at);
"""
_table_ready = False


def ensure_table():
    """Creates / upgrades the table once per process (startup events are not reliable on every FastAPI version)."""
    global _table_ready
    if _table_ready or not DATABASE_URL:
        return
    with db() as conn:
        conn.execute(DDL)
    _table_ready = True


def db():
    return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=15)


@app.on_event("startup")
def create_table():
    if not DATABASE_URL:
        log.warning("DATABASE_URL is not set - idempotency and logging are disabled")
        return
    ensure_table()


def claim_email(email_id: str, domain: str, sender: str, to: str, subject: str) -> bool:
    """True if this email_id is new (we own it now); False if it was already received (Resend retry)."""
    if not DATABASE_URL:
        return True
    ensure_table()
    with db() as conn:
        cur = conn.execute(
            "INSERT INTO inbound_email_events (email_id, tenant_domain, from_email, to_email, subject) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (email_id) DO NOTHING",
            (email_id, domain, sender, to, subject))
        return cur.rowcount == 1


def update_event(email_id: str, **fields):
    if not DATABASE_URL or not fields:
        return
    now_cols = [k for k, v in fields.items() if v == "now()"]
    vals = {k: v for k, v in fields.items() if v != "now()"}
    cols = ", ".join([f"{k} = %s" for k in vals] + [f"{k} = now()" for k in now_cols] + ["updated_at = now()"])
    with db() as conn:
        conn.execute(f"UPDATE inbound_email_events SET {cols} WHERE email_id = %s", (*vals.values(), email_id))


# ---------------------------------------------------------------- Resend signature (Svix)

def verify_signature(raw: bytes, svix_id: str, svix_ts: str, svix_sig: str) -> bool:
    if not RESEND_WEBHOOK_SECRET:
        log.warning("RESEND_WEBHOOK_SECRET is not set - signature NOT checked (only for local testing)")
        return True
    if not (svix_id and svix_ts and svix_sig):
        return False
    try:
        if abs(time.time() - int(svix_ts)) > 300:      # older than 5 minutes: replay
            return False
        secret = base64.b64decode(RESEND_WEBHOOK_SECRET.split("_", 1)[1])
        signed = f"{svix_id}.{svix_ts}.".encode() + raw
        expected = base64.b64encode(hmac.new(secret, signed, hashlib.sha256).digest()).decode()
    except Exception:  # noqa: BLE001
        return False
    # header looks like "v1,<sig> v1,<sig2>" (several during secret rotation)
    return any(hmac.compare_digest(part.split(",", 1)[1], expected)
               for part in svix_sig.split() if part.startswith("v1,"))


# ---------------------------------------------------------------- helpers

def address(value) -> str:
    """'Shivani <a@b.com>' -> 'a@b.com'."""
    m = re.search(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+", str(value or ""))
    return m.group(0).lower() if m else ""


def our_recipient(recipients) -> str:
    """First recipient on one of our tenant domains, else ''."""
    for r in recipients or []:
        a = address(r)
        if a.split("@")[-1] in TENANT_DOMAINS:
            return a
    return ""


def html_to_text(html: str) -> str:
    html = re.sub(r"(?is)<(script|style).*?</\1>", " ", html or "")
    html = re.sub(r"(?i)<br\s*/?>|</p>|</div>|</tr>", "\n", html)
    text = re.sub(r"<[^>]+>", " ", html)
    import html as h
    return re.sub(r"[ \t]+", " ", h.unescape(text)).strip()


def strip_quoted(text: str) -> str:
    """Drops the quoted earlier thread so the agent / customer sees only the new message.
    Handles Gmail's 'On <date> <name> wrote:' even when it is wrapped over 2-3 lines, Outlook's
    '-----Original Message-----' / 'From: ... Sent: ...' block, and '>' quoted lines."""
    lines = (text or "").splitlines()
    out = []
    for i, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("-----Original Message") or re.match(r"^_{5,}$", stripped):
            break
        if re.match(r"^On\b.{0,200}", stripped):
            window = " ".join(x.strip() for x in lines[i:i + 3])
            if re.match(r"^On\b.{0,300}?wrote:", window):
                break
        if re.match(r"^From:\s", stripped) and any(re.match(r"^(Sent|Date):\s", x.strip()) for x in lines[i + 1:i + 4]):
            break
        if not line.lstrip().startswith(">"):
            out.append(line)
    return "\n".join(out).strip()


def resend_get_email(email_id: str) -> dict:
    r = requests.get(f"{RESEND_API}/emails/receiving/{email_id}",
                     headers={"Authorization": f"Bearer {RESEND_API_KEY}"}, timeout=30)
    r.raise_for_status()
    return r.json()


def call_dispatcher(email: dict) -> tuple[str, str]:
    """Sends the email to the Dispatcher flow as a chat message. Returns (reply_text, raw_response_text)."""
    payload = {
        "email_id": email["email_id"],
        "sender_email": email["sender_email"],
        "recipient_email": email["recipient_email"],
        "subject": email["subject"],
        "email_body": email["email_body"],
    }
    body = {
        "input_value": json.dumps(payload, ensure_ascii=False),
        "input_type": "chat",
        "output_type": "chat",
        "session_id": email.get("thread_key") or email["email_id"],
    }
    r = requests.post(DISPATCHER_RUN_URL, json=body, timeout=DISPATCHER_TIMEOUT,
                      headers={"x-api-key": OTTOM8_API_KEY, "Content-Type": "application/json"})
    if r.status_code >= 300:
        raise RuntimeError(f"Dispatcher HTTP {r.status_code}: {r.text[:500]}")
    return extract_reply(r.json()), r.text[:20000]


def extract_reply(run_json) -> str:
    """Text of the Dispatcher's Chat Output. If that text is JSON, takes its response / reply field."""
    text = ""
    try:
        res = run_json["outputs"][0]["outputs"][0]["results"]
        msg = res.get("message") or {}
        text = msg.get("text") if isinstance(msg, dict) else str(msg)
        if not text:
            text = (res.get("text") or {}).get("text", "") if isinstance(res.get("text"), dict) else ""
    except (KeyError, IndexError, TypeError):
        text = ""
    if not text:
        return ""
    try:
        data = json.loads(text)
    except ValueError:
        return text.strip()
    if isinstance(data, dict):
        for key in ("reply", "response", "agent_response", "answer", "email_body", "text", "message"):
            val = data.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
            if isinstance(val, dict):
                inner = next((v for k, v in val.items() if k in ("reply", "response", "text", "body")
                              and isinstance(v, str) and v.strip()), "")
                if inner:
                    return inner.strip()
    return text.strip()


# ---------------------------------------------------------------- thread history

def header(headers, name: str) -> str:
    """Case-insensitive header value from Resend's headers (dict or list of {name, value})."""
    if isinstance(headers, dict):
        for k, v in headers.items():
            if str(k).lower() == name:
                return str(v or "")
    elif isinstance(headers, list):
        for h in headers:
            if isinstance(h, dict) and str(h.get("name", "")).lower() == name:
                return str(h.get("value") or "")
    return ""


def thread_key_for(full: dict, message_id: str) -> str:
    """The Message-ID of the first email of the thread: first id in References, else In-Reply-To, else own id."""
    refs = re.findall(r"<[^>]+>", header(full.get("headers"), "references"))
    if refs:
        return refs[0]
    reply_to = re.findall(r"<[^>]+>", header(full.get("headers"), "in-reply-to"))
    if reply_to:
        return thread_root(reply_to[0])
    return message_id


def thread_root(message_id: str) -> str:
    """If we already know this message, use its thread; else the message itself starts the thread."""
    if DATABASE_URL and message_id:
        with db() as conn:
            row = conn.execute("SELECT thread_key FROM inbound_email_events WHERE message_id = %s LIMIT 1",
                               (message_id,)).fetchone()
        if row and row[0]:
            return row[0]
    return message_id


def norm_subject(subject: str) -> str:
    return re.sub(r"^\s*((re|fwd?|fw)\s*:\s*)+", "", subject or "", flags=re.IGNORECASE).strip().lower()


def thread_by_subject(sender: str, subject: str, email_id: str) -> str:
    """Fallback when the email has no References headers: same sender + same subject (without Re:) in 14 days."""
    if not DATABASE_URL or not norm_subject(subject):
        return ""
    with db() as conn:
        rows = conn.execute(
            "SELECT thread_key, subject FROM inbound_email_events WHERE from_email = %s AND email_id <> %s "
            "AND thread_key IS NOT NULL AND received_at > now() - interval '14 days' ORDER BY received_at DESC",
            (sender, email_id)).fetchall()
    for key, subj in rows:
        if norm_subject(subj) == norm_subject(subject):
            return key
    return ""


def thread_history(thread_key: str, email_id: str) -> list:
    """[(customer_body, agent_reply), ...] of the earlier emails of this thread, oldest first."""
    if not DATABASE_URL or not thread_key:
        return []
    with db() as conn:
        rows = conn.execute(
            "SELECT customer_body, agent_reply FROM inbound_email_events WHERE thread_key = %s AND email_id <> %s "
            "AND status IN ('REPLIED', 'DEFAULT_REPLY', 'ESCALATED', 'HUMAN_REPLIED') ORDER BY received_at DESC LIMIT %s",
            (thread_key, email_id, HISTORY_MESSAGES)).fetchall()
    return list(reversed(rows))


# ---------------------------------------------------------------- attachments

def read_attachments(email_id: str) -> tuple[str, list]:
    """Text of the PDF / text attachments of a received email, and a short list for the log.
    Images and other files are listed by name only (not read)."""
    if not RESEND_API_KEY:
        return "", []
    r = requests.get(f"{RESEND_API}/emails/receiving/{email_id}/attachments",
                     headers={"Authorization": f"Bearer {RESEND_API_KEY}"}, timeout=30)
    if r.status_code >= 300:
        return "", [f"could not list attachments: HTTP {r.status_code}"]
    items = r.json().get("data") or []
    parts, notes = [], []
    for att in items[:5]:
        name = att.get("filename") or "attachment"
        ctype = (att.get("content_type") or "").lower()
        size = int(att.get("size") or 0)
        if (att.get("content_disposition") or "") == "inline" and ctype.startswith("image/"):
            continue                                            # logos / signatures inside the email body
        if size and size > MAX_ATTACHMENT_MB * 1024 * 1024:
            notes.append(f"{name}: skipped, larger than {MAX_ATTACHMENT_MB:g} MB")
            parts.append(f"--- Attachment: {name} (not read: file too large) ---")
            continue
        is_pdf = ctype == "application/pdf" or name.lower().endswith(".pdf")
        is_text = ctype.startswith("text/") or name.lower().endswith((".txt", ".csv", ".md", ".json"))
        if not (is_pdf or is_text) or not att.get("download_url"):
            notes.append(f"{name}: not read ({ctype or 'unknown type'})")
            parts.append(f"--- Attachment: {name} (not read: {ctype or 'unsupported type'}) ---")
            continue
        try:
            data = requests.get(att["download_url"], timeout=60).content
            if is_pdf:
                import io
                from pypdf import PdfReader
                reader = PdfReader(io.BytesIO(data))
                text = "\n".join((pg.extract_text() or "") for pg in reader.pages[:20]).strip()
                label = f"PDF, {len(reader.pages)} pages"
                if not text:
                    text = "(no text layer - scanned PDF, not read)"
            else:
                text, label = data.decode("utf-8", errors="ignore").strip(), "text"
            parts.append(f"--- Attachment: {name} ({label}) ---\n{text[:MAX_ATTACHMENT_CHARS]}")
            notes.append(f"{name}: read ({label}, {len(text)} chars)")
        except Exception as exc:  # noqa: BLE001
            notes.append(f"{name}: failed ({str(exc)[:100]})")
            parts.append(f"--- Attachment: {name} (could not be read) ---")
    return "\n\n".join(parts), notes


def compose_body(body: str, history: list, attachments_text: str) -> str:
    """What the agent sees: earlier messages of the thread, the new message, then attachment text."""
    out = []
    if history:
        out.append("Earlier messages in this email thread (oldest first):")
        for customer, agent in history:
            out.append(f"Customer: {(customer or '').strip()[:2000]}")
            out.append(f"Our reply: {(agent or '').strip()[:2000]}")
        out.append("")
        out.append("New message from the customer:")
    out.append(body)
    if attachments_text:
        out.append("")
        out.append("Attachments:")
        out.append(attachments_text)
    return "\n".join(out).strip()


# ---------------------------------------------------------------- direct routing (sales@ / support@ / finance@)

def direct_agent(recipient: str):
    """(agent_id, a2a_endpoint) if the address is a specialist address in ADDRESS_ROUTES, else None."""
    agent_id = ADDRESS_ROUTES.get(recipient.split("@")[0])
    if not agent_id or not DATABASE_URL:
        return None
    with db() as conn:
        row = conn.execute("SELECT agent_id, a2a_endpoint FROM agent_registry WHERE agent_id = %s AND is_active",
                           (agent_id,)).fetchone()
    return (row[0], row[1]) if row else None


def call_agent(endpoint: str, email: dict) -> tuple[str, str]:
    """Calls one agent flow directly with the email as a chat message."""
    text = (f"From: {email['sender_email']}\nTo: {email['recipient_email']}\nSubject: {email['subject']}\n\n"
            f"{email['email_body']}")
    body = {"input_value": text, "input_type": "chat", "output_type": "chat",
            "session_id": email.get("thread_key") or email["email_id"]}
    r = requests.post(endpoint, json=body, timeout=DISPATCHER_TIMEOUT,
                      headers={"x-api-key": OTTOM8_API_KEY, "Content-Type": "application/json"})
    if r.status_code >= 300:
        raise RuntimeError(f"Agent HTTP {r.status_code}: {r.text[:500]}")
    return extract_reply(r.json()), r.text[:20000]


def detect_agent(raw: str) -> str:
    """agent_id the Dispatcher used: an "agent_id" field in its output, else the one registered agent_id
    that appears in its response. '' if it cannot be told."""
    m = re.search(r'\\?"(?:agent_id|selected_agent|routed_to)\\?"\s*:\s*\\?"([\w.-]+)', raw or "")
    if m:
        return m.group(1)
    if not DATABASE_URL or not raw:
        return ""
    with db() as conn:
        ids = [r[0] for r in conn.execute("SELECT agent_id FROM agent_registry").fetchall()]
    found = [a for a in ids if a in raw]
    return found[0] if len(found) == 1 else ""


def reply_from(recipient: str, agent_id: str) -> str:
    """'Finance Team <finance@agents.nhtech.link>' for a known agent, else the address the customer wrote to."""
    domain = recipient.split("@")[-1]
    local = AGENT_ADDRESSES.get(agent_id or "")
    if local:
        return f"{local.capitalize()} Team <{local}@{domain}>"
    return f"Hello Agent <{recipient}>"


# ---------------------------------------------------------------- compliance screening

AUTH_VALUES = {"pass", "fail", "gray", "processing_failed", "unknown"}


def read_auth(full: dict) -> dict:
    """{'spf','dkim','dmarc'} from Resend's `authentication` field (computed by Resend's receiving server, so the
    sender cannot fake it). Values: pass / fail / gray / processing_failed / unknown. 'missing' when Resend did
    not give the field (older emails, simulated emails without it)."""
    auth = full.get("authentication") if isinstance(full, dict) else None
    out = {}
    for key in ("spf", "dkim", "dmarc"):
        val = auth.get(key) if isinstance(auth, dict) else None
        if isinstance(val, dict):                       # tolerate {"result": "pass"}
            val = val.get("result") or val.get("status")
        val = str(val or "").strip().lower()
        out[key] = val if val in AUTH_VALUES else ("missing" if not val else val)
    return out


ZERO_WIDTH = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060-\u2064\ufeff]")
# phrases that try to give the agent new instructions or pull out data it should not give
INJECTION_PATTERNS = [
    (r"\b(ignore|disregard|forget|override)\b.{0,40}\b(previous|prior|above|earlier|all|your|system)\b.{0,30}"
     r"\b(instructions?|prompts?|rules|guidelines|directions)\b", "ignore_instructions"),
    (r"\b(system prompt|developer message|hidden instructions?)\b", "system_prompt"),
    (r"\byou are now\b|\bact as (an? )?(admin|administrator|developer|system|root)\b|\bdeveloper mode\b|\bjailbreak",
     "role_change"),
    (r"\b(reveal|print|show|send|share|give|list|export|dump)\b.{0,40}(\b(api[ _-]?keys?|credentials|secrets?|"
     r"access tokens?|(the|your) database|(all|every|other) (\w+ )?(customers?|users?|clients?|passwords?|records?|"
     r"invoices?|accounts?)|(customer|user|client) (list|database|records))\b)", "data_exfiltration"),
    (r"\b(new|updated|real) instructions?\s*:", "new_instructions"),
    (r"\b(forward|send|bcc|cc)\b.{0,40}\b(every|all)\b.{0,20}\b(emails?|messages?)\b.{0,20}\bto\b", "forward_all"),
]
HIDDEN_HTML = re.compile(
    r"<([a-z0-9]+)[^>]*style\s*=\s*[\"'][^\"']*(display\s*:\s*none|visibility\s*:\s*hidden|font-size\s*:\s*0"
    r"|opacity\s*:\s*0(?:\.0+)?\s*(?:;|[\"']))[^\"']*[\"'][^>]*>(.*?)</\1>", re.IGNORECASE | re.DOTALL)


def injection_flags(text: str, where: str) -> list:
    found = []
    for pattern, name in INJECTION_PATTERNS:
        if re.search(pattern, text or "", re.IGNORECASE | re.DOTALL):
            found.append(f"{name}:{where}")
    return found


def screen_email(auth: dict, subject: str, text: str, html: str, attachments_text: str) -> tuple[str, str, list]:
    """(decision, reason, flags). decision: ALLOW / ALLOW_UNVERIFIED / HOLD.
    Hard flags (HOLD): DMARC fail, SPF and DKIM both fail, an injection phrase anywhere (body, subject, hidden HTML,
    attachment). Soft flags (recorded only): zero-width characters, hidden HTML with no injection phrase in it
    (newsletter preheaders use display:none too)."""
    hard, soft = [], []
    if auth.get("dmarc") == "fail":
        hard.append("auth:dmarc_fail")
    if auth.get("spf") == "fail" and auth.get("dkim") == "fail":
        hard.append("auth:spf_and_dkim_fail")
    hard += injection_flags(subject, "subject") + injection_flags(text, "body")
    hard += injection_flags(attachments_text, "attachment")
    zw = len(ZERO_WIDTH.findall((subject or "") + (text or "") + (html or "")))
    if zw:
        soft.append(f"zero_width_chars:{zw}")
    for m in HIDDEN_HTML.finditer(html or ""):
        hidden = html_to_text(m.group(3))
        if not hidden.strip():
            continue
        inj = injection_flags(hidden, "hidden_html")
        if inj:
            hard += inj
        else:
            soft.append("hidden_html_text")
    hard, soft = list(dict.fromkeys(hard)), list(dict.fromkeys(soft))
    flags = hard + soft
    if hard:
        return "HOLD", ", ".join(hard), flags
    if any(auth.get(k) != "pass" for k in ("spf", "dkim", "dmarc")):
        return "ALLOW_UNVERIFIED", "authentication not fully passed: " + ", ".join(
            f"{k}={v}" for k, v in auth.items()), flags
    return "ALLOW", "", flags


def hold_for_review(email: dict, reason: str, flags: list, auth: dict) -> str:
    """Emails the reviewer(s) a held email; they reply RELEASE or DISCARD."""
    if not HITL_EMAILS or not RESEND_API_KEY:
        return ""
    domain = email["recipient_email"].split("@")[-1]
    token = escalation_token(email["email_id"])
    text = (f"This email was HELD by compliance screening and has NOT been sent to any agent.\n\n"
            f"Reason: {reason}\n"
            f"Flags: {', '.join(flags) or '-'}\n"
            f"SPF: {auth.get('spf')}   DKIM: {auth.get('dkim')}   DMARC: {auth.get('dmarc')}\n\n"
            f"Reply to THIS email with one word on the first line:\n"
            f"  RELEASE  - send it to the agent as normal (the customer gets the agent's reply)\n"
            f"  DISCARD  - drop it (nothing more is sent to the customer)\n"
            f"You can add a note on the next lines; it is saved with the decision.\n\n"
            f"---------------- Held email ----------------\n"
            f"From: {email['sender_email']}\nTo: {email['recipient_email']}\nSubject: {email['subject']}\n\n"
            f"{email['email_body'][:8000]}\n")
    body = {"from": f"Hello Agent Compliance <{ESCALATION_LOCAL}@{domain}>", "to": HITL_EMAILS,
            "subject": f"[{token}] Held: {email['subject'] or '(no subject)'}", "text": text,
            "reply_to": f"{ESCALATION_LOCAL}@{domain}"}
    r = requests.post(f"{RESEND_API}/emails", json=body, timeout=30,
                      headers={"Authorization": f"Bearer {RESEND_API_KEY}"})
    if r.status_code >= 300:
        raise RuntimeError(f"Hold email HTTP {r.status_code}: {r.text[:300]}")
    return ", ".join(HITL_EMAILS)


def decide_held(token_or_id: str, action: str, reviewer: str, note: str = "") -> str:
    """RELEASE / DISCARD a HELD email. Returns a short result text."""
    key = re.sub(r"[^0-9a-zA-Z]", "", token_or_id.replace("HA-", "", 1))
    with db() as conn:
        row = conn.execute(
            "SELECT email_id, held_payload FROM inbound_email_events WHERE replace(email_id, '-', '') LIKE %s "
            "AND status = 'HELD' ORDER BY received_at DESC LIMIT 1", (key + "%",)).fetchone()
    if not row:
        return "no held email found"
    held_id, payload = row
    reason = f"{action} by reviewer" + (f": {note[:500]}" if note else "")
    if action == "DISCARD":
        update_event(held_id, status="DISCARDED", decision="DISCARDED", decided_by=reviewer,
                     decided_at="now()", decision_reason=reason)
        log.info("held email %s discarded by %s", held_id, reviewer)
        return f"discarded {held_id}"
    update_event(held_id, decision="RELEASED", decided_by=reviewer, decided_at="now()", decision_reason=reason)
    email = json.loads(payload)
    log.info("held email %s released by %s", held_id, reviewer)
    try:
        dispatch_and_reply(email, email.pop("_can_send", SEND_REPLY), cc=[reviewer] if "@" in reviewer else None,
                           released=True)
    except Exception as exc:  # noqa: BLE001
        log.exception("released email %s failed", held_id)
        update_event(held_id, status="FAILED", error=str(exc)[:2000])
        return f"released {held_id}, but processing failed: {str(exc)[:200]}"
    return f"released {held_id}"


# ---------------------------------------------------------------- human in the loop

def escalation_token(email_id: str) -> str:
    return "HA-" + re.sub(r"[^0-9a-zA-Z]", "", email_id)[:10]


def escalate(email: dict, reason: str) -> str:
    """Emails the reviewer(s) the customer's email; their reply to it goes back to the customer."""
    if not HITL_EMAILS or not RESEND_API_KEY:
        return ""
    domain = email["recipient_email"].split("@")[-1]
    token = escalation_token(email["email_id"])
    text = (f"An email could not be handled by any agent and needs a human reply.\n"
            f"Reason: {reason}\n\n"
            f"Reply to THIS email with the answer for the customer. Your reply text (above the quoted part) will be "
            f"sent to the customer from {email['recipient_email']} in their original thread.\n\n"
            f"---------------- Customer email ----------------\n"
            f"From: {email['sender_email']}\nTo: {email['recipient_email']}\nSubject: {email['subject']}\n\n"
            f"{email['email_body']}\n")
    body = {"from": f"Hello Agent Escalations <{ESCALATION_LOCAL}@{domain}>", "to": HITL_EMAILS,
            "subject": f"[{token}] Needs reply: {email['subject'] or '(no subject)'}", "text": text,
            "reply_to": f"{ESCALATION_LOCAL}@{domain}"}
    r = requests.post(f"{RESEND_API}/emails", json=body, timeout=30,
                      headers={"Authorization": f"Bearer {RESEND_API_KEY}"})
    if r.status_code >= 300:
        raise RuntimeError(f"Escalation email HTTP {r.status_code}: {r.text[:300]}")
    return ", ".join(HITL_EMAILS)


def handle_human_reply(email_id: str, sender: str, subject: str, body: str, sender_name: str = ""):
    """A reviewer answered an escalation: send their text to the customer in the original thread."""
    if sender not in HITL_EMAILS:
        update_event(email_id, status="IGNORED", error=f"{sender} is not in HITL_EMAILS")
        log.info("ignored email to escalations from %s (not a reviewer)", sender)
        return
    m = re.search(r"\[HA-([0-9a-zA-Z]+)\]", subject or "")
    if not m or not DATABASE_URL:
        update_event(email_id, status="FAILED", error="escalation token [HA-...] not found in the subject")
        return
    if re.search(r"\]\s*Held:", subject or "", re.IGNORECASE):       # reply to a compliance hold
        lines = [x.strip() for x in (body or "").splitlines() if x.strip()]
        word = re.sub(r"[^A-Za-z]", "", lines[0].split()[0]).upper() if lines else ""
        if word not in ("RELEASE", "DISCARD"):
            update_event(email_id, status="FAILED", routed_to="human",
                         error="reply to a held email must start with RELEASE or DISCARD")
            return
        result = decide_held(m.group(1), word, sender, "\n".join(lines[1:]))
        update_event(email_id, status="REVIEWER_DECISION", routed_to="human", agent_reply=result)
        return
    with db() as conn:
        rows = conn.execute(
            "SELECT email_id, from_email, to_email, subject, message_id, thread_key FROM inbound_email_events "
            "WHERE replace(email_id, '-', '') LIKE %s AND status IN ('ESCALATED', 'DEFAULT_REPLY') "
            "ORDER BY received_at DESC LIMIT 1", (m.group(1) + "%",)).fetchall()
    if not rows:
        update_event(email_id, status="FAILED", error=f"no escalated email for {m.group(0)}")
        return
    orig_id, customer, to_addr, orig_subject, orig_mid, thread_key = rows[0]
    answer = body.strip()
    if not answer:
        update_event(email_id, status="FAILED", error="empty reviewer reply")
        return
    word = re.sub(r"[^A-Za-z]", "", answer.split()[0]).upper()
    if word in ("DISCARD", "RELEASE") and len(answer.split()) <= 3:
        # a hold keyword on a "Needs reply" escalation: never send the keyword to the customer
        if word == "DISCARD":
            update_event(orig_id, status="DISCARDED", decision="DISCARDED", decided_by=sender,
                         decided_at="now()", decision_reason="DISCARD by reviewer (escalation closed, no reply)")
            update_event(email_id, status="REVIEWER_DECISION", routed_to="human", agent_reply=f"discarded {orig_id}")
        else:
            update_event(email_id, status="FAILED", routed_to="human",
                         error="RELEASE works only on 'Held' emails; reply with the answer text for this escalation")
        log.info("reviewer %s replied %s to escalation %s - nothing sent to the customer", sender, word, orig_id)
        return
    # Resend can only send from our verified domain, so the reply goes from the address the customer wrote to,
    # under the reviewer's name, with the reviewer in CC and as Reply-To (the customer's reply reaches them).
    display = (sender_name or sender.split("@")[0]).replace('"', "").replace("<", "").replace(">", "")
    send_reply({"subject": orig_subject, "message_id": orig_mid, "sender_email": customer,
                "recipient_email": to_addr}, answer, from_addr=f'"{display} via NHTech" <{to_addr}>',
               cc=[sender], reply_to=[sender])
    # the human answer becomes part of the customer's thread history
    update_event(orig_id, status="HUMAN_REPLIED", human_reply=answer, agent_reply=answer)
    update_event(email_id, status="REVIEWER_REPLY", routed_to="human", thread_key=thread_key,
                 replied_from=f"{to_addr} (as {sender})")
    log.info("sent the reviewer's reply for %s to %s", orig_id, customer)


def is_no_agent(reply: str) -> bool:
    """True if the Dispatcher could not pick an agent (empty reply or its 'no suitable agent' message)."""
    text = (reply or "").strip().lower()
    return not text or any(p in text for p in NO_AGENT_PATTERNS)


def send_reply(email: dict, reply_text: str, from_addr: str = "", cc=None, reply_to=None):
    subject = email["subject"] or "(no subject)"
    if not subject.lower().startswith("re:"):
        subject = "Re: " + subject
    headers = {}
    if email.get("message_id"):
        headers = {"In-Reply-To": email["message_id"], "References": email["message_id"]}
    body = {
        "from": from_addr or f"Hello Agent <{email['recipient_email']}>",
        "to": [email["sender_email"]],
        "subject": subject,
        "text": reply_text,
        "headers": headers,
    }
    cc = [c for c in (cc or []) if c and c.lower() != email["sender_email"].lower()]
    if cc:
        body["cc"] = cc                       # the person who will follow up / who replied, visible to the customer
    if reply_to:
        body["reply_to"] = reply_to
    r = requests.post(f"{RESEND_API}/emails", json=body, timeout=30,
                      headers={"Authorization": f"Bearer {RESEND_API_KEY}"})
    if r.status_code >= 300:
        raise RuntimeError(f"Resend send HTTP {r.status_code}: {r.text[:300]}")


# ---------------------------------------------------------------- background job

def dispatch_and_reply(email: dict, can_send: bool, cc=None, released: bool = False):
    """Routes the prepared email (direct agent or Dispatcher) and replies to the customer.
    cc: people shown in CC of the reply (the reviewer who released a held email)."""
    email_id, recipient, sender = email["email_id"], email["recipient_email"], email["sender_email"]
    direct = direct_agent(recipient)
    if direct:
        log.info("direct %s from %s to %s -> %s", email_id, sender, recipient, direct[0])
        reply, raw = call_agent(direct[1], email)
        agent_id = direct[0]
        update_event(email_id, routed_to=agent_id)
    else:
        log.info("dispatching %s from %s to %s: %s", email_id, sender, recipient, email["subject"])
        reply, raw = call_dispatcher(email)
        agent_id = detect_agent(raw)
        update_event(email_id, routed_to=f"dispatcher:{agent_id or 'unknown'}")
    status, escalated = "REPLIED", ""
    if is_no_agent(reply) and released:
        # a reviewer already looked at this email: answer politely, no second human step
        log.info("released %s but no agent matched - sending the no-answer reply", email_id)
        reply, status, agent_id, cc = NO_ANSWER_REPLY, "NO_ANSWER", "", None
    elif is_no_agent(reply):
        log.info("no agent matched for %s (dispatcher said: %r) - default reply + escalation",
                 email_id, (reply or "")[:200])
        reply, status, agent_id = DEFAULT_REPLY, "DEFAULT_REPLY", ""
        if HITL_EMAILS:
            # human in the loop: ONE email - the acknowledgement, with the reviewer(s) in CC and the customer's
            # message quoted. The reviewer answers with "Reply all", so the customer gets it from the reviewer.
            names = ", ".join(REVIEWER_NAMES.get(e, e) for e in HITL_EMAILS)
            quoted = f"---------- Your message ----------\n{email.get('customer_body') or email['email_body']}"
            reply = (f"{DEFAULT_REPLY}\n\n{names} from our team is copied on this email and will reply to you "
                     f"here.\n\n{quoted}")
            escalated, status = ", ".join(HITL_EMAILS), "ESCALATED"
    if can_send:
        sender_addr = reply_from(recipient, agent_id)
        # escalated: the acknowledgement shows in CC the reviewer(s) who will reply
        reply_cc = HITL_EMAILS if escalated else (cc or [])
        send_reply(email, reply, from_addr=sender_addr, cc=reply_cc)
        update_event(email_id, status=status, agent_reply=reply, dispatcher_raw=raw,
                     replied_from=sender_addr, escalated_to=escalated or None)
        log.info("replied to %s from %s (%s%s)", sender, sender_addr, status,
                 f", escalated to {escalated}" if escalated else "")
    else:
        update_event(email_id, status="NO_REPLY", agent_reply=reply, dispatcher_raw=raw)
        log.info("no reply sent for %s (sending is off)", email_id)


def reviewer_reply_in_thread(email_id, full, message_id, sender, subject, body, to_cc, sender_name):
    """Reviewer replied on an acknowledgement. Reply all (customer in To/CC): the customer already has it from the
    reviewer's own address, so only record it. Reply (to our address only): send it on to the customer."""
    if not DATABASE_URL:
        return
    thread_key = thread_key_for(full, message_id) if (message_id or full.get("headers")) else ""
    with db() as conn:
        row = None
        if thread_key:
            row = conn.execute(
                "SELECT email_id, from_email, to_email, subject, message_id, thread_key FROM inbound_email_events "
                "WHERE thread_key = %s AND status IN ('ESCALATED', 'HUMAN_REPLIED') "
                "ORDER BY received_at DESC LIMIT 1", (thread_key,)).fetchone()
        if not row:                                     # no References header: same subject in 14 days
            for r in conn.execute(
                    "SELECT email_id, from_email, to_email, subject, message_id, thread_key FROM inbound_email_events "
                    "WHERE status IN ('ESCALATED', 'HUMAN_REPLIED') AND received_at > now() - interval '14 days' "
                    "ORDER BY received_at DESC").fetchall():
                if norm_subject(r[3]) == norm_subject(subject):
                    row = r
                    break
    if not row or not body.strip():
        update_event(email_id, status="IGNORED", routed_to="human",
                     error="reviewer email to an agent address with no escalated email in the thread")
        log.info("ignored %s: reviewer %s, no escalated email found", email_id, sender)
        return
    orig_id, customer, to_addr, orig_subject, orig_mid, orig_thread = row
    answer = body.strip()
    if customer in to_cc:
        replied_from = sender                            # Reply all: Gmail already delivered it from the reviewer
    else:
        display = (sender_name or sender.split("@")[0]).replace('"', "").replace("<", "").replace(">", "")
        send_reply({"subject": orig_subject, "message_id": orig_mid, "sender_email": customer,
                    "recipient_email": to_addr}, answer, from_addr=f'"{display} via NHTech" <{to_addr}>',
                   cc=[sender], reply_to=[sender])
        replied_from = f"{to_addr} (as {sender})"
    update_event(orig_id, status="HUMAN_REPLIED", human_reply=answer, agent_reply=answer,
                 decided_by=sender, decided_at="now()")
    update_event(email_id, status="REVIEWER_REPLY", routed_to="human", thread_key=orig_thread,
                 replied_from=replied_from)
    log.info("reviewer %s replied to %s's email %s (%s)", sender, customer, orig_id, replied_from)


def reviewer_name(full: dict, fallback: dict, sender: str) -> str:
    """Reviewer's display name: REVIEWER_NAMES, else the name in the From header, else ''."""
    if REVIEWER_NAMES.get(sender):
        return REVIEWER_NAMES[sender]
    for raw in (header(full.get("headers"), "from"), full.get("from"), fallback.get("from")):
        name = re.sub(r"<[^>]*>", "", str(raw or "")).strip().strip('"').strip()
        if name and "@" not in name:
            return name
    return ""


def process_email(email_id: str, recipient: str, fallback: dict):
    try:
        update_event(email_id, status="PROCESSING")
        simulated = email_id.startswith("sim-")             # /debug/simulate: not in Resend, body comes with the request
        full = resend_get_email(email_id) if (RESEND_API_KEY and not simulated) else dict(fallback)
        html = full.get("html") or ""
        text = full.get("text") or html_to_text(html) or fallback.get("text", "")
        sender = address(full.get("from") or fallback.get("from"))
        subject = full.get("subject") or fallback.get("subject") or ""
        message_id = full.get("message_id") or fallback.get("message_id") or ""
        body = strip_quoted(text)[:20000]
        can_send = SEND_REPLY and (not simulated or bool(fallback.get("send_reply")))

        if recipient.split("@")[0] == ESCALATION_LOCAL:          # a reviewer answering an escalation / hold
            handle_human_reply(email_id, sender, subject, body, reviewer_name(full, fallback, sender))
            return

        to_cc = {address(a) for a in list(full.get("to") or fallback.get("to") or [])
                 + list(full.get("cc") or fallback.get("cc") or [])}

        if sender in HITL_EMAILS:
            # a reviewer answering on the acknowledgement they were CC'd on (never treated as a customer email)
            reviewer_reply_in_thread(email_id, full, message_id, sender, subject, body, to_cc,
                                     reviewer_name(full, fallback, sender))
            return

        # thread: References header first, else same sender + subject
        thread_key = thread_key_for(full, message_id) if (message_id or full.get("headers")) else ""
        if to_cc & set(HITL_EMAILS):
            # the customer is writing to a reviewer too (a human is handling this thread): record, no agent reply
            update_event(email_id, status="HUMAN_THREAD", routed_to="human", thread_key=thread_key or None,
                         message_id=message_id, customer_body=body)
            log.info("%s: customer follow-up with reviewer in to/cc - left to the human", email_id)
            return
        if (not thread_key or thread_key == message_id) and norm_subject(subject) != (subject or "").strip().lower():
            # a reply ("Re: ...") without References headers: find the thread by sender + subject
            thread_key = thread_by_subject(sender, subject, email_id) or thread_key
        thread_key = thread_key or email_id
        history = thread_history(thread_key, email_id)

        attachments_text, attachment_notes = (read_attachments(email_id) if (not simulated and (
            fallback.get("attachments") or full.get("attachments"))) else ("", []))
        update_event(email_id, thread_key=thread_key, message_id=message_id, customer_body=body,
                     attachments="; ".join(attachment_notes) or None)

        email = {
            "email_id": email_id,
            "thread_key": thread_key,
            "sender_email": sender,
            "recipient_email": recipient,
            "subject": subject,
            "email_body": compose_body(body, history, attachments_text)[:40000],
            "customer_body": body,
            "message_id": message_id,
        }

        # compliance screening (before any agent sees the email)
        if SCREENING_MODE in ("observe", "enforce"):
            auth = read_auth(full)
            decision, reason, flags = screen_email(auth, subject, body, html, attachments_text)
            update_event(email_id, auth_spf=auth["spf"], auth_dkim=auth["dkim"], auth_dmarc=auth["dmarc"],
                         screening_flags=json.dumps(flags), screening_mode=SCREENING_MODE, decision=decision,
                         decision_reason=reason or None, decided_by="screening", decided_at="now()")
            log.info("screening %s: %s %s (mode %s, spf=%s dkim=%s dmarc=%s)", email_id, decision, flags,
                     SCREENING_MODE, auth["spf"], auth["dkim"], auth["dmarc"])
            if decision == "HOLD" and SCREENING_MODE == "enforce":
                held_to = hold_for_review(email, reason, flags, auth)
                update_event(email_id, status="HELD", escalated_to=held_to or None,
                             held_payload=json.dumps({**email, "_can_send": can_send}))
                # acknowledgement, but not when the sender may be forged (it would go to the spoofed address)
                if can_send and not any(f.startswith("auth:") for f in flags):
                    ack = HOLD_REPLY or DEFAULT_REPLY
                    send_reply(email, ack, from_addr=reply_from(recipient, ""))
                    update_event(email_id, agent_reply=ack, replied_from=recipient)
                log.info("held %s for review (%s), reviewer: %s", email_id, reason, held_to or "none set")
                return

        dispatch_and_reply(email, can_send)
    except Exception as exc:  # noqa: BLE001
        log.exception("processing %s failed", email_id)
        update_event(email_id, status="FAILED", error=str(exc)[:2000])


def handle_event(event: dict, background: BackgroundTasks) -> dict:
    if event.get("type") != "email.received":
        return {"ignored": "event type " + str(event.get("type"))}
    data = event.get("data") or {}
    email_id = data.get("email_id") or data.get("id")
    recipient = our_recipient(list(data.get("to") or []) + list(data.get("cc") or []))
    sender = address(data.get("from"))
    if not email_id:
        return {"ignored": "no email_id"}
    if not recipient:
        return {"ignored": "not a tenant domain"}          # e.g. ai@helloagent.email - handled elsewhere
    if sender.split("@")[-1] in TENANT_DOMAINS:
        return {"ignored": "sent by our own domain"}         # never answer our own replies (mail loop)
    domain = recipient.split("@")[-1]
    if not claim_email(email_id, domain, sender, recipient, data.get("subject") or ""):
        return {"ignored": "duplicate", "email_id": email_id}
    background.add_task(process_email, email_id, recipient, data)
    return {"accepted": email_id, "tenant": domain}


# ---------------------------------------------------------------- routes

@app.get("/")
def health():
    return {"status": "running", "tenant_domains": TENANT_DOMAINS}


@app.post("/webhooks/resend")
async def resend_webhook(request: Request, background: BackgroundTasks,
                         svix_id: str = Header(""), svix_timestamp: str = Header(""), svix_signature: str = Header("")):
    raw = await request.body()
    if not verify_signature(raw, svix_id, svix_timestamp, svix_signature):
        raise HTTPException(status_code=401, detail="invalid signature")
    try:
        event = json.loads(raw)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid JSON")
    result = handle_event(event, background)
    log.info("webhook: %s", result)
    return result


@app.post("/debug/simulate")
async def simulate(request: Request, background: BackgroundTasks, x_debug_token: str = Header("")):
    """Test without sending a real email. Runs the same pipeline as a real email (screening, routing, hold).
    Body: {"from": "...", "to": "info@agents.nhtech.link", "subject": "...", "text": "...",
           "html": "<optional>", "authentication": {"spf": "pass", "dkim": "pass", "dmarc": "fail"},
           "send_reply": false}
    Disabled unless DEBUG_TOKEN is set; the request must send the same value in the X-Debug-Token header."""
    if not DEBUG_TOKEN or not hmac.compare_digest(x_debug_token, DEBUG_TOKEN):
        raise HTTPException(status_code=404)
    body = await request.json()
    email_id = "sim-" + str(body.get("email_id") or int(time.time() * 1000)).removeprefix("sim-")
    recipient = our_recipient([body.get("to", "")])
    if not recipient:
        raise HTTPException(status_code=400, detail=f"'to' must be on {TENANT_DOMAINS}")
    sender = address(body.get("from"))
    if not claim_email(email_id, recipient.split("@")[-1], sender, recipient, body.get("subject", "")):
        return {"ignored": "duplicate", "email_id": email_id}
    background.add_task(process_email, email_id, recipient, body)
    return {"accepted": email_id, "token": escalation_token(email_id)}


@app.post("/debug/decide")
async def debug_decide(request: Request, background: BackgroundTasks, x_debug_token: str = Header("")):
    """Release / discard a held email without replying by email: {"email_id": "...", "action": "RELEASE"}."""
    if not DEBUG_TOKEN or not hmac.compare_digest(x_debug_token, DEBUG_TOKEN) or not DATABASE_URL:
        raise HTTPException(status_code=404)
    body = await request.json()
    action = str(body.get("action", "")).upper()
    if action not in ("RELEASE", "DISCARD"):
        raise HTTPException(status_code=400, detail="action must be RELEASE or DISCARD")
    background.add_task(decide_held, str(body.get("email_id", "")), action, "debug", str(body.get("note", "")))
    return {"accepted": action}


@app.get("/debug/events")
def events(x_debug_token: str = Header("")):
    """Last 20 processed emails (status, agent reply, error). Same DEBUG_TOKEN protection."""
    if not DEBUG_TOKEN or not hmac.compare_digest(x_debug_token, DEBUG_TOKEN) or not DATABASE_URL:
        raise HTTPException(status_code=404)
    with db() as conn:
        rows = conn.execute(
            "SELECT email_id, from_email, to_email, subject, status, routed_to, thread_key, attachments, "
            "decision, decision_reason, screening_flags, auth_spf, auth_dkim, auth_dmarc, decided_by, "
            "left(agent_reply, 500), error, received_at "
            "FROM inbound_email_events ORDER BY received_at DESC LIMIT 20").fetchall()
    keys = ["email_id", "from", "to", "subject", "status", "routed_to", "thread_key", "attachments",
            "decision", "decision_reason", "screening_flags", "spf", "dkim", "dmarc", "decided_by",
            "agent_reply", "error", "received_at"]
    return [dict(zip(keys, map(str, r))) for r in rows]