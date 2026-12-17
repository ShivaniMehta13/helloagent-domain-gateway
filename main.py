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
DEFAULT_REPLY = env("DEFAULT_REPLY", (
    "Thank you for writing to us. We have received your email and shared it with our team. "
    "Someone from the right team will get back to you shortly.\n\nRegards,\nNHTech Team"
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
"""


def db():
    return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=15)


@app.on_event("startup")
def create_table():
    if not DATABASE_URL:
        log.warning("DATABASE_URL is not set - idempotency and logging are disabled")
        return
    with db() as conn:
        conn.execute(DDL)


def claim_email(email_id: str, domain: str, sender: str, to: str, subject: str) -> bool:
    """True if this email_id is new (we own it now); False if it was already received (Resend retry)."""
    if not DATABASE_URL:
        return True
    with db() as conn:
        cur = conn.execute(
            "INSERT INTO inbound_email_events (email_id, tenant_domain, from_email, to_email, subject) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (email_id) DO NOTHING",
            (email_id, domain, sender, to, subject))
        return cur.rowcount == 1


def update_event(email_id: str, **fields):
    if not DATABASE_URL or not fields:
        return
    cols = ", ".join(f"{k} = %s" for k in fields) + ", updated_at = now()"
    with db() as conn:
        conn.execute(f"UPDATE inbound_email_events SET {cols} WHERE email_id = %s", (*fields.values(), email_id))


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
    """Drops the quoted earlier thread ('On ... wrote:' and '>' lines) so the agent sees only the new message."""
    out = []
    for line in (text or "").splitlines():
        if re.match(r"^\s*On .+wrote:\s*$", line) or line.strip().startswith("-----Original Message"):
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
        "session_id": email["email_id"],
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


def is_no_agent(reply: str) -> bool:
    """True if the Dispatcher could not pick an agent (empty reply or its 'no suitable agent' message)."""
    text = (reply or "").strip().lower()
    return not text or any(p in text for p in NO_AGENT_PATTERNS)


def send_reply(email: dict, reply_text: str):
    subject = email["subject"] or "(no subject)"
    if not subject.lower().startswith("re:"):
        subject = "Re: " + subject
    headers = {}
    if email.get("message_id"):
        headers = {"In-Reply-To": email["message_id"], "References": email["message_id"]}
    body = {
        "from": f"Hello Agent <{email['recipient_email']}>",      # reply from the address the customer wrote to
        "to": [email["sender_email"]],
        "subject": subject,
        "text": reply_text,
        "headers": headers,
    }
    r = requests.post(f"{RESEND_API}/emails", json=body, timeout=30,
                      headers={"Authorization": f"Bearer {RESEND_API_KEY}"})
    if r.status_code >= 300:
        raise RuntimeError(f"Resend send HTTP {r.status_code}: {r.text[:300]}")


# ---------------------------------------------------------------- background job

def process_email(email_id: str, recipient: str, fallback: dict):
    try:
        update_event(email_id, status="PROCESSING")
        full = resend_get_email(email_id) if RESEND_API_KEY else {}
        text = full.get("text") or html_to_text(full.get("html") or "") or fallback.get("text", "")
        email = {
            "email_id": email_id,
            "sender_email": address(full.get("from") or fallback.get("from")),
            "recipient_email": recipient,
            "subject": full.get("subject") or fallback.get("subject") or "",
            "email_body": strip_quoted(text)[:20000],
            "message_id": full.get("message_id") or fallback.get("message_id") or "",
        }
        log.info("dispatching %s from %s to %s: %s", email_id, email["sender_email"], recipient, email["subject"])
        reply, raw = call_dispatcher(email)
        status = "REPLIED"
        if is_no_agent(reply):
            log.info("no agent matched for %s (dispatcher said: %r) - sending the default reply",
                     email_id, (reply or "")[:200])
            reply, status = DEFAULT_REPLY, "DEFAULT_REPLY"
        if SEND_REPLY:
            send_reply(email, reply)
            update_event(email_id, status=status, agent_reply=reply, dispatcher_raw=raw)
            log.info("replied to %s (%s)", email["sender_email"], status)
        else:
            update_event(email_id, status="NO_REPLY", agent_reply=reply, dispatcher_raw=raw)
            log.info("no reply sent for %s (SEND_REPLY=false)", email_id)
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
    """Test without sending a real email: {"from": "...", "to": "info@agents.nhtech.link", "subject": "...", "text": "..."}.
    Disabled unless DEBUG_TOKEN is set; the request must send the same value in the X-Debug-Token header."""
    if not DEBUG_TOKEN or not hmac.compare_digest(x_debug_token, DEBUG_TOKEN):
        raise HTTPException(status_code=404)
    body = await request.json()
    email_id = body.get("email_id") or f"sim-{int(time.time() * 1000)}"
    recipient = our_recipient([body.get("to", "")])
    if not recipient:
        raise HTTPException(status_code=400, detail=f"'to' must be on {TENANT_DOMAINS}")
    sender = address(body.get("from"))
    if not claim_email(email_id, recipient.split("@")[-1], sender, recipient, body.get("subject", "")):
        return {"ignored": "duplicate", "email_id": email_id}
    # simulated emails do not exist in Resend: the body comes from the request instead of being fetched

    def run():
        email = {"email_id": email_id, "sender_email": sender, "recipient_email": recipient,
                 "subject": body.get("subject", ""), "email_body": body.get("text", ""), "message_id": ""}
        try:
            update_event(email_id, status="PROCESSING")
            reply, raw = call_dispatcher(email)
            if reply and SEND_REPLY and body.get("send_reply", False) and RESEND_API_KEY:
                send_reply(email, reply)
                update_event(email_id, status="REPLIED", agent_reply=reply, dispatcher_raw=raw)
            else:
                update_event(email_id, status="NO_REPLY", agent_reply=reply, dispatcher_raw=raw)
            log.info("simulate %s -> %s", email_id, reply[:300])
        except Exception as exc:  # noqa: BLE001
            log.exception("simulate failed")
            update_event(email_id, status="FAILED", error=str(exc)[:2000])

    background.add_task(run)
    return {"accepted": email_id}


@app.get("/debug/events")
def events(x_debug_token: str = Header("")):
    """Last 20 processed emails (status, agent reply, error). Same DEBUG_TOKEN protection."""
    if not DEBUG_TOKEN or not hmac.compare_digest(x_debug_token, DEBUG_TOKEN) or not DATABASE_URL:
        raise HTTPException(status_code=404)
    with db() as conn:
        rows = conn.execute(
            "SELECT email_id, from_email, to_email, subject, status, left(agent_reply, 500), error, received_at "
            "FROM inbound_email_events ORDER BY received_at DESC LIMIT 20").fetchall()
    keys = ["email_id", "from", "to", "subject", "status", "agent_reply", "error", "received_at"]
    return [dict(zip(keys, map(str, r))) for r in rows]