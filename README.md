# helloagent-domain-gateway

POC for Hello Agent on a customer-style domain (`info@agents.nhtech.link`).

```
Customer email ─► info@agents.nhtech.link ─► Resend (email.received) ─► this gateway (Render)
     ▲                                                                        │ verify signature, filter domain,
     │                                                                        │ de-duplicate (Neon), fetch body
     └──────── reply from info@agents.nhtech.link ◄── Resend ◄── gateway ◄── Dispatcher (Ottom8)
                                                                               ├─ finance-agent
                                                                               ├─ sales-agent
                                                                               └─ customer-support-agent
```

## Files
- `main.py` — FastAPI gateway
- `sql/01_agent_registry.sql` — registry table + 3 agents for your Neon DB
- `agents/dummy_agent_prompts.md` — Sales / Support dummy agents + Dispatcher test messages
- `.env.example` — environment variables (real values only on Render / local `.env`, never committed)

## Endpoints
| Method | Path | Use |
|---|---|---|
| GET | `/` | health check |
| POST | `/webhooks/resend` | Resend webhook (signed) |
| POST | `/debug/simulate` | test without a real email (header `X-Debug-Token`) |
| GET | `/debug/events` | last 20 emails with status / reply / error (header `X-Debug-Token`) |

## Run locally
```bash
python -m venv .venv
.venv\Scripts\activate            # Windows   (Mac/Linux: source .venv/bin/activate)
pip install -r requirements.txt
copy .env.example .env            # fill real values
uvicorn main:app --reload --env-file .env
```

## Render
- Build command: `pip install -r requirements.txt`
- Start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`
- Environment: every key from `.env.example`
