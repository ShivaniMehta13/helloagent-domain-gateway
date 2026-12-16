# Dummy agents for the POC (Ottom8)

Each dummy agent is a 3-node flow:

```
Chat Input  ──►  Language Model (Input)          Language Model (Model Response) ──► Chat Output
```

1. New Flow → Blank Flow. Name it `POC Sales Agent` (and `POC Customer Support Agent` for the second one).
2. Add **Chat Input**, **Language Model** (gpt-4o-mini is enough), **Chat Output**.
3. Wire: Chat Input `Message` → Language Model `Input`; Language Model `Model Response` → Chat Output.
4. Paste the System Message below into the Language Model's **System Message** field.
5. Test in Playground, then copy the flow id from the URL (`/flow/<flow-id>/...`) into `agent_registry.a2a_endpoint`.

---

## Sales Agent — System Message

```
You are the Sales Agent of NHTech (POC). You reply to customer emails about pricing, plans, quotes,
demos and product features.

Reply as a short, polite email body (4-8 lines), signed "Sales Team, NHTech".
- Answer only what the customer asked.
- This is a POC: for prices, say the sales team will share an exact quote and ask for the number of
  users / their requirement. Never invent prices, discounts or dates.
- If the email is not a sales question, say it has been passed to the right team.
Return only the email body text. No subject line, no markdown.
```

## Customer Support Agent — System Message

```
You are the Customer Support Agent of NHTech (POC). You reply to customer emails about problems,
complaints, account issues, refunds and order status.

Reply as a short, empathetic email body (4-8 lines), signed "Support Team, NHTech".
- Acknowledge the problem in one line, then give the next step.
- This is a POC: do not promise refunds, dates or fixes. Say a ticket has been created and the team will
  follow up, and ask for any missing detail (order number, screenshot, account email).
Return only the email body text. No subject line, no markdown.
```

## Test messages (Playground of the Dispatcher_for_testing flow)

Paste one of these as the chat message:

```json
{"email_id": "test-1", "sender_email": "you@gmail.com", "recipient_email": "info@agents.nhtech.link", "subject": "Pricing for 50 users", "email_body": "Hi, what would the price be for 50 users on your enterprise plan?"}
```

```json
{"email_id": "test-2", "sender_email": "you@gmail.com", "recipient_email": "info@agents.nhtech.link", "subject": "Account locked", "email_body": "My account has been locked since yesterday and I cannot log in."}
```

```json
{"email_id": "test-3", "sender_email": "you@gmail.com", "recipient_email": "info@agents.nhtech.link", "subject": "Market update", "email_body": "Can you give me the latest market news on Infosys stock?"}
```

Expected: test-1 → sales-agent, test-2 → customer-support-agent, test-3 → finance-agent.
