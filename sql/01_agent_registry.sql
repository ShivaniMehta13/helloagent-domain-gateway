-- Hello Agent custom-domain POC: agent registry on your own Neon database.
-- Run in Neon -> SQL Editor. Column names follow the existing registry export
-- (the Agent Registry Router / Generic A2A Executor read these columns).
-- Before running: check in the "Agent Registry Router" node code that the table name is agent_registry.

CREATE TABLE IF NOT EXISTS agent_registry (
    agent_id          TEXT PRIMARY KEY,
    agent_name        TEXT NOT NULL,
    description       TEXT,
    routing_hints     TEXT[]      DEFAULT '{}',
    example_queries   TEXT[]      DEFAULT '{}',
    input_schema      JSONB       DEFAULT '{}'::jsonb,
    output_type       TEXT        DEFAULT 'text',
    a2a_endpoint      TEXT NOT NULL,
    auth_config_key   TEXT        DEFAULT 'OTTOM8_API_KEY',
    depends_on        TEXT[]      DEFAULT '{}',
    max_retries       INTEGER     DEFAULT 0,
    timeout_seconds   INTEGER     DEFAULT 60,
    is_active         BOOLEAN     DEFAULT TRUE,
    version           INTEGER     DEFAULT 1,
    created_at        TIMESTAMPTZ DEFAULT now(),
    updated_at        TIMESTAMPTZ DEFAULT now(),
    routing_type      TEXT        DEFAULT 'intent',
    recipient_emails  TEXT[]      DEFAULT '{}',
    priority          INTEGER     DEFAULT 10,
    invocation_config JSONB       DEFAULT '{}'::jsonb
);

-- Replace each <...-flow-id> with the flow id from that flow's URL in YOUR Ottom8 workspace
-- (ottom8.nhtech.link/flow/<flow-id>/...).

INSERT INTO agent_registry (agent_id, agent_name, description, routing_hints, example_queries, input_schema,
                            output_type, a2a_endpoint, timeout_seconds, routing_type, recipient_emails, priority,
                            invocation_config)
VALUES
('finance-agent', 'Finance Agent (News Intelligence)',
 'Answers finance questions: market and company news, portfolio and stock updates, financial insights.',
 '{finance,financial,stock,market,portfolio,investment,"market news",revenue,shares}',
 '{"What is the latest news on Infosys stock?","Give me a market update for my portfolio","How did the banking sector perform this week?"}',
 '{"required": ["query"]}', 'text',
 'https://ottom8.nhtech.link/api/v1/run/<finance-flow-id>?stream=false', 120, 'intent', '{}', 10,
 '{"input_type": "chat", "log_inbound": false, "output_type": "chat", "payload_type": "chat", "response_parser": "chat_message", "agent_sends_email": false, "generate_session_id": true}'),

('sales-agent', 'Sales Agent',
 'Handles sales enquiries: pricing, plans, quotes, demos, product features and purchase questions.',
 '{sales,pricing,price,quote,quotation,plan,demo,purchase,buy,"product enquiry"}',
 '{"What is the price for 50 users?","Can I get a quote for the enterprise plan?","I want to book a product demo"}',
 '{"required": ["query"]}', 'text',
 'https://ottom8.nhtech.link/api/v1/run/<sales-flow-id>?stream=false', 60, 'intent', '{}', 10,
 '{"input_type": "chat", "log_inbound": false, "output_type": "chat", "payload_type": "chat", "response_parser": "chat_message", "agent_sends_email": false, "generate_session_id": true}'),

('customer-support-agent', 'Customer Support Agent',
 'Handles support requests: complaints, issues, account problems, refunds, order status and how-to questions.',
 '{support,help,issue,problem,complaint,refund,"not working",error,"order status",account}',
 '{"My account is locked","The product is not working after the update","I want a refund for my order"}',
 '{"required": ["query"]}', 'text',
 'https://ottom8.nhtech.link/api/v1/run/<support-flow-id>?stream=false', 60, 'intent', '{}', 10,
 '{"input_type": "chat", "log_inbound": false, "output_type": "chat", "payload_type": "chat", "response_parser": "chat_message", "agent_sends_email": false, "generate_session_id": true}')
ON CONFLICT (agent_id) DO NOTHING;

-- Check:
-- SELECT agent_id, agent_name, a2a_endpoint, is_active FROM agent_registry;

-- inbound_email_events (gateway log + duplicate check) is created by the gateway itself on startup.
-- See the last 20 emails:
-- SELECT email_id, from_email, to_email, subject, status, agent_reply, error, received_at
-- FROM inbound_email_events ORDER BY received_at DESC LIMIT 20;
