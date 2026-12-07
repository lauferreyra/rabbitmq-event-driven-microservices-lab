CREATE TABLE IF NOT EXISTS orders (
  id UUID PRIMARY KEY,
  customer_id TEXT NOT NULL,
  items JSONB NOT NULL,
  status TEXT NOT NULL,
  fail_stock BOOLEAN NOT NULL DEFAULT FALSE,
  fail_payment BOOLEAN NOT NULL DEFAULT FALSE,
  progress INT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS order_timeline (
  id BIGSERIAL PRIMARY KEY,
  order_id UUID NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS notifications (
  id BIGSERIAL PRIMARY KEY,
  order_id UUID NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS analytics_events (
  id BIGSERIAL PRIMARY KEY,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS processed_messages (
  service_name TEXT NOT NULL,
  message_id TEXT NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (service_name, message_id)
);

ALTER TABLE orders ADD COLUMN IF NOT EXISTS status_rank INT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS message_outbox (
 id BIGSERIAL PRIMARY KEY,
 exchange_name TEXT NOT NULL,
 routing_key TEXT NOT NULL,
 body JSONB NOT NULL,
 message_id TEXT NOT NULL,
 headers JSONB NOT NULL DEFAULT '{}',
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 published_at TIMESTAMPTZ,
 UNIQUE(exchange_name,routing_key,message_id)
);
CREATE INDEX IF NOT EXISTS message_outbox_pending ON message_outbox(id) WHERE published_at IS NULL;
