CREATE TABLE IF NOT EXISTS users (
  id bigserial PRIMARY KEY, full_name text NOT NULL, email text NOT NULL UNIQUE,
  phone text NOT NULL, address text NOT NULL, dob date NOT NULL,
  loyalty_number text NOT NULL, password_hash bytea NOT NULL, salt bytea NOT NULL);
CREATE TABLE IF NOT EXISTS sessions (
  token_hash bytea PRIMARY KEY, user_id bigint NOT NULL REFERENCES users,
  expires_at timestamptz NOT NULL DEFAULT now() + interval '12 hours');
CREATE TABLE IF NOT EXISTS products (
  id int PRIMARY KEY, name text NOT NULL, price int NOT NULL CHECK (price > 0),
  stock int NOT NULL CHECK (stock >= 0));
CREATE TABLE IF NOT EXISTS orders (
  id bigserial PRIMARY KEY, user_id bigint NOT NULL REFERENCES users, total int NOT NULL,
  items jsonb NOT NULL, card_token text NOT NULL, card_last4 text NOT NULL,
  status text NOT NULL DEFAULT 'pending', created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS outbox (
  id bigserial PRIMARY KEY, topic text NOT NULL, key text NOT NULL, payload jsonb NOT NULL,
  sent_at timestamptz);
CREATE INDEX IF NOT EXISTS outbox_unsent ON outbox (id) WHERE sent_at IS NULL;
-- The log store. Only the sink writes here, and only from the clean topic.
CREATE TABLE IF NOT EXISTS clean_logs (
  id bigserial PRIMARY KEY, received_at timestamptz NOT NULL DEFAULT now(), line text NOT NULL);
INSERT INTO products VALUES
  (1,'Filter coffee powder, 500 g',320,100000), (2,'Steel water bottle, 1 L',549,100000),
  (3,'Cotton kurta',1299,100000), (4,'Wireless earbuds',2499,100000),
  (5,'Mixer grinder',4199,100000), (6,'Office chair',8999,100000),
  (7,'55-inch television',54999,100000)
ON CONFLICT (id) DO NOTHING;
