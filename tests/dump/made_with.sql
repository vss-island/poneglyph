CREATE TYPE status AS ENUM ('new', 'paid', 'sent; done');
COMMENT ON TYPE status IS 'What has happened to an order';
CREATE SEQUENCE invoice_numbers START 1000 INCREMENT 10 CACHE 5;
CREATE TABLE customers (
  id serial PRIMARY KEY, email varchar(100) NOT NULL UNIQUE, name text NOT NULL DEFAULT 'nobody',
  created_at timestamptz NOT NULL DEFAULT now(), born date, vip boolean DEFAULT false NOT NULL,
  CONSTRAINT has_at CHECK (email LIKE '%@%'));
CREATE TABLE "Order Items" (
  order_id bigint NOT NULL, line smallint NOT NULL, sku char(8) NOT NULL, price numeric(12,2) NOT NULL,
  amount int DEFAULT 1 NOT NULL CHECK (amount > 0), notes text[], "Weird ""name" text,
  PRIMARY KEY (order_id, line));
CREATE TABLE orders (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, customer int NOT NULL REFERENCES customers ON DELETE CASCADE,
  invoice int DEFAULT nextval('invoice_numbers') UNIQUE, state status DEFAULT 'new' NOT NULL,
  data jsonb DEFAULT '{}' NOT NULL, raw json, took interval, at time(3), digest bytea, token uuid DEFAULT gen_random_uuid(),
  weight double precision, ratio real, updated timestamp(0));
ALTER TABLE "Order Items" ADD FOREIGN KEY (order_id) REFERENCES orders ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE log (at timestamptz, message text);
CREATE TABLE tree (id int PRIMARY KEY, parent int REFERENCES tree ON DELETE SET NULL, code text, UNIQUE (code, parent));
CREATE INDEX ON orders (customer, state);
CREATE UNIQUE INDEX tokens ON orders (token);
CREATE INDEX "by sku" ON "Order Items" (sku);
CREATE VIEW totals AS SELECT c.id, c.name, sum(i.price * i.amount) AS total, count(DISTINCT o.id) AS orders FROM customers c LEFT JOIN orders o ON o.customer = c.id LEFT JOIN "Order Items" i ON i.order_id = o.id GROUP BY c.id, c.name;
CREATE VIEW late AS SELECT o.id, CASE WHEN o.state = 'new' THEN 'waiting' ELSE upper(o.state::text) END AS what, o.updated::date + 3 AS due FROM orders o WHERE o.state IN ('new', 'paid') AND EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer AND c.vip) ORDER BY o.id;
CREATE VIEW ranks AS WITH big AS (SELECT * FROM totals WHERE total > 10) SELECT id, total, rank() OVER (ORDER BY total DESC) AS place FROM big UNION ALL SELECT id, 0, NULL FROM customers WHERE NOT vip;
COMMENT ON TABLE customers IS 'It''s who buys';
COMMENT ON COLUMN orders.state IS 'See the type';
COMMENT ON COLUMN "Order Items"."Weird ""name" IS E'two\nlines \\ backslash';
COMMENT ON CONSTRAINT has_at ON customers IS 'Not a full check';
COMMENT ON INDEX "by sku" IS 'For the warehouse';
COMMENT ON VIEW totals IS 'Slow';
COMMENT ON SEQUENCE invoice_numbers IS 'Never goes back';
INSERT INTO customers (email, name, created_at, born, vip) SELECT 'c' || n || '@x.org', CASE WHEN n % 7 = 0 THEN E'tab\there' ELSE 'name ' || n END, timestamptz '2026-01-01 00:00+00' + n * interval '1 hour', date '1970-01-01' + n * 100, n % 3 = 0 FROM generate_series(1, 20) n;
INSERT INTO orders (customer, state, data, raw, took, at, digest, weight, ratio, updated) SELECT 1 + n % 20, (ARRAY['new','paid','sent; done'])[1 + n % 3]::status, jsonb_build_object('n', n, 'a', ARRAY[n, n + 1]), '{"b" : 1, "a":2}', n * interval '1 day 2 hours', time '12:00' + n * interval '1.5 second', decode(lpad(to_hex(n), 8, '0'), 'hex'), n / 7.0, n / 3.0, timestamp '2026-02-01' + n * interval '1 minute' FROM generate_series(1, 60) n;
INSERT INTO "Order Items" SELECT 1 + n % 60, n / 60, 'S' || n % 50, (n % 900) / 100.0, 1 + n % 4, CASE WHEN n % 5 = 0 THEN ARRAY['a,b', NULL, '"q"', E'back\\slash'] END, CASE WHEN n % 11 = 0 THEN '\N' WHEN n % 13 = 0 THEN '' END FROM generate_series(0, 149) n;
INSERT INTO log VALUES (NULL, NULL), ('2026-01-01', 'same'), ('2026-01-01', 'same'), ('2026-01-02', E'line\nbreak');
INSERT INTO tree VALUES (1, NULL, 'root'), (2, 1, 'a'), (3, 1, 'b');
