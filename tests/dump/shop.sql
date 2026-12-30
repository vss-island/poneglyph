--
-- PostgreSQL database dump
--

\restrict eagZsABVQtEtRy5g5tWeRf7TrDDTDj3FwArvgridvvy7rYFTB2dvatstikoIggm

-- Dumped from database version 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
-- Dumped by pg_dump version 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

ALTER TABLE IF EXISTS ONLY public.tree DROP CONSTRAINT IF EXISTS tree_parent_fkey;
ALTER TABLE IF EXISTS ONLY public.orders DROP CONSTRAINT IF EXISTS orders_customer_fkey;
ALTER TABLE IF EXISTS ONLY public."Order Items" DROP CONSTRAINT IF EXISTS "Order Items_order_id_fkey";
DROP INDEX IF EXISTS public.tokens;
DROP INDEX IF EXISTS public.orders_customer_state_idx;
DROP INDEX IF EXISTS public."by sku";
ALTER TABLE IF EXISTS ONLY public.tree DROP CONSTRAINT IF EXISTS tree_pkey;
ALTER TABLE IF EXISTS ONLY public.tree DROP CONSTRAINT IF EXISTS tree_code_parent_key;
ALTER TABLE IF EXISTS ONLY public.orders DROP CONSTRAINT IF EXISTS orders_pkey;
ALTER TABLE IF EXISTS ONLY public.orders DROP CONSTRAINT IF EXISTS orders_invoice_key;
ALTER TABLE IF EXISTS ONLY public.customers DROP CONSTRAINT IF EXISTS customers_pkey;
ALTER TABLE IF EXISTS ONLY public.customers DROP CONSTRAINT IF EXISTS customers_email_key;
ALTER TABLE IF EXISTS ONLY public."Order Items" DROP CONSTRAINT IF EXISTS "Order Items_pkey";
ALTER TABLE IF EXISTS public.customers ALTER COLUMN id DROP DEFAULT;
DROP TABLE IF EXISTS public.tree;
DROP VIEW IF EXISTS public.ranks;
DROP VIEW IF EXISTS public.totals;
DROP TABLE IF EXISTS public.log;
DROP VIEW IF EXISTS public.late;
DROP TABLE IF EXISTS public.orders;
DROP SEQUENCE IF EXISTS public.invoice_numbers;
DROP SEQUENCE IF EXISTS public.customers_id_seq;
DROP TABLE IF EXISTS public.customers;
DROP TABLE IF EXISTS public."Order Items";
DROP TYPE IF EXISTS public.status;
--
-- Name: status; Type: TYPE; Schema: public; Owner: postgres
--

CREATE TYPE public.status AS ENUM (
    'new',
    'paid',
    'sent; done'
);


ALTER TYPE public.status OWNER TO postgres;

--
-- Name: TYPE status; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON TYPE public.status IS 'What has happened to an order';


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: Order Items; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public."Order Items" (
    order_id bigint NOT NULL,
    line smallint NOT NULL,
    sku character(8) NOT NULL,
    price numeric(12,2) NOT NULL,
    amount integer DEFAULT 1 NOT NULL,
    notes text[],
    "Weird ""name" text,
    CONSTRAINT "Order Items_amount_check" CHECK ((amount > 0))
);


ALTER TABLE public."Order Items" OWNER TO postgres;

--
-- Name: COLUMN "Order Items"."Weird ""name"; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON COLUMN public."Order Items"."Weird ""name" IS 'two
lines \ backslash';


--
-- Name: customers; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.customers (
    id integer NOT NULL,
    email character varying(100) NOT NULL,
    name text DEFAULT 'nobody'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    born date,
    vip boolean DEFAULT false NOT NULL,
    CONSTRAINT has_at CHECK (((email)::text ~~ '%@%'::text))
);


ALTER TABLE public.customers OWNER TO postgres;

--
-- Name: TABLE customers; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON TABLE public.customers IS 'It''s who buys';


--
-- Name: CONSTRAINT has_at ON customers; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON CONSTRAINT has_at ON public.customers IS 'Not a full check';


--
-- Name: customers_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.customers_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.customers_id_seq OWNER TO postgres;

--
-- Name: customers_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public.customers_id_seq OWNED BY public.customers.id;


--
-- Name: invoice_numbers; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.invoice_numbers
    START WITH 1000
    INCREMENT BY 10
    NO MINVALUE
    NO MAXVALUE
    CACHE 5;


ALTER SEQUENCE public.invoice_numbers OWNER TO postgres;

--
-- Name: SEQUENCE invoice_numbers; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON SEQUENCE public.invoice_numbers IS 'Never goes back';


--
-- Name: orders; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.orders (
    id bigint NOT NULL,
    customer integer NOT NULL,
    invoice integer DEFAULT nextval('public.invoice_numbers'::regclass),
    state public.status DEFAULT 'new'::public.status NOT NULL,
    data jsonb DEFAULT '{}'::jsonb NOT NULL,
    raw json,
    took interval,
    at time(3) without time zone,
    digest bytea,
    token uuid DEFAULT gen_random_uuid(),
    weight double precision,
    ratio real,
    updated timestamp(0) without time zone
);


ALTER TABLE public.orders OWNER TO postgres;

--
-- Name: COLUMN orders.state; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON COLUMN public.orders.state IS 'See the type';


--
-- Name: late; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.late AS
 SELECT id,
        CASE
            WHEN (state = 'new'::public.status) THEN 'waiting'::text
            ELSE upper((state)::text)
        END AS what,
    ((updated)::date + 3) AS due
   FROM public.orders o
  WHERE ((state = ANY (ARRAY['new'::public.status, 'paid'::public.status])) AND (EXISTS ( SELECT 1
           FROM public.customers c
          WHERE ((c.id = o.customer) AND c.vip))))
  ORDER BY id;


ALTER VIEW public.late OWNER TO postgres;

--
-- Name: log; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.log (
    at timestamp with time zone,
    message text
);


ALTER TABLE public.log OWNER TO postgres;

--
-- Name: orders_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

ALTER TABLE public.orders ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.orders_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: totals; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.totals AS
 SELECT c.id,
    c.name,
    sum((i.price * (i.amount)::numeric)) AS total,
    count(DISTINCT o.id) AS orders
   FROM ((public.customers c
     LEFT JOIN public.orders o ON ((o.customer = c.id)))
     LEFT JOIN public."Order Items" i ON ((i.order_id = o.id)))
  GROUP BY c.id, c.name;


ALTER VIEW public.totals OWNER TO postgres;

--
-- Name: VIEW totals; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON VIEW public.totals IS 'Slow';


--
-- Name: ranks; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.ranks AS
 WITH big AS (
         SELECT totals.id,
            totals.name,
            totals.total,
            totals.orders
           FROM public.totals
          WHERE (totals.total > (10)::numeric)
        )
 SELECT big.id,
    big.total,
    rank() OVER (ORDER BY big.total DESC) AS place
   FROM big
UNION ALL
 SELECT customers.id,
    0 AS total,
    NULL::bigint AS place
   FROM public.customers
  WHERE (NOT customers.vip);


ALTER VIEW public.ranks OWNER TO postgres;

--
-- Name: tree; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.tree (
    id integer NOT NULL,
    parent integer,
    code text
);


ALTER TABLE public.tree OWNER TO postgres;

--
-- Name: customers id; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.customers ALTER COLUMN id SET DEFAULT nextval('public.customers_id_seq'::regclass);


--
-- Data for Name: Order Items; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public."Order Items" (order_id, line, sku, price, amount, notes, "Weird ""name") FROM stdin;
1	0	S0      	0.00	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\\N
2	0	S1      	0.01	2	\N	\N
3	0	S2      	0.02	3	\N	\N
4	0	S3      	0.03	4	\N	\N
5	0	S4      	0.04	1	\N	\N
6	0	S5      	0.05	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
7	0	S6      	0.06	3	\N	\N
8	0	S7      	0.07	4	\N	\N
9	0	S8      	0.08	1	\N	\N
10	0	S9      	0.09	2	\N	\N
11	0	S10     	0.10	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
12	0	S11     	0.11	4	\N	\\N
13	0	S12     	0.12	1	\N	\N
14	0	S13     	0.13	2	\N	
15	0	S14     	0.14	3	\N	\N
16	0	S15     	0.15	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
17	0	S16     	0.16	1	\N	\N
18	0	S17     	0.17	2	\N	\N
19	0	S18     	0.18	3	\N	\N
20	0	S19     	0.19	4	\N	\N
21	0	S20     	0.20	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
22	0	S21     	0.21	2	\N	\N
23	0	S22     	0.22	3	\N	\\N
24	0	S23     	0.23	4	\N	\N
25	0	S24     	0.24	1	\N	\N
26	0	S25     	0.25	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
27	0	S26     	0.26	3	\N	
28	0	S27     	0.27	4	\N	\N
29	0	S28     	0.28	1	\N	\N
30	0	S29     	0.29	2	\N	\N
31	0	S30     	0.30	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
32	0	S31     	0.31	4	\N	\N
33	0	S32     	0.32	1	\N	\N
34	0	S33     	0.33	2	\N	\\N
35	0	S34     	0.34	3	\N	\N
36	0	S35     	0.35	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
37	0	S36     	0.36	1	\N	\N
38	0	S37     	0.37	2	\N	\N
39	0	S38     	0.38	3	\N	\N
40	0	S39     	0.39	4	\N	
41	0	S40     	0.40	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
42	0	S41     	0.41	2	\N	\N
43	0	S42     	0.42	3	\N	\N
44	0	S43     	0.43	4	\N	\N
45	0	S44     	0.44	1	\N	\\N
46	0	S45     	0.45	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
47	0	S46     	0.46	3	\N	\N
48	0	S47     	0.47	4	\N	\N
49	0	S48     	0.48	1	\N	\N
50	0	S49     	0.49	2	\N	\N
51	0	S0      	0.50	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
52	0	S1      	0.51	4	\N	\N
53	0	S2      	0.52	1	\N	
54	0	S3      	0.53	2	\N	\N
55	0	S4      	0.54	3	\N	\N
56	0	S5      	0.55	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\\N
57	0	S6      	0.56	1	\N	\N
58	0	S7      	0.57	2	\N	\N
59	0	S8      	0.58	3	\N	\N
60	0	S9      	0.59	4	\N	\N
1	1	S10     	0.60	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
2	1	S11     	0.61	2	\N	\N
3	1	S12     	0.62	3	\N	\N
4	1	S13     	0.63	4	\N	\N
5	1	S14     	0.64	1	\N	\N
6	1	S15     	0.65	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	
7	1	S16     	0.66	3	\N	\\N
8	1	S17     	0.67	4	\N	\N
9	1	S18     	0.68	1	\N	\N
10	1	S19     	0.69	2	\N	\N
11	1	S20     	0.70	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
12	1	S21     	0.71	4	\N	\N
13	1	S22     	0.72	1	\N	\N
14	1	S23     	0.73	2	\N	\N
15	1	S24     	0.74	3	\N	\N
16	1	S25     	0.75	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
17	1	S26     	0.76	1	\N	\N
18	1	S27     	0.77	2	\N	\\N
19	1	S28     	0.78	3	\N	
20	1	S29     	0.79	4	\N	\N
21	1	S30     	0.80	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
22	1	S31     	0.81	2	\N	\N
23	1	S32     	0.82	3	\N	\N
24	1	S33     	0.83	4	\N	\N
25	1	S34     	0.84	1	\N	\N
26	1	S35     	0.85	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
27	1	S36     	0.86	3	\N	\N
28	1	S37     	0.87	4	\N	\N
29	1	S38     	0.88	1	\N	\\N
30	1	S39     	0.89	2	\N	\N
31	1	S40     	0.90	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
32	1	S41     	0.91	4	\N	
33	1	S42     	0.92	1	\N	\N
34	1	S43     	0.93	2	\N	\N
35	1	S44     	0.94	3	\N	\N
36	1	S45     	0.95	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
37	1	S46     	0.96	1	\N	\N
38	1	S47     	0.97	2	\N	\N
39	1	S48     	0.98	3	\N	\N
40	1	S49     	0.99	4	\N	\\N
41	1	S0      	1.00	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
42	1	S1      	1.01	2	\N	\N
43	1	S2      	1.02	3	\N	\N
44	1	S3      	1.03	4	\N	\N
45	1	S4      	1.04	1	\N	
46	1	S5      	1.05	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
47	1	S6      	1.06	3	\N	\N
48	1	S7      	1.07	4	\N	\N
49	1	S8      	1.08	1	\N	\N
50	1	S9      	1.09	2	\N	\N
51	1	S10     	1.10	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\\N
52	1	S11     	1.11	4	\N	\N
53	1	S12     	1.12	1	\N	\N
54	1	S13     	1.13	2	\N	\N
55	1	S14     	1.14	3	\N	\N
56	1	S15     	1.15	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
57	1	S16     	1.16	1	\N	\N
58	1	S17     	1.17	2	\N	
59	1	S18     	1.18	3	\N	\N
60	1	S19     	1.19	4	\N	\N
1	2	S20     	1.20	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
2	2	S21     	1.21	2	\N	\\N
3	2	S22     	1.22	3	\N	\N
4	2	S23     	1.23	4	\N	\N
5	2	S24     	1.24	1	\N	\N
6	2	S25     	1.25	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
7	2	S26     	1.26	3	\N	\N
8	2	S27     	1.27	4	\N	\N
9	2	S28     	1.28	1	\N	\N
10	2	S29     	1.29	2	\N	\N
11	2	S30     	1.30	3	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	
12	2	S31     	1.31	4	\N	\N
13	2	S32     	1.32	1	\N	\\N
14	2	S33     	1.33	2	\N	\N
15	2	S34     	1.34	3	\N	\N
16	2	S35     	1.35	4	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
17	2	S36     	1.36	1	\N	\N
18	2	S37     	1.37	2	\N	\N
19	2	S38     	1.38	3	\N	\N
20	2	S39     	1.39	4	\N	\N
21	2	S40     	1.40	1	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
22	2	S41     	1.41	2	\N	\N
23	2	S42     	1.42	3	\N	\N
24	2	S43     	1.43	4	\N	\\N
25	2	S44     	1.44	1	\N	\N
26	2	S45     	1.45	2	{"a,b",NULL,"\\"q\\"","back\\\\slash"}	\N
27	2	S46     	1.46	3	\N	\N
28	2	S47     	1.47	4	\N	\N
29	2	S48     	1.48	1	\N	\N
30	2	S49     	1.49	2	\N	\N
\.


--
-- Data for Name: customers; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.customers (id, email, name, created_at, born, vip) FROM stdin;
1	c1@x.org	name 1	2026-01-01 01:00:00+00	1970-04-11	f
2	c2@x.org	name 2	2026-01-01 02:00:00+00	1970-07-20	f
3	c3@x.org	name 3	2026-01-01 03:00:00+00	1970-10-28	t
4	c4@x.org	name 4	2026-01-01 04:00:00+00	1971-02-05	f
5	c5@x.org	name 5	2026-01-01 05:00:00+00	1971-05-16	f
6	c6@x.org	name 6	2026-01-01 06:00:00+00	1971-08-24	t
7	c7@x.org	tab\there	2026-01-01 07:00:00+00	1971-12-02	f
8	c8@x.org	name 8	2026-01-01 08:00:00+00	1972-03-11	f
9	c9@x.org	name 9	2026-01-01 09:00:00+00	1972-06-19	t
10	c10@x.org	name 10	2026-01-01 10:00:00+00	1972-09-27	f
11	c11@x.org	name 11	2026-01-01 11:00:00+00	1973-01-05	f
12	c12@x.org	name 12	2026-01-01 12:00:00+00	1973-04-15	t
13	c13@x.org	name 13	2026-01-01 13:00:00+00	1973-07-24	f
14	c14@x.org	tab\there	2026-01-01 14:00:00+00	1973-11-01	f
15	c15@x.org	name 15	2026-01-01 15:00:00+00	1974-02-09	t
16	c16@x.org	name 16	2026-01-01 16:00:00+00	1974-05-20	f
17	c17@x.org	name 17	2026-01-01 17:00:00+00	1974-08-28	f
18	c18@x.org	name 18	2026-01-01 18:00:00+00	1974-12-06	t
19	c19@x.org	name 19	2026-01-01 19:00:00+00	1975-03-16	f
20	c20@x.org	name 20	2026-01-01 20:00:00+00	1975-06-24	f
\.


--
-- Data for Name: log; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.log (at, message) FROM stdin;
\N	\N
2026-01-01 00:00:00+00	same
2026-01-01 00:00:00+00	same
2026-01-02 00:00:00+00	line\nbreak
\.


--
-- Data for Name: orders; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.orders (id, customer, invoice, state, data, raw, took, at, digest, token, weight, ratio, updated) FROM stdin;
1	2	1000	paid	{"a": [1, 2], "n": 1}	{"b" : 1, "a":2}	1 day 02:00:00	12:00:01.5	\\x00000001	d2707bed-6076-4282-a51e-9c909d783562	0.14285714285714285	0.33333334	2026-02-01 00:01:00
2	3	1010	sent; done	{"a": [2, 3], "n": 2}	{"b" : 1, "a":2}	2 days 04:00:00	12:00:03	\\x00000002	b00ccfc5-8140-43d5-a396-c44cc531007b	0.2857142857142857	0.6666667	2026-02-01 00:02:00
3	4	1020	new	{"a": [3, 4], "n": 3}	{"b" : 1, "a":2}	3 days 06:00:00	12:00:04.5	\\x00000003	bc207613-07fb-4b05-bf16-deb238156b2a	0.42857142857142855	1	2026-02-01 00:03:00
4	5	1030	paid	{"a": [4, 5], "n": 4}	{"b" : 1, "a":2}	4 days 08:00:00	12:00:06	\\x00000004	f1105a87-18cc-450a-ba3b-b5f9c87556d4	0.5714285714285714	1.3333334	2026-02-01 00:04:00
5	6	1040	sent; done	{"a": [5, 6], "n": 5}	{"b" : 1, "a":2}	5 days 10:00:00	12:00:07.5	\\x00000005	6d30bab4-2607-4d50-a1c1-528cbee4bac4	0.7142857142857143	1.6666666	2026-02-01 00:05:00
6	7	1050	new	{"a": [6, 7], "n": 6}	{"b" : 1, "a":2}	6 days 12:00:00	12:00:09	\\x00000006	e48d7a49-0741-4880-b0db-1f488f6c0219	0.8571428571428571	2	2026-02-01 00:06:00
7	8	1060	paid	{"a": [7, 8], "n": 7}	{"b" : 1, "a":2}	7 days 14:00:00	12:00:10.5	\\x00000007	84de4945-317e-4e3e-acdf-dc117c2cdeab	1	2.3333333	2026-02-01 00:07:00
8	9	1070	sent; done	{"a": [8, 9], "n": 8}	{"b" : 1, "a":2}	8 days 16:00:00	12:00:12	\\x00000008	bf3ce849-0e64-4c0b-b4b8-74d16f65a263	1.1428571428571428	2.6666667	2026-02-01 00:08:00
9	10	1080	new	{"a": [9, 10], "n": 9}	{"b" : 1, "a":2}	9 days 18:00:00	12:00:13.5	\\x00000009	21bb1d7f-ea41-411d-938c-ad2db6b8f0cb	1.2857142857142858	3	2026-02-01 00:09:00
10	11	1090	paid	{"a": [10, 11], "n": 10}	{"b" : 1, "a":2}	10 days 20:00:00	12:00:15	\\x0000000a	09887ccd-7da6-4970-bc45-7bd179b09c29	1.4285714285714286	3.3333333	2026-02-01 00:10:00
11	12	1100	sent; done	{"a": [11, 12], "n": 11}	{"b" : 1, "a":2}	11 days 22:00:00	12:00:16.5	\\x0000000b	dfcc03db-a77e-42fa-8359-a5b44c311a39	1.5714285714285714	3.6666667	2026-02-01 00:11:00
12	13	1110	new	{"a": [12, 13], "n": 12}	{"b" : 1, "a":2}	12 days 24:00:00	12:00:18	\\x0000000c	d78d40a7-7006-4a8f-9c56-eef9ae7c85d6	1.7142857142857142	4	2026-02-01 00:12:00
13	14	1120	paid	{"a": [13, 14], "n": 13}	{"b" : 1, "a":2}	13 days 26:00:00	12:00:19.5	\\x0000000d	a1da350a-17e2-40af-b144-44b1c2e3f945	1.8571428571428572	4.3333335	2026-02-01 00:13:00
14	15	1130	sent; done	{"a": [14, 15], "n": 14}	{"b" : 1, "a":2}	14 days 28:00:00	12:00:21	\\x0000000e	889239f7-a3c8-4b0f-800d-be43d58a7a07	2	4.6666665	2026-02-01 00:14:00
15	16	1140	new	{"a": [15, 16], "n": 15}	{"b" : 1, "a":2}	15 days 30:00:00	12:00:22.5	\\x0000000f	6b865a04-8303-41a3-91b2-83ead6885d39	2.142857142857143	5	2026-02-01 00:15:00
16	17	1150	paid	{"a": [16, 17], "n": 16}	{"b" : 1, "a":2}	16 days 32:00:00	12:00:24	\\x00000010	6c58f78b-78cc-4e55-9db7-56813822a5e6	2.2857142857142856	5.3333335	2026-02-01 00:16:00
17	18	1160	sent; done	{"a": [17, 18], "n": 17}	{"b" : 1, "a":2}	17 days 34:00:00	12:00:25.5	\\x00000011	67f4584d-7912-44ec-a523-560a1b973fb0	2.4285714285714284	5.6666665	2026-02-01 00:17:00
18	19	1170	new	{"a": [18, 19], "n": 18}	{"b" : 1, "a":2}	18 days 36:00:00	12:00:27	\\x00000012	d62896de-00ce-4f34-9033-b75eea963957	2.5714285714285716	6	2026-02-01 00:18:00
19	20	1180	paid	{"a": [19, 20], "n": 19}	{"b" : 1, "a":2}	19 days 38:00:00	12:00:28.5	\\x00000013	f6e39909-f116-48d2-82c9-15b4a87f3769	2.7142857142857144	6.3333335	2026-02-01 00:19:00
20	1	1190	sent; done	{"a": [20, 21], "n": 20}	{"b" : 1, "a":2}	20 days 40:00:00	12:00:30	\\x00000014	6ed9f56f-7c6d-415d-971b-8e1024e22f21	2.857142857142857	6.6666665	2026-02-01 00:20:00
21	2	1200	new	{"a": [21, 22], "n": 21}	{"b" : 1, "a":2}	21 days 42:00:00	12:00:31.5	\\x00000015	a6f1e5ea-e6b3-4c7c-882c-deebac388bbb	3	7	2026-02-01 00:21:00
22	3	1210	paid	{"a": [22, 23], "n": 22}	{"b" : 1, "a":2}	22 days 44:00:00	12:00:33	\\x00000016	8d9be163-3579-4431-a64e-3d1be8ba4ca2	3.142857142857143	7.3333335	2026-02-01 00:22:00
23	4	1220	sent; done	{"a": [23, 24], "n": 23}	{"b" : 1, "a":2}	23 days 46:00:00	12:00:34.5	\\x00000017	b8aff72a-0342-4363-8ac2-30aa5e3f1212	3.2857142857142856	7.6666665	2026-02-01 00:23:00
24	5	1230	new	{"a": [24, 25], "n": 24}	{"b" : 1, "a":2}	24 days 48:00:00	12:00:36	\\x00000018	4a4b580c-d4eb-4629-83a2-05386b2a09c4	3.4285714285714284	8	2026-02-01 00:24:00
25	6	1240	paid	{"a": [25, 26], "n": 25}	{"b" : 1, "a":2}	25 days 50:00:00	12:00:37.5	\\x00000019	a2b7b141-5a5f-4fb5-8afc-2de16427fb98	3.5714285714285716	8.333333	2026-02-01 00:25:00
26	7	1250	sent; done	{"a": [26, 27], "n": 26}	{"b" : 1, "a":2}	26 days 52:00:00	12:00:39	\\x0000001a	81d2a969-21d4-4262-a374-f5b6036fccc2	3.7142857142857144	8.666667	2026-02-01 00:26:00
27	8	1260	new	{"a": [27, 28], "n": 27}	{"b" : 1, "a":2}	27 days 54:00:00	12:00:40.5	\\x0000001b	67b26466-d5f2-4957-9d42-d23a65e8b72f	3.857142857142857	9	2026-02-01 00:27:00
28	9	1270	paid	{"a": [28, 29], "n": 28}	{"b" : 1, "a":2}	28 days 56:00:00	12:00:42	\\x0000001c	ba3961dc-00b9-493a-b3d2-0b4cd25b1910	4	9.333333	2026-02-01 00:28:00
29	10	1280	sent; done	{"a": [29, 30], "n": 29}	{"b" : 1, "a":2}	29 days 58:00:00	12:00:43.5	\\x0000001d	c9bfe246-8070-4b09-b1f9-55985771c4ac	4.142857142857143	9.666667	2026-02-01 00:29:00
30	11	1290	new	{"a": [30, 31], "n": 30}	{"b" : 1, "a":2}	30 days 60:00:00	12:00:45	\\x0000001e	d4420698-d58d-4a35-ac3e-a64c74bf3b42	4.285714285714286	10	2026-02-01 00:30:00
31	12	1300	paid	{"a": [31, 32], "n": 31}	{"b" : 1, "a":2}	31 days 62:00:00	12:00:46.5	\\x0000001f	7d7de2d3-7a0e-4f68-b58b-6a6bdbe55b41	4.428571428571429	10.333333	2026-02-01 00:31:00
32	13	1310	sent; done	{"a": [32, 33], "n": 32}	{"b" : 1, "a":2}	32 days 64:00:00	12:00:48	\\x00000020	63e52caa-5c9c-47c2-be97-f48c504d4845	4.571428571428571	10.666667	2026-02-01 00:32:00
33	14	1320	new	{"a": [33, 34], "n": 33}	{"b" : 1, "a":2}	33 days 66:00:00	12:00:49.5	\\x00000021	15b79519-6b7a-4ea2-af13-71490cb33d1d	4.714285714285714	11	2026-02-01 00:33:00
34	15	1330	paid	{"a": [34, 35], "n": 34}	{"b" : 1, "a":2}	34 days 68:00:00	12:00:51	\\x00000022	27988b03-d765-4e5c-ae10-bc1706440fe8	4.857142857142857	11.333333	2026-02-01 00:34:00
35	16	1340	sent; done	{"a": [35, 36], "n": 35}	{"b" : 1, "a":2}	35 days 70:00:00	12:00:52.5	\\x00000023	6ca3c13d-988b-4327-b786-af3cae6c4201	5	11.666667	2026-02-01 00:35:00
36	17	1350	new	{"a": [36, 37], "n": 36}	{"b" : 1, "a":2}	36 days 72:00:00	12:00:54	\\x00000024	e25ff62c-2059-49c0-8680-0808d55f860e	5.142857142857143	12	2026-02-01 00:36:00
37	18	1360	paid	{"a": [37, 38], "n": 37}	{"b" : 1, "a":2}	37 days 74:00:00	12:00:55.5	\\x00000025	5c6763aa-770a-4298-9319-d17fbe1344a6	5.285714285714286	12.333333	2026-02-01 00:37:00
38	19	1370	sent; done	{"a": [38, 39], "n": 38}	{"b" : 1, "a":2}	38 days 76:00:00	12:00:57	\\x00000026	8d8e34f2-7445-4820-aa21-deaf41b2826b	5.428571428571429	12.666667	2026-02-01 00:38:00
39	20	1380	new	{"a": [39, 40], "n": 39}	{"b" : 1, "a":2}	39 days 78:00:00	12:00:58.5	\\x00000027	6a076f5b-2c8b-4f06-9909-31bfa2a5829e	5.571428571428571	13	2026-02-01 00:39:00
40	1	1390	paid	{"a": [40, 41], "n": 40}	{"b" : 1, "a":2}	40 days 80:00:00	12:01:00	\\x00000028	a8c01c57-9e3a-40a4-85ed-e78ff807d92f	5.714285714285714	13.333333	2026-02-01 00:40:00
41	2	1400	sent; done	{"a": [41, 42], "n": 41}	{"b" : 1, "a":2}	41 days 82:00:00	12:01:01.5	\\x00000029	0cf689c9-0c25-4a97-b79a-57eeb2bf0cc2	5.857142857142857	13.666667	2026-02-01 00:41:00
42	3	1410	new	{"a": [42, 43], "n": 42}	{"b" : 1, "a":2}	42 days 84:00:00	12:01:03	\\x0000002a	6b76dcdb-1cd6-46a6-9000-fb2ba231eca3	6	14	2026-02-01 00:42:00
43	4	1420	paid	{"a": [43, 44], "n": 43}	{"b" : 1, "a":2}	43 days 86:00:00	12:01:04.5	\\x0000002b	ebbcf36e-2077-4ee8-af17-92e7239ddfdb	6.142857142857143	14.333333	2026-02-01 00:43:00
44	5	1430	sent; done	{"a": [44, 45], "n": 44}	{"b" : 1, "a":2}	44 days 88:00:00	12:01:06	\\x0000002c	9cb2bc82-aa65-426f-92f2-51727bf4eb44	6.285714285714286	14.666667	2026-02-01 00:44:00
45	6	1440	new	{"a": [45, 46], "n": 45}	{"b" : 1, "a":2}	45 days 90:00:00	12:01:07.5	\\x0000002d	df3e9081-3704-4eff-99d1-d9d409da95ad	6.428571428571429	15	2026-02-01 00:45:00
46	7	1450	paid	{"a": [46, 47], "n": 46}	{"b" : 1, "a":2}	46 days 92:00:00	12:01:09	\\x0000002e	93c18dd1-5792-4827-88ac-01671d770618	6.571428571428571	15.333333	2026-02-01 00:46:00
47	8	1460	sent; done	{"a": [47, 48], "n": 47}	{"b" : 1, "a":2}	47 days 94:00:00	12:01:10.5	\\x0000002f	18886ceb-d004-4895-9dcf-3fbdba00d750	6.714285714285714	15.666667	2026-02-01 00:47:00
48	9	1470	new	{"a": [48, 49], "n": 48}	{"b" : 1, "a":2}	48 days 96:00:00	12:01:12	\\x00000030	ddea2152-9015-472b-841d-7f2f37df88bb	6.857142857142857	16	2026-02-01 00:48:00
49	10	1480	paid	{"a": [49, 50], "n": 49}	{"b" : 1, "a":2}	49 days 98:00:00	12:01:13.5	\\x00000031	48218ee7-0132-4ba1-a12b-22c54e25c394	7	16.333334	2026-02-01 00:49:00
50	11	1490	sent; done	{"a": [50, 51], "n": 50}	{"b" : 1, "a":2}	50 days 100:00:00	12:01:15	\\x00000032	695cab1a-c283-4b74-ade7-d5f86ea2586d	7.142857142857143	16.666666	2026-02-01 00:50:00
51	12	1500	new	{"a": [51, 52], "n": 51}	{"b" : 1, "a":2}	51 days 102:00:00	12:01:16.5	\\x00000033	381e1212-3113-47cd-9abf-22ebfe3ced0c	7.285714285714286	17	2026-02-01 00:51:00
52	13	1510	paid	{"a": [52, 53], "n": 52}	{"b" : 1, "a":2}	52 days 104:00:00	12:01:18	\\x00000034	6b88b30f-c98e-4369-bc84-d0b2dae8199b	7.428571428571429	17.333334	2026-02-01 00:52:00
53	14	1520	sent; done	{"a": [53, 54], "n": 53}	{"b" : 1, "a":2}	53 days 106:00:00	12:01:19.5	\\x00000035	36adb3f8-1863-4fb5-8775-8bb205104a89	7.571428571428571	17.666666	2026-02-01 00:53:00
54	15	1530	new	{"a": [54, 55], "n": 54}	{"b" : 1, "a":2}	54 days 108:00:00	12:01:21	\\x00000036	a6884820-1fdd-4b80-a4a5-27173e81e1e5	7.714285714285714	18	2026-02-01 00:54:00
55	16	1540	paid	{"a": [55, 56], "n": 55}	{"b" : 1, "a":2}	55 days 110:00:00	12:01:22.5	\\x00000037	2699fe51-6d00-4a39-ad01-efddb48798a9	7.857142857142857	18.333334	2026-02-01 00:55:00
56	17	1550	sent; done	{"a": [56, 57], "n": 56}	{"b" : 1, "a":2}	56 days 112:00:00	12:01:24	\\x00000038	d6bafc67-c427-4274-90cf-fde1fc294fea	8	18.666666	2026-02-01 00:56:00
57	18	1560	new	{"a": [57, 58], "n": 57}	{"b" : 1, "a":2}	57 days 114:00:00	12:01:25.5	\\x00000039	8152597a-746c-42c0-aa40-6603ba84dd9f	8.142857142857142	19	2026-02-01 00:57:00
58	19	1570	paid	{"a": [58, 59], "n": 58}	{"b" : 1, "a":2}	58 days 116:00:00	12:01:27	\\x0000003a	20175dbc-75f6-4006-b8be-b0f9d30e17e7	8.285714285714286	19.333334	2026-02-01 00:58:00
59	20	1580	sent; done	{"a": [59, 60], "n": 59}	{"b" : 1, "a":2}	59 days 118:00:00	12:01:28.5	\\x0000003b	6ee62538-1eec-408d-9999-dec0dc69e170	8.428571428571429	19.666666	2026-02-01 00:59:00
60	1	1590	new	{"a": [60, 61], "n": 60}	{"b" : 1, "a":2}	60 days 120:00:00	12:01:30	\\x0000003c	18333989-6c3f-4c6c-b05a-55e423e9283a	8.571428571428571	20	2026-02-01 01:00:00
\.


--
-- Data for Name: tree; Type: TABLE DATA; Schema: public; Owner: postgres
--

COPY public.tree (id, parent, code) FROM stdin;
1	\N	root
2	1	a
3	1	b
\.


--
-- Name: customers_id_seq; Type: SEQUENCE SET; Schema: public; Owner: postgres
--

SELECT pg_catalog.setval('public.customers_id_seq', 20, true);


--
-- Name: invoice_numbers; Type: SEQUENCE SET; Schema: public; Owner: postgres
--

SELECT pg_catalog.setval('public.invoice_numbers', 1590, true);


--
-- Name: orders_id_seq; Type: SEQUENCE SET; Schema: public; Owner: postgres
--

SELECT pg_catalog.setval('public.orders_id_seq', 60, true);


--
-- Name: Order Items Order Items_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."Order Items"
    ADD CONSTRAINT "Order Items_pkey" PRIMARY KEY (order_id, line);


--
-- Name: customers customers_email_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.customers
    ADD CONSTRAINT customers_email_key UNIQUE (email);


--
-- Name: customers customers_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.customers
    ADD CONSTRAINT customers_pkey PRIMARY KEY (id);


--
-- Name: orders orders_invoice_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT orders_invoice_key UNIQUE (invoice);


--
-- Name: orders orders_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT orders_pkey PRIMARY KEY (id);


--
-- Name: tree tree_code_parent_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.tree
    ADD CONSTRAINT tree_code_parent_key UNIQUE (code, parent);


--
-- Name: tree tree_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.tree
    ADD CONSTRAINT tree_pkey PRIMARY KEY (id);


--
-- Name: by sku; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX "by sku" ON public."Order Items" USING btree (sku);


--
-- Name: INDEX "by sku"; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON INDEX public."by sku" IS 'For the warehouse';


--
-- Name: orders_customer_state_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX orders_customer_state_idx ON public.orders USING btree (customer, state);


--
-- Name: tokens; Type: INDEX; Schema: public; Owner: postgres
--

CREATE UNIQUE INDEX tokens ON public.orders USING btree (token);


--
-- Name: Order Items Order Items_order_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public."Order Items"
    ADD CONSTRAINT "Order Items_order_id_fkey" FOREIGN KEY (order_id) REFERENCES public.orders(id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED;


--
-- Name: orders orders_customer_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT orders_customer_fkey FOREIGN KEY (customer) REFERENCES public.customers(id) ON DELETE CASCADE;


--
-- Name: tree tree_parent_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.tree
    ADD CONSTRAINT tree_parent_fkey FOREIGN KEY (parent) REFERENCES public.tree(id) ON DELETE SET NULL;


--
-- PostgreSQL database dump complete
--

\unrestrict eagZsABVQtEtRy5g5tWeRf7TrDDTDj3FwArvgridvvy7rYFTB2dvatstikoIggm

