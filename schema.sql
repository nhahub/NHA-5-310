--
-- PostgreSQL database dump
--

\restrict DXAZxKlAjoktgIcjKwkOtDeyymcec31e1RZTgY95kZtpwqXzhtEweVlrPAvo4Fr

-- Dumped from database version 15.20 (Debian 15.20-1.pgdg13+1)
-- Dumped by pg_dump version 15.20 (Debian 15.20-1.pgdg13+1)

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

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: lab_results; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.lab_results (
    id integer NOT NULL,
    event_id character varying(36) NOT NULL,
    schema_version integer NOT NULL,
    patient_id character varying(10) NOT NULL,
    session_id character varying(30) NOT NULL,
    source_id character varying(30),
    metric character varying(10) NOT NULL,
    value numeric(10,2),
    unit character varying(20),
    result_reported_at timestamp with time zone NOT NULL,
    published_at timestamp with time zone,
    stored_at timestamp with time zone DEFAULT now()
);


--
-- Name: lab_results_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.lab_results_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: lab_results_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.lab_results_id_seq OWNED BY public.lab_results.id;


--
-- Name: nursing_reports; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.nursing_reports (
    id integer NOT NULL,
    event_id character varying(36) NOT NULL,
    schema_version integer NOT NULL,
    patient_id character varying(10) NOT NULL,
    session_id character varying(30) NOT NULL,
    source_id character varying(30),
    recorded_at timestamp with time zone NOT NULL,
    published_at timestamp with time zone,
    stored_at timestamp with time zone DEFAULT now(),
    pain_level integer,
    nausea_level integer
);


--
-- Name: nursing_reports_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.nursing_reports_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: nursing_reports_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.nursing_reports_id_seq OWNED BY public.nursing_reports.id;


--
-- Name: patient_readings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.patient_readings (
    id integer NOT NULL,
    event_id character varying(36) NOT NULL,
    schema_version integer NOT NULL,
    event_type character varying(20) NOT NULL,
    patient_id character varying(10) NOT NULL,
    session_id character varying(30) NOT NULL,
    source_id character varying(30),
    reading_time timestamp with time zone NOT NULL,
    published_at timestamp with time zone,
    stored_at timestamp with time zone DEFAULT now(),
    temperature numeric(4,1),
    heart_rate integer,
    systolic_bp integer,
    diastolic_bp integer,
    oxygen_level integer,
    risk_level character varying(10) NOT NULL,
    alert_status boolean DEFAULT false,
    detected_risk text
);


--
-- Name: patient_readings_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.patient_readings_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: patient_readings_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.patient_readings_id_seq OWNED BY public.patient_readings.id;


--
-- Name: pipeline_counters; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.pipeline_counters (
    metric character varying(30) NOT NULL,
    value bigint DEFAULT 0 NOT NULL
);


--
-- Name: rejected_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.rejected_events (
    id integer NOT NULL,
    received_at timestamp with time zone DEFAULT now(),
    patient_id text,
    event_type text,
    reason text NOT NULL,
    raw_message text
);


--
-- Name: rejected_events_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.rejected_events_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rejected_events_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.rejected_events_id_seq OWNED BY public.rejected_events.id;


--
-- Name: stg_labs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.stg_labs (
    event_id character varying(36),
    schema_version integer,
    patient_id character varying(10),
    session_id character varying(30),
    source_id character varying(30),
    metric character varying(10),
    value numeric(10,2),
    unit character varying(20),
    result_reported_at timestamp with time zone,
    published_at timestamp with time zone
);


--
-- Name: stg_nursing; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.stg_nursing (
    event_id character varying(36),
    schema_version integer,
    patient_id character varying(10),
    session_id character varying(30),
    source_id character varying(30),
    recorded_at timestamp with time zone,
    published_at timestamp with time zone,
    pain_level integer,
    nausea_level integer
);


--
-- Name: stg_vitals; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.stg_vitals (
    event_id character varying(36),
    schema_version integer,
    event_type character varying(20),
    patient_id character varying(10),
    session_id character varying(30),
    source_id character varying(30),
    reading_time timestamp with time zone,
    published_at timestamp with time zone,
    temperature numeric(4,1),
    heart_rate integer,
    systolic_bp integer,
    diastolic_bp integer,
    oxygen_level integer,
    risk_level character varying(10),
    alert_status boolean,
    detected_risk text
);


--
-- Name: lab_results id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_results ALTER COLUMN id SET DEFAULT nextval('public.lab_results_id_seq'::regclass);


--
-- Name: nursing_reports id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.nursing_reports ALTER COLUMN id SET DEFAULT nextval('public.nursing_reports_id_seq'::regclass);


--
-- Name: patient_readings id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.patient_readings ALTER COLUMN id SET DEFAULT nextval('public.patient_readings_id_seq'::regclass);


--
-- Name: rejected_events id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.rejected_events ALTER COLUMN id SET DEFAULT nextval('public.rejected_events_id_seq'::regclass);


--
-- Name: lab_results lab_results_event_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_results
    ADD CONSTRAINT lab_results_event_id_key UNIQUE (event_id);


--
-- Name: lab_results lab_results_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_results
    ADD CONSTRAINT lab_results_pkey PRIMARY KEY (id);


--
-- Name: nursing_reports nursing_reports_event_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.nursing_reports
    ADD CONSTRAINT nursing_reports_event_id_key UNIQUE (event_id);


--
-- Name: nursing_reports nursing_reports_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.nursing_reports
    ADD CONSTRAINT nursing_reports_pkey PRIMARY KEY (id);


--
-- Name: patient_readings patient_readings_event_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.patient_readings
    ADD CONSTRAINT patient_readings_event_id_key UNIQUE (event_id);


--
-- Name: patient_readings patient_readings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.patient_readings
    ADD CONSTRAINT patient_readings_pkey PRIMARY KEY (id);


--
-- Name: pipeline_counters pipeline_counters_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.pipeline_counters
    ADD CONSTRAINT pipeline_counters_pkey PRIMARY KEY (metric);


--
-- Name: rejected_events rejected_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.rejected_events
    ADD CONSTRAINT rejected_events_pkey PRIMARY KEY (id);


--
-- Name: idx_lab_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_lab_time ON public.lab_results USING btree (patient_id, metric, result_reported_at DESC);


--
-- Name: idx_nursing_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_nursing_time ON public.nursing_reports USING btree (patient_id, recorded_at DESC);


--
-- Name: idx_patient_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_patient_time ON public.patient_readings USING btree (patient_id, reading_time DESC);


--
-- Name: idx_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_session ON public.patient_readings USING btree (session_id);


--
-- PostgreSQL database dump complete
--

\unrestrict DXAZxKlAjoktgIcjKwkOtDeyymcec31e1RZTgY95kZtpwqXzhtEweVlrPAvo4Fr

