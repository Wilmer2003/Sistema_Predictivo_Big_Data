-- Run as the migration role connected to ira_evento_v1, after schema.sql.
-- Provision ira_evento_worker separately with credentials supplied privately.
DO $$
BEGIN
    IF current_database() <> 'ira_evento_v1' THEN
        RAISE EXCEPTION 'Run this script in ira_evento_v1 only';
    END IF;
END
$$;

ALTER TABLE public.lotes ADD COLUMN IF NOT EXISTS published_run_id VARCHAR(100);

GRANT CONNECT ON DATABASE ira_evento_v1 TO ira_evento_worker;
GRANT USAGE ON SCHEMA public TO ira_evento_worker;
GRANT SELECT, INSERT, UPDATE ON public.lotes TO ira_evento_worker;
GRANT SELECT, INSERT ON public.metricas_evaluacion TO ira_evento_worker;
GRANT INSERT ON public.dim_ubigeo, public.dim_tiempo,
    public.fact_vigilancia_clima, public.predicciones_vigilancia TO ira_evento_worker;
GRANT SELECT (ubigeo) ON public.dim_ubigeo TO ira_evento_worker;
GRANT SELECT (tiempo_id) ON public.dim_tiempo TO ira_evento_worker;
GRANT SELECT (ubigeo, tiempo_id) ON public.fact_vigilancia_clima,
    public.predicciones_vigilancia TO ira_evento_worker;
GRANT USAGE ON SEQUENCE public.fact_vigilancia_clima_id_seq,
    public.predicciones_vigilancia_id_seq TO ira_evento_worker;
