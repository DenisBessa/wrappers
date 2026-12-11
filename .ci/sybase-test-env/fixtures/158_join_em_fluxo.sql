-- @desc: REGRESSÃO KOROK-967 — o join empurrado para o Sybase lê o resultado em
-- fluxo. Ele guardava todas as linhas num Vec antes de devolver a primeira: um
-- join só por parte da chave (CTLANCTO × GEDCTF_WEB_PAGAMENTO por codi_emp)
-- levou o backend a 17 GB, o OOM killer o matou e o Postgres de produção
-- reiniciou. Aqui o join devolve 1 milhão de linhas de ~300 bytes.
-- @expect: ok

-- Só o join remoto sobra como caminho barato.
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_nestloop = off;

DO $$
DECLARE
    plano text;
BEGIN
    FOR plano IN
        EXPLAIN SELECT a.id, a.texto, b.texto
          FROM dominio.grande a JOIN dominio.grande b ON b.id = a.id
    LOOP
        IF plano LIKE '%SybaseFdw Join%' THEN
            RETURN;
        END IF;
    END LOOP;
    RAISE EXCEPTION 'o join não foi empurrado para o Sybase; a fixture não mede nada';
END $$;

-- Aquecimento: a primeira consulta carrega o driver ODBC e os catálogos, uns
-- 60 MB que não dependem do número de linhas.
SELECT count(a.texto) FROM dominio.grande a JOIN dominio.grande b ON b.id = a.id WHERE a.id <= 1000;

-- VmHWM: o pico de memória residente do backend, em kB.
CREATE TEMP TABLE pico AS
    SELECT substring(pg_read_file('/proc/self/status') FROM 'VmHWM:\s+(\d+)')::bigint AS kb;

DO $$
DECLARE
    linhas bigint;
    bytes bigint;
BEGIN
    SELECT count(*), sum(length(a.texto) + length(b.texto)) INTO linhas, bytes
      FROM dominio.grande a JOIN dominio.grande b ON b.id = a.id;
    IF linhas <> 1000000 OR bytes <> 300000000 THEN
        RAISE EXCEPTION 'join devolveu % linhas e % bytes', linhas, bytes;
    END IF;
END $$;

DO $$
DECLARE
    cresceu bigint := (SELECT substring(pg_read_file('/proc/self/status') FROM 'VmHWM:\s+(\d+)')::bigint)
        - (SELECT kb FROM pico);
BEGIN
    -- Antes da correção: 462 MB. Em fluxo, um lote de 100 linhas.
    IF cresceu > 100 * 1024 THEN
        RAISE EXCEPTION 'o backend cresceu % MB lendo o join', cresceu / 1024;
    END IF;
END $$;

-- Rescan: o cursor não volta atrás, então cada rescan roda a consulta remota
-- de novo e devolve o mesmo resultado (antes, relia o Vec do início).
DO $$
DECLARE
    plano text;
    empurrado boolean := false;
    contagens bigint[];
BEGIN
    FOR plano IN
        EXPLAIN SELECT g, (SELECT count(ca.nome) FILTER (WHERE g > 0)
                             FROM dominio.foempregados_slow e
                             JOIN dominio.focargos_slow ca ON ca.i_cargos = e.i_cargos
                                                          AND ca.codi_emp = e.codi_emp)
          FROM generate_series(1, 3) g
    LOOP
        empurrado := empurrado OR plano LIKE '%SybaseFdw Join%';
    END LOOP;
    IF NOT empurrado THEN
        RAISE EXCEPTION 'o join do subplano não foi empurrado para o Sybase';
    END IF;

    SELECT array_agg(n) INTO contagens
      FROM (SELECT (SELECT count(ca.nome) FILTER (WHERE g > 0)
                      FROM dominio.foempregados_slow e
                      JOIN dominio.focargos_slow ca ON ca.i_cargos = e.i_cargos
                                                   AND ca.codi_emp = e.codi_emp) AS n
              FROM generate_series(1, 3) g) s;
    IF contagens[1] = 0 OR contagens <> ARRAY[contagens[1], contagens[1], contagens[1]] THEN
        RAISE EXCEPTION 'rescan do join devolveu contagens diferentes: %', contagens;
    END IF;
END $$;
