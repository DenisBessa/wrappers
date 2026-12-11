-- @desc: REGRESSÃO KOROK-967 — a memória do scan não cresce com o número de
-- linhas. O framework alocava os datums de cada linha no contexto do scan, que
-- só é liberado no EndForeignScan: todo valor de texto ou numeric lido ficava
-- alocado até o fim. 1 milhão de linhas com um texto de 150 bytes custavam
-- 331 MB; a CTLANCTO de produção tem 17 milhões.
-- @expect: ok

-- Aquecimento: a primeira consulta carrega o driver ODBC e os catálogos, uns
-- 60 MB que não dependem do número de linhas.
SELECT count(*) FROM (SELECT id, texto FROM dominio.grande WHERE id <= 1000 OFFSET 0) s
 WHERE length(texto) > 0;

-- VmHWM: o pico de memória residente do backend, em kB.
CREATE TEMP TABLE pico AS
    SELECT substring(pg_read_file('/proc/self/status') FROM 'VmHWM:\s+(\d+)')::bigint AS kb;

-- Scan de tabela.
DO $$
DECLARE
    linhas bigint;
    bytes bigint;
BEGIN
    SELECT count(*), sum(length(texto)) INTO linhas, bytes
      FROM (SELECT id, texto FROM dominio.grande OFFSET 0) s;
    IF linhas <> 1000000 OR bytes <> 150000000 THEN
        RAISE EXCEPTION 'scan devolveu % linhas e % bytes', linhas, bytes;
    END IF;
END $$;

-- Agregação empurrada com 1 milhão de grupos: a tupla de cada grupo também
-- morre com a linha.
DO $$
DECLARE
    plano text;
    empurrado boolean := false;
    grupos bigint;
    linhas bigint;
    bytes bigint;
BEGIN
    FOR plano IN
        EXPLAIN SELECT id, count(*) AS n, max(texto) AS t FROM dominio.grande GROUP BY id
    LOOP
        empurrado := empurrado OR plano LIKE '%Wrappers: aggregates%';
    END LOOP;
    IF NOT empurrado THEN
        RAISE EXCEPTION 'a agregação não foi empurrada para o Sybase';
    END IF;

    SELECT count(*), sum(n), sum(length(t)) INTO grupos, linhas, bytes
      FROM (SELECT id, count(*) AS n, max(texto) AS t FROM dominio.grande GROUP BY id) s;
    IF grupos <> 1000000 OR linhas <> 1000000 OR bytes <> 150000000 THEN
        RAISE EXCEPTION 'agregação devolveu % grupos, % linhas e % bytes', grupos, linhas, bytes;
    END IF;
END $$;

DO $$
DECLARE
    cresceu bigint := (SELECT substring(pg_read_file('/proc/self/status') FROM 'VmHWM:\s+(\d+)')::bigint)
        - (SELECT kb FROM pico);
BEGIN
    IF cresceu > 100 * 1024 THEN
        RAISE EXCEPTION 'o backend cresceu % MB lendo 2 milhões de linhas', cresceu / 1024;
    END IF;
END $$;

-- A agregação empurrada que para antes do fim (LIMIT) deixa a última tupla no
-- slot quando o scan termina; com Sort por cima, o slot é materializado.
DO $$
DECLARE
    ids int[];
BEGIN
    SELECT array_agg(id) INTO ids
      FROM (SELECT id, max(texto) FROM dominio.grande GROUP BY id LIMIT 3) s;
    IF cardinality(ids) <> 3 THEN
        RAISE EXCEPTION 'LIMIT sobre a agregação devolveu %', ids;
    END IF;

    SELECT array_agg(id ORDER BY id DESC) INTO ids
      FROM (SELECT id, max(texto) AS t FROM dominio.grande GROUP BY id ORDER BY id DESC LIMIT 3) s
     WHERE length(t) = 150;
    IF ids <> ARRAY[1000000, 999999, 999998] THEN
        RAISE EXCEPTION 'ORDER BY sobre a agregação devolveu %', ids;
    END IF;
END $$;
