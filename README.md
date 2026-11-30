# data-feed

Histórico diario de ofertas de empleo y noticias Tech/Data/IA, y de las resoluciones de las candidaturas. Unas tareas programadas de Claude leen los resúmenes que llegan a Gmail, los convierten en JSON y los guardan aquí.

```
ofertas/YYYY-MM.jsonl            una oferta por línea (resumen diario de LinkedIn)
noticias/YYYY-MM.jsonl           una noticia + borrador de post de LinkedIn por línea
resoluciones/YYYY-MM.jsonl       una respuesta de empresa por línea (resumen semanal), vinculada a su oferta
seguimiento/candidaturas.jsonl   cambios de estado manuales de las ofertas
schemas/                         campos de cada tipo de registro
ingest.py                        limpia URLs, valida, deduplica, vincula y escribe
```

## Uso

```bash
python ingest.py ofertas      inbox/ofertas.json
python ingest.py noticias     inbox/noticias.json
python ingest.py resoluciones inbox/resoluciones.json
python ingest.py estado linkedin:4484715007 aplicada --nota "CV v3"
```

Los registros no se editan nunca: las ofertas repetidas se descartan por `id` y el estado de una candidatura se añade como evento (`vista`, `interesante`, `aplicada`, `entrevista`, `oferta`, `rechazada`, `descartada`).

## Resoluciones y su oferta original

Cada viernes llega el mail «Resoluciones candidaturas — DD/MM/AAAA» con un bloque JSON entre `===JSON INICIO===` y `===JSON FIN===`. Ese bloque se guarda en `inbox/resoluciones.json` y `ingest.py` rellena `oferta_id` (relación N:1 con `ofertas.id`):

| `match`          | Cómo se ha vinculado |
|------------------|----------------------|
| `job_id`         | Exacto: el mail de LinkedIn trae el id de la oferta (`linkedin:<job_id>`). |
| `empresa_puesto` | Misma empresa y mismo puesto (normalizados: sin tildes, sin «S.L.», sin «(m/f/d)»…). Si la oferta se republicó, se elige la más reciente anterior a la resolución y el resto queda en `candidatos`. |
| `empresa`        | El mail no indica el puesto y la empresa tiene una única oferta en el histórico. Revisar si hace falta. |
| `null`           | No hay oferta de esa empresa o hay varias posibles (`candidatos`). Suele ser una candidatura hecha fuera del feed. |

`resultado`: `descartado`, `avanza`, `entrevista`, `prueba_tecnica`, `oferta`, `proceso_cerrado`, `feedback`, `otro`.

## Consultar

```sql
-- DuckDB: ofertas con su estado actual (seguimiento manual)
WITH e AS (SELECT id, arg_max(estado, fecha) AS estado
           FROM 'seguimiento/candidaturas.jsonl' GROUP BY id)
SELECT o.fecha_email, o.puesto, o.empresa, o.ubicacion,
       coalesce(e.estado, 'nueva') AS estado, o.url
FROM 'ofertas/*.jsonl' o LEFT JOIN e USING (id)
ORDER BY o.fecha_email DESC;

-- DuckDB: ofertas con su última resolución
WITH r AS (SELECT oferta_id AS id, arg_max(resultado, fecha_email) AS resultado,
                  max(fecha_email) AS fecha_resolucion, arg_max(match, fecha_email) AS match
           FROM 'resoluciones/*.jsonl' WHERE oferta_id IS NOT NULL GROUP BY oferta_id)
SELECT o.fecha_email, o.puesto, o.empresa, r.resultado, r.fecha_resolucion, r.match, o.url
FROM 'ofertas/*.jsonl' o JOIN r USING (id)
ORDER BY r.fecha_resolucion DESC;

-- Resoluciones sin vincular (para revisar a mano)
SELECT fecha_email, empresa, puesto, resultado, candidatos
FROM 'resoluciones/*.jsonl' WHERE oferta_id IS NULL;
```

Solo usa la librería estándar de Python.
