# Crear un ETL en `bi_v2`

## Implementación

1. Define la fuente, la tabla destino, qué representa cada fila, su clave y si la carga es completa o incremental. Define también qué hacer con un lote vacío, duplicados y claves sin correspondencia.
2. Crea el módulo en `etl/dimensions/` o `etl/facts/`. Hereda de `BaseETL`, recibe las conexiones y `DimensionLookup` del registro, y expón `run()` con `@error_handler`. Haz las lecturas y escrituras en `run()` o en métodos que este llame. El registro instancia los ETL incluso al listar jobs.
3. Usa SQLAlchemy con parámetros para los valores y reutiliza `DimensionLookup` para traducir códigos SAP a IDs del DW. Conserva los ceros iniciales de los códigos y la precisión de los campos `DECIMAL`.
4. Reutiliza o añade los nombres `TABLE_*` en `utils/config.py`. Si cambia el esquema de SQL Server o falta una fila de seguimiento, añade un script numerado `TNNN_*.sql` en `sql/`. Alinea los tipos, las claves de las tablas y el identificador `ETLInfo.ETL` con los que usa la carga.
5. Agrupa las escrituras del lote en `with self._con_dw.begin() as conn` y llama a `_update_etl_info(conn, clave_etl)` al final de la misma transacción. Haz que repetir el mismo lote mantenga el resultado. Limita los borrados al ámbito de la carga.

## Registro y verificación

6. Registra el `.run` en `_build_job_factories()` de `job_registry.py` y usa el mismo `name` en `jobs_config.json`. Para ejecución manual, configura `"enabled": false` y `"times": []`. Para programarlo, usa `"enabled": true`, horas `HH:MM` posteriores a sus dependencias y frecuencia `daily` o `weekly` (lunes).
7. Verifica el registro con `uv run bi-etl-cli list`. Para ejecutar solo el job en un entorno de pruebas, usa `uv run bi-etl-cli run nombre_job` una vez aplicado el SQL necesario. La migración del DW debe estar aplicada antes de habilitar la ejecución programada.
8. Valida en local con fuentes simuladas o bases de prueba. Comprueba la carga normal y los casos relevantes del paso 1, además de la reejecución o el rollback cuando proceda.

```bash
uv run ruff check --no-fix ruta/al_etl.py
uv run python -m unittest discover -s tests -p 'test_nombre_etl.py'
```

Referencias del repositorio para [recarga completa](etl/dimensions/container_dim.py) y [carga incremental](etl/facts/material_real_price_fact.py).

## Documentación
9. Añade al archivo README.md las decisiones principales de forma concisa del desarrollo.
