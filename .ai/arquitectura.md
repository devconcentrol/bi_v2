# ARQUITECTURA Y PROTOCOLOS DEL PROYECTO

## COMANDOS Y RUTAS DEL PROYECTO (VARIABLES PARA WORKERS)
- **Ruta de Código Fuente:** `etl/`, `utils/`, `job_registry.py`, `main.py` y `main_test.py`.
- **Ruta de Pruebas:** `tests/`.
- **Comando de Compilación / Chequeo de Tipos:** `.\.venv\Scripts\python.exe -B -c "from pathlib import Path; paths = list(Path('.').glob('*.py')) + [p for d in ('etl', 'utils', 'tests') for p in Path(d).rglob('*.py')]; [compile(p.read_bytes(), str(p), 'exec') for p in paths]; print(f'{len(paths)} archivos Python compilados')"` (sintaxis; no hay chequeador de tipos configurado).
- **Comando de Ejecución de Tests:** `.\.venv\Scripts\python.exe -B -m unittest discover -s tests`.
- **Comando de Linter:** `.\.venv\Scripts\ruff.exe check --no-fix --no-cache .`.
- **Sistema Operativo / Shell:** Windows / PowerShell.
- **Validación del entorno:** ejecutar compilación, lint y tests con los comandos anteriores. Todos deben finalizar con código 0.

## 1. STACK TECNOLÓGICO (CONFIGURABLE POR PROYECTO)
- **Lenguaje y runtime:** Python ≥3.12. Dependencias gestionadas con `uv` (`pyproject.toml`, `uv.lock`).
- **Procesamiento y ejecución:** pandas, `schedule` y CLI; sin framework web.
- **Datos:** SAP HANA como origen y SQL Server como data warehouse; acceso con SQLAlchemy Core, `hdbcli` y `pymssql`.
- **Validación:** comprobaciones de datos en los ETL y restricciones en el destino. Ruff para análisis estático.
- **Testing:** `unittest`, `unittest.mock` y SQLite en memoria para pruebas de transacciones.

## 2. ARQUITECTURA DE CAPAS Y RESPONSABILIDADES
- **Entradas:** `main.py` programa los jobs y `main_test.py` permite ejecutarlos manualmente. `job_registry.py` conecta los ETL con `jobs_config.json`.
- **Flujo de datos:** los jobs de `etl/dimensions/` y `etl/facts/` extraen, transforman y cargan datos. `utils/` concentra configuración, conexiones auxiliares, búsquedas de dimensiones, logging y ejecución segura.
- **Aislamiento:** el scheduler y la CLI no contienen lógica de transformación; esta pertenece a los módulos ETL.

## 3. REGLAS DE CLEAN CODE Y SEGURIDAD
- Prohibido el uso de `any`, `@ts-ignore`, código comentado o `console.log` olvidados.
- Funciones pequeñas (máximo 30 líneas), una sola responsabilidad (SRP) y retorno temprano (*Early Returns*).
- Manejo de errores centralizado mediante clases de dominio. Prohibido filtrar stack traces o datos sensibles en respuestas HTTP.

## 4. PROTOCOLOS DE EJECUCIÓN BASADOS EN `memory/`
- **Regla de Oro SDD:** El `04-implementador` tiene prohibido tocar `src/` si la **Sección 2 (Contrato Técnico y Plan de Archivos)** dentro de `memory/[ticket].md` no está completa.
- **Protocolo de FEATURE:** Requiere diseño de contrato en `memory/[ticket].md` por el `02-arquitecto` y tests en rojo por el `03-tester` antes de codificar.
- **Protocolo de BUGFIX:** Requiere diagnóstico en `memory/[ticket].md` por el `01-investigador` y un test de regresión que reproduzca el bug antes de aplicar el fix.
- **Protocolo de PERFORMANCE / REFACTOR:** Requiere diagnóstico previo del `01-investigador`. Prohibido optimizar a ciegas o romper tests existentes.
- **Protocolo de UI / CHORE:** El Coordinador completa la Sección 1 y 2 de `memory/[ticket].md` y delega al `04-implementador` y `05-reviewer`.

## 5. GUARDRAILS GLOBALES
- Prohibido ejecutar `git commit`, `git push` o borrar migraciones.
- Prohibido instalar paquetes nuevos sin permiso explícito del usuario.

## 6. VALIDACIÓN DE ENTORNO (OBLIGATORIA AL INICIAR)
El `01-investigador` (modo onboarding) o el Coordinador DEBEN ejecutar el **Comando validación entorno** antes de procesar el primer ticket. Si falla:
1. Registrar error en `.ai/state.md`
2. Detener ejecución y alertar al usuario
3. No continuar hasta que el entorno compile y testee en verde
