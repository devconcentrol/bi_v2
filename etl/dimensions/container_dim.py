from collections.abc import Mapping
from decimal import Context, Decimal
from numbers import Integral
from typing import TypedDict

import pandas as pd
from sqlalchemy import Connection, Engine, text

from utils.config import Config
from utils.dimension_lookup import DimensionLookup
from utils.error_handler import error_handler
from utils.logger import Logger

SOURCE_COLUMNS = ("COD_ENVASE", "DESCRIPCION", "MATNR", "CAPACIDAD", "MEINS")
CAPACITY_SCALE = Decimal("0.0001")
PROCESS_NAME = "process_containers"

CREATE_STAGING = text("""
    CREATE TABLE #T001_ContainerStage (
        Code varchar(100) COLLATE Modern_Spanish_CI_AS NOT NULL PRIMARY KEY,
        Description varchar(255) COLLATE Modern_Spanish_CI_AS NULL,
        MaterialId int NOT NULL,
        Capacity decimal(15,4) NULL,
        UnitId varchar(5) COLLATE Modern_Spanish_CI_AS NULL
    )
""")
INSERT_STAGING = text("""
    INSERT INTO #T001_ContainerStage (Code, Description, MaterialId, Capacity, UnitId)
    VALUES (
        CONVERT(nvarchar(100), :Code) COLLATE Modern_Spanish_CI_AS,
        CONVERT(nvarchar(255), :Description) COLLATE Modern_Spanish_CI_AS,
        :MaterialId, :Capacity,
        CONVERT(nvarchar(5), :UnitId) COLLATE Modern_Spanish_CI_AS
    )
""")
DROP_STAGING = text("DROP TABLE #T001_ContainerStage")


class ContainerRow(TypedDict):
    Code: str
    Description: str | None
    MaterialId: int
    Capacity: Decimal | None
    UnitId: str | None


class ContainerBatchError(ValueError):
    """The source batch does not meet the container load contract."""


def _is_null(value: object) -> bool:
    return pd.api.types.is_scalar(value) and bool(pd.isna(value))


def _varchar(value: object, field: str, max_bytes: int) -> str | None:
    if _is_null(value):
        return None
    if not isinstance(value, str):
        raise ContainerBatchError(f"{field}: expected text")
    try:
        size = len(value.encode("cp1252"))
    except UnicodeEncodeError as exc:
        raise ContainerBatchError(
            f"{field}: not representable in Modern_Spanish_CI_AS"
        ) from exc
    if size > max_bytes:
        raise ContainerBatchError(f"{field}: exceeds varchar({max_bytes})")
    return value


def _code(value: object) -> str:
    code = _varchar(value, "Code", 100)
    if code is None or not code.strip():
        raise ContainerBatchError("Code: required and cannot be blank")
    return code


def _material_id(value: object, material_map: Mapping[str, object]) -> int:
    if not isinstance(value, str) or not value.strip() or value not in material_map:
        raise ContainerBatchError("MATNR: material not resolved by exact code")
    material_id = material_map[value]
    if isinstance(material_id, bool) or not isinstance(material_id, Integral):
        raise ContainerBatchError("MaterialId: expected an integer")
    if not -(2**31) <= material_id < 2**31:
        raise ContainerBatchError("MaterialId: outside SQL Server int range")
    return int(material_id)


def _capacity(value: object) -> Decimal | None:
    if isinstance(value, Decimal):
        number = value
    elif _is_null(value):
        return None
    elif isinstance(value, Integral) and not isinstance(value, bool):
        number = Decimal(int(value))
    elif pd.api.types.is_float(value):
        number = Decimal.from_float(float(value))
    else:
        raise ContainerBatchError("Capacity: expected a number")

    if not number.is_finite() or (number and number.adjusted() >= 11):
        raise ContainerBatchError("Capacity: outside finite decimal(15,4) range")
    _, digits, exponent = number.as_tuple()
    if (
        number
        and isinstance(exponent, int)
        and exponent < -4
        and any(digits[exponent + 4:])
    ):
        raise ContainerBatchError("Capacity: not exact at scale 4")
    return number.quantize(CAPACITY_SCALE, context=Context(prec=15))


def _stage_text(value: str | None) -> str | bytes | None:
    # pymssql sends a SQL batch as a C string. Bind embedded NULs as UTF-16 bytes.
    if value is not None and "\0" in value:
        return value.encode("utf-16-le")
    return value


def _stage_params(row: ContainerRow) -> dict[str, object]:
    return {
        "Code": _stage_text(row["Code"]),
        "Description": _stage_text(row["Description"]),
        "MaterialId": row["MaterialId"],
        "Capacity": row["Capacity"],
        "UnitId": _stage_text(row["UnitId"]),
    }


class ContainerDim:
    def __init__(
        self, con_dw: Engine, con_sap: Engine, lookup: DimensionLookup
    ) -> None:
        self._con_dw = con_dw
        self._con_sap = con_sap
        self._lookup = lookup
        self._config = Config.get_instance()

    @error_handler
    def run(self) -> None:
        rows = self._transform(self._extract())
        self._load(rows)
        Logger().info(f"Loaded {len(rows)} containers")

    def _extract(self) -> pd.DataFrame:
        return pd.read_sql(
            text(
                "SELECT COD_ENVASE, DESCRIPCION, MATNR, CAPACIDAD, MEINS "
                "FROM SAPSR3.ZCON_V_ENVASE"
            ),
            self._con_sap,
            coerce_float=False,
        )

    def _transform(self, source: pd.DataFrame) -> list[ContainerRow]:
        source = source.rename(columns=lambda column: str(column).strip().upper())
        columns = source.columns.tolist()
        for field in SOURCE_COLUMNS:
            if columns.count(field) != 1:
                raise ContainerBatchError(
                    f"{field}: expected exactly one source column"
                )
        if source.empty:
            return []

        material_map = self._lookup.get_material_map()
        records = source.loc[:, list(SOURCE_COLUMNS)].itertuples(index=False, name=None)
        return [
            ContainerRow(
                Code=_code(code),
                Description=_varchar(description, "Description", 255),
                MaterialId=_material_id(material, material_map),
                Capacity=_capacity(capacity),
                UnitId=_varchar(unit, "UnitId", 5),
            )
            for code, description, material, capacity, unit in records
        ]

    def _merge(self, conn: Connection) -> None:
        conn.execute(text(f"""
            MERGE dbo.{self._config.TABLE_CONTAINER_DIM} WITH (HOLDLOCK) AS target
            USING #T001_ContainerStage AS source
                ON target.Code = source.Code COLLATE Modern_Spanish_CI_AS
            WHEN MATCHED THEN UPDATE SET
                Description = source.Description,
                MaterialId = source.MaterialId,
                Capacity = source.Capacity,
                UnitId = source.UnitId
            WHEN NOT MATCHED BY TARGET THEN
                INSERT (Code, Description, MaterialId, Capacity, UnitId)
                VALUES (source.Code, source.Description, source.MaterialId,
                        source.Capacity, source.UnitId);
        """))

    def _record_execution(self, conn: Connection) -> None:
        result = conn.execute(text(f"""
            UPDATE dbo.{self._config.TABLE_ETL_INFO} WITH (HOLDLOCK)
            SET ProcessDate = GETDATE()
            WHERE ETL = :process;
            SELECT @@ROWCOUNT AS UpdatedRows;
        """), {"process": PROCESS_NAME})
        # pymssql's cursor rowcount can describe the SELECT, not the UPDATE.
        count = result.scalar_one() if result.returns_rows is True else result.rowcount
        if count != 1:
            raise RuntimeError(
                f"ETLInfo: expected one {PROCESS_NAME} row, updated {count}"
            )

    def _load(self, rows: list[ContainerRow]) -> None:
        with self._con_dw.begin() as conn:
            if rows:
                # CREATE is transactional: rollback removes the table on failure.
                conn.execute(CREATE_STAGING)
                conn.execute(INSERT_STAGING, [_stage_params(row) for row in rows])
                self._merge(conn)
                conn.execute(DROP_STAGING)
            self._record_execution(conn)
