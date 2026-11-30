import pandas as pd
from sqlalchemy import (
    DECIMAL,
    Column,
    Insert,
    MetaData,
    String,
    Table,
    insert,
    text,
)

from etl.base_etl import BaseETL
from utils.error_handler import error_handler
from utils.logger import Logger


class ContainerDim(BaseETL):
    COLUMN_MAPPING = {
        "cod_envase": "Code",
        "descripcion": "Description",
        "MaterialId": "MaterialId",
        "capacidad": "Capacity",
        "meins": "UnitId",
    }

    @error_handler
    def run(self) -> None:
        results = self._extract()
        results["MaterialId"] = results["matnr"].map(self._lookup.get_material_map())
        results = results.rename(columns=self.COLUMN_MAPPING)
        final_cols = list(self.COLUMN_MAPPING.values())

        # Define the table
        metadata: MetaData = MetaData()

        # Define ConsumptionFact Table
        container_table: Table = Table(
            self._config.TABLE_CONTAINER_DIM,
            metadata,
            Column("Code", String(10)),
            Column("Description", String(100)),
            Column("MaterialId", String(15)),
            Column("Capacity", DECIMAL(15, 4)),
            Column("UnitId", String(10)),
        )

        # Filter only existing columns
        final_cols = [col for col in final_cols if col in results.columns]

        insert_records = (
            results[final_cols]
            .where(pd.notnull(results), None)
            .to_dict(orient="records")
        )

        stmt_delete = text(f"DELETE FROM {self._config.TABLE_CONTAINER_DIM} ")
        stmt_insert: Insert = insert(container_table)

        with self._con_dw.begin() as conn:
            conn.execute(stmt_delete)
            if insert_records:
                Logger().info(
                    f"Inserting {len(insert_records)} consumption ceco records."
                )
                conn.execute(stmt_insert, insert_records)
        with self._con_dw.begin() as conn:
            self._update_etl_info(conn, "process_containers")

    def _extract(self) -> pd.DataFrame:
        return pd.read_sql(
            text(
                "SELECT COD_ENVASE, DESCRIPCION, MATNR, CAPACIDAD, MEINS "
                "FROM SAPSR3.ZCON_V_ENVASE"
            ),
            self._con_sap,
            coerce_float=False,
        ).rename(columns=lambda column: str(column).strip().lower())
