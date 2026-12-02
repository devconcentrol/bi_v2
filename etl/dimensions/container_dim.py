import pandas as pd
from sqlalchemy import (
    DECIMAL,
    Column,
    Integer,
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

        containers = results[final_cols].drop_duplicates().astype(object)
        insert_records = containers.where(containers.notna(), None).to_dict(
            orient="records"
        )
        hierarchy_records = self._hierarchy_records(results)

        metadata = MetaData()
        container_table = Table(
            self._config.TABLE_CONTAINER_DIM,
            metadata,
            Column("Code", String(100)),
            Column("Description", String(255)),
            Column("MaterialId", Integer),
            Column("Capacity", DECIMAL(15, 4)),
            Column("UnitId", String(5)),
        )
        hierarchy_table = Table(
            self._config.TABLE_CONTAINER_HIERARCHY,
            metadata,
            Column("ContainerCode", String(100)),
            Column("ProductHierarchyCode", String(200)),
            Column("GammaId", Integer),
            Column("DivisionId", Integer),
            Column("FamilyId", Integer),
            Column("SubFamilyId", Integer),
        )

        with self._con_dw.begin() as conn:
            conn.execute(hierarchy_table.delete())
            conn.execute(container_table.delete())
            if insert_records:
                conn.execute(insert(container_table), insert_records)
            if hierarchy_records:
                conn.execute(insert(hierarchy_table), hierarchy_records)
            self._update_etl_info(conn, "process_containers")

        Logger().info(
            f"Loaded {len(insert_records)} containers and "
            f"{len(hierarchy_records)} container hierarchy relations"
        )

    def _hierarchy_records(self, results: pd.DataFrame) -> list[dict]:
        hierarchies = results[["Code", "prodh"]].rename(
            columns={"Code": "ContainerCode", "prodh": "ProductHierarchyCode"}
        )
        hierarchies["ProductHierarchyCode"] = (
            hierarchies["ProductHierarchyCode"].astype("string").str.strip()
        )
        hierarchies = hierarchies.loc[
            hierarchies["ProductHierarchyCode"].fillna("").ne("")
        ].drop_duplicates()
        if hierarchies.empty:
            return []

        # The hierarchy maps use the same cumulative prefixes as MaterialDim.
        codes = hierarchies["ProductHierarchyCode"]
        for column, length, lookup in (
            ("GammaId", 2, self._lookup.get_gamma_map()),
            ("DivisionId", 5, self._lookup.get_division_map()),
            ("FamilyId", 9, self._lookup.get_family_map()),
            ("SubFamilyId", None, self._lookup.get_subfamily_map()),
        ):
            hierarchies[column] = (
                codes.str.slice(stop=length).map(lookup).astype("Int64")
            )

        hierarchies = hierarchies.astype(object)
        return hierarchies.where(hierarchies.notna(), None).to_dict(orient="records")

    def _extract(self) -> pd.DataFrame:
        return pd.read_sql(
            text(
                "SELECT COD_ENVASE, DESCRIPCION, MATNR, CAPACIDAD, MEINS, PRODH "
                "FROM SAPSR3.ZCON_V_ENVASE"
            ),
            self._con_sap,
            coerce_float=False,
        ).rename(columns=lambda column: str(column).strip().lower())
