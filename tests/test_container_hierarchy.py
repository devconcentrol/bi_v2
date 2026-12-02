import os
import unittest
from unittest.mock import Mock, patch

import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError

from etl.dimensions.container_dim import ContainerDim
from utils.config import Config


class ContainerHierarchyTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "HANA_CONNECTION": "sqlite://",
                    "DW_CONNECTION": "sqlite://",
                    "COSTING_PATH": ".",
                },
            )
        )
        self.enterContext(patch.object(Config, "_instance", None))
        self.dw = create_engine("sqlite://")
        self.addCleanup(self.dw.dispose)
        with self.dw.begin() as conn:
            driver = conn.connection.driver_connection
            driver.create_function("GETDATE", 0, lambda: "loaded")
            driver.executescript("""
                PRAGMA foreign_keys = ON;
                CREATE TABLE ContainerDim (
                    Code TEXT PRIMARY KEY, Description TEXT, MaterialId INTEGER,
                    Capacity NUMERIC, UnitId TEXT
                );
                CREATE TABLE ContainerHierarchy (
                    ContainerCode TEXT NOT NULL REFERENCES ContainerDim (Code),
                    ProductHierarchyCode TEXT NOT NULL,
                    GammaId INTEGER, DivisionId INTEGER,
                    FamilyId INTEGER, SubFamilyId INTEGER,
                    PRIMARY KEY (ContainerCode, ProductHierarchyCode)
                );
                CREATE TABLE ETLInfo (ETL TEXT PRIMARY KEY, ProcessDate TEXT);
                INSERT INTO ETLInfo VALUES ('process_containers', NULL);
            """)

        lookup = Mock()
        lookup.get_material_map.return_value = {"000123": 42}
        lookup.get_gamma_map.return_value = {"01": 10}
        lookup.get_division_map.return_value = {"01002": 20}
        lookup.get_family_map.return_value = {"010020003": 30}
        lookup.get_subfamily_map.return_value = {"010020003004": 40, "010020003005": 50}
        self.job = ContainerDim(self.dw, Mock(), lookup)

    def _run(self, *rows):
        source = pd.DataFrame(
            [(code, "Envase", "000123", None, "L", prodh) for code, prodh in rows],
            columns=[
                "COD_ENVASE",
                "DESCRIPCION",
                "MATNR",
                "CAPACIDAD",
                "MEINS",
                "PRODH",
            ],
        )
        with patch("pandas.read_sql", return_value=source):
            self.job.run()

    def _snapshot(self):
        with self.dw.connect() as conn:
            return (
                conn.exec_driver_sql("SELECT * FROM ContainerDim ORDER BY Code").all(),
                conn.exec_driver_sql("""
                    SELECT * FROM ContainerHierarchy
                    ORDER BY ContainerCode, ProductHierarchyCode
                """).all(),
                conn.exec_driver_sql("SELECT ProcessDate FROM ETLInfo").scalar_one(),
            )

    def test_deduplicates_containers_and_refreshes_allowed_hierarchies(self):
        self._run(
            ("E1", "010020003004"),
            ("E1", "010020003004 "),
            ("E1", "010020003005"),
            ("E1", "01002"),
            ("E1", "99"),
            ("E2", None),
            ("E2", "   "),
        )
        self.assertEqual(
            self._snapshot(),
            (
                [("E1", "Envase", 42, None, "L"), ("E2", "Envase", 42, None, "L")],
                [
                    ("E1", "01002", 10, 20, None, None),
                    ("E1", "010020003004", 10, 20, 30, 40),
                    ("E1", "010020003005", 10, 20, 30, 50),
                    ("E1", "99", None, None, None, None),
                ],
                "loaded",
            ),
        )

        self._run(("E1", "010020003005"))
        self.assertEqual(
            self._snapshot(),
            (
                [("E1", "Envase", 42, None, "L")],
                [("E1", "010020003005", 10, 20, 30, 50)],
                "loaded",
            ),
        )

        self._run()
        self.assertEqual(self._snapshot(), ([], [], "loaded"))

    def test_hierarchy_insert_failure_rolls_back_both_tables(self):
        self._run(("E1", "010020003004"))
        before = self._snapshot()
        with self.dw.begin() as conn:
            conn.exec_driver_sql("""
                CREATE TRIGGER reject_hierarchy BEFORE INSERT ON ContainerHierarchy
                WHEN NEW.ContainerCode = 'E2'
                BEGIN SELECT RAISE(ABORT, 'hierarchy insert failed'); END;
            """)

        with self.assertRaisesRegex(IntegrityError, "hierarchy insert failed"):
            self._run(("E2", "010020003005"))

        self.assertEqual(self._snapshot(), before)
