import os
import re
import unittest
from datetime import datetime
from decimal import Decimal
from importlib import import_module
from unittest.mock import MagicMock, Mock, patch
from uuid import uuid4

import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from utils.config import Config

SOURCE_COLUMNS = ("COD_ENVASE", "DESCRIPCION", "MATNR", "CAPACIDAD", "MEINS", "PRODH")
CAPACITY_LIMIT = Decimal("99999999999.9999")
BASELINE_DATE = datetime(2000, 1, 1)
INTEGRATION_FLAG = "T001_SQLSERVER_INTEGRATION"
INTEGRATION_URL = "T001_SQLSERVER_TEST_URL"


def source_row(code="E1", **changes):
    return {
        "COD_ENVASE": code,
        "DESCRIPCION": "Envase",
        "MATNR": "123",
        "CAPACIDAD": Decimal("1.2500"),
        "MEINS": "L",
        "PRODH": None,
    } | changes


def source_frame(*rows):
    return pd.DataFrame(rows, columns=SOURCE_COLUMNS, dtype=object)


def mock_sap_read(test):
    read = Mock()
    for reader in ("read_sql", "read_sql_query"):
        test.enterContext(patch(f"pandas.{reader}", read))
    return read


def isolate_config(test):
    test.enterContext(patch.dict(os.environ, {
        "HANA_CONNECTION": "sqlite://",
        "DW_CONNECTION": "sqlite://",
        "COSTING_PATH": ".",
    }))
    test.enterContext(patch.object(Config, "_instance", None))


class ContainerDimTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = import_module("etl.dimensions.container_dim")

    def setUp(self):
        isolate_config(self)
        self.sap = MagicMock()
        self.dw = MagicMock()
        self.lookup = Mock()
        self.material_map = {"123": 7, "000123": 8}
        self.lookup.get_material_map.return_value = self.material_map
        self.reader = mock_sap_read(self)
        self.job = self.module.ContainerDim(self.dw, self.sap, self.lookup)
        self.transaction = self.dw.begin.return_value
        self.connection = self.transaction.__enter__.return_value
        self.connection.execute.return_value.rowcount = 1
        self.connection.exec_driver_sql.return_value.rowcount = 1

    def test_constructor_does_not_contact_dependencies(self):
        self.assertEqual(self.dw.mock_calls, [])
        self.assertEqual(self.sap.mock_calls, [])
        self.assertEqual(self.lookup.mock_calls, [])
        self.reader.assert_not_called()

    def test_extract_reads_only_the_view_projection_without_float_coercion(self):
        self.reader.return_value = source_frame(source_row())
        self.job._extract()
        self.reader.assert_called_once()
        args, kwargs = self.reader.call_args
        statement = args[0] if args else kwargs["sql"]
        engine = args[1] if len(args) > 1 else kwargs["con"]
        projection = re.sub(r"\s*,\s*", ",", " ".join(str(statement).upper().split()))
        self.assertEqual(
            projection.rstrip(";"),
            f"SELECT {','.join(SOURCE_COLUMNS)} FROM SAPSR3.ZCON_V_ENVASE",
        )
        self.assertIs(engine, self.sap)
        self.assertIs(kwargs.get("coerce_float"), False)

    def test_transform_normalizes_column_names_and_preserves_exact_values(self):
        frame = source_frame(source_row(
            " E1 ", DESCRIPCION=pd.NA, CAPACIDAD=CAPACITY_LIMIT, MEINS=None,
        )).rename(columns=str.lower)

        [row] = self.job._transform(frame)

        self.assertEqual(row, {
            "Code": " E1 ",
            "Description": None,
            "MaterialId": 7,
            "Capacity": CAPACITY_LIMIT,
            "UnitId": None,
        })
        self.assertIs(type(row["MaterialId"]), int)
        self.assertIsInstance(row["Capacity"], Decimal)
        self.lookup.get_material_map.assert_called_once_with()
        self.assertEqual(self.material_map, {"123": 7, "000123": 8})

    def test_transform_keeps_optional_text_and_null_capacity(self):
        frame = source_frame(source_row(
            DESCRIPCION="  Ácido  ", CAPACIDAD=None, MEINS=" KG ",
        ))

        [row] = self.job._transform(frame)

        self.assertEqual(row["Description"], "  Ácido  ")
        self.assertEqual(row["UnitId"], " KG ")
        self.assertIsNone(row["Capacity"])

    def test_invalid_source_values_reject_the_whole_batch_before_writing(self):
        defects = [
            ("MATNR", "MaterialId", value) for value in (None, "missing", "123 ")
        ] + [
            ("COD_ENVASE", "Code", value) for value in (None, "", "   ", "X" * 101)
        ] + [
            ("DESCRIPCION", "Description", "á" * 256),
            ("DESCRIPCION", "Description", "🙂"),
            ("MEINS", "UnitId", "ABCDEF"),
            ("MEINS", "UnitId", "🙂"),
        ] + [
            ("CAPACIDAD", "Capacity", Decimal(value))
            for value in ("100000000000", "1.00001", "Infinity", "-Infinity")
        ]
        for field, target, value in defects:
            with self.subTest(field=field, value=value):
                self._assert_rejected(
                    source_row("E2", **{field: value}), f"{field}|{target}"
                )

    def _assert_rejected(self, defective_row, field_pattern):
        self.lookup.reset_mock()
        self.reader.return_value = source_frame(source_row(), defective_row)
        with self.assertRaisesRegex(
            self.module.ContainerBatchError, f"(?i)({field_pattern})"
        ):
            self.job.run()
        self.dw.begin.assert_not_called()
        self.assertEqual(
            [call[0] for call in self.lookup.mock_calls], ["get_material_map"]
        )

    def test_invalid_material_ids_reject_the_whole_batch(self):
        for material_id in (None, True, "8", 8.0, -2147483649, 2147483648):
            with self.subTest(material_id=material_id):
                self.material_map["000123"] = material_id
                self._assert_rejected(
                    source_row("E2", MATNR="000123"), "MATNR|MaterialId"
                )
                self.assertEqual(self.material_map, {"123": 7, "000123": material_id})

    def test_empty_source_is_still_required_to_have_all_columns(self):
        for column in SOURCE_COLUMNS:
            with self.subTest(column=column):
                self.reader.return_value = source_frame().drop(columns=column)
                with self.assertRaisesRegex(
                    self.module.ContainerBatchError, f"(?i){column}"
                ):
                    self.job.run()
        self.dw.begin.assert_not_called()
        self.lookup.get_material_map.assert_not_called()

    def test_read_error_propagates_without_touching_dw(self):
        failure = RuntimeError("SAP unavailable")
        self.reader.side_effect = failure

        with self.assertRaises(RuntimeError) as raised:
            self.job.run()

        self.assertIs(raised.exception, failure)
        self.dw.begin.assert_not_called()
        self.lookup.get_material_map.assert_not_called()

    def _statements(self):
        return [
            " ".join(str(args[0]).upper().split())
            for method, args, _ in self.connection.mock_calls
            if method in {"execute", "exec_driver_sql"} and args
        ]

    def _assert_single_transaction(self, error=None):
        self.dw.begin.assert_called_once_with()
        self.transaction.__enter__.assert_called_once_with()
        self.transaction.__exit__.assert_called_once()
        self.assertIs(self.transaction.__exit__.call_args.args[1], error)

    def test_nonempty_load_stages_and_merges_before_tracking_in_one_transaction(self):
        code = "ENV'_MUST_BE_BOUND"
        self.reader.return_value = source_frame(source_row(code))

        self.assertIsNone(self.job.run())

        self._assert_single_transaction()
        statements = self._statements()
        [merge] = [sql for sql in statements if sql.startswith("MERGE ")]
        [tracking] = [sql for sql in statements if "GETDATE()" in sql]
        self.assertIn("CONTAINERDIM", merge)
        self.assertIn("HOLDLOCK", merge)
        self.assertNotIn("WHEN NOT MATCHED BY SOURCE", merge)
        self.assertIn("ETLINFO", tracking)
        self.assertLess(statements.index(merge), statements.index(tracking))
        self.assertTrue(any(
            "MODERN_SPANISH_CI_AS" in sql
            for sql in statements if "CREATE TABLE #" in sql.replace("[", "")
        ))
        self.assertTrue(any("DROP TABLE" in sql and "#" in sql for sql in statements))
        self.assertTrue(any(code in repr(call) for call in self.connection.mock_calls))
        self.assertNotIn(code, " ".join(statements))

    def test_empty_source_only_updates_tracking_and_skips_lookup(self):
        self.reader.return_value = source_frame()

        self.assertIsNone(self.job.run())

        self._assert_single_transaction()
        self.lookup.get_material_map.assert_not_called()
        [tracking] = self._statements()
        self.assertIn("ETLINFO", tracking)
        self.assertIn("GETDATE()", tracking)

    def test_tracking_row_count_mismatch_exits_transaction_with_an_error(self):
        self.reader.return_value = source_frame(source_row())
        for count in (0, 2):
            with self.subTest(rowcount=count):
                self.dw.reset_mock()
                self.connection.execute.return_value.rowcount = count
                self.connection.exec_driver_sql.return_value.rowcount = count

                with self.assertRaises(Exception) as raised:
                    self.job.run()

                statements = self._statements()
                self.assertTrue(any(sql.startswith("MERGE ") for sql in statements))
                self.assertTrue(any("GETDATE()" in sql for sql in statements))
                self._assert_single_transaction(raised.exception)

    def test_merge_error_propagates_without_updating_tracking(self):
        self.reader.return_value = source_frame(source_row())
        failure = IntegrityError("MERGE", {}, RuntimeError("FK failure"))
        result = Mock(rowcount=1)

        def execute(statement, *_args, **_kwargs):
            if str(statement).lstrip().upper().startswith("MERGE "):
                raise failure
            return result

        self.connection.execute.side_effect = execute
        self.connection.exec_driver_sql.side_effect = execute
        with self.assertRaises(IntegrityError) as raised:
            self.job.run()

        self.assertIs(raised.exception, failure)
        self.assertFalse(any("GETDATE()" in sql for sql in self._statements()))
        self._assert_single_transaction(failure)


def create_isolated_database(test_class):
    raw_url = os.environ.get(INTEGRATION_URL)
    if not raw_url:
        raise ValueError(f"Configure {INTEGRATION_URL} for a disposable local server")
    url = make_url(raw_url)
    if (url.drivername != "mssql+pymssql" or url.database != "master"
            or url.host not in {"localhost", "127.0.0.1", "::1"} or url.query):
        raise ValueError("Integration requires a loopback mssql+pymssql master URL")

    name = f"T001_ContainerDim_{uuid4().hex}"
    admin = create_engine(url, isolation_level="AUTOCOMMIT")
    test_class.addClassCleanup(admin.dispose)
    with admin.connect() as conn:
        conn.exec_driver_sql(f"CREATE DATABASE [{name}] COLLATE Latin1_General_CS_AS")
    test_class.addClassCleanup(drop_isolated_database, admin, name)

    dw = create_engine(url.set(database=name), pool_size=1, max_overflow=0)
    test_class.addClassCleanup(dw.dispose)
    return dw


def drop_isolated_database(admin, name):
    with admin.connect() as conn:
        conn.exec_driver_sql(f"DROP DATABASE [{name}]")


@unittest.skipUnless(
    os.getenv(INTEGRATION_FLAG) == "1", "Opt-in SQL Server integration"
)
class ContainerDimSqlServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = import_module("etl.dimensions.container_dim")
        cls.dw = create_isolated_database(cls)
        with cls.dw.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE dbo.MaterialsDim (MaterialId int NOT NULL PRIMARY KEY)"
            )
            conn.exec_driver_sql("INSERT INTO dbo.MaterialsDim VALUES (7), (8)")
            conn.exec_driver_sql("""
                CREATE TABLE dbo.ContainerDim (
                    Code varchar(100) COLLATE Modern_Spanish_CI_AS NOT NULL,
                    Description varchar(255) COLLATE Modern_Spanish_CI_AS NULL,
                    MaterialId int NOT NULL,
                    Capacity decimal(15,4) NULL,
                    UnitId varchar(5) COLLATE Modern_Spanish_CI_AS NULL,
                    CONSTRAINT ContainerDim_PK PRIMARY KEY (Code),
                    CONSTRAINT ContainerDim_MaterialsDim_FK
                        FOREIGN KEY (MaterialId) REFERENCES dbo.MaterialsDim(MaterialId)
                )
            """)
            conn.exec_driver_sql("""
                CREATE TABLE dbo.ETLInfo (
                    ETL varchar(100) NOT NULL, ProcessDate datetime
                )
            """)

    def setUp(self):
        isolate_config(self)
        self.lookup = Mock()
        self.lookup.get_material_map.return_value = {"123": 7, "456": 8}
        self.reader = mock_sap_read(self)
        self.job = self.module.ContainerDim(self.dw, MagicMock(), self.lookup)
        self._seed_destination()

    def _seed_destination(self, existing="E1", controls=1):
        with self.dw.begin() as conn:
            conn.exec_driver_sql("DELETE FROM dbo.ContainerDim")
            conn.exec_driver_sql("DELETE FROM dbo.ETLInfo")
            conn.exec_driver_sql("""
                INSERT INTO dbo.ContainerDim VALUES ('LEGADO', 'No tocar', 8, 2, 'L')
            """)
            if existing is not None:
                conn.exec_driver_sql("""
                    INSERT INTO dbo.ContainerDim VALUES (%s, 'Anterior', 8, 1, 'KG')
                """, (existing,))
            conn.exec_driver_sql("""
                INSERT INTO dbo.ETLInfo VALUES ('otro_proceso', %s)
            """, (BASELINE_DATE,))
            for _ in range(controls):
                conn.exec_driver_sql("""
                    INSERT INTO dbo.ETLInfo VALUES ('process_containers', %s)
                """, (BASELINE_DATE,))

    def _snapshot(self):
        with self.dw.connect() as conn:
            data = conn.exec_driver_sql("""
                SELECT Code, Description, MaterialId, Capacity, UnitId
                FROM dbo.ContainerDim ORDER BY Code
            """).all()
            control = conn.exec_driver_sql("""
                SELECT ETL, ProcessDate FROM dbo.ETLInfo ORDER BY ETL, ProcessDate
            """).all()
        return [tuple(row) for row in data], [tuple(row) for row in control]

    def _run_batch(self, *rows):
        self.reader.return_value = source_frame(*rows)
        self.job.run()

    def _assert_tracking_updated(self, control):
        [(other, untouched), (process, last_run)] = control
        self.assertEqual((other, untouched), ("otro_proceso", BASELINE_DATE))
        self.assertEqual(process, "process_containers")
        self.assertGreater(last_run, BASELINE_DATE)

    def test_merges_and_reruns_without_deleting_absent_codes(self):
        batch = (
            source_row(DESCRIPCION=None, CAPACIDAD=CAPACITY_LIMIT, MEINS=None),
            source_row("E2", MATNR="456"),
        )
        for _ in range(2):
            self._run_batch(*batch)
            data, control = self._snapshot()
            self.assertEqual(data, [
                ("E1", None, 7, CAPACITY_LIMIT, None),
                ("E2", "Envase", 8, Decimal("1.2500"), "L"),
                ("LEGADO", "No tocar", 8, Decimal("2.0000"), "L"),
            ])
            self._assert_tracking_updated(control)
        self.assertEqual(self.lookup.get_material_map.call_count, 2)

    def test_destination_collation_matches_without_rewriting_code(self):
        self._seed_destination(existing="e1")

        self._run_batch(source_row())

        data, control = self._snapshot()
        self.assertEqual(data, [
            ("e1", "Envase", 7, Decimal("1.2500"), "L"),
            ("LEGADO", "No tocar", 8, Decimal("2.0000"), "L"),
        ])
        self._assert_tracking_updated(control)

    def test_staging_rejects_collation_duplicates_with_or_without_destination(self):
        for existing in ("E1", None):
            for second in ("E1", "e1", "E1 "):
                with self.subTest(existing=existing, second=second):
                    self._seed_destination(existing=existing)
                    before = self._snapshot()
                    with self.assertRaises(IntegrityError) as raised:
                        self._run_batch(source_row(), source_row(second))
                    self.assertIn(raised.exception.orig.args[0], {2601, 2627})
                    self.assertNotIn("MERGE", str(raised.exception.statement).upper())
                    self.assertEqual(self._snapshot(), before)
                    self._run_batch(source_row())
                    self._assert_tracking_updated(self._snapshot()[1])

    def test_fk_failure_rolls_back_inserts_updates_and_tracking(self):
        self.lookup.get_material_map.return_value = {"123": 7, "stale": 999}
        before = self._snapshot()

        with self.assertRaises(IntegrityError) as raised:
            self._run_batch(source_row(), source_row("E2", MATNR="stale"))

        self.assertEqual(raised.exception.orig.args[0], 547)
        self.lookup.get_material_map.assert_called_once_with()
        self.assertEqual(self._snapshot(), before)

    def test_missing_or_duplicate_tracking_row_rolls_back_the_merge(self):
        for controls in (0, 2):
            with self.subTest(controls=controls):
                self._seed_destination(controls=controls)
                before = self._snapshot()
                with self.assertRaises(Exception):
                    self._run_batch(source_row(), source_row("E2"))
                self.assertEqual(self._snapshot(), before)
                self._seed_destination()
                self._run_batch(source_row(), source_row("E2"))
                self._assert_tracking_updated(self._snapshot()[1])

    def test_empty_source_updates_tracking_without_changing_destination(self):
        before, _ = self._snapshot()

        self._run_batch()

        data, control = self._snapshot()
        self.assertEqual(data, before)
        self._assert_tracking_updated(control)
        self.lookup.get_material_map.assert_not_called()
