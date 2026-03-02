import logging
import os
import re
import sys

from dotenv import load_dotenv

# Determinar la ruta donde se guardará el log (junto al ejecutable)
if getattr(sys, "frozen", False):
    base_path = os.path.dirname(sys.executable)
else:
    base_path = os.path.dirname(os.path.abspath(__file__))

log_file = os.path.join(base_path, "log.log")

# Configurar el logging
logging.basicConfig(
    filename=log_file,
    level=logging.INFO,  # Captura INFO, WARNING y ERROR
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    encoding="utf-8",  # Para que no falle con tildes o caracteres especiales
)

logging.info("--- Iniciando aplicación ---")
from concurrent.futures import ThreadPoolExecutor

import polars as pl
from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text  # Importar la librería
from sqlalchemy.engine import URL


# Cargar las variables del archivo .env
def cargar_configuracion():
    # Detectar si estamos en el .exe o en python normal
    if getattr(sys, "frozen", False):
        # Carpeta donde está físicamente el archivo .exe
        ruta_base = os.path.dirname(sys.executable)
    else:
        ruta_base = os.path.dirname(os.path.abspath(__file__))

    ruta_env = os.path.join(ruta_base, ".env")

    if os.path.exists(ruta_env):
        load_dotenv(ruta_env)
        logging.info(f"Configuración cargada desde: {ruta_env}")
    else:
        # Esto saldrá en tu archivo de LOG si lo implementaste
        logging.error(f"ERROR: No se encontró el archivo .env en {ruta_base}")


cargar_configuracion()


class MainApp:

    def __init__(self):
        self.host = os.getenv("DB_HOST")
        self.user = os.getenv("DB_USER")
        self.port = os.getenv("DB_PORT", 3306)
        self.password = os.getenv("DB_PASSWORD")

        url = URL.create(
            drivername="mariadb+mysqlconnector",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
        )

        self.engine = create_engine(url)

    def start(self):
        dbs = self.list_databases()
        logging.info("start data plan cuentas")
        plan_cuentas = self.load_plan_cuentas(dbs)
        self.insert_into_table(plan_cuentas, "dw_summary.plan_cuentas")

        logging.info("start data agendas")
        agendas = self.load_agendas(dbs)
        self.insert_into_table(agendas, "dw_summary.agendas")

        logging.info("start data contas")
        contas = self.load_conta(dbs)
        self.insert_into_table(contas, "dw_summary.conta", rows=3000)

    def load_plan_cuentas(self, dbs):
        tables = self.locate_tables(dbs, ["plan_cuentas"])
        queries = self.make_queries(dbs, tables)

        dfs = self.sql_all(self.fetch_data_plan_cuentas, queries)

        df = [item for item in dfs if not item.is_empty()]

        plan_cuentas = pl.concat(df, how="vertical_relaxed")
        return plan_cuentas

    def load_agendas(self, dbs):
        tables = self.locate_tables(dbs, ["agenda"])
        queries = self.make_queries(dbs, tables)

        dfs = self.sql_all(self.fetch_data_agendas, queries)

        dfs = [item for item in dfs if not item.is_empty()]

        agendas = pl.concat(dfs, how="vertical_relaxed")
        return agendas

    def load_conta(self, dbs):
        tables = self.locate_tables(dbs, ["conta"])
        queries = self.make_queries(dbs, tables)

        dfs = self.sql_all(self.fetch_data_conta, queries)

        dfs = [item for item in dfs if not item.is_empty()]

        contas = pl.concat(dfs, how="vertical_relaxed")
        return contas

    def sql_all(self, fn, queries):
        with ThreadPoolExecutor(max_workers=5) as ex:
            dfs = ex.map(fn, queries)
        return list(dfs)

    def list_databases(self):
        try:
            # Usamos el inspector de SQLAlchemy
            inspector = inspect(self.engine)

            # Obtenemos los nombres de todos los esquemas (que en MySQL equivalen a BDs)
            schemas = inspector.get_schema_names()

            # Filtramos solo las bases de datos que comienzan con un período 20XX
            pattern = r"^20\d{2}"
            filtered_databases = [db for db in schemas if re.match(pattern, db)]

            logging.info("Bases de datos disponibles (período 20XX):")
            if filtered_databases:
                return sorted(filtered_databases)
            else:
                raise ("No se encontraron bases de datos con el período 20XX.")

        except Exception as e:
            logging.error(f"Error en el proceso: {e}")

    def locate_tables(self, dbs, tables_pattern):
        insp = inspect(self.engine)
        all_tables = {}
        for db in dbs:
            tables = insp.get_table_names(schema=db)
            resultado = [t for t in tables if any(f in t for f in tables_pattern)]
            all_tables[db] = resultado[0] if len(resultado) > 0 else None

        return all_tables

    def normalize_columns(self, df: pl.DataFrame, columns_map: dict):

        rename_map = {}

        for standard, variants in columns_map.items():
            for v in variants:
                if v in df.columns:
                    rename_map[v] = standard

        df = df.rename(rename_map)

        for standard in columns_map.keys():
            if standard not in df.columns:
                df = df.with_columns(pl.lit(None).alias(standard))

        df = df.select(list(columns_map.keys()))

        return df

    def make_queries(self, dbs, tables):
        queries = []
        for db in dbs:
            parts = db.split("_", 1)

            anio = parts[0]
            nombre = parts[1].replace("_", " ") if len(parts) > 1 else "Unknown"

            table = tables[db]
            if table:
                sql = f"""
                SELECT *, '{anio}' AS anio, '{nombre}' AS cliente, MD5('{table}') AS id_origin
                FROM `{db}`.`{table}`
                """
                queries.append(sql)
        return queries

    def fetch_data_plan_cuentas(self, query):
        """Función auxiliar para el ThreadPool"""

        columns_normalize = {
            "id_origin": ["id_origin"],
            "id": ["id"],
            "codigo": ["cod", "codigo"],
            "nombre": ["nombre"],
            "anio": ["anio"],
            "cliente": ["cliente"],
            "tipo_moneda": ["tipo_moneda", "tipo_mon"],
        }

        try:
            with self.engine.connect() as conn:
                result = conn.execute(text(query))
                columns = result.keys()
                data = result.fetchall()
                df = pl.DataFrame(data, schema=list(columns))
                df = self.normalize_columns(df, columns_normalize)
                return df
        except Exception as e:
            logging.error(f"❌ Error ejecutando query: {e}")
            return pl.DataFrame()

    def fetch_data_agendas(self, query):
        """Función auxiliar para el ThreadPool"""

        columns_normalize = {
            "id": ["id"],
            "nombre": ["nombre"],
            "codigo": ["codigo"],
            "nit": ["nit"],
            "anio": ["anio"],
            "cliente": ["cliente"],
            "id_origin": ["id_origin"],
            # "cuenta": ["cuenta"],
        }

        try:
            with self.engine.connect() as conn:
                result = conn.execute(text(query))

                columns = list(result.keys())
                rows = result.mappings().all()

                if rows:
                    df = pl.DataFrame(rows, infer_schema_length=None)
                else:
                    # crear dataframe vacío PERO con columnas
                    df = pl.DataFrame(schema=columns)

                df = self.normalize_columns(df, columns_normalize)
                df = df.with_columns(pl.col("codigo").cast(pl.Utf8))

                return df
        except Exception as e:
            logging.error(f"❌ Error ejecutando query: {e}")
            return pl.DataFrame()

    def fetch_data_conta(self, query):
        """Función auxiliar para el ThreadPool"""

        columns_normalize = {
            "id": ["id"],
            "tipo": ["tipo"],
            "registro": ["registro"],
            "fecha": ["fecha"],
            "num_ref": ["referencia"],
            "codigo": ["codigo"],
            "glosa_g": ["glosa_g"],
            "cuenta": ["cuenta"],
            "glosa_l": ["glosa_l"],
            "debe": ["debe"],
            "haber": ["haber"],
            "tipo_iva": ["tipo_iva"],
            "factura": ["factura", "fact"],
            "compra": ["compra"],
            "venta": ["venta"],
            "iva": ["iva"],
            "id_origin": ["id_origin"],
            "anio": ["anio"],
            "cliente": ["cliente"],
        }

        try:
            with self.engine.connect() as conn:
                result = conn.execute(text(query))

                columns = list(result.keys())
                rows = result.mappings().all()

                if rows:
                    df = pl.DataFrame(rows, infer_schema_length=None)
                else:
                    # crear dataframe vacío PERO con columnas
                    df = pl.DataFrame(schema=columns)

                if not df.is_empty():
                    df = self.normalize_columns(df, columns_normalize)
                    # df = df.with_columns(pl.col("codigo").cast(pl.Utf8))
                    # df = df.with_columns(pl.col("nombre").cast(pl.Utf8))
                    df = df.with_columns(
                        [
                            pl.col("debe").cast(pl.Float64),
                            pl.col("haber").cast(pl.Float64),
                        ]
                    )
                return df
        except Exception as e:
            logging.error(f"❌ Error ejecutando query: {e}")
            return pl.DataFrame()

    def insert_into_table(self, dfs: pl.DataFrame, table, rows=5000):
        for i, chunk in enumerate(dfs.iter_slices(n_rows=rows)):
            modo = "replace" if i == 0 else "append"
            chunk.write_database(
                table_name=table, connection=self.engine, if_table_exists=modo
            )
        logging.info(f"Insert into {table} successfull")


if __name__ == "__main__":
    main = MainApp()
    main.start()
