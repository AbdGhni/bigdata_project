"""Export des tables gold (Parquet) en CSV lisibles, pour relecture et pour le rapport.
Lit gold/<table>/*.parquet et écrit reports/csv/<table>.csv (local et S3 si disponible).
Relançable : les fichiers sont écrasés."""
import os

import duckdb

from common import BASE_DUCK, ON_S3, banner

TABLES = ["groupes", "ingredients_points_chauds", "top_produits", "reconciliation"]
ORDER = {
    "groupes": "cc_mediane_kgco2e_kg DESC",
    "ingredients_points_chauds": "groupe, rang NULLS LAST",
    "top_produits": "groupe, rang",
    "reconciliation": "ecart_relatif DESC",
}

banner("06_export_csv")
con = duckdb.connect()
if ON_S3:
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""CREATE OR REPLACE SECRET s3x (TYPE s3,
        KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}', SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
        SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
        ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}', URL_STYLE 'path',
        REGION '{os.environ.get("AWS_DEFAULT_REGION", "us-east-1")}')""")

local_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "reports", "csv")
os.makedirs(local_dir, exist_ok=True)

for t in TABLES:
    src = f"read_parquet('{BASE_DUCK}/gold/{t}/*.parquet')"
    n = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    sql = f"SELECT * FROM {src} ORDER BY {ORDER[t]}"
    con.execute(f"COPY ({sql}) TO '{local_dir}/{t}.csv' (HEADER, DELIMITER ';')")
    if ON_S3:
        con.execute(f"COPY ({sql}) TO '{BASE_DUCK}/reports/csv/{t}.csv' (HEADER, DELIMITER ';')")
    print(f"{t}: {n} lignes -> reports/csv/{t}.csv")
