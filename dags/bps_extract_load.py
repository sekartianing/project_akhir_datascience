
import json
import itertools
from datetime import datetime

import pandas as pd
import requests
from sqlalchemy import text
from airflow.sdk import dag, task, TaskGroup, Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

TABEL = {
    "aps": 2211,   # Angka Partisipasi Sekolah
    "apm": 304,    # Angka Partisipasi Murni
    "apk": 303,    # Angka Partisipasi Kasar
}
TAHUN = 125  # kode BPS untuk 2025 (tahun - 1900)

# urutan kolom hasil pivot
URUTAN_KOLOM = {
    "aps": ["7_12", "13_15", "16_18", "19_23"],
    "apm": ["sd", "smp", "sma"],
    "apk": ["sd", "smp", "sma"],
}


def get_engine():
    return PostgresHook(postgres_conn_id="pg_project").get_sqlalchemy_engine()


@dag(
    dag_id="bps_extract_load",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["bps", "etl"],
)
def bps_etl():

    @task
    def buat_tabel():
        PostgresHook(postgres_conn_id="pg_project").run("""
            CREATE TABLE IF NOT EXISTS raw_bps (
                nama TEXT,
                var_id INT,
                diambil_pada TIMESTAMP,
                payload JSONB
            )
        """)

    # ---------------- EXTRACT ----------------
    @task
    def extract(nama: str, var_id: int):
        key = Variable.get("bps_api_key").strip()
        url = (
            "https://webapi.bps.go.id/v1/api/list/model/data/"
            f"lang/ind/domain/0000/var/{var_id}/th/{TAHUN}/key/{key}"
        )
        resp = requests.get(url, timeout=60)
        if resp.status_code != 200:
            raise ValueError(f"HTTP {resp.status_code}: {resp.text[:500]}")
        data = resp.json()
        if data.get("status") != "OK":
            raise ValueError(f"API BPS untuk {nama} tidak OK: {data.get('message')}")

        hook = PostgresHook(postgres_conn_id="pg_project")
        hook.run("DELETE FROM raw_bps WHERE nama = %s", parameters=(nama,))
        hook.run(
            "INSERT INTO raw_bps (nama, var_id, diambil_pada, payload) "
            "VALUES (%s, %s, %s, %s)",
            parameters=(nama, var_id, datetime.now(), json.dumps(data)),
        )

    # ---------------- TRANSFORM ----------------
    @task
    def transform(nama: str):
        engine = get_engine()
        with engine.connect() as conn:
            payload = conn.execute(
                text("SELECT payload FROM raw_bps WHERE nama = :n"), {"n": nama}
            ).scalar()
        d = payload if isinstance(payload, dict) else json.loads(payload)

        # 1. bongkar JSON jadi tabel
        var_id = d["var"][0]["val"]
        turvar = d.get("turvar") or [{"val": 0, "label": None}]
        turtahun = d.get("turtahun") or [{"val": 0, "label": None}]
        baris = []

        for v, t, th, tt in itertools.product(
            d["vervar"], turvar, d["tahun"], turtahun
        ):
            kunci = f'{v["val"]}{var_id}{t["val"]}{th["val"]}{tt["val"]}'
            if kunci in d["datacontent"]:
                baris.append({
                    "provinsi": v["label"],
                    "kategori": t["label"],
                    "tahun": th["label"],
                    "nilai": d["datacontent"][kunci],
                })

        df = pd.DataFrame(
            baris,
            columns=["provinsi", "kategori", "tahun", "nilai"]
        )

        # ---------------- DATA ASSESSMENT ----------------
        print(f"\n========== DATA ASSESSMENT: {nama.upper()} ==========")

        # 1. Ukuran data
        print("\n1. Ukuran Data:")
        print(f"Jumlah baris: {df.shape[0]}")
        print(f"Jumlah kolom: {df.shape[1]}")

        # 2. Informasi tipe data
        print("\n2. Informasi Tipe Data:")
        df.info()

        # 3. Missing values
        print("\n3. Jumlah Missing Values:")
        print(df.isnull().sum())

        # 4. Data duplikat
        print("\n4. Jumlah Data Duplikat:")
        print(df.duplicated().sum())

        # 5. Jumlah nilai unik
        print("\n5. Jumlah Nilai Unik:")
        print(df.nunique())

        # 6. Statistik deskriptif
        print("\n6. Statistik Deskriptif:")
        print(df.describe(include="all"))

        # 7. Pemeriksaan nilai numerik
        nilai_numerik = pd.to_numeric(df["nilai"], errors="coerce")
        invalid_numerik = df["nilai"].notna() & nilai_numerik.isna()

        print("\n7. Nilai yang Tidak Valid secara Numerik:")
        print(invalid_numerik.sum())

        print(f"\n========== END ASSESSMENT: {nama.upper()} ==========")

        # ---------------- CLEANING ----------------

        # 1. Menghapus data duplikat
        df = df.drop_duplicates()

        # 2. Membersihkan nama provinsi
        df["provinsi"] = df["provinsi"].str.strip().str.upper()

        # 3. Mengubah nilai dan tahun menjadi numerik
        df["nilai"] = pd.to_numeric(df["nilai"], errors="coerce")
        df["tahun"] = pd.to_numeric(df["tahun"], errors="coerce")

        # 4. Menghapus data kosong
        df = df.dropna(subset=["provinsi", "kategori", "tahun", "nilai"])

        # 5. Mengubah tahun menjadi integer
        df["tahun"] = df["tahun"].astype(int)

        # 6. Menghapus agregat nasional
        df = df[df["provinsi"] != "INDONESIA"]

        # 3. rapikan label kategori (SM -> SMA)
        df["kategori"] = (
            df["kategori"].str.split("/").str[0].str.strip().str.lower()
            .str.replace("-", "_", regex=False)
            .replace({"sm": "sma"})
        )

        # 4. pivot: satu baris per provinsi, kolom diurutkan manual
        wide = df.pivot_table(
            index=["provinsi", "tahun"],
            columns="kategori",
            values="nilai",
            aggfunc="first",
        )
        wide = wide[URUTAN_KOLOM[nama]]
        wide.columns = [f"{nama}_{c}" for c in wide.columns]
        wide = wide.reset_index().sort_values("provinsi")

        # 5. simpan ke tabel staging (agar bisa di-JOIN lewat SQL)
        wide.to_sql(f"stg_{nama}", engine, if_exists="replace", index=False)
        return nama

    @task
    def transform_join(aps: str, apm: str, apk: str):
        # INNER JOIN ketiga tabel yang sudah bersih dan di-pivot (SQL)
        hook = PostgresHook(postgres_conn_id="pg_project")
        hook.run("DROP TABLE IF EXISTS stg_final")
        hook.run("""
            CREATE TABLE stg_final AS
            SELECT a.provinsi, a.tahun,
                   a.aps_7_12, a.aps_13_15, a.aps_16_18, a.aps_19_23,
                   m.apm_sd, m.apm_smp, m.apm_sma,
                   k.apk_sd, k.apk_smp, k.apk_sma
            FROM stg_aps a
            INNER JOIN stg_apm m
              ON a.provinsi = m.provinsi AND a.tahun = m.tahun
            INNER JOIN stg_apk k
              ON a.provinsi = k.provinsi AND a.tahun = k.tahun
            ORDER BY a.provinsi
        """)
        jumlah = hook.get_first("SELECT COUNT(*) FROM stg_final")[0]
        if jumlah == 0:
            raise ValueError("Hasil join kosong, cek kolom kunci")

    # ---------------- LOAD ----------------
    @task
    def load_clean(nama: str):
        hook = PostgresHook(postgres_conn_id="pg_project")
        hook.run(f"DROP TABLE IF EXISTS clean_{nama}")
        hook.run(f"ALTER TABLE stg_{nama} RENAME TO clean_{nama}")

    @task
    def load_final():
        hook = PostgresHook(postgres_conn_id="pg_project")
        hook.run("DROP TABLE IF EXISTS final_dataset")
        hook.run("ALTER TABLE stg_final RENAME TO final_dataset")

    # ---------------- URUTAN ----------------
    siap = buat_tabel()

    with TaskGroup(group_id="Extract") as g_extract:
        for n, v in TABEL.items():
            extract.override(task_id=f"extract_{n}")(n, v)

    with TaskGroup(group_id="Transform") as g_transform:
        hasil = {n: transform.override(task_id=f"transform_{n}")(n) for n in TABEL}
        transform_join(hasil["aps"], hasil["apm"], hasil["apk"])

    with TaskGroup(group_id="Load") as g_load:
        for n in TABEL:
            load_clean.override(task_id=f"load_clean_{n}")(n)
        load_final()

    siap >> g_extract >> g_transform >> g_load


bps_etl()
