"""Ödev | Toplu ulaşım gece zinciri."""

import json
import os
from pathlib import Path
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, task

KOK = os.environ["LAB_KOK"]
PORTAL = Path(KOK, "oturumlar/09/toplu")
TOPLU = Asset("lake.silver.toplu_gece")

# Adım 1: Gece ve zamanlama
GECE = "{{ ds }}"

with DAG(
    dag_id="odev_toplu_gece",
    schedule="30 3 * * *",
    start_date=pendulum.datetime(
        2024, 2, 6, tz="Europe/Istanbul"
    ),
    end_date=pendulum.datetime(
        2024, 2, 12, 23, 59, tz="Europe/Istanbul"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "cwd": KOK,
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
    },
):

    @task
    def dosyalar(ds=None):
        """Gecenin listesindeki ulaşım türlerini döndürür."""
        liste = json.loads(
            (PORTAL / f"{ds}_liste.json").read_text(
                encoding="utf-8"
            )
        )
        return [d["tur"] for d in liste["dosyalar"]]

    @task.bash
    def dosya_indir(tur):
        """Bir ulaşım türünün dosyasını indirir."""
        return f"bash gece/toplu_indir.sh {GECE} {tur}"

    # Adım 2: Bronze, kalite ve silver görevleri

    bronze = BashOperator(
        task_id="bronze",
        bash_command=f"bash gece/duckdb.sh gece/toplu_bronze.sql {GECE}",
    )

    kalite = BashOperator(
        task_id="kalite",
        bash_command=f"bash gece/duckdb.sh gece/toplu_kalite.sql {GECE}",
        retries=0,
    )

    silver = BashOperator(
        task_id="silver",
        bash_command="dbt-core run --project-dir gece/dbt --select toplu_gece",
        outlets=[TOPLU],
    )

    # Adım 3: Dinamik görevler ve görev sırası

    indir = dosya_indir.expand(tur=dosyalar())

    indir >> bronze >> kalite >> silver


# Not:
#
# 1. 10 Şubat gecesinde dosya_indir görevinin karayolu örneği
#    kaç kez çalıştı? İlk deneme neden başarısız oldu ve
#    Airflow ne yaptı? Retry olmasaydı diğer görevler
#    hangi durumda kalırdı?
#    Cevap:
# Karayolu görevi iki kez çalıştı. İlk denemede portal
# 504 Gateway Timeout hatası döndürdü. Airflow görevi
# yeniden denedi ve ikinci denemede başarılı oldu.
# Retry olmasaydı indirme görevi failed, bronze, kalite
# ve silver görevleri upstream_failed durumunda kalırdı.
#
# 2. Schedule "30 1 * * *" olsaydı 6 Şubat gecesinin
#    çalıştırmasında {{ ds }} hangi tarihi verirdi?
#    Cevap:
# {{ ds }} 2024-02-05 tarihini verirdi.
# Dosya_indir 2024-02-05 tarihli dosyaları isterdi.
# Çünkü İstanbul saatiyle 01.30, UTC saatine göre
# önceki günün 22.30'una karşılık gelir.
#
# 3. Raporu kuran DAG'ın schedule satırını yazın.
#    Raporu neden bir saate bağlamadığınızı açıklayın.
#    Cevap:
# schedule=[TOPLU]
# Rapor belirli bir saatte değil, lake.silver.toplu_gece
# varlığı her güncellendiğinde yeniden oluşturulmalıdır.