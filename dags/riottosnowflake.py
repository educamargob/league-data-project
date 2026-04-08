from datetime import datetime, timedelta, timezone
from airflow.decorators import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.operators.python import get_current_context
import os
import gzip
import requests
import time
import json

RIOT_API_KEY = "RGAPI-03914606-e5d5-4711-bb81-72f6967632b8"
HEADERS = {"X-Riot-Token": RIOT_API_KEY}

PLATFORM = "br1"
REGION = "americas"

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

@dag(
    dag_id="riot_ingestion_refined",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    max_active_runs=3,
)
def riot_pipeline():

    def request_with_retry(url, max_retries=5):
        for attempt in range(max_retries):
            res = requests.get(url, headers=HEADERS)

            if res.status_code == 200:
                return res

            elif res.status_code == 429:
                retry_after = int(res.headers.get("Retry-After", 1))
                wait = retry_after + (attempt * 2)
                print(f"429 → aguardando {wait}s")
                time.sleep(wait)

            elif res.status_code >= 500:
                wait = 2 ** attempt
                print(f"Erro {res.status_code} → retry em {wait}s")
                time.sleep(wait)

            else:
                raise Exception(f"Erro Riot API: {res.status_code} - {res.text}")

        raise Exception("Falha após retries")

    @task
    def get_seed_players():
        url = f"https://{PLATFORM}.api.riotgames.com/lol/league/v4/challengerleagues/by-queue/RANKED_SOLO_5x5"
        res = request_with_retry(url)
        data = res.json()

        if "entries" not in data:
            raise Exception(f"Resposta inválida: {data}")

        return [p["puuid"] for p in data["entries"] if "puuid" in p]


    @task
    def get_match_ids(puuids):
        context = get_current_context()

        start_dt = context["data_interval_start"]
        end_dt = start_dt + timedelta(days=1) - timedelta(microseconds=1)

        start_ts = int(start_dt.timestamp())
        end_ts = int(end_dt.timestamp())

        print(f"Intervalo: {start_dt} → {end_dt}")

        match_ids = set()

        for puuid in puuids:
            start = 0
            count = 100

            while True:
                url = (
                    f"https://{REGION}.api.riotgames.com/lol/match/v5/matches/by-puuid/{puuid}/ids"
                    f"?startTime={start_ts}&endTime={end_ts}&start={start}&count={count}"
                )

                res = request_with_retry(url)
                data = res.json()

                if not data:
                    break

                match_ids.update(data)

                if len(data) < count:
                    break

                start += count
                time.sleep(0.12)

        print(f"Total match_ids: {len(match_ids)}")
        return list(match_ids)
    
    @task
    def filter_existing(match_ids):
        hook = SnowflakeHook(snowflake_conn_id='snowflake')

        ids_str = ",".join([f"'{m}'" for m in match_ids])

        query = f"""
            SELECT match_id
            FROM raw_matches
            WHERE match_id IN ({ids_str})
        """

        existing = set(row[0] for row in hook.get_records(query))

        return [m for m in match_ids if m not in existing]
    
    @task
    def fetch_to_stage_and_copy(match_ids):
        context = get_current_context()

        start_dt = context["data_interval_start"]

        date_str = start_dt.strftime("%Y-%m-%d")

        hook = SnowflakeHook(snowflake_conn_id='snowflake')

        file_path = f"/tmp/matches_{date_str}.json.gz"

        total = 0

        # =========================
        # 1. GERAR ARQUIVO (NDJSON GZIP)
        # =========================
        with gzip.open(file_path, "wt", encoding="utf-8") as f:

            for m in match_ids:
                url = f"https://{REGION}.api.riotgames.com/lol/match/v5/matches/{m}"
                res = request_with_retry(url)

                data = res.json()

                record = {
                    "match_id": data["metadata"]["matchId"],
                    "ingestion_ts": datetime.now(timezone.utc).isoformat(),
                    "data": data
                }

                f.write(json.dumps(record) + "\n")

                total += 1

                if total % 100 == 0:
                    print(f"Fetched: {total}")

                time.sleep(0.12)

        print(f"Arquivo gerado: {file_path} ({total} registros)")

        # =========================
        # 2. UPLOAD PARA STAGE
        # =========================
        stage_path = f"@riot_stage/{date_str}/"

        hook.run(f"""
            PUT file://{file_path} {stage_path}
            AUTO_COMPRESS=FALSE
            OVERWRITE=TRUE
        """)

        print("Upload concluído")

        # =========================
        # 3. COPY INTO (BULK LOAD)
        # =========================
        hook.run(f"""
            COPY INTO raw_matches (match_id, ingestion_ts, raw_json)
            FROM (
                SELECT
                    $1:match_id::STRING,
                    $1:ingestion_ts::TIMESTAMP,
                    $1:data
                FROM {stage_path}
            )
            FILE_FORMAT = (TYPE = 'JSON')
            ON_ERROR = 'CONTINUE'
        """)

        print("COPY INTO concluído")

        # =========================
        # 4. LIMPEZA
        # =========================
        os.remove(file_path)

        print("Arquivo local removido")

        return total



    @task
    def update_control(_):
        hook = SnowflakeHook(snowflake_conn_id='snowflake')

        with hook.get_conn() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT MAX(raw_json:info.gameCreation::NUMBER)
                    FROM raw_matches
                """)
                row = cur.fetchone()

                if row is None or row[0] is None:
                    raise Exception("Sem dados para atualizar control")

                max_ts = int(row[0])

                cur.execute("""
                    MERGE INTO ingestion_control t
                    USING (SELECT 'riot' AS pipeline, %s AS ts) s
                    ON t.pipeline = s.pipeline
                    WHEN MATCHED THEN UPDATE SET last_game_creation = s.ts
                    WHEN NOT MATCHED THEN INSERT (pipeline, last_game_creation)
                    VALUES (s.pipeline, s.ts)
                """, (max_ts,))

    puuids = get_seed_players()
    match_ids = get_match_ids(puuids)
    filtered_ids = filter_existing(match_ids)
    loaded = fetch_to_stage_and_copy(filtered_ids)
    update_control(loaded)

dag = riot_pipeline()