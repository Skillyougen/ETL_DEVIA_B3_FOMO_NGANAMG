import csv
import io
from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

PAYS = ["FR", "DE", "GB", "ES", "IT", "BE"]

Requete = """
CREATE TABLE IF NOT EXISTS dim_mesure (id_mesure INT PRIMARY KEY, nom TEXT NOT NULL);
INSERT INTO dim_mesure VALUES (1, 'packet_size') ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_pays (code_pays CHAR(2) PRIMARY KEY);
INSERT INTO dim_pays VALUES ('FR'), ('DE'), ('GB'), ('ES'), ('IT'), ('BE') ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS fait_packet (
    id SERIAL PRIMARY KEY,
    code_pays CHAR(2) REFERENCES dim_pays,
    id_mesure INT REFERENCES dim_mesure,
    valeur BIGINT NOT NULL,
    date_chargement TIMESTAMP DEFAULT now()
);
"""


@dag(schedule=None, start_date=datetime(2024, 1, 1), catchup=False)
def dagetl():

    @task
    def extract():
        return HttpHook(method="GET", http_conn_id="http_source").run("data.csv").text

    @task
    def transform(contenu):
        totaux = {}
        for ligne in csv.DictReader(io.StringIO(contenu)):
            # les pays hors dimension (ex: US) sont ignorés
            if ligne["country"] in PAYS:
                totaux[ligne["country"]] = totaux.get(ligne["country"], 0) + int(ligne["packet_size"])
        return totaux

    @task
    def load(totaux):
        hook = PostgresHook(postgres_conn_id="dw")
        hook.run(Requete)
        hook.insert_rows(
            "fait_packet",
            [(pays, 1, valeur) for pays, valeur in totaux.items()],
            target_fields=["code_pays", "id_mesure", "valeur"],
        )

    load(transform(extract()))


dagetl()