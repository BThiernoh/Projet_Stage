import glob
import logging
import os
import shutil
from datetime import datetime, timedelta

import pandas as pd
from airflow.sdk import dag, task   # Airflow 3 : namespace airflow.sdk
try:
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:
    from airflow.exceptions import AirflowFailException
from airflow.providers.mysql.hooks.mysql import MySqlHook
from sqlalchemy import text

logger = logging.getLogger(__name__)

# --- Dossiers (vus depuis le conteneur Docker) -------------------------------
DONNEE = "/opt/airflow/donnee"          # tes données brutes (dossier « donnees »)
TMP = f"{DONNEE}/tmp_nettoyage"         # fichiers intermédiaires
DWH = "/opt/airflow/sortie/dwh/cdr"     # couche DWH : dwh/cdr/date=AAAA-MM-JJ/
OUTPUT = "/opt/airflow/output"          # couches output/crm/ et output/dtm/
MYSQL_CONN_ID = "mariadb_conn"

TABLE_DWH = "dwh_cdr"
TABLE_CRM = "crm_abonnes"
TABLE_DTM = "dtm_zone_heure"
EMAIL = "thiernoh.univ@gmail.com"       # E-mail qui reçoit l'alerte


def obtenir_engine():
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    return hook.get_sqlalchemy_engine()


def remplacer_donnees_table(engine, table, df):
    # Remplace les données d'une table sans supprimer la table elle-même
    with engine.begin() as connexion:
        connexion.execute(text(f"DELETE FROM `{table}`"))

        if not df.empty:
            df.to_sql(
                name=table,
                con=connexion,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=1000,
            )
def ajouter_jour_table(engine, table, df, ds):
    with engine.begin() as connexion:
        connexion.execute(text(f"DELETE FROM `{table}` WHERE `date` = :ds"), {"ds": ds})
        if not df.empty:
            df.to_sql(name=table, con=connexion, if_exists="append",
                      index=False, method="multi", chunksize=1000)
@dag(
    schedule="@daily",
    start_date=datetime(2026, 9, 1),    # 1er jour
    end_date=datetime(2026, 9, 30),     # dernier jour
    catchup=True,                       # crée un run pour chaque jour passé
    max_active_runs=1,                  # un jour à la fois
    default_args={
        "email": [EMAIL],
        "email_on_failure": True,            # mail ssi les 3 essais échouent
        "email_on_retry": False,             # pas de mail à chaque nouvel essai
        "retries": 2,                        # 2 nouveaux essais après le 1er échec
        "retry_delay": timedelta(minutes=2), # attente entre deux essais
    },
    tags=["cdr", "nettoyage"],
)
def nettoyage_sql():

    # ------------------------------------------------------------------
    # 1. Récupérer le dossier du jour : donnees/date=AAAA-MM-JJ/*.parquet
    # ------------------------------------------------------------------
    @task
    def recuperer(ds=None) -> str:
        fichiers = sorted(glob.glob(f"{DONNEE}/date={ds}/*.parquet"))
        if not fichiers:
            raise FileNotFoundError(f"Aucun parquet dans {DONNEE}/date={ds}/")

        df = pd.concat((pd.read_parquet(f) for f in fichiers), ignore_index=True)

        chemin = f"{TMP}/{ds}/cdr.parquet"
        os.makedirs(os.path.dirname(chemin), exist_ok=True)
        df.to_parquet(chemin, index=False)
        logger.info("%d fichier(s), %d lignes pour le %s", len(fichiers), len(df), ds)
        return chemin

    # ------------------------------------------------------------------
    # 2. Doublons
    # ------------------------------------------------------------------
    @task
    def doublons(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Doublons : taille initiale %s", df_cdr.shape)

        logger.info("Doublons : %d ligne(s) en double", df_cdr.duplicated().sum())
        logger.debug("Aperçu :\n%s", df_cdr[df_cdr.duplicated()].head(20))

        df_nettoye = df_cdr.drop_duplicates()
        logger.info("Doublons : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_doublons.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 3. Horodatage du 1er janvier 1970
    # ------------------------------------------------------------------
    @task
    def horodatage(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Horodatage : taille initiale %s", df_cdr.shape)

        cdr_1970 = df_cdr[df_cdr["horodatage"].astype(str).str.startswith("1970-01-01")]
        logger.info("Horodatage : %d ligne(s) au 1er janvier 1970", len(cdr_1970))
        logger.debug("Aperçu :\n%s", cdr_1970.head(20))

        df_nettoye = df_cdr[
            ~df_cdr["horodatage"].astype(str).str.startswith("1970-01-01")
        ].copy()
        logger.info("Horodatage : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_horodatage.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 4. Orphelins (id_abonne absent de abonnes.csv)
    # ------------------------------------------------------------------
    @task
    def orphelins(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        df_ab = pd.read_csv(f"{DONNEE}/abonnes.csv")

        logger.info("Orphelins : taille initiale %s", df_cdr.shape)

        orphelins_df = df_cdr[
            df_cdr["id_abonne"].notna()
            & ~df_cdr["id_abonne"].isin(df_ab["id_abonne"])
        ]
        logger.info("Orphelins : %d ligne(s) CDR orpheline(s)", len(orphelins_df))
        logger.debug("Aperçu :\n%s", orphelins_df.head(20))

        df_nettoye = df_cdr.drop(orphelins_df.index)
        logger.info("Orphelins : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_orphelins.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 5. Cellules vides (id_cellule manquant)
    # ------------------------------------------------------------------
    @task
    def cellules_vides(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Cellules vides : taille initiale %s", df_cdr.shape)

        nb_nan = df_cdr["id_cellule"].isna().sum()
        logger.info("Cellules vides : %d id_cellule manquant(s)", nb_nan)

        df_nettoye = df_cdr.dropna(subset=["id_cellule"])
        logger.info("Cellules vides : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_cellules.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 6. Appels longs (voix > 24 h)
    # ------------------------------------------------------------------
    @task
    def appels_longs(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Appels longs : taille initiale %s", df_cdr.shape)

        appels = df_cdr[
            (df_cdr["type_service"].str.lower() == "voix")
            & (df_cdr["duree_sec"] > 86400)
        ]
        logger.info("Appels longs : %d appel(s) vocal(aux) de plus de 24 h", len(appels))

        df_nettoye = df_cdr.drop(appels.index)
        logger.info("Appels longs : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_appels.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # 7. Volumes négatifs
    # ------------------------------------------------------------------
    @task
    def volumes_negatifs(chemin: str) -> str:
        df_cdr = pd.read_parquet(chemin)
        logger.info("Volumes : taille initiale %s", df_cdr.shape)

        references = (
            df_cdr[df_cdr["volume_mo"] > 0]
            .groupby("volume_mo")["cout_gnf"]
            .median()
        )

        negatifs = df_cdr[df_cdr["volume_mo"] < 0].copy()
        negatifs["mediane"] = negatifs["volume_mo"].abs().map(references)

        coherents = negatifs[negatifs["cout_gnf"] == negatifs["mediane"]]
        non_fiables = negatifs[
            (negatifs["cout_gnf"] != negatifs["mediane"])
            | (negatifs["mediane"].isna())
        ]

        df_nettoye = df_cdr.drop(index=non_fiables.index).copy()
        df_nettoye.loc[coherents.index, "volume_mo"] = (
            df_nettoye.loc[coherents.index, "volume_mo"].abs()
        )

        logger.info("Volumes : %d négatif(s) détecté(s)", len(negatifs))
        logger.info("Volumes : %d corrigé(s)", len(coherents))
        logger.warning("Volumes : %d ligne(s) non fiable(s) supprimée(s)", len(non_fiables))
        logger.info("Volumes : taille après nettoyage %s", df_nettoye.shape)

        sortie = chemin.replace(".parquet", "_volumes.parquet")
        df_nettoye.reset_index(drop=True).to_parquet(sortie, index=False)
        return sortie

    # ------------------------------------------------------------------
    # Contrôle qualité : on bloque tout si le fichier nettoyé est mauvais
    # ------------------------------------------------------------------
    @task
    def controle_qualite(chemin: str) -> str:
        df = pd.read_parquet(chemin)
        avant = pd.read_parquet(f"{os.path.dirname(chemin)}/cdr.parquet")
        abonnes = pd.read_csv(f"{DONNEE}/abonnes.csv")

        colonnes_attendues = [
            "id_cdr", "id_abonne", "horodatage", "type_service",
            "direction", "duree_sec", "volume_mo", "id_cellule",
            "id_correspondant", "statut", "cout_gnf", "heure",
        ]
        manquantes = [c for c in colonnes_attendues if c not in df.columns]
        if manquantes:
            raise AirflowFailException(f"Contrôle qualité : colonnes manquantes {manquantes}")

        anomalies = {
            "fichier vide": int(len(df) == 0),
            "plus de lignes qu'avant le nettoyage": int(len(df) > len(avant)),
            "doublons": df.duplicated().sum(),
            "horodatages 1970": df["horodatage"].astype(str).str.startswith("1970-01-01").sum(),
            "orphelins": (df["id_abonne"].notna() & ~df["id_abonne"].isin(abonnes["id_abonne"])).sum(),
            "id_cellule vides": df["id_cellule"].isna().sum(),
            "appels voix > 24 h": ((df["type_service"].str.lower() == "voix") & (df["duree_sec"] > 86400)).sum(),
            "volumes négatifs": (df["volume_mo"] < 0).sum(),
            "coûts négatifs": (df["cout_gnf"] < 0).sum(),
            "durées négatives": (df["duree_sec"] < 0).sum(),
            "statut inconnu": (~df["statut"].isin(["ok", "echec"])).sum(),
            "type_service inconnu": (~df["type_service"].isin(["voix", "sms", "data"])).sum(),
        }
        erreurs = {nom: int(n) for nom, n in anomalies.items() if n > 0}
        if erreurs:
            raise AirflowFailException(f"Contrôle qualité échoué : {erreurs}")

        logger.info("Contrôle qualité OK : %d lignes (avant nettoyage : %d)", len(df), len(avant))
        return chemin

    # ------------------------------------------------------------------
    # 8. Écriture dans le DWH : sortie/dwh/cdr/date=AAAA-MM-JJ/ + SQL
    # ------------------------------------------------------------------
    @task
    def ecrire_dwh(chemin: str, ds=None) -> str:
        df = pd.read_parquet(chemin)
        if "date" not in df.columns:
            df["date"] = ds

        engine = obtenir_engine()
        ajouter_jour_table(engine, TABLE_DWH, df, ds)   # supprime le jour ds puis réinsère
        logger.info("DWH : %d lignes écrites dans la table %s", len(df), TABLE_DWH)

        shutil.rmtree(f"{TMP}/{ds}", ignore_errors=True)
        return ds

    # ------------------------------------------------------------------
    # 9. Mise à jour du CRM (une ligne par abonné -> Parquet + SQL)
    # ------------------------------------------------------------------
    @task
    def maj_crm(jour: str) -> str:
        engine = obtenir_engine()
        cdr = pd.read_sql_query(f"SELECT * FROM `{TABLE_DWH}`", engine)

        cdr["echec"] = (cdr["statut"] != "ok").astype(int)
        cdr["is_appel"] = (cdr["type_service"] == "voix").astype(int)
        cdr["min_voix"] = cdr["duree_sec"].where(cdr["type_service"] == "voix", 0) / 60
        cdr["mo_data"] = cdr["volume_mo"].where(cdr["type_service"] == "data", 0)

        crm = (
            cdr.groupby("id_abonne")
            .agg(
                nb_appels=("is_appel", "sum"),
                minutes_voix=("min_voix", "sum"),
                volume_data_mo=("mo_data", "sum"),
                cout_total=("cout_gnf", "sum"),
                jours_actifs=("date", "nunique"),
                taux_echec=("echec", "mean"),
            )
            .round(2)
            .reset_index()
        )

        remplacer_donnees_table(engine, TABLE_CRM, crm)
        logger.info(
            "CRM : %s, id_abonne unique : %s, écrit dans %s",
            crm.shape,
            crm["id_abonne"].is_unique,
            TABLE_CRM,
        )
        return jour

    # ------------------------------------------------------------------
    # 10. Mise à jour du DTM (zone / date / heure -> Parquet + SQL)
    # ------------------------------------------------------------------
    @task
    def maj_dtm(jour: str) -> str:
        engine = obtenir_engine()
        cdr = pd.read_sql_query(f"SELECT * FROM `{TABLE_DWH}`", engine)
        cellules = pd.read_csv(f"{DONNEE}/cellules.csv")

        cdr = cdr.merge(cellules[["id_cellule", "zone"]], on="id_cellule", how="left")
        cdr["echec"] = (cdr["statut"] != "ok").astype(int)

        trafic = (
            cdr.pivot_table(
                index=["zone", "date", "heure"],
                columns="type_service",
                values="id_cdr",
                aggfunc="count",
                fill_value=0,
            )
            .add_prefix("nb_")
            .reset_index()
        )

        echec = (
            cdr.groupby(["zone", "date", "heure"])["echec"]
            .mean()
            .round(4)
            .rename("taux_echec")
            .reset_index()
        )

        dtm = trafic.merge(echec, on=["zone", "date", "heure"])

        remplacer_donnees_table(engine, TABLE_DTM, dtm)
        logger.info(
            "DTM : %s, sans doublon : %s, écrit dans %s",
            dtm.shape,
            dtm.duplicated(["zone", "date", "heure"]).sum() == 0,
            TABLE_DTM,
        )
        logger.info("Zones manquantes : %d", cdr["zone"].isna().sum())
        return jour

    # ------------------------------------------------------------------
    # Contrôle des sorties : tables SQL CRM et DTM vs DWH
    # ------------------------------------------------------------------
    @task
    def controle_sorties(crm_jour: str, dtm_jour: str) -> None:
        engine = obtenir_engine()
        crm = pd.read_sql_query(f"SELECT * FROM `{TABLE_CRM}`", engine)
        dtm = pd.read_sql_query(f"SELECT * FROM `{TABLE_DTM}`", engine)
        dwh = pd.read_sql_query(f"SELECT id_cdr, type_service FROM `{TABLE_DWH}`", engine)

        colonnes_nb = [c for c in dtm.columns if c.startswith("nb_")]
        anomalies = {
            "CRM : id_abonne en double": crm["id_abonne"].duplicated().sum(),
            "CRM : id_abonne vide": crm["id_abonne"].isna().sum(),
            "CRM : taux_echec hors [0, 1]": (~crm["taux_echec"].between(0, 1)).sum(),
            "CRM : nb_appels ≠ appels voix du DWH": int(
                crm["nb_appels"].sum() != (dwh["type_service"] == "voix").sum()
            ),
            "DTM : zones manquantes": dtm["zone"].isna().sum(),
            "DTM : lignes (zone, date, heure) en double": dtm.duplicated(["zone", "date", "heure"]).sum(),
            "DTM : taux_echec hors [0, 1]": (~dtm["taux_echec"].between(0, 1)).sum(),
            "DTM : total des nb_* ≠ lignes du DWH": int(dtm[colonnes_nb].sum().sum() != len(dwh)),
        }
        erreurs = {nom: int(n) for nom, n in anomalies.items() if n > 0}
        if erreurs:
            raise AirflowFailException(f"Contrôle des sorties échoué : {erreurs}")

        logger.info("Contrôle des sorties OK : %s %s, %s %s", TABLE_CRM, crm.shape, TABLE_DTM, dtm.shape)

    # --- Ordre des tâches ---------------------------------------------------
    nettoye = volumes_negatifs(
        appels_longs(
            cellules_vides(
                orphelins(
                    horodatage(
                        doublons(
                            recuperer()
                        )
                    )
                )
            )
        )
    )

    verifie = controle_qualite(nettoye)
    jour = ecrire_dwh(verifie)
    crm_ok = maj_crm(jour)
    dtm_ok = maj_dtm(jour)
    controle_sorties(crm_ok, dtm_ok)


nettoyage_sql()