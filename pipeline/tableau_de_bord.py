"""Tableau de bord Streamlit : le direct (lu dans Redis) et l'historique (PostgreSQL)."""

import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import psycopg
import pydeck as pdk
import redis
import streamlit as st
from redis.backoff import NoBackoff
from redis.retry import Retry

from pipeline.config import REDIS_HOTE
from pipeline.indicateurs import CLASSEMENT, POSITIONS, RESUME

PARIS = ZoneInfo("Europe/Paris")
BLEU, ORANGE = "#257de0", "#f47230"
AEROPORTS = {"LFPG": "Paris-Charles-de-Gaulle", "LFQQ": "Lille"}
# Codes OACI les plus fréquents dans nos données. Les autres s'affichent tels quels.
COMPAGNIES = {
    "AFR": "Air France", "BAW": "British Airways", "BEL": "Brussels Airlines",
    "FPO": "ASL Airlines France", "TAY": "ASL Airlines Belgium",
    "DAH": "Air Algérie", "DAL": "Delta", "DLH": "Lufthansa", "EJU": "easyJet Europe",
    "EZS": "easyJet Switzerland", "EZY": "easyJet", "FDX": "FedEx", "HOP": "HOP!",
    "IBE": "Iberia", "ITY": "ITA Airways", "KLM": "KLM", "RAM": "Royal Air Maroc",
    "RYR": "Ryanair", "SAS": "SAS", "SWR": "Swiss", "THY": "Turkish Airlines",
    "TVF": "Transavia France", "UAL": "United", "VLG": "Vueling", "VOE": "Volotea",
    "TRA": "Transavia", "RJA": "Royal Jordanian", "RUK": "Ryanair UK",
}

PROVENANCES = {
    "DAAG": "Alger", "DAOO": "Oran", "EDDB": "Berlin", "EDDF": "Francfort", "EDDM": "Munich",
    "EGLL": "Londres-Heathrow", "EHAM": "Amsterdam", "GCTS": "Tenerife-Sud",
    "GMMN": "Casablanca", "GOBD": "Dakar", "LKPR": "Prague", "LPPR": "Porto",
    "LEBL": "Barcelone", "LEMD": "Madrid", "LFBD": "Bordeaux", "LFBO": "Toulouse",
    "LFKB": "Bastia", "LFKJ": "Ajaccio", "LFLL": "Lyon", "LFML": "Marseille",
    "LFMN": "Nice", "LFMT": "Montpellier", "LFRS": "Nantes", "LIMC": "Milan-Malpensa",
    "LIML": "Milan-Linate", "LIRF": "Rome-Fiumicino", "LPPT": "Lisbonne",
    "LSGG": "Genève", "LTFM": "Istanbul",
}

JOURS_SEMAINE = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]


def nombre(valeur: float) -> str:
    """1234.5 -> '1 234' (espace insécable entre les milliers)."""
    return f"{valeur:,.0f}".replace(",", " ")


def nom_compagnie(code: str) -> str:
    return COMPAGNIES.get(code, code)


def barres(donnees: pd.DataFrame, categorie: str, valeur: str) -> alt.LayerChart:
    """Barres horizontales triées, avec la valeur au bout de chaque barre."""
    base = alt.Chart(donnees).encode(
        # 15 % de marge à droite pour que l'étiquette ne soit pas coupée.
        x=alt.X(
            f"{valeur}:Q", axis=None, scale=alt.Scale(domainMax=donnees[valeur].max() * 1.15)
        ),
        y=alt.Y(f"{categorie}:N", sort=None, title=None, axis=alt.Axis(labelLimit=180)),
        tooltip=[categorie, valeur],
    )
    return (
        base.mark_bar(color=BLEU, size=16, cornerRadiusEnd=4)
        + base.mark_text(align="left", dx=5, color="gray").encode(text=f"{valeur}:Q")
    ).properties(height=30 * len(donnees))


# --- Vue 1 : le direct, lu dans Redis -------------------------------------------------


@st.fragment(run_every="30s")
def actualiser_direct() -> None:
    # L'erreur est traitée ici : Streamlit ne la laisse pas sortir d'un fragment.
    try:
        afficher_direct()
    except redis.RedisError as erreur:
        st.error(f"Redis ne répond pas : {erreur}")


def afficher_direct() -> None:
    # Sans nouvel essai : si Redis est coupé, l'erreur s'affiche tout de suite et la page
    # réessaie d'elle-même 30 secondes plus tard.
    cache = redis.Redis(
        host=REDIS_HOTE,
        decode_responses=True,
        socket_connect_timeout=2,
        retry=Retry(NoBackoff(), 0),
    )
    # Une seule transaction : les trois lectures décrivent le même instant.
    with cache.pipeline(transaction=True) as lecture:
        lecture.hgetall(RESUME)
        lecture.hvals(POSITIONS)
        lecture.zrange(CLASSEMENT, 0, 9, desc=True, withscores=True)
        resume, positions, classement = lecture.execute()
    if not resume:
        st.info("Aucune position reçue pour l'instant. La page se met à jour toute seule.")
        return

    derniere = datetime.fromisoformat(resume["derniere_position"])
    st.caption(
        f"Dernière position reçue le {derniere.astimezone(PARIS):%d/%m/%Y à %H:%M} "
        "(heure de Paris). Avions vus dans les 10 minutes précédentes."
    )
    if datetime.now(timezone.utc) - derniere > timedelta(minutes=15):
        st.warning(
            "Ces données ont plus de 15 minutes. C'est normal en mode simulation ; "
            "sinon, le producteur est peut-être arrêté."
        )

    tuiles = st.columns(4)
    tuiles[0].metric("Avions en vol", resume["avions_en_vol"])
    tuiles[1].metric("Avions au sol", resume["avions_au_sol"])
    tuiles[2].metric("Altitude moyenne en vol", f"{nombre(float(resume['altitude_moyenne_m']))} m")
    tuiles[3].metric("Vitesse maximale", f"{nombre(float(resume['vitesse_max_ms']) * 3.6)} km/h")

    avions = pd.DataFrame(json.loads(position) for position in positions)
    avions["compagnie"] = avions["indicatif"].str[:3].map(nom_compagnie)
    avions["etat"] = avions["au_sol"].map({True: "au sol", False: "en vol"})
    avions["vitesse_kmh"] = (avions["vitesse_ms"] * 3.6).round()

    choix = st.multiselect(
        "Filtrer la carte et la liste par compagnie",
        sorted(avions["compagnie"].unique()),
        placeholder="Toutes les compagnies",
        key="filtre_compagnies",
    )
    if choix:
        avions = avions[avions["compagnie"].isin(choix)]
        st.caption(f"{len(avions)} avions affichés sur {len(positions)}.")

    gauche, droite = st.columns([3, 2], gap="large")
    with gauche:
        st.subheader("Où sont les avions ?")
        st.markdown(
            f'<span style="color:{BLEU}">●</span> en vol &nbsp; '
            f'<span style="color:{ORANGE}">●</span> au sol',
            unsafe_allow_html=True,
        )
        afficher_carte(avions)
    with droite:
        st.subheader("Compagnies les plus présentes")
        st.caption("Nombre d'avions différents vus sur 24 heures")
        compagnies = pd.DataFrame(classement, columns=["Compagnie", "Avions"])
        compagnies["Compagnie"] = compagnies["Compagnie"].map(nom_compagnie)
        st.altair_chart(barres(compagnies, "Compagnie", "Avions"))

    with st.expander("Voir la liste des avions"):
        st.dataframe(
            avions.sort_values("indicatif"),
            hide_index=True,
            column_order=["indicatif", "compagnie", "pays", "etat", "altitude_m", "vitesse_kmh"],
            column_config={
                "indicatif": "Vol",
                "compagnie": "Compagnie",
                "pays": "Pays d'immatriculation",
                "etat": "État",
                "altitude_m": st.column_config.NumberColumn("Altitude (m)", format="%d"),
                "vitesse_kmh": st.column_config.NumberColumn("Vitesse (km/h)", format="%d"),
            },
        )


def afficher_carte(avions: pd.DataFrame) -> None:
    points = avions[["longitude", "latitude", "indicatif", "compagnie", "etat"]].copy()
    points["couleur"] = [
        list(bytes.fromhex((ORANGE if au_sol else BLEU)[1:])) for au_sol in avions["au_sol"]
    ]
    st.pydeck_chart(
        pdk.Deck(
            map_style=None,  # fond clair ou sombre selon le thème
            initial_view_state=pdk.ViewState(latitude=49.85, longitude=3.0, zoom=6.6),
            layers=[
                pdk.Layer(
                    "ScatterplotLayer",
                    data=points,
                    get_position="[longitude, latitude]",
                    get_fill_color="couleur",
                    get_radius=1,
                    radius_min_pixels=5,
                    stroked=True,
                    get_line_color=[255, 255, 255],
                    line_width_min_pixels=1,
                    pickable=True,
                )
            ],
            tooltip={"text": "{indicatif} ({compagnie})\n{etat}"},
        ),
        height=420,
    )


def page_direct() -> None:
    st.title("Trafic aérien en direct")
    st.markdown("Vols commerciaux au-dessus du nord de la France, de Paris à Lille.")
    actualiser_direct()


# --- Vue 2 : l'historique, lu dans PostgreSQL -----------------------------------------


@st.cache_data(ttl=60)
def lire(requete: str, parametres: dict) -> pd.DataFrame:
    with psycopg.connect() as connexion:
        curseur = connexion.execute(requete, parametres)
        return pd.DataFrame(curseur.fetchall(), columns=[c.name for c in curseur.description])


def afficher_historique() -> None:
    filtres = st.columns(2)
    aeroport = filtres[0].selectbox(
        "Aéroport d'arrivée", AEROPORTS, format_func=lambda code: f"{AEROPORTS[code]} ({code})"
    )
    bornes = lire(
        """SELECT min(dernier_contact AT TIME ZONE 'UTC')::date AS debut,
                  max(dernier_contact AT TIME ZONE 'UTC')::date AS fin
           FROM vols WHERE arrivee = %(aeroport)s""",
        {"aeroport": aeroport},
    ).iloc[0]
    if bornes["debut"] is None:
        st.info("Aucun vol chargé pour cet aéroport. Lancez le service historique.")
        return
    periode = filtres[1].date_input(
        "Période",
        (bornes["debut"], bornes["fin"]),
        min_value=bornes["debut"],
        max_value=bornes["fin"],
        format="DD/MM/YYYY",
    )
    if len(periode) != 2:
        st.info("Choisissez aussi la date de fin.")
        return

    vols = lire(
        """SELECT indicatif,
                  left(indicatif, 3) AS compagnie,
                  depart,
                  premier_contact,
                  dernier_contact,
                  (dernier_contact AT TIME ZONE 'UTC')::date AS jour,
                  extract(hour FROM dernier_contact AT TIME ZONE 'Europe/Paris')::int AS heure,
                  extract(epoch FROM dernier_contact - premier_contact)::float / 60 AS duree_min
           FROM vols
           WHERE arrivee = %(aeroport)s
             AND dernier_contact >= %(debut)s::date::timestamp AT TIME ZONE 'UTC'
             AND dernier_contact < (%(fin)s::date + 1)::timestamp AT TIME ZONE 'UTC'""",
        {"aeroport": aeroport, "debut": periode[0], "fin": periode[1]},
    )
    if vols.empty:
        st.info("Aucun vol sur cette période.")
        return

    nb_jours = (periode[1] - periode[0]).days + 1
    tuiles = st.columns(4)
    tuiles[0].metric("Vols arrivés", nombre(len(vols)))
    tuiles[1].metric("Moyenne par jour", nombre(len(vols) / nb_jours))
    tuiles[2].metric("Compagnies", vols["compagnie"].nunique())
    tuiles[3].metric("Durée médiane de vol", f"{nombre(vols['duree_min'].median())} min")

    st.subheader("Arrivées par jour")
    st.caption("Jours comptés en heure UTC, comme dans la base")
    par_jour = vols.groupby("jour").size().reset_index(name="Vols")
    par_jour["jour"] = pd.to_datetime(par_jour["jour"])
    st.altair_chart(
        alt.Chart(par_jour)
        .mark_bar(color=BLEU, cornerRadiusEnd=4)
        .encode(
            x=alt.X(
                "yearmonthdate(jour):O",
                title=None,
                axis=alt.Axis(format="%d/%m", labelAngle=0, labelOverlap=True),
            ),
            y=alt.Y("Vols:Q", title="Vols"),
            tooltip=[alt.Tooltip("jour:T", title="Jour", format="%d/%m/%Y"), "Vols"],
        )
        .properties(height=260)
    )

    gauche, droite = st.columns(2, gap="large")
    with gauche:
        st.subheader("Principales compagnies")
        compagnies = vols["compagnie"].map(nom_compagnie).value_counts().head(10)
        st.altair_chart(
            barres(
                compagnies.rename_axis("Compagnie").reset_index(name="Vols"), "Compagnie", "Vols"
            )
        )
    with droite:
        st.subheader("Principales provenances")
        departs = vols["depart"].dropna().map(lambda code: PROVENANCES.get(code, code))
        departs = departs.value_counts().head(10)
        st.altair_chart(
            barres(departs.rename_axis("Aéroport").reset_index(name="Vols"), "Aéroport", "Vols")
        )
        st.caption(f"{nombre(vols['depart'].isna().sum())} vols ont une provenance inconnue.")

    st.subheader("À quelle heure arrivent les vols ?")
    st.caption("Moyenne par jour, heure de Paris")
    par_heure = (vols.groupby("heure").size() / nb_jours).round(1)
    par_heure = par_heure.reindex(range(24), fill_value=0).reset_index(name="Vols par jour")
    st.altair_chart(
        alt.Chart(par_heure)
        .mark_bar(color=BLEU, cornerRadiusEnd=4)
        .encode(
            x=alt.X("heure:O", title="Heure", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("Vols par jour:Q"),
            tooltip=[alt.Tooltip("heure:O", title="Heure"), "Vols par jour"],
        )
        .properties(height=220)
    )

    afficher_semaine(vols, periode)
    afficher_qualite(vols, aeroport, periode)


def afficher_semaine(vols: pd.DataFrame, periode: tuple) -> None:
    st.subheader("Quels jours de la semaine sont les plus chargés ?")
    st.caption("Moyenne des arrivées pour chaque jour de la semaine sur la période")
    # On divise par le nombre de lundis, de mardis... de la période, pas par 7.
    jours = pd.date_range(periode[0], periode[1]).dayofweek.value_counts()
    par_jour = pd.to_datetime(vols["jour"]).dt.dayofweek.value_counts()
    semaine = (par_jour / jours).reindex(range(7), fill_value=0).round()
    semaine = pd.DataFrame({"Jour": JOURS_SEMAINE, "Vols": semaine.to_numpy()})
    st.altair_chart(
        alt.Chart(semaine)
        .mark_bar(color=BLEU, cornerRadiusEnd=4)
        .encode(
            x=alt.X("Jour:N", sort=JOURS_SEMAINE, title=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("Vols:Q", title="Vols par jour"),
            tooltip=["Jour", "Vols"],
        )
        .properties(height=220)
    )


def afficher_qualite(vols: pd.DataFrame, aeroport: str, periode: tuple) -> None:
    st.subheader("Qualité des données")
    # La raison contient parfois une valeur (ex. la durée) : on ne garde que le début.
    rejets = lire(
        """SELECT split_part(raison, ' :', 1) AS raison, count(*) AS lignes
           FROM rejets WHERE fichier LIKE %(prefixe)s
           GROUP BY 1 ORDER BY 2 DESC""",
        {"prefixe": f"{aeroport}/%"},
    )
    nb_rejets = int(rejets["lignes"].sum()) if not rejets.empty else 0
    tuiles = st.columns(3)
    tuiles[0].metric("Lignes rejetées au chargement", nombre(nb_rejets))
    tuiles[1].metric("Provenance inconnue", nombre(vols["depart"].isna().sum()))
    tuiles[2].metric("Provenance connue", f"{vols['depart'].notna().mean() * 100:.0f} %")
    if nb_rejets:
        st.caption("Rejets de la couche brute pour cet aéroport, toutes dates confondues")
        st.dataframe(
            rejets, hide_index=True,
            column_config={"raison": "Raison", "lignes": "Lignes"},
        )

    export = vols[["indicatif", "depart", "premier_contact", "dernier_contact"]]
    st.download_button(
        "Télécharger les vols de la période (CSV)",
        export.to_csv(index=False).encode("utf-8"),
        file_name=f"vols_{aeroport}_{periode[0]}_{periode[1]}.csv",
        mime="text/csv",
        icon=":material/download:",
    )


def page_historique() -> None:
    st.title("Historique des arrivées")
    try:
        afficher_historique()
    except psycopg.Error as erreur:
        st.error(f"PostgreSQL ne répond pas : {erreur}")


st.set_page_config(page_title="OpenSky", page_icon=":material/flight:", layout="wide")
st.navigation(
    [
        st.Page(page_direct, title="En direct", icon=":material/flight:", default=True),
        st.Page(
            page_historique,
            title="Historique",
            icon=":material/bar_chart:",
            url_path="historique",
        ),
    ]
).run()
