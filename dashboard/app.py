"""Tableau de bord Streamlit pour l'analyse thématique et de sentiment des avis clients."""

import json
import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from storage.config import BUCKET_NAME, get_minio_client
from storage.gold.gold_reader import (
    get_product_metrics,
    get_temporal_metrics,
    get_theme_metrics,
    load_gold_table,
)

ML_GOLD_PREFIX = "gold/ml_metrics/"
EVALUATION_PREFIX = "silver/reviews_m3/artifacts/evaluation/"

SENTIMENT_COLORS = {
    "positif": "#2ca02c",
    "neutre": "#7f7f7f",
    "négatif": "#d62728",
}

st.set_page_config(
    page_title="Analyse des avis clients — Amazon Electronics",
    page_icon="📊",
    layout="wide",
)


@st.cache_data(ttl=60, show_spinner=False)
def load_rule_based_gold() -> dict[str, pd.DataFrame]:
    """Charge les tables Gold de référence (règles Membre 2) via gold_reader."""
    return {
        "products": get_product_metrics(),
        "themes": get_theme_metrics(),
        "temporal": get_temporal_metrics(),
    }


@st.cache_data(ttl=60, show_spinner=False)
def load_ml_gold() -> dict[str, pd.DataFrame]:
    """Charge les tables Gold issues du modèle Spark ML."""
    return {
        "sentiment_distribution": load_gold_table(f"{ML_GOLD_PREFIX}sentiment_distribution.parquet"),
        "topic_frequency": load_gold_table(f"{ML_GOLD_PREFIX}topic_frequency.parquet"),
        "sentiment_per_topic": load_gold_table(f"{ML_GOLD_PREFIX}sentiment_per_topic.parquet"),
        "products": load_gold_table(f"{ML_GOLD_PREFIX}sentiment_per_product.parquet"),
        "temporal": load_gold_table(f"{ML_GOLD_PREFIX}temporal_sentiment.parquet"),
    }


@st.cache_data(ttl=60, show_spinner=False)
def load_evaluation_report() -> dict | None:
    """Charge le rapport d'évaluation depuis silver/reviews_m3/artifacts/evaluation."""
    try:
        client = get_minio_client(timeout_seconds=5)
        if not client.bucket_exists(BUCKET_NAME):
            return None
        objects = list(client.list_objects(BUCKET_NAME, prefix=EVALUATION_PREFIX, recursive=True))
        candidates = sorted(
            obj.object_name
            for obj in objects
            if not obj.object_name.endswith("_SUCCESS")
            and not obj.object_name.endswith(".crc")
            and (obj.size or 0) > 0
        )
        # Priorité aux fichiers sous evaluation/metrics/ produits par evaluation.py
        candidates.sort(key=lambda name: (0 if "/metrics/" in name else 1, name))
        for obj_name in candidates:
            response = client.get_object(BUCKET_NAME, obj_name)
            try:
                raw_text = response.read().decode("utf-8", errors="ignore").strip()
            finally:
                response.close()
                response.release_conn()
            for line in raw_text.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    parsed = json.loads(line)
                    if isinstance(parsed, dict) and "metrics" in parsed and "confusion_matrix" in parsed:
                        return parsed
                except json.JSONDecodeError:
                    continue
        return None
    except Exception:
        return None


def check_minio_status() -> tuple[bool, str]:
    try:
        client = get_minio_client(timeout_seconds=3)
        exists = client.bucket_exists(BUCKET_NAME)
        if not exists:
            return False, f"Le bucket MinIO '{BUCKET_NAME}' n'existe pas encore."
        return True, "Connecté"
    except Exception as exc:
        return False, f"Connexion MinIO impossible : {exc}"


def _render_kpis(source: str, rule_data: dict, ml_data: dict) -> None:
    if source == "Règles (référence)":
        df_themes = rule_data["themes"]
        if df_themes.empty:
            st.warning(
                "Aucune donnée Gold de référence disponible (`gold/theme_metrics/`). "
                "Exécutez le pipeline jusqu'à l'étape `silver_to_gold`."
            )
            return
        total = int(df_themes["total_reviews"].sum())
        pos = int(df_themes["positive_count"].sum())
        neg = int(df_themes["negative_count"].sum())
        neu = int(df_themes["neutral_count"].sum())
        subtitle = "Source : **Règles (référence)** — tables Gold M2"
    else:
        df_dist = ml_data["sentiment_distribution"]
        if df_dist.empty:
            st.warning(
                "Aucune donnée Gold Spark ML disponible (`gold/ml_metrics/`). "
                "Exécutez le pipeline jusqu'à l'étape `ml_gold_metrics`."
            )
            return
        counts = dict(zip(df_dist["sentiment"], df_dist["count"]))
        pos = int(counts.get("positif", 0))
        neu = int(counts.get("neutre", 0))
        neg = int(counts.get("négatif", 0))
        total = pos + neu + neg
        ml_pred_rows = int(df_dist["ml_predicted_rows"].iloc[0])
        total_silver = int(df_dist["total_silver_rows"].iloc[0])
        coverage = (ml_pred_rows / total_silver * 100) if total_silver else 0.0
        subtitle = (
            f"Source : **Modèle Spark ML** — {ml_pred_rows:,} / {total_silver:,} avis Silver "
            f"avec prédiction ML ({coverage:.1f} %)"
        )

    st.caption(subtitle)
    pct_pos = (pos / total * 100) if total else 0.0
    pct_neu = (neu / total * 100) if total else 0.0
    pct_neg = (neg / total * 100) if total else 0.0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total des avis analysés", f"{total:,}".replace(",", " "))
    c2.metric("Avis positifs", f"{pct_pos:.1f} %", f"{pos:,} avis".replace(",", " "))
    c3.metric("Avis neutres", f"{pct_neu:.1f} %", f"{neu:,} avis".replace(",", " "))
    c4.metric("Avis négatifs", f"{pct_neg:.1f} %", f"{neg:,} avis".replace(",", " "))


def _render_themes_section(source: str, rule_data: dict, ml_data: dict) -> None:
    st.subheader("Principaux thèmes et sentiment par thème")
    st.caption(f"Source utilisée pour ces graphiques : **{source}** (filtre appliqué uniquement aux tables thématiques).")

    if source == "Règles (référence)":
        df = rule_data["themes"].copy()
        if df.empty:
            st.info("Données thématiques de référence indisponibles.")
            return
        df["label"] = df["theme"].astype(str)
        all_labels = sorted(df["label"].unique().tolist())
        selected = st.multiselect(
            "Filtrer par thème (Règles)",
            options=all_labels,
            default=all_labels,
            key="filter_themes_rules",
        )
        filtered = df[df["label"].isin(selected)] if selected else df.iloc[0:0]
    else:
        df_freq = ml_data["topic_frequency"]
        df_sent = ml_data["sentiment_per_topic"]
        if df_freq.empty or df_sent.empty:
            st.info("Données thématiques Spark ML indisponibles (`gold/ml_metrics/`).")
            return
        df = df_sent.merge(
            df_freq[["topic_id", "topic_share_pct"]],
            on="topic_id",
            how="left",
        )
        df["label"] = df.apply(
            lambda r: f"Sujet {int(r['topic_id'])} — {', '.join(str(r['top_words']).split()[:4])}",
            axis=1,
        )
        ml_pred = int(df["ml_predicted_rows"].iloc[0])
        ml_topic = int(df["ml_topic_rows"].iloc[0])
        st.caption(f"Couverture ML : {ml_pred} avis avec prédiction de sentiment, {ml_topic} avec sujet LDA dominant.")
        all_labels = df["label"].tolist()
        selected = st.multiselect(
            "Filtrer par sujet LDA (Modèle Spark ML)",
            options=all_labels,
            default=all_labels,
            key="filter_themes_ml",
        )
        filtered = df[df["label"].isin(selected)] if selected else df.iloc[0:0]

    if filtered.empty:
        st.warning("Aucun thème sélectionné.")
        return

    col_left, col_right = st.columns(2)

    with col_left:
        share_col = "theme_share_pct" if "theme_share_pct" in filtered.columns else "topic_share_pct"
        fig_vol = px.bar(
            filtered.sort_values("total_reviews", ascending=True),
            x="total_reviews",
            y="label",
            orientation="h",
            text=share_col,
            color="avg_rating",
            color_continuous_scale="RdYlGn",
            range_color=[1, 5],
            labels={
                "total_reviews": "Nombre d'avis",
                "label": "Thème / Sujet",
                "avg_rating": "Note moyenne",
                share_col: "Part (%)",
            },
            title=f"Répartition des thèmes ({source})",
        )
        fig_vol.update_traces(texttemplate="%{text:.1f} %", textposition="outside")
        fig_vol.update_layout(height=400, margin=dict(l=10, r=40, t=50, b=10))
        st.plotly_chart(fig_vol, use_container_width=True)

    with col_right:
        melted = filtered.melt(
            id_vars=["label"],
            value_vars=["positive_count", "neutral_count", "negative_count"],
            var_name="sentiment_col",
            value_name="count",
        )
        melted["Sentiment"] = melted["sentiment_col"].map({
            "positive_count": "positif",
            "neutral_count": "neutre",
            "negative_count": "négatif",
        })
        fig_sent = px.bar(
            melted,
            x="label",
            y="count",
            color="Sentiment",
            color_discrete_map=SENTIMENT_COLORS,
            barmode="stack",
            labels={"label": "Thème / Sujet", "count": "Nombre d'avis"},
            title=f"Sentiments par thème ({source})",
        )
        fig_sent.update_layout(height=400, margin=dict(l=10, r=10, t=50, b=10))
        st.plotly_chart(fig_sent, use_container_width=True)

    if source == "Modèle Spark ML":
        with st.expander("Voir les mots-clés complets des sujets LDA"):
            st.dataframe(
                filtered[["topic_id", "top_words", "total_reviews", "dominant_sentiment", "avg_rating", "avg_confidence"]],
                use_container_width=True,
                hide_index=True,
            )


def _render_products_section(source: str, rule_data: dict, ml_data: dict) -> None:
    st.subheader("Satisfaction par produit")
    st.caption(f"Source utilisée : **{source}** (filtres appliqués uniquement à la table produits).")

    df = (rule_data["products"] if source == "Règles (référence)" else ml_data["products"]).copy()
    if df.empty:
        st.info(f"Données produits indisponibles pour la source '{source}'.")
        return

    max_reviews = max(int(df["total_reviews"].max()), 1)
    f1, f2, f3 = st.columns([1, 2, 1])
    with f1:
        min_reviews = st.slider(
            "Nombre minimum d'avis par produit",
            min_value=1,
            max_value=max(max_reviews, 2),
            value=min(5, max_reviews),
            key=f"min_reviews_{source}",
        )
    eligible = df[df["total_reviews"] >= min_reviews].copy()
    with f2:
        product_options = eligible.sort_values("total_reviews", ascending=False)["product_id"].tolist()
        selected_products = st.multiselect(
            "Filtrer par produit (ASIN)",
            options=product_options,
            default=[],
            placeholder="Tous les produits éligibles",
            key=f"products_select_{source}",
        )
    with f3:
        top_n = st.selectbox("Afficher (Top N)", options=[10, 20, 50, 100], index=0, key=f"topn_{source}")

    if selected_products:
        eligible = eligible[eligible["product_id"].isin(selected_products)]

    if eligible.empty:
        st.warning("Aucun produit ne correspond au seuil minimum d'avis ou à la sélection.")
        return

    top_df = eligible.sort_values(["total_reviews", "satisfaction_rate_pct"], ascending=[False, False]).head(top_n)

    c_left, c_right = st.columns(2)
    with c_left:
        fig_sat = px.bar(
            top_df.sort_values("satisfaction_rate_pct", ascending=True),
            x="satisfaction_rate_pct",
            y="product_id",
            orientation="h",
            color="avg_rating",
            color_continuous_scale="RdYlGn",
            range_color=[1, 5],
            hover_data=["total_reviews", "positive_count", "negative_count", "neutral_count"],
            labels={
                "satisfaction_rate_pct": "Taux de satisfaction (% positifs)",
                "product_id": "Produit (ASIN)",
                "avg_rating": "Note moyenne",
            },
            title=f"Top {len(top_df)} produits — Taux de satisfaction ({source})",
        )
        fig_sat.update_layout(height=420, margin=dict(l=10, r=20, t=50, b=10))
        st.plotly_chart(fig_sat, use_container_width=True)

    with c_right:
        fig_scatter = px.scatter(
            eligible,
            x="total_reviews",
            y="satisfaction_rate_pct",
            size="total_reviews",
            color="avg_rating",
            color_continuous_scale="RdYlGn",
            range_color=[1, 5],
            hover_name="product_id",
            labels={
                "total_reviews": "Volume d'avis",
                "satisfaction_rate_pct": "Satisfaction (%)",
                "avg_rating": "Note moyenne",
            },
            title=f"Volume d'avis vs Satisfaction ({source})",
        )
        fig_scatter.update_layout(height=420, margin=dict(l=10, r=10, t=50, b=10))
        st.plotly_chart(fig_scatter, use_container_width=True)

    display_cols = [
        "product_id", "total_reviews", "avg_rating",
        "satisfaction_rate_pct", "positive_count", "neutral_count", "negative_count",
    ]
    if "avg_confidence" in top_df.columns:
        display_cols.append("avg_confidence")
    st.dataframe(top_df[display_cols], use_container_width=True, hide_index=True)


def _render_temporal_section(source: str, rule_data: dict, ml_data: dict) -> None:
    st.subheader("Évolution du sentiment dans le temps")
    st.caption(f"Source utilisée : **{source}** (filtre de période appliqué uniquement à la table temporelle).")

    df = (rule_data["temporal"] if source == "Règles (référence)" else ml_data["temporal"]).copy()
    if df.empty:
        st.info(f"Données temporelles indisponibles pour la source '{source}'.")
        return

    df = df.sort_values("period")
    periods = df["period"].astype(str).tolist()

    if len(periods) > 1:
        start_p, end_p = st.select_slider(
            "Filtrer la période (YYYY-MM)",
            options=periods,
            value=(periods[0], periods[-1]),
            key=f"period_slider_{source}",
        )
        filtered = df[(df["period"] >= start_p) & (df["period"] <= end_p)].copy()
    else:
        filtered = df

    if filtered.empty:
        st.warning("Aucune donnée sur la période sélectionnée.")
        return

    filtered["positive_pct"] = (filtered["positive_count"] / filtered["total_reviews"] * 100).round(1)
    filtered["negative_pct"] = (filtered["negative_count"] / filtered["total_reviews"] * 100).round(1)
    filtered["neutral_pct"] = (filtered["neutral_count"] / filtered["total_reviews"] * 100).round(1)

    c1, c2 = st.columns(2)
    with c1:
        melted = filtered.melt(
            id_vars=["period"],
            value_vars=["positive_count", "neutral_count", "negative_count"],
            var_name="sentiment_col",
            value_name="count",
        )
        melted["Sentiment"] = melted["sentiment_col"].map({
            "positive_count": "positif",
            "neutral_count": "neutre",
            "negative_count": "négatif",
        })
        fig_area = px.area(
            melted,
            x="period",
            y="count",
            color="Sentiment",
            color_discrete_map=SENTIMENT_COLORS,
            labels={"period": "Période (mois)", "count": "Nombre d'avis"},
            title=f"Volume mensuel par sentiment ({source})",
        )
        fig_area.update_layout(height=380, margin=dict(l=10, r=10, t=50, b=10))
        st.plotly_chart(fig_area, use_container_width=True)

    with c2:
        fig_pct = go.Figure()
        fig_pct.add_trace(go.Scatter(
            x=filtered["period"], y=filtered["positive_pct"],
            mode="lines+markers", name="% Positif", line=dict(color=SENTIMENT_COLORS["positif"]),
        ))
        fig_pct.add_trace(go.Scatter(
            x=filtered["period"], y=filtered["neutral_pct"],
            mode="lines+markers", name="% Neutre", line=dict(color=SENTIMENT_COLORS["neutre"]),
        ))
        fig_pct.add_trace(go.Scatter(
            x=filtered["period"], y=filtered["negative_pct"],
            mode="lines+markers", name="% Négatif", line=dict(color=SENTIMENT_COLORS["négatif"]),
        ))
        fig_pct.update_layout(
            title=f"Évolution de la part des sentiments ({source})",
            xaxis_title="Période (mois)",
            yaxis_title="Part (%)",
            height=380,
            margin=dict(l=10, r=10, t=50, b=10),
        )
        st.plotly_chart(fig_pct, use_container_width=True)


def _render_evaluation_section(report: dict | None) -> None:
    st.subheader("Évaluation du modèle Spark ML (jeu de validation)")
    st.caption(f"Source utilisée : **Modèle Spark ML** (`{EVALUATION_PREFIX}`).")
    st.info(
        "Note méthodologique : les étiquettes utilisées pour l'entraînement et l'évaluation sont dérivées "
        "des notes en étoiles (1–2 : négatif, 3 : neutre, 4–5 : positif), et non d'une annotation humaine."
    )

    if not report:
        st.warning(
            "Aucun rapport d'évaluation trouvé dans MinIO (`silver/reviews_m3/artifacts/evaluation/`). "
            "Exécutez l'étape `run_spark_ml` pour générer les métriques."
        )
        return

    metrics = report.get("metrics", {})
    valid_rows = report.get("valid_evaluation_rows", 0)
    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Accuracy", f"{metrics.get('accuracy', 0.0) * 100:.1f} %")
    m2.metric("Précision (pondérée)", f"{metrics.get('precision', 0.0) * 100:.1f} %")
    m3.metric("Rappel (pondéré)", f"{metrics.get('recall', 0.0) * 100:.1f} %")
    m4.metric("F1-score (pondéré)", f"{metrics.get('f1', 0.0) * 100:.1f} %")
    m5.metric(
        "Baseline toujours positif",
        f"{metrics.get('always_positive_baseline_accuracy', 0.0) * 100:.1f} %",
        f"{valid_rows} avis évalués",
    )

    c_left, c_right = st.columns(2)
    with c_left:
        label_fr = {"negative": "Négatif", "neutral": "Neutre", "positive": "Positif"}
        labels = [label_fr.get(lbl, lbl) for lbl in report.get("label_order", ["negative", "neutral", "positive"])]
        matrix = report.get("confusion_matrix", [])
        if matrix:
            fig_cm = px.imshow(
                matrix,
                x=labels,
                y=labels,
                text_auto=True,
                color_continuous_scale="Blues",
                labels=dict(x="Prédiction du modèle", y="Classe dérivée de la note", color="Effectif"),
                title="Matrice de confusion (Modèle Spark ML)",
            )
            fig_cm.update_layout(height=360, margin=dict(l=10, r=10, t=50, b=10))
            st.plotly_chart(fig_cm, use_container_width=True)

    with c_right:
        per_class = report.get("per_class_metrics", [])
        if per_class:
            df_cls = pd.DataFrame(per_class)
            df_cls["Classe"] = df_cls["name"].map(label_fr).fillna(df_cls["name"])
            df_cls["Précision (%)"] = (df_cls["precision"] * 100).round(2)
            df_cls["Rappel (%)"] = (df_cls["recall"] * 100).round(2)
            df_cls["F1-score (%)"] = (df_cls["f1"] * 100).round(2)
            df_cls["Support"] = df_cls["support"].astype(int)
            st.markdown("##### Métriques détaillées par classe")
            st.dataframe(
                df_cls[["Classe", "Précision (%)", "Rappel (%)", "F1-score (%)", "Support"]],
                use_container_width=True,
                hide_index=True,
            )
            st.caption(
                f"Scores macro : Précision = {metrics.get('macro_precision', 0)*100:.1f} % | "
                f"Rappel = {metrics.get('macro_recall', 0)*100:.1f} % | "
                f"F1 = {metrics.get('macro_f1', 0)*100:.1f} %"
            )


def main() -> None:
    st.title("📊 Analyse thématique et sentimentale des avis clients")
    st.markdown("Jeu de données **Amazon Reviews 2023 — Electronics** | Lakehouse MinIO / Apache Hudi / Spark MLlib")

    with st.sidebar:
        st.header("Paramètres d'affichage")
        if st.button("🔄 Actualiser les données", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

        source = st.radio(
            "Source des indicateurs",
            options=["Règles (référence)", "Modèle Spark ML"],
            help=(
                "Règles (référence) : tables Gold calculées par Membre 2 (règles sur la note et mots-clés). "
                "Modèle Spark ML : agrégations sur les prédictions Régression Logistique + LDA (Membre 3)."
            ),
        )
        ok, status_msg = check_minio_status()
        if ok:
            st.success(f"MinIO : {status_msg}")
        else:
            st.error(status_msg)

    if not ok:
        st.error(
            "Le stockage MinIO n'est pas joignable ou le bucket `customer-reviews` n'est pas initialisé. "
            "Démarrez la pile Docker et exécutez le DAG Airflow `customer_reviews_pipeline`."
        )
        return

    rule_data = load_rule_based_gold()
    ml_data = load_ml_gold()
    eval_report = load_evaluation_report()

    _render_kpis(source, rule_data, ml_data)
    st.divider()
    _render_themes_section(source, rule_data, ml_data)
    st.divider()
    _render_products_section(source, rule_data, ml_data)
    st.divider()
    _render_temporal_section(source, rule_data, ml_data)
    st.divider()
    _render_evaluation_section(eval_report)


if __name__ == "__main__":
    main()
