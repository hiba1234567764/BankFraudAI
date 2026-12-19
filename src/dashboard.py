import json, os
from pathlib import Path
import pandas as pd
import streamlit as st
from src.generator import connection
st.set_page_config(page_title="BankFraud AI",page_icon="🛡️",layout="wide")
st.title("BankFraud AI")
st.caption("Centre de surveillance des transactions • Démonstration synthétique • MAD • UTC")
@st.fragment(run_every=5)
def main():
    try:
        with connection(read_only=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM scores"); available=cur.fetchone()[0]
            if not available:
                st.info("En attente du premier scoring. Lancez le DAG ou suivez le README."); return
            view=st.radio("Périmètre",["Temps réel (24 h)","Historique complet"],horizontal=True,key="period")
            clause="WHERE event_time >= now()-interval '24 hours'" if view.startswith("Temps") else ""
            k=pd.read_sql_query(f"SELECT count(*) n,coalesce(sum(alert),0) a,coalesce(sum(amount),0) volume,coalesce(sum(CASE WHEN alert=1 THEN amount ELSE 0 END),0) risque FROM scores {clause}",conn).iloc[0]
            cols=st.columns(4)
            cols[0].metric("Transactions",f"{int(k.n):,}")
            cols[1].metric("Alertes IA",f"{int(k.a):,}")
            cols[2].metric("Taux d'alerte",f"{100*k.a/max(1,k.n):.2f} %")
            cols[3].metric("Montant signalé",f"{k.risque:,.0f} MAD")
            a,b=st.columns(2)
            timeline=pd.read_sql_query(f"SELECT date_trunc('minute',event_time) instant,count(*) transactions,sum(alert) alertes FROM scores {clause} GROUP BY 1 ORDER BY 1 DESC LIMIT 120",conn)
            with a:
                st.subheader("Activité récente")
                if not timeline.empty: st.line_chart(timeline.sort_values("instant").set_index("instant"))
            bychannel=pd.read_sql_query(f"SELECT channel,sum(alert) alertes FROM scores {clause} GROUP BY 1 ORDER BY 2 DESC",conn)
            with b:
                st.subheader("Alertes par canal")
                if not bychannel.empty: st.bar_chart(bychannel.set_index("channel"))
            st.subheader("Transactions à examiner")
            alerts=pd.read_sql_query(f"SELECT event_time,tx_id,channel,country,amount,round(score::numeric,3) score,model_version FROM scores {clause + ' AND' if clause else 'WHERE'} alert=1 ORDER BY event_time DESC LIMIT 100",conn)
            st.dataframe(alerts,use_container_width=True,hide_index=True)
            st.download_button("Exporter les alertes CSV",alerts.to_csv(index=False),"alertes.csv","text/csv",key="download")
            st.caption("Score = sortie du classifieur pondéré, non calibrée. Une alerte n'est pas une fraude confirmée. Décision humaine requise.")
        meta=Path(os.getenv("LAKE_ROOT","/lake"))/"models/active.json"
        if meta.exists():
            d=json.loads(meta.read_text())
            with st.expander("Évaluation du modèle sur les données synthétiques"):
                st.write(d["algorithm"],"seuil",d["threshold"],"version",d["version"])
                st.json(d["metrics"])
    except Exception as e:
        st.error(f"Service de lecture indisponible : {type(e).__name__}. Vérifiez PostgreSQL et le pipeline.")
main()
