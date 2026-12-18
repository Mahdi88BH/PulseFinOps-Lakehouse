import streamlit as st
from query import query
import theme  # sidebar partagée, comme les autres pages

st.title("Prédiction d'attente en file (queue wait)")

kpi = query("""
    SELECT COUNT(*) AS n,
           AVG(pred_long_wait) AS pct_long,
           AVG(proba_long_wait) AS proba_moy,
           MAX(threshold) AS threshold
    FROM gold.queue_wait_predictions
""")
c1, c2, c3 = st.columns(3)
c1.metric("Pods scorés", int(kpi.n[0]))
c2.metric("% prédits long wait", f"{kpi.pct_long[0]:.1%}")
c3.metric("Seuil de décision", kpi.threshold[0])

st.subheader("Pods les plus à risque")
st.dataframe(query("""
    SELECT name, proba_long_wait, pred_long_wait
    FROM gold.queue_wait_predictions
    ORDER BY proba_long_wait DESC LIMIT 50
"""))

st.caption("Prototype exploratoire : balanced accuracy 0,61 / ROC AUC 0,64. "
           "À utiliser comme signal indicatif, pas comme décision automatique.")