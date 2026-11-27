import json

import networkx as nx
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from gui.config import Settings
from gui.data import build_source

st.set_page_config(page_title="AML Detect", page_icon="🛡️", layout="wide")

TYPOLOGY_COLORS = {"structuring": "#d97706", "layering": "#2563eb", "integration": "#7c3aed"}
SEVERITY_LABEL = {"high": "Alta", "medium": "Media", "low": "Baja"}
TYPOLOGY_LABEL = {"structuring": "Structuring", "layering": "Layering", "integration": "Integration"}
PRIORITY_LABEL = {"critical": "Crítica", "high": "Alta", "medium": "Media", "low": "Baja"}
STATUS_LABEL = {"open": "Abierto", "escalated": "Escalado", "closed": "Cerrado"}
STAGE_LABEL = {"placement": "Colocación", "layering": "Estratificación", "integration": "Integración"}

settings = Settings.from_env()


@st.cache_resource
def get_source():
    return build_source(settings)


@st.cache_data(ttl=settings.cache_seconds, show_spinner="Cargando detecciones…")
def load_detections(source_name):
    return get_source().detections()


@st.cache_data(ttl=settings.cache_seconds, show_spinner="Cargando casos…")
def load_cases(source_name):
    return get_source().cases()


def money(value):
    return f"{value:,.0f} €".replace(",", ".")


def fmt_detections(frame):
    out = frame.copy()
    out["typology"] = out["typology"].map(lambda x: TYPOLOGY_LABEL.get(x, x))
    out["severity"] = out["severity"].map(lambda x: SEVERITY_LABEL.get(x, x))
    return out


# ------------------------------------------------------------------ páginas
def page_resumen(det):
    st.title("Resumen")
    if det.empty:
        st.info("Todavía no hay detecciones. Lanza el inyector y comprueba que el detector está en marcha.")
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Detecciones", f"{len(det):,}".replace(",", "."))
    c2.metric("Cuentas implicadas", f"{det['account'].nunique():,}".replace(",", "."))
    c3.metric("Gravedad alta", f"{(det['severity'] == 'high').sum():,}".replace(",", "."))
    c4.metric("Importe señalado", money(det["amount"].sum()))

    left, right = st.columns([1, 2])
    by_typ = det.groupby("typology").size().reset_index(name="n")
    by_typ["tipología"] = by_typ["typology"].map(lambda x: TYPOLOGY_LABEL.get(x, x))
    fig = px.bar(by_typ, x="n", y="tipología", orientation="h", color="typology",
                 color_discrete_map=TYPOLOGY_COLORS, labels={"n": "Detecciones", "tipología": ""})
    fig.update_layout(showlegend=False, height=320, margin=dict(l=0, r=0, t=30, b=0), title="Por tipología")
    left.plotly_chart(fig, width="stretch")

    daily = (det.assign(dia=det["detected_at"].dt.tz_convert("Europe/Madrid").dt.to_period("W").dt.start_time)
             .groupby(["dia", "typology"]).size().reset_index(name="n"))
    fig2 = px.bar(daily, x="dia", y="n", color="typology", color_discrete_map=TYPOLOGY_COLORS,
                  labels={"dia": "Semana", "n": "Detecciones", "typology": "Tipología"})
    fig2.update_layout(height=320, margin=dict(l=0, r=0, t=30, b=0), title="Evolución semanal", legend_title_text="")
    right.plotly_chart(fig2, width="stretch")

    st.subheader("Cuentas con más detecciones")
    top = (det.groupby("account").agg(detecciones=("detection_id", "size"), importe=("amount", "sum"),
                                      tipologias=("typology", lambda s: ", ".join(sorted({TYPOLOGY_LABEL.get(x, x) for x in s}))))
           .sort_values("detecciones", ascending=False).head(10).reset_index())
    top["importe"] = top["importe"].map(money)
    st.dataframe(top.rename(columns={"account": "Cuenta", "detecciones": "Detecciones", "importe": "Importe", "tipologias": "Tipologías"}),
                 hide_index=True, width="stretch")


def page_casos(det):
    st.title("Casos")
    try:
        cases = load_cases(get_source().name)
    except Exception as error:  # noqa: BLE001
        st.error(f"No se pudo leer el topic de casos: {type(error).__name__}: {error}")
        return
    if cases.empty:
        st.info("Todavía no hay casos. Comprueba que el alert-engine está en marcha.")
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Casos", len(cases))
    c2.metric("Críticos o altos", int(cases["priority"].isin(["critical", "high"]).sum()))
    c3.metric("Escalados", int((cases["status"] == "escalated").sum()))
    c4.metric("Importe señalado", money(cases["amount_flagged"].sum()))

    f1, f2, f3 = st.columns([2, 2, 3])
    prios = f1.multiselect("Prioridad", list(PRIORITY_LABEL), format_func=lambda x: PRIORITY_LABEL[x], placeholder="Todas")
    states = f2.multiselect("Estado", list(STATUS_LABEL), format_func=lambda x: STATUS_LABEL[x], placeholder="Todos")
    text = f3.text_input("Cuenta (IBAN o parte)", key="casos_cuenta")
    view = cases
    if prios:
        view = view[view["priority"].isin(prios)]
    if states:
        view = view[view["status"].isin(states)]
    if text:
        view = view[view["account"].str.contains(text.strip(), case=False, na=False)]
    st.caption(f"{len(view)} casos, ordenados por prioridad y puntuación de riesgo")
    shown = pd.DataFrame({
        "Prioridad": view["priority"].map(lambda x: PRIORITY_LABEL.get(x, x)),
        "Puntuación": view["risk_score"],
        "Estado": view["status"].map(lambda x: STATUS_LABEL.get(x, x)),
        "Cuenta": view["account"],
        "Tipologías": view["typologies"].map(lambda ts: ", ".join(TYPOLOGY_LABEL.get(t, t) for t in (ts or []))),
        "Alertas": view["alert_count"],
        "Importe (€)": view["amount_flagged"],
        "Última actividad": view["last_activity_at"],
    })
    event = st.dataframe(shown, hide_index=True, width="stretch", height=340, on_select="rerun",
                         selection_mode="single-row",
                         column_config={"Importe (€)": st.column_config.NumberColumn(format="%.2f"),
                                        "Puntuación": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%d"),
                                        "Última actividad": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm")})
    rows = event.selection.rows if event and event.selection else []
    if not rows:
        st.caption("Selecciona un caso para ver su fundamento y su cronología.")
        return
    case = view.iloc[rows[0]]
    st.divider()
    st.subheader(case["summary"] or case["case_id"])
    st.caption(f"Caso `{case['case_id']}` · versión {int(case['version'])} · prioridad "
               f"{PRIORITY_LABEL.get(case['priority'], case['priority'])} · fases: "
               + ", ".join(STAGE_LABEL.get(s, s) for s in (case["aml_stages"] or [])))
    left, right = st.columns([3, 2])
    with left:
        st.markdown("**Fundamento**")
        for line in case["rationale"] or []:
            st.markdown(f"- {line}")
    with right:
        st.markdown("**Acción recomendada**")
        st.info(case["recommended_action"] or "Sin acción recomendada.")
        st.button("Investigar esta cuenta →", key="caso_cuenta", on_click=open_account, args=(case["account"],))
    st.markdown("**Cronología de alertas**")
    timeline = pd.DataFrame(case["alerts"] or [])
    if not timeline.empty:
        timeline["occurred_at"] = pd.to_datetime(timeline["occurred_at"], utc=True, errors="coerce")
        timeline = timeline.sort_values("occurred_at")
        timeline["typology"] = timeline["typology"].map(lambda x: TYPOLOGY_LABEL.get(x, x))
        timeline["priority"] = timeline["priority"].map(lambda x: PRIORITY_LABEL.get(x, x))
        st.dataframe(timeline[["occurred_at", "typology", "priority", "amount", "description"]].rename(columns={
            "occurred_at": "Fecha", "typology": "Tipología", "priority": "Prioridad", "amount": "Importe (€)",
            "description": "Descripción"}), hide_index=True, width="stretch",
            column_config={"Fecha": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm"),
                           "Importe (€)": st.column_config.NumberColumn(format="%.2f")})


def page_detecciones(det):
    st.title("Detecciones")
    if det.empty:
        st.info("No hay detecciones que mostrar.")
        return
    f1, f2, f3, f4 = st.columns([2, 2, 3, 3])
    typs = f1.multiselect("Tipología", sorted(det["typology"].dropna().unique()),
                          format_func=lambda x: TYPOLOGY_LABEL.get(x, x), placeholder="Todas")
    sevs = f2.multiselect("Gravedad", ["high", "medium", "low"], format_func=lambda x: SEVERITY_LABEL[x], placeholder="Todas")
    dmin, dmax = det["detected_at"].min().date(), det["detected_at"].max().date()
    rango = f3.date_input("Fechas", (dmin, dmax), min_value=dmin, max_value=dmax)
    text = f4.text_input("Cuenta (IBAN o parte)")

    view = det
    if typs:
        view = view[view["typology"].isin(typs)]
    if sevs:
        view = view[view["severity"].isin(sevs)]
    if isinstance(rango, tuple) and len(rango) == 2:
        dates = view["detected_at"].dt.date
        view = view[(dates >= rango[0]) & (dates <= rango[1])]
    if text:
        view = view[view["account"].str.contains(text.strip(), case=False, na=False)]

    st.caption(f"{len(view)} detecciones. Importe: acumulado de la ventana en structuring y layering; "
               "importe de la operación en integration.")
    shown = fmt_detections(view)[["detected_at", "typology", "severity", "account", "amount", "nameDest", "rule"]].rename(columns={
        "detected_at": "Fecha", "typology": "Tipología", "severity": "Gravedad", "account": "Cuenta origen",
        "amount": "Importe (€)", "nameDest": "Destino", "rule": "Regla"})
    event = st.dataframe(shown, hide_index=True, width="stretch", height=360, on_select="rerun",
                         selection_mode="single-row",
                         column_config={"Importe (€)": st.column_config.NumberColumn(format="%.2f"),
                                        "Fecha": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm")})
    rows = event.selection.rows if event and event.selection else []
    if not rows:
        st.caption("Selecciona una fila para ver el detalle.")
        return
    row = view.iloc[rows[0]]
    st.divider()
    st.subheader(f"Detalle · {TYPOLOGY_LABEL.get(row['typology'], row['typology'])}")
    a, b = st.columns(2)
    with a:
        st.markdown("**Por qué se ha activado**")
        st.json(row["evidence"] if isinstance(row["evidence"], dict) else json.loads(row["evidence"]))
        st.caption(f"Regla `{row['rule']}` · identificador `{row['detection_id']}`")
    with b:
        st.markdown("**Contexto de la transacción**")
        try:
            ctx = get_source().transaction(row["transaction_id"]) if row["transaction_id"] else {}
        except Exception as error:  # noqa: BLE001
            ctx, _ = {}, st.warning(f"No se pudo consultar el contexto: {type(error).__name__}")
        if ctx:
            keep = ["timestamp", "type", "amount", "category", "nameOrig", "nameDest", "city", "country",
                    "counterparty_country", "counterparty_is_high_risk", "is_cross_border", "payment_method",
                    "merchant_id", "customer_risk_score", "risk_score"]
            st.json({k: ctx[k] for k in keep if k in ctx and ctx[k] is not None}, expanded=True)
        else:
            st.caption("Sin contexto disponible para esta transacción.")
    st.button("Investigar esta cuenta →", on_click=open_account, args=(row["account"],))


def open_account(iban):
    st.session_state["cuenta_input"] = iban
    st.session_state["pagina"] = "Cuenta"


def graph_figure(center, edges):
    g = nx.DiGraph()
    for e in edges.itertuples():
        g.add_edge(e.src, e.dst, count=e.count, total=e.total_amount)
    pos = nx.spring_layout(g, seed=7, k=0.9)
    fig = go.Figure()
    for u, v, d in g.edges(data=True):
        x0, y0, x1, y1 = *pos[u], *pos[v]
        fig.add_trace(go.Scatter(x=[x0, x1, None], y=[y0, y1, None], mode="lines",
                                 line=dict(width=1 + min(6, d["total"] / 20000), color="#94a3b8"),
                                 hoverinfo="text", text=f"{d['count']} operaciones · {money(d['total'])}", showlegend=False))
    nodes = list(g.nodes)
    colors = ["#dc2626" if n == center else "#2563eb" for n in nodes]
    fig.add_trace(go.Scatter(x=[pos[n][0] for n in nodes], y=[pos[n][1] for n in nodes], mode="markers",
                             marker=dict(size=[22 if n == center else 12 for n in nodes], color=colors),
                             text=[n for n in nodes], hoverinfo="text", showlegend=False))
    fig.update_layout(height=460, margin=dict(l=0, r=0, t=10, b=0), xaxis=dict(visible=False), yaxis=dict(visible=False),
                      plot_bgcolor="rgba(0,0,0,0)")
    return fig


def page_cuenta(det):
    st.title("Cuenta")
    options = list(det["account"].dropna().unique()) if not det.empty else []
    typed = st.text_input("IBAN de la cuenta", key="cuenta_input", placeholder="ES0955127736731093837369")
    if options:
        picked = st.selectbox("…o elige una cuenta con detecciones", [""] + options,
                              format_func=lambda x: x or "—", index=0)
        iban = picked or typed.strip()
    else:
        iban = typed.strip()
    if not iban:
        st.caption("Escribe un IBAN o elige una cuenta con detecciones.")
        return
    src = get_source()
    try:
        txs = src.account_transactions(iban)
        edges = src.neighbours(iban)
    except Exception as error:  # noqa: BLE001
        st.error(f"No se pudo consultar el grafo: {type(error).__name__}: {error}")
        return
    if txs.empty:
        st.warning("La cuenta no aparece en el grafo.")
        return
    mine = det[det["account"] == iban] if not det.empty else det
    sent, recv = txs[txs["direction"] == "enviada"], txs[txs["direction"] == "recibida"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Detecciones", len(mine))
    c2.metric("Enviado", money(sent["amount"].sum()))
    c3.metric("Recibido", money(recv["amount"].sum()))
    c4.metric("Contrapartes", txs["counterparty"].nunique())

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Red de transferencias")
        if edges.empty:
            st.caption("Sin relaciones agregadas.")
        else:
            st.plotly_chart(graph_figure(iban, edges), width="stretch")
            st.caption("Rojo: la cuenta investigada. El grosor de cada línea es proporcional al importe total.")
    with right:
        st.subheader("Detecciones de la cuenta")
        if mine.empty:
            st.caption("Ninguna.")
        else:
            st.dataframe(fmt_detections(mine)[["detected_at", "typology", "severity", "amount"]].rename(columns={
                "detected_at": "Fecha", "typology": "Tipología", "severity": "Gravedad", "amount": "Importe (€)"}),
                hide_index=True, width="stretch",
                column_config={"Fecha": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm"),
                               "Importe (€)": st.column_config.NumberColumn(format="%.2f")})
    st.subheader("Transacciones")
    st.dataframe(txs.rename(columns={"transaction_id": "ID", "timestamp": "Fecha", "direction": "Sentido",
                                     "counterparty": "Contraparte", "amount": "Importe (€)", "type": "Tipo",
                                     "category": "Categoría"}),
                 hide_index=True, width="stretch", height=320,
                 column_config={"Importe (€)": st.column_config.NumberColumn(format="%.2f")})


def page_sistema(det):
    st.title("Estado del sistema")
    src = get_source()
    for key, value in src.status().items():
        st.markdown(f"**{key}:** {value}")
    st.markdown(f"**Detecciones leídas:** {len(det)}")
    st.divider()
    st.caption("La sección Casos muestra los tickets que publica el alert-engine (topic de casos); las secciones "
               "Detecciones y Cuenta siguen mostrando las detecciones tal como las publica el detector.")


# ------------------------------------------------------------------ navegación
PAGES = {"Resumen": page_resumen, "Casos": page_casos, "Detecciones": page_detecciones, "Cuenta": page_cuenta, "Sistema": page_sistema}
st.session_state.setdefault("pagina", "Resumen")

with st.sidebar:
    st.markdown("### 🛡️ AML Detect")
    page = st.radio("Sección", list(PAGES), key="pagina", label_visibility="collapsed")
    st.divider()
    st.caption(f"Origen: {get_source().label}")
    if st.button("Actualizar datos"):
        st.cache_data.clear()
        st.rerun()

if settings.demo:
    st.warning("Modo demo: las detecciones y los casos se simulan a partir de las etiquetas del dataset. "
               "No son la salida del detector ni del alert-engine.", icon="⚠️")

try:
    detections = load_detections(get_source().name)
except Exception as error:  # noqa: BLE001
    st.error(f"No se pudo leer Kafka: {type(error).__name__}: {error}")
    detections = pd.DataFrame(columns=["detection_id", "detected_at", "typology", "severity", "account",
                                       "rule", "transaction_id", "amount", "tx_amount", "nameDest", "evidence"])
PAGES[page](detections)
