from html import escape

import networkx as nx
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from gui import explain, fmt
from gui.config import Settings
from gui.data import alerts_frame, build_source, cases_frame, load_labels

st.set_page_config(page_title="AML Detect · Monitorización transaccional", layout="wide")

# Paleta sobria: azul marino corporativo, grises neutros y un único acento cálido por nivel de riesgo
NAVY, INK, MUTED, LINE = "#1F3B73", "#0B1F3A", "#5B6B82", "#D9DEE5"
TYPOLOGY_COLORS = {"structuring": "#1F3B73", "layering": "#2F7F86", "integration": "#B08D57"}
PRIORITY_COLORS = {"critical": "#9B2226", "high": "#C2620C", "medium": "#A8871A", "low": "#7A8699"}
PRIORITY_STYLE = {"critical": ("#F6E3E3", "#8A1C1C"), "high": ("#FBEBDC", "#8A4510"),
                  "medium": ("#F8F1D8", "#6E5A12"), "low": ("#EEF1F5", "#4A5568")}
STATUS_STYLE = {"escalated": ("#E3EAF6", "#1F3B73"), "open": ("#EEF1F5", "#4A5568"), "closed": ("#E5F2EA", "#1E6B3A")}
FONT = "Inter, 'Segoe UI', 'Helvetica Neue', Arial, sans-serif"

CSS = f"""
<style>
#MainMenu, footer {{visibility: hidden;}}
.block-container {{padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1480px;}}
h1, h2, h3, h4 {{color: {INK}; letter-spacing: -0.01em;}}
.aml-header {{border-bottom: 1px solid {LINE}; padding-bottom: .9rem; margin-bottom: 1.3rem;}}
.aml-eyebrow {{font-size: .7rem; letter-spacing: .14em; text-transform: uppercase; color: {MUTED}; font-weight: 600;}}
.aml-title {{font-size: 1.7rem; font-weight: 650; color: {INK}; margin: .2rem 0 .25rem 0; line-height: 1.2;}}
.aml-subtitle {{color: {MUTED}; font-size: .93rem;}}
.aml-section {{font-size: .76rem; letter-spacing: .1em; text-transform: uppercase; color: {NAVY}; font-weight: 700;
               border-bottom: 1px solid #E3E7ED; padding-bottom: .35rem; margin: 1.5rem 0 .75rem 0;}}
.aml-case-title {{font-size: 1.25rem; font-weight: 650; color: {INK}; margin: .2rem 0 .4rem 0;}}
.aml-meta {{color: {MUTED}; font-size: .84rem; margin-bottom: .6rem;}}
.aml-badge {{display: inline-block; padding: .14rem .6rem; border-radius: 3px; font-size: .74rem; font-weight: 600;
             letter-spacing: .04em; text-transform: uppercase; margin-right: .4rem; vertical-align: middle;}}
.aml-figure {{display: inline-block; margin-right: 1.4rem; color: {INK}; font-size: .9rem;}}
.aml-figure b {{font-weight: 650;}}
.aml-statement {{background: #F3F5F8; border-left: 3px solid {NAVY}; padding: .75rem 1rem; color: #1B2433;
                 margin: .3rem 0 .8rem 0; font-size: .95rem;}}
.aml-action {{background: #FFFFFF; border: 1px solid {LINE}; border-left: 3px solid #B08D57; padding: .75rem 1rem;
              color: #1B2433; margin: .3rem 0 .8rem 0;}}
.aml-note {{color: {MUTED}; font-size: .82rem;}}
div[data-testid="stMetric"] {{background: #FFFFFF; border: 1px solid {LINE}; border-left: 3px solid {NAVY};
                              border-radius: 3px; padding: .7rem 1rem;}}
[data-testid="stMetricLabel"], [data-testid="stMetricLabel"] * {{font-size: .7rem !important; text-transform: uppercase;
                                                                 letter-spacing: .07em; color: {MUTED} !important;}}
code {{color: {NAVY} !important; background: #EEF1F5 !important;}}
.aml-caution {{background: #FBF7EE; border: 1px solid #EADFC6; border-left: 3px solid #B08D57; padding: .75rem 1rem;
               color: #4A3B1C; margin: .2rem 0 1rem 0; font-size: .9rem;}}
div[data-testid="stMetricValue"] {{font-size: 1.45rem; color: {INK}; font-weight: 600;}}
div[data-testid="stExpander"] details {{border-radius: 3px;}}
section[data-testid="stSidebar"] .aml-brand {{font-size: 1.15rem; font-weight: 700; letter-spacing: .02em; color: #FFFFFF;}}
section[data-testid="stSidebar"] .aml-brand-sub {{font-size: .72rem; letter-spacing: .1em; text-transform: uppercase;
                                                  color: #9FB3CF; margin-bottom: 1rem;}}
</style>
"""
st.markdown(CSS, unsafe_allow_html=True)

settings = Settings.from_env()


@st.cache_resource
def get_source():
    return build_source(settings)


@st.cache_data(ttl=settings.cache_seconds, show_spinner="Cargando alertas…")
def load_alerts(source_name):
    return get_source().alerts()


@st.cache_data(ttl=settings.cache_seconds, show_spinner="Cargando casos…")
def load_cases(source_name):
    return get_source().cases()


@st.cache_data(ttl=settings.cache_seconds, show_spinner="Cargando operaciones…")
def load_operations(source_name, ids):
    return get_source().operations(list(ids))


@st.cache_data(show_spinner="Cargando etiquetas del dataset…")
def load_dataset_labels(samples_dir):
    return load_labels(samples_dir)


def prio(value):
    return explain.PRIORITY_LABEL.get(value, value)


def status(value):
    return explain.STATUS_LABEL.get(value, value)


def header(title, subtitle=""):
    st.markdown(f'<div class="aml-header"><div class="aml-eyebrow">AML Detect · Monitorización transaccional</div>'
                f'<div class="aml-title">{escape(title)}</div><div class="aml-subtitle">{escape(subtitle)}</div></div>',
                unsafe_allow_html=True)


def section(text):
    st.markdown(f'<div class="aml-section">{escape(text)}</div>', unsafe_allow_html=True)


def badge(text, colors):
    bg, fg = colors
    return f'<span class="aml-badge" style="background:{bg};color:{fg}">{escape(str(text))}</span>'


def prio_badge(value):
    return badge(prio(value), PRIORITY_STYLE.get(value, PRIORITY_STYLE["low"]))


def status_badge(value):
    return badge(status(value), STATUS_STYLE.get(value, STATUS_STYLE["open"]))


def statement(text, css="aml-statement"):
    st.markdown(f'<div class="{css}">{escape(str(text))}</div>', unsafe_allow_html=True)


def caution(text):
    st.markdown(f'<div class="aml-caution">{escape(str(text))}</div>', unsafe_allow_html=True)


def note(text):
    st.markdown(f'<div class="aml-note">{escape(str(text))}</div>', unsafe_allow_html=True)


# Colores de celda para las columnas de prioridad, estado y cumplimiento
_LABEL_STYLE = {explain.PRIORITY_LABEL[k]: v for k, v in PRIORITY_STYLE.items()}
_LABEL_STYLE.update({explain.STATUS_LABEL[k]: v for k, v in STATUS_STYLE.items()})
_LABEL_STYLE.update({"Sí": ("#E5F2EA", "#1E6B3A"), "No": ("#F6E3E3", "#8A1C1C")})


def _cell_style(value):
    colors = _LABEL_STYLE.get(value)
    return f"background-color: {colors[0]}; color: {colors[1]}; font-weight: 600" if colors else ""


PLOT_CONFIG = {"displayModeBar": False}


def style_fig(fig, height, title=None):
    fig.update_layout(template="simple_white", height=height, separators=",.",
                      font=dict(family=FONT, size=12, color="#1B2433"),
                      title=dict(text=title, font=dict(size=13, color=INK), x=0, xanchor="left") if title else None,
                      margin=dict(l=0, r=10, t=40 if title else 10, b=0), legend_title_text="",
                      plot_bgcolor="#FFFFFF", paper_bgcolor="#FFFFFF")
    fig.update_xaxes(showline=True, linecolor=LINE, tickcolor=LINE, gridcolor="#EEF1F5")
    fig.update_yaxes(showline=True, linecolor=LINE, tickcolor=LINE, gridcolor="#EEF1F5")
    return fig


def typ(value):
    return explain.TYPOLOGY_LABEL.get(value, value)


def show_table(frame, formats=None, **kwargs):
    """Tabla con cifras en formato español; los valores subyacentes siguen siendo numéricos."""
    styler = frame.style.format({k: v for k, v in (formats or {}).items() if k in frame.columns}, na_rep="—")
    coloured = [c for c in ("Prioridad", "Estado", "Cumple", "Cuenta con blanqueo") if c in frame.columns]
    if coloured:
        styler = styler.map(_cell_style, subset=coloured)
    return st.dataframe(styler, hide_index=True, width="stretch", **kwargs)


def kv_table(pairs, key=None):
    st.dataframe(pd.DataFrame(pairs, columns=["Dato", "Valor"]).astype(str), hide_index=True, width="stretch", key=key)


def spanish_detail(text):
    """Las alertas anteriores a la traducción guardan la gravedad en inglés ("gravedad medium")."""
    text = str(text or "")
    for raw, label in (("high", "alta"), ("medium", "media"), ("low", "baja")):
        text = text.replace(f"gravedad {raw}", f"gravedad {label}")
    return text


def operation_ids(alert):
    evidence = alert.get("evidence") or {}
    return evidence.get("operaciones") or ([alert["transaction_id"]] if alert.get("transaction_id") else [])


# ------------------------------------------------------------------ explicación de una alerta
def render_alert(alert, key):
    src = get_source()
    evidence = alert.get("evidence") or {}
    context = alert.get("context") or {}
    info = explain.rule_info(alert.get("rule"))
    ids = operation_ids(alert)
    ops = load_operations(src.name, tuple(ids))

    st.markdown(f'<div class="aml-case-title">{escape(typ(alert["typology"]))} '
                f'{prio_badge(alert["priority"])}</div>'
                f'<div class="aml-meta">Regla {escape(str(alert["rule"]))} · fase de '
                f'{escape(explain.STAGE_LABEL.get(alert["aml_stage"], "—").lower())} · {alert["risk_score"]} puntos · '
                f'ocurrida el {fmt.when(alert["occurred_at"])}</div>', unsafe_allow_html=True)

    sentence, checks = explain.explain_detection(alert["typology"], evidence, ops)
    section("1. Por qué se ha detectado")
    statement(sentence)
    if checks:
        show_table(pd.DataFrame(checks), key=f"{key}_checks")
    note(f"Qué busca la regla: {info['what']}")

    section(f"2. Operaciones que componen la detección ({len(ids)})")
    if ops.empty:
        st.caption("Las operaciones no están disponibles en el registro.")
    else:
        view = pd.DataFrame({
            "": ops["transaction_id"].map(lambda t: "Disparo" if t == alert.get("transaction_id") else ""),
            "Operación": ops["transaction_id"],
            "Fecha": ops["timestamp"].map(fmt.when),
            "Fecha en el dataset": ops["source_timestamp"].map(lambda v: fmt.when(v) if v else "—"),
            "Tipo": ops["type"],
            "Importe": ops["amount"],
            "Destino": ops["nameDest"],
            "País contraparte": ops["counterparty_country"],
            "Alto riesgo": ops["counterparty_is_high_risk"].map(fmt.yes_no),
        })
        show_table(view, {"Importe": fmt.eur}, key=f"{key}_ops")
        if alert["typology"] in ("structuring", "layering") and not evidence.get("operaciones"):
            st.caption("Detección anterior a que el detector guardara la ventana completa: solo se conserva "
                       "la operación de disparo.")
        elif len(ops) > 1:
            st.caption(f"Suma de las operaciones: {fmt.eur(ops['amount'].sum())}. "
                       f"Destinos distintos: {fmt.integer(ops['nameDest'].nunique())}.")

    section("3. Por qué esta prioridad")
    factors = pd.DataFrame([{
        "Factor": explain.FACTOR_LABEL.get(f.get("factor"), f.get("factor")),
        "Puntos": f.get("weight"), "Detalle": spanish_detail(f.get("detail"))} for f in alert.get("risk_factors") or []])
    if not factors.empty:
        show_table(factors, key=f"{key}_factors")
    st.caption(alert.get("priority_reason") or explain.priority_reason(int(alert["risk_score"])))

    with st.expander("Contexto de la operación de disparo y trazabilidad"):
        kv_table([
            ("Destino", context.get("nameDest") or evidence.get("nameDest") or "—"),
            ("País de la cuenta", context.get("country") or "—"),
            ("País de la contraparte", context.get("counterparty_country") or "—"),
            ("Contraparte en la UE", fmt.yes_no(context.get("counterparty_is_eu"))),
            ("Contraparte en tercer país de alto riesgo", fmt.yes_no(context.get("counterparty_is_high_risk"))),
            ("Operación transfronteriza", fmt.yes_no(context.get("is_cross_border"))),
            ("Puntuación de riesgo del cliente (enriquecimiento)", fmt.number(context.get("customer_risk_score"), 1)),
        ], key=f"{key}_context")
        st.caption("La puntuación del cliente, la operativa transfronteriza y la contraparte fuera de la UE se "
                   "muestran como contexto pero no puntúan: en este dataset no distinguen el blanqueo de la "
                   "operativa normal (ver la página Reglas).")
        chain = [("Caso", alert.get("case_id") or "—"), ("Alerta", alert["alert_id"]),
                 ("Detección", alert["detection_id"]), ("Transacción de disparo", alert.get("transaction_id") or "—")]
        for label, collection, ident in (("Detección", "detections", alert["detection_id"]),
                                         ("Alerta", "alerts", alert["alert_id"])):
            meta = src.provenance(collection, ident)
            if meta:
                chain.append((f"Origen de la {label.lower()} en Kafka",
                              f"{meta.get('topic')} · partición {meta.get('partition')} · offset {meta.get('offset')} · "
                              f"guardada el {fmt.when(meta.get('persisted_at'), seconds=True)}"))
        kv_table(chain, key=f"{key}_chain")


# ------------------------------------------------------------------ gráficos
def network_figure(center, edges, flagged=()):
    flagged = set(flagged)
    g = nx.DiGraph()
    for e in edges.itertuples():
        g.add_edge(e.src, e.dst, count=e.count, total=e.total_amount)
    pos = nx.spring_layout(g, seed=7, k=0.9)
    fig = go.Figure()
    for u, v, d in g.edges(data=True):
        hot = u == center and v in flagged
        x0, y0, x1, y1 = *pos[u], *pos[v]
        fig.add_trace(go.Scatter(
            x=[x0, x1, None], y=[y0, y1, None], mode="lines", showlegend=False, hoverinfo="text",
            line=dict(width=1.5 + min(6, d["total"] / 20000), color="#9B2226" if hot else "#C7CED8"),
            text=f"{u} → {v}<br>{fmt.integer(d['count'])} operaciones · {fmt.eur(d['total'])}"))
        fig.add_annotation(x=x1, y=y1, ax=x0, ay=y0, xref="x", yref="y", axref="x", ayref="y", showarrow=True,
                           arrowhead=2, arrowsize=1, arrowwidth=1, arrowcolor="#9B2226" if hot else "#9AA6B8",
                           standoff=8, text="")
    nodes = list(g.nodes)
    color = ["#9B2226" if n == center else "#C2620C" if n in flagged else NAVY for n in nodes]
    size = [24 if n == center else 15 if n in flagged else 10 for n in nodes]
    fig.add_trace(go.Scatter(x=[pos[n][0] for n in nodes], y=[pos[n][1] for n in nodes], mode="markers",
                             marker=dict(size=size, color=color, line=dict(width=1, color="#FFFFFF")),
                             text=nodes, hoverinfo="text", showlegend=False))
    fig.update_layout(height=460, margin=dict(l=0, r=0, t=10, b=0), xaxis=dict(visible=False),
                      yaxis=dict(visible=False), plot_bgcolor="#FFFFFF", paper_bgcolor="#FFFFFF",
                      font=dict(family=FONT, size=12))
    return fig


def breakdown_figure(items, total):
    labels = [explain.FACTOR_LABEL.get(i["component"], i["component"]).replace(" ", "<br>", 1) for i in items] + ["Puntuación"]
    fig = go.Figure(go.Waterfall(
        x=labels, y=[i["points"] for i in items] + [total], measure=["relative"] * len(items) + ["total"],
        text=[f"{i['points']:+d}" for i in items] + [str(total)], textposition="outside",
        connector=dict(line=dict(color="#C7CED8")), increasing=dict(marker=dict(color=NAVY)),
        decreasing=dict(marker=dict(color="#9AA6B8")), totals=dict(marker=dict(color=INK))))
    for name, threshold in explain.PRIORITY_THRESHOLDS:
        fig.add_hline(y=threshold, line_dash="dot", line_color=PRIORITY_COLORS[name],
                      annotation_text=f"{explain.PRIORITY_LABEL[name]} ≥ {threshold}", annotation_position="right")
    style_fig(fig, 300)
    fig.update_layout(margin=dict(l=0, r=110, t=20, b=0), yaxis=dict(range=[0, 110], title="Puntos"), showlegend=False)
    fig.update_xaxes(tickangle=0)
    return fig


# ------------------------------------------------------------------ páginas
def page_resumen(alerts, cases):
    header("Resumen", "Visión de conjunto de las alertas y los casos generados por el sistema.")
    if alerts.empty:
        st.info("Todavía no hay alertas. Lanza el inyector y comprueba que el detector y el alert-engine están en marcha.")
        return
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Alertas", fmt.integer(len(alerts)))
    c2.metric("Casos", fmt.integer(len(cases)))
    c3.metric("Casos críticos o altos", fmt.integer(cases["priority"].isin(["critical", "high"]).sum()) if not cases.empty else "0")
    c4.metric("Casos escalados", fmt.integer((cases["status"] == "escalated").sum()) if not cases.empty else "0")
    c5.metric("Importe señalado", fmt.eur(cases["amount_flagged"].sum(), 0) if not cases.empty else "—")

    left, right = st.columns(2)
    by_typ = alerts.groupby("typology").size().reset_index(name="n")
    by_typ["Tipología"] = by_typ["typology"].map(typ)
    fig = px.bar(by_typ, x="n", y="Tipología", orientation="h", color="typology", color_discrete_map=TYPOLOGY_COLORS,
                 labels={"n": "Alertas", "Tipología": ""})
    style_fig(fig, 300, "Alertas por tipología").update_layout(showlegend=False)
    left.plotly_chart(fig, width="stretch", config=PLOT_CONFIG)
    if not cases.empty:
        by_prio = cases.groupby(["priority", "status"]).size().reset_index(name="n")
        by_prio["Prioridad"] = by_prio["priority"].map(lambda p: explain.PRIORITY_LABEL.get(p, p))
        by_prio["Estado"] = by_prio["status"].map(lambda s: explain.STATUS_LABEL.get(s, s))
        order = [explain.PRIORITY_LABEL[p] for p in ("critical", "high", "medium", "low")]
        fig2 = px.bar(by_prio, x="Prioridad", y="n", color="Estado", category_orders={"Prioridad": order},
                      labels={"n": "Casos", "Prioridad": ""},
                      color_discrete_map={"Escalado": NAVY, "Abierto": "#9FB3CF", "Cerrado": "#7A8699"})
        style_fig(fig2, 300, "Casos por prioridad y estado")
        right.plotly_chart(fig2, width="stretch", config=PLOT_CONFIG)

        section("Cola de trabajo: los 10 casos más prioritarios")
        top = cases.head(10)
        show_table(pd.DataFrame({
            "Prioridad": top["priority"].map(prio), "Puntos": top["risk_score"], "Estado": top["status"].map(status),
            "Cuenta": top["account"], "Tipologías": top["typologies"].map(lambda ts: ", ".join(typ(t) for t in ts or [])),
            "Alertas": top["alert_count"], "Importe señalado": top["amount_flagged"]}),
            {"Importe señalado": fmt.eur})
        st.caption("Abre la sección Casos para ver el fundamento de cada uno.")


def case_breakdown(case):
    items = case.get("score_breakdown")
    if isinstance(items, list) and items:
        return items
    alerts = [{**a, "alert_id": a.get("alert_id")} for a in case.get("alerts") or []]
    return explain.case_breakdown(alerts) if alerts else []


def page_casos(alerts, cases):
    header("Casos", "Cola de investigación ordenada por prioridad y puntuación. Selecciona un caso para ver su justificación.")
    if cases.empty:
        st.info("Todavía no hay casos. Comprueba que el alert-engine está en marcha.")
        return
    f1, f2, f3 = st.columns([2, 2, 3])
    prios = f1.multiselect("Prioridad", list(explain.PRIORITY_LABEL), format_func=lambda x: explain.PRIORITY_LABEL[x],
                           placeholder="Todas")
    states = f2.multiselect("Estado", list(explain.STATUS_LABEL), format_func=lambda x: explain.STATUS_LABEL[x],
                            placeholder="Todos")
    text = f3.text_input("Cuenta (IBAN o parte)", key="casos_cuenta")
    view = cases
    if prios:
        view = view[view["priority"].isin(prios)]
    if states:
        view = view[view["status"].isin(states)]
    if text:
        view = view[view["account"].str.contains(text.strip(), case=False, na=False)]
    st.caption(f"{fmt.integer(len(view))} casos, ordenados por prioridad y puntuación. Selecciona uno para ver por qué existe.")
    shown = pd.DataFrame({
        "Prioridad": view["priority"].map(prio), "Puntos": view["risk_score"], "Estado": view["status"].map(status),
        "Cuenta": view["account"], "Tipologías": view["typologies"].map(lambda ts: ", ".join(typ(t) for t in ts or [])),
        "Alertas": view["alert_count"], "Importe señalado": view["amount_flagged"],
        "Última actividad": view["last_activity_at"]})
    event = show_table(shown, {"Importe señalado": fmt.eur, "Última actividad": fmt.when}, height=320,
                       on_select="rerun", selection_mode="single-row",
                       column_config={"Puntos": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%d")})
    rows = event.selection.rows if event and event.selection else []
    if not rows:
        return
    st.divider()
    render_case(view.iloc[rows[0]].to_dict(), alerts)


def render_case(case, alerts):
    cid = case["case_id"]
    st.markdown(
        f'<div class="aml-case-title">{escape(case["summary"] or case["case_id"])}</div>'
        f'<div style="margin-bottom:.5rem">{prio_badge(case["priority"])}{status_badge(case["status"])}</div>'
        f'<div style="margin-bottom:.4rem">'
        f'<span class="aml-figure">Puntuación <b>{case["risk_score"]}</b> / 100</span>'
        f'<span class="aml-figure">Alertas <b>{fmt.integer(case["alert_count"])}</b></span>'
        f'<span class="aml-figure">Importe señalado <b>{fmt.eur(case["amount_flagged"])}</b></span></div>'
        f'<div class="aml-meta">Caso {escape(cid)} · versión {int(case["version"])} · actividad del '
        f'{fmt.when(case["first_activity_at"])} al {fmt.when(case["last_activity_at"])}</div>',
        unsafe_allow_html=True)

    left, right = st.columns([3, 2])
    with left:
        section("Por qué esta prioridad")
        items = case_breakdown(case)
        if items:
            st.plotly_chart(breakdown_figure(items, int(case["risk_score"])), width="stretch", key=f"{cid}_waterfall", config=PLOT_CONFIG)
            show_table(pd.DataFrame([{"Componente": explain.FACTOR_LABEL.get(i["component"], i["component"]),
                                      "Puntos": i["points"], "Detalle": i["detail"]} for i in items]), key=f"{cid}_breakdown")
        note(case.get("priority_reason") or explain.priority_reason(int(case["risk_score"])))
    with right:
        section("Por qué este estado")
        statement(case.get("status_reason") or ("Escalado: más de una tipología o prioridad crítica."
                                               if case["status"] == "escalated" else "Abierto: una sola tipología."))
        section("Acción recomendada")
        statement(case["recommended_action"] or "Sin acción recomendada.", css="aml-action")
        st.button("Investigar esta cuenta →", key=f"{cid}_cuenta", on_click=open_account, args=(case["account"],))

    section("Fundamento")
    for line in case["rationale"] or []:
        st.markdown(f"- {line}")

    mine = alerts[alerts["alert_id"].isin(case["alert_ids"] or [])].sort_values("occurred_at")
    if not mine.empty:
        section("Cronología de las alertas")
        timeline = mine.assign(Tipología=mine["typology"].map(typ), Fase=mine["aml_stage"].map(explain.STAGE_LABEL.get),
                               Importe=mine["amount"].map(fmt.eur), Fecha=mine["occurred_at"].dt.tz_convert(fmt.TZ))
        fig = px.scatter(timeline, x="Fecha", y="Fase", color="typology", color_discrete_map=TYPOLOGY_COLORS,
                         size=[18] * len(timeline), hover_data={"Importe": True, "typology": False, "Tipología": True},
                         category_orders={"Fase": [explain.STAGE_LABEL[s] for s in explain.STAGE_ORDER]})
        style_fig(fig, 220).update_layout(showlegend=False, yaxis_title="", xaxis_title="")
        fig.update_xaxes(tickformat="%d/%m/%Y %H:%M")
        fig.update_traces(marker=dict(line=dict(width=1, color="#FFFFFF"), opacity=.95))
        st.plotly_chart(fig, width="stretch", key=f"{cid}_timeline", config=PLOT_CONFIG)

        section("Alertas del caso")
        note("Despliega cada alerta para ver su justificación completa.")
        for i, alert in enumerate(mine.to_dict("records")):
            with st.expander(f"{fmt.when(alert['occurred_at'])} · {typ(alert['typology'])} · "
                             f"prioridad {prio(alert['priority']).lower()} · {fmt.eur(alert['amount'])}"):
                render_alert(alert, key=f"{cid}_{alert['alert_id']}")

        section("Red de la cuenta")
        flagged = set()
        for alert in mine.to_dict("records"):
            ops = load_operations(get_source().name, tuple(operation_ids(alert)))
            flagged |= set(ops["nameDest"].dropna()) if not ops.empty else set()
        try:
            edges = get_source().case_network(case["account"], sorted(flagged))
        except Exception as error:  # noqa: BLE001
            st.warning(f"No se pudo consultar el grafo: {type(error).__name__}")
            edges = pd.DataFrame()
        if edges.empty:
            st.caption("Sin relaciones en el grafo.")
        else:
            st.plotly_chart(network_figure(case["account"], edges, flagged), width="stretch", key=f"{cid}_network", config=PLOT_CONFIG)
            note("Granate: la cuenta del caso. Ocre y flechas granates: destinos de las operaciones señaladas. "
                       "Gris: resto de relaciones de la cuenta y, desde los destinos señalados, el salto siguiente. "
                       "El grosor es proporcional al importe total transferido.")


def page_alertas(alerts):
    header("Alertas", "Una alerta por detección, con la justificación de la regla que la activó.")
    if alerts.empty:
        st.info("No hay alertas que mostrar.")
        return
    f1, f2, f3, f4 = st.columns([2, 2, 3, 3])
    typs = f1.multiselect("Tipología", sorted(alerts["typology"].dropna().unique()), format_func=typ, placeholder="Todas")
    prios = f2.multiselect("Prioridad", list(explain.PRIORITY_LABEL), format_func=lambda x: explain.PRIORITY_LABEL[x],
                           placeholder="Todas")
    dmin = alerts["occurred_at"].min().tz_convert(fmt.TZ).date()
    dmax = alerts["occurred_at"].max().tz_convert(fmt.TZ).date()
    rango = f3.date_input("Fechas", (dmin, dmax), min_value=dmin, max_value=dmax, format="DD/MM/YYYY")
    text = f4.text_input("Cuenta (IBAN o parte)")
    view = alerts
    if typs:
        view = view[view["typology"].isin(typs)]
    if prios:
        view = view[view["priority"].isin(prios)]
    if isinstance(rango, tuple) and len(rango) == 2:
        dates = view["occurred_at"].dt.tz_convert(fmt.TZ).dt.date
        view = view[(dates >= rango[0]) & (dates <= rango[1])]
    if text:
        view = view[view["account"].str.contains(text.strip(), case=False, na=False)]
    st.caption(f"{fmt.integer(len(view))} alertas. Una alerta por detección. Importe: acumulado de la ventana en "
               "fraccionamiento y estratificación; importe de la operación en integración.")
    shown = pd.DataFrame({
        "Fecha": view["occurred_at"], "Tipología": view["typology"].map(typ), "Prioridad": view["priority"].map(prio),
        "Puntos": view["risk_score"], "Cuenta": view["account"], "Importe": view["amount"], "Regla": view["rule"],
        "Caso": view["case_id"]})
    event = show_table(shown, {"Importe": fmt.eur, "Fecha": fmt.when}, height=340, on_select="rerun",
                       selection_mode="single-row")
    rows = event.selection.rows if event and event.selection else []
    if not rows:
        st.caption("Selecciona una alerta para ver su justificación.")
        return
    alert = view.iloc[rows[0]].to_dict()
    st.divider()
    render_alert(alert, key="alerta")
    st.button("Investigar esta cuenta →", on_click=open_account, args=(alert["account"],))


def open_account(iban):
    st.session_state["cuenta_input"] = iban
    st.session_state["pagina"] = "Cuenta"


def page_cuenta(alerts, cases):
    header("Cuenta", "Actividad, relaciones, casos y alertas de una cuenta.")
    options = list(alerts["account"].dropna().unique()) if not alerts.empty else []
    typed = st.text_input("IBAN de la cuenta", key="cuenta_input", placeholder="ES0955127736731093837369")
    picked = st.selectbox("…o elige una cuenta con alertas", [""] + options, format_func=lambda x: x or "—") if options else ""
    iban = picked or typed.strip()
    if not iban:
        st.caption("Escribe un IBAN o elige una cuenta con alertas.")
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
    mine = alerts[alerts["account"] == iban] if not alerts.empty else alerts
    my_cases = cases[cases["account"] == iban] if not cases.empty else cases
    sent, recv = txs[txs["direction"] == "enviada"], txs[txs["direction"] == "recibida"]
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Casos", fmt.integer(len(my_cases)))
    c2.metric("Alertas", fmt.integer(len(mine)))
    c3.metric("Enviado", fmt.eur(sent["amount"].sum(), 0))
    c4.metric("Recibido", fmt.eur(recv["amount"].sum(), 0))
    c5.metric("Contrapartes", fmt.integer(txs["counterparty"].nunique()))

    if not my_cases.empty:
        section("Casos de la cuenta")
        show_table(pd.DataFrame({"Caso": my_cases["case_id"], "Prioridad": my_cases["priority"].map(prio),
                                 "Estado": my_cases["status"].map(status), "Resumen": my_cases["summary"]}))
    left, right = st.columns([3, 2])
    with left:
        section("Red de transferencias")
        if edges.empty:
            st.caption("Sin relaciones agregadas.")
        else:
            st.plotly_chart(network_figure(iban, edges), width="stretch", config=PLOT_CONFIG)
            note("Granate: la cuenta investigada. El grosor de cada línea es proporcional al importe total.")
    with right:
        section("Alertas de la cuenta")
        if mine.empty:
            st.caption("Ninguna.")
        else:
            show_table(pd.DataFrame({"Fecha": mine["occurred_at"], "Tipología": mine["typology"].map(typ),
                                     "Prioridad": mine["priority"].map(prio), "Importe": mine["amount"]}),
                       {"Fecha": fmt.when, "Importe": fmt.eur})
    section("Transacciones")
    show_table(pd.DataFrame({"Operación": txs["transaction_id"], "Fecha": txs["timestamp"], "Sentido": txs["direction"],
                             "Contraparte": txs["counterparty"], "Importe": txs["amount"], "Tipo": txs["type"],
                             "Categoría": txs["category"]}),
               {"Fecha": fmt.when, "Importe": fmt.eur}, height=320)


def page_reglas():
    header("Reglas y modelo de puntuación", "Qué detecta el sistema, cuándo una alerta sube de prioridad y cuándo un caso se escala.")
    st.markdown("Cada decisión del sistema se toma con reglas explícitas y parámetros fijos. Esta página recoge "
                "**qué** se detecta, **cuándo** una alerta sube de prioridad y **cuándo** un caso se escala.")
    st.markdown("Recorrido de un evento: transacción → **detección** (detector, una por regla que se cumple) → "
                "**alerta** (alert-engine, una por detección, con puntuación) → **caso** (alertas de la misma cuenta "
                f"separadas como mucho {explain.CASE_WINDOW_DAYS} días en tiempo del evento).")

    section("1. Reglas de detección")
    for rule, info in explain.RULES.items():
        stage = explain.STAGE_LABEL[explain.STAGES[info["typology"]]]
        with st.expander(f"{typ(info['typology'])} · regla {rule} · fase de {stage.lower()} · gravedad "
                         f"{explain.SEVERITY_LABEL[info['severity']].lower()}", expanded=False):
            st.markdown(f"**Qué detecta.** {info['what']}")
            st.markdown("**Condiciones (todas deben cumplirse):**")
            for cond in info["conditions"]:
                st.markdown(f"- {cond}")
            st.markdown(f"**Diseño.** {info['why']}")
            st.markdown(f"**Limitación conocida.** {info['limits']}")
    st.caption("Los umbrales son los valores por defecto del detector y se pueden cambiar con variables de entorno. "
               "Cada detección guarda los umbrales con los que se evaluó, de modo que su justificación no depende "
               "de la configuración actual.")

    section("2. Puntuación de una alerta")
    show_table(pd.DataFrame([
        {"Factor": "Gravedad de la regla: alta", "Puntos": explain.SEVERITY_BASE["high"]},
        {"Factor": "Gravedad de la regla: media", "Puntos": explain.SEVERITY_BASE["medium"]},
        {"Factor": "Gravedad de la regla: baja", "Puntos": explain.SEVERITY_BASE["low"]},
        {"Factor": "Contraparte en tercer país de alto riesgo", "Puntos": explain.HIGH_RISK_COUNTRY_WEIGHT},
    ]))
    st.caption("Otros indicadores del enriquecimiento (puntuación de riesgo del cliente, operativa transfronteriza, "
               "contraparte fuera de la UE) se descartaron porque en este dataset no separan el blanqueo de la "
               "operativa normal. Se muestran como contexto, pero no puntúan.")

    section("3. Puntuación y estado de un caso")
    show_table(pd.DataFrame([
        {"Componente": "Alerta más grave del caso", "Puntos": "su puntuación"},
        {"Componente": "Cada tipología adicional", "Puntos": f"+{explain.EXTRA_TYPOLOGY_WEIGHT}"},
        {"Componente": "Cada alerta adicional", "Puntos": f"+{explain.EXTRA_ALERT_WEIGHT} (máximo +{explain.EXTRA_ALERT_CAP})"},
        {"Componente": "Límite", "Puntos": "100"},
    ]))
    st.markdown("- **Prioridad:** " + ", ".join(f"{explain.PRIORITY_LABEL[n].lower()} ≥ {t}"
                                                  for n, t in explain.PRIORITY_THRESHOLDS) + ", baja por debajo de 40. "
                "Si las alertas cubren las tres fases del ciclo (colocación, estratificación e integración), la "
                "prioridad es crítica con independencia de la puntuación.")
    st.markdown("- **Estado:** el caso se **escala** cuando la cuenta activa más de una tipología o la prioridad es "
                "crítica; si no, queda **abierto**.")
    st.markdown("- **Por qué:** la correlación de tipologías distintas sobre una misma cuenta es la señal que mejor "
                "separa el blanqueo de la operativa normal en este dataset.")


def page_evaluacion(alerts, cases):
    header("Evaluación", "Contraste de los resultados con las etiquetas del conjunto de datos sintético.")
    caution("Esta página usa las etiquetas del dataset sintético, que no intervienen en la detección: sirve para "
            "validar el sistema, no para operar. En los modos de reproducción rate y accelerated las ventanas "
            "temporales abarcan más tráfico del real y las cifras difieren de las de referencia, que se calculan "
            "con las fechas originales.")
    labels = load_dataset_labels(str(settings.samples_dir))
    if labels.empty or alerts.empty:
        st.info("No hay etiquetas en samples/ o todavía no hay alertas.")
        return
    laundering = labels[labels["laundering"]]
    ingested = get_source().ingested(laundering["transaction_id"].tolist())
    present = laundering[laundering["transaction_id"].isin(ingested)]
    bad_accounts = set(present["nameOrig"])
    st.caption("Criterio (el mismo de la validación del alert-engine): una alerta o un caso es **acierto** si su "
               "cuenta tiene alguna operación etiquetada como blanqueo entre las transacciones ingeridas.")

    hits = alerts["account"].isin(bad_accounts)
    case_hits = cases["account"].isin(bad_accounts) if not cases.empty else pd.Series(dtype=bool)
    detected = bad_accounts & set(alerts["account"])
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Cuentas con blanqueo ingeridas", fmt.integer(len(bad_accounts)))
    c2.metric("…detectadas (cobertura)", fmt.pct(len(detected) / len(bad_accounts)) if bad_accounts else "—")
    c3.metric("Precisión de las alertas", fmt.pct(hits.mean()))
    c4.metric("Precisión de los casos", fmt.pct(case_hits.mean()) if not cases.empty else "—")

    def precision_by(frame, flags, column, label, mapper):
        out = (frame.assign(acierto=flags.values).groupby(column)["acierto"].agg(["size", "sum", "mean"]).reset_index())
        out[column] = out[column].map(mapper)
        return out.rename(columns={column: label, "size": "Total", "sum": "Aciertos", "mean": "Precisión"})

    left, right = st.columns(2)
    with left:
        section("Casos por prioridad")
        if not cases.empty:
            table = precision_by(cases, case_hits, "priority", "Prioridad", prio)
            show_table(table, {"Precisión": fmt.pct})
        section("Casos por estado")
        if not cases.empty:
            show_table(precision_by(cases, case_hits, "status", "Estado", status), {"Precisión": fmt.pct})
    with right:
        section("Alertas por regla")
        show_table(precision_by(alerts, hits, "rule", "Regla", str), {"Precisión": fmt.pct})
        section("Cobertura por tipología etiquetada")
        cover = []
        for label_typ, grp in present.groupby("typology"):
            accounts = set(grp["nameOrig"])
            same = accounts & set(alerts.loc[alerts["typology"] == label_typ, "account"])
            cover.append({"Tipología etiquetada": typ(label_typ), "Cuentas": len(accounts),
                          "Con alguna alerta": len(accounts & detected), "Con alerta de su tipología": len(same)})
        show_table(pd.DataFrame(cover))
    st.caption("La precisión por prioridad es la medida de si la priorización funciona: un analista que trabaje la "
               "cola de arriba abajo debería encontrar antes los casos reales.")

    with st.expander("Detalle por alerta"):
        tx_labels = labels.set_index("transaction_id")["laundering"]
        rows = []
        for a in alerts.to_dict("records"):
            ids = operation_ids(a)
            marked = sum(bool(tx_labels.get(t, False)) for t in ids)
            rows.append({"Alerta": a["alert_id"], "Tipología": typ(a["typology"]), "Prioridad": prio(a["priority"]),
                         "Cuenta con blanqueo": fmt.yes_no(a["account"] in bad_accounts),
                         "Operaciones etiquetadas": f"{marked} de {len(ids)}"})
        show_table(pd.DataFrame(rows))


def page_sistema(alerts, cases):
    header("Estado del sistema", "Origen de los datos y recuentos de cada almacén.")
    src = get_source()
    kv_table([(k, fmt.integer(v) if isinstance(v, (int, float)) else v) for k, v in src.status().items()])
    st.caption(f"Alertas leídas: {fmt.integer(len(alerts))} · casos leídos: {fmt.integer(len(cases))}. "
               "La interfaz lee el registro de MongoDB que escribe el persister y la red de transferencias de Neo4j.")


# ------------------------------------------------------------------ navegación
PAGES = {
    "Resumen": lambda a, c: page_resumen(a, c),
    "Casos": lambda a, c: page_casos(a, c),
    "Alertas": lambda a, c: page_alertas(a),
    "Cuenta": lambda a, c: page_cuenta(a, c),
    "Reglas": lambda a, c: page_reglas(),
    "Evaluación": lambda a, c: page_evaluacion(a, c),
    "Sistema": lambda a, c: page_sistema(a, c),
}
st.session_state.setdefault("pagina", "Resumen")

with st.sidebar:
    st.markdown('<div class="aml-brand">AML Detect</div>'
                '<div class="aml-brand-sub">Monitorización transaccional</div>', unsafe_allow_html=True)
    page = st.radio("Sección", list(PAGES), key="pagina", label_visibility="collapsed")
    st.divider()
    st.caption(f"Origen: {get_source().label}")
    if st.button("Actualizar datos"):
        st.cache_data.clear()
        st.rerun()

if settings.demo:
    caution("Modo demo: las detecciones, alertas y casos se simulan a partir de las etiquetas del dataset. "
               "No son la salida del detector ni del alert-engine.")

try:
    alerts_df = load_alerts(get_source().name)
    cases_df = load_cases(get_source().name)
except Exception as error:  # noqa: BLE001
    st.error(f"No se pudo leer MongoDB: {type(error).__name__}: {error}")
    alerts_df, cases_df = alerts_frame([]), cases_frame([])
PAGES[page](alerts_df, cases_df)
