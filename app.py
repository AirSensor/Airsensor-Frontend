# app.py — AWS IoT Core 실시간 대시보드

import os, json, time, pathlib, queue, uuid
from typing import List, Dict, Any

import pandas as pd
import numpy as np
import streamlit as st
import altair as alt
from streamlit_autorefresh import st_autorefresh
from dotenv import load_dotenv

from awscrt import io as awsio, mqtt
from awsiot import mqtt_connection_builder

# ──────────────────────────────────────────────────────────────────────────────
# 기본 설정
# ──────────────────────────────────────────────────────────────────────────────
load_dotenv()

ENDPOINT = os.getenv("AWS_IOT_ENDPOINT", "a3oedokc29sfh3-ats.iot.ap-southeast-2.amazonaws.com")
BASE_CLIENT_ID = os.getenv("AWS_IOT_BASE_CLIENT_ID", "dashboard")
CLIENT_ID = f"{BASE_CLIENT_ID}-{uuid.uuid4().hex[:8]}-{int(time.time())}"

DEFAULT_CA   = "node1-RootCA1.pem"
DEFAULT_CERT = "node1-cert.pem.crt"
DEFAULT_KEY  = "node1-private.pem.key"

SUB_DATA = "sensor/node_1/#"
MAX_LOG_LINES = 50

# ──────────────────────────────────────────────────────────────────────────────
# 전역 변수 (스레드 안전)
# ──────────────────────────────────────────────────────────────────────────────
if "rx_queue_global" not in st.session_state:
    st.session_state.rx_queue_global = queue.Queue()
if "log_queue_global" not in st.session_state:
    st.session_state.log_queue_global = queue.Queue()

RX_QUEUE = st.session_state.rx_queue_global
LOG_QUEUE = st.session_state.log_queue_global

# ──────────────────────────────────────────────────────────────────────────────
# Streamlit 페이지 설정
# ──────────────────────────────────────────────────────────────────────────────
st.set_page_config(page_title="IoT Live Dashboard", layout="wide")
st.title("IoT Live Dashboard")

st.markdown(
    """
    <style>
    .block-container {
        max-width: 1800px;
        padding-left: 2rem;
        padding-right: 2rem;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

# ──────────────────────────────────────────────────────────────────────────────
# 세션 상태 초기화
# ──────────────────────────────────────────────────────────────────────────────
default_states = {
    "mqtt_connected": False,
    "mqtt_conn": None,
    "rows": [],
    "connection_log": [],
}
for key, default in default_states.items():
    if key not in st.session_state:
        st.session_state[key] = default

# ──────────────────────────────────────────────────────────────────────────────
# 경로 유틸
# ──────────────────────────────────────────────────────────────────────────────
def _abs(p: str) -> str:
    if not p:
        return p
    if os.path.isabs(p) and os.path.exists(p):
        return p
    here = pathlib.Path(__file__).parent.resolve()
    for cand in [p, os.path.join(os.getcwd(), p), str(here / p), str(here / "certs" / p)]:
        if os.path.exists(cand):
            return cand
    return p

def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())

def log_message(msg: str) -> None:
    """스레드 안전한 로그 (큐 사용)"""
    try:
        LOG_QUEUE.put(f"[{_now()}] {msg}")
    except:
        print(f"[{_now()}] {msg}")

# ──────────────────────────────────────────────────────────────────────────────
# MQTT 콜백 (별도 스레드에서 실행됨)
# ──────────────────────────────────────────────────────────────────────────────
def on_message(topic, payload, dup, qos, retain, **kw) -> None:
    try:
        if isinstance(payload, (bytes, bytearray)):
            data = json.loads(payload.decode("utf-8", "ignore"))
        else:
            data = json.loads(payload)
    except:
        return

    parts = topic.split("/")
    kind_raw = parts[-1] if parts else "unknown"

    ts = int(data.get("ts", time.time()))
    if ts > 1_000_000_000_000:
        ts //= 1000

    value = data.get("value")

    log_message(f"RX [{kind_raw}] value={value}")

    try:
        RX_QUEUE.put({
            "timestamp": ts,
            "kind": kind_raw,
            "value": value,
        })
    except:
        pass

def on_connection_interrupted(connection, error, **kw) -> None:
    log_message(f"Connection interrupted: {error}")

def on_connection_resumed(connection, return_code, session_present, **kw) -> None:
    log_message("Connection resumed")

# ──────────────────────────────────────────────────────────────────────────────
# MQTT 연결
# ──────────────────────────────────────────────────────────────────────────────
def do_connect(path_ca: str, path_cert: str, path_key: str) -> bool:
    try:
        cert_path = _abs(path_cert)
        key_path = _abs(path_key)
        ca_path = _abs(path_ca)

        for path, name in [(cert_path, "Cert"), (key_path, "Key"), (ca_path, "CA")]:
            if not os.path.exists(path):
                log_message(f"ERROR: {name} not found: {path}")
                return False

        log_message(f"Connecting to {ENDPOINT}...")

        elg = awsio.EventLoopGroup(1)
        resolver = awsio.DefaultHostResolver(elg)
        bootstrap = awsio.ClientBootstrap(elg, resolver)

        conn = mqtt_connection_builder.mtls_from_path(
            endpoint=ENDPOINT,
            cert_filepath=cert_path,
            pri_key_filepath=key_path,
            ca_filepath=ca_path,
            client_id=CLIENT_ID,
            clean_session=False,
            keep_alive_secs=60,
            on_connection_interrupted=on_connection_interrupted,
            on_connection_resumed=on_connection_resumed,
        )

        conn.connect().result(timeout=10)
        log_message("Connected to AWS IoT Core")

        conn.subscribe(SUB_DATA, mqtt.QoS.AT_LEAST_ONCE, on_message)
        log_message(f"Subscribed to {SUB_DATA}")

        st.session_state.mqtt_conn = conn
        st.session_state.mqtt_connected = True
        return True

    except Exception as e:
        log_message(f"Connect failed: {e}")
        return False

def do_disconnect() -> None:
    if st.session_state.mqtt_conn:
        try:
            log_message("Disconnecting...")
            st.session_state.mqtt_conn.disconnect().result()
            log_message("Disconnected")
        except Exception as e:
            log_message(f"Disconnect error: {e}")
    st.session_state.mqtt_conn = None
    st.session_state.mqtt_connected = False

# ──────────────────────────────────────────────────────────────────────────────
# 로그 큐 → 세션 상태로 옮기기
# ──────────────────────────────────────────────────────────────────────────────
try:
    while True:
        log_line = LOG_QUEUE.get_nowait()
        st.session_state.connection_log.append(log_line)
        if len(st.session_state.connection_log) > MAX_LOG_LINES:
            st.session_state.connection_log = st.session_state.connection_log[-MAX_LOG_LINES:]
except queue.Empty:
    pass

# ──────────────────────────────────────────────────────────────────────────────
# 사이드바 - 인증서 경로 & Connect 버튼 & 로그
# ──────────────────────────────────────────────────────────────────────────────
with st.sidebar:
    st.header("Cert Paths")
    ui_ca = st.text_input("Root CA", value=DEFAULT_CA)
    ui_cert = st.text_input("Device Cert", value=DEFAULT_CERT)
    ui_key = st.text_input("Private Key", value=DEFAULT_KEY)

    st.header("Connection")
    col1, col2 = st.columns(2)
    with col1:
        if st.button("Connect", use_container_width=True, disabled=st.session_state.mqtt_connected):
            if do_connect(ui_ca, ui_cert, ui_key):
                st.success("Connected!")
            else:
                st.error("Connect failed")
    with col2:
        if st.button("Disconnect", use_container_width=True, disabled=not st.session_state.mqtt_connected):
            do_disconnect()
            st.info("Disconnected")

    status = "Connected" if st.session_state.mqtt_connected else "Disconnected"
    st.caption(f"Status: {status}")

    st.header("Connection Log")
    if st.button("Clear Log"):
        st.session_state.connection_log = []

    if st.session_state.connection_log:
        log_text = "\n".join(st.session_state.connection_log[-20:])
        st.text_area("Log", value=log_text, height=300, disabled=True)
    else:
        st.caption("No logs yet")

# ──────────────────────────────────────────────────────────────────────────────
# 수신 큐 → 누적 테이블
# ──────────────────────────────────────────────────────────────────────────────
new_rows: List[Dict[str, Any]] = []
try:
    while True:
        item = RX_QUEUE.get_nowait()
        new_rows.append(item)
except queue.Empty:
    pass

if new_rows:
    st.session_state.rows.extend(new_rows)

# 10분(600초) 이전 데이터 제거
TIME_WINDOW = 600  # 초
current_time = int(time.time())
st.session_state.rows = [
    r for r in st.session_state.rows
    if (current_time - r.get("timestamp", 0)) <= TIME_WINDOW
]

# ──────────────────────────────────────────────────────────────────────────────
# DataFrame 변환
# ──────────────────────────────────────────────────────────────────────────────
def to_dataframe(rows: List[Dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=["timestamp", "kind", "value"])

    out = []
    now_ts = int(time.time())

    for r in rows:
        ts = int(r.get("timestamp", now_ts))
        if ts > 1_000_000_000_000:
            ts //= 1000

        kind_raw = r.get("kind") or "unknown"

        val = r.get("value")
        try:
            val_f = float(val) if val is not None else np.nan
        except:
            val_f = np.nan

        out.append({
            "timestamp": pd.to_datetime(ts, unit="s"),
            "kind": kind_raw,
            "value": val_f,
        })

    return pd.DataFrame(out).sort_values("timestamp").reset_index(drop=True)

df_long = to_dataframe(st.session_state.rows)

# ──────────────────────────────────────────────────────────────────────────────
# 차트 표시
# ──────────────────────────────────────────────────────────────────────────────
if df_long.empty:
    st.info("Waiting for sensor data... Click Connect to start.")
else:
    col1, col2 = st.columns(2)

    chart_config = [
        ("temp", "Temperature (C)", col1),
        ("humidity", "Humidity (%)", col2),
        ("pm25", "PM2.5 (ug/m3)", col1),
        ("co2", "CO2 (ppm)", col2),
    ]

    for kind, label, col in chart_config:
        kind_df = df_long[df_long["kind"] == kind]
        if kind_df.empty:
            continue

        with col:
            chart = (
                alt.Chart(kind_df)
                .mark_line(point=True)
                .encode(
                    x=alt.X("timestamp:T", title="Time", axis=alt.Axis(
                        labelExpr="timeFormat(datum.value, '%H:%M')"
                    )),
                    y=alt.Y("value:Q", title=label, scale=alt.Scale(zero=False)),
                    tooltip=[
                        alt.Tooltip("timestamp:T", title="Time"),
                        alt.Tooltip("value:Q", title=label),
                    ],
                )
                .properties(height=250, title=label)
                .interactive()
            )
            st.altair_chart(chart, use_container_width=True)

# ──────────────────────────────────────────────────────────────────────────────
# Auto refresh
# ──────────────────────────────────────────────────────────────────────────────
if st.session_state.mqtt_connected:
    st_autorefresh(interval=3000, key="data_refresh")
