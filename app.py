# app.py — AWS IoT Core (mTLS) 실시간 대시보드
import os, json, time, pathlib, queue, uuid
from typing import Optional, List, Dict, Any

import pandas as pd
import numpy as np
import streamlit as st
import altair as alt
from streamlit_autorefresh import st_autorefresh
from dotenv import load_dotenv 

# AWS IoT CRT
from awscrt import io as awsio, mqtt
from awsiot import mqtt_connection_builder

# ──────────────────────────────────────────────────────────────────────────────
# 기본 설정
# ──────────────────────────────────────────────────────────────────────────────
load_dotenv()

ENDPOINT = os.getenv("AWS_IOT_ENDPOINT")

BASE_CLIENT_ID = os.getenv("AWS_IOT_BASE_CLIENT_ID")

CLIENT_ID = f"{BASE_CLIENT_ID}-{uuid.uuid4().hex[:8]}-{int(time.time())}"

PATH_CA   = os.getenv("AWS_IOT_PATH_CA")
PATH_CERT = os.getenv("AWS_IOT_PATH_CERT")
PATH_KEY  = os.getenv("AWS_IOT_PATH_KEY")

SUB_DATA = "dashboard/node_1/#"   # collector에서 forward된 데이터 수신
SUB_CTRL = "control/node_1/collect"
PUB_CTRL = "control/node_1/collect"

MAX_LOG_LINES = 50  # connection_log 최대 보관 라인 수

# ──────────────────────────────────────────────────────────────────────────────
# Streamlit 페이지
# ──────────────────────────────────────────────────────────────────────────────
st.set_page_config(page_title="AWS IoT Live Dashboard", layout="wide")
st.title("🔌 AWS IoT Live Dashboard")
st.caption("mTLS로 IoT Core에 연결해 실시간 센서 스트림을 시각화합니다.")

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
# 경로 유틸
# ──────────────────────────────────────────────────────────────────────────────
def resolve_cert_path(p: str) -> str:
    """여러 기준(절대경로, 현재 디렉토리, ./certs/)로 인증서 경로를 탐색."""
    p = (p or "").strip()
    if not p:
        return p

    if os.path.isabs(p) and os.path.exists(p):
        return p

    cand = os.path.abspath(p)
    if os.path.exists(cand):
        return cand

    here = pathlib.Path(__file__).parent.resolve()
    cand = str(here / p)
    if os.path.exists(cand):
        return cand

    cand = str(here / "certs" / p)
    if os.path.exists(cand):
        return cand

    return p


# ──────────────────────────────────────────────────────────────────────────────
# 전역 큐 (MQTT 콜백 스레드에서 접근 가능하도록)
# ──────────────────────────────────────────────────────────────────────────────
if "rx_queue_global" not in st.session_state:
    st.session_state.rx_queue_global = queue.Queue()
RX_QUEUE: "queue.Queue[Dict[str, Any]]" = st.session_state.rx_queue_global

# ──────────────────────────────────────────────────────────────────────────────
# 세션 상태 초기화
# ──────────────────────────────────────────────────────────────────────────────
default_states = {
    "mqtt_connected": False,
    "mqtt_conn": None,
    "rows": [],
    "last_error": "",
    "connection_log": [],
    "client_id": CLIENT_ID,
}
for key, default in default_states.items():
    if key not in st.session_state:
        st.session_state[key] = default


def log_message(msg: str) -> None:
    """연결 로그 기록 (Streamlit 세션 또는 콘솔로 출력)."""
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{timestamp}] {msg}"
    try:
        st.session_state.connection_log.append(line)
        if len(st.session_state.connection_log) > MAX_LOG_LINES:
            st.session_state.connection_log = st.session_state.connection_log[-MAX_LOG_LINES:]
    except (AttributeError, RuntimeError):
        # MQTT 콜백 스레드에서는 session_state 접근 불가능
        print(line)


# ──────────────────────────────────────────────────────────────────────────────
# MQTT 콜백
# ──────────────────────────────────────────────────────────────────────────────
def _json_loads_maybe_bytes(payload: Any) -> Dict[str, Any]:
    """바이트/문자열 payload를 JSON으로 파싱, 실패 시 빈 dict."""
    try:
        if isinstance(payload, (bytes, bytearray)):
            return json.loads(payload.decode("utf-8", "ignore"))
        return json.loads(payload)
    except Exception:
        return {}


def on_message(topic, payload, dup, qos, retain, **kw) -> None:
    data = _json_loads_maybe_bytes(payload)
    parts = topic.split("/")
    node_id = parts[1] if len(parts) >= 2 else "node_1"
    kind = parts[-1] if len(parts) >= 3 else "unknown"

    ts = int(data.get("ts", time.time()))
    if ts > 1_000_000_000_000:
        ts //= 1000
    value = data.get("value", None)

    log_message(f"📨 RX [{kind}] value={value}")

    try:
        RX_QUEUE.put(
            {
                "timestamp": ts,
                "nodeId": node_id,
                "kind": kind,
                "value": value,
            }
        )
    except Exception as e:
        print(f"[ERROR] Failed to put data in queue: {e}")


def on_ctrl_message(topic, payload, dup, qos, retain, **kw) -> None:
    data = _json_loads_maybe_bytes(payload)
    log_message(f"🎛️ CTRL: {data}")


def on_connection_interrupted(connection, error, **kw) -> None:
    log_message(f"⚠️ Connection interrupted: {error}")


def on_connection_resumed(connection, return_code, session_present, **kw) -> None:
    log_message(f"✅ Connection resumed (rc={return_code})")


# ──────────────────────────────────────────────────────────────────────────────
# MQTT 연결/해제
# ──────────────────────────────────────────────────────────────────────────────
def connect_iot(
    endpoint: str,
    client_id: str,
    path_ca: str,
    path_cert: str,
    path_key: str,
) -> Optional[mqtt.Connection]:
    """AWS IoT Core에 mTLS로 연결하고, 성공 시 Connection 객체 반환."""
    try:
        log_message(f"🔌 Connecting... (clientId={client_id})")

        cert_resolved = resolve_cert_path(path_cert)
        key_resolved = resolve_cert_path(path_key)
        ca_resolved = resolve_cert_path(path_ca)

        for path, name in [
            (cert_resolved, "Cert"),
            (key_resolved, "Key"),
            (ca_resolved, "CA"),
        ]:
            if not os.path.exists(path):
                st.session_state.last_error = f"{name} not found: {path}"
                log_message(f"❌ {name} not found: {path}")
                return None

        log_message(f"📂 Cert: {cert_resolved}")
        log_message(f"📂 Key:  {key_resolved}")
        log_message(f"📂 CA:   {ca_resolved}")

        elg = awsio.EventLoopGroup(1)
        resolver = awsio.DefaultHostResolver(elg)
        bootstrap = awsio.ClientBootstrap(elg, resolver)

        conn = mqtt_connection_builder.mtls_from_path(
            endpoint=endpoint,
            cert_filepath=cert_resolved,
            pri_key_filepath=key_resolved,
            ca_filepath=ca_resolved,
            client_id=client_id,
            clean_session=False,  # 세션 유지
            keep_alive_secs=60,   # 타임아웃 증가
            on_connection_interrupted=on_connection_interrupted,
            on_connection_resumed=on_connection_resumed,
        )

        conn.connect().result(timeout=10)
        log_message(f"✅ Connected to {endpoint}")
        return conn

    except Exception as e:
        st.session_state.last_error = f"MQTT connect failed: {e}"
        log_message(f"❌ Connect failed: {e}")
        return None


def ensure_connected(path_ca: str, path_cert: str, path_key: str) -> bool:
    """이미 연결돼 있으면 True, 아니면 연결 시도."""
    if st.session_state.mqtt_connected and st.session_state.mqtt_conn:
        return True

    conn = connect_iot(ENDPOINT, st.session_state.client_id, path_ca, path_cert, path_key)
    if conn is None:
        return False

    try:
        log_message(f"📡 Subscribing to {SUB_DATA}")
        conn.subscribe(SUB_DATA, mqtt.QoS.AT_LEAST_ONCE, on_message)

        log_message(f"📡 Subscribing to {SUB_CTRL}")
        conn.subscribe(SUB_CTRL, mqtt.QoS.AT_LEAST_ONCE, on_ctrl_message)

        st.session_state.mqtt_conn = conn
        st.session_state.mqtt_connected = True
        log_message("✅ All subscriptions active")
        return True

    except Exception as e:
        st.session_state.last_error = f"MQTT subscribe failed: {e}"
        log_message(f"❌ Subscribe failed: {e}")
        try:
            conn.disconnect().result()
        except Exception:
            pass
        st.session_state.mqtt_conn = None
        st.session_state.mqtt_connected = False
        return False


def disconnect_iot() -> None:
    """현재 MQTT 연결을 정리."""
    if st.session_state.mqtt_conn:
        try:
            log_message("🔌 Disconnecting...")
            st.session_state.mqtt_conn.disconnect().result()
            log_message("✅ Disconnected")
        except Exception as e:
            log_message(f"⚠️ Disconnect error: {e}")
    st.session_state.mqtt_conn = None
    st.session_state.mqtt_connected = False


# ──────────────────────────────────────────────────────────────────────────────
# 사이드바 컨트롤
# ──────────────────────────────────────────────────────────────────────────────
with st.sidebar:
    st.header("🔐 mTLS Cert Paths")
    st.text_input("Root CA", value=PATH_CA, key="ui_ca")
    st.text_input("Device Cert", value=PATH_CERT, key="ui_cert")
    st.text_input("Private Key", value=PATH_KEY, key="ui_key")
    st.caption("경로는 스크립트 기준 상대경로/./certs/ 자동 탐색")

    st.header("🚦 Connection")
    st.caption(f"Client ID: `{st.session_state.client_id[:40]}...`")

    colA, colB = st.columns(2)
    with colA:
        if st.button("Connect", use_container_width=True):
            # 기존 연결이 있으면 먼저 끊기
            if st.session_state.mqtt_connected or st.session_state.mqtt_conn:
                log_message("🔄 Disconnecting old connection...")
                disconnect_iot()
                time.sleep(0.5)  # 연결 정리 대기

            ok = ensure_connected(
                st.session_state.ui_ca,
                st.session_state.ui_cert,
                st.session_state.ui_key,
            )
            if ok:
                st.success("Connected!")
                st.session_state.last_error = ""
            else:
                st.error(st.session_state.last_error or "Connect failed")

    with colB:
        if st.button("Disconnect", use_container_width=True):
            disconnect_iot()
            st.info("Disconnected")

    st.header("🛰 Topics")
    st.write(f"Data: `{SUB_DATA}`")
    st.write(f"Control: `{SUB_CTRL}`")

    st.header("▶ Control (publish)")
    cc1, cc2 = st.columns(2)
    with cc1:
        if st.button(
            "collect ON",
            use_container_width=True,
            disabled=not st.session_state.mqtt_connected,
        ):
            try:
                payload = json.dumps({"on": 1})
                st.session_state.mqtt_conn.publish(
                    PUB_CTRL, payload, qos=mqtt.QoS.AT_LEAST_ONCE
                )
                log_message(f"📤 Published: {PUB_CTRL} → {payload}")
                st.success("Sent: on=1")
            except Exception as e:
                log_message(f"❌ Publish failed: {e}")
                st.error(f"Publish failed: {e}")

    with cc2:
        if st.button(
            "collect OFF",
            use_container_width=True,
            disabled=not st.session_state.mqtt_connected,
        ):
            try:
                payload = json.dumps({"on": 0})
                st.session_state.mqtt_conn.publish(
                    PUB_CTRL, payload, qos=mqtt.QoS.AT_LEAST_ONCE
                )
                log_message(f"📤 Published: {PUB_CTRL} → {payload}")
                st.success("Sent: on=0")
            except Exception as e:
                log_message(f"❌ Publish failed: {e}")
                st.error(f"Publish failed: {e}")

    st.header("⚙ View")
    show_points = st.checkbox("Show points", value=True)
    tick_count = st.slider("X ticks", 5, 60, 24)
    show_latest = st.checkbox("Show latest messages", value=True)
    max_points = st.slider("Max points in buffer", 100, 2000, 600, step=100)

    st.header("📋 Connection Log")
    if st.button("Clear Log"):
        st.session_state.connection_log = []

    if st.session_state.connection_log:
        log_text = "\n".join(st.session_state.connection_log[-20:])
        st.text_area("Log", value=log_text, height=200, disabled=True)
    else:
        st.caption("No logs yet")

# ──────────────────────────────────────────────────────────────────────────────
# 수신 큐 → 누적 테이블 반영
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

# max_points를 상태에 반영 (버퍼 길이 제한)
if "max_points" not in st.session_state:
    st.session_state.max_points = 600
st.session_state.max_points = max_points

max_len = st.session_state.max_points
if max_len and len(st.session_state.rows) > max_len:
    st.session_state.rows = st.session_state.rows[-max_len:]


def to_dataframe(rows: List[Dict[str, Any]]) -> pd.DataFrame:
    """row 리스트를 시계열 DataFrame으로 변환."""
    if not rows:
        return pd.DataFrame(columns=["timestamp", "nodeId", "kind", "value"])

    out: List[Dict[str, Any]] = []
    now_ts = int(time.time())

    for r in rows:
        ts_raw = r.get("timestamp", now_ts)
        try:
            ts = int(ts_raw)
        except (TypeError, ValueError):
            ts = now_ts

        if ts > 1_000_000_000_000:
            ts //= 1000

        val = r.get("value")
        try:
            val_f = float(val) if val is not None else np.nan
        except (TypeError, ValueError):
            val_f = np.nan

        out.append(
            {
                "timestamp": pd.to_datetime(ts, unit="s"),
                "nodeId": r.get("nodeId") or "node_1",
                "kind": r.get("kind") or "unknown",
                "value": val_f,
            }
        )

    return pd.DataFrame(out).sort_values("timestamp").reset_index(drop=True)


df_long = to_dataframe(st.session_state.rows)

# Wide 포맷(pivot) + 라벨 매핑
KIND_LABEL_MAP = {
    "co2": "CO₂ (ppm)",
    "temp": "Temperature (°C)",
    "humidity": "Humidity (%)",
    "pm25": "PM2.5 (µg/m³)",
    "pm10": "PM10 (µg/m³)",
}

if not df_long.empty:
    wide = (
        df_long.pivot_table(
            index=["timestamp", "nodeId"],
            columns="kind",
            values="value",
            aggfunc="mean",
        )
        .reset_index()
    )
    wide = wide.rename(
        columns={k: KIND_LABEL_MAP.get(k, k) for k in list(wide.columns)}
    )
else:
    wide = pd.DataFrame(columns=["timestamp", "nodeId"])

# ──────────────────────────────────────────────────────────────────────────────
# UI: 표/차트
# ──────────────────────────────────────────────────────────────────────────────
# show_latest 토글에 따라 레이아웃 분기
if show_latest:
    left, right = st.columns([1, 2])
    with left:
        st.subheader("📥 Latest messages")
        st.dataframe(df_long.tail(20), use_container_width=True, height=360)
    chart_area = right
else:
    # Latest messages 숨길 때는 전체 폭을 차트에 사용
    chart_area = st.container()

with chart_area:
    st.subheader("📈 Live Charts")
    if wide.empty:
        st.caption("아직 수신 데이터가 없습니다. Connect 후 센서 데이터를 발행하세요.")
    else:
        ids = sorted(wide["nodeId"].dropna().unique().tolist())
        sel_ids = st.multiselect(
            "Select nodeId(s)", ids, default=ids[:1] if ids else []
        )

        metric_labels = [c for c in wide.columns if c not in ("timestamp", "nodeId")]
        if not metric_labels:
            st.caption("표시할 측정치가 없습니다.")
        else:
            tabs = st.tabs(metric_labels)
            for label, tab in zip(metric_labels, tabs):
                with tab:
                    sdf = wide[wide["nodeId"].isin(sel_ids)][
                        ["timestamp", "nodeId", label]
                    ].dropna()
                    if sdf.empty:
                        st.caption("No data for selection.")
                        continue

                    x_enc = alt.X(
                        "timestamp:T",
                        title="Time",
                        axis=alt.Axis(
                            tickCount=tick_count,
                            labelExpr=(
                                "timeFormat(datum.value, '%H:%M') + "
                                "(timeFormat(datum.value, '%H%M') == '0000' "
                                "? '\\n' + timeFormat(datum.value, '%Y-%m-%d') : '')"
                            ),
                            labelPadding=10,
                            labelLineHeight=14,
                            labelOverlap=False,
                        ),
                    )
                    base = (
                        alt.Chart(sdf)
                        .encode(
                            x=x_enc,
                            y=alt.Y(
                                f"{label}:Q",
                                title=label,
                                scale=alt.Scale(zero=False),
                            ),
                            tooltip=[
                                alt.Tooltip("timestamp:T"),
                                alt.Tooltip(f"{label}:Q"),
                            ],
                        )
                    )
                    layers = [base.mark_line()]
                    if show_points:
                        layers.append(base.mark_point(size=28, opacity=0.75))
                    chart = (
                        alt.layer(*layers)
                        .properties(height=300)
                        .interactive(bind_x=True)
                    )
                    st.altair_chart(chart, use_container_width=True)

# 자동 새로고침 (수신 중일 때만)
if st.session_state.mqtt_connected:
    st_autorefresh(interval=5_000, key="data_refresh")

# ──────────────────────────────────────────────────────────────────────────────
# 상태/에러
# ──────────────────────────────────────────────────────────────────────────────
status = "🟢 Connected" if st.session_state.mqtt_connected else "🔴 Disconnected"
st.caption(f"Status: {status}")
if st.session_state.last_error:
    st.warning(st.session_state.last_error)
