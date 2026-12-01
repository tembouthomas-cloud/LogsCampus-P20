"""
Serveur Web & API REST pour LogsCampus (Projet P20).
Sert la maquette de supervision (web/index.html) et expose les endpoints
connectés directement à Redis, Apache Cassandra, et aux modules métier/tests.
"""

# IMPORTANT : config doit être importé EN PREMIER pour enregistrer le reactor asyncio
# de cassandra-driver avant tout autre import de cassandra.cluster (Python 3.12+)
from config import (
    CASSANDRA_HOSTS,
    CASSANDRA_KEYSPACE,
    CASSANDRA_PORT,
    NIVEAUX,
    REDIS_CONSUMER_GROUP,
    REDIS_DB,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_STREAM_KEY,
    SERVEURS,
    SERVICES,
    get_half_hour_bucket_key,
)

import argparse
import json
import os
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import redis
from cassandra.cluster import Cluster
from cassandra.io.asyncioreactor import AsyncioConnection

from analytics import get_analytics_data
from benchmark_pacelc import run_pacelc_benchmarks
from generator import stream_logs
from queries import LogsQueries
from test_idempotence import run_idempotence_proof
from worker import LogsCampusWorker

WEB_DIR = Path(__file__).resolve().parent / "web"
_CASS_LOCK = threading.Lock()
_CASS_STATE = {"cluster": None, "session": None}


def _get_redis():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True, socket_connect_timeout=2)


def _get_cassandra_session():
    with _CASS_LOCK:
        if _CASS_STATE["session"] is not None:
            try:
                _CASS_STATE["session"].execute("SELECT now() FROM system.local")
                return _CASS_STATE["cluster"], _CASS_STATE["session"]
            except Exception:
                try:
                    _CASS_STATE["cluster"].shutdown()
                except Exception:
                    pass
                _CASS_STATE["cluster"] = None
                _CASS_STATE["session"] = None

        cluster = Cluster(
            contact_points=CASSANDRA_HOSTS,
            port=CASSANDRA_PORT,
            connection_class=AsyncioConnection,
            connect_timeout=2,
        )
        session = cluster.connect(CASSANDRA_KEYSPACE)
        _CASS_STATE["cluster"] = cluster
        _CASS_STATE["session"] = session
        return cluster, session


def _collect_status():
    now = datetime.now(timezone.utc)
    payload = {
        "now_ms": int(now.timestamp() * 1000),
        "redis_up": False,
        "cassandra_up": False,
        "cassandra_nodes": [],
        "total_ingested": 0,
        "stream_len": 0,
        "pending_count": 0,
        "last_rate": 0.0,
        "error_rate_pct": 0.0,
        "active_services": 0,
        "silent_services": len(SERVICES),
        "buckets_6h": [],
    }

    r = _get_redis()
    try:
        r.ping()
        payload["redis_up"] = True
        payload["stream_len"] = int(r.xlen(REDIS_STREAM_KEY)) if r.exists(REDIS_STREAM_KEY) else 0
        try:
            pend = r.xpending(REDIS_STREAM_KEY, REDIS_CONSUMER_GROUP)
            payload["pending_count"] = int(pend.get("pending", 0)) if isinstance(pend, dict) else 0
        except redis.ResponseError:
            payload["pending_count"] = 0

        lvl_counts = r.hgetall("stats:level_counts")
        info_c = int(lvl_counts.get("INFO", 0))
        warn_c = int(lvl_counts.get("WARN", 0))
        err_c = int(lvl_counts.get("ERROR", 0))
        total = info_c + warn_c + err_c
        payload["total_ingested"] = total
        payload["error_rate_pct"] = round((err_c / total) * 100.0, 2) if total > 0 else 0.0

        last_rate = r.get("stats:last_rate")
        payload["last_rate"] = float(last_rate) if last_rate else 0.0

        # Services actifs vs silencieux (seuil par défaut : 5 min)
        cutoff_epoch = (now - timedelta(minutes=5)).timestamp()
        scores = dict(r.zrange("last_seen", 0, -1, withscores=True))
        active = sum(1 for svc in SERVICES if svc in scores and scores[svc] > cutoff_epoch)
        payload["active_services"] = active
        payload["silent_services"] = len(SERVICES) - active

        # 12 tranches de 30 minutes sur les 6 dernières heures
        cur_min = 30 if now.minute >= 30 else 0
        end_slot = now.replace(minute=cur_min, second=0, microsecond=0)
        buckets = []
        for i in range(11, -1, -1):
            slot_dt = end_slot - timedelta(minutes=30 * i)
            key = f"stats:bucket_30m:{get_half_hour_bucket_key(slot_dt)}"
            counts = r.hgetall(key)
            buckets.append({
                "label": slot_dt.strftime("%H:%M"),
                "INFO": int(counts.get("INFO", 0)),
                "WARN": int(counts.get("WARN", 0)),
                "ERROR": int(counts.get("ERROR", 0)),
            })
        payload["buckets_6h"] = buckets
    except Exception:
        pass

    try:
        cluster, _ = _get_cassandra_session()
        hosts = cluster.metadata.all_hosts()
        nodes = [
            {"name": f"cassandra-{idx + 1}", "address": str(h.address), "up": bool(h.is_up)}
            for idx, h in enumerate(hosts)
        ]
        payload["cassandra_nodes"] = nodes
        payload["cassandra_up"] = any(n["up"] for n in nodes)
    except Exception:
        payload["cassandra_up"] = False

    return payload


def _parse_dt_from_ms(ms_str: str):
    if not ms_str:
        return datetime.now(timezone.utc)
    return datetime.fromtimestamp(int(ms_str) / 1000.0, tz=timezone.utc)


class LogsCampusHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Journaux HTTP concis dans le terminal
        print(f"[API] {self.address_string()} - {format % args}")

    def _send_json(self, status_code: int, body: dict):
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, html_path: Path):
        raw = html_path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw) if raw else {}

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = {k: vals[0] for k, vals in parse_qs(parsed.query).items()}

        if path in ("/", "/index.html"):
            index_path = WEB_DIR / "index.html"
            if not index_path.exists():
                return self._send_json(404, {"error": "web/index.html introuvable"})
            return self._send_html(index_path)

        if path == "/api/config":
            return self._send_json(200, {"services": SERVICES, "serveurs": SERVEURS, "niveaux": NIVEAUX})

        if path == "/api/status":
            return self._send_json(200, _collect_status())

        if path.startswith("/api/queries/"):
            q_name = path.split("/")[-1]
            runner = None
            try:
                runner = LogsQueries()
                if q_name == "q1":
                    svc = qs.get("service", SERVICES[0])
                    dt = _parse_dt_from_ms(qs.get("hour_ms", ""))
                    limit = max(1, min(200, int(qs.get("limit", 20))))
                    data = runner.q1_data(service=svc, dt_target=dt, limit=limit)
                    data.pop("raw_rows", None)
                    return self._send_json(200, data)

                if q_name == "q2":
                    srv = qs.get("serveur", SERVEURS[0])
                    date_str = qs.get("date", "")
                    dt = (
                        datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                        if date_str
                        else datetime.now(timezone.utc)
                    )
                    limit = max(1, min(200, int(qs.get("limit", 15))))
                    data = runner.q2_data(serveur=srv, dt_target=dt, limit=limit)
                    data.pop("raw_rows", None)
                    return self._send_json(200, data)

                if q_name == "q3":
                    svc = qs.get("service", SERVICES[0])
                    dt = _parse_dt_from_ms(qs.get("hour_ms", ""))
                    return self._send_json(200, runner.q3_data(service=svc, dt_target=dt))

                if q_name == "q4":
                    svc = qs.get("service", SERVICES[0])
                    t_str = qs.get("t", "")
                    if t_str:
                        t_dt = datetime.fromisoformat(t_str)
                        if t_dt.tzinfo is None:
                            t_dt = t_dt.replace(tzinfo=timezone.utc)
                    else:
                        t_dt = datetime.now(timezone.utc) - timedelta(minutes=10)
                    win = max(1, min(60, int(qs.get("window", 5))))
                    data = runner.q4_data(service=svc, t_center=t_dt, window_minutes=win)
                    data.pop("raw_rows", None)
                    return self._send_json(200, data)

                if q_name == "q5":
                    th = max(1, min(1440, int(qs.get("threshold", 5))))
                    data = runner.q5_data(silence_threshold_minutes=th)
                    data.pop("silent_only", None)
                    return self._send_json(200, data)

                return self._send_json(404, {"error": f"Requête inconnue : {q_name}"})
            except Exception as exc:
                return self._send_json(503, {"error": str(exc)})
            finally:
                if runner is not None:
                    runner.close()

        if path == "/api/analytics":
            try:
                return self._send_json(200, get_analytics_data(top_n=10))
            except Exception as exc:
                return self._send_json(503, {"error": str(exc)})

        return self._send_json(404, {"error": f"Route inconnue : {path}"})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()
        except Exception as exc:
            return self._send_json(400, {"error": f"JSON invalide : {exc}"})

        if path == "/api/generate":
            count = max(1, min(500000, int(body.get("count", 5000))))
            batch = max(1, min(5000, int(body.get("batch", 500))))
            auto_ingest = bool(body.get("auto_ingest", True))
            try:
                gen_res = stream_logs(total_count=count, batch_size=batch, silent=True, correlated=True)
                ingested_info = None
                if auto_ingest:
                    worker = LogsCampusWorker(worker_id=f"web-worker-{os.getpid()}", batch_size=500)
                    try:
                        ingested_info = worker.drain_once(max_batches=max(10, (count // 500) + 5))
                    finally:
                        worker.close()
                msg = f"Terminé : {gen_res['injected']:,} logs injectés dans Redis ({gen_res['rate']:,.0f} logs/s)".replace(",", " ")
                if ingested_info:
                    msg += f" · {ingested_info['processed']:,} ingérés dans Cassandra ({ingested_info['rate']:,.0f} logs/s)".replace(",", " ")
                return self._send_json(200, {**gen_res, "ingested": ingested_info, "message": msg})
            except Exception as exc:
                return self._send_json(503, {"error": str(exc)})

        if path == "/api/tests/idempotence":
            try:
                return self._send_json(200, run_idempotence_proof(verbose=False))
            except Exception as exc:
                return self._send_json(503, {"error": str(exc)})

        if path == "/api/tests/pacelc":
            count = max(100, min(20000, int(body.get("count", 2000))))
            try:
                return self._send_json(200, run_pacelc_benchmarks(sample_size=count, verbose=False))
            except Exception as exc:
                return self._send_json(503, {"error": str(exc)})

        return self._send_json(404, {"error": f"Route inconnue : {path}"})


def main():
    parser = argparse.ArgumentParser(description="Serveur Web de supervision LogsCampus (P20)")
    parser.add_argument("--host", type=str, default="127.0.0.1", help="Adresse d'écoute (défaut: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8000, help="Port HTTP (défaut: 8000)")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), LogsCampusHandler)
    print("================================================================================")
    print(f"🌐 Interface LogsCampus démarrée sur http://{args.host}:{args.port}")
    print("   Appuyez sur Ctrl+C pour arrêter le serveur.")
    print("================================================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[API] Arrêt du serveur...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
