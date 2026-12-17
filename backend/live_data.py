"""
Optimal Live Environmental Telemetry Fetcher (Open-Meteo Batched Async Engine)
Fetches real-time Air Quality (PM2.5, PM10, NO2, SO2, US AQI, O3, CO) and
Meteorology (Temp, Humidity, Precipitation, Wind) across all 84 Indian nodes
using multi-coordinate HTTP batching (2 chunks x 2 endpoints = 4 concurrent calls).
"""

import json
import time
import logging
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Any, Optional

logger = logging.getLogger("EnviroPulseLive")


class LiveOpenMeteoFetcher:
    """Batched multi-coordinate fetcher with 60s TTL cache and 24h hourly history."""

    AQ_ENDPOINT = "https://air-quality-api.open-meteo.com/v1/air-quality"
    WX_ENDPOINT = "https://api.open-meteo.com/v1/forecast"

    def __init__(self, cache_ttl_seconds: float = 60.0):
        self.cache_ttl_seconds = cache_ttl_seconds
        self.last_fetch_ts: float = 0.0
        self.last_latency_ms: float = 0.0
        self.last_error: Optional[str] = None
        self.synced_count: int = 0
        self.live_cache: Dict[str, Dict[str, Any]] = {}
        self.hourly_history: Dict[str, Dict[str, List[Any]]] = {}

    def _fetch_chunk(self, kind: str, chunk_nodes: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        lats = ",".join(f"{n['lat']:.4f}" for n in chunk_nodes)
        lngs = ",".join(f"{n['lng']:.4f}" for n in chunk_nodes)

        if kind == "aq":
            params = (
                f"latitude={lats}&longitude={lngs}"
                "&current=pm10,pm2_5,nitrogen_dioxide,sulphur_dioxide,us_aqi,ozone,carbon_monoxide"
                "&hourly=pm2_5,pm10,us_aqi,nitrogen_dioxide,sulphur_dioxide"
                "&past_days=1&forecast_days=1&timezone=auto"
            )
            url = f"{self.AQ_ENDPOINT}?{params}"
        else:
            params = (
                f"latitude={lats}&longitude={lngs}"
                "&current=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"
                "&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m"
                "&past_days=1&forecast_days=1&timezone=auto"
            )
            url = f"{self.WX_ENDPOINT}?{params}"

        req = urllib.request.Request(url, headers={"User-Agent": "EnviroPulse3D-AML/2.6"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        return payload if isinstance(payload, list) else [payload]

    def fetch_all_sync(self, nodes: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
        """Synchronously fetch all 84 nodes via 4 parallel batched requests."""
        node_list = [{"id": k, "lat": v["lat"], "lng": v["lng"]} for k, v in nodes.items()]
        if not node_list:
            return {"synced": 0, "latency_ms": 0.0}

        mid = (len(node_list) + 1) // 2
        chunks = [node_list[:mid], node_list[mid:]] if len(node_list) > 1 else [node_list]

        t0 = time.perf_counter()
        aq_results: Dict[int, List[Dict[str, Any]]] = {}
        wx_results: Dict[int, List[Dict[str, Any]]] = {}

        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {}
            for idx, ch in enumerate(chunks):
                if ch:
                    futures[pool.submit(self._fetch_chunk, "aq", ch)] = ("aq", idx)
                    futures[pool.submit(self._fetch_chunk, "wx", ch)] = ("wx", idx)

            for fut in as_completed(futures):
                kind, idx = futures[fut]
                res = fut.result()
                if kind == "aq":
                    aq_results[idx] = res
                else:
                    wx_results[idx] = res

        merged_aq: List[Dict[str, Any]] = []
        merged_wx: List[Dict[str, Any]] = []
        for idx in range(len(chunks)):
            merged_aq.extend(aq_results.get(idx, []))
            merged_wx.extend(wx_results.get(idx, []))

        synced = 0
        for i, node_meta in enumerate(node_list):
            nid = node_meta["id"]
            aq_item = merged_aq[i] if i < len(merged_aq) else {}
            wx_item = merged_wx[i] if i < len(merged_wx) else {}

            aq_cur = aq_item.get("current", {})
            wx_cur = wx_item.get("current", {})

            if aq_cur or wx_cur:
                synced += 1

            self.live_cache[nid] = {
                "pm25": float(aq_cur.get("pm2_5") or 0.0),
                "pm10": float(aq_cur.get("pm10") or 0.0),
                "no2": float(aq_cur.get("nitrogen_dioxide") or 0.0),
                "so2": float(aq_cur.get("sulphur_dioxide") or 0.0),
                "aqi": int(aq_cur.get("us_aqi") or 0),
                "ozone": float(aq_cur.get("ozone") or 0.0),
                "co": float(aq_cur.get("carbon_monoxide") or 0.0),
                "observed_time": aq_cur.get("time") or wx_cur.get("time") or "",
                "air_temp_c": float(wx_cur.get("temperature_2m") or 28.0),
                "humidity_pct": float(wx_cur.get("relative_humidity_2m") or 55.0),
                "precipitation_mm": float(wx_cur.get("precipitation") or 0.0),
                "wind_speed_kmh": float(wx_cur.get("wind_speed_10m") or 10.0),
            }

            aq_hr = aq_item.get("hourly", {})
            wx_hr = wx_item.get("hourly", {})
            times = aq_hr.get("time", [])
            # Take last 24 observed hours up to current time index (~midpoint of past_days=1 & forecast_days=1)
            pm25_arr = aq_hr.get("pm2_5", [])
            pm10_arr = aq_hr.get("pm10", [])
            aqi_arr = aq_hr.get("us_aqi", [])
            no2_arr = aq_hr.get("nitrogen_dioxide", [])
            so2_arr = aq_hr.get("sulphur_dioxide", [])
            temp_arr = wx_hr.get("temperature_2m", [])
            hum_arr = wx_hr.get("relative_humidity_2m", [])
            wind_arr = wx_hr.get("wind_speed_10m", [])

            valid_len = min(len(times), len(pm25_arr), len(aqi_arr), 24)
            # Slice first 24 historical hours (yesterday 00:00 -> today ~current)
            if len(times) >= 24:
                # Filter out None entries cleanly up to index 28 (past 24+ hours)
                end_idx = min(28, len(times))
                start_idx = max(0, end_idx - 24)
            else:
                start_idx, end_idx = 0, valid_len

            def _safe_slice(arr, default_val):
                out = []
                for idx in range(start_idx, end_idx):
                    val = arr[idx] if idx < len(arr) and arr[idx] is not None else default_val
                    out.append(float(val))
                return out

            self.hourly_history[nid] = {
                "times": times[start_idx:end_idx],
                "pm25": _safe_slice(pm25_arr, self.live_cache[nid]["pm25"] or 35.0),
                "pm10": _safe_slice(pm10_arr, self.live_cache[nid]["pm10"] or 70.0),
                "aqi": _safe_slice(aqi_arr, self.live_cache[nid]["aqi"] or 100.0),
                "no2": _safe_slice(no2_arr, self.live_cache[nid]["no2"] or 20.0),
                "so2": _safe_slice(so2_arr, self.live_cache[nid]["so2"] or 12.0),
                "air_temp_c": _safe_slice(temp_arr, self.live_cache[nid]["air_temp_c"]),
                "humidity_pct": _safe_slice(hum_arr, self.live_cache[nid]["humidity_pct"]),
                "wind_speed_kmh": _safe_slice(wind_arr, self.live_cache[nid]["wind_speed_kmh"]),
            }

        self.last_fetch_ts = time.time()
        self.last_latency_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        self.synced_count = synced
        self.last_error = None
        logger.info(
            f"Live Open-Meteo sync complete: {synced}/{len(node_list)} nodes updated in {self.last_latency_ms} ms"
        )
        return {
            "synced": synced,
            "total": len(node_list),
            "latency_ms": self.last_latency_ms,
        }

    def is_stale(self) -> bool:
        return (time.time() - self.last_fetch_ts) >= self.cache_ttl_seconds

    def get_source_metadata(self) -> Dict[str, Any]:
        return {
            "mode": "LIVE_OPEN_METEO" if self.synced_count > 0 else "CPCB_BASELINE_SIM",
            "air_weather_source": "Open-Meteo CAMS + Forecast API (Live Hourly)",
            "water_source": "Physically Coupled Hydro-CPCB Telemetry Model",
            "synced_nodes": self.synced_count,
            "last_sync_ts": self.last_fetch_ts,
            "last_latency_ms": self.last_latency_ms,
            "error": self.last_error,
        }
