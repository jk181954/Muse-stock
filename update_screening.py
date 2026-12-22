#!/usr/bin/env python3
"""台股「我的自選股」選股 HTML 自動更新版：每日篩選腳本。

兩個策略（日線，上市+上櫃），每天收盤後一起跑：
  A. 空轉多拉回（7 條，見 CONDITIONS）：近榜＝只差 1 個子項（13 個檢查子項中恰好 1 個未過）。
  B. 量縮測底（7 條，見 LIANG_CONDITIONS）：近榜＝只差 1 條。
     1. 收盤 > MA5
     2. 收盤 > MA20
     3. 收盤 > MA60
     4. 20 日最小收盤價 < 20 日最小 20 日均（曾跌破均線測底）
     5. 當日成交張數 > 500 張
     6. 收盤 < MA200 × 1.4
     7. MA200 連續 10 日上升
     樣本門檻：截取到基準日時至少 210 個交易日（否則無法算 MA200 連 10 日上升，跳過）。
注意：第 6 條「MA20 走平」已於 2026/12/17 取消，不在空轉多條件裡。
注意：Yahoo 偶爾在收盤後數小時仍回傳當日收盤 null（2026/12/18 即如此，12/18 21:44
Actions 跑時有收盤，之後又變 null）。fetch() 會跳過收盤為 null 的那一列，因此若當日
收盤取不到，該日的量縮測底快照會暫缺（以日期覆蓋率檢查擋下，不寫空快照），等 Yahoo
恢復後由每日模式的缺口回補自動補上。

資料：Yahoo Finance chart API v8，adjclose 還原日線（period1 2025-01-02 起，interval=1d；開/高/低按 adjclose/close 比例同步還原，成交量用原始張數）。
清單：stocks.json（上市 1,058 檔 + 上櫃 900 檔 = 1,958 檔）；若無該檔，改抓期交所 ISIN 一覽表。

用法：
  python update_screening.py                  # 每日模式：取最新交易日快照，附加到 screening_data.js（保留最近 30 個交易日）
                                              # 同時補上 30 天內缺的空轉多快照與量縮測底缺失的日期（例如 Yahoo 晚到才給收盤的那幾天）
  python update_screening.py --dates 2026-12-11,2026-12-14,2026-12-15,2026-12-16,2026-12-17
                                              # 回補模式：為指定日期補量縮測底快照；空轉多快照已有的保留原樣、缺的才重算
  python update_screening.py --out screening_data.js --skip-calibration   # 測試用
產出：screening_data.js（window.SCREENING_DATA = {...}），給 index.html 讀取。
  runs：空轉多拉回快照（格式不變）；liang_runs：量縮測底快照；liang_meta：量縮測底的 meta。
"""
import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUT_NAME = "screening_data.js"
LOGIC_VERSION = "adj60"  # 邏輯版本：還原價＋量縮測底 MA60。版本不同時，每日模式會忽略舊檔、整窗重算（避免新舊邏輯混用）。
P1 = int(datetime.datetime(2025, 1, 2, tzinfo=datetime.timezone.utc).timestamp())
HEADERS = {"User-Agent": "Mozilla/5.0"}
MAX_WORKERS = 20
SERIES_DAYS = 450  # 每檔 K 線序列保留最近 450 個交易日（1 年圖 + MA200 前置期）
KEEP_RUNS = 30     # 快照保留最近 30 個交易日
CALIB_DATES = ["2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02"]

CONDITIONS = [
    "1 跌深：最近 250 個交易日最大回檔 ≥30%",
    "2 打底：近 60 日最低價高於最近 250 日內最低價（近 60 日沒再破低）",
    "3 長期在下：過去一年內曾連續 20 天以上收在 200T 之下",
    "4 剛突破 200T：近 10 個交易日內站上、站上後至少連續 3 天收在 200T 之上、現在收盤仍在 200T 之上",
    "5 貼著 200T 拉回：收盤高於 200T 0–10%，收盤在 MA20 的 -5% 至 +5% 之間",
    "6 量縮：近 3 日均量 ＜ 20 日均量",
    "7 流動性：20 日均量 ≥500 張、收盤 ≥10 元",
]

CHECK_LABELS = {
    "n>=220": "樣本 n>=220",
    "ma200_valid>=60": "樣本 MA200有效>=60天",
    "1_跌深_maxDD>=30%": "1 跌深>=30%",
    "2_打底_low60>low早期": "2 打底不破低",
    "3_長期在下_連續20天": "3 長期在下連續20天",
    "4a_近10日站上200T": "4a 近10日站上200T",
    "4b_站上後連續>=3天在上": "4b 連續>=3天在上",
    "4c_收盤仍在200T上": "4c 收盤仍在200T上",
    "5a_收盤高200T_0-10%": "5a 高200T 0-10%",
    "5b_收盤在MA20_-5%~+5%": "5b 在MA20 -5%~+5%",
    "6_量縮_vol3<vol20": "6 量縮",
    "7a_20日均量>=500張": "7a 均量>=500張",
    "7b_收盤>=10元": "7b 收盤>=10元",
}

# 量縮測底（7 條，2026/12/19 使用者截圖確認；與 preview/build_preview_v3.py 的
# LIANG_LABELS / eval_liang 同邏輯，key 保持一致，頁面共用同一組標籤）
LIANG_CONDITIONS = [
    "1. 收盤價 > 5 日收盤價平均",
    "2. 收盤價 > 20 日收盤價平均",
    "3. 收盤價 > 60 日收盤價平均",
    "4. 20 日最小收盤價 < 20 日最小 20 日收盤價平均（曾跌破均線測底）",
    "5. 成交張數 > 500 張（當日成交量）",
    "6. 收盤價 < 200 日收盤價平均 × 1.4",
    "7. 200 日收盤價平均連續 10 日上升",
]

LIANG_LABELS = {
    "1_收盤>MA5": "1 收盤>MA5",
    "2_收盤>MA20": "2 收盤>MA20",
    "3_收盤>MA60": "3 收盤>MA60",
    "4_20日最低收盤<20日最低MA20": "4 曾破MA20",
    "5_成交張數>500": "5 量>500張",
    "6_收盤<MA200x1.4": "6 收盤<MA200×1.4",
    "7_MA200連10日上升": "7 MA200連10升",
}

# 單一日期要有這麼多檔含該日資料，才認定該日收盤已公布、可寫快照
MIN_DATE_COVERAGE = 1000


def log(*a):
    print(*a, flush=True)


# ---------- 清單 ----------

def parse_isin_html(path, market, suffix):
    data = open(path, "rb").read().decode("big5", errors="ignore")
    headers = [m for m in re.finditer(r"<B>\s*([^<]+?)\s*<B>", data)]
    seg = None
    for i, h in enumerate(headers):
        if h.group(1).strip() == "股票":
            seg = data[h.end(): headers[i + 1].start() if i + 1 < len(headers) else len(data)]
            break
    assert seg is not None, f"no stock section in {path}"
    rows = re.findall(
        r"<td[^>]*>(\d{4})　([^<]+)</td><td[^>]*>([^<]*)</td><td[^>]*>([^<]*)</td>"
        r"<td[^>]*>([^<]*)</td><td[^>]*>([^<]*)</td>", seg)
    return [{"code": c, "name": n.strip(), "market": market,
             "industry": ind.strip(), "symbol": f"{c}{suffix}"}
            for c, n, _isin, _d, _m, ind in rows]


def load_stocks():
    """優先讀 stocks.json；沒有就抓期交所 ISIN，抓不到再讀 repo 內的 isin_*.html。"""
    js = os.path.join(BASE_DIR, "stocks.json")
    if os.path.exists(js):
        with open(js, encoding="utf-8") as f:
            stocks = json.load(f)
        log(f"清單：stocks.json {len(stocks)} 檔")
        return stocks
    for mode, fn, market, suffix in [(2, "isin_listed.html", "上市", ".TW"),
                                     (4, "isin_otc.html", "上櫃", ".TWO")]:
        path = os.path.join(BASE_DIR, fn)
        if not os.path.exists(path):
            log(f"抓期交所 ISIN（strMode={mode}）…")
            subprocess.run(["curl", "-s", "-m", "60",
                            f"https://isin.twse.com.tw/isin/C_public.jsp?strMode={mode}",
                            "-H", "User-Agent: Mozilla/5.0", "-o", path], check=True)
    stocks = (parse_isin_html(os.path.join(BASE_DIR, "isin_listed.html"), "上市", ".TW")
              + parse_isin_html(os.path.join(BASE_DIR, "isin_otc.html"), "上櫃", ".TWO"))
    log(f"清單：ISIN 一覽表共 {len(stocks)} 檔")
    return stocks


# ---------- Yahoo ----------

def period2_now():
    tomorrow = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)
    return int(tomorrow.timestamp())


def fetch(symbol, p2):
    """Yahoo chart API v8，取還原價。回傳 adjusted OHLCV（adjclose 為收盤，
    開/高/低按 adjclose/close 比例還原；成交量用原始張數）。"""
    url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
           f"?period1={P1}&period2={p2}&interval=1d")
    last_err = None
    for attempt in range(3):
        try:
            r = requests.get(url, headers=HEADERS, timeout=25)
            if r.status_code == 404:
                return None, "404"
            if r.status_code == 429:
                time.sleep(5 + attempt * 5)
                last_err = "429"
                continue
            r.raise_for_status()
            j = r.json()
            res = j.get("chart", {}).get("result")
            if not res:
                return None, f"no-result err={j.get('chart', {}).get('error')}"
            res = res[0]
            ts = res.get("timestamp") or []
            q = res.get("indicators", {}).get("quote", [{}])[0]
            adj = res.get("indicators", {}).get("adjclose", [{}])[0].get("adjclose")
            dates, opens, closes, highs, lows, vols = [], [], [], [], [], []
            for i, t in enumerate(ts):
                c = (q.get("close") or [None] * len(ts))[i]
                if c is None:
                    continue
                a = adj[i] if adj and adj[i] is not None else None
                if a is None:
                    a = float(c)
                    factor = 1.0
                else:
                    factor = float(a) / float(c) if c else 1.0
                o = (q.get("open") or [None] * len(ts))[i]
                h = (q.get("high") or [None] * len(ts))[i]
                l = (q.get("low") or [None] * len(ts))[i]
                v = (q.get("volume") or [None] * len(ts))[i]
                dates.append(datetime.datetime.fromtimestamp(t).strftime("%Y-%m-%d"))
                closes.append(float(a))
                opens.append(float(o) * factor if o is not None else float(a))
                highs.append(float(h) * factor if h is not None else float(a))
                lows.append(float(l) * factor if l is not None else float(a))
                vols.append(int(v) if v is not None else 0)
            if len(closes) < 5:
                return None, f"too-few {len(closes)}"
            return {"dates": dates, "open": opens, "close": closes, "high": highs,
                    "low": lows, "volume": vols}, None
        except Exception as e:
            last_err = str(e)
            time.sleep(1 + attempt)
    return None, f"failed after retries: {last_err}"


def fetch_all(stocks, p2):
    data, errors = {}, []
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(fetch, s["symbol"], p2): s for s in stocks}
        for fut in as_completed(futs):
            s = futs[fut]
            done += 1
            if done % 200 == 0:
                log(f"取資料進度 {done}/{len(stocks)}")
            try:
                d, err = fut.result()
            except Exception as e:
                errors.append((s["symbol"], str(e)))
                continue
            if d is None:
                errors.append((s["symbol"], err))
                continue
            data[s["symbol"]] = (s, d)
    log(f"取到資料 {len(data)} 檔，無資料/失敗 {len(errors)} 檔")
    return data, errors


# ---------- 篩選 ----------

def ma(arr, n):
    return sum(arr[-n:]) / n


def ma200_series(c):
    n = len(c)
    m = [None] * n
    if n < 200:
        return m
    s = sum(c[:200])
    m[199] = s / 200
    for i in range(200, n):
        s += c[i] - c[i - 200]
        m[i] = s / 200
    return m


def truncate(d, target_date):
    idx = d["dates"].index(target_date)
    return {k: v[:idx + 1] for k, v in d.items()}


def evaluate(stock, d):
    c, h, l, v, dates = d["close"], d["high"], d["low"], d["volume"], d["dates"]
    n = len(c)
    close = c[-1]
    ma5, ma10, ma20, ma60 = ma(c, 5), ma(c, 10), ma(c, 20), ma(c, 60)
    w0 = max(0, n - 250)
    high250 = max(h[w0:])
    low_all250 = min(l[w0:])
    maxdd = (high250 - low_all250) / high250 if high250 else 0
    low60 = min(l[-60:])
    low_early = min(l[w0:n - 60]) if n - 60 > w0 else low_all250
    vol20 = sum(v[-20:]) / 20
    vol3 = sum(v[-3:]) / 3
    vol_ratio = vol3 / vol20 if vol20 else 0
    pct_above_ma20 = (close - ma20) / ma20
    m200 = ma200_series(c)
    v0 = max(199, n - 250)
    ma200_valid_days = n - v0 if n > 199 else 0
    ma200_now = m200[-1] if m200[-1] is not None else float("nan")
    run = 0
    best_below_run = 0
    for i in range(v0, n):
        run = run + 1 if c[i] < m200[i] else 0
        best_below_run = max(best_below_run, run)
    streak = 0
    j = n - 1
    while j >= 0 and m200[j] is not None and c[j] >= m200[j]:
        streak += 1
        j -= 1
    cross_idx = j + 1
    cross_date = dates[cross_idx] if streak > 0 else None
    days_since_cross = (n - 1 - cross_idx) if streak > 0 else None
    pct_above_ma200 = (close - ma200_now) / ma200_now if ma200_now == ma200_now else 0.0

    checks = {
        "n>=220": n >= 220,
        "ma200_valid>=60": ma200_valid_days >= 60,
        "1_跌深_maxDD>=30%": maxdd >= 0.30,
        "2_打底_low60>low早期": low60 > low_early,
        "3_長期在下_連續20天": best_below_run >= 20,
        "4a_近10日站上200T": (cross_date is not None) and (days_since_cross <= 9),
        "4b_站上後連續>=3天在上": streak >= 3,
        "4c_收盤仍在200T上": close >= ma200_now,
        "5a_收盤高200T_0-10%": 0 <= pct_above_ma200 <= 0.10,
        "5b_收盤在MA20_-5%~+5%": -0.05 <= pct_above_ma20 <= 0.05,
        "6_量縮_vol3<vol20": vol3 < vol20,
        "7a_20日均量>=500張": vol20 >= 500_000,
        "7b_收盤>=10元": close >= 10,
    }
    passed = all(checks.values())
    rec = {
        "code": stock["code"], "name": stock["name"], "market": stock["market"],
        "ind": stock["industry"], "close": round(close, 2),
        "ma5": round(ma5, 2), "ma10": round(ma10, 2), "ma20": round(ma20, 2),
        "ma60": round(ma60, 2),
        "pct20": round(pct_above_ma20 * 100, 2),
        "dd": round(maxdd * 100, 2),
        "low60": round(low60, 2),
        "volRatio": round(vol_ratio, 2),
        "vol20lots": round(vol20 / 1000, 1),
        "ma200": round(ma200_now, 2),
        "pct200": round(pct_above_ma200 * 100, 2),
        "cross": cross_date,
        "streak": streak,
        "belowRun": best_below_run,
        "failed": [k for k, ok in checks.items() if not ok],
    }
    return rec, passed


def evaluate_liang(stock, d):
    """量縮測底 7 條（d 已截取到基準日）。樣本不足 210 日回傳 (None, False) 跳過。
    與 preview/build_preview_v3.py 的 eval_liang 同邏輯（key 與欄位一致）。"""
    c, v = d["close"], d["volume"]
    n = len(c)
    if n < 210:
        return None, False
    close = c[-1]
    ma5 = ma(c, 5)
    ma20 = ma(c, 20)
    ma60 = ma(c, 60)
    ma200 = ma(c, 200)
    lo20 = min(c[-20:])
    ma20s = [sum(c[j - 19:j + 1]) / 20 for j in range(n - 20, n)]
    lo20ma = min(ma20s)
    ma200s = [sum(c[j - 199:j + 1]) / 200 for j in range(n - 11, n)]
    up10 = all(ma200s[k] > ma200s[k - 1] for k in range(1, len(ma200s)))
    vol_lots = v[-1] / 1000

    checks = {
        "1_收盤>MA5": close > ma5,
        "2_收盤>MA20": close > ma20,
        "3_收盤>MA60": close > ma60,
        "4_20日最低收盤<20日最低MA20": lo20 < lo20ma,
        "5_成交張數>500": vol_lots > 500,
        "6_收盤<MA200x1.4": close < ma200 * 1.4,
        "7_MA200連10日上升": up10,
    }
    passed = all(checks.values())
    rec = {
        "code": stock["code"], "name": stock["name"], "market": stock["market"],
        "ind": stock["industry"], "close": round(close, 2),
        "ma5": round(ma5, 2), "ma20": round(ma20, 2), "ma60": round(ma60, 2),
        "ma200": round(ma200, 2),
        "pct200": round((close - ma200) / ma200 * 100, 2),
        "lo20": round(lo20, 2), "lo20ma": round(lo20ma, 2),
        "volLots": round(vol_lots),
        "ma200chg10": round((ma200s[-1] / ma200s[0] - 1) * 100, 2),
        "failed": [k for k, ok in checks.items() if not ok],
    }
    return rec, passed


def run_calibration(p2):
    log("== 校準：7799 禾榮科 7 條條件（11/27、11/30、12/1、12/2 必須全過）==")
    d, err = fetch("7799.TW", p2)
    if d is None:
        log(f"校準失敗：取不到 7799 資料：{err}")
        return False
    for target in CALIB_DATES:
        if target not in d["dates"]:
            log(f"校準 {target}：非交易日，無法校準")
            return False
        rec, passed = evaluate({"code": "7799", "name": "禾榮科", "market": "上市",
                                "industry": "", "symbol": "7799.TW"},
                               truncate(d, target))
        log(f"校準 {target}：收{rec['close']} 高200T {rec['pct200']:+.2f}% "
            f"站上{rec['cross']} 在上{rec['streak']}天 → "
            f"{'全過' if passed else '未過：' + str(rec['failed'])}")
        if not passed:
            return False
    log("校準四天全過。")
    return True


def date_coverage(data, target):
    """有該日收盤的檔數（Yahoo 當日收盤 null 時該列會被跳過，覆蓋率驟降）。"""
    return sum(1 for _s, d in data.values() if target in d["dates"])


def evaluate_dates(data, dates):
    """對每個基準日算通過＋近榜。回傳 {date: {passed, near_miss}}。
    覆蓋率不足的日期不寫快照（Yahoo 當日收盤尚未公布時避免寫出空快照）。"""
    out = {}
    for target in dates:
        cov = date_coverage(data, target)
        if cov < MIN_DATE_COVERAGE:
            log(f"{target}：覆蓋率只有 {cov} 檔（<{MIN_DATE_COVERAGE}），"
                f"當日收盤尚未公布，跳過不寫快照")
            continue
        passed, near_miss = [], []
        skipped = 0
        for symbol, (s, d) in data.items():
            if target not in d["dates"]:
                skipped += 1
                continue
            rec, ok = evaluate(s, truncate(d, target))
            if ok:
                passed.append(rec)
            elif len(rec["failed"]) == 1:
                near_miss.append(rec)
        passed.sort(key=lambda r: r["pct200"])
        near_miss.sort(key=lambda r: r["code"])
        out[target] = {"date": target, "passed": passed, "near_miss": near_miss,
                       "skipped": skipped}
        log(f"{target}：空轉多通過 {len(passed)} 檔 "
            f"（{', '.join(r['code'] for r in passed) or '無'}），"
            f"近榜 {len(near_miss)} 檔，跳過無該日 {skipped} 檔")
    return out


def evaluate_dates_liang(data, dates):
    """量縮測底：對每個基準日算通過＋近榜（近榜＝恰好 1 條未過）。"""
    out = {}
    for target in dates:
        cov = date_coverage(data, target)
        if cov < MIN_DATE_COVERAGE:
            log(f"{target}：量縮測底覆蓋率只有 {cov} 檔（<{MIN_DATE_COVERAGE}），"
                f"當日收盤尚未公布，跳過不寫快照")
            continue
        passed, near_miss = [], []
        skipped = 0
        for symbol, (s, d) in data.items():
            if target not in d["dates"]:
                skipped += 1
                continue
            rec, ok = evaluate_liang(s, truncate(d, target))
            if rec is None:
                skipped += 1
                continue
            if ok:
                passed.append(rec)
            elif len(rec["failed"]) == 1:
                near_miss.append(rec)
        passed.sort(key=lambda r: r["code"])
        near_miss.sort(key=lambda r: r["code"])
        out[target] = {"date": target, "passed": passed, "near_miss": near_miss,
                       "skipped": skipped}
        log(f"{target}：量縮測底通過 {len(passed)} 檔 "
            f"（{', '.join(r['code'] for r in passed) or '無'}），"
            f"近榜 {len(near_miss)} 檔，跳過無該日／樣本不足 {skipped} 檔")
    return out


def build_series(data, codes):
    series = {}
    for code in sorted(codes):
        sym = None
        for s, d in data.values():
            if s["code"] == code:
                sym = (s, d)
                break
        if sym is None:
            continue
        s, d = sym
        n = len(d["dates"])
        start = max(0, n - SERIES_DAYS)
        series[code] = {
            "name": s["name"], "market": s["market"],
            "dates": d["dates"][start:],
            "open": [round(x, 2) for x in d["open"][start:]],
            "high": [round(x, 2) for x in d["high"][start:]],
            "low": [round(x, 2) for x in d["low"][start:]],
            "close": [round(x, 2) for x in d["close"][start:]],
            "volume": [int(x) for x in d["volume"][start:]],
        }
    return series


def load_existing(path):
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        txt = f.read()
    txt = txt.strip()
    if txt.startswith("window.SCREENING_DATA"):
        txt = txt[len("window.SCREENING_DATA"):].strip()
        if txt.startswith("="):
            txt = txt[1:].strip()
    if txt.endswith(";"):
        txt = txt[:-1]
    return json.loads(txt)


def write_output(path, payload):
    js = "window.SCREENING_DATA = " + json.dumps(payload, ensure_ascii=False) + ";\n"
    with open(path, "w", encoding="utf-8") as f:
        f.write(js)
    log(f"已寫出 {path}（{len(js)} 字元）")


def merge_runs(old, new):
    by_date = {r["date"]: r for r in old}
    by_date.update({r["date"]: r for r in new})
    merged = [by_date[d] for d in sorted(by_date)]
    return merged[-KEEP_RUNS:]


def merge_series(old, fresh):
    """合併 K 線序列：以最後一日較新的那份為準。
    Yahoo 當日收盤偶爾晚到／回歸 null，舊檔可能反而比新取的更完整，不可直接覆蓋。"""
    merged = dict(old or {})
    for code, s in fresh.items():
        if code not in merged or s["dates"][-1] >= merged[code]["dates"][-1]:
            merged[code] = s
    return merged


def build_liang_meta(generated_at, liang_list, universe, fetched, kong_latest):
    liang_latest = liang_list[-1]["date"] if liang_list else None
    note = "量縮測底：近榜＝只差 1 條。查一檔僅限資料檔內有 K 線的股票（30 天內曾入選或近榜）"
    if liang_latest and kong_latest and liang_latest < kong_latest:
        note += f"；{kong_latest} 收盤 Yahoo 尚未提供，量縮測底暫停留在 {liang_latest}"
    return {
        "generated_at": generated_at,
        "latest_date": liang_latest,
        "universe": universe,
        "fetched": fetched,
        "conditions": LIANG_CONDITIONS,
        "source": "Yahoo Finance chart API v8，interval=1d（還原價）",
        "note": note,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dates", default="", help="回補模式：逗號分隔的基準日，如 2026-12-11,2026-12-14")
    ap.add_argument("--out", default=os.path.join(BASE_DIR, OUT_NAME))
    ap.add_argument("--skip-calibration", action="store_true")
    args = ap.parse_args()

    p2 = period2_now()
    if not args.skip_calibration:
        if not run_calibration(p2):
            log("校準未全過，中止。")
            sys.exit(1)

    stocks = load_stocks()
    data, errors = fetch_all(stocks, p2)
    if len(data) < 1500:
        log(f"取到資料只有 {len(data)} 檔，太少，中止（可能 Yahoo 被擋）。")
        sys.exit(1)

    # 最新交易日 = 最多檔的最後一日
    last_counts = {}
    for _s, d in data.values():
        last_counts[d["dates"][-1]] = last_counts.get(d["dates"][-1], 0) + 1
    latest_date = max(last_counts, key=lambda k: last_counts[k])
    log(f"最新交易日：{latest_date}（{last_counts[latest_date]} 檔）")

    existing = load_existing(args.out)
    # 邏輯版本不同（例如價格改還原價、量縮測底改 MA60）時，舊快照是舊邏輯算的，
    # 全部捨棄、整窗重算，避免新舊混用。
    if existing and existing.get("meta", {}).get("logic_version") != LOGIC_VERSION:
        log(f"邏輯版本不同（舊檔 {existing.get('meta', {}).get('logic_version')} → {LOGIC_VERSION}），"
            f"捨棄舊快照、整窗重算。")
        existing = None
    old_runs = existing.get("runs", []) if existing else []
    old_liang = existing.get("liang_runs", []) if existing else []
    old_series = existing.get("series", {}) if existing else []

    if args.dates:
        # 回補模式：空轉多快照已有的保留原樣、缺的才重算；量縮測底為指定日期補快照
        dates = [x.strip() for x in args.dates.split(",") if x.strip()]
        have_kong = {r["date"] for r in old_runs}
        missing_kong = [d for d in dates if d not in have_kong]
        new_kong = list(evaluate_dates(data, missing_kong).values()) if missing_kong else []
        new_liang = list(evaluate_dates_liang(data, dates).values())
        if not new_kong and not new_liang:
            log("指定日期皆無新快照可寫，不更動檔案。")
            return
        run_list = merge_runs(old_runs, new_kong)
        liang_list = merge_runs(old_liang, new_liang)
    else:
        # 每日模式：最新交易日兩策略一起算；同時補上量縮測底缺失的日期
        # （例如 Yahoo 晚到才給收盤的那幾天），缺口只看快照日曆內的日期。
        # 30 天回補：若最近 30 個交易日內有缺的空轉多快照（例如資料檔建立時
        # 只從 12/11 開始算，缺 11/9–12/10），一併補上；之後每天只剩最新
        # 一天要算。liang 缺口由下面的 gap_dates 從補齊後的 run_list 導出，
        # 所以兩個策略的舊日期會在同一次跑完一起補齊。
        have_kong = {r["date"] for r in old_runs}
        all_dates = sorted({dt for _s, d in data.values()
                            for dt in d["dates"] if dt <= latest_date})
        window = all_dates[-KEEP_RUNS:]
        missing_kong = [d for d in window if d not in have_kong]
        new_kong = list(evaluate_dates(data, missing_kong).values()) if missing_kong else []
        if missing_kong:
            log(f"回補空轉多快照 {len(missing_kong)} 天："
                f"{missing_kong[0]}–{missing_kong[-1]}")
        run_list = merge_runs(old_runs, new_kong)
        have_liang = {r["date"] for r in old_liang}
        gap_dates = sorted({r["date"] for r in run_list
                            if r["date"] not in have_liang
                            and r["date"] <= latest_date})
        new_liang = list(evaluate_dates_liang(data, gap_dates).values()) if gap_dates else []
        if not new_kong and not new_liang:
            log(f"{latest_date} 已有快照、量縮測底亦無缺口，不重跑。")
            return
        liang_list = merge_runs(old_liang, new_liang)

    codes = set()
    for r in run_list + liang_list:
        codes.update(x["code"] for x in r["passed"])
        codes.update(x["code"] for x in r["near_miss"])
    fresh_series = build_series(data, codes)
    series = merge_series(old_series, fresh_series)
    log(f"序列：{len(series)} 檔（新取 {len(fresh_series)} 檔，兩策略入選＋近榜）")

    generated_at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    kong_latest = run_list[-1]["date"] if run_list else latest_date
    payload = {
        "meta": {
            "generated_at": generated_at,
            "latest_date": kong_latest,
            "logic_version": LOGIC_VERSION,
            "universe": len(stocks),
            "fetched": len(data),
            "failed": len(errors),
            "conditions": CONDITIONS,
            "liang_conditions": LIANG_CONDITIONS,
            "source": "Yahoo Finance chart API v8，interval=1d（還原價）",
            "note": "查一檔僅限資料檔內有 K 線的股票（30 天內曾入選或近榜）",
        },
        "runs": run_list,
        "liang_runs": liang_list,
        "liang_meta": build_liang_meta(generated_at, liang_list, len(stocks),
                                        len(data), kong_latest),
        "series": series,
    }
    write_output(args.out, payload)


if __name__ == "__main__":
    main()
