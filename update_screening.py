#!/usr/bin/env python3
"""台股「空轉多拉回」選股 HTML 自動更新版：每日篩選腳本。

篩選條件（7 條，日線，上市+上櫃，全部都要過）：
  1. 跌深：最近 250 個交易日內最高價到最低價的最大回檔 >= 30%。
  2. 打底：近 60 個交易日最低價高於最近 250 個交易日內的最低價（近 60 日沒再破低）。
  3. 長期在 200T 之下：過去一年（最近 250 個交易日）內，曾連續 20 天以上收盤在 200T 之下。
  4. 剛突破 200T：目前連續收在 200T 之上的這一段，第一天距今 <= 9 個交易日
     （近 10 個交易日內站上），站上後至少連續 3 天收在 200T 之上，現在收盤仍在 200T 之上。
  5. 還貼著 200T 拉回：收盤高於 200T 0% 至 10%（含）；收盤在 MA20 的 -5% 至 +5% 之間。
  6. 量縮：近 3 日均量 < 20 日均量。
  7. 流動性：20 日均量 >= 500 張、收盤 >= 10 元。
近榜：只差 1 個子項（12 個檢查子項中恰好 1 個未過，含樣本門檻 n>=220、MA200 有效>=60 天）。
注意：第 6 條「MA20 走平」已於 2026/12/17 取消，不在條件裡。

資料：Yahoo Finance chart API v8，未還原日線（period1 2025-01-02 起，interval=1d）。
清單：stocks.json（上市 1,058 檔 + 上櫃 900 檔 = 1,958 檔）；若無該檔，改抓期交所 ISIN 一覽表。

用法：
  python update_screening.py                  # 每日模式：取最新交易日快照，附加到 screening_data.js（保留最近 30 個交易日）
  python update_screening.py --dates 2026-12-11,2026-12-14,2026-12-15,2026-12-16,2026-12-17
                                              # 回補模式：用指定日期重建 screening_data.js（初次建檔用）
  python update_screening.py --out screening_data.js --skip-calibration   # 測試用
產出：screening_data.js（window.SCREENING_DATA = {...}），給 index.html 讀取。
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
            dates, opens, closes, highs, lows, vols = [], [], [], [], [], []
            for t, o, c, h, l, v in zip(ts, q.get("open") or [], q.get("close") or [],
                                        q.get("high") or [], q.get("low") or [],
                                        q.get("volume") or []):
                if c is None:
                    continue
                dates.append(datetime.datetime.fromtimestamp(t).strftime("%Y-%m-%d"))
                opens.append(float(o) if o is not None else float(c))
                closes.append(float(c))
                highs.append(float(h) if h is not None else float(c))
                lows.append(float(l) if l is not None else float(c))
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


def evaluate_dates(data, dates):
    """對每個基準日算通過＋近榜。回傳 {date: {passed, near_miss}}。"""
    out = {}
    for target in dates:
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
        log(f"{target}：通過 {len(passed)} 檔 "
            f"（{', '.join(r['code'] for r in passed) or '無'}），"
            f"近榜 {len(near_miss)} 檔，跳過無該日 {skipped} 檔")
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

    if args.dates:
        dates = [x.strip() for x in args.dates.split(",") if x.strip()]
        runs = evaluate_dates(data, dates)
        run_list = [runs[d] for d in sorted(runs)]
        existing = None
    else:
        existing = load_existing(args.out)
        if existing:
            have = {r["date"] for r in existing.get("runs", [])}
            if latest_date in have:
                log(f"{latest_date} 已有快照，不重跑。")
                return
        runs = evaluate_dates(data, [latest_date])
        run_list = (existing.get("runs", []) if existing else []) + [runs[latest_date]]
        run_list.sort(key=lambda r: r["date"])
        run_list = run_list[-KEEP_RUNS:]

    codes = set()
    for r in run_list:
        codes.update(x["code"] for x in r["passed"])
        codes.update(x["code"] for x in r["near_miss"])
    series = build_series(data, codes)
    log(f"序列：{len(series)} 檔（窗口內入選＋近榜）")

    payload = {
        "meta": {
            "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "latest_date": run_list[-1]["date"] if run_list else latest_date,
            "universe": len(stocks),
            "fetched": len(data),
            "failed": len(errors),
            "conditions": CONDITIONS,
            "source": "Yahoo Finance chart API v8，interval=1d（未還原）",
            "note": "查一檔僅限資料檔內有 K 線的股票（30 天內曾入選或近榜）",
        },
        "runs": run_list,
        "series": series,
    }
    write_output(args.out, payload)


if __name__ == "__main__":
    main()
