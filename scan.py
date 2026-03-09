import json
import time
import threading
import requests
import sys
import os
from datetime import datetime, timezone
from websocket import WebSocketApp
from websockets.sync.client import connect

# ================= 传感器 A：Polymarket =================
class PMScanner(threading.Thread):
    def __init__(self, token_id, callback):
        super().__init__(daemon=True)
        self.token_id = str(token_id)
        self.callback = callback
        self.asks = {}
        self.lock = threading.Lock()

    def get_snapshot(self):
        try:
            url = f"https://clob.polymarket.com/book?token_id={self.token_id}"
            r = requests.get(url).json()
            with self.lock:
                self.asks = {float(x['price']): float(x['size']) for x in r.get('asks', []) if float(x['size']) > 1.0}
        except: pass

    def on_message(self, ws, message):
        data = json.loads(message)
        e_type = data.get("event_type")
        updated = False
        if e_type == "book" and str(data.get("asset_id")) == self.token_id:
            with self.lock:
                self.asks = {float(x['price']): float(x['size']) for x in data.get('asks', []) if float(x['size']) > 1.0}
            updated = True
        elif e_type == "price_change":
            for pc in data.get("price_changes", []):
                if str(pc.get("asset_id")) == self.token_id:
                    if pc.get("side", "").lower() in ["sell", "ask"]:
                        p, s = float(pc.get("price", 0)), float(pc.get("size", 0))
                        with self.lock:
                            if s < 1.0: self.asks.pop(p, None)
                            else: self.asks[p] = s
                        updated = True
        if updated: self.callback()

    def get_best_ask_info(self):
        with self.lock:
            if not self.asks: return None, 0
            best_p = min(self.asks.keys())
            return best_p, self.asks[best_p]

    def run(self):
        self.get_snapshot()
        ws = WebSocketApp("wss://ws-subscriptions-clob.polymarket.com/ws/market",
            on_open=lambda ws: ws.send(json.dumps({"type": "subscribe", "assets_ids": [self.token_id], "channel": "market"})),
            on_message=self.on_message)
        ws.run_forever(ping_interval=10)

# ================= 传感器 B：Deribit =================
class DeribitScanner(threading.Thread):
    def __init__(self, x_threshold, callback, target_ts):
        super().__init__(daemon=True)
        self.X = x_threshold
        self.callback = callback
        self.target_ts = target_ts
        self.candidates = []
        self.prices = {}
        self.matched_date = "N/A"

    def sniffer(self):
        url = "https://www.deribit.com/api/v2/public/get_instruments"
        r = requests.get(url, params={"currency": "USDC", "kind": "option"}).json()
        raw = r.get("result", [])
        filtered = [i for i in raw if "ETH" in i["instrument_name"] and i["instrument_name"].endswith("-C")]
        
        all_expiries = sorted(list(set([i["expiration_timestamp"] for i in filtered])))
        target_exp = next((exp for exp in all_expiries if exp/1000 >= self.target_ts), 0)
        
        if not target_exp: return

        self.matched_date = datetime.fromtimestamp(target_exp/1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for i in filtered:
            if i["expiration_timestamp"] == target_exp:
                strike = float(i["instrument_name"].split("-")[2].replace("d", "."))
                if self.X - 150 <= strike <= self.X + 150:
                    i["strike_val"] = strike
                    self.candidates.append(i)
                    self.prices[i["instrument_name"]] = {"ask": 0, "ask_sz": 0, "bid": 0, "bid_sz": 0}
        self.candidates.sort(key=lambda x: x["strike_val"])

    def run(self):
        channels = [f"ticker.{c['instrument_name']}.100ms" for c in self.candidates]
        with connect("wss://www.deribit.com/ws/api/v2") as ws:
            ws.send(json.dumps({"jsonrpc":"2.0","method":"public/subscribe","params":{"channels":channels}}))
            for message in ws:
                data = json.loads(message)
                if "params" in data:
                    res = data["params"]["data"]
                    name = res["instrument_name"]
                    self.prices[name] = {
                        "ask": res.get("best_ask_price", 0), "ask_sz": res.get("best_ask_amount", 0),
                        "bid": res.get("best_bid_price", 0), "bid_sz": res.get("best_bid_amount", 0)
                    }
                    self.callback()

# ================= 指挥官：DualScanner =================
class DualScanner:
    def __init__(self, pm_token, x_threshold, end_date_str):
        self.X = x_threshold
        self.end_date_str = end_date_str
        dt = datetime.strptime(end_date_str, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        self.target_ts = int(dt.timestamp())
        
        self.pm = PMScanner(pm_token, self.engine)
        self.cex = DeribitScanner(x_threshold, self.engine, self.target_ts)
        self.lock = threading.Lock()
        self.last_print = 0

    def engine(self):
        with self.lock:
            p_no, p_no_sz = self.pm.get_best_ask_info()
            now = time.time()
            if not p_no or now - self.last_print < 0.2: return

            results = []
            for i in range(len(self.cex.candidates)):
                for j in range(i + 1, len(self.cex.candidates)):
                    k1, k2 = self.cex.candidates[i], self.cex.candidates[j]
                    k1_v, k2_v = k1['strike_val'], k2['strike_val']
                    d1, d2 = self.cex.prices[k1['instrument_name']], self.cex.prices[k2['instrument_name']]
                    
                    c_net = d1['ask'] - d2['bid']
                    if d1['ask'] == 0 or d2['bid'] == 0 or c_net <= 0: continue

                    effective_gap = min(k2_v, self.X) - k1_v
                    if effective_gap <= c_net:
                        roc_raw, rho_range, rho_opt, bonus, max_cap = -1.0, "INVALID", 0.0, 0.0, 0.0
                    else:
                        rho_max, rho_min = (1 - p_no) / c_net, p_no / (effective_gap - c_net)
                        rho_range = f"{rho_min:.3f}-{rho_max:.3f}"
                        rho_opt = 1.0 / effective_gap
                        unit_cost = p_no + (rho_opt * c_net)
                        roc_raw = (1.0 - unit_cost) / unit_cost
                        bonus = rho_opt * (k2_v - self.X) if k2_v > self.X else 0
                        n_limit = min(p_no_sz, d1['ask_sz']/rho_opt, d2['bid_sz']/rho_opt)
                        max_cap = n_limit * unit_cost

                    results.append({
                        "pair": f"{int(k1_v)}/{int(k2_v)}",
                        "type": "Cap" if k2_v < self.X else "Slope",
                        "range": rho_range, "opt": rho_opt,
                        "roc_v": f"{roc_raw*100:>6.2f}%", "bonus_v": f"+{bonus*100:>6.2f}%",
                        "cap_v": f"${max_cap:>7.1f}", "roc_raw": roc_raw
                    })

            # --- 刷新看板打印逻辑 (修复残影 Bug) ---
            # \033[H: 游标置顶 | \033[K: 清除当前行到末尾
            sys.stdout.write("\033[H") 
            
            # 使用 \033[K 确保每一行都能干净地覆盖旧内容
            print(f"{'='*105}\033[K")
            print(f"[{time.strftime('%H:%M:%S')}] 矩阵对撞看板 | 目标 X: {self.X}\033[K")
            print(f"PM 状态 >>  价格(NO): {p_no:.4f}  |  挂单深度(SZ): {p_no_sz:.1f}\033[K")
            print(f"日期对齐 >> PM 结算: {self.end_date_str}  |  Option 到期: {self.cex.matched_date}\033[K")
            print(f"{'-' * 105}\033[K")
            print(f"{'组合(K1/K2)':<12} | {'类型':<4} | {'ρ-区间':<13} | {'ρ-最优':<5} | {'保底ROC%':>6} | {'潜在Bonus%':>8} | {'容量'}\033[K")
            print(f"{'-' * 105}\033[K")
            
            results = sorted(results, key=lambda x: x['roc_raw'], reverse=True)
            for r in results[:12]:
                color = "\033[92m" if r['roc_raw'] > 0 else "\033[90m"
                print(f"{color}{r['pair']:<12} | {r['type']:<4} | {r['range']:<13} | {r['opt']:<7.4f} | {r['roc_v']:>8} | {r['bonus_v']:>10} | {r['cap_v']:>10}\033[0m\033[K")
            
            # 补两行全空行清空下方旧区域
            print("\033[K")
            print("\033[K")
            sys.stdout.flush()
            self.last_print = now

    def start(self):
        os.system('cls' if os.name == 'nt' else 'clear')
        self.cex.sniffer()
        self.pm.start()
        self.cex.start()
        while True: time.sleep(1)

if __name__ == "__main__":
    TOKEN_ID_3000 = "58758190161686008812523842428554078377539086630680254112201711263040340377960"
    TOKEN_ID_3100 = "594280186616413307375490568672268417696380920558091959248701596517809911891"
    TOKEN_ID_3200 = "64115557603578632242529751762115900207850737541617939188926730161775953782718"

    
    
    TARGET_X = 3000.0
    END_DATE = "2025-12-29T17:00:00Z" 
    
    scanner = DualScanner(TOKEN_ID_3000, TARGET_X, END_DATE)
    scanner.start()