import json
import time
import threading
import asyncio
import requests
import websockets
from websocket import WebSocketApp

# ================= PM 端 (保持你提供的逻辑) =================
class OrderBookMaintainer:
    def __init__(self, token_id):
        self.token_id = str(token_id)
        self.ws_url = "wss://ws-subscriptions-clob.polymarket.com/ws/market" 
        self.bids = {}
        self.asks = {}
        self.lock = threading.Lock()
        
    def on_message(self, ws, message):
        try:
            data = json.loads(message)
            e_type = data.get("event_type")
            if e_type == "book" and str(data.get("asset_id")) == self.token_id:
                with self.lock:
                    self.bids = {float(x['price']): float(x['size']) for x in data.get('bids', [])}
                    self.asks = {float(x['price']): float(x['size']) for x in data.get('asks', [])}
            elif e_type == "price_change":
                for pc in data.get("price_changes", []):
                    if str(pc.get("asset_id")) == self.token_id:
                        side, p, s = pc.get("side", "").lower(), float(pc.get("price", 0)), float(pc.get("size", 0))
                        with self.lock:
                            target = self.bids if side in ["buy", "bid"] else self.asks
                            if s == 0: target.pop(p, None)
                            else: target[p] = s
        except: pass

    def get_best_ask(self):
        with self.lock: return min(self.asks.keys()) if self.asks else None

    def run_ws(self):
        ws = WebSocketApp(self.ws_url, 
                         on_open=lambda ws: ws.send(json.dumps({"type": "subscribe", "assets_ids": [self.token_id], "channel": "market"})),
                         on_message=self.on_message)
        ws.run_forever(ping_interval=10)

# ================= Deribit 对撞机 (最强防御逻辑) =================
class UnifiedScanner:
    def __init__(self, pm_token, x_val):
        self.pm = OrderBookMaintainer(pm_token)
        self.X = x_val
        self.k1_name, self.k2_name = None, None
        self.k1_ask, self.k2_bid = 0.0, 0.0

    def auto_select_k1_k2(self):
        print(f"[*] 正在尝试获取 Deribit 线性期权...")
        url = "https://www.deribit.com/api/v2/public/get_instruments"
        
        for curr in ["USDC", "ETH_USDC"]:
            try:
                # 1. 基础请求
                r = requests.get(url, params={"currency": curr, "kind": "option"}).json()
                raw_list = r.get("result", [])
                if not raw_list: continue

                # 2. 原生 Python 过滤 (不用 pandas 防止 KeyError)
                # 条件：包含 ETH，包含 JAN26，是 Call (-C)
                filtered = [i for i in raw_list if 
                            "instrument_name" in i and 
                            "ETH" in i["instrument_name"] and 
                            "JAN26" in i["instrument_name"] and 
                            i["instrument_name"].endswith("-C")]

                if not filtered: continue

                # 3. 按到期时间排序，取最近的到期日
                min_exp = min([i["expiration_timestamp"] for i in filtered])
                current_batch = [i for i in filtered if i["expiration_timestamp"] == min_exp]

                # 4. 自动匹配 K1/K2
                # 将 strike 提取出来并解析
                for i in current_batch:
                    i["strike_val"] = float(i["instrument_name"].split("-")[2].replace("d", "."))

                k1_cands = sorted([i for i in current_batch if i["strike_val"] < self.X], key=lambda x: x["strike_val"], reverse=True)
                k2_cands = sorted([i for i in current_batch if i["strike_val"] >= self.X], key=lambda x: x["strike_val"])

                if k1_cands and k2_cands:
                    self.k1_name = k1_cands[0]["instrument_name"]
                    self.k2_name = k2_cands[0]["instrument_name"]
                    print(f"[+] 匹配成功! K1: {self.k1_name} | K2: {self.k2_name}")
                    return True
            except Exception as e:
                print(f"[!] {curr} 路径尝试失败: {e}")
        
        print("[-] 错误: 无法自动找到匹配 X=3000 的合约。")
        return False

    async def deribit_ws(self):
        async with websockets.connect("wss://www.deribit.com/ws/api/v2") as ws:
            # 订阅
            sub = {"jsonrpc": "2.0", "method": "public/subscribe", "params": {"channels": [f"ticker.{self.k1_name}.100ms", f"ticker.{self.k2_name}.100ms"]}}
            await ws.send(json.dumps(sub))
            print("[*] Deribit 数据流已开启")
            while True:
                msg = json.loads(await ws.recv())
                if "params" in msg:
                    d = msg["params"]["data"]
                    if d["instrument_name"] == self.k1_name: self.k1_ask = d.get("best_ask_price", 0)
                    if d["instrument_name"] == self.k2_name: self.k2_bid = d.get("best_bid_price", 0)
                    self.on_tick()

    def on_tick(self):
        p_no = self.pm.get_best_ask()
        c_net = self.k1_ask - self.k2_bid
        if not p_no or c_net <= 0: return
        
        k1_strike = float(self.k1_name.split("-")[2].replace("d", "."))
        denom = (self.X - k1_strike) - c_net
        if denom <= 0: return
        
        r_min, r_max = p_no / denom, (1 - p_no) / c_net
        is_opp = r_min < r_max
        color = "\033[92m" if is_opp else "\033[90m"
        print(f"\r{color}[{time.strftime('%H:%M:%S')}] PM:{p_no:.4f} | Cnet:{c_net:.2f} | ρ:[{r_min:.2f}-{r_max:.2f}]\033[0m", end="")

    async def run(self):
        if self.auto_select_k1_k2():
            threading.Thread(target=self.pm.run_ws, daemon=True).start()
            await self.deribit_ws()

if __name__ == "__main__":
    scanner = UnifiedScanner(
        pm_token="55707436471152599984937928890239626635948323402483725296848308963082399901855",
        x_val=3000.0
    )
    asyncio.run(scanner.run())