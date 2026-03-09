import json
import time
import threading
from py_clob_client.client import ClobClient
from py_clob_client.constants import POLYGON
from websocket import WebSocketApp

class OrderBookMaintainer:
    def __init__(self, token_id):
        self.token_id = str(token_id)
        self.host = "https://clob.polymarket.com"
        # 2025 官方指定 market 频道地址
        self.ws_url = "wss://ws-subscriptions-clob.polymarket.com/ws/market" 
        self.client = ClobClient(self.host, chain_id=POLYGON)
        
        self.bids = {}
        self.asks = {}
        self.last_update_time = time.time()
        
        # 调试统计
        self.stats = {"total": 0, "updates": 0, "ignored": 0}
        self.lock = threading.Lock()

    def _get_snapshot(self):
        """获取初始快照"""
        try:
            print(f"[*] 正在拉取初始快照...")
            snapshot = self.client.get_order_book(self.token_id)
            with self.lock:
                self.bids = {float(b.price): float(b.size) for b in snapshot.bids}
                self.asks = {float(a.price): float(a.size) for a in snapshot.asks}
            print(f"[+] 快照拉取成功。")
        except Exception as e:
            print(f"[-] 快照失败: {e}")

    def on_open(self, ws):
        print("[*] WS 连接已建立，发送订阅请求...")
        ws.send(json.dumps({
            "type": "subscribe",
            "assets_ids": [self.token_id],
            "channel": "market"
        }))

    def on_message(self, ws, message):
        """核心修复：处理 2025.09 新版 price_change 结构"""
        self.stats["total"] += 1
        try:
            data = json.loads(message)
            e_type = data.get("event_type")

            # 1. 处理全量订单簿消息 (book)
            if e_type == "book" and str(data.get("asset_id")) == self.token_id:
                self._apply_book_update(data)
                self.stats["updates"] += 1

            # 2. 处理增量报价消息 (price_change) - 2025 新结构
            elif e_type == "price_change":
                # 新版 asset_id 在 price_changes 数组内部
                changes = data.get("price_changes", [])
                updated = False
                for pc in changes:
                    if str(pc.get("asset_id")) == self.token_id:
                        self._apply_price_change(pc)
                        updated = True
                
                if updated:
                    self.stats["updates"] += 1
                    self.last_update_time = time.time()
                else:
                    self.stats["ignored"] += 1
            else:
                self.stats["ignored"] += 1

        except Exception as e:
            print(f"\n[-] 解析异常: {e}")

    def _apply_book_update(self, data):
        """处理 book 类型的全量更新"""
        with self.lock:
            # 清空并重新填充（也可选增量，但 book 通常代表同步点）
            if "bids" in data:
                self.bids = {float(x['price']): float(x['size']) for x in data['bids']}
            if "asks" in data:
                self.asks = {float(x['price']): float(x['size']) for x in data['asks']}
            self.last_update_time = time.time()

    def _apply_price_change(self, pc):
        """处理新版 price_change 增量"""
        side = pc.get("side", "").lower()
        price = float(pc.get("price", 0))
        size = float(pc.get("size", 0))
        
        with self.lock:
            target = self.bids if side in ["buy", "bid"] else self.asks
            if size == 0:
                target.pop(price, None)
            else:
                target[price] = size
            
            # 2025 新增字段：直接校准最优价（可选）
            # if "best_bid" in pc: self.bids[float(pc["best_bid"])] = ...

    def display_loop(self):
        while True:
            time.sleep(5)
            with self.lock:
                if not self.bids or not self.asks:
                    print(f"[{time.strftime('%H:%M:%S')}] 等待数据跳动...")
                    continue
                
                b = sorted(self.bids.items(), key=lambda x: x[0], reverse=True)
                a = sorted(self.asks.items(), key=lambda x: x[0])
                
                idle = round(time.time() - self.last_update_time, 1)
                print(f"\n" + "="*45)
                print(f"时间: {time.strftime('%H:%M:%S')} | 延迟: {idle}s")
                print(f"买一 (Bid): {b[0][0]:.4f} ({b[0][1]})")
                print(f"卖一 (Ask): {a[0][0]:.4f} ({a[0][1]})")
                print(f"统计: 总包({self.stats['total']}) | 有效更新({self.stats['updates']})")
                print("="*45)

    def run(self):
        self._get_snapshot()
        threading.Thread(target=self.display_loop, daemon=True).start()
        ws = WebSocketApp(
            self.ws_url,
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=lambda ws, e: print(f"\n[-] WS错误: {e}"),
            on_close=lambda ws, s, m: print("\n[!] 连接已断开")
        )
        ws.run_forever(ping_interval=10, ping_timeout=5)

if __name__ == "__main__":
    TOKEN_ID = "105356059825044805776576168852160163207727019288208886610047082026174018881667"
    maintainer = OrderBookMaintainer(TOKEN_ID)
    try:
        maintainer.run()
    except KeyboardInterrupt:
        print("\n[*] 退出")