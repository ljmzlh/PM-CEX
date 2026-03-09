import asyncio
import websockets
import json
import requests
import pandas as pd

class DeribitAutoScanner:
    def __init__(self, target_threshold=2500):
        self.url = "wss://www.deribit.com/ws/api/v2"
        self.rest_url = "https://www.deribit.com/api/v2/public/get_instruments"
        self.target_threshold = target_threshold
        self.instruments = []
        self.books = {}

    def fetch_active_instruments(self):
        """用最稳健的方式嗅探 ETH-USDC 线性期权"""
        print("[*] 正在嗅探市场数据...")
        
        # 尝试两个可能的 currency 参数
        for curr in ["USDC", "ETH_USDC"]:
            params = {"currency": curr, "kind": "option", "expired": "false"}
            try:
                resp = requests.get(self.rest_url, params=params).json()
                result = resp.get("result", [])
                
                if not result:
                    continue
                
                df = pd.DataFrame(result)
                # 筛选包含 ETH 且是 Call 的合约 (线性期权名通常形如 ETH_USDC-27MAR26-2500-C)
                # 排除名字里带 -P (Put) 的
                df = df[df['instrument_name'].str.contains('ETH') & df['instrument_name'].str.endswith('-C')]
                
                if df.empty:
                    continue

                # 选取行权价在 X 附近的
                df = df[(df['strike'] >= self.target_threshold - 500) & 
                        (df['strike'] <= self.target_threshold + 500)]
                
                if not df.empty:
                    # 选最近到期的
                    nearest_expiry = df['expiration_timestamp'].min()
                    df = df[df['expiration_timestamp'] == nearest_expiry]
                    
                    self.instruments = df['instrument_name'].tolist()
                    print(f"[+] 成功锁定 {len(self.instruments)} 个合约，使用的参数为: currency={curr}")
                    print(f"[+] 监控列表: {self.instruments}")
                    return self.instruments
            except Exception as e:
                print(f"[!] 尝试 {curr} 时出错: {e}")
                
        print("[-] 严重错误：无法在 Deribit 找到任何活跃的 ETH 线性期权合约。")
        return []

    async def connect_and_monitor(self):
        if not self.instruments:
            self.fetch_active_instruments()
        
        if not self.instruments:
            return

        async with websockets.connect(self.url) as ws:
            # 订阅 ticker 频道（因为 ticker 比 book 更稳定，包含 L1 价格）
            channels = [f"ticker.{i}.100ms" for i in self.instruments]
            sub_msg = {
                "jsonrpc": "2.0", "method": "public/subscribe",
                "params": {"channels": channels}
            }
            await ws.send(json.dumps(sub_msg))

            while True:
                msg = json.loads(await ws.recv())
                if "params" in msg:
                    data = msg["params"]["data"]
                    instr = data["instrument_name"]
                    
                    self.books[instr] = {
                        "bid": data.get("best_bid_price", 0),
                        "ask": data.get("best_ask_price", 0),
                        "ask_size": data.get("best_ask_amount", 0)
                    }
                    self.print_dashboard()

    def print_dashboard(self):
        print("\n" + "="*80)
        print(f"TIME: {pd.Timestamp.now().strftime('%H:%M:%S')} | 阈值 X={self.target_threshold}")
        # 增加表头：Bid_Size, Bid_Price | Ask_Price, Ask_Size
        header = f"{'Tag':<4} | {'Instrument':<22} | {'BidSize':>8} | {'Bid':>8} | {'Ask':>8} | {'AskSize':<8}"
        print(header)
        print("-" * 80)
        
        for name, d in self.books.items():
            strike_str = name.split('-')[2].replace('d', '.')
            strike = float(strike_str)
            tag = "K1" if strike < self.target_threshold else "K2"
            
            # 如果价格是 0，说明该侧无挂单
            bid_p = f"{d['bid']:.2f}" if d['bid'] > 0 else "N/A"
            ask_p = f"{d['ask']:.2f}" if d['ask'] > 0 else "N/A"
            bid_s = f"{d.get('bid_size', 0):.1f}"
            ask_s = f"{d.get('ask_size', 0):.1f}"

            print(f"{tag:<4} | {name:<22} | {bid_s:>8} | {bid_p:>8} | {ask_p:>8} | {ask_s:<8}")
            
if __name__ == "__main__":
    scanner = DeribitAutoScanner(target_threshold=2500)
    asyncio.run(scanner.connect_and_monitor())