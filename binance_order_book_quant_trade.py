import asyncio
import json
import time
import hashlib
import hmac
import urllib.parse
import aiohttp
import numpy as np
from decimal import Decimal, getcontext
from websockets import connect
from multiprocessing import shared_memory
from collections import deque
import uvloop
from cython import compiled
import os
import  requests 
from sklearn.linear_model import LinearRegression
import pandas as pd
from datetime import datetime
from binance.websocket.um_futures.websocket_client import UMFuturesWebsocketClient
# 系统初始化配置
uvloop.install()
getcontext().prec = 8
api_key = os.getenv('BINANCE_SUB_ACCOUNT_API_KEY')
secret_key = os.getenv('BINANCE_SUB_ACCOUNT_API_SECRET_KEY')
API_KEY = api_key
API_SECRET = secret_key
SYMBOL = "BTCUSDT"
INTERVAL = '1m'
# ma_short_window = deque(maxlen=50) #短MA窗口
# ma_long_window = deque(maxlen=120) #长MA窗口
last_relation = None #记录上一次MA关系 


def create_or_attach_shared_memory(name, size):
    # 尝试打开已存在的共享内存块
    try:
        existing_shm = shared_memory.SharedMemory(name=name)
        print(f"Attached to existing shared memory block '{name}'.")
        return existing_shm
    except FileNotFoundError:
        # 如果不存在，则创建一个新的共享内存块
        new_shm = shared_memory.SharedMemory(create=True, name=name, size=size)
        print(f"Created new shared memory block '{name}' with size {size} bytes.")
        return new_shm
    
# 共享内存初始化
# order_book_shm = shared_memory.SharedMemory(name='binance_orderbook', create=True, size=32768)
order_book_shm = create_or_attach_shared_memory('binance_orderbook',32768)
order_book_buffer = np.ndarray(shape=(4096,), dtype=np.float64, buffer=order_book_shm.buf)
BASE_URL = "https://papi.binance.com"
USDM_FUTURES_BASE_URL = "https://fapi.binance.com"

class BinanceFutureTrader:
    """ 币安合约交易执行器 """
    def __init__(self):
        self.session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=100))
        self.position = []
        self._symbol_info = None

    async def _signed_request(self, method, endpoint, params=None):
        timestamp = int(time.time() * 1000)
        query = urllib.parse.urlencode(params or {}) + f"&timestamp={timestamp}"
        # query = urllib.parse.urlencode(params or {})
        signature = hmac.new((API_SECRET).encode('utf-8'), query.encode(), hashlib.sha256).hexdigest()
        url = f"{BASE_URL}{endpoint}?{query}&signature={signature}"
        # print(url)
        async with self.session.request(method, url, headers={"X-MBX-APIKEY": API_KEY, "Content-Type": "application/json;charset=utf-8"}) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def _signed_request_usdmf(self, method, endpoint, params=None):
        timestamp = int(time.time() * 1000)
        query = urllib.parse.urlencode(params or {}) + f"&timestamp={timestamp}"
        # query = urllib.parse.urlencode(params or {})
        signature = hmac.new((API_SECRET).encode('utf-8'), query.encode(), hashlib.sha256).hexdigest()
        url = f"{USDM_FUTURES_BASE_URL}{endpoint}?{query}&signature={signature}"
        # print(url)
        async with self.session.request(method, url, headers={"X-MBX-APIKEY": API_KEY, "Content-Type": "application/json;charset=utf-8"}) as resp:
            resp.raise_for_status()
            return await resp.json()

    # @compiled  # Cython加速装饰器
    def _parse_orderbook(self, data):
        bids = np.array([[float(b[0]), float(b[1])] for b in data['b'][:20]], dtype=np.float64)
        asks = np.array([[float(a[0]), float(a[1])] for a in data['a'][:20]], dtype=np.float64)
        return bids, asks

    async def update_orderbook(self, data):
        """ 更新共享内存订单簿 """
        bids, asks = self._parse_orderbook(data)
        ts = time.time_ns()
        order_book_buffer[0] = ts
        order_book_buffer[1:1+bids.size] = bids.flatten()
        order_book_buffer[1+bids.size:1+bids.size+asks.size] = asks.flatten()

    async def create_oco_order(self, side, quantity, take_profit, stop_loss):
        """ 创建止盈止损订单 """
        price = await self._get_current_price()
        params = {
            "symbol": SYMBOL,
            "side": side.upper(),
            "quantity": f"{quantity:.5f}",
            "price": f"{price:.2f}",
            "stopPrice": f"{stop_loss:.2f}",
            "stopLimitPrice": f"{stop_loss * 0.998:.2f}",
            "stopLimitTimeInForce": "GTC"
        }
        self.position.append(params)
        print(f"开仓 {params}")
        # return await self._signed_request("POST", "/papi/v1/margin/order/oco", params)

    async def close_UM_position(self, symbol, position_amt):
        """ 创建限价单 """
        params = {
        "symbol": symbol,
        "side": "SELL" if position_amt > 0 else "BUY",
        "type": "MARKET",
        "quantity": abs(position_amt),
        "reduceOnly":"true" ## This is important to ensure it only closes the position
        }
        retry = 5
        while retry > 0:
            print(f"retry  {retry}")
            try:
               res = await self._signed_request("POST", "/papi/v1/um/order", params)
               print(res)
               if res["status"] == "NEW":
                   return res
               
            except Exception as e:
                print(f"close_UM_position failed: {e}.")

            retry -= 1
        
    async def create_UM_order(self, price, side, type, quantity):
        """ 创建限价单 """
        params = {
            "symbol": SYMBOL,
            "side": side.upper(),
            "type": type,
            'quantity': f"{quantity:.3f}",
            "price": f"{price:.2f}",
            'timeInForce': 'GTC'
        }
        retry = 5
        while retry > 0:
            print(f"retry  {retry}")
            try:
               res = await self._signed_request("POST", "/papi/v1/um/order", params)
               print(res)
               if res["status"] == "NEW":
                   return res
            except Exception as e:
                print(f"create_UM_order failed: {e}.")

            retry -= 1

    async def create_UM_conditional_order(self, price, side, quantity, stopPrice):
        """创建止损限价单"""
        # https://papi.binance.com/papi/v1/um/conditional/order?
        # symbol=BTCUSDT&side=BUY&
        # strategyType=STOP&
        # quantity=0.00200&price=102187.95&
        # stopPrice=11575.01&
        # type=LIMIT&timeInForce=GTC&
        # timestamp=1747126536680&signature=1d3b07fe03dc8c5765bb69f345eeab6afee06a87f93f3d97d18c77348daa388c'
        params = {
            "symbol": SYMBOL,
            "side": side.upper(),
            'strategyType':'STOP',
            'quantity': f"{quantity:.5f}",
            "price": f"{price:.2f}",
            "stopPrice": f"{stopPrice:.2f}",
            'type': 'LIMIT',
            'timeInForce': 'GTC'
        }
        retry = 5
        while retry > 0:
            try:
               res = await self._signed_request("POST", "/papi/v1/um/conditional/order", params)
               print(res)
               if res["strategyStatus"] == "NEW":
                   return res
              
            except Exception as e:
                print(f"create_UM_conditional_order failed: {e}.")
            retry -= 1
        print(res)
        return res
    
    async def cancel_all_UM_order(self, symbol):
        """Cancel UM Order"""
        params = {
            "symbol": symbol
        }
        return await self._signed_request("DELETE", "/papi/v1/um/allOpenOrders", params)
    
    async def _get_current_price(self):
        """ 从共享内存获取最新价格 """
        return float((order_book_buffer[21]+order_book_buffer[41])/2)
    
class AlphaStrategyEngine:
    """ 策略决策引擎 """
    def __init__(self, trader, risk, short_window=5, long_window=20, maxlen=100):
        self.trader = trader
        self.risk = risk
        self.order_book = deque(maxlen=100)
        self.position = 0.0
        self.prices = deque(maxlen=120)
        self.last_crossing = None
        self.total_profit = 0.0
        """
        参数:
        short_window - 短期均线周期(默认5)
        long_window - 长期均线周期(默认20)
        maxlen - 保留的最大数据点数(默认100)
        """
        self.short_window = short_window
        self.long_window = long_window
        self.maxlen = maxlen

        # 初始化数据存储
        self.timestamps = deque(maxlen=maxlen)
        self.prices = deque(maxlen=maxlen)

        # 初始化MA和斜率存储
        self.ma_short = deque(maxlen=maxlen)
        self.ma_long = deque(maxlen=maxlen)
        self.ma_short_slope = deque(maxlen=maxlen)
        self.ma_long_slope = deque(maxlen=maxlen)

        # 交叉点记录
        self.cross_events = []
        
    async def current_price(self):
        current_price = (self.order_book[-1]['bid'] + self.order_book[-1]['ask']) / 2
        return current_price

    async def add_price(self, timestamp, price):
        """添加新价格并计算相关指标"""
        self.timestamps.append(timestamp)
        self.prices.append(price)
         # 计算MA
        if len(self.prices) >= self.short_window:
            short_ma = sum(list(self.prices)[-self.short_window:]) / self.short_window
            self.ma_short.append(short_ma)
        else:
            self.ma_short.append(np.nan)

        if len(self.prices) >= self.long_window:
            long_ma = sum(list(self.prices)[-self.long_window:]) / self.long_window
            self.ma_long.append(long_ma)
        else:
            self.ma_long.append(np.nan)

        # 计算斜率 (基于前一个值)
        if len(self.ma_short) > 1 and not np.isnan(self.ma_short[-2]):
            slope = (self.ma_short[-1] - self.ma_short[-2]) / 1  # 单位时间斜率
            self.ma_short_slope.append(slope)
        else:
            self.ma_short_slope.append(np.nan)

        if len(self.ma_long) > 1 and not np.isnan(self.ma_long[-2]):
            slope = (self.ma_long[-1] - self.ma_long[-2]) / 1
            self.ma_long_slope.append(slope)
        else:
            self.ma_long_slope.append(np.nan)

        # 检测交叉
        await self._check_cross()

    async def _check_cross(self):
        """检查是否发生MA交叉"""
        if len(self.ma_short) < 2 or len(self.ma_long) < 2:
            return

        prev_short = self.ma_short[-2]
        prev_long = self.ma_long[-2]
        curr_short = self.ma_short[-1]
        curr_long = self.ma_long[-1]
        
         # 检查是否有有效值
        if np.isnan(prev_short) or np.isnan(prev_long) or np.isnan(curr_short) or np.isnan(curr_long):
            return

        # 金叉检测 (短期MA从下向上穿越长期MA)
        if prev_short < prev_long and curr_short > curr_long:
            cross_type = "golden"
            short_slope = self.ma_short_slope[-1]
            long_slope = self.ma_long_slope[-1]
            self._record_cross(cross_type, short_slope, long_slope)

        # 死叉检测 (短期MA从上向下穿越长期MA)
        elif prev_short > prev_long and curr_short < curr_long:
            cross_type = "death"
            short_slope = self.ma_short_slope[-1]
            long_slope = self.ma_long_slope[-1]
            self._record_cross(cross_type, short_slope, long_slope)

    def _record_cross(self, cross_type, short_slope, long_slope):
        """记录交叉事件"""
        event = {
            "timestamp": self.timestamps[-1],
            "type": cross_type,
            "price": self.prices[-1],
            "ma_short": self.ma_short[-1],
            "ma_long": self.ma_long[-1],
            "short_slope": short_slope,
            "long_slope": long_slope
        }
        self.cross_events.append(event)
        self._print_cross_event(event)
        
    def _print_cross_event(self, event):
        """打印交叉事件信息"""
        print(f"\n=== MA交叉检测 ===")
        print(f"时间: {event['timestamp']}")
        print(f"类型: {'金叉' if event['type'] == 'golden' else '死叉'}")
        print(f"价格: {event['price']:.4f}")
        print(f"短期MA({self.short_window}): {event['ma_short']:.4f} 斜率: {event['short_slope']:.6f}")
        print(f"长期MA({self.long_window}): {event['ma_long']:.4f} 斜率: {event['long_slope']:.6f}")
        print("=================\n")

    async def find_ma_crossings(self, short_window=5, long_window=20):
        """
        找到长短均线交叉点并计算斜率
        :param prices: 价格序列
        :param short_window: 短期均线窗口
        :param long_window: 长期均线窗口
        :return: 包含交叉点和斜率的DataFrame
        """
        # 计算均线
        # print(prices)
        df = pd.DataFrame({'price': self.prices})
        df['short_ma'] = df['price'].rolling(window=short_window).mean()
        df['long_ma'] = df['price'].rolling(window=long_window).mean()
        # print(f"df['short_ma']  {df['short_ma']}")
        # print(f"df['long_ma']  {df['long_ma']}")

        # 找到交叉点
        df['cross'] = np.where(
            (df['short_ma'].shift(1) <= df['long_ma'].shift(1)) & 
            (df['short_ma'] > df['long_ma']), 
            'golden',  # 金叉
            np.where(
                (df['short_ma'].shift(1) >= df['long_ma'].shift(1)) & 
                (df['short_ma'] < df['long_ma']), 
                'death',  # 死叉
                None
            )
        )
        
         # 计算斜率(使用中心差分提高精度)
        # print(f"df['short_ma'].shift(-1) {df['short_ma'].shift(-1)}")
        # print(f"df['short_ma'].shift(1) {df['short_ma'].shift(1)}")
        df['short_slope'] = (df['short_ma'].shift(-1) - df['short_ma'].shift(1)) / 2
        df['long_slope'] = (df['long_ma'].shift(-1) - df['long_ma'].shift(1)) / 2

        # 提取交叉点
        crossings = df[df['cross'].notnull()].copy()
        crossings['angle'] = np.degrees(np.arctan2(
            crossings['short_slope'] - crossings['long_slope'], 
            1  # 单位时间间隔
        ))

        return crossings

    async def calculate_ma_slope_regression(self, prices, window = 20, regression_window=5):
        """
        使用线性回归计算MA斜率(更平滑)

        参数:
            prices: 价格序列
            window: MA计算窗口
            regression_window: 用于回归的窗口大小

        返回:
            slopes: 斜率序列
        """
        prices = pd.Series(prices)
        ma = prices.rolling(window=window).mean()
        # print(f"prices {prices}")
        # slope = (ma - ma.shift(1)) / 1  # 除以1表示单位时间间隔
        # return slope
        slopes = pd.Series(index=ma.index, dtype=float)

        for i in range(regression_window, len(ma)+1):
            if pd.isna(ma.iloc[i-1]):
                continue
            
             # 准备回归数据
            X = np.arange(regression_window).reshape(-1, 1)
            y = ma.iloc[i-regression_window:i].values
            print(f"X {X} y {y}")
            # 线性回归
            model = LinearRegression()
            model.fit(X, y)

            slopes.iloc[i-1] = model.coef_[0]

        return slopes

    async def on_market_data(self, data):
        """ 处理市场数据更新 """
        await self.trader.update_orderbook(data)
        self.order_book.append({
            'timestamp': data['E'],
            'bid': float(data['b'][0][0]),
            'ask': float(data['a'][0][0])
        })

        # current_price = await self.current_price()
        # print(f"current_price {current_price}")
        # print(f"timestamp {data['E']} bid: price {float(data['b'][0][0])} quantity {float(data['b'][0][1])} ask: price {float(data['a'][0][0])} quantity {float(data['a'][0][1])}")
        if len(self.order_book) > 10:
            await self._generate_signal()

    async def on_message(self, data):
        """处理WebSocket接收到的消息"""
        global last_relation
        # data = json.loads(message)

        # 确认是K线闭合事件
        if 'k' in data and data['k']['x']:
            kline = data['k']
            close_price = float(kline['c'])
            close_time =  datetime.fromtimestamp(kline['T']/1000)
            # 更新数据窗口
            # ma_short_window.append(close_price)
            # ma_long_window.append(close_price)
            await self.add_price(close_time, close_price)
            self.prices.append(close_price)
            # crossings = await self.find_ma_crossings()
            # print(type(crossings))
            # last_crossing = crossings[-1:]
            # print(last_crossing)
            # print(last_crossing.cross)
            # 计算移动平均线
            # ma_short = sum(ma_short_window) / len(ma_short_window)
            # ma_long = sum(ma_long_window) / len(ma_long_window)

            # 判断当前MA关系
            # current_relation = str(last_crossing.cross.iloc[0]) == "golden"
            # print(list(ma_short_window))
            # short_slopes = await self.calculate_ma_slope_regression(list(ma_short_window))
            # long_slopes = await self.calculate_ma_slope_regression(list(ma_long_window))
            # print(f"short_slopes {short_slopes} ")
            # print(f"long_slopes {long_slopes} ")
            # 初始化或检测趋势变化
            # if last_relation is None:
            #     self.last_crossing = last_crossing
            #     last_relation = current_relation
            #     print(f"初始ma_short: {float(last_crossing.short_ma.iloc[0])}, ma_long: {float(last_crossing.long_ma.iloc[0])}, 初始趋势: {'上涨' if current_relation else '下跌'}")
            # else:
            #     if current_relation != last_relation:
            #         trend = "上涨" if current_relation else "下跌"
            #         print(f"趋势变化：ma_short {'上穿' if current_relation else '下穿'} long_ma{trend}")
            #         # if float(last_crossing.short_slope.iloc[0]) > 10:
            #         print(f"short_slope {float(last_crossing.short_slope.iloc[0])}")
            #         if float(last_crossing.short_slope.iloc[0]) > 0 or float(last_crossing.short_slope.iloc[0]) < 0:
            #             # await self._generate_signal(current_relation, float(last_crossing.short_slope.iloc[0]))
            #             last_relation = current_relation
            #     print(f"当前ma_short: {float(last_crossing.short_ma.iloc[0])}, ma_long: {float(last_crossing.long_ma.iloc[0])}, 趋势: {'上涨' if current_relation else '下跌'}")

    async def _generate_signal(self):
        """ 生成交易信号 """
        prices = [np.mean([x['bid'], x['ask']]) for x in list(self.order_book)[-10:]]
        # print(f"订单价格平均值 {prices}")
        # print(prices)
        volatility = np.std(prices)
        if volatility > 0.0015:  # 波动率突破阈值
            print(f"价格平均值标准差 {volatility}")
            current_price = await self.trader._get_current_price()
            await self._execute_trade(current_price, volatility)

    async def _execute_trade(self, price, volatility):
        """ 执行交易 """
        size = self._calculate_position_size(price)
        if size == 0: return

        avg = np.mean([x['bid'] for x in self.order_book])

        print(f"time {datetime.fromtimestamp(self.order_book[0]["timestamp"] / 1000) } avg price {avg} 当前价格 {price}")
        side = "BUY" if price > avg else "SELL"
        print(side)
        # stop_loss = price * (0.995 if side == "BUY" else 1.005)
        # take_profit = price * (1.005 if side == "SELL" else 0.995)
        if self.risk.positions != None and len(self.risk.positions) > 0:
            positionSide = "SELL" if float(self.risk.positions[0]["positionAmt"]) > 0 else "BUY"
            if positionSide != side:
                await self.trader.close_UM_position(self.risk.positions[0]["symbol"], float(self.risk.positions[0]["positionAmt"]))
                self.risk.positions.clear()
                await self.trader.cancel_all_UM_order(SYMBOL)
                await self.trader.create_UM_order(price, side, "LIMIT", size)
                await self.risk._get_USDM_Position_info()
                self.position += size
        else:
            await self.trader.cancel_all_UM_order(SYMBOL)
            await self.trader.create_UM_order(price, side, "LIMIT", size)
            await self.risk._get_USDM_Position_info()
            self.position += size
    
    def _calculate_position_size(self, price):
        """ 动态仓位计算 """
        # print(f"account_balance {self.risk.equity[-1:][0]}")
        account_balance = self.risk.equity[-1]  # 应替换为实时账户查询
        risk_per_trade = float(account_balance) * 0.2 * 50 # 20%仓位
        # return risk_per_trade / (price * 0.05)  # 基于5%价格波动计算
        return risk_per_trade / price   # 基于5%价格波动计算
   
class RiskManagementSystem:
    """ 实时风控系统 """
    def __init__(self, trader):
        self.trader = trader
        self.max_drawdown = -0.05  # 最大回撤5%
        self.equity = []
        self.positions = None
    def calculate_binance_futures_fee(
        quantity: float, 
        price: float, 
        is_maker: bool, 
        vip_level: int = 0, 
        use_bnb: bool = False
    ) -> float:
        """
        计算Binance合约交易手续费

        参数:
            quantity: 交易数量
            price: 交易价格
            is_maker: 是否为挂单(Maker)，否则为吃单(Taker)
            vip_level: VIP等级(0-9)，默认为0
            use_bnb: 是否使用BNB支付手续费，默认为False

        返回:
            手续费金额(报价货币)
        """
        # Binance合约交易手续费率表
        fee_rates = {
            'maker': [0.0002, 0.00018, 0.00016, 0.00014, 0.00012, 0.0001, 0.00008, 0.00006, 0.00004, 0.00002],
            'taker': [0.0004, 0.000375, 0.00035, 0.000325, 0.0003, 0.000275, 0.00025, 0.000225, 0.0002, 0.000175]
        }

        # 确保VIP等级在0-9之间
        vip_level = max(0, min(9, vip_level))

        # 选择费率
        fee_type = 'maker' if is_maker else 'taker'
        fee_rate = fee_rates[fee_type][vip_level]
        
        
        
           # 如果使用BNB支付，享受25%折扣
        if use_bnb:
            fee_rate *= 0.75

        # 计算手续费
        trade_value = quantity * price
        fee = trade_value * fee_rate

        return fee

    async def monitor_risk(self):
        """ 实时风险监控 """
        while True:
            equity = await self._get_account_equity()
            self.equity.append(equity)
            
            await self._get_USDM_Position_info()
            if self._check_drawdown():
                await self._emergency_stop()

            await asyncio.sleep(1)

    async def _get_account_equity(self):
        """ 获取账户净值 """
        acc_info = await self.trader._signed_request("GET", "/papi/v1/account")
        # print(f"accountEquity {float(acc_info['accountEquity'])}")
        return float(acc_info['accountEquity'])
    
    # async def _get_um_order(self):
    #     """ 获取U本位合约订单 """
    #     order_info = await self.trader._signed_request("GET", "/papi/v1/um/account")
    #     for i in range(len(order_info["positions"])):
    #         if(order_info["positions"][i]["symbol"] == SYMBOL):
    #             print(f"U本位合约订单 {order_info["positions"][i]}")
    #             return order_info["positions"][i]
    #             break

    async def _get_USDM_Position_info(self):
        """Position Information"""
        position_info = await self.trader._signed_request("GET", "/papi/v2/um/account")
        # print(f"position_info  {position_info["positions"]}")
        if len(position_info["positions"]) > 0:
            if float(position_info["positions"][0]["positionAmt"]) != 0:
                self.positions = position_info["positions"]
                print(f"positions ${self.positions}")
                return position_info["positions"]
    
    def _check_drawdown(self):
        """ 检查最大回撤 """
        peak = max(self.equity)
        current = self.equity[-1]
        if peak <= 0:
            return False
        return (current - peak) / peak < self.max_drawdown

    async def _emergency_stop(self):
        """ 紧急平仓 """
        # Cancel All UM Open Conditional Orders
        await self.trader._signed_request("POST", "/papi/v1/um/allOpenOrders", {"symbol": SYMBOL})
        # Cancel UM Conditional Order
        await self.trader._signed_request("POST", "/papi/v1/um/conditional/order", {"symbol": SYMBOL})
        # Cancel UM Order
        await self.trader._signed_request("POST", "/papi/v1/um/order", {"symbol": SYMBOL})
        
        if self.positions != None and len(self.positions) > 0:
            await self.trader.close_UM_position(self.positions[0]["symbol"], float(self.positions[0]["positionAmt"]))

def message_handler(_, message):
    print(message)
      
async def market_data_ws(trader, strategy):
    """ 实时行情WebSocket连接 """
    # url = f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@depth20@100ms"
    # url = f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@depth"
    url_price_ticker= f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@kline_1m"
    while True:
        try:
            # async with connect(url, ping_interval=20) as ws:
            #     async for msg in ws:
            #         data = json.loads(msg)
            #         # print(data)
            #         await strategy.on_market_data(data)

            async with connect(url_price_ticker) as ws:
                async for msg in ws:
                    data = json.loads(msg)
                    # print(data)
                    await strategy.on_message(data)
            # my_client = UMFuturesWebsocketClient(on_message=message_handler)
            # my_client.agg_trade(symbol=SYMBOL.lower())
            # time.sleep(5)
        except Exception as e:
            print(f"行情连接中断: {e}, 5秒后重连...")
            await asyncio.sleep(5)

async def order_book_data_ws(strategy):
    url = f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@depth20@100ms"
    # url = f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@depth"
    # url_price_ticker= f"wss://fstream.binance.com/ws/{SYMBOL.lower()}@kline_1m"
    while True:
        try:
            async with connect(url, ping_interval=20) as ws:
                async for msg in ws:
                    data = json.loads(msg)
                    # print(data)
                    await strategy.on_market_data(data)
        except Exception as e:
            print(f"行情连接中断: {e}, 5秒后重连...")
            await asyncio.sleep(5)
            
def get_historical_klines(symbol, interval, limit):
    """获取历史K线数据以初始化窗口"""
    url = "https://fapi.binance.com/fapi/v1/klines"
    params = {'symbol': symbol, 'interval': interval, 'limit': limit}#max limit 1500
    response = requests.get(url, params=params)
    if response.status_code == 200:
        return response.json()
    else:
        raise Exception(f"获取历史数据失败，状态码：{response.status_code}")   

async def main():
    trader = BinanceFutureTrader()
    risk = RiskManagementSystem(trader)
    strategy = AlphaStrategyEngine(trader, risk)

    # 示例数据
    np.random.seed(42)
    prices = np.cumsum(np.random.randn(100)) + 100

    # 获取历史数据初始化窗口
    # try:
    #     klines = get_historical_klines(SYMBOL.lower(), INTERVAL, 120)
    #     closes = [float(kline[4]) for kline in klines]
    #     # print(f"closes {closes}")
    #     strategy.prices.extend(closes)
    #     # ma_long_window.extend(closes)
    #     # ma_short_window.extend(closes[-50:])  # 填充最近的24小时数据
    #     # print(f"ma_long_window {ma_long_window}")
    #     # print(f"ma_short_window {ma_short_window}")
    #     # print(f"历史数据加载完成，ma_short_window: {len(ma_short_window)}, ma_short_window窗口: {len(ma_long_window)}")
    #     print(f"历史数据加载完成")
    # except Exception as e:
    #     print(f"初始化失败: {e}")
    #     return
    

    # 启动协程
    asyncio.create_task(order_book_data_ws(strategy))
    # asyncio.create_task(market_data_ws(trader, strategy))
    asyncio.create_task(risk.monitor_risk())
    
    # 保持主循环运行
    while True:    
        await asyncio.sleep(3600)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        order_book_shm.close()
        order_book_shm.unlink()
        print("系统安全关闭")

# graph TD
# 四层核心结构
#     A[行情采集层] -->|WebSocket| B[策略决策层]
#     B -->|交易信号| C[订单执行层]
#     C -->|订单状态| D[风控监控层]
#     D -->|熔断指令| C

# 性能优化关键
# 共享内存订单簿：使用Numpy内存映射实现进程间零拷贝通信

# Cython加速：关键路径函数通过Cython编译加速（需单独编译）

# 异步管道：全链路采用asyncio异步架构，uvloop提升事件循环效率

# 连接池管理：TCP连接复用率>95%，降低握手延迟

# 风控机制

# 实时权益追踪：每秒更新账户净值

# 动态回撤熔断：5%净值回撤触发强制平仓

# 仓位动态计算：基于波动率的头寸规模调整


# 系统依赖安装
# pip install uvloop websockets aiohttp numpy cython

# Cython组件编译
# python3 -m cython -3 --embed orderbook.pyx
# gcc -O3 -I/usr/include/python3.8 -o orderbook.so orderbook.c -shared -fPIC

#内核参数优化
# 提升网络性能
# echo 'net.core.rmem_max=134217728' >> /etc/sysctl.conf
# echo 'net.ipv4.tcp_fastopen=3' >> /etc/sysctl.conf
# sysctl -p


# 方法  适用场景        特点
# 标准差波动率  长期趋势分析    基于收盘价，适合股票、期货
# ATR   短线交易、止损设置      考虑日内波动，适合日内交易
# 布林带宽度    趋势与震荡识别  直观反映波动率变化
# 历史波动率（HV）      期权、量化分析  用于对比隐含波动率
# 极差波动率    短线、高频交易  简单直接，适合加密货币