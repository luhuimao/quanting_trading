import os
import json
import numpy as np
import pandas as pd
import websocket
import threading
import logging
import time
import speedtest
import psutil
import re
import requests
from datetime import datetime, timedelta
from binance.client import Client
from binance.websockets import BinanceSocketManager
from decimal import Decimal, ROUND_DOWN

# ========================
# 配置文件（.env格式）
# ========================
API_KEY = os.getenv('BINANCE_API_KEY')  # 从环境变量读取
API_SECRET = os.getenv('BINANCE_API_SECRET')
CONFIG = {
    'symbol': 'DOGEUSDT',
    'timeframes': ['1m', '5m', '15m'],  # 多时间框架
    'trade_volume': 0.001,              # 每次交易数量（BTC）
    'risk_ratio': 0.02,                 # 单笔风险比例
    'stop_loss': 0.03,                  # 止损比例3%
    'take_profit': 0.05,                # 止盈比例5%
    'max_drawdown': 0.1,                # 最大回撤10%
    'initial_balance': 10000.0,         # 初始本金（USDT）
    'ws_url': 'wss://stream.binance.com:9443/ws/',
    'api_url': 'https://api.binance.com'
}

# 在原有CONFIG配置中添加市场状态参数
CONFIG.update({
    'volatility_window': 50,         # 波动率计算窗口
    'volatility_threshold': 0.02,    # 允许交易的最大波动率（2%）
    'min_trend_strength': 0.5,       # 最小趋势强度阈值
    'market_check_tf': '15m',         # 市场分析时间框架
    'ws_url': 'wss://fstream.binance.com/ws/',  # 合约WebSocket地址
    'api_url': 'https://fapi.binance.com',       # 合约API地址
    'contract_type': 'PERPETUAL',                # 永续合约
    'leverage': 20,                              # 杠杆倍数
    'margin_mode': 'ISOLATED'                    # 保证金模式（ISOLATED/CROSS）
})

# ========================
# 核心交易引擎
# ========================
class QuantTradingSystem:
    def __init__(self):
        self.client = Client(API_KEY, API_SECRET)
        self.ws_manager = BinanceSocketManager(self.client)
        self.portfolio = PortfolioManager(CONFIG['initial_balance'], self.client)
        # self.risk_manager = RiskManager(self.portfolio)
        self.risk_manager = EnhancedRiskManager(self.portfolio, self)  # 传递self引用
        self.strategies = {}
        self._init_strategies()
        self._setup_websockets()
        self.running = True
        
        self.client.futures_change_leverage(
            symbol=CONFIG['symbol'],
            leverage=CONFIG['leverage']
        )
        self.client.futures_change_margin_type(
            symbol=CONFIG['symbol'],
            marginType=CONFIG['margin_mode']
        )
    def _init_strategies(self):
        """初始化多时间框架策略"""
        for tf in CONFIG['timeframes']:
            self.strategies[tf] = {
                'ma': MACrossoverStrategy(tf),
                'data': pd.DataFrame(columns=['open','high','low','close','volume'])
            }

    def auto_deleveraging_check(self):
        """自动减仓检查"""
        positions = self.client.futures_account()['positions']
        for p in positions:
            if p['symbol'] == CONFIG['symbol']:
                if float(p['liquidationPrice']) > 0:
                    print(f"强平价格预警: {p['liquidationPrice']}")

    def funding_rate_monitor(self):
        """资金费率监控"""
        fr = self.client.futures_funding_rate(
            symbol=CONFIG['symbol'])
        print(f"当前资金费率: {float(fr['fundingRate'])*100:.4f}%")

    def _setup_websockets(self):
        """设置多时间框架WebSocket"""
        streams = [f"{CONFIG['symbol'].lower()}@kline_{tf}" for tf in CONFIG['timeframes']]
        self.conn_key = self.ws_manager.start_multiplex_socket(streams, self._process_websocket_message)
        self.ws_manager.start()

    def _process_websocket_message(self, msg):
        """处理实时数据流"""
        if msg['data']['e'] == 'kline':
            tf = msg['data']['k']['i']
            kline_data = msg['data']['k']
            self._update_strategy_data(tf, kline_data)
            self._check_trading_signals(tf)
            self._check_stop_conditions(kline_data)  # 新增止盈止损检查


    def _check_stop_conditions(self, kline):
        """执行止盈止损检查"""
        symbol = CONFIG['symbol']
        current_price = float(kline['c'])
        
        if symbol in self.portfolio.positions:
            position = self.portfolio.positions[symbol]
            should_close = False
            close_reason = ""
            
            # 检查止损
            if current_price <= position['stop_loss']:
                should_close = True
                close_reason = "STOP_LOSS"
                print(f"触发止损 {position['stop_loss']}，当前价格 {current_price}")
                
            # 检查止盈
            elif current_price >= position['take_profit']:
                should_close = True
                close_reason = "TAKE_PROFIT"
                print(f"触发止盈 {position['take_profit']}，当前价格 {current_price}")
            
            if should_close:
                self._close_position(
                    symbol=symbol,
                    quantity=position['quantity'],
                    reason=close_reason,
                    current_price=current_price
                )

    def _close_position(self, symbol, quantity, reason, current_price):
        """执行平仓操作"""
        order = {
            'symbol': symbol,
            'side': 'SELL',
            'type': 'MARKET',  # 使用市价单确保成交
            'quantity': Decimal(quantity).quantize(Decimal('0.00001')), 
            'price': current_price,
            'timestamp': datetime.now(),
            'close_reason': reason
        }
        
        try:
            # 实际交易需要取消注释
            # response = self.client.create_order(**{
            #     'symbol': order['symbol'],
            #     'side': order['side'],
            #     'type': order['type'],
            #     'quantity': order['quantity']
            # })
            print(f"[{reason}] 执行平仓 {order}")
            logger = logging.getLogger(__name__)
            logger.info(f"_close_position :  {order}")
            self.portfolio.update_portfolio(order)
        except Exception as e:
            print(f"平仓失败: {e}")

    def _update_strategy_data(self, timeframe, kline):
        """更新策略数据"""
        df = self.strategies[timeframe]['data']
        new_row = {
            'timestamp': datetime.fromtimestamp(kline['t']/1000),
            'open': float(kline['o']),
            'high': float(kline['h']),
            'low': float(kline['l']),
            'close': float(kline['c']),
            'volume': float(kline['v'])
        }
        # self.strategies[timeframe]['data'] = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True).iloc[-200:]
        if not df.empty:
            self.strategies[timeframe]['data'] = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True).iloc[-200:]
        else:
            self.strategies[timeframe]['data'] = pd.DataFrame([new_row])
            

    def _check_trading_signals(self, timeframe):
        """生成交易信号"""
        strategy = self.strategies[timeframe]['ma']
        data = self.strategies[timeframe]['data']
        signal = strategy.generate_signal(data)
        
        # 记录市场状态
        market_state = {
            'volatility': self._calculate_current_volatility(),
            'trend_strength': self._calculate_current_trend_strength()
        }
        self.portfolio.update_market_state(market_state)
        
        if signal:
            self._execute_trade(signal, timeframe)

    def _execute_trade(self, signal, timeframe):
        print(f"signal {signal}")
        """执行交易订单"""
        if not self.risk_manager.check_risk(signal):
            return
        print("为发现风险")
        current_price = self.client.get_symbol_ticker(symbol=CONFIG['symbol'])['price']
        quantity = self._calculate_position_size(current_price)
        
        order = {
            'symbol': CONFIG['symbol'],
            'side': signal.upper(),
            'type': 'LIMIT',
            'timeInForce': 'GTC',
            'quantity': quantity,
            'price': self._format_price(current_price),
            'timestamp': datetime.now(),
            'positionSide': 'LONG' if signal == 'BUY' else 'SHORT',  # 合约方向
            'reduceOnly': False  # 非平仓单
        }


        try:
            # 实际下单需要取消注释
            # response = self.client.create_order(**order)
            print(f"[EXECUTE] {order}")
            logger = logging.getLogger(__name__)
            logger.info(f"_execute_trade :  {order}")
            self.portfolio.update_portfolio(order)
        except Exception as e:
            print(f"订单执行失败: {e}")

    def _calculate_position_size(self, price):
        """计算头寸规模"""
        risk_amount = self.portfolio.balance * CONFIG['risk_ratio']
        size = risk_amount / float(price)
        return Decimal(str(size)).quantize(Decimal('0.00001'), rounding=ROUND_DOWN)

    def _calculate_current_volatility(self):
        """获取当前波动率"""
        tf_data = self.strategies[CONFIG['market_check_tf']]['data']
        if len(tf_data) < 10:
            return 0
        return tf_data['close'].pct_change().std()
    
    def _calculate_current_trend_strength(self):
        """获取当前趋势强度"""
        tf_data = self.strategies[CONFIG['market_check_tf']]['data']
        if len(tf_data) < 20:
            return 0
        return self.risk_manager._calculate_ADX(tf_data)

    def _format_price(self, price):
        """格式化价格精度"""
        return Decimal(price).quantize(Decimal('0.00'), rounding=ROUND_DOWN)

    def shutdown(self):
        """关闭系统"""
        self.ws_manager.stop()
        self.running = False

# ========================
# 策略实现（MA交叉策略）
# ========================
class MACrossoverStrategy:
    def __init__(self, timeframe):
        self.timeframe = timeframe
        self.short_ma = 5
        self.long_ma = 20
        self.prev_signal = None

    def generate_signal(self, data):
        """生成交易信号"""
        if len(data) < self.long_ma + 1:
            return None

        data['short_ma'] = data['close'].rolling(self.short_ma).mean()
        data['long_ma'] = data['close'].rolling(self.long_ma).mean()
        
        current_short = data['short_ma'].iloc[-1]
        current_long = data['long_ma'].iloc[-1]
        prev_short = data['short_ma'].iloc[-2]
        prev_long = data['long_ma'].iloc[-2]
        logger = logging.getLogger(__name__)

        if current_short > current_long and prev_short <= prev_long:
            signal = 'BUY'
            # print(f"BUY Signal : current_short {current_short} current_long {current_long}")
            # logger.info(f"BUY Signal : current_short {current_short} current_long {current_long}")
        elif current_short < current_long and prev_short >= prev_long:
            signal = 'SELL'
            # print(f"SELL Signal : current_short {current_short} current_long {current_long}")
            # logger.info(f"SELL Signal : current_short {current_short} current_long {current_long}")
        else:
            signal = None
            
        # 增加趋势过滤
        if self._is_sideways_market(data):
            return None

        if signal != self.prev_signal:
            self.prev_signal = signal
            return signal
        return None
    
    def _is_sideways_market(self, data):
        """判断震荡市"""
        # print("判断震荡市")
        if len(data) < 100:
            # print(f"len(data) {len(data)}")
            return False
        
        # 计算布林带收缩程度
        # 布林带（Bollinger Bands）是由三条线组成的指标，
        # 包括上轨（Upper Band）、中轨（Middle Band，
        # 通常是价格移动平均线）和下轨（Lower Band）。
        # 当市场波动性减小时，这三条线会相互靠近，
        # 形成布林带的收缩；相反，当市场波动性增大时，这三条线会相互远离，形成布林带的扩张。
        # 作用
        # ‌判断市场趋势‌：

        # 当价格持续在上轨上方运行时，通常表示市场处于强势上涨趋势。
        # 当价格持续在下轨下方运行时，往往意味着市场处于弱势下跌趋势。
        # ‌突破信号的参考‌：

        # 当布林带收缩到一定程度后，价格突然突破上轨或下轨，可能预示着新的趋势即将形成。这是交易者常用的突破交易策略。
        # ‌确定支撑和阻力位‌：

        # 价格触及上轨时，上轨可能成为阻力位。
        # 价格触及下轨时，下轨可能成为支撑位。
        # ‌预测市场波动性‌：

        # 布林带的收缩表明市场波动性减小，可能预示着市场即将出现大的波动。
        # 布林带的扩张则表明市场波动性增加。
        # 在交易中的应用
        # ‌买入信号‌：当布林带收缩后，价格突破上轨，且中轨趋势向上时，可以视为买入信号。
        # ‌卖出信号‌：当布林带收缩后，价格突破下轨，且中轨趋势向下时，可以视为卖出信号。
        # ‌观望策略‌：当布林带处于收缩状态时，表明市场进入盘整周期，此时交易者可以选择观望，等待突破信号的出现。
        # 综上所述，布林带收缩程度是一个重要的技术指标，它可以帮助交易者判断市场趋势、预测市场波动性、确定支撑和阻力位，并据此制定交易策略。然而，需要注意的是，任何技术指标都不是万能的，它们只能作为交易决策的参考之一。在实际交易中，还需要结合其他分析工具和市场信息进行综合判断。
        data['ma20'] = data['close'].rolling(20).mean()    # 计算移动平均线（中线）
        data['std'] = data['close'].rolling(20).std()    # 计算标准差
        upper_band = data['ma20'] + 2*data['std']# 计算上轨
        lower_band = data['ma20'] - 2*data['std']# 计算下轨
        bandwidth = (upper_band - lower_band) / data['ma20']
        if bandwidth.iloc[-1] < 0.05:
            print(f"布林带收缩程度 {bandwidth.iloc[-1]} 最低限制 0.05 小于5%视为震荡市")
        return bandwidth.iloc[-1] < 0.05  # 带宽小于5%视为震荡市

# ========================
# 风险管理模块
# ========================
class RiskManager:
    def __init__(self, portfolio, trading_system):
        self.portfolio = portfolio
        self.max_drawdown = CONFIG['max_drawdown']
        self.last_peak = CONFIG['initial_balance']
        self.ts = trading_system  # 增加交易系统引用

    def check_risk(self, signal):
        """综合风险检查"""
        return all([
            self._check_balance(),
            self._check_drawdown(),
            self._check_position_limit(),
            self._check_market_condition()
        ])

    def _check_balance(self):
        """资金余额检查"""
        if self.portfolio.balance < CONFIG['initial_balance'] * 0.05:
            print(f"剩余资金 {self.portfolio.balance} 要求最低资金 {CONFIG['initial_balance'] * 0.05}")
        return self.portfolio.balance > CONFIG['initial_balance'] * 0.05  # 剩余资金>5%

    def _check_drawdown(self):
        """回撤控制"""
        current = self.portfolio.total_value
        self.last_peak = max(self.last_peak, current)
        drawdown = (self.last_peak - current) / self.last_peak
        if drawdown > self.max_drawdown:
            print(f"总资金回撤比例 {drawdown} 最高回撤比例 {self.max_drawdown}")
        return drawdown <= self.max_drawdown

    def _check_position_limit(self):
        """合约仓位杠杆计算"""
        # 计算维持保证金
        positions = self.portfolio.get_positions()
        total_margin = sum(
            p['initialMargin'] for p in positions.values()
        )
        return total_margin < self.portfolio.balance * 0.9  # 保证金使用率<90%

    def _check_market_condition(self):
        """市场状态检查（示例）"""
        # 可添加波动率检查、趋势强度等
        return True
    
    def check_liquidation_risk(self):
        positions = self.ts.client.futures_position_information()
        for p in positions:
            if p['symbol'] == CONFIG['symbol']:
                liq_price = float(p['liquidationPrice'])
                mark_price = float(p['markPrice'])
                risk = abs(mark_price - liq_price)/mark_price
                if risk < 0.05:  # 距离强平价格<5%
                    print(f"强平风险预警！当前价格: {mark_price}, 强平价: {liq_price}")

# ========================
# 加强风险管理模块
# ========================
class EnhancedRiskManager(RiskManager):
    def _check_market_condition(self):
        """增强版市场状态检测"""
        return all([
            self._check_volatility(),
            # self._check_trend_strength()
        ])
    
    def _check_volatility(self):
        """波动率过滤"""
        if self.portfolio.last_trade_time:
            time_since_last = datetime.now() - self.portfolio.last_trade_time
            if time_since_last < timedelta(minutes=5):
                print("触发止盈止损后5分钟内不交易")
                return False  # 触发止盈止损后5分钟内不交易
    
        tf_data = self.ts.strategies[CONFIG['market_check_tf']]['data']
        if len(tf_data) < CONFIG['volatility_window']:
            return True  # 数据不足时默认允许交易
        
        closes = tf_data['close'].iloc[-CONFIG['volatility_window']:].pct_change().dropna()
        volatility = np.std(closes)
        if volatility > CONFIG['volatility_threshold']:
            print(f"波动率 {volatility} 最高限制 {CONFIG['volatility_threshold']}")
        return volatility <= CONFIG['volatility_threshold']

    def check_risk(self, signal):
        """增加持仓状态检查"""
        print("风险检测")
        base_check = super().check_risk(signal)
        return base_check and not self._has_open_position(signal) and self._check_market_condition()

    def _has_open_position(self, signal):
        """检查是否已有持仓"""
        if signal.upper() == "SELL" and CONFIG['symbol'] not in self.portfolio.positions:
            print(f"当前无 {CONFIG['symbol']} 持仓 无法创建 SELL 订单")
            return True
        # if CONFIG['symbol'] not in self.portfolio.positions:
        #     print(f"当前无 {CONFIG['symbol']} 持仓")
        # return CONFIG['symbol'] in self.portfolio.positions
    
    def _check_trend_strength(self):
        """趋势强度分析"""
        tf_data = self.ts.strategies[CONFIG['market_check_tf']]['data']
        if len(tf_data) < 20:
            return True
        
        # 计算ADX指标
        adx = self._calculate_ADX(tf_data, period=14)
        if adx < CONFIG['min_trend_strength']:
            print(f"adx {adx} 最低限制 {CONFIG['min_trend_strength']}")
        return adx >= CONFIG['min_trend_strength']
    
    def _calculate_ADX(self, data, period=14):
        """计算平均趋向指数"""
        # 计算真实波幅（TR）
        data['high_low'] = data['high'] - data['low']
        data['high_close'] = np.abs(data['high'] - data['close'].shift())
        data['low_close'] = np.abs(data['low'] - data['close'].shift())
        data['TR'] = data[['high_low', 'high_close', 'low_close']].max(axis=1)
        
        # 计算+DM和-DM
        data['up_move'] = data['high'] - data['high'].shift()
        data['down_move'] = data['low'].shift() - data['low']
        data['+DM'] = np.where((data['up_move'] > data['down_move']) & (data['up_move'] > 0), data['up_move'], 0)
        data['-DM'] = np.where((data['down_move'] > data['up_move']) & (data['down_move'] > 0), data['down_move'], 0)
        
        # 平滑计算
        data['TR_smooth'] = data['TR'].ewm(alpha=1/period, adjust=False).mean()
        data['+DM_smooth'] = data['+DM'].ewm(alpha=1/period, adjust=False).mean()
        data['-DM_smooth'] = data['-DM'].ewm(alpha=1/period, adjust=False).mean()
        
        # 计算方向指标
        data['+DI'] = (data['+DM_smooth'] / data['TR_smooth']) * 100
        data['-DI'] = (data['-DM_smooth'] / data['TR_smooth']) * 100
        
        # 计算ADX
        dx = (np.abs(data['+DI'] - data['-DI']) / (data['+DI'] + data['-DI'])) * 100
        adx = dx.ewm(alpha=1/period, adjust=False).mean().iloc[-1]
        return adx
# ========================
# 投资组合管理
# ========================
class PortfolioManager:
    def __init__(self, initial_balance, client):
        self.balance = initial_balance
        self.positions = {}
        self.open_orders = []
        self.trade_history = []
        self.start_time = datetime.now()
        self.market_states = []
        self.last_trade_time = None
        self.client = client

    def update_market_state(self, state):
        """记录市场状态"""
        self.market_states.append({
            'timestamp': datetime.now(),
            'state': state
        })
        
    def update_portfolio(self, order):
        """更新投资组合状态"""
        # 简化模拟交易逻辑
        symbol = order['symbol']
        position_side = order['positionSide']  # LONG/SHORT
        quantity = float(order['quantity'])
        execution_price = float(order['price'])
        cost = execution_price * float(order['quantity'])
        side = order['side']
        
        # 获取实际合约持仓
        actual_positions = self.client.futures_position_information(
            symbol=symbol
        )

        if side == 'BUY':
            # 计算止盈止损价格
            stop_loss = execution_price * (1 - CONFIG['stop_loss'])
            take_profit = execution_price * (1 + CONFIG['take_profit'])
            
            # 更新持仓信息
            if symbol in self.positions:
                # 合并持仓（平均成本法）
                total_qty = self.positions[symbol]['quantity'] + quantity
                avg_price = (self.positions[symbol]['entry_price'] * self.positions[symbol]['quantity'] +
                            execution_price * quantity) / total_qty
                self.positions[symbol] = {
                    'quantity': total_qty,
                    'entry_price': avg_price,
                    'stop_loss': stop_loss,  # 简单覆盖止损止盈
                    'take_profit': take_profit
                }
            else:
                self.positions[symbol] = {
                    'quantity': quantity,
                    'entry_price': execution_price,
                    'stop_loss': stop_loss,
                    'take_profit': take_profit
                }
                
            self.balance -= cost
            # self.positions[order['symbol']] = self.positions.get(order['symbol'], 0) + float(order['quantity'])
        elif side == 'SELL':
            if symbol in self.positions:
                position = self.positions[symbol]
                sold_value = execution_price * quantity
                self.balance += sold_value
                position['quantity'] -= quantity
                # 止损单
                if order['type'] == "MARKET":
                    self.last_trade_time = datetime.now()  # 每次交易更新
                # 清除零仓位
                if position['quantity'] < 1e-8:
                    del self.positions[symbol]
                    
            # self.balance += cost
            # self.positions[order['symbol']] = self.positions.get(order['symbol'], 0) - float(order['quantity'])
        
        self.trade_history.append(order)
        # self._clean_positions()

    @property
    def total_value(self):
        """计算总资产价值"""
        # 获取实时价格计算持仓价值
        return self.balance + sum(
            self.positions[symbol]['quantity'] * self._get_current_price(symbol)
            for symbol in self.positions
        )

    def _get_current_price(self, symbol):
        """获取当前价格（模拟）"""
        # 实际应调用API获取
        # url = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"
        # response = requests.get(url)
        # data = response.json()
        # print(f"BTC Price: {data['lastPrice']} USDT")
        # price = Decimal(data['lastPrice']).quantize(Decimal('0.00'), rounding=ROUND_DOWN)
        # current_price = self.client.get_symbol_ticker(symbol=CONFIG['symbol'])['price']
        # return float(current_price)  # 示例价格
    
        """获取合约标记价格"""
        price_info = self.client.futures_mark_price(symbol=symbol)
        return float(price_info['markPrice'])

    def _clean_positions(self):
        """清理零仓位"""
        self.positions = {k:v for k,v in self.positions.items() if abs(v) > 1e-8}

# ========================
# 系统监控与日志
# ========================
class SystemMonitor:
    def __init__(self, trading_system):
        self.ts = trading_system
        self._setup_logging()

    def _setup_logging(self):
        """配置日志系统"""
        import logging
        logging.basicConfig(
            filename='trading_system.log',
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        # logger = logging.getLogger(__name__)
        # logger.info("这是一个info信息")

    def start_monitoring(self):
        """启动监控线程"""
        monitor_thread = threading.Thread(target=self._monitor_loop)
        monitor_thread.start()

    def _monitor_loop(self):
        """监控主循环"""
        while self.ts.running:
            self._check_system_health()
            self._generate_performance_report()
            time.sleep(60)

    def _check_system_health(self):
        """系统健康检查"""
        # 检查网络连接、
        # self._speed_check()
        # API延迟、
        # 内存使用等
        self._memory_check()
        pass
    
    
    def _speed_check(self):
        try:
            st = speedtest.Speedtest()
            server = st.get_best_server()
            dl_speed = st.download() / (1024 * 1024)  # 转换为Mbps
            ul_speed = st.upload() / (1024 * 1024)    # 转换为Mbps
            
            print(f'Download Speed: {dl_speed:.2f} Mbps')
            print(f'Upload Speed: {ul_speed:.2f} Mbps')
            
            # 记录到日志文件
            with open('speed_check_log.log', 'a') as log:
                now = datetime.now()
                time_date = now.strftime("%d/%m/%Y %H:%M:%S")
                log.writelines(f'{time_date} - Download Speed: {dl_speed:.2f} Mbps\n')
                log.writelines(f'{time_date} - Upload Speed: {ul_speed:.2f} Mbps\n')
        except Exception as e:
            print(f'Connection error: {e}')
            # 记录连接错误到日志文件
            with open('connection_error_log.log', 'a') as log:
                now = datetime.now()
                time_date = now.strftime("%d/%m/%Y %H:%M:%S")
                log.writelines(f'{time_date} - CONNECTION LOST!\n')

    def _memory_check(self):
        memory = psutil.virtual_memory()
        total = memory.total / (1024 ** 3)  # 转换为GB
        used = memory.used / (1024 ** 3)    # 转换为GB
        free = memory.free / (1024 ** 3)    # 转换为GB
        percent = memory.percent
    
        # print(f'System Memory Usage:')
        # print(f'Total Memory: {total:.2f} GB')
        # print(f'Used Memory: {used:.2f} GB')
        # print(f'Free Memory: {free:.2f} GB')
        # print(f'Memory Usage Rate: {percent}%')
        
         # 记录到日志文件
        with open('memory_check_log.log', 'a') as log:
            now = datetime.now()
            time_date = now.strftime("%d/%m/%Y %H:%M:%S")
            log.writelines('System Memory Usage:\n')
            log.writelines(f'{time_date} - Total Memory: {total:.2f} GB\n')
            log.writelines(f'{time_date} - Used Memory: {used:.2f} GB\n')
            log.writelines(f'{time_date} - Free Memory: {free:.2f} GB\n')
            log.writelines(f'{time_date} - Memory Usage Rate: {percent} %\n')
        
        process = psutil.Process()
        memory_info = process.memory_info()
        rss = memory_info.rss / (1024 ** 2)  # 转换为MB
        
        # print(f'Current Process Memory Usage:')
        # print(f'RSS: {rss:.2f} MB')
        with open('memory_check_log.log', 'a') as log:
            now = datetime.now()
            time_date = now.strftime("%d/%m/%Y %H:%M:%S")
            log.writelines('Current Process Memory Usage:\n')
            log.writelines(f'{time_date} - RSS: {rss:.2f} MB\n')

    def _generate_performance_report(self):
        """生成绩效报告"""
        report = {
            'timestamp': datetime.now(),
            'balance': self.ts.portfolio.balance,
            'total_value': self.ts.portfolio.total_value,
            'positions': self.ts.portfolio.positions,
            'drawdown': self.ts.risk_manager.last_peak - self.ts.portfolio.total_value,
            'market_volatility': self.ts._calculate_current_volatility(),
            'trend_strength': self.ts._calculate_current_trend_strength(),
            'market_state': self.ts.portfolio.market_states[-1] if self.ts.portfolio.market_states else {}
        }
        
        # 统计止盈止损次数
        stop_loss = len([t for t in self.ts.portfolio.trade_history 
                       if t.get('close_reason') == 'STOP_LOSS'])
        take_profit = len([t for t in self.ts.portfolio.trade_history 
                        if t.get('close_reason') == 'TAKE_PROFIT'])
        
        report.update({
            'stop_loss_triggers': stop_loss,
            'take_profit_triggers': take_profit,
            'sl_tp_ratio': stop_loss/(take_profit+1e-8)  # 防止除零错误
        })
        # 获取当前日期，并格式化为字符串（例如：2025-04-25）
        current_date = datetime.now().strftime('%Y-%m-%d')
        # 创建日志文件的名称（包含当前日期）
        log_file_name = f'performance_{current_date}.json'
        with open(log_file_name, 'a') as f:
            f.write(json.dumps(report, default=lambda o: o.isoformat() if isinstance(o, datetime) else None) + '\n')

# ========================
# 主程序入口
# ========================
if __name__ == "__main__":
    # 初始化交易系统
    trading_system = QuantTradingSystem()
    monitor = SystemMonitor(trading_system)
    
    try:
        print("=== 量化交易系统启动 ===")
        monitor.start_monitoring()
        while trading_system.running:
            time.sleep(1)
    except KeyboardInterrupt:
        trading_system.shutdown()
        print("=== 系统正常关闭 ===")