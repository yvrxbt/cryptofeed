'''
Copyright (C) 2017-2025 Bryant Moscon - bmoscon@gmail.com

Please see the LICENSE file for the terms and conditions
associated with this software.
'''
import logging
import requests
from decimal import Decimal
from typing import Dict, Union

from yapic import json

from cryptofeed.connection import AsyncConnection, RestEndpoint, WebsocketEndpoint
from cryptofeed.defines import ALL_MIDS, HYPERLIQUID, L2_BOOK, TICKER, TRADES
from cryptofeed.feed import Feed
from cryptofeed.symbols import Symbols
from cryptofeed.exchanges.mixins.binance_rest import BinanceRestMixin
from cryptofeed.types import OrderBook

LOG = logging.getLogger('feedhandler')


class Hyperliquid(Feed, BinanceRestMixin):
    id = HYPERLIQUID
    websocket_endpoints = [WebsocketEndpoint('wss://api.hyperliquid.xyz/ws')]
    rest_endpoints = [RestEndpoint('https://api.hyperliquid.xyz/info')]

    valid_depths = ['5'] # Defaults to conform to Binance/Bybit
    # m -> minutes; h -> hours; d -> days; w -> weeks; M -> months
    valid_candle_intervals = NotImplemented
    valid_depth_intervals = {'100ms'} # Defaults to conform to Binance/Bybit
    websocket_channels = {
        L2_BOOK: 'l2Book',
        TRADES: 'trades',
        TICKER: 'bbo',
        ALL_MIDS: 'allMids',
    }

    request_limit = 20
    per_connection_limit = 1024

    @classmethod
    def timestamp_normalize(cls, ts: float) -> float:
        return ts / 1000.0
    
    @classmethod
    def symbols(cls, refresh=False) -> list:
        symbols = []
        url = cls.rest_endpoints[0].address
        # Get Perps
        r = requests.post(url, headers={'Content-Type': 'application/json'}, json={'type': 'meta'})
        r.raise_for_status()
        perps_response = r.json()
        for symbol_data in perps_response.get('universe', []):
            symbols.append(symbol_data['name'])
        # Get Spots
        r = requests.post(url, headers={'Content-Type': 'application/json'}, json={'type': 'spotMeta'})
        r.raise_for_status()
        spots_response = r.json()
        for symbol_data in spots_response.get('universe', []):
            symbols.append(symbol_data['name'])
        return symbols
    
    @classmethod
    def symbol_mapping(cls, refresh=False) -> Dict:
        if Symbols.populated(cls.id) and not refresh:
            return Symbols.get(cls.id)[0]
        try:
            symbols = cls.symbols(refresh=refresh)
            syms = {symbol: symbol for symbol in symbols}
            Symbols.set(cls.id, syms, {})
            return syms
        except Exception as e:
            LOG.error("%s: Failed to parse symbol information: %s", cls.id, str(e), exc_info=True)
            raise

    def __init__(self, depth_interval='100ms', **kwargs):
        """
        depth_interval: str
            time between l2_book/delta updates {'100ms', '1000ms'} (different from BINANCE_FUTURES & BINANCE_DELIVERY)
        """
        if depth_interval is not None and depth_interval not in self.valid_depth_intervals:
            raise ValueError(f"Depth interval must be one of {self.valid_depth_intervals}")

        super().__init__(**kwargs)
        self.depth_interval = depth_interval
        self._open_interest_cache = {}
        self._reset()

    def _address(self) -> Union[str, Dict]:
        return self.address

    def _reset(self):
        self._all_mids = {}
        self._l2_book = {}
        self.last_update_id = {}

    async def _bbo_update(self, msg: dict, timestamp: float):
        """
        {
            'channel': 'bbo', 
            'data': {
                'coin': 'BTC', 
                'time': 1756774687530, 
                'bbo': [
                    {
                        'px': '108957.0',
                        'sz': '12.40594',
                        'n': 39
                    },
                    {
                        'px': '108958.0',
                        'sz': '0.05195',
                        'n': 2
                    }
                ]
            }
        }
        """
        print("bbo: ", msg['data']['bbo'])
        symbol = msg['data']['coin']
        if symbol not in self._l2_book:
            self._l2_book[symbol] = OrderBook(self.id, symbol, max_depth=self.max_depth)
            self.last_update_id[symbol] = 0
        return NotImplemented

    async def _book(self, msg: dict, timestamp: float):
        """
        {
            'channel': 'l2Book',
            'data': {
                'coin': 'BTC',
                'time': 1756777758814,
                'levels': [
                    [
                        {'px': '109563.0', 'sz': '4.65466', 'n': 3},
                        {'px': '109560.0', 'sz': '0.00011', 'n': 1},
                        {'px': '109559.0', 'sz': '0.00228', 'n': 2},
                        {'px': '109558.0', 'sz': '0.54776', 'n': 2},
                        {'px': '109557.0', 'sz': '7.379', 'n': 3},
                        {'px': '109556.0', 'sz': '0.00936', 'n': 2},
                        {'px': '109555.0', 'sz': '0.00011', 'n': 1},
                        {'px': '109554.0', 'sz': '0.00011', 'n': 1},
                        {'px': '109553.0', 'sz': '0.00011', 'n': 1},
                        {'px': '109552.0', 'sz': '2.73853', 'n': 2},
                        {'px': '109551.0', 'sz': '0.00029', 'n': 2},
                        {'px': '109550.0', 'sz': '0.10004', 'n': 3},
                        {'px': '109549.0', 'sz': '0.1827', 'n': 3},
                        {'px': '109548.0', 'sz': '1.4789', 'n': 4},
                        {'px': '109547.0', 'sz': '0.64585', 'n': 2},
                        {'px': '109546.0', 'sz': '8.00467', 'n': 3},
                        {'px': '109545.0', 'sz': '4.2625', 'n': 6},
                        {'px': '109544.0', 'sz': '0.00011', 'n': 1},
                        {'px': '109543.0', 'sz': '8.28252', 'n': 5},
                        {'px': '109542.0', 'sz': '7.50514', 'n': 4}
                    ],
                    [
                        {'px': '109564.0', 'sz': '23.05004', 'n': 38},
                        {'px': '109565.0', 'sz': '10.15668', 'n': 14},
                        {'px': '109566.0', 'sz': '7.4053', 'n': 11},
                        {'px': '109567.0', 'sz': '6.52425', 'n': 8},
                        {'px': '109568.0', 'sz': '6.32162', 'n': 8},
                        {'px': '109569.0', 'sz': '4.50651', 'n': 7},
                        {'px': '109570.0', 'sz': '5.98107', 'n': 14},
                        {'px': '109571.0', 'sz': '8.42283', 'n': 13},
                        {'px': '109572.0', 'sz': '0.51551', 'n': 2},
                        {'px': '109573.0', 'sz': '0.07134', 'n': 1},
                        {'px': '109574.0', 'sz': '1.36893', 'n': 1},
                        {'px': '109575.0', 'sz': '5.7158', 'n': 10},
                        {'px': '109576.0', 'sz': '1.20211', 'n': 5},
                        {'px': '109577.0', 'sz': '0.35188', 'n': 3},
                        {'px': '109579.0', 'sz': '2.73776', 'n': 1},
                        {'px': '109580.0', 'sz': '0.25013', 'n': 6},
                        {'px': '109581.0', 'sz': '0.76192', 'n': 3},
                        {'px': '109582.0', 'sz': '4.02468', 'n': 13},
                        {'px': '109583.0', 'sz': '0.0368', 'n': 2},
                        {'px': '109584.0', 'sz': '0.40385', 'n': 3}
                    ]
                ]
            }
        }
        """
        print("l2Book: ", msg)
        symbol = msg['data']['coin']
        return NotImplemented
    
    async def _all_mids_update(self, msg: dict, timestamp: float):
        for symbol in self._all_mids.keys():
            self._all_mids[symbol] = msg['data']['mids'][symbol]
        await self.callback(ALL_MIDS, self._all_mids, timestamp)

    async def message_handler(self, msg: str, conn, timestamp: float):
        msg = json.loads(msg, parse_float=Decimal)

        channel = msg['channel']
        if channel == "subscriptionResponse":
            print("subscriptionResponse", msg)
            return
        elif channel == "bbo":
            await self._bbo_update(msg, timestamp)
        elif channel == "l2Book":
            await self._book(msg, timestamp)
        elif channel == "trades":
            print("Trades handling on Hyperliquid not implemented")
        elif channel == "allMids":
            await self._all_mids_update(msg, timestamp)
        else:
            print(f"Unknown channel {channel}, msg: {msg}")

    async def subscribe(self, conn: AsyncConnection):
        print("Subscribing to channels: ", conn.subscription)
        for chan in conn.subscription:
            # We are going to assume the user knows the correct hyperliquid symbol, either BTCUSDT/ETHUSDT or @142/@151 etc.
            channel = self.exchange_channel_to_std(chan)
            # Mids doesn't need a subscription per symbol.
            if channel == ALL_MIDS:
                for symbol in conn.subscription[chan]:
                    self._all_mids[symbol] = 0.0
                await conn.write(json.dumps({"method": "subscribe", "subscription": {"type": "allMids"}}))
            else:
                for symbol in conn.subscription[chan]:
                    channel = self.exchange_channel_to_std(chan)
                    if channel == L2_BOOK:
                        await conn.write(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": symbol}}))
                    elif channel == TRADES:
                        await conn.write(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": symbol}}))
                    elif channel == TICKER:
                        await conn.write(json.dumps({"method": "subscribe", "subscription": {"type": "bbo", "coin": symbol}}))
                    else:
                        raise ValueError(f"Unknown channel: {channel}")