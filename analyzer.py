#!/usr/bin/env python3
"""
A股行业龙头股主力资金分析引擎 — 三级数据源架构
=============================================

数据源分级:
  🥇 Primary:   mootdx (通达信TCP协议) — 逐笔成交、日K线、行情
  🥈 Backup-1:  腾讯 qt.gtimg.cn       — 实时行情(单只+批量)
  🥉 Backup-2:   搜狐 q.stock.sohu.com  — 日K线历史数据

每条数据返回时带 _source 标记，前端可显示当前使用的是哪个数据源。
"""

import warnings; warnings.filterwarnings('ignore')
import pandas as pd
import numpy as np
import time, json, subprocess, os
from datetime import datetime, timedelta

# ============================================
# 行业龙头股列表
# ============================================
# 持久化排名文件 — 每次"刷新龙头排名"后覆盖写入
# 下次启动/刷新页面时优先从此文件加载，不再回滚到默认顺序
PERSISTENT_RANKING_FILE = os.path.join(os.path.dirname(__file__), 'leader_ranking.json')

INDUSTRY_LEADERS = {
    '白酒': [('600519','贵州茅台',1), ('000858','五粮液',2), ('000568','泸州老窖',3)],
    '银行': [('601398','工商银行',1), ('601939','建设银行',2), ('600036','招商银行',3)],
    '保险': [('601318','中国平安',1), ('601601','中国太保',2), ('601628','中国人寿',3)],
    '证券': [('600030','中信证券',1), ('601211','国泰君安',2), ('600837','海通证券',3)],
    '新能源车': [('002594','比亚迪',1), ('600104','上汽集团',2), ('000625','长安汽车',3)],
    '电池/储能': [('300750','宁德时代',1), ('002074','国轩高科',2), ('300014','亿纬锂能',3)],
    '光伏': [('601012','隆基绿能',1), ('600438','通威股份',2), ('688599','天合光能',3)],
    '半导体/芯片': [('688981','中芯国际',1), ('002371','北方华创',2), ('603501','韦尔股份',3)],
    '医药': [('600276','恒瑞医药',1), ('300760','迈瑞医疗',2), ('000538','云南白药',3)],
    '家电': [('000333','美的集团',1), ('000651','格力电器',2), ('600690','海尔智家',3)],
    '通信': [('600941','中国移动',1), ('600050','中国联通',2), ('000063','中兴通讯',3)],
    '电力': [('600900','长江电力',1), ('601985','中国核电',2), ('600886','国投电力',3)],
    '石油化工': [('601857','中国石油',1), ('600028','中国石化',2), ('600309','万华化学',3)],
    '有色': [('601899','紫金矿业',1), ('600547','山东黄金',2), ('000630','铜陵有色',3)],
    '地产': [('600048','保利发展',1), ('000002','万科A',2), ('001979','招商蛇口',3)],
    '机械': [('600031','三一重工',1), ('000157','中联重科',2), ('601100','恒立液压',3)],
    '建筑': [('601668','中国建筑',1), ('601390','中国中铁',2), ('601186','中国铁建',3)],
    '军工': [('600760','中航沈飞',1), ('002179','中航光电',2), ('600893','航发动力',3)],
    '食品饮料': [('600887','伊利股份',1), ('002714','牧原股份',2), ('000895','双汇发展',3)],
    '安防': [('002415','海康威视',1), ('002236','大华股份',2)],
    '互联网': [('002555','三七互娱',1), ('300418','昆仑万维',2), ('002624','完美世界',3)],
    '煤炭': [('601088','中国神华',1), ('600188','兖矿能源',2), ('000983','山西焦煤',3)],
    '快递物流': [('002352','顺丰控股',1), ('600233','圆通速递',2), ('002120','韵达股份',3)],
    '电子': [('002475','立讯精密',1), ('601138','工业富联',2), ('300433','蓝思科技',3)],
    '钢铁': [('600019','宝钢股份',1), ('000932','华菱钢铁',2), ('000898','鞍钢股份',3)],
    '航空': [('600029','南方航空',1), ('601111','中国国航',2), ('600115','中国东航',3)],
}

_cache = {'_ttl': 3600}  # 1 hour default TTL

def build_stock_list(leaders_only=False):
    """
    leaders_only=True 时只取每个行业第一名(龙头)，共27只
    
    优先加载持久化排名文件，如果存在则使用该排名。
    这样页面上看到的永远是最近一次"刷新龙头排名"的结果，
    而不是每次刷新都回滚到原始默认名单。
    """
    # 尝试加载持久化排名
    if os.path.exists(PERSISTENT_RANKING_FILE):
        try:
            with open(PERSISTENT_RANKING_FILE, 'r', encoding='utf-8') as f:
                saved = json.load(f)
            stocks = []
            for item in saved:
                stocks.append({
                    'industry': item['industry'],
                    'code': item['code'],
                    'name': item['name'],
                    'rank': item['rank'],
                })
            if leaders_only:
                stocks = [s for s in stocks if s['rank'] <= 1]
            if stocks:
                return stocks
        except Exception:
            pass  # 文件损坏等情况，回退到默认

    # 默认名单
    stocks = []
    for industry, companies in INDUSTRY_LEADERS.items():
        for code, name, rank in companies:
            if leaders_only and rank > 1: continue
            stocks.append({'industry': industry, 'code': code, 'name': name, 'rank': rank})
    return stocks

def get_market(code):
    return 'sh' if str(code).startswith('6') else 'sz' if str(code).startswith(('0','3')) else 'sh'


# ============================================
# 工具: 在返回数据上打 _source 标签
# ============================================
def tag(data, source):
    """在 dict 或 DataFrame 上标记数据源"""
    if isinstance(data, dict):
        data['_source'] = source
    elif isinstance(data, pd.DataFrame):
        data.attrs['_source'] = source
    return data

def get_tag(data):
    """读取数据源标记"""
    if isinstance(data, dict):
        return data.get('_source', 'unknown')
    elif isinstance(data, pd.DataFrame):
        return data.attrs.get('_source', 'unknown')
    return 'unknown'


# ============================================
# 🥇 Source 1: TDX (通达信协议) — Primary
# ============================================
_tdx_client = None

def _get_tdx_client():
    global _tdx_client
    if _tdx_client is None:
        from mootdx.quotes import Quotes
        _tdx_client = Quotes.factory(market='std')
    return _tdx_client

def source_tdx_quote(code):
    """🥇 TDX 单只行情"""
    try:
        c = _get_tdx_client()
        df = c.quotes(symbol=code)
        if df is not None and not df.empty:
            r = df.iloc[0]
            return tag({
                'name': code, 'code': code,
                'price': float(r.get('price', 0) or 0),
                'prev_close': float(r.get('prev_close', 0) or 0),
                'open': float(r.get('open', 0) or 0),
                'high': float(r.get('high', 0) or 0),
                'low': float(r.get('low', 0) or 0),
                'volume': int(r.get('volume', 0) or 0),
                'amount': int(r.get('amount', 0) or 0),
            }, '🥇 TDX')
    except: pass
    return None

def source_tdx_fundflow(code, days=6):
    """🥇 TDX 逐笔成交 → 资金流向（核心能力，独有）"""
    from mootdx.quotes import Quotes
    import concurrent.futures
    client = Quotes.factory(market='std')
    results = []
    today = datetime.now()
    for day_offset in range(1, days + 1):
        date = today - timedelta(days=day_offset)
        if date.weekday() >= 5: continue
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
                fut = ex.submit(client.transactions, symbol=code, start=0, offset=8000, date=date.strftime('%Y%m%d'))
                df = fut.result(timeout=10)
            if df is None or df.empty: continue
            df = df[df['vol'] > 0]
            if df.empty: continue
            df['amount'] = df['price'] * df['vol'] * 100
            super_large = df[df['amount'] >= 500000]
            large = df[(df['amount'] >= 200000) & (df['amount'] < 500000)]
            medium = df[(df['amount'] >= 50000) & (df['amount'] < 200000)]
            small = df[df['amount'] < 50000]
            def net(d):
                b = d[d['buyorsell'] == 0]['amount'].sum()
                s = d[d['buyorsell'] == 1]['amount'].sum()
                return b - s, b, s
            sl_n, sl_b, sl_s = net(super_large)
            l_n, l_b, l_s = net(large)
            m_n, m_b, m_s = net(medium)
            s_n, s_b, s_s = net(small)
            main_n = sl_n + l_n
            total = df['amount'].sum() or 1
            results.append({
                'date': date.strftime('%m-%d'),
                'date_full': date.strftime('%Y%m%d'),
                'main_net': main_n, 'main_buy': sl_b + l_b, 'main_sell': sl_s + l_s,
                'sl_net': sl_n, 'l_net': l_n, 'm_net': m_n, 's_net': s_n,
                'main_pct': main_n / total * 100,
                'total_amount': total,
                'tick_count': len(df),
                'close': float(df['price'].iloc[-1]),
            })
        except: continue
    return tag(pd.DataFrame(results) if results else None, '🥇 TDX')

def source_tdx_bars(code, days=30):
    """🥇 TDX 日K线"""
    try:
        c = _get_tdx_client()
        df = c.bars(symbol=code, frequency=9, start=0, offset=days + 10)
        if df is not None and not df.empty:
            if 'datetime' in df.columns:
                df = df.sort_values('datetime', ascending=False)
            return tag(df.head(days), '🥇 TDX')
    except: pass
    return None


# ============================================
# 🥈 Source 2: 腾讯 (qt.gtimg.cn) — Backup-1
# ============================================
def _tencent_decode(data):
    if isinstance(data, bytes): return data.decode('gbk', errors='replace')
    return data

def _tencent_parse_parts(parts):
    def sf(v): return round(float(v), 2) if v else 0
    def si(v): return int(float(v)) if v else 0
    if len(parts) > 45:
        return {
            'name': parts[1], 'code': parts[2],
            'price': sf(parts[3]), 'prev_close': sf(parts[4]), 'open': sf(parts[5]),
            'volume': si(parts[6]) * 100, 'change': sf(parts[31]), 'pct_chg': sf(parts[32]),
            'high': sf(parts[33]), 'low': sf(parts[34]),
            'turnover_pct': sf(parts[38]), 'pe': sf(parts[39]),
            'total_mv': sf(parts[45]), 'float_mv': sf(parts[44]),
        }
    return None

def source_tencent_quote(code):
    """🥈 腾讯 单只行情"""
    market = get_market(code)
    try:
        r = subprocess.run(['curl', '-s', '--max-time', '5', f'https://qt.gtimg.cn/q={market}{code}'],
                          capture_output=True, timeout=8)
        r.stdout = _tencent_decode(r.stdout)
        if r.returncode == 0 and r.stdout:
            parsed = _tencent_parse_parts(r.stdout.split('~'))
            if parsed: return tag(parsed, '🥈 腾讯')
    except: pass
    return None

def source_tencent_batch_quotes(codes):
    """🥈 腾讯 批量行情（首选批量方式）"""
    if not codes: return {}
    market_codes = [f"{get_market(c)}{c}" for c in codes]
    results = {}
    for i in range(0, len(market_codes), 50):
        batch = ','.join(market_codes[i:i+50])
        try:
            r = subprocess.run(['curl', '-s', '--max-time', '8', f'https://qt.gtimg.cn/q={batch}'],
                              capture_output=True, timeout=10)
            r.stdout = _tencent_decode(r.stdout)
            if r.returncode == 0 and r.stdout:
                for line in r.stdout.strip().split('\n'):
                    p = _tencent_parse_parts(line.split('~'))
                    if p: results[p['code']] = tag(p, '🥈 腾讯')
        except: pass
    return results


# ============================================
# 🥉 Source 3: 搜狐 (q.stock.sohu.com) — Backup-2
# ============================================
def source_sohu_bars(code, days=30):
    """🥉 搜狐 日K线"""
    today = datetime.now()
    end = today.strftime('%Y%m%d')
    start = (today - timedelta(days=days + 20)).strftime('%Y%m%d')
    try:
        r = subprocess.run(
            ['curl', '-s', '--max-time', '8',
             f'https://q.stock.sohu.com/hisHq?code=cn_{code}&start={start}&end={end}'],
            capture_output=True, text=True, timeout=10)
        if r.returncode == 0 and r.stdout:
            data = json.loads(r.stdout)
            if data and data[0].get('hq'):
                rows = []
                for item in data[0]['hq']:
                    rows.append({
                        'datetime': item[0], 'open': float(item[1]), 'close': float(item[2]),
                        'change': float(item[3]), 'pct_chg': float(item[4].replace('%','')),
                        'low': float(item[5]), 'high': float(item[6]),
                        'vol': float(item[7]), 'amount': float(item[8]) * 10000,
                    })
                df = pd.DataFrame(rows).sort_values('datetime', ascending=False)
                return tag(df.head(days), '🥉 搜狐')
    except: pass
    return None


# ============================================
# Fallback 路由
# ============================================

def get_quote(code):
    """行情: 🥇 TDX → 🥈 腾讯"""
    r = source_tdx_quote(code)
    if r: return r
    return source_tencent_quote(code)

def get_batch_quotes(codes):
    """批量行情: 🥈 腾讯(批量) → 🥇 TDX(逐只)"""
    r = source_tencent_batch_quotes(codes)
    if r and len(r) > 0: return r, '🥈 腾讯(批量)'
    # fallback: TDX 逐只
    results = {}
    for code in codes:
        q = source_tdx_quote(code)
        if q: results[code] = q
        time.sleep(0.02)
    source = '🥇 TDX(逐只)' if results else ''
    return results, source

def get_bars(code, days=30):
    """日K线: 🥇 TDX → 🥉 搜狐"""
    r = source_tdx_bars(code, days)
    if r is not None and not r.empty: return r
    return source_sohu_bars(code, days)

def get_fundflow(code, days=6):
    """资金流向: 🥇 TDX (唯一数据源)"""
    return source_tdx_fundflow(code, days)


# ============================================
# 全量分析
# ============================================
def run_full_analysis(progress_callback=None):
    stocks = build_stock_list()
    total = len(stocks)
    
    if progress_callback:
        progress_callback(0, total, "初始化", "")
    
    all_codes = [s['code'] for s in stocks]
    quotes, q_source = get_batch_quotes(all_codes)
    
    if progress_callback:
        progress_callback(total * 0.1, total, f"行情已获取({q_source})", "")
    
    results = []
    for i, stock in enumerate(stocks):
        code = stock['code']
        q = quotes.get(code) if code in quotes else get_quote(code)
        q_src = get_tag(q) if q else '无数据'
        
        fund = get_fundflow(code, days=6)
        fund_src = get_tag(fund) if fund is not None else '无数据'
        
        # 计算连续净买入
        consecutive = 0
        avg_main = 0
        total_main = 0
        recent_flows_raw = []
        if fund is not None and len(fund) > 0:
            for _, row in fund.iterrows():
                if row['main_net'] > 0: consecutive += 1
                else: break
            avg_main = fund['main_net'].head(5).mean()
            total_main = fund['main_net'].sum()
            for _, row in fund.head(5).iterrows():
                recent_flows_raw.append({
                    'date': row['date'],
                    'net': int(row['main_net']),
                    'pct': round(row['main_pct'], 1),
                })
        
        results.append({
            'industry': stock['industry'], 'code': code, 'name': stock['name'],
            'rank': stock['rank'],
            'price': q.get('price', 0) if q else 0,
            'pct_chg': q.get('pct_chg', 0) if q else 0,
            'turnover_pct': q.get('turnover_pct', 0) if q else 0,
            'total_mv': q.get('total_mv', 0) if q else 0,
            'consecutive_days': consecutive,
            'avg_main_net': int(avg_main) if not np.isnan(avg_main) else 0,
            'total_main_net': int(total_main) if not np.isnan(total_main) else 0,
            'main_positive': consecutive >= 3,
            'data_points': len(fund) if fund is not None else 0,
            'recent_flows': recent_flows_raw,
            'data_sources': {'quote': q_src, 'fundflow': fund_src},
        })
        
        if progress_callback:
            pct = 0.1 + 0.85 * (i + 1) / total
            progress_callback(pct, total, f"分析中", f"{stock['name']}({code}) | 行情:{q_src} 资金:{fund_src}")
        
        time.sleep(0.03)
    
    if progress_callback:
        progress_callback(1.0, total, "完成", "")
    
    return results


def clear_cache():
    _cache.clear()


# ============================================
# 按总市值重排行业龙头排名
# ============================================
def rerank_leaders_by_market_cap(quotes_dict):
    """
    根据实时行情中的总市值(total_mv)，
    在每个行业内重新排序，生成新的龙头排名（Top 3）。
    quotes_dict: {code: quote_dict}, quote_dict 需含 total_mv
    返回: 新的 stock list (含 rank 字段)
    
    【持久化】每次重排后，自动将结果写入 PERSISTENT_RANKING_FILE，
    这样下次页面加载时就用最新的排名，而不是默认名单。
    """
    stocks = build_stock_list()

    from collections import defaultdict
    industry_groups = defaultdict(list)
    for s in stocks:
        industry_groups[s['industry']].append(s)

    new_stocks = []
    for industry, industry_stocks in industry_groups.items():
        ranked = []
        for s in industry_stocks:
            code = s['code']
            q = quotes_dict.get(code)
            mv = (q.get('total_mv', 0) or 0) if q else 0
            ranked.append((code, s['name'], mv, industry, s['rank']))

        # 按总市值降序排列
        ranked.sort(key=lambda x: x[2] or 0, reverse=True)

        for new_rank, (code, name, mv, ind, old_rank) in enumerate(ranked, 1):
            new_stocks.append({
                'industry': ind,
                'code': code,
                'name': name,
                'rank': new_rank,
                'old_rank': old_rank,
            })

    # ★★★ 持久化：写入文件，下次启动/刷新时自动使用此排名 ★★★
    try:
        # 只写行业、代码、名称、排名（不写 old_rank）
        persist_data = [{'industry': s['industry'], 'code': s['code'], 'name': s['name'], 'rank': s['rank']}
                        for s in new_stocks]
        with open(PERSISTENT_RANKING_FILE, 'w', encoding='utf-8') as f:
            json.dump(persist_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[WARN] 无法写入持久化排名文件: {e}")

    return new_stocks
