#!/usr/bin/env python3
"""
A股龙头股资金分析 - Web 应用 (三级数据源)
"""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '.'))

from flask import Flask, render_template, jsonify, request
from analyzer import (
    build_stock_list, get_quote, get_batch_quotes,
    get_fundflow, get_bars, run_full_analysis, clear_cache, get_tag
)
import json, threading, time

app = Flask(__name__)

_analysis_result = None
_analysis_progress = {'pct': 0, 'current': '', 'status': 'idle'}
_analysis_running = False


@app.route('/')
def index():
    stocks = build_stock_list()
    return render_template('index.html', stocks=stocks, total=len(stocks))


@app.route('/api/quotes')
def api_quotes():
    """批量行情: 🥈 腾讯(批量) → 🥇 TDX(逐只)"""
    codes = request.args.get('codes', '')
    if not codes:
        stocks = build_stock_list()
        codes_list = [s['code'] for s in stocks]
    else:
        codes_list = codes.split(',')
    
    quotes, q_source = get_batch_quotes(codes_list)
    
    stocks_dict = {s['code']: s for s in build_stock_list()}
    
    result = []
    for code, q in quotes.items():
        info = stocks_dict.get(code, {})
        src = get_tag(q)
        result.append({
            'code': code, 'name': q.get('name', ''),
            'industry': info.get('industry', ''), 'rank': info.get('rank', 0),
            'price': q.get('price', 0), 'pct_chg': q.get('pct_chg', 0),
            'change': q.get('change', 0),
            'volume': q.get('volume', 0), 'high': q.get('high', 0),
            'low': q.get('low', 0), 'open': q.get('open', 0),
            'prev_close': q.get('prev_close', 0),
            'turnover_pct': q.get('turnover_pct', 0),
            'total_mv': q.get('total_mv', 0),
            'float_mv': q.get('float_mv', 0), 'pe': q.get('pe', 0),
            '_source': src,
        })
    
    return jsonify({'quotes': result, 'source': q_source, 'time': time.strftime('%H:%M:%S')})


@app.route('/api/fundflow/<code>')
def api_fundflow(code):
    """个股详情: 🥇 TDX(资金流向+K线) → 🥉 搜狐(备用K线)"""
    days = request.args.get('days', 6, type=int)
    bars_days = request.args.get('bars', 20, type=int)
    
    fund = get_fundflow(code, days=days)
    bars = get_bars(code, bars_days)
    quote = get_quote(code)
    
    fund_src = get_tag(fund) if fund is not None else '无数据'
    bars_src = get_tag(bars) if bars is not None else '无数据'
    quote_src = get_tag(quote) if quote else '无数据'
    
    fund_data = []
    if fund is not None and not fund.empty:
        for _, row in fund.iterrows():
            fund_data.append({
                'date': row['date'],
                'main_net': int(row['main_net']),
                'main_buy': int(row['main_buy']),
                'main_sell': int(row['main_sell']),
                'main_pct': round(row['main_pct'], 1),
                'sl_net': int(row['sl_net']), 'l_net': int(row['l_net']),
                'm_net': int(row['m_net']), 's_net': int(row['s_net']),
                'total_amount': int(row['total_amount']),
                'close': round(float(row.get('close', 0)), 2),
            })
    
    bars_data = []
    if bars is not None and not bars.empty:
        for _, row in bars.iterrows():
            bars_data.append({
                'date': str(row.get('datetime', '')),
                'open': round(float(row.get('open', 0)), 2),
                'high': round(float(row.get('high', 0)), 2),
                'low': round(float(row.get('low', 0)), 2),
                'close': round(float(row.get('close', 0)), 2),
                'volume': int(row.get('vol', 0)),
                'amount': int(row.get('amount', 0)),
            })
    
    return jsonify({
        'code': code,
        'fundflow': fund_data,
        'bars': bars_data,
        'quote': quote,
        'consecutive_days': sum(1 for d in fund_data if d['main_net'] > 0),
        'sources': {'fundflow': fund_src, 'bars': bars_src, 'quote': quote_src},
    })


@app.route('/api/analyze')
def api_analyze():
    """全量分析"""
    global _analysis_result, _analysis_running, _analysis_progress
    
    if request.args.get('status') == '1':
        return jsonify({
            'running': _analysis_running,
            'progress': _analysis_progress,
            'done': _analysis_result is not None,
        })
    
    if _analysis_running:
        return jsonify({'error': '分析正在进行中', 'running': True})
    
    def progress_callback(pct, total, status, current):
        global _analysis_progress
        _analysis_progress = {
            'pct': round(pct * 100), 'status': status,
            'current': current, 'total': total,
        }
    
    def run():
        global _analysis_result, _analysis_running, _analysis_progress
        _analysis_running = True
        try:
            _analysis_result = run_full_analysis(progress_callback)
        except Exception as e:
            _analysis_progress['status'] = f'错误: {str(e)}'
            import traceback; traceback.print_exc()
        finally:
            _analysis_running = False
    
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return jsonify({'running': True})


@app.route('/api/results')
def api_results():
    """分析结果"""
    global _analysis_result
    if _analysis_result is None:
        return jsonify({'results': None})
    
    min_days = request.args.get('min_days', 3, type=int)
    sort_by = request.args.get('sort', 'avg_main_net')
    industry = request.args.get('industry', '')
    
    results = _analysis_result
    if industry:
        results = [r for r in results if r['industry'] == industry]
    
    for r in results:
        r['main_positive'] = r['consecutive_days'] >= min_days
    
    sort_map = {
        'avg_main_net': lambda r: r['avg_main_net'],
        'total_main_net': lambda r: r['total_main_net'],
        'consecutive': lambda r: r['consecutive_days'],
        'pct_chg': lambda r: r['pct_chg'],
        'total_mv': lambda r: r['total_mv'],
    }
    results = sorted(results, key=sort_map.get(sort_by, sort_map['avg_main_net']), reverse=True)
    
    return jsonify({
        'results': results, 'total': len(results),
        'selected': sum(1 for r in results if r['main_positive']),
        'time': time.strftime('%Y-%m-%d %H:%M:%S'),
    })


@app.route('/api/rerank_leaders')
def api_rerank_leaders():
    """按总市值重新排名每个行业的 Top 3 龙头"""
    stocks = build_stock_list()
    all_codes = [s['code'] for s in stocks]
    quotes, q_source = get_batch_quotes(all_codes)

    if not quotes:
        return jsonify({'error': '获取行情失败，无法重排', 'stocks': stocks})

    from analyzer import rerank_leaders_by_market_cap
    new_stocks = rerank_leaders_by_market_cap(quotes)

    # 标记有哪些排名发生了变化
    changes = []
    for s in new_stocks:
        old = s.get('old_rank')
        cur = s['rank']
        if old != cur:
            changes.append({'code': s['code'], 'name': s['name'], 'industry': s['industry'], 'old': old, 'new': cur})

    return jsonify({
        'stocks': new_stocks,
        'source': q_source,
        'changes': changes,
        'changed_count': len(changes),
    })


@app.route('/api/clear_cache')
def api_clear_cache():
    clear_cache()
    return jsonify({'ok': True})


if __name__ == '__main__':
    print("=" * 58)
    print("  🦐 A股行业龙头股主力资金分析系统")
    print("  =================================")
    print(f"  启动时间: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"  股票数量: {len(build_stock_list())} 只")
    print(f"  涵盖行业: 27 个")
    print(f"  ─────────────────────────────")
    print(f"  🥇 Primary:   TDX (通达信)")
    print(f"  🥈 Backup-1:  腾讯行情")
    print(f"  🥉 Backup-2:  搜狐行情")
    print(f"  ─────────────────────────────")
    print(f"  🌐 http://localhost:8888")
    print("  CTRL+C 停止")
    print("=" * 58)
    app.run(host='0.0.0.0', port=8888, debug=False)
