/* 前端公共逻辑：账户列表 / 持仓明细 */
var PF = (function () {
  var numberFormat = new Intl.NumberFormat('zh-CN', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2
  });

  function esc(text) {
    return String(text === null || text === undefined ? '' : text)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function fmt(value) {
    if (value === null || value === undefined || Number.isNaN(value)) {
      return '<span class="dim">-</span>';
    }
    return numberFormat.format(value);
  }

  /* 盈利红、亏损绿（0 与空不着色） */
  function numClass(value) {
    if (value === null || value === undefined || value === 0) return '';
    return value > 0 ? 'up' : 'down';
  }

  function sideClass(side) {
    if (side === '买') return 'up';
    if (side === '卖') return 'down';
    return '';
  }

  function dirClass(direction) {
    if (direction === '净多') return 'up';
    if (direction === '净空') return 'down';
    return 'dim';
  }

  var intFormat = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 0 });

  function fmtInt(value) {
    if (value === null || value === undefined || Number.isNaN(value)) {
      return '<span class="dim">-</span>';
    }
    return intFormat.format(value);
  }

  function fmtPct(value) {
    if (value === null || value === undefined || Number.isNaN(value)) {
      return '<span class="dim">-</span>';
    }
    return numberFormat.format(value * 100) + '%';
  }

  function fetchJSON(url) {
    return fetch(url, { cache: 'no-store' }).then(function (resp) {
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      return resp.json();
    });
  }

  function renderMeta(el, data) {
    var parts = [];
    if (data.source) {
      parts.push('<span>来源 ' + esc(data.source) + '</span>');
    } else {
      parts.push('<span class="dim">未找到数据文件</span>');
    }
    if (data.has_source) {
      parts.push(data.cached
        ? '<span class="badge hit">缓存命中</span>'
        : '<span class="badge miss">已重建缓存</span>');
    }
    if (data.generated_at) {
      parts.push('<span>整理于 ' + esc(data.generated_at) + '</span>');
    }
    el.innerHTML = parts.join('');
  }

  function sum(list, key) {
    var total = 0;
    list.forEach(function (item) {
      total += Number(item[key]) || 0;
    });
    return total;
  }

  /* ---------- 列表页：账户权益 ---------- */
  function loadAccounts() {
    var rowsEl = document.getElementById('rows');
    var footEl = document.getElementById('foot');
    var metaEl = document.getElementById('meta');

    fetchJSON('/api/accounts').then(function (data) {
      renderMeta(metaEl, data);
      var accounts = data.accounts || [];
      if (!accounts.length) {
        rowsEl.innerHTML = '<tr><td colspan="5" class="empty">暂无账户数据</td></tr>';
        footEl.innerHTML = '';
        return;
      }

      rowsEl.innerHTML = accounts.map(function (item) {
        var accountCell = item.has_position
          ? '<a class="acc" href="/position/' + encodeURIComponent(item.account) + '">' + esc(item.account) + '</a>'
          : esc(item.account) + ' <span class="dim" title="没有对应的持仓文件">–</span>';
        return '<tr>' +
          '<td>' + accountCell + '</td>' +
          '<td class="num">' + fmt(item.equity) + '</td>' +
          '<td class="num ' + numClass(item.hold_profit) + '">' + fmt(item.hold_profit) + '</td>' +
          '<td class="num ' + numClass(item.close_profit) + '">' + fmt(item.close_profit) + '</td>' +
          '<td class="num">' + fmt(item.margin) + '</td>' +
          '</tr>';
      }).join('');

      var total = data.total;
      footEl.innerHTML = total
        ? '<tr>' +
            '<td>合 计</td>' +
            '<td class="num">' + fmt(total.equity) + '</td>' +
            '<td class="num ' + numClass(total.hold_profit) + '">' + fmt(total.hold_profit) + '</td>' +
            '<td class="num ' + numClass(total.close_profit) + '">' + fmt(total.close_profit) + '</td>' +
            '<td class="num">' + fmt(total.margin) + '</td>' +
          '</tr>'
        : '';
    }).catch(function (err) {
      metaEl.textContent = '加载失败';
      rowsEl.innerHTML = '<tr><td colspan="5" class="error">加载失败：' + esc(err.message) + '</td></tr>';
    });
  }

  /* ---------- 详情页：单账号持仓 ---------- */
  function loadPositions(account) {
    var rowsEl = document.getElementById('rows');
    var footEl = document.getElementById('foot');
    var metaEl = document.getElementById('meta');

    fetchJSON('/api/positions/' + encodeURIComponent(account)).then(function (data) {
      renderMeta(metaEl, data);
      var list = data.positions || [];
      if (!list.length) {
        rowsEl.innerHTML = '<tr><td colspan="8" class="empty">' +
          (data.has_source ? '该账号当前没有持仓' : '未找到该账号的持仓文件') +
          '</td></tr>';
        footEl.innerHTML = '';
        return;
      }

      rowsEl.innerHTML = list.map(function (item) {
        return '<tr>' +
          '<td>' + esc(item['合约ID']) + '</td>' +
          '<td class="' + sideClass(item['买卖']) + '">' + esc(item['买卖']) + '</td>' +
          '<td class="num ' + numClass(item['逐日浮盈']) + '">' + fmt(item['逐日浮盈']) + '</td>' +
          '<td class="num ' + numClass(item['逐笔浮盈']) + '">' + fmt(item['逐笔浮盈']) + '</td>' +
          '<td class="num">' + fmt(item['今仓']) + '</td>' +
          '<td class="num">' + fmt(item['持仓量']) + '</td>' +
          '<td class="num">' + fmt(item['逐笔开仓均价']) + '</td>' +
          '<td class="num">' + fmt(item['占用保证金']) + '</td>' +
          '</tr>';
      }).join('');

      footEl.innerHTML = '<tr>' +
        '<td colspan="2">合 计</td>' +
        '<td class="num ' + numClass(sum(list, '逐日浮盈')) + '">' + fmt(sum(list, '逐日浮盈')) + '</td>' +
        '<td class="num ' + numClass(sum(list, '逐笔浮盈')) + '">' + fmt(sum(list, '逐笔浮盈')) + '</td>' +
        '<td class="num">' + fmt(sum(list, '今仓')) + '</td>' +
        '<td class="num">' + fmt(sum(list, '持仓量')) + '</td>' +
        '<td class="num"></td>' +
        '<td class="num">' + fmt(sum(list, '占用保证金')) + '</td>' +
        '</tr>';
    }).catch(function (err) {
      metaEl.textContent = '加载失败';
      rowsEl.innerHTML = '<tr><td colspan="8" class="error">加载失败：' + esc(err.message) + '</td></tr>';
    });
  }

  /* ---------- 详情页：单账号成交明细 ---------- */
  function loadTrades(account) {
    var rowsEl = document.getElementById('rows');
    var footEl = document.getElementById('foot');
    var metaEl = document.getElementById('meta');

    fetchJSON('/api/trades/' + encodeURIComponent(account)).then(function (data) {
      renderMeta(metaEl, data);
      var list = data.trades || [];
      if (!list.length) {
        rowsEl.innerHTML = '<tr><td colspan="8" class="empty">' +
          (data.has_source ? '该账号当前没有成交记录' : '未找到该账号的成交明细文件') +
          '</td></tr>';
        footEl.innerHTML = '';
        return;
      }

      rowsEl.innerHTML = list.map(function (item) {
        return '<tr>' +
          '<td class="dim">' + esc(item['成交时间']) + '</td>' +
          '<td>' + esc(item['合约']) + '</td>' +
          '<td class="' + sideClass(item['买卖']) + '">' + esc(item['买卖']) + '</td>' +
          '<td>' + esc(item['开平']) + '</td>' +
          '<td class="num">' + fmt(item['成交数量']) + '</td>' +
          '<td class="num">' + fmt(item['成交价格']) + '</td>' +
          '<td>' + esc(item['投保']) + '</td>' +
          '</tr>';
      }).join('');

      var buyQty = 0;
      var sellQty = 0;
      list.forEach(function (item) {
        var qty = Number(item['成交数量']) || 0;
        if (item['买卖'] === '买') buyQty += qty;
        else if (item['买卖'] === '卖') sellQty += qty;
      });
      footEl.innerHTML = '<tr><td colspan="8">合计 ' + list.length + ' 笔 · ' +
        '买入 ' + buyQty + ' 手 · 卖出 ' + sellQty + ' 手 · 共 ' + (buyQty + sellQty) + ' 手</td></tr>';
    }).catch(function (err) {
      metaEl.textContent = '加载失败';
      rowsEl.innerHTML = '<tr><td colspan="8" class="error">加载失败：' + esc(err.message) + '</td></tr>';
    });
  }

  /* ---------- 分析页：持仓分析 ---------- */
  function statCard(label, valueHtml, cls) {
    return '<div class="stat"><div class="stat-label">' + esc(label) + '</div>' +
      '<div class="stat-value ' + (cls || '') + '">' + valueHtml + '</div></div>';
  }

  function renderStatsHelp(el, message) {
    el.innerHTML = '<div class="stat"><div class="stat-value dim">' + esc(message) + '</div></div>';
  }

  /* ---------- 分析页：饼图（SVG 手绘，无第三方依赖） ---------- */
  var CHART_COLORS = [
    '#2b6cb0', '#d94f3d', '#0a9e4a', '#d9a326', '#7b5ea7',
    '#2a9d8f', '#e07b39', '#5a6b8c', '#c04a86', '#6aa84f',
    '#4c78a8', '#b7791f'
  ];
  var LONG_COLOR = '#d93026';   /* 多头（红，与站内涨/买一致） */
  var SHORT_COLOR = '#0a9e4a';  /* 空头（绿） */

  function fmtCompact(value) {
    var v = Number(value) || 0;
    var abs = Math.abs(v);
    if (abs >= 1e8) return numberFormat.format(v / 1e8) + '亿';
    if (abs >= 1e4) return numberFormat.format(v / 1e4) + '万';
    return numberFormat.format(v);
  }

  function polarPoint(cx, cy, r, angle) {
    return [cx + r * Math.cos(angle), cy + r * Math.sin(angle)];
  }

  /* 环形扇区路径（外弧 → 内弧反向闭合） */
  function arcPath(cx, cy, rOut, rIn, a0, a1) {
    var large = (a1 - a0) > Math.PI ? 1 : 0;
    var p0 = polarPoint(cx, cy, rOut, a0);
    var p1 = polarPoint(cx, cy, rOut, a1);
    var p2 = polarPoint(cx, cy, rIn, a1);
    var p3 = polarPoint(cx, cy, rIn, a0);
    return 'M' + p0[0].toFixed(3) + ' ' + p0[1].toFixed(3) +
      'A' + rOut + ' ' + rOut + ' 0 ' + large + ' 1 ' + p1[0].toFixed(3) + ' ' + p1[1].toFixed(3) +
      'L' + p2[0].toFixed(3) + ' ' + p2[1].toFixed(3) +
      'A' + rIn + ' ' + rIn + ' 0 ' + large + ' 0 ' + p3[0].toFixed(3) + ' ' + p3[1].toFixed(3) + 'Z';
  }

  /* 把 [{label,value,color}] 画成一圈甜甜圈，返回 <path> 串（从 12 点方向顺时针） */
  function donutSlices(items, cx, cy, rOut, rIn) {
    var total = items.reduce(function (sum, item) { return sum + (Number(item.value) || 0); }, 0);
    if (total <= 0) return '';
    var angle = -Math.PI / 2;
    return items.map(function (item) {
      var value = Number(item.value) || 0;
      if (value <= 0) return '';
      var frac = value / total;
      var a0 = angle;
      var a1 = angle + frac * Math.PI * 2;
      angle = a1;
      if (frac >= 1 - 1e-9) {           /* 只剩一块：整圈 + evenodd 挖空 */
        var d = 'M' + cx + ' ' + (cy - rOut) +
          'A' + rOut + ' ' + rOut + ' 0 1 1 ' + cx + ' ' + (cy + rOut) +
          'A' + rOut + ' ' + rOut + ' 0 1 1 ' + cx + ' ' + (cy - rOut) + 'Z' +
          'M' + cx + ' ' + (cy - rIn) +
          'A' + rIn + ' ' + rIn + ' 0 1 1 ' + cx + ' ' + (cy + rIn) +
          'A' + rIn + ' ' + rIn + ' 0 1 1 ' + cx + ' ' + (cy - rIn) + 'Z';
        return '<path d="' + d + '" fill="' + item.color + '" fill-rule="evenodd">' +
          '<title>' + esc(item.label) + '</title></path>';
      }
      return '<path d="' + arcPath(cx, cy, rOut, rIn, a0, a1) + '" fill="' + item.color + '">' +
        '<title>' + esc(item.label) + '</title></path>';
    }).join('');
  }

  function renderSectorCharts(list, details) {
    var donutEl = document.getElementById('shareDonut');
    if (!donutEl) return;
    var legendEl = document.getElementById('shareLegend');
    var miniEl = document.getElementById('sectorMini');
    var pnlEl = document.getElementById('pnlDonut');
    var pnlLegendEl = document.getElementById('pnlLegend');

    var items = (list || []).map(function (item, index) {
      return {
        label: item.key,
        value: Number(item.gross_notional) || 0,
        color: CHART_COLORS[index % CHART_COLORS.length],
        share: item.share,
        gross: item.gross_notional
      };
    }).filter(function (item) { return item.value > 0; });

    if (!items.length) {
      donutEl.innerHTML = '<div class="empty">暂无数据</div>';
      legendEl.innerHTML = '';
      miniEl.innerHTML = '<div class="empty">暂无数据</div>';
      if (pnlEl) pnlEl.innerHTML = '<div class="empty">暂无数据</div>';
      if (pnlLegendEl) pnlLegendEl.innerHTML = '';
      return;
    }

    /* 图一：板块敞口占比（甜甜圈 + 图例） */
    var total = items.reduce(function (sum, item) { return sum + item.value; }, 0);
    var size = 220;
    donutEl.innerHTML =
      '<svg viewBox="0 0 ' + size + ' ' + size + '" class="donut-svg" role="img">' +
      donutSlices(items, size / 2, size / 2, size / 2 - 2, (size / 2 - 2) * 0.6) +
      '<text x="' + (size / 2) + '" y="' + (size / 2 - 6) + '" text-anchor="middle" class="donut-center-label">总敞口</text>' +
      '<text x="' + (size / 2) + '" y="' + (size / 2 + 14) + '" text-anchor="middle" class="donut-center-value">' +
      fmtCompact(total) + '</text>' +
      '</svg>';

    legendEl.innerHTML = items.map(function (item) {
      return '<li class="legend-item">' +
        '<span class="swatch" style="background:' + item.color + '"></span>' +
        '<span class="legend-name">' + esc(item.label) + '</span>' +
        '<span class="legend-share">' + fmtPct(item.share) + '</span>' +
        '<span class="legend-value">' + fmtCompact(item.gross) + '</span>' +
        '</li>';
    }).join('');

    /* 图二：板块盈利占比（与敞口占比并排对照；亏损板块也占扇区，取浮盈绝对值）。
       颜色按板块在列表中的位置取，与左侧敞口饼图保持同一板块同一颜色，方便对照。 */
    if (pnlEl && pnlLegendEl) {
      var pnlItems = (list || []).map(function (item, index) {
        var pnl = Number(item.pnl) || 0;
        return {
          label: item.key,
          value: Math.abs(pnl),
          pnl: item.pnl,
          color: CHART_COLORS[index % CHART_COLORS.length]
        };
      }).filter(function (item) {
        return item.pnl !== null && item.pnl !== undefined && item.value > 0;
      });

      if (!pnlItems.length) {
        pnlEl.innerHTML = '<div class="empty">暂无浮盈数据</div>';
        pnlLegendEl.innerHTML = '';
      } else {
        var pnlSize = 220;
        var pnlAbsTotal = pnlItems.reduce(function (sum, item) { return sum + item.value; }, 0);
        var pnlSignedTotal = pnlItems.reduce(function (sum, item) { return sum + item.pnl; }, 0);
        pnlEl.innerHTML =
          '<svg viewBox="0 0 ' + pnlSize + ' ' + pnlSize + '" class="donut-svg" role="img">' +
          donutSlices(pnlItems, pnlSize / 2, pnlSize / 2, pnlSize / 2 - 2, (pnlSize / 2 - 2) * 0.6) +
          '<text x="' + (pnlSize / 2) + '" y="' + (pnlSize / 2 - 6) + '" text-anchor="middle" class="donut-center-label">总浮盈</text>' +
          '<text x="' + (pnlSize / 2) + '" y="' + (pnlSize / 2 + 14) + '" text-anchor="middle" class="donut-center-value ' +
          numClass(pnlSignedTotal) + '">' + fmtCompact(pnlSignedTotal) + '</text>' +
          '</svg>';

        pnlLegendEl.innerHTML = pnlItems.map(function (item) {
          return '<li class="legend-item">' +
            '<span class="swatch" style="background:' + item.color + '"></span>' +
            '<span class="legend-name">' + esc(item.label) + '</span>' +
            '<span class="legend-share">' + fmtPct(pnlAbsTotal ? item.value / pnlAbsTotal : 0) + '</span>' +
            '<span class="legend-value ' + numClass(item.pnl) + '">' + fmt(item.pnl) + '</span>' +
            '</li>';
        }).join('');
      }
    }

    /* 图三：每个板块一张小甜甜圈，直观显示多空结构 */
    var miniSize = 84;
    miniEl.innerHTML = (list || []).map(function (item) {
      var longs = Number(item.long_lots) || 0;
      var shorts = Number(item.short_lots) || 0;
      var slices = donutSlices([
        { label: item.key + ' 多头 ' + longs + ' 手', value: longs, color: LONG_COLOR },
        { label: item.key + ' 空头 ' + shorts + ' 手', value: shorts, color: SHORT_COLOR }
      ], miniSize / 2, miniSize / 2, miniSize / 2 - 3, (miniSize / 2 - 3) * 0.56);
      var body = slices || '<circle cx="' + (miniSize / 2) + '" cy="' + (miniSize / 2) +
        '" r="' + (miniSize / 2 - 12) + '" fill="none" stroke="#e4e7ec" stroke-width="10"></circle>';
      return '<div class="mini-item" data-key="' + esc(item.key) + '" role="button" tabindex="0">' +
        '<svg viewBox="0 0 ' + miniSize + ' ' + miniSize + '" class="mini-svg" role="img">' + body +
        '<text x="' + (miniSize / 2) + '" y="' + (miniSize / 2 + 4) + '" text-anchor="middle" class="mini-center">' +
        esc(item.direction) + '</text></svg>' +
        '<div class="mini-name">' + esc(item.key) + '</div>' +
        '<div class="mini-hv"><span class="up">多 ' + fmtInt(longs) + '</span>' +
        '<span class="down">空 ' + fmtInt(shorts) + '</span></div>' +
        '</div>';
    }).join('');

    /* 点击板块小图：展开并定位到板块表里对应行的操作账户结构 */
    miniEl.onclick = function (ev) {
      var node = ev.target.closest ? ev.target.closest('.mini-item') : null;
      if (node) expandSectorRow(node.getAttribute('data-key'));
    };
    miniEl.onkeydown = function (ev) {
      if (ev.key !== 'Enter' && ev.key !== ' ') return;
      var node = ev.target.closest ? ev.target.closest('.mini-item') : null;
      if (!node) return;
      ev.preventDefault();
      expandSectorRow(node.getAttribute('data-key'));
    };
  }

  function renderSectors(list, details) {
    var el = document.getElementById('sectorRows');
    if (!list.length) {
      el.innerHTML = '<tr><td colspan="10" class="empty">暂无数据</td></tr>';
      return;
    }
    var parts = [];
    list.forEach(function (item, index) {
      var struct = sectorAccountStructure(item.key, details);
      var hasAcc = struct.length > 0;
      parts.push('<tr class="detail-main' + (hasAcc ? ' has-acc' : '') +
        '" data-sector="' + esc(item.key) + '" data-target="sec-' + index + '">' +
        '<td class="exp">' + (hasAcc
          ? '<span class="caret">▸</span>'
          : '<span class="dim">-</span>') + '</td>' +
        '<td>' + esc(item.key) + '</td>' +
        '<td class="num">' + fmtInt(item.long_lots) + '</td>' +
        '<td class="num">' + fmtInt(item.short_lots) + '</td>' +
        '<td class="num ' + numClass(item.net_lots) + '">' + fmtInt(item.net_lots) + '</td>' +
        '<td class="' + dirClass(item.direction) + '">' + esc(item.direction) + '</td>' +
        '<td class="num">' + fmt(item.gross_notional) + '</td>' +
        '<td class="num">' + fmtPct(item.share) + '</td>' +
        '<td class="num">' + fmt(item.margin) + '</td>' +
        '<td class="num ' + numClass(item.pnl) + '">' + fmt(item.pnl) + '</td>' +
        '</tr>');
      if (hasAcc) {
        parts.push('<tr class="acc-row" id="sec-' + index + '" hidden>' +
          '<td colspan="10">' + sectorStructureHtml(struct) + '</td></tr>');
      }
    });
    el.innerHTML = parts.join('');
    bindToggle(el);
  }

  function renderProducts(list) {
    var el = document.getElementById('productRows');
    if (!list.length) {
      el.innerHTML = '<tr><td colspan="9" class="empty">暂无数据</td></tr>';
      return;
    }
    el.innerHTML = list.map(function (item) {
      return '<tr>' +
        '<td>' + esc(item.key) + ' <span class="dim">' + esc(item.name) + '</span></td>' +
        '<td>' + esc(item.sector) + '</td>' +
        '<td class="num">' + fmtInt(item.long_lots) + '</td>' +
        '<td class="num">' + fmtInt(item.short_lots) + '</td>' +
        '<td class="num ' + numClass(item.net_lots) + '">' + fmtInt(item.net_lots) + '</td>' +
        '<td class="' + dirClass(item.direction) + '">' + esc(item.direction) + '</td>' +
        '<td class="num">' + fmt(item.gross_notional) + '</td>' +
        '<td class="num">' + fmt(item.margin) + '</td>' +
        '<td class="num ' + numClass(item.pnl) + '">' + fmt(item.pnl) + '</td>' +
        '</tr>';
    }).join('');
  }

  function renderHedges(list, details) {
    var el = document.getElementById('hedgeRows');
    var hedged = list.filter(function (item) {
      return (item.long_lots || 0) > 0 && (item.short_lots || 0) > 0;
    });
    if (!hedged.length) {
      el.innerHTML = '<tr><td colspan="7" class="empty">没有跨账户多空互相抵消的品种</td></tr>';
      return;
    }
    var all = details || [];
    var parts = [];
    hedged.forEach(function (item, index) {
      var offset = Math.min(item.long_lots, item.short_lots);
      /* 该品种下所有合约的操作账户合并后按账户聚合（同一账户跨月合约合并手数） */
      var accounts = aggregateAccounts(all.filter(function (d) {
        return d.product === item.key;
      }));
      var accCount = accounts.buy.length + accounts.sell.length;
      parts.push('<tr class="detail-main' + (accCount ? ' has-acc' : '') +
        '" data-target="hedge-' + index + '">' +
        '<td class="exp">' + (accCount
          ? '<span class="caret">▸</span>' + accCount
          : '<span class="dim">-</span>') + '</td>' +
        '<td>' + esc(item.key) + ' <span class="dim">' + esc(item.name) + '</span></td>' +
        '<td>' + esc(item.sector) + '</td>' +
        '<td class="num">' + fmtInt(item.long_lots) + '</td>' +
        '<td class="num">' + fmtInt(item.short_lots) + '</td>' +
        '<td class="num">' + fmtInt(offset) + '</td>' +
        '<td class="num">' + fmt(item.gross_notional) + '</td>' +
        '</tr>');
      if (accCount) {
        parts.push('<tr class="acc-row" id="hedge-' + index + '" hidden>' +
          '<td colspan="7">' + renderAccList(accounts) + '</td></tr>');
      }
    });
    el.innerHTML = parts.join('');
    bindToggle(el);
  }

  function renderAdvice(list) {
    var el = document.getElementById('advice');
    if (!list.length) {
      el.innerHTML = '<div class="advice-item info"><div class="advice-text">暂无建议</div></div>';
      return;
    }
    el.innerHTML = list.map(function (item) {
      return '<div class="advice-item ' + esc(item.level) + '">' +
        '<div class="advice-title">' + esc(item.title) + '</div>' +
        '<div class="advice-text">' + esc(item.text) + '</div>' +
        '</div>';
    }).join('');
  }

  /* 折叠行交互：点击主行切换对应子行（onclick 覆盖式赋值，避免重复叠加） */
  function bindToggle(container) {
    container.onclick = function (ev) {
      var tr = ev.target.closest ? ev.target.closest('tr.detail-main') : null;
      if (!tr || !tr.classList.contains('has-acc')) return;
      var target = document.getElementById(tr.getAttribute('data-target'));
      if (!target) return;
      target.hidden = !target.hidden;
      var caret = tr.querySelector('.caret');
      if (caret) caret.textContent = target.hidden ? '▸' : '▾';
    };
  }

  /* 把若干合约明细里的操作账户按账户聚合（同账户跨合约合并手数）。
     同一合约若同时有买/卖两行，两行挂着的是同一份账户表，需按合约去重避免重复计数。 */
  function aggregateAccounts(items) {
    var seen = {};
    var buyMap = {};
    var sellMap = {};
    items.forEach(function (d) {
      if (seen[d.contract]) return;
      seen[d.contract] = true;
      var acc = d.accounts || {};
      (acc.buy || []).forEach(function (e) {
        var t = buyMap[e.account] || (buyMap[e.account] = { account: e.account, name: e.name, lots: 0, pnl: 0 });
        t.lots += Number(e.lots) || 0;
        if (e.pnl !== null && e.pnl !== undefined) t.pnl += Number(e.pnl) || 0;
      });
      (acc.sell || []).forEach(function (e) {
        var t = sellMap[e.account] || (sellMap[e.account] = { account: e.account, name: e.name, lots: 0, pnl: 0 });
        t.lots += Number(e.lots) || 0;
        if (e.pnl !== null && e.pnl !== undefined) t.pnl += Number(e.pnl) || 0;
      });
    });
    function toList(map) {
      return Object.keys(map).map(function (k) { return map[k]; })
        .sort(function (a, b) { return b.lots - a.lots; });
    }
    return { buy: toList(buyMap), sell: toList(sellMap) };
  }

  /* 板块内：把操作账户按账号聚合，并保留其在该板块各合约上的持仓结构 */
  function sectorAccountStructure(sectorKey, details) {
    var seen = {};
    var map = {};
    (details || []).forEach(function (d) {
      if (d.sector !== sectorKey) return;
      if (seen[d.contract]) return;
      seen[d.contract] = true;
      var acc = d.accounts || {};
      [["买", acc.buy], ["卖", acc.sell]].forEach(function (pair) {
        (pair[1] || []).forEach(function (e) {
          var lots = Number(e.lots) || 0;
          var pnl = Number(e.pnl) || 0;
          var t = map[e.account];
          if (!t) {
            t = map[e.account] = { account: e.account, name: e.name, buy: 0, sell: 0, pnl: 0, holds: [] };
          }
          if (pair[0] === "买") t.buy += lots; else t.sell += lots;
          t.pnl += pnl;
          t.holds.push({ contract: d.contract, name: d.product_name, side: pair[0], lots: lots, pnl: pnl });
        });
      });
    });
    var list = Object.keys(map).map(function (k) { return map[k]; });
    list.forEach(function (t) {
      t.net = t.buy - t.sell;
      t.total = t.buy + t.sell;
      t.holds.sort(function (a, b) {
        if (a.side !== b.side) return a.side === "买" ? -1 : 1;
        return b.lots - a.lots;
      });
    });
    list.sort(function (a, b) { return b.total - a.total || b.net - a.net; });
    return list;
  }

  /* 板块内操作账户的持仓结构（供列表内联展开使用） */
  function sectorStructureHtml(list) {
    if (!list.length) {
      return '<div class="empty">该板块没有可对应的操作账户</div>';
    }
    var buy = 0;
    var sell = 0;
    var pnl = 0;
    list.forEach(function (t) { buy += t.buy; sell += t.sell; pnl += Number(t.pnl) || 0; });
    var head = '<div class="struct-sum">' +
      '<span>账户 ' + fmtInt(list.length) + ' 个</span>' +
      '<span class="up">多头 ' + fmtInt(buy) + ' 手</span>' +
      '<span class="down">空头 ' + fmtInt(sell) + ' 手</span>' +
      '<span>净 <b class="' + numClass(buy - sell) + '">' + fmtInt(buy - sell) + '</b> 手</span>' +
      '<span>浮盈 <b class="' + numClass(pnl) + '">' + fmt(pnl) + '</b></span>' +
      '</div>';
    return head + list.map(function (t) {
      var holds = t.holds.map(function (h) {
        return '<span class="hold-chip">' + esc(h.contract) +
          ' <i class="dim">' + esc(h.name) + '</i>' +
          ' <b class="' + sideClass(h.side) + '">' + esc(h.side) + ' ' + fmtInt(h.lots) + '</b>' +
          ' <b class="' + numClass(h.pnl) + '">' + fmt(h.pnl) + '</b></span>';
      }).join('');
      return '<div class="acc-struct">' +
        '<div class="acc-struct-head">' +
          '<span class="acc-struct-id">' + esc(t.account) +
            (t.name ? ' <i class="dim">' + esc(t.name) + '</i>' : '') + '</span>' +
          '<span class="acc-struct-num"><span class="up">多 ' + fmtInt(t.buy) + '</span>' +
            ' / <span class="down">空 ' + fmtInt(t.sell) + '</span>' +
            ' · 净 <b class="' + numClass(t.net) + '">' + fmtInt(t.net) + '</b>' +
            ' · 浮盈 <b class="' + numClass(t.pnl) + '">' + fmt(t.pnl) + '</b></span>' +
        '</div>' +
        '<div class="hold-list">' + holds + '</div>' +
        '</div>';
    }).join('');
  }

  /* 从板块小图跳转：展开并滚动到板块表里对应的行 */
  function expandSectorRow(sectorKey) {
    var rowsEl = document.getElementById('sectorRows');
    if (!rowsEl) return;
    var rows = rowsEl.querySelectorAll('tr.detail-main');
    for (var i = 0; i < rows.length; i += 1) {
      if (rows[i].getAttribute('data-sector') !== sectorKey) continue;
      var target = document.getElementById(rows[i].getAttribute('data-target'));
      if (target) {
        target.hidden = false;
        var caret = rows[i].querySelector('.caret');
        if (caret) caret.textContent = '▾';
      }
      if (rows[i].scrollIntoView) rows[i].scrollIntoView({ behavior: 'smooth', block: 'center' });
      return;
    }
  }


  /* 展开行：某合约的操作账户持仓（买/卖） */
  function renderAccList(accounts) {
    function group(label, cls, arr) {
      if (!arr || !arr.length) return '';
      return '<div class="acc-group">' +
        '<span class="acc-side ' + cls + '">' + label + '</span>' +
        arr.map(function (entry) {
          var pnlHtml = (entry.pnl === null || entry.pnl === undefined)
            ? ''
            : ' <b class="' + numClass(entry.pnl) + '">' + fmt(entry.pnl) + '</b>';
          return '<span class="acc-chip">' + esc(entry.account) +
            (entry.name ? ' <i class="dim">' + esc(entry.name) + '</i>' : '') +
            ' <b>' + fmtInt(entry.lots) + '手</b>' + pnlHtml + '</span>';
        }).join('') +
        '</div>';
    }
    return '<div class="acc-list">' +
      group('买', 'up', accounts.buy) +
      group('卖', 'down', accounts.sell) +
      '</div>';
  }

  function renderDetails(list) {
    var rowsEl = document.getElementById('detailRows');
    var footEl = document.getElementById('detailFoot');
    if (!list.length) {
      rowsEl.innerHTML = '<tr><td colspan="9" class="empty">暂无数据</td></tr>';
      footEl.innerHTML = '';
      return;
    }

    var parts = [];
    list.forEach(function (item, index) {
      var accounts = item.accounts || { buy: [], sell: [] };
      var accCount = (accounts.buy || []).length + (accounts.sell || []).length;
      parts.push('<tr class="detail-main' + (accCount ? ' has-acc' : '') +
        '" data-target="acc-' + index + '">' +
        '<td class="exp">' + (accCount
          ? '<span class="caret">▸</span>' + accCount
          : '<span class="dim">-</span>') + '</td>' +
        '<td>' + esc(item.product_name) + '</td>' +
        '<td>' + esc(item.contract) + '</td>' +
        '<td class="' + sideClass(item.side) + '">' + esc(item.side) + '</td>' +
        '<td>' + esc(item.sector) + '</td>' +
        '<td class="num">' + fmtInt(item.lots) + '</td>' +
        '<td class="num">' + fmt(item.margin) + '</td>' +
        '<td class="num">' + fmt(item.notional) + '</td>' +
        '<td class="num ' + numClass(item.pnl) + '">' + fmt(item.pnl) + '</td>' +
        '</tr>');
      if (accCount) {
        parts.push('<tr class="acc-row" id="acc-' + index + '" hidden>' +
          '<td colspan="9">' + renderAccList(accounts) + '</td></tr>');
      }
    });
    rowsEl.innerHTML = parts.join('');

    /* 默认收起；点击带账户的合约行再展开操作账户 */
    bindToggle(rowsEl);

    var lots = 0;
    var margin = 0;
    var notional = 0;
    var pnl = 0;
    var hasPnl = false;
    list.forEach(function (item) {
      lots += Number(item.lots) || 0;
      margin += Number(item.margin) || 0;
      notional += Number(item.notional) || 0;
      if (item.pnl !== null && item.pnl !== undefined) {
        pnl += Number(item.pnl) || 0;
        hasPnl = true;
      }
    });
    footEl.innerHTML = '<tr>' +
      '<td colspan="5">合 计</td>' +
      '<td class="num">' + fmtInt(lots) + '</td>' +
      '<td class="num">' + fmt(margin) + '</td>' +
      '<td class="num">' + fmt(notional) + '</td>' +
      '<td class="num ' + numClass(hasPnl ? pnl : null) + '">' + fmt(hasPnl ? pnl : null) + '</td>' +
      '</tr>';
  }

  /* 异样持仓：同一合约多空悬殊（一侧占绝大多数，另一侧只有很少几手）。
     关注少数方向的账户，判断其是否逆势（多数方通常代表该合约的主导持仓）。 */
  var ANOMALY_MAX_RATIO = 0.25;   /* 少数 / 多数 ≤ 25% 视为悬殊 */

  function renderAnomalyDetail(g) {
    var minorityShort = g.short <= g.long;        /* 空头是少数 */
    var accounts = { buy: [], sell: [] };
    if (minorityShort) {
      accounts.sell = g.accounts.sell || [];
    } else {
      accounts.buy = g.accounts.buy || [];
    }
    var note = '<div class="acc-note">少数方向：<b class="' +
      (minorityShort ? 'down' : 'up') + '">' + (minorityShort ? '空头' : '多头') + '</b>' +
      '（' + fmtInt(minorityShort ? g.short : g.long) + ' 手）· 对照多数方' +
      (minorityShort ? '多头' : '空头') + ' ' + fmtInt(minorityShort ? g.long : g.short) +
      ' 手，留意其是否逆势。</div>';
    return note + renderAccList(accounts);
  }

  function renderAnomalies(details) {
    var el = document.getElementById('anomalyRows');
    if (!el) return;

    var map = {};
    (details || []).forEach(function (d) {
      var g = map[d.contract];
      if (!g) {
        g = map[d.contract] = {
          contract: d.contract, name: d.product_name, sector: d.sector,
          long: 0, short: 0, notional: 0, accounts: { buy: [], sell: [] }
        };
      }
      if (d.side === '买') g.long += Number(d.lots) || 0;
      else g.short += Number(d.lots) || 0;
      g.notional += Number(d.notional) || 0;
      if (d.accounts) g.accounts = d.accounts;
    });

    var list = Object.keys(map).map(function (k) { return map[k]; })
      .filter(function (g) {
        var mx = Math.max(g.long, g.short);
        var mn = Math.min(g.long, g.short);
        return mn > 0 && mx > 0 && mn / mx <= ANOMALY_MAX_RATIO;
      })
      .sort(function (a, b) {
        var ra = Math.min(a.long, a.short) / Math.max(a.long, a.short);
        var rb = Math.min(b.long, b.short) / Math.max(b.long, b.short);
        return ra - rb || Math.max(b.long, b.short) - Math.max(a.long, a.short);
      });

    if (!list.length) {
      el.innerHTML = '<tr><td colspan="8" class="empty">没有多空悬殊的合约</td></tr>';
      return;
    }

    var parts = [];
    list.forEach(function (g, index) {
      var mx = Math.max(g.long, g.short);
      var mn = Math.min(g.long, g.short);
      var minorityShort = g.short <= g.long;
      var accounts = g.accounts || { buy: [], sell: [] };
      var accCount = (minorityShort ? (accounts.sell || []) : (accounts.buy || [])).length;
      parts.push('<tr class="detail-main' + (accCount ? ' has-acc' : '') +
        '" data-target="anomaly-' + index + '">' +
        '<td class="exp">' + (accCount
          ? '<span class="caret">▸</span>' + accCount
          : '<span class="dim">-</span>') + '</td>' +
        '<td>' + esc(g.contract) + ' <span class="dim">' + esc(g.name) + '</span></td>' +
        '<td>' + esc(g.sector) + '</td>' +
        '<td class="num">' + fmtInt(g.long) + '</td>' +
        '<td class="num">' + fmtInt(g.short) + '</td>' +
        '<td class="' + (minorityShort ? 'down' : 'up') + '">' +
        (minorityShort ? '空' : '多') + '</td>' +
        '<td class="num">' + fmtPct(mn / (mx + mn)) + '</td>' +
        '<td class="num">' + fmt(g.notional) + '</td>' +
        '</tr>');
      if (accCount) {
        parts.push('<tr class="acc-row" id="anomaly-' + index + '" hidden>' +
          '<td colspan="8">' + renderAnomalyDetail(g) + '</td></tr>');
      }
    });
    el.innerHTML = parts.join('');
    bindToggle(el);
  }

  function loadAnalysis() {
    var metaEl = document.getElementById('meta');

    fetchJSON('/api/analysis').then(function (data) {
      renderMeta(metaEl, data);

      var summary = data.summary;
      if (!summary || !summary.rows) {
        renderStatsHelp(document.getElementById('stats'),
          data.has_source ? '该文件暂无持仓数据' : '未找到资金账户总持仓品种文件');
        renderStatsHelp(document.getElementById('riskStats'), '—');
        renderSectorCharts([]);
        renderSectors([]);
        renderProducts([]);
        renderHedges([]);
        renderAnomalies([]);
        renderAdvice([]);
        renderDetails([]);
        return;
      }

      document.getElementById('stats').innerHTML = [
        statCard('持仓笔数', fmtInt(summary.rows)),
        statCard('品种数', fmtInt(summary.products)),
        statCard('板块数', fmtInt(summary.sectors)),
        statCard('多头(手)', fmtInt(summary.long_lots)),
        statCard('空头(手)', fmtInt(summary.short_lots)),
        statCard('净(手)', fmtInt(summary.net_lots), numClass(summary.net_lots)),
        statCard('名义敞口', fmt(summary.gross_notional)),
        statCard('保证金', fmt(summary.margin)),
        statCard('持仓浮盈', fmt(summary.pnl), numClass(summary.pnl))
      ].join('');

      document.getElementById('riskStats').innerHTML = [
        statCard('主力板块', esc(summary.top_sector || '-')),
        statCard('最大板块占比', fmtPct(summary.top_share)),
        statCard('集中度 HHI', fmt(summary.hhi)),
        statCard('净敞口(名义)', fmt(summary.net_notional), numClass(summary.net_notional))
      ].join('');

      renderSectorCharts(data.sectors || [], data.details || []);
      renderSectors(data.sectors || [], data.details || []);
      renderProducts(data.products || []);
      renderHedges(data.products || [], data.details || []);
      renderAnomalies(data.details || []);
      renderAdvice(data.advice || []);
      renderDetails(data.details || []);
    }).catch(function (err) {
      metaEl.textContent = '加载失败';
      renderStatsHelp(document.getElementById('stats'), '加载失败：' + err.message);
    });
  }

  return {
    loadAccounts: loadAccounts,
    loadPositions: loadPositions,
    loadTrades: loadTrades,
    loadAnalysis: loadAnalysis
  };
})();
