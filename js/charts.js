/* js/charts.js — Reusable ECharts chart initializers for the Tech Communism site
 * All charts use the site's dark palette (see css/global.css) and are responsive.
 *
 * Public API:
 *   initDExtractionChart(containerId, lang)      — Bar chart: fitted D across domains.
 *   initDPenetrationChart(containerId, lang)     — Line chart: D vs smartphone penetration.
 *   initRetentionDebtChart(containerId, lang)     — Line chart: R_control vs R_exposed, shaded area = C(T).
 *
 *   initTimeline(containerId, lang)              — Pure HTML/CSS three-stages timeline.
 *
 *   lang: 'en' | 'ru' — controls labels and tooltips.
 *
 * Requires ECharts 5.5+ loaded on the page:
 *   <script src="https://cdn.jsdelivr.net/npm/echarts@5.5.0/dist/echarts.min.js"></script>
 */
(function (global) {
  'use strict';

  // ── Site palette (mirrors css/global.css) ────────────────────────────────
  var PALETTE = {
    bg:        '#1e293b',
    card:      '#3b4a5f',
    border:    '#54637a',
    fg:        '#f1f5f9',
    muted:     '#c4d0df',
    accent:    '#8ec5e8',   // sky blue   — D < 1 (heavy tail)
    accent2:   '#f0c878',   // warm gold  — C(T) debt, D ≈ 1
    good:      '#7dd3a8',   // green      — control curve
    bad:       '#f0a0a0',   // red        — exposed curve / compressed
    warn:      '#f0c878',
    deepBad:   '#e88080'    // strongly compressed
  };

  // ── Shared tooltip style ────────────────────────────────────────────────
  function darkTooltip(extra) {
    return Object.assign({
      trigger: 'axis',
      backgroundColor: 'rgba(15,23,42,.95)',
      borderColor: PALETTE.border,
      borderWidth: 1,
      padding: [8, 12],
      textStyle: { color: PALETTE.fg, fontSize: 12 },
      extraCssText: 'box-shadow:0 8px 24px rgba(0,0,0,.45); border-radius:8px;'
    }, extra || {});
  }

  // ── Shared axis style ───────────────────────────────────────────────────
  function darkAxis(type, name) {
    return {
      type: type || 'value',
      name: name || '',
      nameLocation: 'middle',
      nameGap: 30,
      nameTextStyle: { color: PALETTE.muted, fontSize: 11, fontWeight: 500 },
      axisLine: { lineStyle: { color: PALETTE.border } },
      axisTick: { lineStyle: { color: PALETTE.border } },
      axisLabel: { color: PALETTE.muted, fontSize: 11 },
      splitLine: { lineStyle: { color: 'rgba(84,99,122,.18)' } }
    };
  }

  var DARK_GRID = { left: 64, right: 24, top: 56, bottom: 80 };

  // Track instances so we can resize them all on one event
  var instances = [];
  function register(chart) { instances.push(chart); return chart; }

  global.addEventListener('resize', function () {
    instances.forEach(function (c) { try { c.resize(); } catch (e) {} });
  });

  // ─────────────────────────────────────────────────────────────────────────
  // CHART 1: Fitted D across domains (bar chart with D=1 line)
  // ─────────────────────────────────────────────────────────────────────────
  function initDExtractionChart(containerId, lang) {
    var el = document.getElementById(containerId);
    if (!el || typeof echarts === 'undefined') return null;
    var chart = echarts.init(el, null, { renderer: 'canvas' });
    var isRu = lang === 'ru';

    var L = {
      title:    isRu ? 'Подгоняемое D по доменам (зонд-условно)' : 'Fitted D across domains (probe-conditional)',
      yName:    isRu ? 'D (оценка)' : 'D (fitted)',
      markLine: 'D = 1',
      heavy:    isRu ? 'тяжёлый хвост' : 'heavy tail',
      approach: isRu ? 'близко к 1' : 'approaching unity',
      compress: isRu ? 'сжато' : 'compressed',
      strong:   isRu ? 'сильно сжато' : 'strongly compressed',
      caption:   isRu
        ? 'Подгоняемое D по доменам (зонд-условно). Линия D=1 иллюстративна, не универсальный порог.'
        : 'Fitted D across domains (probe-conditional). The D=1 line is illustrative, not a universal threshold.'
    };

    // [name_en, name_ru, D, interpretation_key]
    var data = [
      ['Memory (Ebbinghaus 1885)', 'Память (Эббингауз 1885)',  0.15, 'heavy'],
      ['Earthquakes',              'Землетрясения',           0.12, 'heavy'],
      ['Solar wind',               'Солнечный ветер',         0.22, 'heavy'],
      ['Bitcoin price',            'Цена биткоина',           0.30, 'heavy'],
      ['GDP / CPI',                'ВВП / ИПЦ',               0.83, 'approach'],
      ['Stock holding (1940–80)',  'Акции в удержании (1940–80)', 1.56, 'compress'],
      ['Trade duration (2000–23)', 'Длительность сделок (2000–23)', 2.45, 'compress'],
      ['Attention span (2004–12)', 'Объём внимания (2004–12)', 1.45, 'compress'],
      ['Attention span (2012–22)', 'Объём внимания (2012–22)', 4.28, 'strong']
    ];

    function colorFor(d) {
      if (d < 0.6) return PALETTE.accent;
      if (d < 1.0) return PALETTE.accent2;
      if (d < 3.0) return PALETTE.bad;
      return PALETTE.deepBad;
    }
    var interp = { heavy: L.heavy, approach: L.approach, compress: L.compress, strong: L.strong };

    var option = {
      backgroundColor: 'transparent',
      title: {
        text: L.title, left: 'center', top: 6,
        textStyle: { color: PALETTE.fg, fontSize: 13, fontWeight: 600 }
      },
      tooltip: darkTooltip({
        formatter: function (p) {
          var d = data[p[0].dataIndex];
          return '<b>' + (isRu ? d[1] : d[0]) + '</b><br/>D = ' + d[2].toFixed(2) + '<br/>' + interp[d[3]];
        }
      }),
      grid: DARK_GRID,
      xAxis: Object.assign(darkAxis('category', ''), {
        data: data.map(function (d) { return isRu ? d[1] : d[0]; }),
        axisLabel: { color: PALETTE.muted, fontSize: 10, rotate: 28, interval: 0 }
      }),
      yAxis: Object.assign(darkAxis('value', L.yName), { max: 5 }),
      series: [{
        type: 'bar',
        barWidth: '62%',
        data: data.map(function (d) {
          return { value: d[2], itemStyle: { color: colorFor(d[2]), borderRadius: [4, 4, 0, 0] } };
        }),
        markLine: {
          silent: true,
          symbol: 'none',
          lineStyle: { color: PALETTE.warn, type: 'dashed', width: 1.5 },
          label: { formatter: L.markLine, color: PALETTE.warn, fontSize: 10, position: 'insideEndTop' },
          data: [{ yAxis: 1 }]
        }
      }]
    };

    chart.setOption(option);
    return register(chart);
  }

  // ─────────────────────────────────────────────────────────────────────────
  // CHART 2: Fitted D vs smartphone penetration (line chart)
  // ─────────────────────────────────────────────────────────────────────────
  function initDPenetrationChart(containerId, lang) {
    var el = document.getElementById(containerId);
    if (!el || typeof echarts === 'undefined') return null;
    var chart = echarts.init(el, null, { renderer: 'canvas' });
    var isRu = lang === 'ru';

    var L = {
      title:    isRu ? 'Подгоняемое D и проникновение смартфонов' : 'Fitted D vs smartphone penetration',
      xName:    isRu ? 'Проникновение смартфонов (%)' : 'Smartphone penetration (%)',
      yName:    isRu ? 'D (оценка)' : 'D (fitted)',
      year:     isRu ? 'Год' : 'Year',
      pen:      isRu ? 'Проникновение' : 'Penetration',
      attn:     isRu ? 'Внимание' : 'Attention span',
      caption:  isRu
        ? 'Направленная гипотеза: подгоняемое D растёт с интенсивностью зондирования. Требует повторной валидации при стандартизованном протоколе.'
        : 'Directional hypothesis: fitted D increases with probe intensity. Requires re-validation under standardized protocol.'
    };

    // [year, penetration %, attention span seconds, D] — directional, illustrative
    var data = [
      [2004,  0, 150, 0.15],
      [2008, 15, 120, 0.50],
      [2010, 30,  90, 0.90],
      [2012, 45,  75, 1.20],
      [2014, 62,  60, 1.45],
      [2016, 80,  47, 4.28]
    ];

    var option = {
      backgroundColor: 'transparent',
      title: {
        text: L.title, left: 'center', top: 6,
        textStyle: { color: PALETTE.fg, fontSize: 13, fontWeight: 600 }
      },
      tooltip: darkTooltip({
        formatter: function (p) {
          var d = data[p[0].dataIndex];
          return L.year + ': <b>' + d[0] + '</b><br/>' +
                 L.pen + ': ' + d[1] + '%<br/>' +
                 L.attn + ': ' + d[2] + ' sec<br/>' +
                 'D = ' + d[3].toFixed(2);
        }
      }),
      grid: DARK_GRID,
      xAxis: darkAxis('value', L.xName),
      yAxis: darkAxis('value', L.yName),
      series: [{
        type: 'line',
        smooth: true,
        symbol: 'circle',
        symbolSize: 9,
        data: data.map(function (d) { return [d[1], d[3]]; }),
        lineStyle: { color: PALETTE.accent, width: 2.5, shadowColor: 'rgba(142,197,232,.5)', shadowBlur: 10 },
        itemStyle: { color: PALETTE.accent, borderColor: PALETTE.fg, borderWidth: 1.5 },
        areaStyle: {
          color: {
            type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
            colorStops: [
              { offset: 0, color: 'rgba(142,197,232,.28)' },
              { offset: 1, color: 'rgba(142,197,232,0)' }
            ]
          }
        }
      }]
    };

    chart.setOption(option);
    return register(chart);
  }

  // ─────────────────────────────────────────────────────────────────────────
  // CHART 3: Differential retention deficit C(T)
  //   R_control(t) = exp(-(t/60)^0.2)   — slow, heavy-tailed decay
  //   R_exposed(t) = exp(-(t/30)^0.8)   — fast, compressed decay
  //   C(T)         = ∫₀ᵀ [R_control(t) − R_exposed(t)] dt
  // ─────────────────────────────────────────────────────────────────────────
  function initRetentionDebtChart(containerId, lang) {
    var el = document.getElementById(containerId);
    if (!el || typeof echarts === 'undefined') return null;
    var chart = echarts.init(el, null, { renderer: 'canvas' });
    var isRu = lang === 'ru';

    var L = {
      title:    isRu ? 'Дифференциальный дефицит ретенции C(T)' : 'Differential retention deficit C(T)',
      xName:    isRu ? 'Время (лет)' : 'Time (years)',
      yName:    isRu ? 'Ретенция R(t)' : 'Retention R(t)',
      control:  isRu ? 'Контроль' : 'Control',
      exposed:  isRu ? 'Экспонирована' : 'Exposed',
      debt:     isRu ? 'Долг C(T)' : 'Debt C(T)',
      cumLabel: isRu ? 'Кумулятивный C(T)' : 'Cumulative C(T)',
      timeLabel:isRu ? 'Время' : 'Time',
      caption:  isRu
        ? 'Дифференциальный дефицит ретенции C(T). Заштрихованная площадь — когнитивный долг.'
        : 'Differential retention deficit C(T). The shaded area is the cognitive debt.'
    };

    var T_MAX = 80, N = 200, dt = T_MAX / N;
    var xs = [], control = [], exposed = [], gap = [], cum = [];
    var cumSum = 0;
    for (var i = 0; i <= N; i++) {
      var t = i * dt;
      var rc = Math.exp(-Math.pow(t / 60, 0.2));
      var re = Math.exp(-Math.pow(t / 30, 0.8));
      if (!isFinite(rc)) rc = 1;
      if (!isFinite(re)) re = 1;
      // Clamp: both curves start at 1, decay monotonically
      xs.push(+t.toFixed(2));
      control.push(+rc.toFixed(4));
      exposed.push(+re.toFixed(4));
      gap.push(+(rc - re).toFixed(4));
      cumSum += (rc - re) * dt;
      cum.push(+cumSum.toFixed(4));
    }

    var option = {
      backgroundColor: 'transparent',
      title: {
        text: L.title, left: 'center', top: 6,
        textStyle: { color: PALETTE.fg, fontSize: 13, fontWeight: 600 }
      },
      tooltip: darkTooltip({
        formatter: function (p) {
          var idx = p[0].dataIndex;
          var lines = [L.timeLabel + ': <b>' + xs[idx] + '</b>'];
          // Filter out the gap/debt series (it's the shaded area, not a curve)
          p.forEach(function (item) {
            if (item.seriesName === L.debt) return;
            lines.push(item.marker + ' ' + item.seriesName + ': <b>' + Number(item.value).toFixed(3) + '</b>');
          });
          lines.push('<span style="color:' + PALETTE.accent2 + ';">\u25CF</span> ' + L.cumLabel + ': <b>' + cum[idx].toFixed(3) + '</b>');
          return lines.join('<br/>');
        }
      }),
      legend: {
        top: 30, left: 'center',
        data: [L.control, L.exposed],
        textStyle: { color: PALETTE.muted, fontSize: 11 },
        itemWidth: 16, itemHeight: 10
      },
      grid: { left: 64, right: 24, top: 70, bottom: 60 },
      xAxis: darkAxis('value', L.xName),
      yAxis: Object.assign(darkAxis('value', L.yName), { min: 0, max: 1 }),
      series: [
        {
          name: L.control,
          type: 'line',
          smooth: true,
          symbol: 'none',
          data: xs.map(function (x, i) { return [x, control[i]]; }),
          lineStyle: { color: PALETTE.good, width: 2.5, shadowColor: 'rgba(125,211,168,.5)', shadowBlur: 8 },
          z: 5
        },
        {
          name: L.exposed,
          type: 'line',
          smooth: true,
          symbol: 'none',
          stack: 'debt-stack',
          data: xs.map(function (x, i) { return [x, exposed[i]]; }),
          lineStyle: { color: PALETTE.bad, width: 2.5, shadowColor: 'rgba(240,160,160,.5)', shadowBlur: 8 },
          areaStyle: { color: 'transparent' },
          z: 4
        },
        {
          name: L.debt,
          type: 'line',
          smooth: true,
          symbol: 'none',
          stack: 'debt-stack',
          data: xs.map(function (x, i) { return [x, gap[i]]; }),
          lineStyle: { opacity: 0 },
          areaStyle: { color: 'rgba(240,200,120,.28)', origin: 'start' },
          tooltip: { show: false },
          z: 3
        }
      ]
    };

    chart.setOption(option);
    return register(chart);
  }

  // ─────────────────────────────────────────────────────────────────────────
  // TIMELINE: three stages of exploitation (pure HTML/CSS, no ECharts)
  // ─────────────────────────────────────────────────────────────────────────
  function initTimeline(containerId, lang) {
    var el = document.getElementById(containerId);
    if (!el) return null;
    var isRu = lang === 'ru';

    var stages = isRu ? [
      { year: '1867',  title: 'Маркс',     what: 'Труд',         when: 'В настоящем',         instr: 'Трудовые отношения', vis: 'Видна',         color: PALETTE.accent },
      { year: '1980-е',title: 'Рейганомика', what: 'Будущий труд', when: 'Из будущего',       instr: 'NPV / DCF',         vis: 'Менее видна',   color: PALETTE.accent2 },
      { year: '2010-е',title: 'НПС',       what: 'Когерентность', when: 'Из будущего разума', instr: 'Алгоритмы зондирования', vis: 'Невидима',     color: PALETTE.bad }
    ] : [
      { year: '1867',  title: 'Marx',       what: 'Labor',           when: 'In the present',     instr: 'Wage relation',          vis: 'Visible',      color: PALETTE.accent },
      { year: '1980s', title: 'Reaganomics',what: 'Future labor',    when: 'From the future',    instr: 'NPV / DCF',              vis: 'Less visible',  color: PALETTE.accent2 },
      { year: '2010s', title: 'NPA',        what: 'Coherence',       when: 'From the future mind',instr: 'Probing algorithms',     vis: 'Invisible',     color: PALETTE.bad }
    ];

    var head = isRu
      ? ['Этап', 'Что крадётся', 'Когда', 'Инструмент', 'Видимость']
      : ['Stage', 'What is stolen', 'When', 'Instrument', 'Visibility'];

    var html = '<div class="tc-timeline">' +
      '<div class="tc-timeline-rail">';
    stages.forEach(function (s, i) {
      html += '<div class="tc-timeline-node" style="--tc-node-color:' + s.color + ';">' +
              '<div class="tc-timeline-dot"></div>' +
              '<div class="tc-timeline-card">' +
                '<div class="tc-timeline-year">' + s.year + '</div>' +
                '<div class="tc-timeline-title">' + s.title + '</div>' +
                '<dl class="tc-timeline-meta">' +
                  '<dt>' + head[1] + '</dt><dd>' + s.what + '</dd>' +
                  '<dt>' + head[2] + '</dt><dd>' + s.when + '</dd>' +
                  '<dt>' + head[3] + '</dt><dd>' + s.instr + '</dd>' +
                  '<dt>' + head[4] + '</dt><dd style="color:' + s.color + ';">' + s.vis + '</dd>' +
                '</dl>' +
              '</div>' +
            '</div>';
    });
    html += '</div></div>';

    el.innerHTML = html;
    return el;
  }

  // Expose
  global.initDExtractionChart   = initDExtractionChart;
  global.initDPenetrationChart  = initDPenetrationChart;
  global.initRetentionDebtChart = initRetentionDebtChart;
  global.initTimeline           = initTimeline;

})(window);
