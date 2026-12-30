/* The finish every chart on the Gate page shares, ported to plain SVG from Loopo's chart kit
   (https://github.com/jubayer910/Loopo, components/chart-kit.tsx): a vertical gradient (top 13% lighter), a faint
   inside stroke, a 1px top highlight, a tiny drop shadow, a 45° hatch for tint bars, dashed grid lines and a tooltip
   card. Loopo is under the MIT licence:

   MIT License

   Copyright (c) 2026 Ingot UI (ingotui.com)

   Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated
   documentation files (the "Software"), to deal in the Software without restriction, including without limitation
   the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to
   permit persons to whom the Software is furnished to do so, subject to the following conditions:

   The above copyright notice and this permission notice shall be included in all copies or substantial portions of
   the Software.

   THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO
   THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
   AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT,
   TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
   SOFTWARE. */
const SVG_NS = 'http://www.w3.org/2000/svg';

function el(tag, attrs = {}, ...kids) {
  const node = tag.startsWith('svg:') ? document.createElementNS(SVG_NS, tag.slice(4)) : document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null) continue;
    if (k === 'text') node.textContent = v; else if (k === 'style') node.style.cssText = v; else node.setAttribute(k, v);
  }
  node.append(...kids);
  return node;
}

/** hex moved `amount` of the way to `to` (white by default). */
function mix(hex, amount, to = '#ffffff') {
  const p = h => [1, 3, 5].map(i => parseInt(h.slice(i, i + 2), 16));
  const a = p(hex), b = p(to);
  return '#' + a.map((v, i) => Math.round(v + (b[i] - v) * amount).toString(16).padStart(2, '0')).join('');
}
/** A pale tint that fades toward the card: pale on light, dim on dark. */
function soft(hex, amount) { return `color-mix(in srgb, ${hex}, var(--mix) ${Math.round(amount * 1000) / 10}%)`; }

let chartSeq = 0;
/** Gradients, area fills, the hatch and the shadow for one chart; returns [defs node, ids]. */
function chartDefs(colors) {
  const id = 'c' + (++chartSeq);
  const ids = { grad: k => id + 'g' + k, area: k => id + 'a' + k, hatch: id + 'h', shadow: id + 's' };
  const defs = el('svg:defs');
  for (const [k, c] of Object.entries(colors)) {
    defs.append(el('svg:linearGradient', { id: ids.grad(k), x1: 0, x2: 0, y1: 0, y2: 1 },
      el('svg:stop', { offset: 0, 'stop-color': mix(c, 0.13) }), el('svg:stop', { offset: 1, 'stop-color': c })));
    defs.append(el('svg:linearGradient', { id: ids.area(k), x1: 0, x2: 0, y1: 0, y2: 1 },
      el('svg:stop', { offset: 0, 'stop-color': c, 'stop-opacity': 0.16 }), el('svg:stop', { offset: 1, 'stop-color': c, 'stop-opacity': 0 })));
  }
  defs.append(el('svg:pattern', { id: ids.hatch, width: 5, height: 5, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)' },
    el('svg:rect', { width: 1.3, height: 5, style: 'fill: var(--mix)', opacity: 0.6 })));
  defs.append(el('svg:filter', { id: ids.shadow, x: '-20%', y: '-20%', width: '140%', height: '160%' },
    el('svg:feDropShadow', { dx: 0, dy: 1, stdDeviation: 0.7, 'flood-color': '#0d0d12', 'flood-opacity': 0.09 })));
  return [defs, ids];
}

/** One finished bar, capsule or segment. */
function bar(ids, { x, y, w, h, r = 4, color, key, tint = false, hatch = false, opacity = 1 }) {
  if (!(h > 0 && w > 0)) return el('svg:g');
  const rr = Math.min(r, w / 2, h / 2);
  const black = '#' + '000000';
  const stroke = tint ? mix(color, 0.05, black) : mix(color, 0.22, black);
  const g = el('svg:g', { filter: `url(#${ids.shadow})`, opacity });
  g.append(el('svg:rect', { x, y, width: w, height: h, rx: rr, fill: tint ? null : `url(#${ids.grad(key)})`, style: tint ? 'fill:' + soft(color, 0.78) : null }));
  if (hatch) g.append(el('svg:rect', { x, y, width: w, height: h, rx: rr, fill: `url(#${ids.hatch})` }));
  g.append(el('svg:rect', { x: x + 0.5, y: y + 0.5, width: w - 1, height: h - 1, rx: Math.max(rr - 0.5, 0), fill: 'none', stroke, 'stroke-opacity': tint ? 0.2 : 0.38 }));
  if (h > 3 && w > 2 * rr) g.append(el('svg:line', { x1: x + rr, x2: x + w - rr, y1: y + 1.5, y2: y + 1.5, style: 'stroke:' + (tint ? 'var(--mix)' : '#fff'), 'stroke-opacity': tint ? 0.55 : 0.3 }));
  return g;
}

/** Dashed grid lines with a solid base line; labels on the left when given. */
function gridLines(width, top, height, rows, left = 0, labels = null) {
  const g = el('svg:g');
  for (let i = 0; i <= rows; i++) {
    const y = top + (height / rows) * i, base = i === rows;
    g.append(el('svg:line', { x1: left, x2: width, y1: y, y2: y, style: 'stroke:' + (base ? 'var(--grid-base)' : 'var(--grid)'), 'stroke-dasharray': base ? null : '3 3' }));
    if (labels) g.append(el('svg:text', { x: 0, y: y + 4, class: 'axis', text: labels[rows - i] }));
  }
  return g;
}

/** A tooltip card inside a position:relative box: tip.show(title, [{label, value, color}], x, y), tip.hide(). */
function tipCard(box) {
  const card = el('div', { class: 'tip', role: 'status' });
  card.hidden = true;
  box.append(card);
  return {
    show(title, rows, x, y) {
      card.replaceChildren(el('p', { class: 'tip-title', text: title }), ...rows.map(r => el('div', { class: 'tip-row' },
        el('span', { class: 'sw', style: 'background:' + r.color }), el('span', { class: 'tip-label', text: r.label }), el('b', { class: 'num', text: r.value }))));
      card.hidden = false;
      const room = Math.max(4, box.clientWidth - card.offsetWidth - 4);
      card.style.left = Math.max(4, Math.min(room, x + 14)) + 'px';
      card.style.top = Math.max(0, y - card.offsetHeight / 2) + 'px';
    },
    hide() { card.hidden = true; },
  };
}
