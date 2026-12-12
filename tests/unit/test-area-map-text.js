'use strict';

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const test = require('node:test');
const vm = require('node:vm');

for (const directory of ['public', 'tools']) {
  test(`${directory} area map encodes area and repeater names`, () => {
    const html = readFileSync(`${directory}/area-map.html`, 'utf8');
    const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
    const sidebar = [];
    const tooltips = [];
    const popups = [];
    const inertControl = { addEventListener() {} };
    const layer = {
      addTo() { return this; },
      clearLayers() {},
      addLayer() {},
      bindTooltip(text) { tooltips.push(text); },
      bindPopup(text) { popups.push(text); },
    };
    const ctx = vm.createContext({
      document: {
        getElementById(id) {
          return id === 'area-list' ? { appendChild: child => sidebar.push(child.innerHTML) } : inertControl;
        },
        createElement: () => ({ querySelector: () => inertControl }),
      },
      L: {
        map: () => ({ setView() { return this; }, on() {} }),
        tileLayer: () => layer,
        layerGroup: () => layer,
        polygon: () => layer,
        circleMarker: () => layer,
      },
      fetch: async () => ({ ok: false }),
      fixtureArea: { key: 'north&west', label: 'Survey <North> & Ridge', latMin: 54, latMax: 55, lonMin: -4, lonMax: -3 },
      fixtureNode: { name: 'Fixture <Summit> & Ridge', lat: 54.4, lon: -3.5 },
    });
    vm.runInContext(script, ctx);
    vm.runInContext('areas = [fixtureArea]; allNodes = [fixtureNode]; buildSidebar(); buildNodeLayer();', ctx);
    assert.match(sidebar[0], /Survey &lt;North&gt; &amp; Ridge/);
    assert.match(sidebar[0], /data-key="north&amp;west"/);
    assert.deepEqual(tooltips, ['Survey &lt;North&gt; &amp; Ridge']);
    assert.match(popups[0], /Fixture &lt;Summit&gt; &amp; Ridge/);
  });
}
