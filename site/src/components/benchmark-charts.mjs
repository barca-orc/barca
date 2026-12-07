// Render this report's horizontal Mermaid bar charts as inline SVG at build time.
// GitHub renders the same fenced blocks in the repository.
function renderChart(source) {
  const lines = source.split('\n').map(line => line.trim());
  const title = /^title "([^"]+)"$/.exec(lines[1])?.[1];
  const labels = JSON.parse(lines[2].replace(/^x-axis /, ''));
  const axis = /^y-axis "(s|MiB)" 0 --> (\d+)$/.exec(lines[3]);
  const values = JSON.parse(lines[4].replace(/^bar /, ''));
  if (lines[0] !== 'xychart-beta horizontal' || lines.length !== 5 || !title || !axis ||
      labels.length !== values.length || !values.length) {
    throw new Error('Expected a horizontal benchmark bar chart with a zero-based axis');
  }
  const maximum = Number(axis[2]);
  const rows = labels.map((label, index) => {
    const parts = /^(Barca|Dagster|Prefect) ([\d.]+) (s|MiB)$/.exec(label);
    const value = values[index];
    if (!parts || parts[3] !== axis[1] || Number(parts[2]) !== value ||
        !Number.isFinite(value) || value < 0 || value > maximum || maximum <= 0) {
      throw new Error('Benchmark label and axis must agree with the bar value');
    }
    return `<div class="benchmark-row"><span>${parts[1]}</span>
      <svg aria-hidden="true" height="14" width="100%">
        <rect width="${100 * value / maximum}%" height="14" fill="currentColor"/>
      </svg><span>${parts[2]} ${parts[3]}</span></div>`;
  });
  const caption = title.replaceAll('&', '&amp;').replaceAll('<', '&lt;');
  return `<figure class="benchmark-chart"><figcaption>${caption}</figcaption>${rows.join('')}</figure>`;
}

export default {
  name: 'barca-benchmark-charts',
  code(node, context) {
    const marker = '    %% barca-benchmark\n';
    if (node.lang === 'mermaid' && node.value.includes(marker)) {
      context.replaceNode(node, { type: 'html', value: renderChart(node.value.replace(marker, '')) });
    }
  },
};
