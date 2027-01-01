// Draws docs/benchmark.json for the README, once for each color scheme.
// The numbers are seconds, medians: those of actions/cache, then ours.
import fs from 'node:fs';

const docs = new URL('../docs/', import.meta.url);
const rows = JSON.parse(fs.readFileSync(new URL('benchmark.json', docs), 'utf8'));

const schemes = {
  light: { surface: '#ffffff', ink: '#191919', muted: '#666666', ours: '#257de0', theirs: '#c2c2c2', axis: '#c2c2c2' },
  dark: { surface: '#191919', ink: '#efefef', muted: '#9c9c9c', ours: '#338ced', theirs: '#5f5f5f', axis: '#474747' },
};
const WIDTH = 860, LEFT = 24, LABELS = 180, GAP = 56, BAR = 14, ROW = 58, TOP = 104;
const panel = (WIDTH - 2 * LEFT - LABELS - GAP) / 2;
const scale = (panel - 46) / Math.max(...rows.flatMap(it => [...it.save, ...it.restore]));
const HEIGHT = TOP + rows.length * ROW + 12;

/** Square where it starts, round where it ends. */
const bar = (x, y, width, color) => `<path d="M${x} ${y}h${(width - 4).toFixed(1)}a4 4 0 0 1 4 4v${BAR - 8}a4 4 0 0 1 -4 4h-${(width - 4).toFixed(1)}z" fill="${color}"/>`;
const text = (x, y, content, color, more = '') => `<text x="${x}" y="${y}" fill="${color}" ${more}>${content}</text>`;

for (const [name, { surface, ink, muted, ours, theirs, axis }] of Object.entries(schemes)) {
  const parts = [
    `<rect width="${WIDTH}" height="${HEIGHT}" rx="10" fill="${surface}"/>`,
    text(LEFT, 36, 'Seconds on a GitHub runner, less is better', ink, 'font-size="17" font-weight="600"'),
    `<rect x="${LEFT}" y="53" width="12" height="12" rx="3" fill="${ours}"/>`,
    text(LEFT + 18, 64, 'gh-cache-rs', muted),
    `<rect x="${LEFT + 110}" y="53" width="12" height="12" rx="3" fill="${theirs}"/>`,
    text(LEFT + 128, 64, 'actions/cache', muted),
  ];
  for (const [column, mode] of ['save', 'restore'].entries()) {
    const x = LEFT + LABELS + column * (panel + GAP);
    parts.push(text(x, TOP - 14, mode === 'save' ? 'Save' : 'Restore', ink, 'font-weight="600"'));
    parts.push(`<path d="M${x} ${TOP - 4}V${HEIGHT - 16}" stroke="${axis}"/>`);
    for (const [index, row] of rows.entries()) {
      const y = TOP + index * ROW + 6;
      const [before, now] = row[mode];
      parts.push(bar(x, y, now * scale, ours), text((x + now * scale + 8).toFixed(1), y + 12, now.toFixed(1), ink, 'font-weight="600"'));
      parts.push(bar(x, y + BAR + 2, before * scale, theirs), text((x + before * scale + 8).toFixed(1), y + BAR + 14, before.toFixed(1), muted));
    }
  }
  for (const [index, { what, note, runner }] of rows.entries()) {
    const y = TOP + index * ROW + 6;
    parts.push(text(LEFT, y + 12, `${what}, ${runner}`, ink, 'font-weight="600"'), text(LEFT, y + 29, note, muted, 'font-size="12"'));
  }
  const title = `Seconds for actions/cache and gh-cache-rs. ${rows.map(it => `${it.what} on ${it.runner}: save ${it.save.join(' and ')}, restore ${it.restore.join(' and ')}`).join('. ')}.`;
  fs.writeFileSync(
    new URL(`benchmark-${name}.svg`, docs),
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${WIDTH} ${HEIGHT}" width="${WIDTH}" height="${HEIGHT}" role="img" font-family="system-ui, -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif" font-size="13">\n<title>${title}</title>\n${parts.join('\n')}\n</svg>\n`,
  );
}
