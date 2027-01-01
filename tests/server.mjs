// A stand-in for the cache service v2 and for Azure Blob Storage.
import http from 'node:http';

const read = async request => {
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  return Buffer.concat(chunks);
};

export async function startServer() {
  const entries = []; // { key, version, size, blob }
  const blobs = new Map();
  const blocks = new Map();
  const requests = [];
  // Called for each request. Returns true if it has answered.
  const hooks = { intercept: () => false };

  const rpc = {
    CreateCacheEntry({ key, version }) {
      if (entries.some(it => it.key === key && it.version === version)) {
        return { ok: false, signed_upload_url: '', message: 'cache entry already exists' };
      }
      const blob = `/devstoreaccount1/cache/${entries.length}`;
      entries.push({ key, version, blob, size: null });
      return { ok: true, signed_upload_url: `${url}${blob}?sv=2021-08-06&sig=s%2Becret`, message: '' };
    },
    FinalizeCacheEntryUpload({ key, version, size_bytes }) {
      const entry = entries.find(it => it.key === key && it.version === version);
      if (!entry || blobs.get(entry.blob)?.length !== Number(size_bytes)) return { ok: false, entry_id: '0', message: 'wrong size' };
      entry.size = Number(size_bytes);
      return { ok: true, entry_id: '1', message: '' };
    },
    GetCacheEntryDownloadURL({ key, restore_keys = [], version }) {
      const usable = entries.filter(it => it.version === version && it.size !== null);
      let entry = usable.find(it => it.key === key);
      for (const prefix of [key, ...restore_keys]) entry ??= usable.findLast(it => it.key.startsWith(prefix));
      if (!entry) return { ok: false, signed_download_url: '', matched_key: '' };
      return { ok: true, signed_download_url: `${url}${entry.blob}?sig=s%2Becret`, matched_key: entry.key };
    },
  };

  const server = http.createServer(async (request, response) => {
    const { pathname, searchParams } = new URL(request.url, 'http://localhost');
    const body = await read(request);
    requests.push({ method: request.method, pathname, query: searchParams, headers: request.headers, length: body.length });
    if (hooks.intercept(request, response)) return;
    const reply = (status, headers = {}, content = '') => response.writeHead(status, headers).end(content);

    if (pathname.startsWith('/twirp/')) {
      if (request.headers.authorization !== 'Bearer token') return reply(401, {}, '{"msg":"no"}');
      const method = rpc[pathname.split('/').at(-1)];
      return reply(200, { 'Content-Type': 'application/json' }, JSON.stringify(method(JSON.parse(body))));
    }
    if (searchParams.get('sig') !== 's+ecret') return reply(403);
    if (request.method === 'PUT') {
      const pending = blocks.get(pathname) ?? new Map();
      blocks.set(pathname, pending);
      switch (searchParams.get('comp')) {
        case 'block':
          pending.set(searchParams.get('blockid'), body);
          break;
        case 'blocklist': {
          const ids = [...body.toString().matchAll(/<(?:Latest|Uncommitted)>([^<]*)</g)].map(it => it[1]);
          if (!ids.every(it => pending.has(it))) return reply(400, {}, 'InvalidBlockList');
          blobs.set(pathname, Buffer.concat(ids.map(it => pending.get(it))));
          break;
        }
        default:
          if (request.headers['x-ms-blob-type'] !== 'BlockBlob') return reply(400, {}, 'no blob type');
          blobs.set(pathname, body);
      }
      return reply(201, { ETag: '"1"', 'x-ms-request-id': '1' });
    }
    const blob = blobs.get(pathname);
    if (!blob) return reply(404);
    const headers = { ETag: '"1"', 'Accept-Ranges': 'bytes', 'x-ms-blob-type': 'BlockBlob', 'Content-Type': 'application/octet-stream' };
    if (request.method === 'HEAD') return reply(200, { ...headers, 'Content-Length': blob.length });
    const range = /^bytes=(\d+)-(\d*)$/.exec(request.headers['x-ms-range'] ?? request.headers.range ?? '');
    if (!range) return reply(200, { ...headers, 'Content-Length': blob.length }, blob);
    const start = Number(range[1]);
    const end = Math.min(blob.length, range[2] === '' ? Infinity : Number(range[2]) + 1);
    reply(206, { ...headers, 'Content-Length': end - start, 'Content-Range': `bytes ${start}-${end - 1}/${blob.length}` }, blob.subarray(start, end));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const url = `http://127.0.0.1:${server.address().port}`;
  return { url, entries, blobs, requests, hooks, close: () => (server.closeAllConnections(), server.close()) };
}
