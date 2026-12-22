import { createServer, type AddressInfo } from 'http';
import {
  createFetchHelper,
  createSafeDispatcher,
  isPrivateIp,
} from '../../src/shared/helpers/fetch.helper';

describe('createFetchHelper', () => {
  it('blocks private ip by default', async () => {
    const $fetch = createFetchHelper();
    await expect($fetch('http://127.0.0.1:1234')).rejects.toThrow(/private/i);
  });

  it.each(['10.0.0.1', '172.16.0.1', '192.168.0.1', '169.254.0.1', '224.0.0.1'])('blocks private or multicast IPv4 %s', async (ip) => {
    const $fetch = createFetchHelper();
    await expect($fetch(`http://${ip}:1234`)).rejects.toThrow(/private/i);
  });

  it('blocks non-http protocols', async () => {
    const $fetch = createFetchHelper();
    await expect($fetch('file:///etc/passwd')).rejects.toThrow(/protocol/i);
  });

  it('uses host fetch and parses json', async () => {
    const $fetch = createFetchHelper({
      allowPrivateIp: true,
      fetchImpl: async () => ({
        ok: true,
        status: 200,
        headers: { get: () => '17' },
        arrayBuffer: async () => new TextEncoder().encode('{"a":1}').buffer,
      }),
    });
    const res = await $fetch('https://example.com', { responseType: 'json' });
    expect(res).toEqual({ a: 1 });
  });

  it('blocks redirect to private ip when allowPrivateIp is false', async () => {
    const $fetch = createFetchHelper({
      lookupAddresses: (async () => [{ address: '93.184.216.34', family: 4 }]) as any,
      fetchImpl: async (input: any) => {
        const url = String(input);
        if (url === 'https://example.com/' || url === 'https://example.com') {
          return {
            ok: false,
            status: 302,
            headers: {
              get: (k: string) =>
                k.toLowerCase() === 'location' ? 'http://127.0.0.1:1234' : null,
            },
            arrayBuffer: async () => new ArrayBuffer(0),
          };
        }
        return {
          ok: true,
          status: 200,
          headers: { get: () => '2' },
          arrayBuffer: async () => new TextEncoder().encode('ok').buffer,
        };
      },
    });
    await expect(
      $fetch('https://example.com', { responseType: 'text' }),
    ).rejects.toThrow(/private/i);
  });

  it('enforces maxRequests', async () => {
    const $fetch = createFetchHelper({
      allowPrivateIp: true,
      maxRequests: 1,
      fetchImpl: async () => ({
        ok: true,
        status: 200,
        headers: { get: () => '2' },
        arrayBuffer: async () => new TextEncoder().encode('ok').buffer,
      }),
    });
    await $fetch('https://example.com', { responseType: 'text' });
    await expect(
      $fetch('https://example.com', { responseType: 'text' }),
    ).rejects.toThrow(/request limit/i);
  });

  it('stops reading a streamed body once maxBytes is exceeded', async () => {
    let pulls = 0;
    let cancelled = false;
    const $fetch = createFetchHelper({
      allowPrivateIp: true,
      maxBytes: 1024,
      fetchImpl: async () => {
        const body = new ReadableStream<Uint8Array>({
          pull(controller) {
            pulls += 1;
            if (pulls <= 20) controller.enqueue(new Uint8Array(600));
            else controller.close();
          },
          cancel() {
            cancelled = true;
          },
        });
        return { ok: true, status: 200, headers: { get: () => null }, body };
      },
    });
    await expect(
      $fetch('https://example.com', { responseType: 'arrayBuffer' }),
    ).rejects.toThrow(/too large/i);
    expect(cancelled).toBe(true);
    expect(pulls).toBeLessThan(20);
  });

  it('executes real HTTP requests through undici fetch + createSafeDispatcher without Node 26 dispatcher ABI errors', async () => {
    const server = createServer((req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, method: req.method, path: req.url }));
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as AddressInfo;
    const dispatcher = createSafeDispatcher({ isBlockedIp: () => false });

    try {
      const $fetch = createFetchHelper({ allowPrivateIp: true, dispatcher });
      const res = await $fetch(`http://127.0.0.1:${port}/ping`, {
        method: 'POST',
        body: { hello: 'world' },
        responseType: 'json',
      });
      expect(res).toEqual({ ok: true, method: 'POST', path: '/ping' });
    } finally {
      await dispatcher.close();
      await new Promise<void>((resolve, reject) =>
        server.close((err) => (err ? reject(err) : resolve())),
      );
    }
  });

  it('blocks DNS rebinding inside real createSafeDispatcher connect lookup without reaching target server', async () => {
    let serverHits = 0;
    const server = createServer((_req, res) => {
      serverHits += 1;
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.end('should-not-reach');
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as AddressInfo;
    const dispatcher = createSafeDispatcher({
      lookupFn: ((_host: string, _opts: any, cb: any) => {
        cb(null, [{ address: '127.0.0.1', family: 4 }]);
      }) as any,
    });

    try {
      const $fetch = createFetchHelper({
        allowPrivateIp: false,
        lookupAddresses: (async () => [{ address: '93.184.216.34', family: 4 }]) as any,
        dispatcher,
      });
      await expect(
        $fetch(`http://rebind.example.test:${port}/secret`, { responseType: 'text' }),
      ).rejects.toThrow(/Private IP targets are not allowed/);
      expect(serverHits).toBe(0);
    } finally {
      await dispatcher.close();
      await new Promise<void>((resolve, reject) =>
        server.close((err) => (err ? reject(err) : resolve())),
      );
    }
  });

  it('classifies IPv4-mapped and unspecified IPv6 as private', () => {
    for (const address of [
      '::ffff:127.0.0.1',
      '::ffff:10.0.0.5',
      '::ffff:192.168.1.10',
      '::',
      '::1',
      'fe80::1',
      'fd00::1',
    ]) {
      expect(isPrivateIp(address)).toBe(true);
    }
    for (const address of ['::ffff:8.8.8.8', '2001:4860:4860::8888']) {
      expect(isPrivateIp(address)).toBe(false);
    }
  });
});
