import type { IncomingMessage, ServerResponse } from 'node:http';

const RAW_BODY_BUFFER = Symbol('enfyra.rawBodyBuffer');
const RAW_BODY_ENCODING = Symbol('enfyra.rawBodyEncoding');

type RequestWithRawBody = IncomingMessage & {
  rawBody?: string | undefined;
  [RAW_BODY_BUFFER]?: Buffer | undefined;
  [RAW_BODY_ENCODING]?: BufferEncoding | undefined;
};

export function captureRawBody(
  req: IncomingMessage,
  _res: ServerResponse,
  buf: Buffer,
  encoding: string,
) {
  if (!buf?.length) return;
  const target = req as RequestWithRawBody;
  const bodyEncoding: BufferEncoding =
    encoding && Buffer.isEncoding(encoding) ? encoding : 'utf8';
  target[RAW_BODY_BUFFER] = buf;
  target[RAW_BODY_ENCODING] = bodyEncoding;
  Object.defineProperty(target, 'rawBody', {
    configurable: true,
    enumerable: true,
    get() {
      const pending = target[RAW_BODY_BUFFER];
      const enc = target[RAW_BODY_ENCODING] ?? 'utf8';
      const decoded = pending ? pending.toString(enc) : undefined;
      delete target[RAW_BODY_BUFFER];
      delete target[RAW_BODY_ENCODING];
      Object.defineProperty(target, 'rawBody', {
        configurable: true,
        enumerable: true,
        writable: true,
        value: decoded,
      });
      return decoded;
    },
    set(value: string | undefined) {
      delete target[RAW_BODY_BUFFER];
      delete target[RAW_BODY_ENCODING];
      Object.defineProperty(target, 'rawBody', {
        configurable: true,
        enumerable: true,
        writable: true,
        value,
      });
    },
  });
}

export function clearRawBody(req: IncomingMessage): void {
  const target = req as RequestWithRawBody;
  if (
    target[RAW_BODY_BUFFER] === undefined &&
    !Object.prototype.hasOwnProperty.call(target, 'rawBody')
  ) {
    return;
  }
  delete target[RAW_BODY_BUFFER];
  delete target[RAW_BODY_ENCODING];
  Object.defineProperty(target, 'rawBody', {
    configurable: true,
    enumerable: true,
    writable: true,
    value: undefined,
  });
}
