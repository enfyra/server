import { Request, Response, NextFunction } from 'express';

export function parseQueryMiddleware(
  req: Request,
  _res: Response,
  next: NextFunction,
) {
  const hasQueryString =
    typeof req.url === 'string' ? req.url.indexOf('?') !== -1 : true;
  const parsedQuery: Record<string, any> = {};
  if (hasQueryString) {
    const query = req.query;
    for (const key in query) {
      const value = query[key];
      if (
        typeof value === 'string' &&
        (key === 'filter' ||
          key === 'deep' ||
          key === '_filter' ||
          key === '_deep')
      ) {
        try {
          parsedQuery[key] = JSON.parse(value);
        } catch {
          parsedQuery[key] = value;
        }
      } else {
        parsedQuery[key] = value;
      }
    }
  }
  if (parsedQuery.filter === undefined) {
    parsedQuery.filter = {};
  }
  if (parsedQuery._filter === undefined) {
    parsedQuery._filter = {};
  }
  Object.defineProperty(req, 'query', {
    value: parsedQuery,
    writable: true,
    configurable: true,
    enumerable: true,
  });
  next();
}
