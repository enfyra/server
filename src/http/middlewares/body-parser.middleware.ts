import express, {
  type Request,
  type RequestHandler,
  type Response,
  type NextFunction,
} from 'express';
import type { RuntimeRegistryService } from '../../engines/cache/services/runtime-registry.service';
import { captureRawBody } from '../utils/raw-body-capture.util';

export function bodyParserMiddleware(
  runtimeRegistryService: RuntimeRegistryService,
) {
  let cachedLimit: number | null = null;
  let jsonParser: RequestHandler | null = null;
  let urlencodedParser: RequestHandler | null = null;
  let textParser: RequestHandler | null = null;

  const ensureParsers = (limit: number) => {
    if (cachedLimit === limit && jsonParser && urlencodedParser && textParser) {
      return;
    }
    const limitStr = `${limit}`;
    jsonParser = express.json({ limit: limitStr, verify: captureRawBody });
    urlencodedParser = express.urlencoded({ limit: limitStr, extended: true });
    textParser = express.text({ limit: limitStr, verify: captureRawBody });
    cachedLimit = limit;
  };

  return async (req: Request, res: Response, next: NextFunction) => {
    const contentType = req.headers['content-type'] || '';
    if (contentType.includes('multipart/')) return next();

    const limit = runtimeRegistryService.getMaxRequestBodySizeBytes();
    (req as Request & { requestBodyLimitBytes?: number }).requestBodyLimitBytes = limit;

    if (contentType.includes('json')) {
      ensureParsers(limit);
      jsonParser!(req, res, next);
      return;
    }
    if (contentType.includes('urlencoded')) {
      ensureParsers(limit);
      urlencodedParser!(req, res, next);
      return;
    }
    if (contentType.includes('text/plain')) {
      ensureParsers(limit);
      textParser!(req, res, next);
      return;
    }
    next();
  };
}
