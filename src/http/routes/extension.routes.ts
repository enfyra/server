import type { Express, Response } from 'express';
import type { AwilixContainer } from 'awilix';
import type { Cradle } from '../../container';
import { BadRequestException } from '../../domain/exceptions';

export function registerExtensionRoutes(
  app: Express,
  container: AwilixContainer<Cradle>,
) {
  app.post('/enfyra_extension/preview', async (req: any, res: Response) => {
    const body = req.body;
    if (!body?.code || typeof body.code !== 'string') {
      throw new BadRequestException('Code is required');
    }

    const { buildExtensionWithVite, sanitizeExtensionBuildName } =
      await import('../../modules/extension-definition/utils/compiler.util');
    const { isProbablyVueSFC, assertValidVueSFC, assertValidJsBundleSyntax } =
      await import('../../modules/extension-definition/utils/validation.util');

    const code = body.code;
    const extensionId = sanitizeExtensionBuildName(String(body.extensionId || body.id || body.name || `preview_${Date.now()}`));

    if (isProbablyVueSFC(code)) {
      assertValidVueSFC(code);
      const compiledCode = await buildExtensionWithVite(code, extensionId);
      return res.json({ success: true, compiledCode, extensionId });
    }

    assertValidJsBundleSyntax(code);
    return res.json({ success: true, compiledCode: code, extensionId });
  });

  app.post('/enfyra_extension', async (req: any, res: Response) => {
    const { processExtensionDefinition } =
      await import('../../modules/extension-definition/utils/processor.util');
    const { processedBody } = await processExtensionDefinition(
      req.body,
      'POST',
    );

    if (req.routeData?.context) {
      req.routeData.context.$body = processedBody;
    } else {
      req.body = processedBody;
    }

    const dynamicService =
      req.scope?.cradle?.dynamicService ?? container.cradle.dynamicService;
    const result = await dynamicService.runHandler(req);
    if (res.headersSent) return;
    return res.json(result);
  });

  app.patch('/enfyra_extension/:id', async (req: any, res: Response) => {
    const { processExtensionDefinition } =
      await import('../../modules/extension-definition/utils/processor.util');

    let existingExtensionId: string | null = null;
    if (
      req.body &&
      typeof req.body.code === 'string' &&
      !req.body.extensionId &&
      req.params?.id !== undefined
    ) {
      const queryBuilder =
        req.scope?.cradle?.queryBuilderService ??
        container.cradle?.queryBuilderService;
      if (queryBuilder?.find) {
        const pkField = queryBuilder.getPkField?.() || 'id';
        const existing = await queryBuilder.find({
          table: 'enfyra_extension',
          fields: [pkField, 'extensionId'],
          filter: { [pkField]: { _eq: req.params.id } },
          limit: 1,
        });
        existingExtensionId = existing?.data?.[0]?.extensionId ?? null;
      }
    }

    const { processedBody } = await processExtensionDefinition(
      req.body,
      'PATCH',
      existingExtensionId,
    );

    if (req.routeData?.context) {
      req.routeData.context.$body = processedBody;
    } else {
      req.body = processedBody;
    }

    const dynamicService =
      req.scope?.cradle?.dynamicService ?? container.cradle.dynamicService;
    const result = await dynamicService.runHandler(req);
    if (res.headersSent) return;
    return res.json(result);
  });
}
