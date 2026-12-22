import type { Express, Response } from 'express';
import type { AwilixContainer } from 'awilix';
import type { Cradle } from '../../container';
import fs from 'fs/promises';
import { createReadStream } from 'fs';
import os from 'os';
import path from 'path';
import { FileUploadException } from '../../domain/exceptions';

export function resolveUploadedTempFilePath(file: any): string {
  if (!file?.path) {
    throw new FileUploadException('No uploaded temp file path provided');
  }

  const tmpDir = path.resolve(os.tmpdir());
  const resolvedPath = path.resolve(file.path);
  const basename = path.basename(resolvedPath);

  if (
    !resolvedPath.startsWith(`${tmpDir}${path.sep}`) ||
    !basename.startsWith('enfyra-upload-')
  ) {
    throw new FileUploadException('Invalid uploaded temp file path');
  }

  return resolvedPath;
}

async function cleanupUploadedTempFile(file: any) {
  if (!file?.path) return;
  try {
    await fs.unlink(resolveUploadedTempFilePath(file));
  } catch {}
}

function parseOptionalBool(raw: unknown): boolean | undefined {
  if (typeof raw === 'boolean') return raw;
  if (typeof raw === 'string') {
    const lower = raw.trim().toLowerCase();
    if (lower === 'true' || lower === '1') return true;
    if (lower === 'false' || lower === '0') return false;
  }
  return undefined;
}

async function readSignaturePrefix(filePath: string): Promise<Buffer | undefined> {
  try {
    const handle = await fs.open(filePath, 'r');
    try {
      const buf = Buffer.alloc(4096);
      const { bytesRead } = await handle.read(buf, 0, buf.length, 0);
      return bytesRead > 0 ? buf.subarray(0, bytesRead) : undefined;
    } finally {
      await handle.close();
    }
  } catch {
    return undefined;
  }
}

export function registerFileRoutes(
  app: Express,
  container: AwilixContainer<Cradle>,
) {
  // codeql[js/missing-rate-limiting] Built-in routes use metadata guards for admin-configured rate limit policies.
  app.post('/enfyra_file', async (req: any, res: Response) => {
    const fileManagementService =
      req.scope?.cradle?.fileManagementService ??
      container.cradle.fileManagementService;
    const file = req.file;

    if (!file) {
      throw new FileUploadException('No file provided');
    }

    const fileRepo =
      req.routeData?.context?.$repos?.main ||
      req.routeData?.context?.$repos?.enfyra_file;

    if (!fileRepo) {
      const { ValidationException } = await import('../../domain/exceptions');
      throw new ValidationException('Repository not found in context');
    }

    const body = req.body ?? {};
    const tempPath = resolveUploadedTempFilePath(file);
    try {
      const signatureBuffer = await readSignaturePrefix(tempPath);
      const parsedIsPublic = parseOptionalBool(body.isPublic);
      const description =
        typeof body.description === 'string' ? body.description : null;
      const result = await fileManagementService.uploadFileAndCreateRecord(
        {
          filename: file.originalname,
          mimetype: file.mimetype,
          stream: createReadStream(tempPath),
          ...(signatureBuffer !== undefined ? { signatureBuffer } : {}),
          size: file.size,
        },
        {
          folder: body.folder,
          storageConfig: body.storageConfig,
          title:
            typeof body.title === 'string' && body.title.trim()
              ? body.title.trim()
              : file.originalname,
          description,
          isPublic: parsedIsPublic ?? false,
          userId: req.user?.id ?? req.user?._id,
        },
        fileRepo,
      );
      return res.json(result);
    } finally {
      await cleanupUploadedTempFile(file);
    }
  });

  app.get('/enfyra_file', async (req: any, res: Response) => {
    const fileRepo =
      req.routeData?.context?.$repos?.main ||
      req.routeData?.context?.$repos?.enfyra_file;

    if (!fileRepo) {
      const { ValidationException } = await import('../../domain/exceptions');
      throw new ValidationException('Repository not found in context');
    }

    const result = await fileRepo.find();
    return res.json(result);
  });

  // codeql[js/missing-rate-limiting] Built-in routes use metadata guards for admin-configured rate limit policies.
  app.patch('/enfyra_file/:id', async (req: any, res: Response) => {
    const fileManagementService =
      req.scope?.cradle?.fileManagementService ??
      container.cradle.fileManagementService;
    const file = req.file;
    const id = req.params.id;
    const body = req.body ?? {};

    const fileRepo =
      req.routeData?.context?.$repos?.main ||
      req.routeData?.context?.$repos?.enfyra_file;

    if (!fileRepo) {
      const { ValidationException } = await import('../../domain/exceptions');
      throw new ValidationException('Repository not found in context');
    }

    const pkField =
      req.scope?.cradle?.queryBuilderService?.getPkField?.() ??
      container.cradle.queryBuilderService?.getPkField?.() ??
      'id';
    const currentFiles = await fileRepo.find({ filter: { [pkField]: { _eq: id } } });
    const currentFile = currentFiles.data?.[0];

    if (!currentFile) {
      const { FileNotFoundException } = await import('../../domain/exceptions');
      throw new FileNotFoundException(`File with ID ${id} not found`);
    }

    const parsedIsPublic = parseOptionalBool(body.isPublic);

    if (file) {
      const tempPath = resolveUploadedTempFilePath(file);
      try {
        const signatureBuffer = await readSignaturePrefix(tempPath);
        const result = await fileManagementService.replaceFileAndUpdateRecord(
          fileRepo,
          id,
          currentFile,
          {
            filename: file.originalname,
            mimetype: file.mimetype,
            stream: createReadStream(tempPath),
            ...(signatureBuffer !== undefined ? { signatureBuffer } : {}),
            size: file.size,
          },
          {
            folder: body.folder,
            storageConfig: body.storageConfig,
            title: file.originalname,
            description: body.description,
            status: body.status,
            ...(parsedIsPublic !== undefined ? { isPublic: parsedIsPublic } : {}),
          },
        );
        return res.json(result);
      } finally {
        await cleanupUploadedTempFile(file);
      }
    }

    const result = await fileManagementService.updateFileMetadataRecord(
      fileRepo,
      id,
      currentFile,
      {
        folder: body.folder,
        storageConfig: body.storageConfig,
        ...(typeof body.filename === 'string' && body.filename.trim()
          ? { filename: body.filename.trim() }
          : {}),
        description: body.description,
        status: body.status,
        ...(parsedIsPublic !== undefined ? { isPublic: parsedIsPublic } : {}),
      },
    );
    return res.json(result);
  });

  app.delete('/enfyra_file/:id', async (req: any, res: Response) => {
    const fileManagementService =
      req.scope?.cradle?.fileManagementService ??
      container.cradle.fileManagementService;
    const id = req.params.id;

    const fileRepo =
      req.routeData?.context?.$repos?.main ||
      req.routeData?.context?.$repos?.enfyra_file;

    if (!fileRepo) {
      const { ValidationException } = await import('../../domain/exceptions');
      throw new ValidationException('Repository not found in context');
    }

    const pkField =
      req.scope?.cradle?.queryBuilderService?.getPkField?.() ??
      container.cradle.queryBuilderService?.getPkField?.() ??
      'id';
    const files = await fileRepo.find({ filter: { [pkField]: { _eq: id } } });
    const file = files.data?.[0];

    if (!file) {
      const { FileNotFoundException } = await import('../../domain/exceptions');
      throw new FileNotFoundException(`File with ID ${id} not found`);
    }

    const result = await fileManagementService.deleteFileAndRecord(
      fileRepo,
      id,
      file,
    );
    return res.json(result);
  });
}
