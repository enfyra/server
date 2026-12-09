import { Logger } from '../../../shared/logger';
import { getStorageErrorMessage } from '../utils/storage-error.util';
import { BadRequestException } from '../../../domain/exceptions';
import { Readable } from 'stream';
import { pipeline } from 'stream/promises';
import type {
  IStorageService,
  StorageConfig,
  StorageStreamOptions,
  UploadResult,
} from './storage.interface';

type GcsModule = typeof import('@google-cloud/storage');
let cachedGcsModule: GcsModule | null = null;

function getGcsStorageCtor(): GcsModule['Storage'] {
  if (!cachedGcsModule) {
    cachedGcsModule = require('@google-cloud/storage') as GcsModule;
  }
  return cachedGcsModule.Storage;
}

export class GCSStorageService implements IStorageService {
  private readonly logger = new Logger(GCSStorageService.name);

  async upload(
    stream: Readable,
    relativePath: string,
    mimetype: string,
    config: StorageConfig,
  ): Promise<UploadResult> {
    try {
      const credentials =
        typeof config.credentials === 'string'
          ? JSON.parse(config.credentials)
          : config.credentials;

      const Storage = getGcsStorageCtor();
      const storage = new Storage({
        credentials: credentials,
      });

      const bucket = storage.bucket(config.bucket!);
      const file = bucket.file(relativePath);

      await pipeline(
        stream,
        file.createWriteStream({
          metadata: {
            contentType: mimetype,
          },
        }),
      );

      return {
        location: relativePath,
      };
    } catch (error: unknown) {
      const cloudError =
        getStorageErrorMessage(error, true);
      const errorMessage = `Failed to upload to GCS: ${cloudError}`;
      this.logger.error(errorMessage, error);
      throw new BadRequestException(errorMessage);
    }
  }

  async delete(location: string, config: StorageConfig): Promise<void> {
    try {
      const credentials =
        typeof config.credentials === 'string'
          ? JSON.parse(config.credentials)
          : config.credentials;

      const Storage = getGcsStorageCtor();
      const storage = new Storage({
        credentials: credentials,
      });

      const bucket = storage.bucket(config.bucket!);
      const file = bucket.file(location);

      await file.delete({ ignoreNotFound: true });
    } catch (error: unknown) {
      const cloudError =
        getStorageErrorMessage(error, true);
      const errorMessage = `Failed to delete from GCS: ${cloudError}`;
      this.logger.error(errorMessage, error);
      throw new BadRequestException(errorMessage);
    }
  }

  async getStream(
    location: string,
    config: StorageConfig,
    options?: StorageStreamOptions,
  ): Promise<Readable> {
    try {
      const credentials =
        typeof config.credentials === 'string'
          ? JSON.parse(config.credentials)
          : config.credentials;

      const Storage = getGcsStorageCtor();
      const storage = new Storage({
        credentials: credentials,
      });

      const bucket = storage.bucket(config.bucket!);
      const file = bucket.file(location);

      const [exists] = await file.exists();
      if (!exists) {
        throw new BadRequestException(`File not found in GCS: ${location}`);
      }

      const stream = file.createReadStream(options?.range);

      return stream;
    } catch (error: unknown) {
      const cloudError =
        getStorageErrorMessage(error, true);
      const errorMessage = `Failed to stream from GCS: ${cloudError}`;
      this.logger.error(errorMessage, error);
      throw new BadRequestException(errorMessage);
    }
  }

  async getBuffer(location: string, config: StorageConfig): Promise<Buffer> {
    try {
      const credentials =
        typeof config.credentials === 'string'
          ? JSON.parse(config.credentials)
          : config.credentials;

      const Storage = getGcsStorageCtor();
      const storage = new Storage({
        credentials: credentials,
      });

      const bucket = storage.bucket(config.bucket!);
      const file = bucket.file(location);

      const [exists] = await file.exists();
      if (!exists) {
        throw new BadRequestException(`File not found in GCS: ${location}`);
      }

      const [buffer] = await file.download();

      return buffer;
    } catch (error: unknown) {
      const cloudError =
        getStorageErrorMessage(error, true);
      const errorMessage = `Failed to download from GCS: ${cloudError}`;
      this.logger.error(errorMessage, error);
      throw new BadRequestException(errorMessage);
    }
  }

  async replaceFile(
    location: string,
    stream: Readable,
    mimetype: string,
    config: StorageConfig,
  ): Promise<void> {
    await this.upload(stream, location, mimetype, config);
  }

  async exists(location: string, config: StorageConfig): Promise<boolean> {
    try {
      const credentials =
        typeof config.credentials === 'string'
          ? JSON.parse(config.credentials)
          : config.credentials;

      const Storage = getGcsStorageCtor();
      const storage = new Storage({
        credentials: credentials,
      });

      const bucket = storage.bucket(config.bucket!);
      const file = bucket.file(location);

      const [exists] = await file.exists();
      return exists;
    } catch {
      return false;
    }
  }
}
