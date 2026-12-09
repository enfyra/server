import { Logger } from '../../../shared/logger';
import { getStorageErrorMessage, isStorageObjectNotFound } from '../utils/storage-error.util';
import { BadRequestException } from '../../../domain/exceptions';
import type { S3Client } from '@aws-sdk/client-s3';
import { Readable } from 'stream';
import type {
  IStorageService,
  StorageConfig,
  StorageStreamOptions,
  UploadResult,
} from './storage.interface';

type S3SdkModule = typeof import('@aws-sdk/client-s3');
type LibStorageModule = typeof import('@aws-sdk/lib-storage');

let cachedS3Sdk: S3SdkModule | null = null;
let cachedLibStorage: LibStorageModule | null = null;

function getS3Sdk(): S3SdkModule {
  return (cachedS3Sdk ??= require('@aws-sdk/client-s3') as S3SdkModule);
}

function getLibStorage(): LibStorageModule {
  return (cachedLibStorage ??= require('@aws-sdk/lib-storage') as LibStorageModule);
}

export class R2StorageService implements IStorageService {
  private readonly logger = new Logger(R2StorageService.name);

  private getS3Client(config: StorageConfig): S3Client {
    if (!config.accessKeyId || !config.secretAccessKey) {
      throw new BadRequestException(
        'R2 requires accessKeyId and secretAccessKey',
      );
    }

    if (!config.bucket) {
      throw new BadRequestException('R2 requires bucket name');
    }

    if (!config.accountId) {
      throw new BadRequestException(
        'R2 requires accountId to generate endpoint',
      );
    }

    const endpoint = `https://${config.accountId}.r2.cloudflarestorage.com`;

    const { S3Client } = getS3Sdk();
    return new S3Client({
      region: config.region || 'auto',
      endpoint: endpoint,
      credentials: {
        accessKeyId: config.accessKeyId,
        secretAccessKey: config.secretAccessKey,
      },
      forcePathStyle: false,
    });
  }

  async upload(
    stream: Readable,
    relativePath: string,
    mimetype: string,
    config: StorageConfig,
  ): Promise<UploadResult> {
    try {
      const s3Client = this.getS3Client(config);
      const { Upload } = getLibStorage();
      const upload = new Upload({
        client: s3Client,
        params: {
          Bucket: config.bucket,
          Key: relativePath,
          Body: stream,
          ContentType: mimetype,
        },
      });

      await upload.done();

      return {
        location: relativePath,
      };
    } catch (error: unknown) {
      const cloudError = getStorageErrorMessage(error);
      const errorMessage = `Failed to upload to R2: ${cloudError}`;
      this.logger.error(errorMessage, error);
      throw new BadRequestException(errorMessage);
    }
  }

  async delete(location: string, config: StorageConfig): Promise<void> {
    try {
      const s3Client = this.getS3Client(config);
      const { DeleteObjectCommand } = getS3Sdk();

      const command = new DeleteObjectCommand({
        Bucket: config.bucket!,
        Key: location,
      });

      await s3Client.send(command);
    } catch (error: unknown) {
      const cloudError = getStorageErrorMessage(error);
      const errorMessage = `Failed to delete from R2: ${cloudError}`;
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
      const s3Client = this.getS3Client(config);
      const { GetObjectCommand } = getS3Sdk();

      const command = new GetObjectCommand({
        Bucket: config.bucket!,
        Key: location,
        Range: options?.range
          ? `bytes=${options.range.start}-${options.range.end}`
          : undefined,
      });

      const response = await s3Client.send(command);

      if (!response.Body) {
        throw new BadRequestException(`File not found in R2: ${location}`);
      }

      const stream = response.Body as Readable;
      if (response.ContentLength !== undefined) {
        Object.assign(stream, { contentLength: response.ContentLength });
      }

      return stream;
    } catch (error: unknown) {
      const cloudError = getStorageErrorMessage(error);
      const errorMessage = `Failed to stream from R2: ${cloudError}`;
      this.logger.error(errorMessage, error);
      throw new BadRequestException(errorMessage);
    }
  }

  async getBuffer(location: string, config: StorageConfig): Promise<Buffer> {
    try {
      const s3Client = this.getS3Client(config);
      const { GetObjectCommand } = getS3Sdk();

      const command = new GetObjectCommand({
        Bucket: config.bucket!,
        Key: location,
      });

      const response = await s3Client.send(command);

      if (!response.Body) {
        throw new BadRequestException(`File not found in R2: ${location}`);
      }

      const chunks: Uint8Array[] = [];
      const stream = response.Body as Readable;

      for await (const chunk of stream) {
        chunks.push(chunk);
      }

      const buffer = Buffer.concat(chunks);

      return buffer;
    } catch (error: unknown) {
      const cloudError = getStorageErrorMessage(error);
      const errorMessage = `Failed to download from R2: ${cloudError}`;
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
      const s3Client = this.getS3Client(config);
      const { HeadObjectCommand } = getS3Sdk();

      const command = new HeadObjectCommand({
        Bucket: config.bucket!,
        Key: location,
      });

      await s3Client.send(command);
      return true;
    } catch (error: unknown) {
      if (isStorageObjectNotFound(error)) {
        return false;
      }
      this.logger.warn(`Error checking file existence in R2: ${getStorageErrorMessage(error)}`);
      return false;
    }
  }
}
