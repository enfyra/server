import { Logger } from '../../../shared/logger';
import { BadRequestException } from '../../../domain/exceptions';
import { FileUploadDto, ProcessedFileInfo } from '../../../shared/types';
import * as crypto from 'crypto';
import * as path from 'path';
import { autoSlug } from '../../../shared/utils/auto-slug.helper';
import { getErrorMessage } from '../../../shared/utils/error.util';
import { QueryBuilderService } from '@enfyra/kernel';
import { StorageFactoryService } from '../storage/storage-factory.service';
import { Readable } from 'stream';
import { FileSignatureHelper } from '../utils/file-signature.helper';
import type { StorageStreamOptions } from '../storage/storage.interface';
import type { RuntimeRegistryService } from '../../../engines/cache/services/runtime-registry.service';
import type { MutationOutcomeScope } from '../../../shared/types/mutation-outcome.types';
import { runWithMutationOutcome } from '../../../shared/utils/mutation-outcome.util';
import { deferDynamicTransactionResource } from '../../../shared/utils/dynamic-transaction-effects.util';
import type { FileCleanupService } from './file-cleanup.service';

export class FileManagementService {
  private readonly logger = new Logger(FileManagementService.name);
  private readonly queryBuilderService: QueryBuilderService;
  private readonly runtimeRegistryService: RuntimeRegistryService;
  private readonly storageFactoryService: StorageFactoryService;
  private readonly fileCleanupService: FileCleanupService;

  constructor(deps: {
    queryBuilderService: QueryBuilderService;
    runtimeRegistryService: RuntimeRegistryService;
    storageFactoryService: StorageFactoryService;
    fileCleanupService: FileCleanupService;
  }) {
    this.queryBuilderService = deps.queryBuilderService;
    this.runtimeRegistryService = deps.runtimeRegistryService;
    this.storageFactoryService = deps.storageFactoryService;
    this.fileCleanupService = deps.fileCleanupService;
  }

  private getIdField(): string {
    return this.queryBuilderService.getPkField();
  }

  private getEntityId(value: any): number | string | null {
    if (value === null || value === undefined) return null;
    if (typeof value === 'object') {
      const id = value.id ?? value._id;
      if (id === null || id === undefined) return null;
      return id;
    }
    return value;
  }

  private getFileStorageConfigId(file: any): number | string | null {
    return this.getEntityId(file?.storageConfig);
  }

  private normalizeRelationValue(value: any): any {
    if (value === undefined) return undefined;
    if (value === null || value === 'null' || value === '') return null;
    return typeof value === 'object' ? value : this.createIdReference(value);
  }

  private sameId(left: any, right: any): boolean {
    const leftId = this.getEntityId(left);
    const rightId = this.getEntityId(right);
    if (leftId === null && rightId === null) return true;
    if (leftId === null || rightId === null) return false;
    return String(leftId) === String(rightId);
  }

  public createIdReference(id: number | string | null | undefined): any {
    if (!id || id === null || id === undefined) {
      return null;
    }

    if (typeof id === 'string' && id.trim() === '') {
      return null;
    }

    const idField = this.getIdField();

    let normalizedId: string | number = id;
    if (this.queryBuilderService.isMongoDb()) {
      if (
        typeof id === 'object' &&
        id !== null &&
        typeof (id as any).toString === 'function'
      ) {
        normalizedId = (id as any).toString();
      } else {
        normalizedId = String(id);
      }

      if (
        !normalizedId ||
        (typeof normalizedId === 'string' && normalizedId.trim() === '')
      ) {
        return null;
      }
    }

    return { [idField]: normalizedId };
  }

  private generateUniqueFilename(originalFilename: string): string {
    const ext = path.extname(originalFilename);
    const baseName = path.basename(originalFilename, ext);
    const sanitizedName = autoSlug(baseName, {
      separator: '_',
      lowercase: false,
      maxLength: 50,
    });
    const timestamp = Date.now();
    const randomString = crypto.randomBytes(6).toString('hex');
    return `${sanitizedName}_${timestamp}_${randomString}${ext}`;
  }

  private getFileType(mimetype: string): string {
    if (mimetype.startsWith('image/')) return 'image';
    if (mimetype.startsWith('video/')) return 'video';
    if (mimetype.startsWith('audio/')) return 'audio';
    if (
      mimetype.includes('pdf') ||
      mimetype.includes('document') ||
      mimetype.includes('text')
    )
      return 'document';
    if (
      mimetype.includes('zip') ||
      mimetype.includes('tar') ||
      mimetype.includes('gzip')
    )
      return 'archive';
    return 'other';
  }

  getFilePath(filename: string): string {
    return `uploads/${filename}`;
  }

  async processFileUpload(
    fileData: FileUploadDto,
    storageConfigId?: number | string,
  ): Promise<ProcessedFileInfo> {
    const normalizedFile = FileSignatureHelper.normalizeUploadMetadata(
      fileData.filename,
      fileData.mimetype,
      fileData.signatureBuffer,
    );
    const uniqueFilename = this.generateUniqueFilename(normalizedFile.filename);
    const relativePath = `uploads/${uniqueFilename}`;
    const fileType = this.getFileType(normalizedFile.mimetype);

    try {
      const storageConfig = await this.getStorageConfig(storageConfigId);

      const idField = this.queryBuilderService.getPkField();
      const storageConfigIdValue = storageConfig?.[idField];

      if (!storageConfig || !storageConfigIdValue) {
        throw new BadRequestException('Storage config not found or invalid');
      }

      const storageService =
        this.storageFactoryService.getStorageServiceByConfig(storageConfig);

      let normalizedStorageConfigId: string | number = storageConfigIdValue;
      if (this.queryBuilderService.isMongoDb() && normalizedStorageConfigId) {
        if (
          typeof normalizedStorageConfigId === 'object' &&
          normalizedStorageConfigId !== null &&
          typeof (normalizedStorageConfigId as any).toString === 'function'
        ) {
          normalizedStorageConfigId = (
            normalizedStorageConfigId as any
          ).toString();
        } else {
          normalizedStorageConfigId = String(normalizedStorageConfigId);
        }
      }

      if (
        !normalizedStorageConfigId ||
        (typeof normalizedStorageConfigId === 'string' &&
          normalizedStorageConfigId.trim() === '')
      ) {
        throw new BadRequestException(
          'Invalid storage config ID after normalization',
        );
      }

      const uploadResult = await storageService.upload(
        fileData.stream,
        relativePath,
        normalizedFile.mimetype,
        storageConfig,
      );

      const processedInfo: ProcessedFileInfo = {
        filename: normalizedFile.filename,
        mimetype: normalizedFile.mimetype,
        type: fileType,
        filesize: fileData.size,
        storage_config_id: normalizedStorageConfigId,
        location: uploadResult.location,
        ...(fileData.description !== undefined ? { description: fileData.description } : {}),
        status: 'active',
      };

      return processedInfo;
    } catch (error) {
      this.logger.error(
        `Failed to process file upload: ${fileData.filename}`,
        error,
      );
      throw new BadRequestException(
        `Failed to process file upload: ${getErrorMessage(error)}`,
      );
    }
  }

  async uploadFileAndCreateRecord(
    fileData: {
      filename: string;
      mimetype: string;
      stream: Readable;
      signatureBuffer?: Buffer;
      size: number;
    },
    options: {
      folder?: number | string | { id: number | string };
      storageConfig?: number | string | { id: number | string };
      title?: string;
      description?: string | null;
      isPublic?: boolean;
      userId?: number | string;
    },
    fileRepo: any,
  ): Promise<any> {
    let folderData = null;
    if (options.folder) {
      folderData =
        typeof options.folder === 'object'
          ? options.folder
          : { id: options.folder };
    }

    let storageConfigId: number | string | null = null;
    if (options.storageConfig) {
      storageConfigId = this.getEntityId(options.storageConfig);
    }

    const processedFile = await this.processFileUpload(
      {
        filename: fileData.filename,
        mimetype: fileData.mimetype,
        stream: fileData.stream,
        ...(fileData.signatureBuffer !== undefined ? { signatureBuffer: fileData.signatureBuffer } : {}),
        size: fileData.size,
        folder: folderData,
        title: options.title || fileData.filename,
        ...(options.description ? { description: options.description } : {}),
      },
      storageConfigId ?? undefined,
    );

    return this.runBlobMutation(
      () => fileRepo.create({
        data: {
          filename: processedFile.filename,
          mimetype: processedFile.mimetype,
          type: processedFile.type,
          filesize: processedFile.filesize,
          location: processedFile.location,
          description: processedFile.description || null,
          ...(options.isPublic !== undefined ? { isPublic: options.isPublic } : {}),
          folder: folderData,
          uploadedBy: options.userId
            ? this.createIdReference(options.userId)
            : null,
          storageConfig: processedFile.storage_config_id
            ? this.createIdReference(processedFile.storage_config_id)
            : null,
        },
      }),
      processedFile,
    );
  }

  async registerExternalFileRecord(
    fileData: {
      filename: string;
      mimetype: string;
      location: string;
      size: number;
      type?: string;
    },
    options: {
      folder?: number | string | { id: number | string };
      storageConfig: number | string | { id: number | string };
      title?: string;
      description?: string;
      isPublic?: boolean;
      userId?: number | string;
      verifyExists?: boolean;
    },
    fileRepo: any,
  ): Promise<any> {
    const storageConfigId = this.getEntityId(options.storageConfig);
    if (!storageConfigId) {
      throw new BadRequestException('storageConfig is required');
    }

    if (!fileData.location || typeof fileData.location !== 'string') {
      throw new BadRequestException('location is required');
    }

    if (!fileData.filename || typeof fileData.filename !== 'string') {
      throw new BadRequestException('filename is required');
    }

    if (!fileData.mimetype || typeof fileData.mimetype !== 'string') {
      throw new BadRequestException('mimetype is required');
    }

    if (!Number.isFinite(fileData.size) || fileData.size < 0) {
      throw new BadRequestException('size must be a non-negative number');
    }

    const storageConfig = await this.getStorageConfigById(storageConfigId);
    const storageService =
      this.storageFactoryService.getStorageServiceByConfig(storageConfig);

    if (options.verifyExists !== false) {
      const exists = await storageService.exists(
        fileData.location,
        storageConfig,
      );
      if (!exists) {
        throw new BadRequestException(
          `Storage object not found: ${fileData.location}`,
        );
      }
    }

    const folderData =
      options.folder !== undefined
        ? this.normalizeRelationValue(options.folder)
        : null;

    return fileRepo.create({
      data: {
        filename: fileData.filename,
        mimetype: fileData.mimetype,
        type: fileData.type || this.getFileType(fileData.mimetype),
        filesize: fileData.size,
        location: fileData.location,
        description: options.description || null,
        ...(options.isPublic !== undefined ? { isPublic: options.isPublic } : {}),
        folder: folderData,
        uploadedBy: options.userId
          ? this.createIdReference(options.userId)
          : null,
        storageConfig: this.createIdReference(storageConfigId),
      },
    });
  }

  async replaceFileAndUpdateRecord(
    fileRepo: any,
    id: number | string,
    currentFile: any,
    fileData: {
      filename: string;
      mimetype: string;
      stream: Readable;
      signatureBuffer?: Buffer;
      size: number;
    },
    options: {
      folder?: any;
      storageConfig?: any;
      title?: string;
      description?: string;
      status?: string;
      isPublic?: boolean;
    } = {},
  ): Promise<any> {
    const currentStorageConfigId = this.getFileStorageConfigId(currentFile);
    const nextStorageConfigId =
      options.storageConfig !== undefined && options.storageConfig !== null
        ? this.getEntityId(options.storageConfig)
        : currentStorageConfigId;

    const nextFolder =
      options.folder !== undefined
        ? this.normalizeRelationValue(options.folder)
        : currentFile.folder;
    const nextDescription =
      options.description !== undefined
        ? options.description
        : currentFile.description;
    const nextStatus =
      options.status !== undefined ? options.status : currentFile.status;
    const nextIsPublic =
      options.isPublic !== undefined ? options.isPublic : currentFile.isPublic;

    const processedFile = await this.processFileUpload(
      {
        filename: fileData.filename,
        mimetype: fileData.mimetype,
        stream: fileData.stream,
        ...(fileData.signatureBuffer !== undefined ? { signatureBuffer: fileData.signatureBuffer } : {}),
        size: fileData.size,
        folder: nextFolder,
        title: options.title || fileData.filename,
        description: nextDescription,
      },
      nextStorageConfigId ?? undefined,
    );

    const updateData = {
        filename: processedFile.filename,
        mimetype: processedFile.mimetype,
        type: processedFile.type,
        filesize: processedFile.filesize,
        location: processedFile.location,
        description: nextDescription,
        folder: nextFolder,
        uploadedBy: currentFile.uploadedBy,
        status: nextStatus,
        isPublic: nextIsPublic,
        storageConfig: processedFile.storage_config_id
          ? this.createIdReference(processedFile.storage_config_id)
          : null,
      };

    return this.runBlobMutation(
      () => fileRepo.update({ id, data: updateData }),
      processedFile,
      () => this.deleteOldPhysicalFileAfterReplace(
        currentFile.location,
        currentStorageConfigId,
        processedFile.location,
        processedFile.storage_config_id,
      ),
    );
  }

  async updateFileMetadataRecord(
    fileRepo: any,
    id: number | string,
    currentFile: any,
    options: {
      folder?: any;
      storageConfig?: any;
      filename?: string;
      title?: string;
      description?: string;
      status?: string;
      isPublic?: boolean;
    },
  ): Promise<any> {
    const updateData: any = {};

    if (options.storageConfig !== undefined && options.storageConfig !== null) {
      const currentStorageConfigId = this.getFileStorageConfigId(currentFile);
      const nextStorageConfigId = this.getEntityId(options.storageConfig);
      if (!this.sameId(currentStorageConfigId, nextStorageConfigId)) {
        throw new BadRequestException(
          'Changing storageConfig requires replacing the file blob in the same request',
        );
      }
    }

    if (options.folder !== undefined) {
      updateData.folder = this.normalizeRelationValue(options.folder);
    }

    if (typeof options.filename === 'string' && options.filename.trim()) {
      updateData.filename = options.filename.trim();
    }
    if (options.description !== undefined)
      updateData.description = options.description;
    if (options.status !== undefined) updateData.status = options.status;
    if (options.isPublic !== undefined) updateData.isPublic = options.isPublic;

    if (Object.keys(updateData).length === 0) return currentFile;

    return fileRepo.update({ id, data: updateData });
  }

  async deleteFileAndRecord(
    fileRepo: any,
    id: number | string,
    currentFile: any,
  ): Promise<any> {
    const result = await fileRepo.delete({ id });
    const cleanup = () => this.fileCleanupService.enqueue(
      currentFile.location,
      this.getFileStorageConfigId(currentFile) ?? undefined,
    );
    if (!deferDynamicTransactionResource(cleanup, () => {})) await cleanup();
    return result;
  }

  private async runBlobMutation<T>(
    mutate: () => Promise<T>,
    file: ProcessedFileInfo,
    afterCommit: () => Promise<void> = async () => {},
  ): Promise<T> {
    const outcome: MutationOutcomeScope = { persistence: 'unknown' };
    const rollback = () => this.fileCleanupService.enqueue(file.location, file.storage_config_id);
    let persisted = false;
    const deferred = deferDynamicTransactionResource(async () => { if (persisted) await afterCommit(); }, rollback);
    try {
      const result = await runWithMutationOutcome(outcome, mutate);
      persisted = true;
      if (!deferred) await afterCommit();
      return result;
    } catch (error) {
      if (!deferred && outcome.persistence !== 'persisted') await rollback();
      throw error;
    }
  }

  private async deleteOldPhysicalFileAfterReplace(
    oldLocation: string,
    oldStorageConfigId: number | string | null,
    newLocation: string,
    newStorageConfigId: number | string,
  ): Promise<void> {
    if (
      oldLocation === newLocation &&
      this.sameId(oldStorageConfigId, newStorageConfigId)
    ) {
      return;
    }

    await this.fileCleanupService.enqueue(oldLocation, oldStorageConfigId ?? undefined);
  }

  async deletePhysicalFile(
    location: string,
    storageConfigId?: number | string,
  ): Promise<void> {
    try {
      const config = await this.getStorageConfig(storageConfigId);
      const storageService =
        this.storageFactoryService.getStorageServiceByConfig(config);

      await storageService.delete(location, config);
    } catch (error: any) {
      this.logger.error(`Failed to delete physical file: ${location}`, error);
      throw new BadRequestException(
        `Failed to delete physical file: ${getErrorMessage(error)}`,
      );
    }
  }

  async rollbackFileCreation(
    location: string,
    storageConfigId?: number | string,
  ): Promise<void> {
    try {
      const config = await this.getStorageConfig(storageConfigId);
      const storageService =
        this.storageFactoryService.getStorageServiceByConfig(config);

      await storageService.delete(location, config);
    } catch (error: any) {
      this.logger.error(`Failed to rollback file creation:`, error);
    }
  }

  async getStorageConfigById(storageConfigId: number | string): Promise<any> {
    const config =
      this.runtimeRegistryService.getStorageConfigById(storageConfigId);

    if (!config) {
      throw new BadRequestException(
        `Storage config with ID ${storageConfigId} not found or disabled`,
      );
    }

    return config;
  }

  private async getStorageConfig(
    storageConfigId?: number | string,
  ): Promise<any> {
    let config;

    if (storageConfigId) {
      config = await this.getStorageConfigById(storageConfigId);
    } else {
      config = this.runtimeRegistryService.getDefaultStorageConfig();
      if (!config) {
        config =
          this.runtimeRegistryService.getStorageConfigByType('Local Storage');
      }

      if (!config) {
        throw new BadRequestException('No default or local storage configured');
      }
    }

    return config;
  }

  async getStreamFromStorage(
    location: string,
    storageConfigId?: number | string,
    options?: StorageStreamOptions,
  ): Promise<Readable> {
    const config = await this.getStorageConfig(storageConfigId);
    const storageService =
      this.storageFactoryService.getStorageServiceByConfig(config);
    return storageService.getStream(location, config, options);
  }

  async getBufferFromStorage(
    location: string,
    storageConfigId?: number | string,
  ): Promise<Buffer> {
    const config = await this.getStorageConfig(storageConfigId);
    const storageService =
      this.storageFactoryService.getStorageServiceByConfig(config);
    return storageService.getBuffer(location, config);
  }
}
