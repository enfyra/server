import os from 'node:os';
import type sharp from 'sharp';

type SharpModule = typeof import('sharp');
let cachedSharp: SharpModule | null = null;
let sharpConfigured = false;

function getSharp(): SharpModule {
  if (!cachedSharp) {
    const loaded = require('sharp') as SharpModule & { default?: SharpModule };
    cachedSharp = loaded.default ?? loaded;
  }
  if (!sharpConfigured) {
    sharpConfigured = true;
    cachedSharp.cache(false);
    const cpus = os.availableParallelism?.() ?? os.cpus().length ?? 2;
    const workers = Math.max(1, Number(process.env.ENFYRA_SERVER_WORKERS || 1) || 1);
    cachedSharp.concurrency(Math.max(1, Math.min(4, Math.floor(cpus / workers))));
    cachedSharp.simd(true);
  }
  return cachedSharp;
}

export class ImageProcessorHelper {
  static createProcessor(
    input: Buffer | string,
    options?: {
      failOnError?: boolean;
      density?: number;
      limitInputPixels?: number;
    },
  ): sharp.Sharp {
    const sharpFn = getSharp();
    return sharpFn(input, {
      failOnError: options?.failOnError ?? false,
      density: options?.density ?? 72,
      limitInputPixels: options?.limitInputPixels ?? 268402689,
    })
      .rotate()
      .withMetadata();
  }
  static createStreamProcessor(options?: {
    failOnError?: boolean;
    density?: number;
    limitInputPixels?: number;
  }): sharp.Sharp {
    const sharpFn = getSharp();
    return sharpFn({
      failOnError: options?.failOnError ?? false,
      density: options?.density ?? 72,
      limitInputPixels: options?.limitInputPixels ?? 268402689,
    })
      .rotate()
      .withMetadata();
  }
  static applyResize(
    processor: sharp.Sharp,
    width?: number,
    height?: number,
    fit?: string,
    gravity?: string,
  ): sharp.Sharp {
    if (!width && !height) return processor;
    const fitMap: {
      [key: string]: 'cover' | 'contain' | 'fill' | 'inside' | 'outside';
    } = {
      cover: 'cover',
      contain: 'contain',
      fill: 'fill',
      inside: 'inside',
      outside: 'outside',
    };
    const gravityMap: { [key: string]: sharp.Gravity } = {
      center: 'center',
      north: 'north',
      south: 'south',
      east: 'east',
      west: 'west',
      northeast: 'northeast',
      northwest: 'northwest',
      southeast: 'southeast',
      southwest: 'southwest',
      face: 'attention',
      faces: 'attention',
      auto: 'attention',
    };
    const resizeOptions: sharp.ResizeOptions = {
      fit: fitMap[fit?.toLowerCase() || ''] || 'inside',
      withoutEnlargement: true,
      fastShrinkOnLoad: true,
    };
    if (gravity && gravityMap[gravity.toLowerCase()]) {
      resizeOptions.position = gravityMap[gravity.toLowerCase()];
    }
    return processor.resize(width, height, resizeOptions);
  }
  static setImageFormat(
    processor: sharp.Sharp,
    format: string,
    quality = 80,
  ): sharp.Sharp {
    switch (format) {
      case 'jpeg':
      case 'jpg':
        return processor.jpeg({
          quality,
          progressive: false,
          mozjpeg: true,
        });
      case 'png':
        return processor.png({ quality, compressionLevel: 6, progressive: false });
      case 'webp':
        return processor.webp({ quality, effort: 1 });
      case 'avif':
        if (quality === undefined) {
          return processor.avif({ effort: 1 });
        }
        return processor.avif({ quality, effort: 1 });
      case 'gif':
        return processor.gif();
      default:
        return processor;
    }
  }
  static validateImageParams(
    width?: number,
    height?: number,
    quality?: number,
  ): { valid: boolean; error?: string } {
    if (
      width !== undefined &&
      (!Number.isFinite(width) || width < 1 || width > 4000)
    )
      return { valid: false, error: 'Width 1-4000' };
    if (
      height !== undefined &&
      (!Number.isFinite(height) || height < 1 || height > 4000)
    )
      return { valid: false, error: 'Height 1-4000' };
    if (
      quality !== undefined &&
      (!Number.isFinite(quality) || quality < 1 || quality > 100)
    )
      return { valid: false, error: 'Quality 1-100' };
    return { valid: true };
  }
  static validateFormat(format: string): { valid: boolean; error?: string } {
    const supportedFormats = ['jpeg', 'jpg', 'png', 'webp', 'avif', 'gif'];
    if (!supportedFormats.includes(format.toLowerCase())) {
      return {
        valid: false,
        error: `Unsupported format: ${supportedFormats.join(', ')}`,
      };
    }
    return { valid: true };
  }
  static applyTransformations(
    processor: sharp.Sharp,
    rotate?: number,
    flip?: string,
    blur?: number,
    sharpen?: number,
  ): sharp.Sharp {
    if (rotate !== undefined && rotate !== 0) {
      processor = processor.rotate(rotate);
    }
    if (flip) {
      const flipLower = flip.toLowerCase();
      if (flipLower === 'horizontal' || flipLower === 'h') {
        processor = processor.flop();
      } else if (flipLower === 'vertical' || flipLower === 'v') {
        processor = processor.flip();
      }
    }
    if (blur !== undefined && blur > 0) {
      processor = processor.blur(blur);
    }
    if (sharpen !== undefined && sharpen > 0) {
      processor = processor.sharpen(sharpen);
    }
    return processor;
  }
  static applyEffects(
    processor: sharp.Sharp,
    brightness?: number,
    contrast?: number,
    saturation?: number,
    grayscale?: boolean,
  ): sharp.Sharp {
    const modulateOptions: { brightness?: number; saturation?: number } = {};
    if (brightness !== undefined) {
      modulateOptions.brightness = brightness / 100 + 1;
    }
    if (saturation !== undefined) {
      modulateOptions.saturation = saturation / 100 + 1;
    }
    if (Object.keys(modulateOptions).length > 0) {
      processor = processor.modulate(modulateOptions);
    }
    if (contrast !== undefined && contrast !== 0) {
      const factor = (259 * (contrast + 255)) / (255 * (259 - contrast));
      processor = processor.linear(factor, 128 * (1 - factor));
    }
    if (grayscale === true) {
      processor = processor.greyscale();
    }
    return processor;
  }
  static validateTransformParams(
    rotate?: number,
    flip?: string,
    blur?: number,
    sharpen?: number,
    brightness?: number,
    contrast?: number,
    saturation?: number,
  ): { valid: boolean; error?: string } {
    if (
      rotate !== undefined &&
      (!Number.isFinite(rotate) || rotate < -360 || rotate > 360)
    )
      return { valid: false, error: 'Rotate -360 to 360' };
    if (
      flip &&
      !['horizontal', 'vertical', 'h', 'v'].includes(flip.toLowerCase())
    )
      return { valid: false, error: 'Flip: horizontal, vertical, h, v' };
    if (
      blur !== undefined &&
      (!Number.isFinite(blur) || blur < 0 || blur > 100)
    )
      return { valid: false, error: 'Blur 0-100' };
    if (
      sharpen !== undefined &&
      (!Number.isFinite(sharpen) || sharpen < 0 || sharpen > 100)
    )
      return { valid: false, error: 'Sharpen 0-100' };
    if (
      brightness !== undefined &&
      (!Number.isFinite(brightness) || brightness < -100 || brightness > 100)
    )
      return { valid: false, error: 'Brightness -100 to 100' };
    if (
      contrast !== undefined &&
      (!Number.isFinite(contrast) || contrast < -100 || contrast > 100)
    )
      return { valid: false, error: 'Contrast -100 to 100' };
    if (
      saturation !== undefined &&
      (!Number.isFinite(saturation) || saturation < -100 || saturation > 100)
    )
      return { valid: false, error: 'Saturation -100 to 100' };
    return { valid: true };
  }
  static validateFit(fit?: string): { valid: boolean; error?: string } {
    if (
      fit &&
      !['cover', 'contain', 'fill', 'inside', 'outside'].includes(
        fit.toLowerCase(),
      )
    )
      return {
        valid: false,
        error: 'Fit: cover, contain, fill, inside, outside',
      };
    return { valid: true };
  }
  static validateGravity(gravity?: string): { valid: boolean; error?: string } {
    const validGravities = [
      'center',
      'north',
      'south',
      'east',
      'west',
      'northeast',
      'northwest',
      'southeast',
      'southwest',
      'face',
      'faces',
      'auto',
    ];
    if (gravity && !validGravities.includes(gravity.toLowerCase()))
      return { valid: false, error: `Gravity: ${validGravities.join(', ')}` };
    return { valid: true };
  }
  static configureSharp(): void {
    const sharpFn = getSharp();
    sharpFn.cache(false);
    sharpFn.concurrency(8);
    sharpFn.simd(true);
  }
}
