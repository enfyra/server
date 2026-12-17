import './load-env';
import { z } from 'zod';
import { getEnfyraVersion } from './shared/utils/enfyra-version.util';

process.env.ENFYRA_VERSION = getEnfyraVersion();

const NODE_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

const emptyToUndefined = (value: unknown) => (value === '' ? undefined : value);

const EnvSchema = z.object({
  DB_URI: z.string(),
  DB_REPLICA_URIS: z.string().optional(),
  DB_READ_FROM_MASTER: z
    .enum(['true', 'false'])
    .optional()
    .transform((v) => v === 'true'),
  DB_REPLICA_HEALTH_CHECK_INTERVAL: z.coerce
    .number()
    .int()
    .positive()
    .optional(),
  SQL_POOL_MIN: z.coerce.number().int().min(0).optional(),
  SQL_POOL_MAX: z.coerce.number().int().positive().optional(),
  REDIS_URI: z.string(),
  REDIS_HOST: z.string().optional(),
  REDIS_PASSWORD: z.string().optional(),
  REDIS_RUNTIME_CACHE: z
    .enum(['true', 'false'])
    .optional()
    .default('false')
    .transform((v) => v === 'true'),
  REDIS_USER_CACHE_LIMIT_MB: z.coerce.number().min(0).optional().default(30),
  REDIS_USER_CACHE_MAX_VALUE_BYTES: z.coerce
    .number()
    .int()
    .min(0)
    .optional()
    .default(0),
  REDIS_NAMESPACE_KEY_TTL_MS: z.coerce.number().int().positive().optional(),
  REDIS_NAMESPACE_LEASE_TTL_MS: z.coerce.number().int().positive().optional(),
  REDIS_NAMESPACE_RENEW_INTERVAL_MS: z.coerce
    .number()
    .int()
    .positive()
    .optional(),
  ASSET_CACHE_MEMORY_PRESSURE_RATIO: z.coerce
    .number()
    .min(0)
    .optional()
    .default(0.8),
  ASSET_CACHE_MIN_FREE_MEMORY_MB: z.coerce
    .number()
    .min(0)
    .optional()
    .default(256),
  ASSET_CACHE_PRESSURE_CLEAR_INTERVAL_MS: z.coerce
    .number()
    .int()
    .positive()
    .optional()
    .default(5000),
  DEFAULT_TTL: z.coerce.number().int().positive().optional().default(5),
  NODE_NAME: z
    .string()
    .trim()
    .regex(
      NODE_NAME_PATTERN,
      'NODE_NAME must use only letters, numbers, dots, underscores, or hyphens',
    )
    .optional(),
  ENFYRA_VERSION: z.string(),
  PORT: z.coerce.number().int().positive().default(1105),
  SECRET_KEY: z.string().min(1),
  ENFYRA_CLIENT_CONTEXT_SECRET: z.preprocess(
    emptyToUndefined,
    z.string().trim().min(1).optional(),
  ),
  SALT_ROUNDS: z.coerce.number().int().min(1).optional().default(10),
  ACCESS_TOKEN_EXP: z.string().optional().default('15m'),
  REFRESH_TOKEN_NO_REMEMBER_EXP: z.string().optional().default('1d'),
  REFRESH_TOKEN_REMEMBER_EXP: z.string().optional().default('7d'),
  ADMIN_EMAIL: z.string().optional(),
  ADMIN_PASSWORD: z.string().optional(),
  NODE_ENV: z
    .enum(['development', 'production', 'test'])
    .default('development'),
  LOG_LEVEL: z.string().optional().default('info'),
  INSTANCE_ID: z.string().optional(),
  HOSTNAME: z.string().optional(),
  MONGO_FORCE_APP_TRANSACTION: z
    .enum(['0', '1'])
    .optional()
    .transform((v) => v === '1'),
  BOOTSTRAP_VERBOSE: z
    .enum(['0', '1'])
    .optional()
    .transform((v) => v === '1'),
  STARTUP_VERBOSE: z
    .enum(['0', '1'])
    .optional()
    .transform((v) => v === '1'),
  FLOW_WORKER_CONCURRENCY: z.coerce.number().int().positive().optional(),
  FLOW_WORKER_CONCURRENCY_MODE: z
    .enum(['adaptive', 'fixed'])
    .optional()
    .default('adaptive'),
  FLOW_WORKER_CONCURRENCY_MIN: z.coerce.number().int().positive().optional(),
  FLOW_WORKER_CONCURRENCY_MAX: z.coerce.number().int().positive().optional(),
  FLOW_WORKER_TUNE_INTERVAL_MS: z.coerce
    .number()
    .int()
    .positive()
    .optional()
    .default(2000),
  FLOW_WORKER_TUNE_MAX_EVENT_LOOP_LAG_MS: z.coerce
    .number()
    .positive()
    .optional()
    .default(75),
  FLOW_WORKER_TRACE_FILE: z.string().optional(),
  DYNAMIC_CREATE_BATCH_SIZE: z.coerce
    .number()
    .int()
    .positive()
    .optional()
    .default(100),
  DYNAMIC_CREATE_BATCH_WAIT_MS: z.coerce
    .number()
    .int()
    .positive()
    .optional()
    .default(100),
  DYNAMIC_CREATE_BATCH_CONCURRENCY: z.coerce
    .number()
    .int()
    .positive()
    .optional()
    .default(5),
  DYNAMIC_CREATE_BATCH_TRACE_FILE: z.string().optional(),
  ENFYRA_SERVER_WORKERS: z.preprocess(
    emptyToUndefined,
    z.coerce.number().int().positive().optional().default(1),
  ),
  ENFYRA_REUSE_PORT: z.preprocess(
    emptyToUndefined,
    z
      .enum(['0', '1'])
      .optional()
      .default('0')
      .transform((v) => v === '1'),
  ),
  ENFYRA_PREFLIGHT: z.preprocess(
    emptyToUndefined,
    z
      .enum(['0', '1'])
      .optional()
      .default('0')
      .transform((v) => v === '1'),
  ),
  EXECUTOR_LAZY_SPAWN: z.preprocess(
    emptyToUndefined,
    z
      .enum(['true', 'false'])
      .optional()
      .default('true')
      .transform((v) => v === 'true'),
  ),
  EXECUTOR_MIN_WARM_WORKERS: z.preprocess(
    emptyToUndefined,
    z.coerce.number().int().min(0).optional().default(1),
  ),
  EXECUTOR_IDLE_REAP_MS: z.preprocess(
    emptyToUndefined,
    z.coerce.number().int().min(0).optional().default(180_000),
  ),
  EXECUTOR_BURST_CONCURRENCY: z.preprocess(
    emptyToUndefined,
    z.coerce.number().int().positive().optional().default(4),
  ),
  EXECUTOR_PACKAGE_IDLE_REAP_MS: z.preprocess(
    emptyToUndefined,
    z.coerce.number().int().min(0).optional().default(120_000),
  ),
  EXECUTOR_SCRIPT_CACHE_MAX_BYTES: z.preprocess(
    emptyToUndefined,
    z.coerce.number().int().positive().optional(),
  ),
  JEST_WORKER_ID: z.string().optional(),
})
  .superRefine((value, context) => {
    if (value.NODE_ENV !== 'test' && !value.NODE_NAME) {
      context.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['NODE_NAME'],
        message:
          'NODE_NAME is required outside tests and must identify this Enfyra app namespace',
      });
    }
  })
  .transform((value) => ({
    ...value,
    NODE_NAME: value.NODE_NAME ?? 'enfyra-test',
  }));

export type Env = z.infer<typeof EnvSchema>;

const parsed = EnvSchema.safeParse(process.env);
if (!parsed.success) {
  console.error('Invalid environment variables:', parsed.error.format());
  process.exit(1);
}
export const env: Env = parsed.data;
