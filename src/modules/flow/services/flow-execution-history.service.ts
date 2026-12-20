import { Logger } from '../../../shared/logger';
import type { QueryBuilderService } from '@enfyra/kernel';
import {
  getErrorMessage,
} from '../../../shared/utils/error.util';
import type { FlowDefinition } from '../../../shared/types/flow.types';
import type {
  FlowExecutionHistoryId,
  FlowProgressSnapshot,
} from '../types/flow-execution-history.types';

const PROGRESS_UPDATE_MIN_INTERVAL_MS = 250;

type ProgressState = {
  lastFlushedAt: number;
  timer?: ReturnType<typeof setTimeout> | undefined;
  pending?: { flow: FlowDefinition; progress: FlowProgressSnapshot } | undefined;
  inFlight: Promise<void>;
  finalized: boolean;
};

export class FlowExecutionHistoryService {
  private readonly logger = new Logger(FlowExecutionHistoryService.name);
  private readonly queryBuilderService: QueryBuilderService;
  private readonly progressStates = new Map<string, ProgressState>();

  constructor(deps: { queryBuilderService: QueryBuilderService }) {
    this.queryBuilderService = deps.queryBuilderService;
  }

  async start(
    flow: FlowDefinition,
    payload: any,
    triggeredBy: any,
    startTime: number,
  ): Promise<FlowExecutionHistoryId> {
    try {
      const result = await (this.queryBuilderService as any).insert(
        'enfyra_flow_execution',
        {
          flow: flow.id,
          status: 'running',
          triggeredBy: triggeredBy?.id || null,
          payload: payload || {},
          completedSteps: [],
          currentStep: null,
          error: null,
          startedAt: new Date(startTime),
          completedAt: null,
          duration: null,
        },
      );
      return this.getExecutionHistoryId(result);
    } catch (error: any) {
      this.logger.error(
        `Flow execution history start failed for ${flow.name}: ${getErrorMessage(error)}`,
      );
      return null;
    }
  }

  async finalize(
    flow: FlowDefinition,
    payload: any,
    triggeredBy: any,
    executionHistoryId: FlowExecutionHistoryId,
    finalState: Record<string, any>,
  ): Promise<void> {
    if (executionHistoryId != null) {
      const key = String(executionHistoryId);
      const state = this.progressStates.get(key);
      if (state) {
        state.finalized = true;
        state.pending = undefined;
        if (state.timer) {
          clearTimeout(state.timer);
          state.timer = undefined;
        }
        await state.inFlight.catch(() => {});
        this.progressStates.delete(key);
      }
    }
    try {
      if (executionHistoryId != null) {
        await (this.queryBuilderService as any).update(
          'enfyra_flow_execution',
          executionHistoryId,
          finalState,
        );
        return;
      }

      await (this.queryBuilderService as any).insert('enfyra_flow_execution', {
        flow: flow.id,
        status: finalState.status,
        triggeredBy: triggeredBy?.id || null,
        payload: payload || {},
        ...finalState,
      });
    } catch (error: any) {
      this.logger.error(
        `Flow execution history finalize failed for ${flow.name}: ${getErrorMessage(error)}`,
      );
    }
  }

  async updateProgress(
    flow: FlowDefinition,
    executionHistoryId: FlowExecutionHistoryId,
    progress: FlowProgressSnapshot,
  ): Promise<void> {
    if (executionHistoryId == null) return;
    const key = String(executionHistoryId);
    let state = this.progressStates.get(key);
    if (!state) {
      state = {
        lastFlushedAt: 0,
        inFlight: Promise.resolve(),
        finalized: false,
      };
      this.progressStates.set(key, state);
    }
    if (state.finalized) return;

    state.pending = { flow, progress };
    const elapsed = Date.now() - state.lastFlushedAt;
    if (elapsed >= PROGRESS_UPDATE_MIN_INTERVAL_MS && !state.timer) {
      await this.flushProgress(key, executionHistoryId, state);
      return;
    }
    if (!state.timer) {
      const waitMs = Math.max(10, PROGRESS_UPDATE_MIN_INTERVAL_MS - elapsed);
      state.timer = setTimeout(() => {
        state!.timer = undefined;
        void this.flushProgress(key, executionHistoryId, state!);
      }, waitMs);
      state.timer.unref?.();
    }
  }

  private flushProgress(
    key: string,
    executionHistoryId: FlowExecutionHistoryId,
    state: ProgressState,
  ): Promise<void> {
    if (state.finalized || !state.pending) return state.inFlight;
    const { flow, progress } = state.pending;
    state.pending = undefined;
    state.lastFlushedAt = Date.now();
    state.inFlight = state.inFlight
      .then(async () => {
        if (state.finalized) return;
        await (this.queryBuilderService as any).update(
          'enfyra_flow_execution',
          executionHistoryId,
          {
            status: 'running',
            completedSteps: progress.completedSteps || [],
            currentStep: progress.currentStep || null,
          },
        );
      })
      .catch((error: any) => {
        this.logger.warn(
          `Flow execution progress update failed for ${flow.name}: ${getErrorMessage(error)}`,
        );
      })
      .finally(() => {
        if (!state.finalized && state.pending && !state.timer) {
          this.progressStates.get(key);
          const waitMs = Math.max(
            10,
            PROGRESS_UPDATE_MIN_INTERVAL_MS - (Date.now() - state.lastFlushedAt),
          );
          state.timer = setTimeout(() => {
            state.timer = undefined;
            void this.flushProgress(key, executionHistoryId, state);
          }, waitMs);
          state.timer.unref?.();
        }
      });
    return state.inFlight;
  }

  private getExecutionHistoryId(result: any): number | string | null {
    const data = result?.data;
    const record = Array.isArray(data) ? data[0] : data || result;
    return record?.id ?? record?._id ?? null;
  }
}
