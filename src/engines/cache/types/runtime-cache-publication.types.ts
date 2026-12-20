export interface RuntimeCachePublicationScope {
  active: boolean;
  token?: string;
  snapshots: Map<string, Buffer>;
  normalizedSnapshots?: Map<string, unknown>;
  auxiliary: Map<string, Buffer>;
  deletedAuxiliary: Set<string>;
  committed?: boolean;
}

export interface RuntimeCacheCommittedReadScope {
  active: boolean;
  snapshots: Map<string, Buffer>;
  revisions?: Map<string, string>;
  partialSnapshots?: boolean;
  generation?: string | null;
}
