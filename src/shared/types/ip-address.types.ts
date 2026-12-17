export type Ipv6Parts = readonly [
  number,
  number,
  number,
  number,
  number,
  number,
  number,
  number,
];

export interface ParsedIpv4Address {
  version: 4;
  value: number;
  canonical: string;
}

export interface ParsedIpv6Address {
  version: 6;
  parts: Ipv6Parts;
  canonical: string;
}

export type ParsedIpAddress = ParsedIpv4Address | ParsedIpv6Address;

export interface CompiledIpv4Range {
  version: 4;
  net: number;
  mask: number;
}

export interface CompiledIpv6Range {
  version: 6;
  parts: Ipv6Parts;
  bits: number;
}

export type CompiledIpRange = CompiledIpv4Range | CompiledIpv6Range;
