export type EventBusVersion = 'v2' | 'v1';

export interface WorkspaceFileItem {
  path: string;
  module: string;
  name: string;
  category: 'proto' | 'java-main' | 'java-test' | 'config';
  sizeBytes: number;
}

export interface ParsedProtoField {
  repeated: boolean;
  type: string;
  name: string;
  number: number;
}

export interface ParsedProtoMessage {
  name: string;
  fullName: string;
  javaPackage: string;
  sourceFile: string;
  fields: ParsedProtoField[];
}

export interface ModuleSummary {
  name: string;
  mainJavaCount: number;
  testJavaCount: number;
  protoCount: number;
  configCount: number;
}

export interface WorkspaceSummaryResponse {
  modules: ModuleSummary[];
  protoMessages: ParsedProtoMessage[];
  files: WorkspaceFileItem[];
}

export interface SequenceDiagramLayer {
  layer: string;
  classes: string;
  responsibility: string;
}

export interface SequenceDiagramDoc {
  id: string;
  number: string;
  title: string;
  summary: string;
  mermaid: string;
  layers: SequenceDiagramLayer[];
  sourcePath: string;
}

export interface DataStrategyTable {
  title: string;
  headers: string[];
  rows: string[][];
}

export interface ArchitectureDecisionRecord {
  id: string;
  title: string;
  category: string;
  status: string;
  chosenApproach: string;
  why: string;
  alternativesConsidered: string;
}

export interface ArchitectureDocResponse {
  version: EventBusVersion;
  title: string;
  summary: string;
  brokerSupportTable?: DataStrategyTable;
  mermaid: string;
  layers: SequenceDiagramLayer[];
  dataStrategyTables: DataStrategyTable[];
  decisions: ArchitectureDecisionRecord[];
  sourcePath: string;
  rawMarkdown: string;
}

export interface IntegrationGuideDocResponse {
  sourcePath: string;
  rawMarkdown: string;
}

export type ComparisonDocResponse = IntegrationGuideDocResponse;

export type ActiveView =
  | 'guide'
  | 'comparison'
  | 'overview'
  | 'architecture'
  | 'sequences'
  | 'customizer'
  | 'wire'
  | 'yaml';

export type BrokerType = 'NATS' | 'KAFKA' | 'RABBITMQ';
export type CvpContentModeType = 'BINARY' | 'STRUCTURED';
export type ContentModeType = CvpContentModeType;
export type SerializerChoice = 'PROTOBUF' | 'JSON';
export type WireModeChoice = 'BINARY' | 'STRUCTURED' | 'RAW';
export type IdempotencyStoreChoice = 'IN_MEMORY' | 'NATS_KV' | 'REDIS';
