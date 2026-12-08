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

export type ActiveView = 'overview' | 'customizer' | 'wire' | 'yaml';
export type BrokerType = 'NATS' | 'KAFKA' | 'CONSOLE';
export type ContentModeType = 'BINARY' | 'STRUCTURED';
export type SerializerChoice = 'PROTOBUF' | 'JSON';
