import type {
  ArchitectureDecisionRecord,
  ArchitectureDocResponse,
  DataStrategyTable,
  EventBusVersion,
  ParsedProtoField,
  ParsedProtoMessage,
  SequenceDiagramDoc,
  SequenceDiagramLayer,
} from '../types.ts';

export function parseProtoFile(content: string, relPath: string): ParsedProtoMessage[] {
  const pkgMatch = content.match(/^\s*package\s+([a-zA-Z0-9_.]+)\s*;/m);
  const javaPkgMatch = content.match(/^\s*option\s+java_package\s*=\s*"([^"]+)"\s*;/m);
  const protoPackage = pkgMatch ? pkgMatch[1] : '';
  const javaPackage = javaPkgMatch ? javaPkgMatch[1] : protoPackage;

  const messages: ParsedProtoMessage[] = [];
  const msgRegex = /message\s+([A-Za-z0-9_]+)\s*\{([^}]*)\}/g;
  let match: RegExpExecArray | null;

  while ((match = msgRegex.exec(content)) !== null) {
    const msgName = match[1];
    const body = match[2];
    const fields: ParsedProtoField[] = [];
    const fieldRegex = /^\s*(repeated\s+)?([A-Za-z0-9_.]+)\s+([A-Za-z0-9_]+)\s*=\s*(\d+)\s*;/gm;
    let fieldMatch: RegExpExecArray | null;
    while ((fieldMatch = fieldRegex.exec(body)) !== null) {
      fields.push({
        repeated: Boolean(fieldMatch[1]),
        type: fieldMatch[2],
        name: fieldMatch[3],
        number: Number(fieldMatch[4]),
      });
    }
    messages.push({
      name: msgName,
      fullName: protoPackage ? `${protoPackage}.${msgName}` : msgName,
      javaPackage,
      sourceFile: relPath,
      fields,
    });
  }
  return messages;
}

function parseMarkdownTable(block: string): { headers: string[]; rows: string[][] } | null {
  const lines = block
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l.startsWith('|') && l.endsWith('|'));

  if (lines.length < 3) {
    return null;
  }

  const splitRow = (line: string) =>
    line
      .split('|')
      .slice(1, -1)
      .map((cell) => cell.trim());

  const headers = splitRow(lines[0]);
  const rows: string[][] = [];
  for (let i = 2; i < lines.length; i++) {
    const cells = splitRow(lines[i]);
    if (cells.length >= headers.length) {
      rows.push(cells.slice(0, headers.length));
    }
  }
  return { headers, rows };
}

export function parseSequenceMarkdown(
  content: string,
  filename: string,
  relPath: string
): SequenceDiagramDoc | null {
  const titleMatch = content.match(/^#\s+(.+)$/m);
  const mermaidMatch = content.match(/```mermaid\s*\n([\s\S]*?)```/);
  if (!titleMatch || !mermaidMatch) {
    return null;
  }

  const fullTitle = titleMatch[1].trim();
  const numMatch = fullTitle.match(/^(\d{2})\.\s+(.+)$/);
  const number = numMatch ? numMatch[1] : '00';
  const title = numMatch ? numMatch[2].trim() : fullTitle;

  const afterTitle = content.slice((titleMatch.index ?? 0) + titleMatch[0].length);
  const summarySection = afterTitle.split(/\n#{2,3}\s+/)[0].trim();
  const summary = summarySection.replace(/\s+/g, ' ');

  const layers: SequenceDiagramLayer[] = [];
  const tableSectionMatch = content.match(
    /##\s+Participating Layers & Classes([\s\S]*?)(?:\n##\s+|$)/
  );
  if (tableSectionMatch) {
    const parsedTable = parseMarkdownTable(tableSectionMatch[1]);
    if (parsedTable) {
      for (const cells of parsedTable.rows) {
        if (cells.length >= 3) {
          layers.push({
            layer: cells[0],
            classes: cells[1].replace(/`/g, ''),
            responsibility: cells[2].replace(/`/g, ''),
          });
        }
      }
    }
  }

  return {
    id: filename.replace(/\.md$/, ''),
    number,
    title,
    summary,
    mermaid: mermaidMatch[1].trim(),
    layers,
    sourcePath: relPath,
  };
}

function extractH2Section(content: string, heading: string): string {
  const escaped = heading.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const regex = new RegExp(`^##\\s+${escaped}\\s*\\n([\\s\\S]*?)(?=^##\\s+|(?![\\s\\S]))`, 'm');
  const match = content.match(regex);
  return match ? match[1].trim() : '';
}

export function parseArchitectureMarkdown(
  content: string,
  version: EventBusVersion,
  sourcePath: string
): ArchitectureDocResponse | null {
  const titleMatch = content.match(/^#\s+(.+)$/m);
  if (!titleMatch) {
    return null;
  }

  const title = titleMatch[1].trim();
  const afterTitle = content.slice((titleMatch.index ?? 0) + titleMatch[0].length);
  const introBlock = afterTitle.split(/\n##\s+/)[0];
  const summary = introBlock.split(/\n###\s+/)[0].trim().replace(/\s+/g, ' ');

  let brokerSupportTable: DataStrategyTable | undefined;
  const brokerSubMatch = introBlock.match(/###\s+([^\n]+)\n([\s\S]*?)(?=\n###\s+|(?![\s\S]))/);
  if (brokerSubMatch) {
    const parsedBroker = parseMarkdownTable(brokerSubMatch[2]);
    if (parsedBroker && parsedBroker.rows.length > 0) {
      brokerSupportTable = {
        title: brokerSubMatch[1].trim(),
        headers: parsedBroker.headers,
        rows: parsedBroker.rows,
      };
    }
  }

  const sysArchSection = extractH2Section(content, 'System Architecture');
  const mermaidMatch = sysArchSection.match(/```mermaid\s*\n([\s\S]*?)```/);
  const mermaid = mermaidMatch ? mermaidMatch[1].trim() : '';

  const layers: SequenceDiagramLayer[] = [];
  const layerSubMatch = sysArchSection.match(
    /###\s+Layered Component Responsibilities([\s\S]*?)(?:\n###\s+|$)/
  );
  if (layerSubMatch) {
    const parsed = parseMarkdownTable(layerSubMatch[1]);
    if (parsed) {
      for (const cells of parsed.rows) {
        if (cells.length >= 3) {
          layers.push({
            layer: cells[0].replace(/`/g, ''),
            classes: cells[1].replace(/`/g, ''),
            responsibility: cells[2],
          });
        }
      }
    }
  }

  const dataStrategyTables: DataStrategyTable[] = [];
  const dataSection = extractH2Section(content, 'Data & Reliability Strategy');
  if (dataSection) {
    const subRegex = /^###\s+(.+)$\n([\s\S]*?)(?=^###\s+|(?![\s\S]))/gm;
    let subMatch: RegExpExecArray | null;
    while ((subMatch = subRegex.exec(dataSection)) !== null) {
      const tableTitle = subMatch[1].trim();
      const parsed = parseMarkdownTable(subMatch[2]);
      if (parsed && parsed.rows.length > 0) {
        dataStrategyTables.push({
          title: tableTitle,
          headers: parsed.headers,
          rows: parsed.rows,
        });
      }
    }
  }

  const decisions: ArchitectureDecisionRecord[] = [];
  const adrSection = extractH2Section(content, 'Key Architectural Decisions & Trade-Offs');
  if (adrSection) {
    const adrRegex = /^###\s+(ADR-[A-Za-z0-9-]+):\s*(.+)$\n([\s\S]*?)(?=^###\s+|(?![\s\S]))/gm;
    let adrMatch: RegExpExecArray | null;
    while ((adrMatch = adrRegex.exec(adrSection)) !== null) {
      const id = adrMatch[1].trim();
      const adrTitle = adrMatch[2].trim();
      const body = adrMatch[3];

      const field = (label: string) => {
        const re = new RegExp(`^\\*\\*${label}:\\*\\*\\s*(.+)$`, 'm');
        const m = body.match(re);
        return m ? m[1].trim() : '';
      };

      decisions.push({
        id,
        title: adrTitle,
        category: field('Category') || 'Architecture',
        status: field('Status') || 'Accepted',
        chosenApproach: field('Chosen Approach'),
        why: field('Why'),
        alternativesConsidered: field('Alternatives Considered'),
      });
    }
  }

  return {
    version,
    title,
    summary,
    ...(brokerSupportTable ? { brokerSupportTable } : {}),
    mermaid,
    layers,
    dataStrategyTables,
    decisions,
    sourcePath,
    rawMarkdown: content,
  };
}
