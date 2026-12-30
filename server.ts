import express from 'express';
import fs from 'node:fs/promises';
import path from 'node:path';
import { createServer as createViteServer } from 'vite';
import {
  parseArchitectureMarkdown,
  parseProtoFile,
  parseSequenceMarkdown,
} from './src/lib/docParsers.ts';
import type {
  EventBusVersion,
  ModuleSummary,
  ParsedProtoMessage,
  SequenceDiagramDoc,
  WorkspaceFileItem,
} from './src/types.ts';

const PORT = 3000;
const WORKSPACE_ROOT = process.cwd();
const ALLOWED_MODULES = [
  'cvp-eventbus-v2',
  'proto',
  'cvp-proto',
  'cvp-eventbus',
  'cvp-common',
  'cvp-security',
  'app-construct',
] as const;
const ALLOWED_EXTENSIONS = new Set(['.java', '.proto', '.xml', '.yaml', '.yml', '.imports', '.md']);

function resolveVersion(raw: unknown): EventBusVersion {
  return raw === 'v1' ? 'v1' : 'v2';
}

function moduleForVersion(version: EventBusVersion): string {
  return version === 'v1' ? 'cvp-eventbus' : 'cvp-eventbus-v2';
}

async function collectFiles(dir: string, moduleName: string, acc: WorkspaceFileItem[]): Promise<void> {
  let entries;
  try {
    entries = await fs.readdir(dir, { withFileTypes: true });
  } catch {
    return;
  }

  for (const entry of entries) {
    if (entry.name === 'target' || entry.name === 'node_modules' || entry.name.startsWith('.')) {
      continue;
    }
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      await collectFiles(fullPath, moduleName, acc);
    } else if (entry.isFile()) {
      const ext = path.extname(entry.name);
      if (!ALLOWED_EXTENSIONS.has(ext)) {
        continue;
      }
      const relPath = path.relative(WORKSPACE_ROOT, fullPath).split(path.sep).join('/');
      const stat = await fs.stat(fullPath);
      let category: WorkspaceFileItem['category'] = 'config';
      if (ext === '.proto') {
        category = 'proto';
      } else if (ext === '.java') {
        category = relPath.includes('/src/test/') ? 'java-test' : 'java-main';
      }
      acc.push({
        path: relPath,
        module: moduleName,
        name: entry.name,
        category,
        sizeBytes: stat.size,
      });
    }
  }
}

function isAllowedReadPath(requestedPath: string): string | null {
  if (!requestedPath || requestedPath.includes('\0') || requestedPath.includes('..')) {
    return null;
  }
  const normalized = requestedPath.replace(/^\/+/, '');
  const resolved = path.resolve(WORKSPACE_ROOT, normalized);
  if (!resolved.startsWith(WORKSPACE_ROOT + path.sep)) {
    return null;
  }
  const ext = path.extname(resolved);
  if (!ALLOWED_EXTENSIONS.has(ext)) {
    return null;
  }
  if (normalized === 'pom.xml') {
    return resolved;
  }
  const topSegment = normalized.split('/')[0];
  if (!(ALLOWED_MODULES as readonly string[]).includes(topSegment)) {
    return null;
  }
  return resolved;
}

async function startServer(): Promise<void> {
  const app = express();

  app.get('/api/health', (_req, res) => {
    res.json({ status: 'ok' });
  });

  app.get('/api/workspace/summary', async (_req, res) => {
    try {
      const files: WorkspaceFileItem[] = [];
      const rootPomPath = path.join(WORKSPACE_ROOT, 'pom.xml');
      try {
        const rootStat = await fs.stat(rootPomPath);
        files.push({
          path: 'pom.xml',
          module: 'root',
          name: 'pom.xml',
          category: 'config',
          sizeBytes: rootStat.size,
        });
      } catch {
        // Ignore if missing
      }

      const modules: ModuleSummary[] = [];
      for (const mod of ALLOWED_MODULES) {
        const modFiles: WorkspaceFileItem[] = [];
        await collectFiles(path.join(WORKSPACE_ROOT, mod), mod, modFiles);
        files.push(...modFiles);
        modules.push({
          name: mod,
          mainJavaCount: modFiles.filter((f) => f.category === 'java-main').length,
          testJavaCount: modFiles.filter((f) => f.category === 'java-test').length,
          protoCount: modFiles.filter((f) => f.category === 'proto').length,
          configCount: modFiles.filter((f) => f.category === 'config').length,
        });
      }

      const protoMessages: ParsedProtoMessage[] = [];
      for (const protoFile of files.filter((f) => f.category === 'proto')) {
        const raw = await fs.readFile(path.join(WORKSPACE_ROOT, protoFile.path), 'utf-8');
        protoMessages.push(...parseProtoFile(raw, protoFile.path));
      }

      files.sort((a, b) => a.path.localeCompare(b.path));
      res.json({
        modules,
        protoMessages,
        files,
      });
    } catch (err) {
      res.status(500).json({ error: err instanceof Error ? err.message : 'Failed to inspect workspace' });
    }
  });

  app.get('/api/workspace/file', async (req, res) => {
    const requestedPath = typeof req.query.path === 'string' ? req.query.path : '';
    const resolved = isAllowedReadPath(requestedPath);
    if (!resolved) {
      res.status(400).json({ error: 'Invalid or disallowed file path' });
      return;
    }
    try {
      const content = await fs.readFile(resolved, 'utf-8');
      res.json({ path: requestedPath, content });
    } catch {
      res.status(404).json({ error: 'File not found' });
    }
  });

  app.get('/api/workspace/diagrams', async (req, res) => {
    const version = resolveVersion(req.query.version);
    const mod = moduleForVersion(version);
    const docsDir = path.join(WORKSPACE_ROOT, mod, 'docs', 'sequence-flows');
    try {
      const entries = await fs.readdir(docsDir, { withFileTypes: true });
      const mdFiles = entries
        .filter((e) => e.isFile() && /^\d{2}-.*\.md$/.test(e.name))
        .map((e) => e.name)
        .sort();

      const diagrams: SequenceDiagramDoc[] = [];
      for (const file of mdFiles) {
        const fullPath = path.join(docsDir, file);
        const relPath = `${mod}/docs/sequence-flows/${file}`;
        const raw = await fs.readFile(fullPath, 'utf-8');
        const parsed = parseSequenceMarkdown(raw, file, relPath);
        if (parsed) {
          diagrams.push(parsed);
        }
      }

      res.json({ version, diagrams });
    } catch (err) {
      res.status(500).json({ error: err instanceof Error ? err.message : 'Failed to load sequence diagrams' });
    }
  });

  app.get('/api/workspace/architecture', async (req, res) => {
    const version = resolveVersion(req.query.version);
    const mod = moduleForVersion(version);
    const relPath = `${mod}/docs/ARCHITECTURE_AND_DECISIONS.md`;
    const fullPath = path.join(WORKSPACE_ROOT, relPath);
    try {
      const raw = await fs.readFile(fullPath, 'utf-8');
      const parsed = parseArchitectureMarkdown(raw, version, relPath);
      if (!parsed) {
        res.status(500).json({ error: `Unable to parse architecture doc at ${relPath}` });
        return;
      }
      res.json(parsed);
    } catch {
      res.status(404).json({ error: `Architecture documentation not found for ${version}` });
    }
  });

  app.get('/api/workspace/guide', async (_req, res) => {
    const relPath = 'cvp-eventbus-v2/docs/INTEGRATION_GUIDE.md';
    const fullPath = path.join(WORKSPACE_ROOT, relPath);
    try {
      const rawMarkdown = await fs.readFile(fullPath, 'utf-8');
      res.json({ sourcePath: relPath, rawMarkdown });
    } catch {
      res.status(404).json({ error: `Integration guide not found at ${relPath}` });
    }
  });

  app.get('/api/workspace/comparison', async (_req, res) => {
    const relPath = 'cvp-eventbus-v2/docs/V1_VS_V2_COMPARISON.md';
    const fullPath = path.join(WORKSPACE_ROOT, relPath);
    try {
      const rawMarkdown = await fs.readFile(fullPath, 'utf-8');
      res.json({ sourcePath: relPath, rawMarkdown });
    } catch {
      res.status(404).json({ error: `Comparison report not found at ${relPath}` });
    }
  });

  if (process.env.NODE_ENV === 'production') {
    const distDir = path.join(WORKSPACE_ROOT, 'dist');
    app.use(express.static(distDir));
    app.get('/{*splat}', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  } else {
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`CVP EventBus Explorer listening on http://0.0.0.0:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
