import express from 'express';
import fs from 'node:fs/promises';
import path from 'node:path';
import { createServer as createViteServer } from 'vite';

const PORT = 3000;
const WORKSPACE_ROOT = process.cwd();
const ALLOWED_MODULES = ['cvp-proto', 'cvp-eventbus', 'cvp-common', 'cvp-security', 'application'] as const;
const ALLOWED_EXTENSIONS = new Set(['.java', '.proto', '.xml', '.yaml', '.yml', '.imports']);

interface WorkspaceFileItem {
  path: string;
  module: string;
  name: string;
  category: 'proto' | 'java-main' | 'java-test' | 'config';
  sizeBytes: number;
}

interface ParsedProtoField {
  repeated: boolean;
  type: string;
  name: string;
  number: number;
}

interface ParsedProtoMessage {
  name: string;
  fullName: string;
  javaPackage: string;
  sourceFile: string;
  fields: ParsedProtoField[];
}

interface ModuleSummary {
  name: string;
  mainJavaCount: number;
  testJavaCount: number;
  protoCount: number;
  configCount: number;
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

function parseProtoFile(content: string, relPath: string): ParsedProtoMessage[] {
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
