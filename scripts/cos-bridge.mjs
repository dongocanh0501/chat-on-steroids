#!/usr/bin/env node
import http from 'node:http';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { parseArgs } from 'node:util';

const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const fail = code => { throw new Error(code); };
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const sessionPattern = /^[0-9a-z-]{8,64}$/;
const MAX_BYTES = 2 * 1024 * 1024;

function object(value, keys) {
  if (!value || typeof value !== 'object' || Array.isArray(value) || Object.keys(value).some(key => !keys.includes(key))) fail('invalid_request');
  return value;
}

function text(value, max) {
  if (typeof value !== 'string' || !value.trim() || value.length > max) fail('invalid_text');
  return value;
}

function address(value, pattern) {
  if (typeof value !== 'string' || !pattern.test(value)) fail('invalid_id');
  return value;
}

function integer(value, fallback, min, max) {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value < min || value > max) fail('invalid_number');
  return value;
}

async function readJson(file, max = MAX_BYTES) {
  const handle = await fs.open(file, 'r');
  try {
    const buffer = Buffer.alloc(max + 1);
    const { bytesRead } = await handle.read(buffer, 0, buffer.length, 0);
    if (bytesRead > max) fail('file_too_large');
    return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(buffer.subarray(0, bytesRead)));
  } finally { await handle.close(); }
}

async function readStdin(max = MAX_BYTES) {
  const chunks = [];
  let total = 0;
  for await (const chunk of process.stdin) {
    total += chunk.length;
    if (total > max) fail('file_too_large');
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  return raw ? JSON.parse(raw) : {};
}

function userData() {
  if (process.platform === 'win32') {
    if (!process.env.APPDATA) fail('data_dir_required');
    return path.join(process.env.APPDATA, 'chat-on-steroids');
  }
  return path.join(process.platform === 'darwin' ? path.join(os.homedir(), 'Library/Application Support') : process.env.XDG_CONFIG_HOME || path.join(os.homedir(), '.config'), 'chat-on-steroids');
}

async function credentials(directory) {
  try {
    const endpoint = await readJson(path.join(directory, 'control-api/endpoint.json'), 4096);
    if (endpoint.protocol !== 1 || !Number.isInteger(endpoint.port) || endpoint.port < 1 || endpoint.port > 65535) fail('unsupported_endpoint');
    const token = (await fs.readFile(path.join(directory, 'control-api/token'), 'utf8')).trim();
    if (!/^[A-Za-z0-9_-]{1,256}$/.test(token)) fail('invalid_token');
    return { port: endpoint.port, token };
  } catch (error) {
    if (error.code === 'ENOENT') fail('control_api_disabled: enable Local control API in CoS Settings > General > For developers');
    throw error;
  }
}

function request(connection, route, body) {
  return new Promise((resolve, reject) => {
    const encoded = body === undefined ? null : JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1',
      port: connection.port,
      path: route,
      method: encoded === null ? 'GET' : 'POST',
      headers: {
        authorization: 'Bearer ' + connection.token,
        ...(encoded === null ? {} : { 'content-type': 'application/json', 'content-length': Buffer.byteLength(encoded) })
      }
    }, res => {
      let size = 0;
      const chunks = [];
      res.on('data', chunk => {
        size += chunk.length;
        if (size > MAX_BYTES) req.destroy(new Error('response_too_large'));
        else chunks.push(chunk);
      });
      res.on('error', () => reject(new Error('connection_lost')));
      res.on('end', () => {
        try {
          const value = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          if (res.statusCode < 200 || res.statusCode >= 300) {
            reject(new Error(typeof value.error === 'string' && /^[a-z_]{1,80}$/.test(value.error) ? value.error : 'http_' + res.statusCode));
          } else resolve(value);
        } catch { reject(new Error('invalid_response')); }
      });
    });
    const timer = setTimeout(() => req.destroy(new Error('request_timeout')), 25_000);
    req.on('close', () => clearTimeout(timer));
    req.on('error', error => reject(new Error(error.message === 'response_too_large' || error.message === 'request_timeout' ? error.message : 'connection_lost')));
    req.end(encoded);
  });
}

function streamUpdates(connection, sessionId, from, durationMs, limit) {
  return new Promise((resolve, reject) => {
    const query = new URLSearchParams({ from: String(from) });
    const req = http.request({
      hostname: '127.0.0.1',
      port: connection.port,
      path: `/v1/sessions/${sessionId}/events/stream?${query.toString()}`,
      method: 'GET',
      headers: { authorization: 'Bearer ' + connection.token }
    }, res => {
      if (res.statusCode < 200 || res.statusCode >= 300) {
        const chunks = [];
        res.on('data', c => chunks.push(c));
        res.on('end', () => {
          try {
            const val = JSON.parse(Buffer.concat(chunks).toString('utf8'));
            reject(new Error(typeof val.error === 'string' ? val.error : 'http_' + res.statusCode));
          } catch { reject(new Error('http_' + res.statusCode)); }
        });
        return;
      }
      let buffer = '';
      let emitted = 0;
      let nextFrom = from;
      let settled = false;
      const done = reason => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (reason) emit({ end: reason, nextFrom });
        req.destroy();
        resolve();
      };
      const timer = setTimeout(() => done('duration'), durationMs);
      res.on('data', chunk => {
        buffer += chunk.toString('utf8');
        let idx;
        while ((idx = buffer.indexOf('\n\n')) >= 0) {
          const block = buffer.slice(0, idx);
          buffer = buffer.slice(idx + 2);
          let evName = '';
          const dataLines = [];
          for (const line of block.split('\n')) {
            if (line.startsWith('event:')) evName = line.slice(6).trim();
            else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
          }
          if (!dataLines.length) continue;
          try {
            const parsed = JSON.parse(dataLines.join('\n'));
            if (evName === 'end') {
              done('stream_end');
              return;
            }
            const seq = Number.isInteger(parsed?.seq) ? parsed.seq : nextFrom;
            nextFrom = Math.max(nextFrom, seq + 1);
            emit({ event: parsed, nextFrom });
            emitted += 1;
            if (emitted >= limit) {
              done('limit');
              return;
            }
          } catch { /* ignore malformed frame */ }
        }
      });
      res.on('end', () => done('stream_end'));
      res.on('error', () => { if (!settled) reject(new Error('connection_lost')); });
    });
    req.on('error', error => reject(new Error(error.message || 'connection_lost')));
    req.end();
  });
}

function sendBody(value) {
  object(value, ['id', 'sessionId', 'projectId', 'interrupt', 'text', 'model', 'reasoningEffort']);
  const body = { id: address(value.id, uuid) };
  if (value.sessionId !== undefined) body.sessionId = address(value.sessionId, sessionPattern);
  if (value.projectId !== undefined) body.projectId = address(value.projectId, uuid);
  if (body.sessionId && body.projectId) fail('project_requires_new_chat');
  if (value.interrupt !== undefined) {
    if (typeof value.interrupt !== 'boolean') fail('invalid_interrupt');
    body.interrupt = value.interrupt;
  }
  if ((value.model === undefined) !== (value.reasoningEffort === undefined)) fail('invalid_model_pair');
  if (value.model !== undefined) {
    body.model = text(value.model, 80);
    body.reasoningEffort = text(value.reasoningEffort, 20);
  }
  body.text = text(value.text, 64_000);
  return body;
}

async function resolveDefaultInstant(conn) {
  try {
    const catalog = await request(conn, '/v1/models');
    if (catalog?.state !== 'ready' || !Array.isArray(catalog.models)) return null;
    const instant = catalog.models.find(m => typeof m?.id === 'string' && Array.isArray(m?.efforts) && m.efforts.includes('none'));
    return instant ? { model: instant.id, reasoningEffort: 'none' } : null;
  } catch {
    return null;
  }
}

function workerRequest(value, command) {
  const fields = { delegate: ['context', 'workers', 'projectId'], message: ['messages'], ack: ['messageIds'], agents: [], reports: [] };
  object(value, ['ownerId', 'runId', ...fields[command]]);
  const ownerId = address(value.ownerId, uuid);
  const { ownerId: _owner, ...body } = value;
  if (body.runId !== undefined) address(body.runId, uuid);
  if (command === 'delegate') {
    if (body.context !== undefined) text(body.context, 4000);
    if (body.projectId !== undefined) address(body.projectId, uuid);
    if (!Array.isArray(body.workers) || body.workers.length < 1 || body.workers.length > 8) fail('invalid_workers');
    for (const worker of body.workers) {
      object(worker, ['label', 'task']);
      if (worker.label !== undefined) text(worker.label, 60);
      text(worker.task, 4000);
    }
  } else if (command === 'message') {
    if (!Array.isArray(body.messages) || body.messages.length < 1 || body.messages.length > 16) fail('invalid_messages');
    for (const msg of body.messages) {
      object(msg, ['to', 'text', 'label']);
      address(msg.to, /^worker-[1-9][0-9]{0,5}$/);
      text(msg.text, 4000);
      if (msg.label !== undefined) text(msg.label, 60);
    }
  } else if (command === 'ack') {
    if (!Array.isArray(body.messageIds) || body.messageIds.length < 1 || body.messageIds.length > 128) fail('invalid_message_ids');
    for (const id of body.messageIds) address(id, /^[A-Za-z0-9_-]{1,100}$/);
  }
  return { ownerId, body };
}

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      'request-file': { type: 'string' },
      'data-dir': { type: 'string' }
    }
  });
  const command = positionals[0];
  if (!command) fail('command_required');
  const directory = values['data-dir'] ? path.resolve(values['data-dir']) : userData();
  const conn = await credentials(directory);

  if (command === 'health') {
    emit(await request(conn, '/v1/health'));
    return;
  }
  if (command === 'status') {
    emit(await request(conn, '/v1/status'));
    return;
  }
  if (command === 'models') {
    emit(await request(conn, '/v1/models'));
    return;
  }

  const payload = values['request-file'] ? await readJson(values['request-file']) : await readStdin();

  if (command === 'sessions') {
    object(payload, ['limit', 'cursor']);
    const query = new URLSearchParams();
    if (payload.limit !== undefined) query.set('limit', String(integer(payload.limit, 20, 1, 50)));
    if (payload.cursor !== undefined) query.set('cursor', text(payload.cursor, 100));
    const qs = query.toString();
    emit(await request(conn, '/v1/sessions' + (qs ? '?' + qs : '')));
    return;
  }
  if (command === 'session') {
    object(payload, ['sessionId']);
    const sessionId = address(payload.sessionId, sessionPattern);
    emit(await request(conn, `/v1/sessions/${sessionId}?live=1`));
    return;
  }
  if (command === 'updates') {
    object(payload, ['sessionId', 'from', 'durationMs', 'limit']);
    const sessionId = address(payload.sessionId, sessionPattern);
    const from = integer(payload.from, 0, 0, Number.MAX_SAFE_INTEGER);
    const durationMs = integer(payload.durationMs, 30_000, 1, 45_000);
    const limit = integer(payload.limit, 100, 1, 100);
    await streamUpdates(conn, sessionId, from, durationMs, limit);
    return;
  }
  if (command === 'inputs') {
    object(payload, ['id']);
    const query = new URLSearchParams();
    if (payload.id !== undefined) query.set('id', address(payload.id, uuid));
    const qs = query.toString();
    emit(await request(conn, '/v1/inputs' + (qs ? '?' + qs : '')));
    return;
  }
  if (command === 'send') {
    const body = sendBody(payload);
    if (body.model === undefined) {
      const instant = await resolveDefaultInstant(conn);
      if (instant) Object.assign(body, instant);
    }
    emit(await request(conn, '/v1/inputs', body));
    return;
  }
  if (command === 'delete') {
    object(payload, ['sessionId', 'removeLocal']);
    const sessionId = address(payload.sessionId, sessionPattern);
    const body = {};
    if (payload.removeLocal !== undefined) {
      if (typeof payload.removeLocal !== 'boolean') fail('invalid_request');
      body.removeLocal = payload.removeLocal;
    }
    emit(await request(conn, `/v1/sessions/${sessionId}/delete`, body));
    return;
  }
  if (['delegate', 'message', 'ack', 'agents', 'reports'].includes(command)) {
    const { ownerId, body } = workerRequest(payload, command);
    if (command === 'delegate') {
      emit(await request(conn, `/v1/workers/${ownerId}/spawn`, body));
    } else if (command === 'message') {
      emit(await request(conn, `/v1/workers/${ownerId}/message`, body));
    } else if (command === 'ack') {
      emit(await request(conn, `/v1/workers/${ownerId}/ack`, body));
    } else if (command === 'agents') {
      const qs = body.runId ? '?runId=' + encodeURIComponent(body.runId) : '';
      emit(await request(conn, `/v1/workers/${ownerId}` + qs));
    } else if (command === 'reports') {
      const qs = body.runId ? '?runId=' + encodeURIComponent(body.runId) : '';
      emit(await request(conn, `/v1/workers/${ownerId}/reports` + qs));
    }
    return;
  }
  fail('unknown_command');
}

main().catch(error => {
  emit({ error: error?.message || 'bridge_error' });
  process.exitCode = 1;
});
