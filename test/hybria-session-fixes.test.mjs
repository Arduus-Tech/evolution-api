// Hybria: regression tests for the fixes carried by the hybria/2.4.0-rc2-unificada
// branch (M1, M2, M3, M6, S1, S2, S3). They run inside the Docker builder, after
// `npm ci` (so the Baileys patch is applied) and before `npm run build`.
//
// They are the source-level port of the 04/11 checks (verify.cjs, which tested the
// compiled 2.3.7 bundle) plus an /instance/create test for S1.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import test from 'node:test';
import vm from 'node:vm';

import { BufferJSON, DisconnectReason, proto } from 'baileys';
import ts from 'typescript';

const require = createRequire(import.meta.url);
const read = (path) => readFileSync(new URL(`../${path}`, import.meta.url), 'utf8');
const tick = () => new Promise((resolve) => setTimeout(resolve, 5));
// Wait until `done()` holds or `ms` pass: the build machine can be slow, and the
// original-defect run must still finish when the message never arrives.
async function settle(done, ms = 300) {
  const until = Date.now() + ms;
  while (!done() && Date.now() < until) await tick();
}
const quietLogger = class {
  log() {}
  info() {}
  warn() {}
  error() {}
  debug() {}
  verbose() {}
};

// Transpile one TypeScript module to CommonJS and evaluate it with the given module stubs.
function loadTs(path, stubs, source = read(path)) {
  const js = ts.transpileModule(source, {
    compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS },
  }).outputText;
  const module = { exports: {} };
  const localRequire = (name) => {
    if (name in stubs) return stubs[name];
    return require(name);
  };
  vm.runInNewContext(js, { module, exports: module.exports, require: localRequire, console, setTimeout }, {
    timeout: 5000,
  });
  return module.exports;
}

// ---------------------------------------------------------------- M3

const PROCESSOR = 'src/api/integrations/channel/whatsapp/baileysMessage.processor.ts';

async function lifecycle(source) {
  const { BaileysMessageProcessor } = loadTs(PROCESSOR, { '@config/logger.config': { Logger: quietLogger } }, source);
  const p = new BaileysMessageProcessor();
  const received = [];
  const mount = () =>
    p.mount({
      onMessageReceive: async (event) => {
        received.push(event.messages[0].id);
      },
    });
  const send = (id) => p.processMessage({ messages: [{ id }], type: 'notify', requestId: 'local-test' }, {});
  const deliver = async (id) => {
    send(id);
    await settle(() => received.includes(id));
  };
  mount();
  await deliver('first');
  p.onDestroy();
  const stopped = { closed: p.messageSubject.closed, isStopped: p.messageSubject.isStopped };
  mount();
  await deliver('reconnected');
  for (let n = 0; n < 20; n++) {
    p.onDestroy();
    mount();
    await deliver(`cycle-${n}`);
  }
  mount();
  mount();
  await deliver('single-subscriber');
  await settle(() => false, 50); // a duplicate subscriber would deliver twice
  return { received, stopped };
}

test('M3: the processor keeps delivering across 20 reconnect cycles', async () => {
  const fixed = await lifecycle(read(PROCESSOR));
  assert.equal(fixed.stopped.closed, false, 'complete() leaves closed=false');
  assert.equal(fixed.stopped.isStopped, true, 'complete() leaves isStopped=true');
  assert.equal(fixed.received.length, 23);
  assert.equal(new Set(fixed.received).size, 23, 'no duplicate subscriber');
  assert.equal(fixed.received.at(-1), 'single-subscriber');
});

test('M3: the test catches the original defect (closed-only check)', async () => {
  const source = read(PROCESSOR);
  const guard = 'this.messageSubject.closed || this.messageSubject.isStopped';
  assert.ok(source.includes(guard), 'fixed guard present in source');
  const original = await lifecycle(source.replace(guard, 'this.messageSubject.closed'));
  assert.deepEqual(original.received, ['first'], 'without the fix nothing arrives after reconnecting');
});

// ---------------------------------------------------------------- M2

test('M2: app-state sync keys are restored with fromObject in the three readers', () => {
  for (const file of [
    'src/utils/use-multi-file-auth-state-prisma.ts',
    'src/utils/use-multi-file-auth-state-redis-db.ts',
    'src/utils/use-multi-file-auth-state-provider-files.ts',
  ]) {
    const source = read(file);
    assert.ok(source.includes('proto.Message.AppStateSyncKeyData.fromObject(value)'), `${file} uses fromObject`);
    assert.ok(!source.includes('AppStateSyncKeyData.create('), `${file} no longer uses create`);
  }
});

test('M2: a key stored as JSON round-trips to the same bytes only with fromObject', () => {
  const key = proto.Message.AppStateSyncKeyData.fromObject({ keyData: Buffer.alloc(32, 17), timestamp: 1790000000 });
  const stored = JSON.parse(JSON.stringify(key, BufferJSON.replacer), BufferJSON.reviver);
  assert.equal(typeof proto.Message.AppStateSyncKeyData.create(stored).keyData, 'string', 'create keeps base64 text');
  const restored = proto.Message.AppStateSyncKeyData.fromObject(stored);
  assert.equal(restored.keyData.length, 32);
  assert.deepEqual(
    Buffer.from(proto.Message.AppStateSyncKeyData.encode(restored).finish()),
    Buffer.from(proto.Message.AppStateSyncKeyData.encode(key).finish()),
  );
});

// ---------------------------------------------------------------- M1

function baileysReceiver() {
  return readFileSync(require.resolve('baileys/lib/Socket/messages-recv.js'), 'utf8');
}

function slice(source, from, to) {
  const start = source.indexOf(from);
  const end = source.indexOf(to, start);
  assert.ok(start >= 0 && end > start, `anchor ${from} .. ${to} found`);
  return source.slice(start, end);
}

test('M1: the Baileys patch is applied (status handler live and offline)', () => {
  const source = baileysReceiver();
  assert.ok(source.includes("['status', handleStatus]"), 'status in the offline node map');
  assert.ok(source.includes("ws.on('CB:status'"), 'live status listener');
});

test('M1: status stanzas are acked live and offline, and a failed ack does not stall the offline queue', async () => {
  const source = baileysReceiver();
  const handlers = new Map();
  const acks = [];
  const processed = [];
  const errors = [];
  const ctx = {
    ws: { isOpen: true, on: (name, fn) => handlers.set(name, fn) },
    sendMessageAck: async (node) => {
      acks.push(node.attrs.id);
      if (node.attrs.id === 'failure') throw Error('transport');
    },
    onUnexpectedError: (_error, where) => errors.push(where),
    handleMessage: async (node) => processed.push(node.attrs.id),
    handleCall: async () => {},
    handleReceipt: async () => {},
    handleNotification: async () => {},
    processNodeWithBuffer: async (node, _identifier, exec) => exec(node),
    Map,
    Error,
  };
  const status = slice(source, '    const handleStatus = async (node) => {', '    const handleNotification');
  const queue = slice(source, '    const makeOfflineNodeProcessor = () => {', '    // recv a message');
  const state = vm.runInNewContext(`(() => { ${status}; ${queue}; return { handleStatus, processNode }; })()`, ctx);
  vm.runInNewContext(slice(source, "    ws.on('CB:status'", "    ws.on('CB:ack,class:message'"), { ...ctx, ...state });
  const live = handlers.get('CB:status');
  assert.equal(typeof live, 'function');

  await live({ tag: 'status', attrs: { id: 'live' } });
  await live({ tag: 'status', attrs: { id: 'failure', offline: 'true' } });
  await state.processNode(
    'message',
    { tag: 'message', attrs: { id: 'customer-after-error', offline: 'true' } },
    'message',
    ctx.handleMessage,
  );
  await live({ tag: 'status', attrs: { id: 'offline-after-error', offline: 'true' } });
  await tick();

  assert.deepEqual(acks, ['live', 'failure', 'offline-after-error']);
  assert.deepEqual(processed, ['customer-after-error'], 'a customer message is processed, not acked by the status path');
  assert.deepEqual(errors, ['acking status']);
});

// ---------------------------------------------------------------- M6

test('M6: received message content is not written to stdout', () => {
  const source = read('src/api/integrations/channel/whatsapp/whatsapp.baileys.service.ts');
  assert.ok(!source.includes('console.log(messageRaw)'));
  assert.ok(!source.includes("'received on-demand history sync, messages=', messages)"));
  assert.ok(!source.includes("'Message received from phone, id=', requestId, received)"));
});

// ---------------------------------------------------------------- S2

test('S2: a 401 right after stream:error 515 is treated as a reconnect, not a logout', () => {
  const source = read('src/api/integrations/channel/whatsapp/whatsapp.baileys.service.ts');
  assert.ok(source.includes('_lastStream515At'), '515 timestamp tracked');
  assert.ok(source.includes('STREAM_515_RECONNECT_GRACE_MS'), 'grace window named');
  assert.ok(source.includes("'CB:stream:error'"), 'stream:error listener');
});

// ---------------------------------------------------------------- S3

const PAIRED = { me: { id: 'paired' }, account: { details: 'signed at pairing' } };
// requestPairingCode() writes `me` before the phone accepts the code.
const NEVER_PAIRED = { me: { id: 'asked for a pairing code', name: '~' } };

// Run the real connectionUpdate() on a service whose transport and database are
// stubbed. `effects` is what the outside sees; `timers` are the pending retries.
function connection({ creds, wuid, qrCount = 0 }) {
  const path = 'src/api/integrations/channel/whatsapp/whatsapp.baileys.service.ts';
  const source = ts.createSourceFile(path, read(path), ts.ScriptTarget.Latest, true);
  const service = source.statements.find(
    (node) => ts.isClassDeclaration(node) && node.name?.text === 'BaileysStartupService',
  );
  const isLiteral = (node) =>
    node && (ts.isNumericLiteral(node) || [ts.SyntaxKind.TrueKeyword, ts.SyntaxKind.FalseKeyword].includes(node.kind));
  const members = service.members.filter(
    (node) =>
      (ts.isPropertyDeclaration(node) && isLiteral(node.initializer)) ||
      (ts.isMethodDeclaration(node) && node.name.getText(source) === 'connectionUpdate'),
  );
  const js = ts.transpileModule(
    `class BaileysStartupService { ${members.map((node) => node.getText(source)).join('\n')} }
     module.exports = BaileysStartupService;`,
    { compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS } },
  ).outputText;
  const effects = [];
  const timers = [];
  const sandbox = {
    module: { exports: {} },
    DisconnectReason,
    Events: { STATUS_INSTANCE: 'status.instance', CONNECTION_UPDATE: 'connection.update' },
    setTimeout: (run, ms) => timers.push({ run, ms }),
  };
  vm.runInNewContext(js, sandbox, { timeout: 5000 });
  const instance = new sandbox.module.exports();
  Object.assign(instance, {
    logger: new quietLogger(),
    instanceId: 'isolated-connection-test',
    instance: { name: 'numero_a', wuid, qrcode: { count: qrCount }, authState: { state: { creds } } },
    configService: { get: () => ({ ENABLED: false }) },
    sendDataWebhook: () => {},
    profilePicture: async () => ({ profilePictureUrl: null }),
    getProfileName: async () => 'Numero A',
    prismaRepository: { instance: { update: async () => {} } },
    eventEmitter: { emit: (event) => effects.push(event) },
    client: { user: { id: '1:1@s.whatsapp.net' }, ws: { close: () => {} }, end: () => {} },
    connectToWhatsapp: async () => effects.push('connect'),
  });
  return {
    instance,
    effects,
    timers,
    update: (connection) => instance.connectionUpdate({ connection }),
    close: (statusCode) =>
      instance.connectionUpdate({
        connection: 'close',
        lastDisconnect: { error: { output: { statusCode } }, date: new Date() },
      }),
    retry: () => timers.shift().run(),
  };
}

test('S3: a paired number that closes with 408 reconnects and is not logged out', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net', qrCount: 1 });
  await number.close(408);
  assert.deepEqual(number.effects, [], 'nothing asks for the session to be erased');
  assert.deepEqual(
    number.timers.map(({ ms }) => ms),
    [3000],
  );
  await number.retry();
  assert.deepEqual(number.effects, ['connect']);
});

test('S3: a paired number loaded after a restart retries when its first connection fails', async () => {
  const number = connection({ creds: PAIRED });
  await number.close(408);
  assert.equal(number.timers.length, 1, 'a retry is scheduled');
  await number.retry();
  assert.deepEqual(number.effects, ['connect']);
});

test('S3: an instance that never paired stays closed when the QR attempts end with 408', async () => {
  // A wuid can be left over from a number logged out earlier in the same process.
  for (const wuid of [undefined, '1@s.whatsapp.net']) {
    for (const creds of [{}, NEVER_PAIRED]) {
      const number = connection({ creds, wuid, qrCount: 5 });
      await number.close(408);
      assert.deepEqual(number.effects, ['logout.instance']);
      assert.equal(number.timers.length, 0, 'no new QR cycle');
    }
  }
});

test('S3: 401, 402, 403 and 406 still log a paired number out', async () => {
  for (const code of [401, 402, 403, 406]) {
    const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
    await number.close(code);
    assert.deepEqual(number.effects, ['logout.instance'], `${code} logs out`);
    assert.equal(number.timers.length, 0, `${code} does not reconnect`);
  }
});

test('S3: retries back off up to 60 s during an outage and start over after an open', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const delays = [];
  for (let n = 0; n < 7; n++) {
    await number.close(408);
    delays.push(number.timers[0].ms);
    await number.retry();
    await number.update('connecting');
  }
  assert.deepEqual(delays, [3000, 6000, 12000, 24000, 48000, 60000, 60000]);
  assert.ok(!number.effects.includes('logout.instance'));
  await number.update('open');
  await number.close(408);
  assert.equal(number.timers[0].ms, 3000);
});

test('S3: a pending retry gives way to a manual connect or logout', async () => {
  const connected = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await connected.close(408);
  await connected.update('connecting');
  await connected.update('open');
  await connected.retry();
  assert.deepEqual(connected.effects, [], 'no second socket');

  const loggedOut = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await loggedOut.close(408);
  loggedOut.instance.endSession = true; // set by logoutInstance()
  await loggedOut.retry();
  assert.deepEqual(loggedOut.effects, [], 'no connection after a logout');
});

// ---------------------------------------------------------------- S1

class BadRequestException extends Error {
  constructor(...messages) {
    super(JSON.stringify(messages));
    this.status = 400;
  }
}

function router() {
  const warnings = [];
  const Logger = class extends quietLogger {
    warn(message) {
      warnings.push(message);
    }
  };
  const { RouterBroker } = loadTs('src/api/abstract/abstract.router.ts', {
    'express-async-errors': {},
    '@config/logger.config': { Logger },
    '@exceptions': { BadRequestException },
  });
  return { broker: new RouterBroker(), warnings };
}

const passthrough = async (instance, data) => ({ instance: { ...instance }, data: { ...data } });
class Ref {}

test('S1: a token for one instance cannot point the call at another through the query', async () => {
  const { broker, warnings } = router();
  const out = await broker.dataValidate({
    request: {
      params: { instanceName: 'numero_a' },
      query: { instanceName: 'numero_b', instanceId: 'other-id', limit: '5' },
      body: {},
      originalUrl: '/chat/findMessages/numero_a?instanceName=numero_b',
    },
    schema: null,
    ClassRef: Ref,
    execute: passthrough,
  });
  assert.equal(out.instance.instanceName, 'numero_a');
  assert.equal(out.instance.instanceId, undefined);
  assert.equal(out.instance.limit, '5', 'other query fields still pass');
  assert.equal(warnings.length, 2, 'each override attempt is logged');
});

test('S1: the body never overrides the instance outside /instance/create', async () => {
  const { broker } = router();
  const out = await broker.dataValidate({
    request: {
      params: { instanceName: 'numero_a' },
      query: {},
      body: { instanceName: 'numero_b', number: '5500000000000', text: 'oi' },
      originalUrl: '/message/sendText/numero_a',
    },
    schema: null,
    ClassRef: Ref,
    execute: passthrough,
  });
  assert.equal(out.instance.instanceName, 'numero_a');
  assert.equal(out.data.text, 'oi');
});

test('S1 + 9ea7c0e: /instance/create still takes the new name from the body', async () => {
  const { broker } = router();
  const out = await broker.dataValidate({
    request: {
      params: {},
      query: {},
      body: { instanceName: 'nova_instancia', integration: 'WHATSAPP-BAILEYS', qrcode: false },
      originalUrl: '/instance/create',
    },
    schema: {
      type: 'object',
      properties: { instanceName: { type: 'string' } },
      required: ['instanceName'],
    },
    ClassRef: Ref,
    execute: passthrough,
  });
  assert.equal(out.instance.instanceName, 'nova_instancia');
  assert.equal(out.instance.integration, 'WHATSAPP-BAILEYS');
});
