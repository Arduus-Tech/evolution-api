// Hybria: regression tests for the fixes carried by the hybria/2.4.0-rc2-unificada
// branch (M1, M2, M3, M6, S1, S2, S3). They run inside the Docker builder, after
// `npm ci` (so the Baileys patch is applied) and before `npm run build`.
//
// They are the source-level port of the 04/11 checks (verify.cjs, which tested the
// compiled 2.3.7 bundle) plus an /instance/create test for S1.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import test from 'node:test';
import vm from 'node:vm';

import { Boom } from '@hapi/boom';
import { BufferJSON, DisconnectReason, getContentType, getDevice, isJidNewsletter, proto } from 'baileys';
import EventEmitter2 from 'eventemitter2';
import Long from 'long';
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
function loadTs(path, stubs, source = read(path), globals = {}) {
  const js = ts.transpileModule(source, {
    compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS },
  }).outputText;
  const module = { exports: {} };
  const localRequire = (name) => {
    if (name in stubs) return stubs[name];
    return require(name);
  };
  const sandbox = { module, exports: module.exports, require: localRequire, console, setTimeout, ...globals };
  vm.runInNewContext(js, sandbox, { timeout: 5000 });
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

// The named members of a class of the source, evaluated alone with `globals` in scope.
// Fields that start with a literal always come along.
function loadMembers(path, className, names, globals) {
  const source = ts.createSourceFile(path, read(path), ts.ScriptTarget.Latest, true);
  const service = source.statements.find((node) => ts.isClassDeclaration(node) && node.name?.text === className);
  const isLiteral = (node) =>
    node && (ts.isNumericLiteral(node) || [ts.SyntaxKind.TrueKeyword, ts.SyntaxKind.FalseKeyword].includes(node.kind));
  const members = service.members.filter(
    (node) =>
      (ts.isPropertyDeclaration(node) && isLiteral(node.initializer)) || names.includes(node.name?.getText(source)),
  );
  const js = ts.transpileModule(
    `class ${className} { ${members.map((node) => node.getText(source)).join('\n')} }
     module.exports = ${className};`,
    { compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS } },
  ).outputText;
  const sandbox = { ...globals, module: { exports: {} } };
  vm.runInNewContext(js, sandbox, { timeout: 5000 });
  return sandbox.module.exports;
}

const silent = new quietLogger();
const configService = {
  get: () => ({ ENABLED: false, REDIS: { ENABLED: false }, SAVE_DATA: { INSTANCE: true }, CONNECTION: {} }),
};

// Run the real connection code of the service, the real session store, the real logout and
// delete of the API and the real monitor listeners. Only the WhatsApp socket, the clock and
// the database are stubbed. `effects` is what the outside sees; `timers` are the pending retries.
function connection({ creds, wuid, qrCount = 0 }) {
  const effects = [];
  const timers = [];
  const sockets = [];
  // `failingReads` is how many of the next reads of the session fail while the rest works, and
  // `readOnly` refuses every write of it. `failingListings` is the same for the list of instances.
  // While `held` is a list, a write of the session waits there until the test lets it land.
  const database = {
    up: true,
    readOnly: false,
    failingReads: 0,
    failingListings: 0,
    held: null,
    session: { creds: JSON.stringify(JSON.stringify(creds)) },
  };
  const query = (run) => async (args) => {
    if (!database.up) throw new Error('database unreachable');
    return run(args);
  };
  const saveSession = query(({ data }) => {
    if (database.readOnly) throw new Error('write refused');
    const write = () => (database.session = { creds: data.creds });
    if (!database.held) return write();
    return new Promise((resolve) => database.held.push(() => resolve(write())));
  });
  const prismaRepository = {
    session: {
      findUnique: query(() => {
        if (database.failingReads > 0 && database.failingReads--) throw new Error('connection reset');
        return database.session;
      }),
      findFirst: query(() => database.session),
      create: saveSession,
      update: saveSession,
      delete: query(() => (database.session = null)),
      deleteMany: query(() => (database.session = null)),
    },
    instance: {
      findFirst: query(() => ({ id: 'id' })),
      findMany: query(() => {
        if (database.failingListings > 0 && database.failingListings--) throw new Error('connection reset');
        return [{ id: 'id', name: 'numero_a', connectionStatus: 'open' }];
      }),
      update: query(() => ({ id: 'id' })),
    },
  };
  const { default: useMultiFileAuthStatePrisma } = loadTs('src/utils/use-multi-file-auth-state-prisma.ts', {
    '@api/server.module': { prismaRepository },
    '@api/services/cache.service': {},
    '@config/env.config': { configService },
    '@config/logger.config': { Logger: quietLogger },
    '@config/path.config': { INSTANCE_DIR: 'instances' },
    'fs/promises': { default: { mkdir: async () => {} } },
    path: { default: { join: () => 'unused' } },
    baileys: { BufferJSON, initAuthCreds: () => ({}), WAProto: proto },
  });
  // `waits` are the pauses the server made while starting
  const waits = [];
  // `upgradeRefused` is a server that answers the WebSocket upgrade with an HTTP error: the socket
  // neither opens nor closes. Otherwise it opens at once.
  const number = { effects, timers, waits, sockets, database, upgradeRefused: false, whileLoading: async () => {} };

  const makeSocket = () => {
    const socket = {
      user: { id: '1:1@s.whatsapp.net' },
      ended: false,
      ws: {
        on: (event, listener) => {
          if (event === 'open' && !number.upgradeRefused) listener();
        },
        close: () => {},
      },
      ev: {
        process: (listener) => (socket.receive = listener),
        on: (event, listener) => (socket.announce = listener),
      },
      logout: async () => {},
      end: () => (socket.ended = true),
      // What Baileys does when the connection ends, whoever ended it
      closeWith: async (error) => {
        if (socket.ended) return;
        socket.ended = true;
        const update = { connection: 'close', lastDisconnect: { error, date: new Date() } };
        socket.announce?.(update);
        await socket.receive({ 'connection.update': update });
      },
    };
    if (number.upgradeRefused) socket.end = socket.closeWith;
    sockets.push(socket);
    return socket;
  };
  const Service = loadMembers(
    'src/api/integrations/channel/whatsapp/whatsapp.baileys.service.ts',
    'BaileysStartupService',
    [
      'connectionStatus',
      'connectionUpdate',
      'connectToWhatsapp',
      'createClient',
      'credsLanded',
      'defineAuthState',
      'eventHandler',
      'limitOpening',
      'logoutClosedInstance',
      'logoutInstance',
      'saveCreds',
      'scheduleReconnect',
      'stopReconnecting',
    ],
    {
      Boom,
      DisconnectReason,
      Events: { STATUS_INSTANCE: 'status.instance', CONNECTION_UPDATE: 'connection.update' },
      InternalServerErrorException: Error,
      P: () => silent,
      makeCacheableSignalKeyStore: (keys) => keys,
      useMultiFileAuthStatePrisma,
      fetchLatestWaWebVersion: async () => {
        await number.whileLoading();
        return { version: [2, 3000, 1] };
      },
      makeWASocket: () => {
        effects.push('connect');
        return makeSocket();
      },
      setTimeout: (run, ms) => {
        const timer = { run, ms };
        timers.push(timer);
        return timer;
      },
      clearTimeout: (timer) => {
        if (timers.includes(timer)) timers.splice(timers.indexOf(timer), 1);
      },
    },
  );
  const eventEmitter = new EventEmitter2();
  eventEmitter.onAny((event) => effects.push(event));
  const instance = new Service();
  Object.assign(instance, {
    logger: silent,
    instanceId: 'id',
    setInstance: () => {},
    instance: { id: 'id', name: 'numero_a', wuid, qrcode: { count: qrCount }, authState: { state: { creds } } },
    stateConnection: { state: 'open' },
    eventProcessingQueue: Promise.resolve(),
    configService,
    eventEmitter,
    prismaRepository,
    localSettings: {},
    messageProcessor: { mount: () => {}, onDestroy: () => {} },
    messageHandle: { 'messages.upsert': () => {} },
    client: makeSocket(),
    loadChatwoot: () => {},
    loadSettings: () => {},
    loadWebhook: () => {},
    loadProxy: () => {},
    findSettings: query(() => null),
    sendDataWebhook: () => {},
    profilePicture: async () => ({ profilePictureUrl: null }),
    getProfileName: async () => 'Numero A',
  });

  const waInstances = { numero_a: instance };
  const Monitor = loadMembers(
    'src/api/services/monitor.service.ts',
    'WAMonitoringService',
    [
      'removeInstance',
      'cleaningUp',
      'loadInstance',
      'loadInstancesFromDatabasePostgres',
      'readAtStartup',
      'setInstance',
    ],
    {
      Events: {},
      INSTANCE_DIR: 'instances',
      Integration: {},
      channelController: { init: () => instance },
      join: () => 'unused',
      process: {
        exit: (code) => {
          effects.push(`exit ${code}`);
          throw new Error('the process ended'); // The real one does not return either
        },
      },
      rmSync: () => {},
      setTimeout: (run, ms) => {
        waits.push(ms);
        setImmediate(run);
      },
    },
  );
  const monitor = Object.assign(new Monitor(), {
    logger: silent,
    configService,
    eventEmitter,
    prismaRepository,
    waInstances,
    db: configService.get(),
    redis: configService.get(),
    clearDelInstanceTime: () => {},
    cleaningStoreData: async () => {},
  });
  monitor.removeInstance();

  const Controller = loadMembers(
    'src/api/controllers/instance.controller.ts',
    'InstanceController',
    ['connectionState', 'logout', 'deleteInstance'],
    { Events: {}, BadRequestException: Error, InternalServerErrorException: Error },
  );
  number.api = Object.assign(new Controller(), {
    logger: silent,
    configService,
    eventEmitter,
    waMonitor: { waInstances },
  });

  return Object.assign(number, {
    instance,
    update: (connection) => instance.connectionUpdate({ connection }),
    close: (statusCode) =>
      instance.connectionUpdate({
        connection: 'close',
        lastDisconnect: { error: { output: { statusCode } }, date: new Date() },
      }),
    retry: () => timers.shift().run(),
    // Baileys changes the credentials in place and then announces it
    changeCreds: async (creds) => {
      Object.assign(instance.instance.authState.state.creds, creds);
      await sockets.at(-1).receive({ 'creds.update': creds });
      await instance.eventProcessingQueue;
      await tick();
    },
    savedCreds: () => database.session && JSON.parse(JSON.parse(database.session.creds)),
    // Let every pending retry fire, if any is left
    elapse: async () => {
      for (const { run } of timers.splice(0)) await run();
    },
    loadSession: () => useMultiFileAuthStatePrisma('id', {}),
    // Start the server again: nothing in memory, and the real monitor loads the saved instances
    restart: async () => {
      delete waInstances.numero_a;
      instance.instance.authState = undefined;
      instance.stateConnection = { state: 'close' };
      await monitor.loadInstance();
      await tick();
    },
    isOnline: () => sockets.slice(1).some((socket) => !socket.ended),
  });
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

test('S3: a pending retry gives way to a manual connect', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.close(408);
  await number.update('connecting');
  await number.update('open');
  await number.retry();
  assert.deepEqual(number.effects, [], 'no second socket');
});

test('S3: a retry that throws schedules the next one with the same back-off', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  number.whileLoading = async () => {
    throw new Error('version lookup failed');
  };
  await number.close(408);
  const delays = [];
  for (let n = 0; n < 6; n++) {
    delays.push(number.timers[0].ms);
    await number.retry();
    assert.equal(number.timers.length, 1, 'one retry pending');
  }
  assert.deepEqual(delays, [3000, 6000, 12000, 24000, 48000, 60000]);
  number.whileLoading = async () => {};
  await number.retry();
  assert.deepEqual(number.effects, ['connect'], 'it connects once the failure is over');
});

test('S3: a close that arrives while the database is down still schedules a retry', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.instance.connectToWhatsapp();
  number.database.up = false;
  await number.sockets.at(-1).receive({
    'connection.update': { connection: 'close', lastDisconnect: { error: { output: { statusCode: 408 } } } },
  });
  await number.instance.eventProcessingQueue;
  assert.equal(number.timers.length, 1);
});

test('S3: a retry that could not read the session does not turn the next 408 into a logout', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const saved = number.database.session;
  await number.close(408);
  number.database.up = false;
  await number.retry();
  number.database.up = true;
  assert.deepEqual(number.effects, [], 'no socket without the credentials');
  await number.close(408);
  await tick();
  assert.equal(number.database.session, saved, 'the saved session is kept');
  await number.retry();
  assert.deepEqual(number.effects, ['connect']);
  assert.ok(number.instance.instance.authState.state.creds.account, 'and used again');
});

test('S3: after a real logout the number counts as never paired', async () => {
  for (const logout of [(number) => number.close(401), (number) => number.api.logout({ instanceName: 'numero_a' })]) {
    const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
    await number.update('open');
    await logout(number);
    await tick();
    await number.instance.connectToWhatsapp();
    await number.close(408); // the QR codes ran out
    assert.equal(number.timers.length, 0, 'no new QR cycle');
  }
});

test('S3: a number logged out through the API during a retry wait stays out', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.close(408);
  const { status } = await number.api.logout({ instanceName: 'numero_a' });
  await number.elapse();
  await tick();
  assert.equal(status, 'SUCCESS');
  assert.ok(!number.isOnline(), 'no connection after the logout');
  assert.equal(number.database.session, null, 'no session left for the next restart');
  assert.deepEqual(number.effects, ['logout.instance']);
});

test('S3: a number deleted through the API during a retry wait stays out', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.close(408);
  await number.api.deleteInstance({ instanceName: 'numero_a' });
  await number.elapse();
  assert.deepEqual(number.effects, ['remove.instance'], 'no socket for a deleted instance');
});

test('S3: a logout or delete while a retry is already loading also wins', async () => {
  for (const action of ['logout', 'deleteInstance']) {
    const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
    await number.close(408);
    number.whileLoading = () => number.api[action]({ instanceName: 'numero_a' });
    await number.elapse();
    assert.ok(!number.isOnline(), `${action}: the new socket is dropped`);
    assert.equal(number.timers.length, 0);

    const failing = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
    await failing.close(408);
    failing.whileLoading = async () => {
      await failing.api[action]({ instanceName: 'numero_a' });
      throw new Error('version lookup failed');
    };
    await failing.elapse();
    assert.equal(failing.timers.length, 0, `${action}: a failed attempt is not repeated`);
  }
});

test('S3: a number logged out and paired again in the same process still reconnects', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.update('open');
  await number.api.logout({ instanceName: 'numero_a' });
  await number.instance.connectToWhatsapp();
  Object.assign(number.instance.instance.authState.state.creds, PAIRED); // Baileys pairs in place
  await number.update('open');
  await number.close(408);
  assert.equal(number.timers.length, 1);
});

test('S3: a new pairing after an outage and a logout waits 3 s for its 515 restart', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net', qrCount: 1 });
  for (let n = 0; n < 6; n++) {
    await number.close(408);
    await number.retry();
  }
  await number.close(401);
  await number.instance.connectToWhatsapp();
  await number.close(515);
  assert.deepEqual(
    number.timers.map(({ ms }) => ms),
    [3000],
  );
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

// ---------------------------------------------------------------- R (regressions against 2.3.7)

// What the outside is told when the connection changes, in order, beside `effects`.
function announcements(number) {
  const webhooks = [];
  const rows = [];
  number.instance.sendDataWebhook = (event, data) => webhooks.push({ event, ...data });
  const { instance } = number.instance.prismaRepository;
  const update = instance.update;
  instance.update = async (args) => {
    rows.push(args.data);
    return update(args);
  };
  return { webhooks, rows };
}

test('R2: a paired number refused on its first connection after a restart is logged out', async () => {
  for (const code of [401, 402, 403, 406]) {
    const number = connection({ creds: PAIRED });
    const { webhooks, rows } = announcements(number);
    await number.close(code);
    await tick();
    assert.deepEqual(number.effects, ['logout.instance'], `${code} logs out`);
    assert.equal(number.timers.length, 0, `${code} does not reconnect`);
    const status = webhooks.find(({ event }) => event === 'status.instance');
    assert.equal(status?.status, 'closed');
    assert.equal(status.disconnectionReasonCode, code);
    const update = webhooks.find(({ event }) => event === 'connection.update');
    assert.equal(update?.state, 'close');
    assert.equal(update.statusReason, code);
    assert.equal(rows[0].connectionStatus, 'close');
    assert.equal(rows[0].disconnectionReasonCode, code);

    assert.equal(number.database.session, null, 'the refused session is erased');
    await number.instance.connectToWhatsapp();
    const { creds } = number.instance.instance.authState.state;
    assert.equal(creds.account, undefined, 'the next connect starts a new pairing');
  }
});

test('R2: an instance that never paired and closes before any QR stays quiet', async () => {
  for (const creds of [{}, NEVER_PAIRED]) {
    for (const code of [401, 408, 500]) {
      const number = connection({ creds });
      const { webhooks, rows } = announcements(number);
      await number.close(code);
      assert.deepEqual([number.effects, number.timers, webhooks, rows], [[], [], [], []], `${code}`);
    }
  }
});

const { MessageSubtype, TypeMediaMessage } = loadTs('src/api/types/wa.types.ts', {});
const { hasValidMediaContent } = loadMembers(
  'src/api/services/channel.service.ts',
  'ChannelStartupService',
  ['hasValidMediaContent'],
  {},
).prototype;

// Run the real message handlers of the service. `saved` are the rows the database accepted and
// `webhooks` what was sent out. Like the real client, the fake one refuses a message without a
// type, and refuses the whole block when it is one of many.
function messaging({ stored = null, chats = [], refuse = () => false, s3 } = {}) {
  const saved = [];
  const updates = [];
  const webhooks = [];
  const check = (data) => {
    if (data.messageType === undefined) throw new Error('Argument `messageType` is missing.');
    if (refuse(data)) throw new Error('refused by the database');
  };
  const Service = loadMembers(
    'src/api/integrations/channel/whatsapp/whatsapp.baileys.service.ts',
    'BaileysStartupService',
    ['deserializeMessageBuffers', 'getBase64FromMediaMessage', 'messageHandle', 'prepareMessage'],
    {
      BadRequestException: Error,
      Buffer,
      Events: {
        CHATS_UPSERT: 'chats.upsert',
        MESSAGES_DELETE: 'messages.delete',
        MESSAGES_SET: 'messages.set',
        MESSAGES_UPDATE: 'messages.update',
        MESSAGES_UPSERT: 'messages.upsert',
      },
      Long,
      MessageSubtype,
      TypeMediaMessage,
      Uint8Array,
      chatbotController: { emit: async () => {} },
      chatwootImport: { getRepositoryMessagesCache: () => undefined },
      console: { log: () => {} },
      downloadMediaMessage: async () => Buffer.from('media'),
      getContentType,
      getDevice,
      isJidNewsletter,
      join: (...parts) => parts.join('/'),
      mimeTypes: { extension: () => 'bin', lookup: () => 'application/octet-stream' },
      P: () => silent,
      proto,
      s3Service: {
        uploadFile: async () => {
          throw new Error('storage unreachable');
        },
      },
      saveOnWhatsappCache: async () => {},
      sendTelemetry: () => {},
      status: { 0: 'ERROR', 1: 'PENDING', 2: 'SERVER_ACK', 3: 'DELIVERY_ACK', 4: 'READ', 5: 'PLAYED' },
    },
  );
  const saveData = { NEW_MESSAGE: true, MESSAGE_UPDATE: true, HISTORIC: true, CHATS: true, CONTACTS: true };
  const service = Object.assign(new Service(), {
    logger: silent,
    instanceId: 'id',
    instance: { id: 'id', name: 'numero_a' },
    configService: {
      get: (name) => ({ ENABLED: false, ENABLE: false, SAVE_DATA: saveData, ...(name === 'S3' && s3) }),
    },
    hasValidMediaContent,
    client: {},
    localSettings: {},
    localWebhook: {},
    baileysCache: { get: async () => undefined, set: async () => {} },
    profilePicture: async () => ({ profilePictureUrl: null }),
    updateChatUnreadMessages: async () => {},
    updateMessagesReadedByTimestamp: async () => {},
    contactHandle: { 'contacts.upsert': async () => {} },
    sendDataWebhook: (event, data) => webhooks.push({ event, data: structuredClone(data) }),
    prismaRepository: {
      $queryRaw: async () => (stored ? [stored] : []),
      chat: {
        findFirst: async ({ where }) => chats.find((chat) => chat.remoteJid === where.remoteJid) ?? null,
        findMany: async () => [],
        createMany: async () => {},
        update: async () => {},
      },
      contact: { findFirst: async () => null, upsert: async () => {} },
      message: {
        findMany: async () => [],
        create: async ({ data }) => {
          check(data);
          saved.push(data);
          return { ...data, id: data.key.id };
        },
        createMany: async ({ data }) => {
          data.forEach(check);
          saved.push(...data);
        },
      },
      messageUpdate: { create: async ({ data }) => updates.push(data) },
    },
  });
  return {
    saved,
    updates,
    webhooks,
    sent: (event) => webhooks.filter((webhook) => webhook.event === event).map(({ data }) => data),
    receive: (event, payload) => service.messageHandle[event](payload, {}),
  };
}

const incoming = (id, message) => ({
  key: { id, remoteJid: '1@s.whatsapp.net', fromMe: false },
  message,
  messageTimestamp: 1,
  pushName: 'Contato',
});
// A message of a kind this Baileys does not know carries nothing it can name.
const batchWithUnknown = () => [
  incoming('first', { conversation: 'oi' }),
  incoming('unknown', { messageContextInfo: {} }),
  incoming('last', { conversation: 'tudo bem?' }),
];

test('R1: a message of unknown type is saved and delivered, and so is the rest of its batch', async () => {
  const number = messaging();
  await number.receive('messages.upsert', { messages: batchWithUnknown(), type: 'notify' });
  const expected = [
    ['first', 'conversation'],
    ['unknown', 'unknown'],
    ['last', 'conversation'],
  ];
  const summary = (rows) => rows.map(({ key, messageType }) => [key.id, messageType]);
  assert.deepEqual(summary(number.saved), expected);
  assert.deepEqual(summary(number.sent('messages.upsert')), expected);
});

test('R1: a message the database refuses does not stop the next ones', async () => {
  const number = messaging({ refuse: ({ key }) => key.id === 'refused' });
  const messages = ['first', 'refused', 'last'].map((id) => incoming(id, { conversation: id }));
  await number.receive('messages.upsert', { messages, type: 'notify' });
  assert.deepEqual(
    number.saved.map(({ key }) => key.id),
    ['first', 'last'],
  );
  assert.deepEqual(
    number.sent('messages.upsert').map(({ key }) => key.id),
    ['first', 'last'],
  );
});

test('R1: a history block with a message of unknown type is saved and announced', async () => {
  const number = messaging();
  await number.receive('messaging-history.set', { messages: batchWithUnknown(), chats: [], contacts: [] });
  assert.deepEqual(
    number.saved.map(({ key }) => key.id),
    ['first', 'unknown', 'last'],
  );
  assert.equal(number.sent('messages.set')[0]?.length, 3);
});

// Both messages of a batch, as they reach the webhook when the storage refuses every upload
async function deliveredWithMedia(media, s3) {
  const number = messaging({ s3: { ENABLE: true, SAVE_VIDEO: true, ...s3 } });
  const messages = [incoming('media', media), incoming('last', { conversation: 'oi' })];
  await number.receive('messages.upsert', { messages, type: 'notify' });
  const delivered = number.sent('messages.upsert');
  assert.deepEqual(
    delivered.map(({ key }) => key.id),
    ['media', 'last'],
  );
  assert.ok(!('mediaUrl' in delivered[0].message));
  return delivered;
}

test('R1: a media message with nothing to download is delivered, and so is the next one', async () => {
  const nothing = { documentWithCaptionMessage: { message: { messageContextInfo: {} } } };
  const failing = { documentWithCaptionMessage: { message: {} } };
  assert.deepEqual(await deliveredWithMedia(nothing), await deliveredWithMedia(failing), 'as when the upload fails');
});

test('R1: with video upload off a video is delivered, and so is the next message', async () => {
  const video = () => ({ videoMessage: { mimetype: 'video/mp4', caption: 'oi' } });
  const delivered = await deliveredWithMedia(video(), { SAVE_VIDEO: false });
  assert.deepEqual(delivered[0].message, video());
  assert.deepEqual(delivered, await deliveredWithMedia(video()), 'as when the upload fails');
});

test('R3: a device error reaches the webhook with the device suffix and the domain', async () => {
  const stored = { id: 'row', key: { id: 'sent', remoteJid: '1@lid', fromMe: true }, status: 'SERVER_ACK' };
  const number = messaging({ stored });
  const key = { id: 'sent', remoteJid: '1:7@lid', fromMe: true, participant: '2:3@lid' };
  await number.receive('messages.update', [{ key, update: { status: 0 } }]);
  const expected = {
    keyId: 'sent',
    remoteJid: '1:7@lid',
    fromMe: true,
    participant: '2:3@lid',
    status: 'ERROR',
    pollUpdates: undefined,
    instanceId: 'id',
    messageId: 'row',
  };
  assert.deepEqual(number.sent('messages.update'), [expected]);
  assert.deepEqual(
    number.updates.map((row) => ({ ...row })),
    [expected],
  );
});

test('R3: a receipt from the contact still finds its chat', async () => {
  const stored = { id: 'row', key: { id: 'sent', remoteJid: '1@lid', fromMe: true }, status: 'SERVER_ACK' };
  const number = messaging({ stored, chats: [{ id: 'chat', remoteJid: '1@lid' }] });
  const key = { id: 'sent', remoteJid: '1@lid', fromMe: true };
  await number.receive('messages.update', [{ key, update: { status: 3 } }]);
  assert.equal(number.sent('messages.update')[0]?.remoteJid, '1@lid');
  assert.equal(number.sent('chats.upsert')[0]?.[0].remoteJid, '1@lid');
});

test('R4: a failed read of the saved session does not replace it with a blank one', async () => {
  const number = connection({ creds: PAIRED });
  const saved = number.database.session;
  number.database.failingReads = 1;
  await assert.rejects(number.loadSession());
  assert.equal(number.database.session, saved);
  const { state } = await number.loadSession();
  assert.equal(state.creds.account.details, PAIRED.account.details, 'the next read finds it');
});

test('R4: a paired number whose retry cannot read the session tries again later', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const saved = number.database.session;
  await number.close(428);
  number.database.failingReads = 1;
  await number.retry();
  assert.deepEqual(number.effects, [], 'no socket');
  assert.equal(number.database.session, saved, 'the session is kept');
  assert.equal(number.timers.length, 1, 'another retry is pending');
  await number.retry();
  assert.deepEqual(number.effects, ['connect']);
  assert.ok(number.instance.instance.authState.state.creds.account, 'with the paired credentials');
});

test('R4: a paired number whose retry loads blank credentials opens no socket', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.close(428);
  number.database.session = { creds: JSON.stringify('{}') };
  await number.retry();
  assert.deepEqual(number.effects, []);
  assert.equal(number.timers.length, 1, 'another retry is pending');
});

test('R4: an instance without a saved session still starts blank and can pair', async () => {
  const number = connection({ creds: {} });
  number.database.session = null;
  await number.instance.connectToWhatsapp();
  assert.deepEqual(number.effects, ['connect']);
  assert.equal(number.database.session?.creds, JSON.stringify('{}'), 'blank credentials are saved');
});

test('R4: a number whose session cannot be read at startup is kept and retried', async () => {
  const number = connection({ creds: PAIRED });
  const saved = number.database.session;
  const unhandled = [];
  const onUnhandled = (error) => unhandled.push(error);
  process.on('unhandledRejection', onUnhandled);
  number.database.failingReads = 2;
  await number.restart();
  process.off('unhandledRejection', onUnhandled);
  assert.deepEqual(unhandled, []);
  assert.deepEqual(number.effects, [], 'no socket');
  assert.equal(number.database.session, saved, 'the session is kept');
  const { instance } = await number.api.connectionState({ instanceName: 'numero_a' });
  assert.equal(instance.state, 'close', 'the API still knows the instance');

  const delays = [];
  while (number.timers.length) {
    delays.push(number.timers[0].ms);
    await number.retry();
  }
  assert.deepEqual(delays, [3000, 6000], 'same back-off as any other retry');
  assert.deepEqual(number.effects, ['connect']);
  assert.ok(number.instance.instance.authState.state.creds.account, 'with the paired credentials');
});

test('R4: an API logout whose read of the session fails still erases it and closes the row', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const { rows } = announcements(number);
  number.database.failingReads = 1;
  const { status } = await number.api.logout({ instanceName: 'numero_a' });
  assert.equal(status, 'SUCCESS');
  assert.equal(number.database.failingReads, 0, 'the read did fail');
  assert.equal(number.database.session, null, 'no session left for the next restart');
  assert.deepEqual(
    rows.map(({ connectionStatus }) => connectionStatus),
    ['close'],
  );
});

test('R4: an API logout whose read of the session fails still drops the signal keys in Redis', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const redis = new Map([['id', 'signal keys']]);
  const config = { ...configService.get(), REDIS: { ENABLED: true, SAVE_INSTANCES: false } };
  number.instance.configService = { get: () => config };
  number.instance.cache = { delete: async (key) => redis.delete(key) };
  number.database.failingReads = 1;
  await number.api.logout({ instanceName: 'numero_a' });
  assert.equal(redis.size, 0);
  assert.equal(number.database.session, null);
});

test('R4: a number logged out while its first load is being retried does not come back', async () => {
  const number = connection({ creds: PAIRED });
  number.database.failingReads = 1;
  await number.restart();
  assert.equal(number.timers.length, 1, 'a retry is pending');
  const { status } = await number.api.logout({ instanceName: 'numero_a' });
  await tick();
  assert.equal(status, 'SUCCESS');
  assert.equal(number.timers.length, 0);
  assert.equal(number.database.session, null, 'no session left for the next restart');
  assert.deepEqual(number.effects, ['logout.instance'], 'and no connection');
});

test('T1: a pairing whose save fails is kept in memory and reconnects once it can be saved', async () => {
  const number = connection({ creds: {}, qrCount: 1 });
  await number.instance.connectToWhatsapp();
  number.database.readOnly = true;
  await number.changeCreds(PAIRED);
  assert.equal(number.savedCreds().account, undefined, 'the row is still blank');
  await number.close(515); // WhatsApp asks for a restart right after a pairing
  for (let n = 0; n < 3; n++) {
    await number.elapse();
    assert.deepEqual(number.effects, ['connect'], 'no socket and no logout while it is not saved');
    assert.ok(number.timers.length > 0, 'something is still going to try again');
  }
  await assert.rejects(number.instance.connectToWhatsapp(), 'a manual connect says that it failed');

  number.database.readOnly = false;
  await number.elapse();
  await number.elapse();
  assert.deepEqual(number.savedCreds(), PAIRED);
  assert.deepEqual(number.effects, ['connect', 'connect']);
  assert.equal(number.instance.instance.authState.state.creds.account.details, PAIRED.account.details);
});

test('T1: a manual connect after the database is back uses the pairing that was not saved', async () => {
  const number = connection({ creds: {}, qrCount: 1 });
  await number.instance.connectToWhatsapp();
  number.database.readOnly = true;
  await number.changeCreds(PAIRED);
  await number.close(515);
  number.database.readOnly = false;
  await number.instance.connectToWhatsapp();
  assert.deepEqual(number.savedCreds(), PAIRED);
});

test('T1: credentials that change while the database is down are saved when it is back', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.instance.connectToWhatsapp();
  await number.update('open');
  number.database.up = false;
  await number.changeCreds({ nextPreKeyId: 31 });
  await number.elapse();
  number.database.up = true;
  await number.elapse();
  assert.equal(number.savedCreds().nextPreKeyId, 31);
  assert.equal(number.timers.length, 0, 'nothing left to repeat');
});

test('T1: a save that keeps failing backs off, stops with an error and is not forgotten', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const errors = [];
  number.instance.logger = Object.assign(new quietLogger(), { error: (message) => errors.push(message) });
  await number.instance.connectToWhatsapp();
  await number.update('open');
  number.database.readOnly = true;
  await number.changeCreds({ nextPreKeyId: 31 });
  const delays = [];
  while (number.timers.length && delays.length < 50) {
    assert.equal(errors.length, 0);
    delays.push(number.timers[0].ms);
    await number.retry();
  }
  assert.deepEqual(delays, [3000, 6000, 12000, 24000, 48000, 60000, 60000, 60000, 60000, 60000]);
  assert.equal(errors.length, 1);
  assert.match(errors[0], /NOT saved/);

  number.database.readOnly = false;
  await number.close(428);
  await number.retry();
  assert.equal(number.savedCreds().nextPreKeyId, 31, 'the next connection saves before it loads');
  assert.equal(number.instance.instance.authState.state.creds.nextPreKeyId, 31);
});

test('T1: an old save that ends late does not hide that the newest one failed', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.instance.connectToWhatsapp();
  await number.update('open');
  const ends = [];
  number.instance.instance.authState.saveCreds = () => new Promise((resolve, reject) => ends.push({ resolve, reject }));
  await number.changeCreds({ nextPreKeyId: 31 });
  await number.changeCreds({ nextPreKeyId: 61 });
  assert.equal(ends.length, 2);
  ends[1].reject(new Error('write refused'));
  await tick();
  ends[0].resolve();
  await tick();
  assert.equal(number.timers.length, 1, 'the newest is going to be saved again');
  number.timers.shift().run();
  assert.equal(ends.length, 3);
});

test('T1: an old save that lands after a newer one does not leave the old credentials', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const { database } = number;
  await number.instance.connectToWhatsapp();
  await number.update('open');
  const land = async (n) => {
    database.held[n]();
    await tick();
  };
  const state = () => [number.savedCreds().nextPreKeyId, number.instance.hasUnsavedCreds];

  database.readOnly = true;
  await number.changeCreds({ nextPreKeyId: 31 });
  database.readOnly = false;
  database.held = [];
  number.retry(); // The repeat, slow to land
  await tick();
  await number.changeCreds({ nextPreKeyId: 61 });
  assert.deepEqual(state(), [undefined, true]);
  await land(1);
  assert.deepEqual(state(), [61, false]);
  await land(0);
  assert.deepEqual(state(), [31, true], 'the row went back, and that is known');
  assert.equal(database.held.length, 3, 'one more save is on its way');
  await land(2);
  assert.deepEqual(state(), [61, false]);

  // In order, a newer save still on its way is no reason to save again
  await number.changeCreds({ nextPreKeyId: 91 });
  await number.changeCreds({ nextPreKeyId: 121 });
  await land(3);
  assert.deepEqual(state(), [91, true]);
  await land(4);
  assert.deepEqual(state(), [121, false]);
  assert.equal(database.held.length, 5);
  assert.equal(number.timers.length, 0, 'nothing left to repeat');
});

test('T1: a save that never answers is repeated, and does no harm if it lands later', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  const { database } = number;
  const warnings = [];
  number.instance.logger = Object.assign(new quietLogger(), { warn: (message) => warnings.push(message) });
  await number.instance.connectToWhatsapp();
  await number.update('open');
  const delays = () => number.timers.map(({ ms }) => ms);

  database.held = [];
  await number.changeCreds({ nextPreKeyId: 31 });
  assert.deepEqual(delays(), [30_000]);
  number.retry();
  await tick();
  assert.deepEqual(delays(), [3000], 'the usual back-off');
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /not saved/);
  assert.equal(number.instance.hasUnsavedCreds, true);

  const [abandoned] = database.held;
  database.held = null;
  await number.retry();
  await number.changeCreds({ nextPreKeyId: 61 });
  assert.equal(number.savedCreds().nextPreKeyId, 61);
  abandoned();
  await tick();
  assert.equal(number.savedCreds().nextPreKeyId, 61);
  assert.equal(number.instance.hasUnsavedCreds, false);
  assert.equal(number.timers.length, 0);
});

test('T1: a connection that waits for a save that never answers fails and is tried again', async () => {
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
  await number.instance.connectToWhatsapp();
  await number.update('open');
  number.database.readOnly = true;
  await number.changeCreds({ nextPreKeyId: 31 });
  number.database.readOnly = false;
  number.database.held = [];
  const connecting = assert.rejects(number.instance.connectToWhatsapp(), 'instead of waiting for ever');
  await tick();
  assert.deepEqual(
    number.timers.map(({ ms }) => ms),
    [30_000],
  );
  await number.elapse();
  await connecting;
  assert.deepEqual(number.effects, ['connect'], 'no second socket');
  number.database.held = null;
  await number.elapse();
  assert.equal(number.savedCreds().nextPreKeyId, 31);
});

test('T1: a save that lands during or after a logout brings nothing back', async () => {
  for (const action of ['logout', 'deleteInstance']) {
    const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
    const { database } = number;
    await number.instance.connectToWhatsapp();
    await number.update('open');
    const held = (database.held = []);
    await number.changeCreds({ nextPreKeyId: 31 });
    await number.changeCreds({ nextPreKeyId: 61 });
    await number.changeCreds({ nextPreKeyId: 91 });
    held[2]();
    await tick();
    number.sockets.at(-1).logout = async () => {
      held[1]();
      await tick();
      held[0]();
      await tick();
    };
    await number.api[action]({ instanceName: 'numero_a' });
    await tick();
    await number.elapse();
    await tick();
    assert.equal(held.length, 3, `no save starts after a ${action}`);
    assert.equal(database.session, null, action);
  }

  // The same process pairs the number again, and only then a save of the erased session lands
  const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net', qrCount: 1 });
  const { database } = number;
  await number.instance.connectToWhatsapp();
  await number.update('open');
  const held = (database.held = []);
  await number.changeCreds({ nextPreKeyId: 31 });
  database.held = null;
  await number.close(401);
  await tick();
  await number.instance.connectToWhatsapp();
  const again = { me: { id: 'paired again' }, account: { details: 'signed at the new pairing' } };
  await number.changeCreds(again);
  held[0]();
  await tick();
  assert.deepEqual(number.savedCreds(), again);
});

test('T1: a number logged out or deleted while its save is being repeated leaves no session', async () => {
  for (const action of ['logout', 'deleteInstance']) {
    const number = connection({ creds: PAIRED, wuid: '1@s.whatsapp.net' });
    await number.instance.connectToWhatsapp();
    await number.update('open');
    number.database.readOnly = true;
    await number.changeCreds({ nextPreKeyId: 31 });
    assert.equal(number.timers.length, 1, 'a save is pending');
    number.database.readOnly = false;
    await number.api[action]({ instanceName: 'numero_a' });
    await tick();
    await number.elapse();
    await tick();
    assert.equal(number.database.session, null, action);
  }
});

test('T2: a server that cannot list the instances at first loads them when the database answers', async () => {
  const number = connection({ creds: PAIRED });
  number.database.failingListings = 4;
  await number.restart();
  assert.deepEqual(number.effects, ['connect'], 'one connection, no exit');
  assert.deepEqual(number.waits, [2000, 4000, 8000, 16000]);
  const { instance } = await number.api.connectionState({ instanceName: 'numero_a' });
  assert.ok(instance.state, 'the API knows the instance');
});

test('T2: a server that never lists the instances ends with an error code', async () => {
  const number = connection({ creds: PAIRED });
  number.database.up = false;
  await number.restart();
  assert.deepEqual(number.effects, ['exit 1']);
});

test('T2: a server that lists the instances at once does not wait', async () => {
  const number = connection({ creds: PAIRED });
  await number.restart();
  assert.deepEqual(number.effects, ['connect']);
  assert.deepEqual(number.waits, []);
});

test('T4: a deleted message reaches the webhook with its key as Baileys gave it', async () => {
  const stored = { id: 'row', key: { id: 'sent', remoteJid: '5@s.whatsapp.net', fromMe: false }, status: 'READ' };
  for (const key of [
    { id: 'sent', remoteJid: '1:7@lid', fromMe: false, participant: '2:3@lid' },
    { id: 'sent', remoteJid: '1@lid', fromMe: false },
  ]) {
    const number = messaging({ stored });
    await number.receive('messages.update', [{ key: { ...key }, update: { message: null } }]);
    assert.deepEqual(number.sent('messages.delete'), [{ ...key, status: 'DELETED' }]);
    assert.equal(number.updates[0].messageId, 'row', 'the stored message is still found');
  }
});

// An attempt whose upgrade was refused, as the outside sees it: 'connecting' and nothing else
async function stuck(creds = PAIRED) {
  const number = connection({ creds });
  number.instance.stateConnection = { state: 'close' };
  number.upgradeRefused = true;
  await number.instance.connectToWhatsapp();
  await number.sockets.at(-1).receive({ 'connection.update': { connection: 'connecting' } });
  await number.instance.eventProcessingQueue;
  return number;
}

test('T5: a connection that neither opens nor closes is ended and tried again', async () => {
  const number = await stuck();
  assert.deepEqual(
    number.timers.map(({ ms }) => ms),
    [60_000],
    'twice the limit of the library',
  );
  await number.retry();
  await number.instance.eventProcessingQueue;
  assert.ok(number.sockets.at(-1).ended);
  const { instance } = await number.api.connectionState({ instanceName: 'numero_a' });
  assert.equal(instance.state, 'close');
  assert.deepEqual(
    number.timers.map(({ ms }) => ms),
    [3000],
    'only the retry is left',
  );
  number.upgradeRefused = false;
  await number.retry();
  assert.deepEqual(number.effects, ['connect', 'connect'], 'and no logout');
  assert.equal(number.timers.length, 0, 'an open WebSocket has no limit');
});

test('T5: an attempt that closes by itself or is logged out or deleted leaves no limit behind', async () => {
  const closed = await stuck();
  await closed.sockets.at(-1).closeWith(new Boom('refused', { statusCode: 428 }));
  await closed.instance.eventProcessingQueue;
  assert.deepEqual(
    closed.timers.map(({ ms }) => ms),
    [3000],
    'only the retry',
  );
  for (const action of ['logout', 'deleteInstance']) {
    const number = await stuck();
    await number.api[action]({ instanceName: 'numero_a' });
    await tick();
    assert.equal(number.timers.length, 0, action);
  }
});

test('T5: nothing runs against someone who is pairing by QR code', async () => {
  const number = connection({ creds: {} });
  await number.instance.connectToWhatsapp();
  assert.equal(number.timers.length, 0, 'the limit ended when the WebSocket opened, before any QR');
});

test('T5: an instance that never paired and gets stuck is free to ask for a QR again', async () => {
  const number = await stuck({});
  await number.retry();
  await number.instance.eventProcessingQueue;
  const { instance } = await number.api.connectionState({ instanceName: 'numero_a' });
  assert.equal(instance.state, 'close', "'connecting' would refuse a new connect");
  assert.equal(number.timers.length, 0);
});

// The real version lookup. `cache` is what Redis does, `online` whether WhatsApp answers, with
// `page`, and `secondSource` what Baileys' own lookup does.
// Limits run out at once; `waited` adds them up, so it is how long a stuck lookup would take.
function versionLookup({ cache, online, page = '"client_revision":222', secondSource }) {
  const lookup = { waited: 0, engines: 0, fetches: 0 };
  const expire = (run, ms) => {
    lookup.waited += ms;
    setImmediate(run);
  };
  const never = () => new Promise(() => {});
  const engine = { get: never, set: never, ...cache };
  const { fetchLatestWaWebVersion } = loadTs(
    'src/utils/fetchLatestWaWebVersion.ts',
    {
      axios: {
        default: {
          get: (_url, { signal }) => {
            lookup.fetches++;
            if (online) return Promise.resolve({ data: page });
            return new Promise((_, reject) => signal?.addEventListener('abort', () => reject(signal.reason)));
          },
        },
      },
      baileys: {
        DEFAULT_CONNECTION_CONFIG: { version: [2, 3000, 111] },
        fetchLatestBaileysVersion: secondSource ?? never,
      },
      '../api/services/cache.service': loadTs('src/api/services/cache.service.ts', {
        '@config/logger.config': { Logger: quietLogger },
      }),
      '../cache/cacheengine': {
        CacheEngine: class {
          constructor() {
            lookup.engines++;
          }
          getEngine() {
            return engine;
          }
        },
      },
      '../config/env.config': { configService: { get: () => ({}) } },
    },
    undefined,
    {
      setTimeout: expire,
      AbortSignal: {
        timeout: (ms) => {
          const controller = new AbortController();
          expire(() => controller.abort(), ms);
          return controller.signal;
        },
      },
    },
  );
  lookup.run = async () => {
    const stuck = new Promise((resolve) => setTimeout(resolve, 300, { version: ['no answer'] }));
    return [...(await Promise.race([fetchLatestWaWebVersion({}), stuck])).version].join('.');
  };
  return lookup;
}

test('R5: with the cache and the internet down the version lookup falls back in time', async () => {
  const lookup = versionLookup({ online: false });
  assert.equal(await lookup.run(), '2.3000.111', 'the version Baileys ships');
  assert.ok(lookup.waited < 8000, `answers in ${lookup.waited} ms, before a health check gives up`);
});

test('R5: with only the cache down the version still comes from WhatsApp', async () => {
  const lookup = versionLookup({ online: true });
  for (let n = 0; n < 3; n++) assert.equal(await lookup.run(), '2.3000.222');
  assert.equal(lookup.engines, 1, 'repeated health checks do not open one cache client each');
});

test('R5: a healthy cache still answers without a fetch', async () => {
  const cached = { version: [2, 3000, 333], isLatest: true };
  const lookup = versionLookup({ cache: { get: async () => cached }, online: true });
  assert.equal(await lookup.run(), '2.3000.333');
  assert.equal(lookup.fetches, 0);
});

test('R5: the bundled version is used only until the second source answers again', async () => {
  const slow = () => new Promise(() => {});
  // What Baileys returns when its own fetch fails
  const failed = async () => ({ version: [2, 3000, 111], isLatest: false, error: new Error('refused') });
  const answers = async () => ({ version: [2, 3000, 999], isLatest: true });
  for (const whatsapp of [{ online: false }, { online: true, page: 'no revision here' }]) {
    for (const down of [slow, failed]) {
      const redis = new Map();
      const cache = { get: async (key) => redis.get(key), set: async (key, value) => redis.set(key, value) };
      let second = down;
      const lookup = versionLookup({ ...whatsapp, cache, secondSource: () => second() });
      assert.equal(await lookup.run(), '2.3000.111', 'the version Baileys ships');
      second = answers;
      assert.equal(await lookup.run(), '2.3000.999');
      second = down;
      assert.equal(await lookup.run(), '2.3000.999', 'a real answer is still cached');
    }
  }
});

// ---------------------------------------------------------------- D1

const STORAGE = 'src/api/integrations/storage/s3/libs/minio.server.ts';
const MINUTE = 60_000;

// The storage module with the real minio client, against a local server in the place of the bucket.
// `answer` is what the ECS address answers: it can be changed during the test.
async function storage(t, { env = { AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: '/v2/credentials/id' }, keys = {} } = {}) {
  const s = { now: Date.now(), asked: [], requests: [], logs: [], answer: null };
  s.role = (name, minutes = 360) => ({
    RoleArn: 'role',
    AccessKeyId: `key-${name}`,
    SecretAccessKey: `secret-${name}`,
    Token: `token-${name}`,
    Expiration: new Date(s.now + minutes * MINUTE).toISOString(),
  });
  s.answer = () => s.role('a');
  const server = createServer((req, res) => {
    let size = 0;
    req.on('data', (chunk) => (size += chunk.length));
    req.on('end', () => {
      s.requests.push({ method: req.method, url: req.url, headers: req.headers, size });
      res.setHeader('etag', '"etag"');
      // What a role that only reads and writes files gets for anything else
      res.statusCode = s.allowed(req) ? 200 : 403;
      res.end(s.allowed(req) ? '' : '<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>');
    });
  });
  s.allowed = (req) => req.method === 'PUT' && /^\/bucket\/evolution-api\/[^?]+$/.test(req.url);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const config = {
    ENABLE: true,
    ENDPOINT: '127.0.0.1',
    PORT: server.address().port,
    USE_SSL: false,
    BUCKET_NAME: 'bucket',
    REGION: 'region-1',
    SKIP_POLICY: true,
    ...keys,
  };
  const log = (level) => (value) => s.logs.push(`${level} ${value?.stack ?? value}`);
  s.load = async () => {
    Object.assign(
      s,
      loadTs(
        STORAGE,
        {
          path: require('node:path').posix,
          '@config/env.config': { ConfigService: class { get = () => config; } },
          '@config/logger.config': {
            Logger: class {
              info = log('info');
              warn = log('warn');
              error = log('error');
            },
          },
          '@exceptions': { BadRequestException: class extends Error {} },
        },
        undefined,
        {
          process: { env },
          AbortSignal,
          Date: { now: () => s.now, parse: Date.parse },
          fetch: async (url) => {
            s.asked.push(url);
            const body = await s.answer();
            return { ok: !body.status, status: body.status ?? 200, json: async () => body };
          },
        },
      ),
    );
    await settle(() => s.logs.length > 0);
  };
  s.upload = (name = 'photo.jpg', file = Buffer.from('file')) =>
    s.uploadFile(name, file, file.length, { 'Content-Type': 'image/jpeg' });
  await s.load();
  return s;
}

const signedBy = (url) => new URL(url).searchParams.get('X-Amz-Security-Token');

test('D1: without a fixed key the upload and the signed URL use the role of the task', async (t) => {
  const s = await storage(t);
  assert.deepEqual(s.asked, ['http://169.254.170.2/v2/credentials/id']);
  assert.equal(s.requests.length, 0, 'the start does not list or create the bucket');
  assert.deepEqual(s.logs, ['info S3 Bucket bucket - ON (task role)']);

  assert.equal((await s.upload()).etag, 'etag');
  const [put] = s.requests;
  assert.equal(put.headers['x-amz-security-token'], 'token-a');
  assert.match(put.headers.authorization, /Credential=key-a\//);

  const url = await s.getObjectUrl('photo.jpg');
  assert.equal(signedBy(url), 'token-a', 'S3 refuses a URL signed by a role without its token');
  assert.match(new URL(url).searchParams.get('X-Amz-Credential'), /^key-a\//);
});

test('D1: a file above 64 MB goes in one PUT, without listing the bucket', async (t) => {
  const s = await storage(t);
  const size = 65 * 1024 * 1024;
  assert.equal((await s.upload('video.mp4', Buffer.alloc(size))).etag, 'etag');
  assert.deepEqual(
    s.requests.map((request) => [request.method, request.size]),
    [['PUT', size]],
  );
});

test('D1: new credentials are used within a minute, with one read for parallel messages', async (t) => {
  const s = await storage(t);
  s.answer = () => s.role('b');
  assert.equal(signedBy(await s.getObjectUrl('photo.jpg')), 'token-a');
  assert.equal(s.asked.length, 1, 'not one read per message');
  s.now += MINUTE;
  const urls = await Promise.all([1, 2, 3].map(() => s.getObjectUrl('photo.jpg')));
  assert.deepEqual(urls.map(signedBy), ['token-b', 'token-b', 'token-b']);
  assert.equal(s.asked.length, 2);
});

test('D1: a failed renewal keeps the valid credentials, and fails only after they expire', async (t) => {
  const s = await storage(t);
  s.answer = () => ({ status: 500 });
  for (let n = 0; n < 5; n++) {
    s.now += MINUTE;
    assert.equal(signedBy(await s.getObjectUrl('photo.jpg')), 'token-a');
  }
  assert.equal(s.logs.filter((line) => line.startsWith('warn')).length, 1, 'one line, not one a minute');

  s.now += 355 * MINUTE - 10_000;
  assert.equal(signedBy(await s.getObjectUrl('photo.jpg')), 'token-a');
  s.now += 10_000;
  await assert.rejects(s.getObjectUrl('photo.jpg'), /HTTP 500/);
  assert.equal(s.asked.length, 8, 'it asks again as soon as they expire');
  const asked = s.asked.length;
  assert.match((await s.upload()).message, /HTTP 500/, 'the upload returns the error, as before');
  assert.equal(s.asked.length, asked, 'a failure is not repeated for every message');
  assert.equal(s.requests.length, 0);

  s.answer = () => s.role('c');
  s.now += 5_000;
  assert.equal(signedBy(await s.getObjectUrl('photo.jpg')), 'token-c', 'it recovers alone');
  assert.ok(!s.logs.join().includes('secret-'), 'no secret in the log');
});

test('D1: with a fixed key nothing changes, even on ECS', async (t) => {
  const s = await storage(t, { keys: { ACCESS_KEY: 'fixed', SECRET_KEY: 'fixed-secret' } });
  assert.equal((await s.upload()).etag, 'etag');
  assert.equal(s.asked.length, 0);
  assert.deepEqual(
    s.requests.slice(0, 2).map((request) => `${request.method} ${request.url}`),
    ['GET /', 'PUT /bucket'],
    'the start still looks for the bucket',
  );
  assert.match(s.requests.at(-1).headers.authorization, /Credential=fixed\//);
  assert.equal(signedBy(await s.getObjectUrl('photo.jpg')), null);
});
