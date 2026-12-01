require("reflect-metadata");
const assert = require("node:assert/strict");
const {EventEmitter} = require("node:events");
const {readFileSync} = require("node:fs");
const net = require("node:net");
const {setTimeout: delay, setImmediate: nextTurn} = require("node:timers/promises");
const {test} = require("node:test");
const {pathToFileURL} = require("node:url");
const ts = require("typescript");
const {container} = require("tsyringe");
const zmq = require("zeromq/v5-compat");

// Preserve import.meta.url when loading the library's TypeScript as CommonJS.
require.extensions[".ts"] = (module, filename) => {
    const result = ts.transpileModule(readFileSync(filename, "utf8"), {
        compilerOptions: {
            module: ts.ModuleKind.CommonJS,
            target: ts.ScriptTarget.ES2020,
            esModuleInterop: true,
            experimentalDecorators: true,
            emitDecoratorMetadata: true
        },
        transformers: {
            before: [context => source => ts.visitNode(source, function visit(node) {
                if (ts.isPropertyAccessExpression(node) &&
                    ts.isMetaProperty(node.expression) && node.name.text === "url") {
                    return ts.factory.createStringLiteral(pathToFileURL(filename).href);
                }
                return ts.visitEachChild(node, visit, context);
            })]
        }
    });
    module._compile(result.outputText, filename);
};

const {JobManager} = require("../src/services/job-manager.ts");

class ProbeJob {
    async process(messaging) {
        messaging.sendMessage("probe-reply");
    }
}

function createManager(t, overrides = {}) {
    const logs = [];
    const values = {
        jobTimeout: 100,
        zmqPort: 0,
        zmqBackPort: 0,
        zmqRemoteHost: "tcp://127.0.0.1",
        ...overrides
    };
    const manager = new JobManager(
        {resolve: name => values[name]},
        {log: (_tag, message) => logs.push(message)},
        container.createChildContainer(),
        [ProbeJob]
    );
    t.after(async () => {
        clearInterval(manager.zmqDiagnosticsTimer);
        const sockets = await Promise.allSettled([
            manager.apiPush, manager.apiPull, manager.workerPush, manager.workerPull
        ]);
        for (const result of sockets) {
            if (result.status === "fulfilled" && result.value && !result.value.closed) {
                result.value.setsockopt(zmq.ZMQ_LINGER, 0);
                result.value.close();
            }
        }
    });
    return {manager, logs};
}

async function waitFor(predicate, timeout = 5_000) {
    const deadline = Date.now() + timeout;
    while (!predicate()) {
        assert.ok(Date.now() < deadline, `Condition not met within ${timeout}ms`);
        await delay(25);
    }
}

async function listen(server) {
    await new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(0, "127.0.0.1", resolve);
    });
    return server.address().port;
}

async function createProxy(t, targetPort) {
    const sockets = new Set();
    const errors = [];
    let blocked = false;
    const server = net.createServer(client => {
        const target = net.connect(targetPort, "127.0.0.1");
        for (const sock of [client, target]) {
            sockets.add(sock);
            sock.on("close", () => sockets.delete(sock));
            sock.on("error", error => {
                if (error.code !== "ECONNRESET") {
                    errors.push(error);
                }
                client.destroy();
                target.destroy();
            });
        }
        client.on("data", data => {
            if (!blocked) target.write(data);
        });
        target.on("data", data => {
            if (!blocked) client.write(data);
        });
        client.on("close", () => target.destroy());
        target.on("close", () => client.destroy());
    });
    t.after(async () => {
        for (const sock of sockets) sock.destroy();
        await new Promise(resolve => server.close(resolve));
        assert.deepEqual(errors, []);
    });
    return {
        port: await listen(server),
        block: value => { blocked = value; }
    };
}

function socketPort(sock) {
    return Number(new URL(sock.getsockopt(zmq.ZMQ_LAST_ENDPOINT)).port);
}

test("enqueue waits for the send callback and accounts for asynchronous success and failure", async t => {
    const {manager, logs} = createManager(t);
    const callbacks = [];
    const sock = {
        send: (frames, flags, cb) => callbacks.push({frames, flags, cb}),
        setsockopt() {},
        close() {}
    };
    manager.apiPush = Promise.resolve(sock);
    manager.apiPull = Promise.resolve(sock);

    let settled = false;
    const success = manager.sendToWorkers("ProbeJob", {value: 42}).then(id => {
        settled = true;
        return id;
    });
    await nextTurn();
    assert.equal(settled, false);
    assert.equal(manager.zmqStats.apiPush.pending, 1);
    assert.equal(manager.zmqStats.apiPush.sent, 0);
    assert.equal(manager.zmqStats.apiPush.lastSentAt, 0);
    const first = callbacks.shift();
    first.cb();
    const uniqueId = await success;
    assert.deepEqual(first.frames, ["ProbeJob", '{"value":42}', uniqueId]);
    assert.equal(manager.zmqStats.apiPush.sent, 1);
    assert.ok(manager.zmqStats.apiPush.lastSentAt > 0);

    const failure = manager.sendToWorkers("ProbeJob", {});
    const error = new Error("asynchronous send failure");
    const rejected = assert.rejects(failure, error);
    await nextTurn();
    callbacks.shift().cb(error);
    await rejected;
    assert.equal(manager.zmqStats.apiPush.queued, 2);
    assert.equal(manager.zmqStats.apiPush.pending, 0);
    assert.equal(manager.zmqStats.apiPush.sent, 1);
    assert.equal(manager.zmqStats.apiPush.failed, 1);
    assert.ok(logs.some(line => line.includes(error.message)));
});

test("enqueue rejects when either API port cannot bind", async t => {
    for (const portName of ["zmqPort", "zmqBackPort"]) {
        await t.test(portName, async t => {
            const occupied = net.createServer();
            const port = await listen(occupied);
            t.after(() => new Promise(resolve => occupied.close(resolve)));
            const {manager, logs} = createManager(t, {[portName]: port});
            await assert.rejects(manager.enqueue(ProbeJob), {code: "EADDRINUSE"});
            assert.equal(manager.zmqStats.apiPush.queued, 0);
            assert.ok(logs.some(line => line.includes("bind failed")));
        });
    }
});

test("worker initialization failures reject instead of reporting success", async t => {
    const {manager, logs} = createManager(t);
    const error = new Error("invalid worker endpoint");
    const sockets = [];
    t.mock.method(zmq, "socket", () => {
        const sock = new EventEmitter();
        sock.setsockopt = () => sock;
        sock.monitor = () => sock;
        sock.connect = () => { throw error; };
        sock.close = () => { sock.closed = true; };
        sockets.push(sock);
        return sock;
    });
    await assert.rejects(manager.startProcessing(), error);
    assert.ok(logs.some(line => line.includes("worker initialization failed")));
    assert.equal(sockets.length, 2);
    assert.ok(sockets.every(sock => sock.closed));
    sockets[0].emit("error", new Error("socket error"));
    assert.ok(logs.some(line => line.includes("workerPush error: socket error")));
});

test("worker message send failures are logged and counted", async t => {
    const {manager, logs} = createManager(t);
    manager.workerPush = Promise.resolve({
        send: (_frames, _flags, cb) => setImmediate(() => cb(new Error("worker send failure"))),
        setsockopt() {},
        close() {}
    });
    await manager.jobs.ProbeJob({}, "test-job");
    await waitFor(() => manager.zmqStats.workerPush.failed === 2);
    assert.equal(manager.zmqStats.workerPush.pending, 0);
    assert.equal(manager.zmqStats.workerPush.sent, 0);
    assert.equal(logs.filter(line => line.includes("worker send failure")).length, 2);
});

test("both ZMQ channels recover from silent packet loss without restarting managers", {
    timeout: 90_000
}, async t => {
    const {manager: api, logs: apiLogs} = createManager(t);
    const replies = [];
    const subscription = api.on("probe-reply", params => replies.push(params));
    t.after(() => subscription.unsubscribe());
    const firstEnqueue = api.enqueue(ProbeJob);
    const [apiPush, apiPull] = await Promise.all([api.apiPush, api.apiPull]);
    const jobsProxy = await createProxy(t, socketPort(apiPush));
    const eventsProxy = await createProxy(t, socketPort(apiPull));
    const {manager: worker, logs: workerLogs} = createManager(t, {
        zmqPort: jobsProxy.port,
        zmqBackPort: eventsProxy.port
    });
    await worker.startProcessing();
    const firstId = await firstEnqueue;
    await waitFor(() => replies.some(params => params.uniqueId === firstId));

    jobsProxy.block(true);
    eventsProxy.block(true);
    try {
        await waitFor(() =>
            ["apiPush", "apiPull"].every(name =>
                apiLogs.some(line => line.includes(`ZMQ ${name} disconnect:`))) &&
            ["workerPush", "workerPull"].every(name =>
                workerLogs.some(line => line.includes(`ZMQ ${name} disconnect:`))),
        25_000);
    } finally {
        jobsProxy.block(false);
        eventsProxy.block(false);
    }

    let recoveredId;
    let sendError;
    api.enqueue(ProbeJob).then(id => { recoveredId = id; }, error => { sendError = error; });
    await waitFor(() => recoveredId || sendError, 45_000);
    assert.ifError(sendError);
    await waitFor(() => replies.some(params => params.uniqueId === recoveredId));
    assert.notEqual(firstId, recoveredId);
    assert.equal(api.zmqStats.apiPush.sent, 2);
    assert.equal(worker.zmqStats.workerPull.received, 2);
    assert.equal(worker.zmqStats.workerPush.sent, 4);
    assert.equal(api.zmqStats.apiPull.received, 4);
    assert.ok(workerLogs.some(line => line.includes(" connect_retry:")));
});
