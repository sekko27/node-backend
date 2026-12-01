import {DependencyContainer, inject, injectAll, singleton} from "tsyringe";
import cron from "node-cron";
import {socket, Socket} from "zeromq/v5-compat";
import {Subject, Subscription} from "rxjs";
import {filter, map} from "rxjs/operators";
import {ObjectId} from "bson";
import {
    DI_CONTAINER,
    IJob,
    IJobTask,
    IMessageBridge,
    ISocketMessage,
    JOB,
    JobParams,
    JobScheduleRange,
    JobScheduleTime,
    SocketParams,
    Type
} from "../common-types";
import {
    colorize,
    ConsoleColor,
    getConstructorName,
    getType,
    isArray,
    isObject,
    jsonHighlight,
    promiseTimeout
} from "../utils";
import {Configuration} from "./configuration";
import {Logger} from "./logger";

type ZmqSocketName = "apiPush" | "apiPull" | "workerPush" | "workerPull";

@singleton()
export class JobManager {

    protected jobTypes: Type<IJob>[];
    protected jobs: { [name: string]: (jobParams: JobParams, uniqueId: string) => Promise<any> };
    protected messages: Subject<ISocketMessage>;

    protected apiPush: Promise<Socket>;
    protected apiPull: Promise<Socket>;
    protected workerPush: Promise<Socket>;
    protected workerPull: Promise<Socket>;

    protected readonly zmqStats = {
        apiPush: {
            queued: 0,
            pending: 0,
            failed: 0,
            sent: 0,
            received: 0,
            lastSentAt: 0,
            lastReceivedAt: 0
        },
        apiPull: {
            sent: 0,
            received: 0,
            lastSentAt: 0,
            lastReceivedAt: 0
        },
        workerPush: {
            queued: 0,
            pending: 0,
            failed: 0,
            sent: 0,
            received: 0,
            lastSentAt: 0,
            lastReceivedAt: 0
        },
        workerPull: {
            sent: 0,
            received: 0,
            lastSentAt: 0,
            lastReceivedAt: 0
        }
    };

    protected zmqDiagnosticsTimer: NodeJS.Timeout;

    readonly maxTimeout: number;

    constructor(readonly config: Configuration,
                readonly logger: Logger,
                @inject(DI_CONTAINER) readonly container: DependencyContainer,
                @injectAll(JOB) jobTypes: Type<IJob>[]) {
        this.jobTypes = jobTypes || [];
        this.jobs = this.jobTypes.reduce((res, jobType) => {
            const jobName = getConstructorName(jobType);
            res[jobName] = (jobParams: JobParams, uniqueId: string) => {
                const job = this.resolveJobInstance(jobType, jobParams, uniqueId);
                const messageBridge: IMessageBridge = {
                    sendMessage: (message: string, params?: SocketParams) => {
                        Promise.resolve().then(() => {
                            return this.sendSocketMessage("workerPush", [
                                message,
                                JSON.stringify({...params, uniqueId})
                            ]);
                        }).catch(e => {
                            this.logger.log("job-manager", `ZMQ workerPush send failed: ${e.message}`);
                        });
                    }
                };
                messageBridge.sendMessage(`job-started`, {name: jobName});
                return job.process(messageBridge);
            }
            return res;
        }, {});
        this.messages = new Subject<ISocketMessage>();
        this.maxTimeout = this.config.resolve("jobTimeout");

        this.startZmqDiagnostics();
    }

    on(message: string, cb: (params: SocketParams) => any): Subscription {
        return this.messages
            .pipe(filter(t => t.message === message))
            .pipe(map(t => t.params)).subscribe(cb);
    }

    async process(jobType: Type<IJob>, params: JobParams = {}): Promise<any> {
        let instance: IJob = null;
        try {
            instance = this.resolveJobInstance(jobType, params);
        } catch (e) {
            const jobName = getConstructorName(jobType);
            throw new Error(`Can't resolve params for job: ${jobName}, with params: ${JSON.stringify(params)}. Reason: ${e}`);
        }
        return instance.process();
    }

    async enqueueWithName(name: string, params: JobParams = {}): Promise<string> {
        return this.sendToWorkers(this.tryResolveFromName(name, params), params);
    }

    async enqueue(jobType: Type<IJob>, params: JobParams = {}): Promise<string> {
        return this.sendToWorkers(this.tryResolveAndInit(jobType, params), params);
    }

    schedule(minute: JobScheduleTime, hour: JobScheduleTime, dayOfMonth: JobScheduleTime, month: JobScheduleTime, dayOfWeek: JobScheduleTime, jobType: Type<IJob>, params: JobParams = {}): IJobTask {
        const expression = [minute, hour, dayOfMonth, month, dayOfWeek].map(t => {
            if (isObject(t)) {
                const range = t as JobScheduleRange;
                return `${range.min || 0}-${range.max || 0}`;
            }
            if (isArray(t)) {
                return t.join(",");
            }
            return `${t}`;
        }).join(" ");
        const jobName = getConstructorName(jobType);
        if (!cron.validate(expression)) {
            this.logger.log("job-manager", `Can't schedule the task: '${jobName}' because time expression is invalid.`);
            return null;
        }
        return cron.schedule(expression, () => {
            this.enqueue(jobType, params).catch(e => {
                this.logger.log("job-manager", `Can't enqueue job: '${jobName}' because: ${e}`);
            });
        });
    }

    async startProcessing(): Promise<void> {
        const host = this.config.resolve("zmqRemoteHost");
        const pushHost = `${host}:${this.config.resolve("zmqBackPort")}`;
        const pullHost = `${host}:${this.config.resolve("zmqPort")}`;
        this.workerPush = this.workerPush || this.connectSocket("workerPush", "push", pushHost);
        this.workerPull = this.workerPull || this.connectSocket("workerPull", "pull", pullHost).then(sock => {
            sock.on("message", async (name: Buffer, args: Buffer, uniqId: Buffer) => {

                this.zmqStats.workerPull.received++;
                this.zmqStats.workerPull.lastReceivedAt = Date.now();

                try {
                    const jobName = name.toString("utf8");
                    const jobParams = JSON.parse(args.toString("utf8")) as JobParams;
                    const uniqueId = uniqId?.toString("utf8");

                    console.time(uniqueId);
                    console.timeLog(uniqueId, `Started working on background job: ${colorize(jobName, ConsoleColor.FgCyan)} with args: \n${jsonHighlight(jobParams)}\n\n`);

                    try {
                        await Promise.race([this.jobs[jobName](jobParams, uniqueId), promiseTimeout(this.maxTimeout, true)]);
                        console.timeLog(uniqueId, `Finished working on background job: ${colorize(jobName, ConsoleColor.FgCyan)}\n\n`);
                    } catch (e) {
                        console.timeLog(uniqueId, `Background job failed: ${colorize(jobName, ConsoleColor.FgRed)}\n${e}\n\n`);
                    }
                    console.timeEnd(uniqueId);
                } catch (e) {
                    this.logger.log("job-manager", `Failed to start job: ${e.message}`);
                }
            });
            return sock;
        });

        try {
            await Promise.all([this.workerPush, this.workerPull]);
        } catch (e) {
            this.logger.log("job-manager", `ZMQ worker initialization failed: ${e.message}`);
            throw e;
        }
    }

    tryResolve(jobType: Type<IJob>, params: JobParams): string {
        const jobName = getConstructorName(jobType);
        if (!this.jobs[jobName]) {
            throw `Can't find job with name: ${jobName} so it can't be enqueued!`;
        }
        try {
            this.resolveJobInstance(jobType, params);
        } catch (e) {
            throw `Can't resolve params for job: ${jobName}, with params: ${JSON.stringify(params)}. Reason: ${e}`;
        }
        return jobName;
    }

    protected tryResolveFromName(jobName: string, params: JobParams) {
        const jobType = this.jobTypes.find(type => {
            return getConstructorName(type) == jobName;
        });
        if (!jobType) {
            throw `Can't find job type with name: ${jobName} so it can't be enqueued!`;
        }
        return this.tryResolveAndInit(jobType, params);
    }

    protected tryResolveAndInit(jobType: Type<IJob>, params: JobParams) {
        const jobName = this.tryResolve(jobType, params);
        this.apiPush = this.apiPush || this.bindSocket(
            "apiPush", "push", `tcp://0.0.0.0:${this.config.resolve("zmqPort")}`
        );

        this.apiPull = this.apiPull || this.bindSocket(
            "apiPull", "pull", `tcp://0.0.0.0:${this.config.resolve("zmqBackPort")}`
        ).then(sock => {
            sock.on("message", (name: Buffer, args?: Buffer) => {

                this.zmqStats.apiPull.received++;
                this.zmqStats.apiPull.lastReceivedAt = Date.now();

                const message = name.toString("utf8");
                const params = JSON.parse(args?.toString("utf8") || "{}") as JobParams;
                const paramTypes = Object.keys(params).reduce((res, key) => {
                    res[key] = getType(params[key]);
                    return res;
                }, {});
                this.logger.log("job-manager", `Received a message from worker: "${colorize(message, ConsoleColor.FgCyan)}" with args: ${jsonHighlight(paramTypes)}\n\n`);
                this.messages.next({message, params});
            });
            return sock;
        });
        return jobName;
    }

    protected createSocket(name: ZmqSocketName, type: "push" | "pull"): Socket {
        const sock = socket(type);
        sock.setsockopt("heartbeat_ivl", 5_000);
        sock.setsockopt("heartbeat_timeout", 15_000);
        sock.setsockopt("heartbeat_ttl", 15_000);
        sock.on("error", (error: Error) => {
            this.logger.log("job-manager", `ZMQ ${name} error: ${error.message}`);
        });
        [
            "connect", "connect_delay", "connect_retry", "listen", "bind_error",
            "accept", "accept_error", "close", "close_error", "disconnect"
        ].forEach(event => {
            sock.on(event, (value: number, address: string, error?: Error) => {
                this.logger.log(
                    "job-manager",
                    `ZMQ ${name} ${event}: ${address}` +
                    (value === undefined ? "" : ` (value=${value})`) +
                    (error ? `: ${error.message}` : "")
                );
            });
        });
        sock.monitor();
        return sock;
    }

    protected bindSocket(name: ZmqSocketName, type: "push" | "pull", address: string): Promise<Socket> {
        return new Promise((resolve, reject) => {
            const sock = this.createSocket(name, type);
            sock.bind(address, (error?: Error) => {
                if (error) {
                    this.logger.log("job-manager", `ZMQ ${name} bind failed at ${address}: ${error.message}`);
                    sock.close();
                    reject(error);
                    return;
                }
                this.logger.log("job-manager", `ZMQ ${name} bound to: ${address}`);
                resolve(sock);
            });
        });
    }

    protected async connectSocket(name: ZmqSocketName, type: "push" | "pull", address: string): Promise<Socket> {
        const sock = this.createSocket(name, type);
        try {
            sock.connect(address);
            this.logger.log("job-manager", `ZMQ ${name} connecting to: ${address}`);
            return sock;
        } catch (e) {
            sock.close();
            throw e;
        }
    }

    protected async sendSocketMessage(name: "apiPush" | "workerPush", frames: string[]): Promise<void> {
        const stats = this.zmqStats[name];
        stats.queued++;
        stats.pending++;
        try {
            const sock = await this[name];
            await new Promise<void>((resolve, reject) => {
                sock.send(frames, 0, (error?: Error) => {
                    if (error) {
                        reject(error);
                        return;
                    }
                    resolve();
                });
            });
            stats.sent++;
            stats.lastSentAt = Date.now();
        } catch (e) {
            stats.failed++;
            throw e;
        } finally {
            stats.pending--;
        }
    }

    protected resolveJobInstance(jobType: Type<IJob>, params: JobParams, uniqueId: string = "") {
        const container = this.container.createChildContainer();
        Object.keys(params).map((name) => {
            container.register(name, {useValue: params[name]});
        });
        container.register("uniqueId", {useValue: uniqueId});
        container.register(jobType, jobType);
        return container.resolve(jobType) as IJob;
    }

    protected async sendToWorkers(jobName: string, params: JobParams) {
        const uniqueId = new ObjectId().toHexString();

        try {
            await Promise.all([this.apiPush, this.apiPull]);
            await this.sendSocketMessage("apiPush", [jobName, JSON.stringify(params), uniqueId]);
        } catch (e) {
            this.logger.log(
                "job-manager",
                `ZMQ API PUSH send failed: ${e.message}`
            );
            throw e;
        }

        return uniqueId;
    }

    protected startZmqDiagnostics(): void {
        this.zmqDiagnosticsTimer = setInterval(() => {
            const now = Date.now();

            const age = (timestamp: number): string => {
                if (!timestamp) {
                    return "never";
                }

                return `${Math.round((now - timestamp) / 1000)}s ago`;
            };

            this.logger.log(
                "job-manager",
                [
                    "ZMQ diagnostics:",
                    `apiPush(queued=${this.zmqStats.apiPush.queued}, pending=${this.zmqStats.apiPush.pending}, failed=${this.zmqStats.apiPush.failed}, sentToZmq=${this.zmqStats.apiPush.sent}, lastSent=${age(this.zmqStats.apiPush.lastSentAt)})`,
                    `apiPull(received=${this.zmqStats.apiPull.received}, lastReceived=${age(this.zmqStats.apiPull.lastReceivedAt)})`,
                    `workerPush(queued=${this.zmqStats.workerPush.queued}, pending=${this.zmqStats.workerPush.pending}, failed=${this.zmqStats.workerPush.failed}, sentToZmq=${this.zmqStats.workerPush.sent}, lastSent=${age(this.zmqStats.workerPush.lastSentAt)})`,
                    `workerPull(received=${this.zmqStats.workerPull.received}, lastReceived=${age(this.zmqStats.workerPull.lastReceivedAt)})`
                ].join(" | ")
            );
        }, 30_000);

        this.zmqDiagnosticsTimer.unref?.();
    }
}
