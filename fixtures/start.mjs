import { spawn } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { access, copyFile, mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const project = fileURLToPath(new URL('../', import.meta.url));
const host = '127.0.0.1';
const apiPort = 18080;
const bootstrap = `${host}:19092`;
const controller = `${host}:19093`;
const topic = 'qa.orders.v1';
const archiveVersion = '4.1.1';

export function createFixtureServer(publish) {
    const events = new Map();
    return createServer(async (request, response) => {
        const respond = (status, payload, headers = {}) => {
            response.writeHead(status, { 'Content-Type': 'application/json', ...headers });
            response.end(payload === undefined ? undefined : JSON.stringify(payload));
        };
        const { method, url = '' } = request;

        if (method === 'GET' && url === '/health') {
            respond(200, { rest: 'ready', kafka: publish ? 'ready' : 'disabled' });
            return;
        }
        if (method === 'POST' && (url === '/events' || url === '/fixtures/kafka')) {
            let event;
            try {
                const chunks = [];
                let size = 0;
                for await (const chunk of request) {
                    size += chunk.length;
                    if (size <= 8192) chunks.push(chunk);
                }
                if (size > 8192) {
                    respond(413, { error: 'BODY_TOO_LARGE' });
                    return;
                }
                event = JSON.parse(Buffer.concat(chunks).toString('utf8'));
            } catch {
                respond(400, { error: 'INVALID_JSON' });
                return;
            }

            if (!validEvent(event)) {
                respond(400, { error: 'INVALID_EVENT' });
                return;
            }
            if (url === '/fixtures/kafka') {
                if (!publish) {
                    respond(503, { error: 'KAFKA_NOT_CONFIGURED' });
                    return;
                }
                try {
                    await publish(event);
                    respond(202, { eventId: event.eventId });
                } catch (error) {
                    console.error(error.message);
                    respond(502, { error: 'KAFKA_PUBLISH_FAILED' });
                }
                return;
            }
            if (events.has(event.eventId)) {
                respond(409, { error: 'EVENT_ALREADY_EXISTS' });
                return;
            }
            events.set(event.eventId, event);
            respond(201, event, { Location: `/events/${event.eventId}` });
            return;
        }

        const eventRoute = /^\/events\/([\w-]+)$/.exec(url);
        if (eventRoute && (method === 'GET' || method === 'DELETE')) {
            const event = events.get(eventRoute[1]);
            if (!event) {
                respond(404, { error: 'EVENT_NOT_FOUND' });
            } else if (method === 'DELETE') {
                events.delete(event.eventId);
                respond(204);
            } else {
                respond(200, event);
            }
            return;
        }
        respond(404, { error: 'ROUTE_NOT_FOUND' });
    });
}

function validEvent(event) {
    return event && typeof event.eventId === 'string' &&
        /^[\w-]{1,80}$/.test(event.eventId) && event.eventType === 'ORDER_CREATED' &&
        typeof event.orderId === 'string' && event.orderId.length > 0 &&
        Number.isSafeInteger(event.amount) && event.amount > 0 && event.currency === 'IDR';
}

async function startKafka(kafkaHome) {
    const libs = join(kafkaHome, 'libs');
    const clientJar = `kafka-clients-${archiveVersion}.jar`;
    await access(join(libs, clientJar));
    const drivers = join(project, 'Drivers');
    await mkdir(drivers, { recursive: true });
    await copyFile(join(libs, clientJar), join(drivers, clientJar));

    const runtime = join(project, '.runtime');
    await mkdir(runtime, { recursive: true });
    const instance = await mkdtemp(join(runtime, 'kafka-'));
    const serverConfig = join(instance, 'server.properties');
    const dataDirectory = join(instance, 'data').replaceAll('\\', '/');
    await writeFile(serverConfig, [
        'process.roles=broker,controller', 'node.id=1',
        `controller.quorum.voters=1@${controller}`,
        `listeners=PLAINTEXT://${bootstrap},CONTROLLER://${controller}`,
        `advertised.listeners=PLAINTEXT://${bootstrap}`,
        'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
        'inter.broker.listener.name=PLAINTEXT', 'controller.listener.names=CONTROLLER',
        `log.dirs=${dataDirectory}`,
        'offsets.topic.replication.factor=1', 'transaction.state.log.replication.factor=1',
        'transaction.state.log.min.isr=1', 'group.initial.rebalance.delay.ms=0',
        'auto.create.topics.enable=false', 'num.partitions=1', 'log.retention.hours=1', ''
    ].join('\n'));
    const adminConfig = join(instance, 'admin.properties');
    await writeFile(adminConfig, 'default.api.timeout.ms=35000\nrequest.timeout.ms=8000\n');
    const java = process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin', 'java') : 'java';
    const javaArgs = ['-cp', join(libs, '*')];

    async function run(main, args, input) {
        const child = spawn(java, [...javaArgs, main, ...args], { cwd: kafkaHome, windowsHide: true });
        const completed = once(child, 'close');
        let stdout = '';
        let stderr = '';
        child.stdout.on('data', chunk => { stdout += chunk.toString(); });
        child.stderr.on('data', chunk => { stderr += chunk.toString(); });
        child.stdin.on('error', error => { stderr += error.message; });
        child.stdin.end(input);
        const [code] = await completed;
        if (code !== 0) throw new Error(`${main} exited ${code}: ${(stderr || stdout).trim()}`);
        return stdout.trim();
    }

    const storageTool = 'kafka.tools.StorageTool';
    const clusterId = (await run(storageTool, ['random-uuid'])).split(/\r?\n/).at(-1);
    await run(storageTool, ['format', '-t', clusterId, '-c', serverConfig]);

    const logPath = join(instance, 'broker.log');
    const log = createWriteStream(logPath);
    const broker = spawn(java, [...javaArgs, '-Xms256m', '-Xmx512m', 'kafka.Kafka', serverConfig], {
        cwd: kafkaHome, stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true
    });
    broker.stdout.pipe(log, { end: false });
    broker.stderr.pipe(log, { end: false });
    broker.on('close', () => log.end());
    process.once('exit', () => broker.kill());
    const brokerExited = once(broker, 'close').then(([code]) => {
        throw new Error(`Kafka broker exited ${code}. See ${logPath}`);
    });
    await Promise.race([
        brokerExited,
        run('org.apache.kafka.tools.TopicCommand', [
            '--bootstrap-server', bootstrap, '--command-config', adminConfig, '--create',
            '--if-not-exists', '--topic', topic, '--partitions', '1', '--replication-factor', '1'
        ])
    ]);
    console.log(`Kafka ready at ${bootstrap}, topic ${topic}`);

    return event => run('org.apache.kafka.tools.ConsoleProducer', [
        '--bootstrap-server', bootstrap, '--topic', topic, '--sync', '--property', 'parse.key=true',
        '--producer-property', 'acks=all', '--producer-property', 'request.timeout.ms=5000',
        '--producer-property', 'delivery.timeout.ms=10000', '--producer-property', 'max.block.ms=5000'
    ], `${event.eventId}\t${JSON.stringify(event)}\n`);
}

async function main() {
    const argument = process.argv[2];
    if (!argument) throw new Error('Usage: node fixtures/start.mjs <Kafka 4.1.1 folder | --rest-only>');
    const publish = argument === '--rest-only' ? null : await startKafka(resolve(argument));
    const server = createFixtureServer(publish);
    server.listen(apiPort, host);
    await once(server, 'listening');
    console.log(`REST fixture ready at http://${host}:${apiPort}`);
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    main().catch(error => {
        console.error(error.message);
        process.exit(1);
    });
}
