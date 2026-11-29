import { parseArgs } from 'node:util';
import { Store } from './store.js';
import { createHttpServer } from './http.js';

interface CliOptions {
  port: number;
  dataDir: string;
  quotaBytes: number;
}

function parseCli(argv: string[]): CliOptions {
  const { values } = parseArgs({
    args: argv,
    options: {
      port: { type: 'string', default: '8080' },
      'data-dir': { type: 'string', default: './data' },
      'quota-bytes': { type: 'string', default: String(1024 * 1024 * 1024) },
      help: { type: 'boolean', default: false },
    },
    strict: true,
  });

  if (values.help) {
    process.stdout.write(
      [
        '本机 HTTP 对象存储',
        '',
        '用法: npm start -- [选项]',
        '  --port <端口>             监听端口（默认 8080）',
        '  --data-dir <目录>         数据目录（默认 ./data）',
        '  --quota-bytes <字节数>    全局限额（默认 1GiB）',
        '  --help                    显示帮助',
        '',
      ].join('\n'),
    );
    process.exit(0);
  }

  const port = Number(values.port);
  const quotaBytes = Number(values['quota-bytes']);
  if (!Number.isSafeInteger(port) || port < 0 || port > 65535) {
    throw new Error(`端口非法：${values.port}`);
  }
  if (!Number.isSafeInteger(quotaBytes) || quotaBytes < 0) {
    throw new Error(`配额非法：${values['quota-bytes']}`);
  }
  return { port, dataDir: values['data-dir'] as string, quotaBytes };
}

async function main(): Promise<void> {
  const opts = parseCli(process.argv.slice(2));
  const store = await Store.open(opts.dataDir, opts.quotaBytes);
  const { server, close } = createHttpServer(store);

  await new Promise<void>((resolve) => server.listen(opts.port, resolve));
  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : opts.port;
  process.stdout.write(
    `对象存储已启动: port=${actualPort} data-dir=${opts.dataDir} quota=${opts.quotaBytes} 字节\n`,
  );
  process.stdout.write(`配额快照: ${JSON.stringify(store.quotaSnapshot())}\n`);

  let closing = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (closing) return;
    closing = true;
    process.stdout.write(`\n收到 ${signal}，正在关闭…\n`);
    try {
      await close();
      process.exit(0);
    } catch (err) {
      process.stderr.write(`关闭失败: ${(err as Error).message}\n`);
      process.exit(1);
    }
  };
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  process.stderr.write(`启动失败: ${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
  process.exit(1);
});
