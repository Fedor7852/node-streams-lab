const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const zlib = require('node:zlib');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { performance } = require('node:perf_hooks');
const { pipeline } = require('node:stream/promises');

const ROOT_DIR = __dirname;
const TMP_DIR = path.join(ROOT_DIR, 'tmp');
const BIG_LOG = path.join(TMP_DIR, 'big.log');
const BUFFER_GZ = path.join(TMP_DIR, 'big-buffer.gz');
const STREAM_GZ = path.join(TMP_DIR, 'big-stream.gz');

const MiB = 1024 * 1024;
const TARGET_BYTES = 64 * MiB; // 64 МиБ > требуемых 50 МБ

const toMb = (bytes) => bytes / MiB;
const formatMb = (bytes) => toMb(bytes).toFixed(2);

// ---------------------------------------------------------------------------
// Шаг 1. Генерация большого текстового файла через createWriteStream.
// Если write() вернул false, ждём событие 'drain' — это ручной контроль
// backpressure, чтобы не переполнить внутренний буфер WriteStream.
// ---------------------------------------------------------------------------
function makeLogLine(index) {
  const timestamp = new Date(Date.UTC(2026, 0, 1) + index * 125).toISOString();
  const requestId = String(index + 1).padStart(8, '0');
  const level = ['INFO', 'DEBUG', 'WARN'][index % 3];
  return `${timestamp} ${level.padEnd(5)} service=http-gateway worker=${String((index % 8) + 1).padStart(2, '0')} request_id=${requestId} method=GET path=/api/stream/demo.mp4 status=206 bytes_sent=1048576 duration_ms=${(index % 47) + 1} message="stream chunk processed successfully"\n`;
}

async function generateBigLog(filePath, targetBytes) {
  await fsp.mkdir(path.dirname(filePath), { recursive: true });
  const destination = fs.createWriteStream(filePath, { highWaterMark: 64 * 1024 });

  let writtenBytes = 0;
  let lineCount = 0;

  try {
    while (writtenBytes < targetBytes) {
      const line = makeLogLine(lineCount);
      writtenBytes += Buffer.byteLength(line, 'utf8');
      lineCount += 1;

      if (!destination.write(line)) {
        // Источник быстрее диска: приостанавливаем цикл до освобождения буфера.
        await once(destination, 'drain');
      }
    }

    destination.end();
    await once(destination, 'finish');
  } catch (error) {
    destination.destroy();
    throw error;
  }

  return { writtenBytes, lineCount };
}

// ---------------------------------------------------------------------------
// Шаг 2. Буферизация в одном изолированном процессе.
// readFile целиком помещает файл в Buffer в куче, gzipSync сжимает его
// синхронно, writeFile записывает результат.
// ---------------------------------------------------------------------------
async function runBufferWorker(sourcePath, destinationPath) {
  const rssBefore = process.memoryUsage().rss;
  const startedAt = performance.now();

  const sourceBuffer = await fsp.readFile(sourcePath);
  const rssAfterRead = process.memoryUsage().rss;

  const compressed = zlib.gzipSync(sourceBuffer);
  const rssAfterGzip = process.memoryUsage().rss;

  await fsp.writeFile(destinationPath, compressed);
  const rssAfterWrite = process.memoryUsage().rss;

  const durationMs = performance.now() - startedAt;
  const rssPeak = Math.max(rssBefore, rssAfterRead, rssAfterGzip, rssAfterWrite);

  return {
    mode: 'buffer',
    rssBefore,
    rssAfterRead,
    rssAfterGzip,
    rssAfterWrite,
    rssPeak,
    durationMs,
    inputBytes: sourceBuffer.length,
    gzSize: compressed.length,
  };
}

// ---------------------------------------------------------------------------
// Шаг 3. Потоковое сжатие в другом изолированном процессе.
// Файл проходит цепочку Readable -> Gzip(Transform) -> Writable через pipeline.
// Пиковый RSS дополнительно опрашиваем таймером, пока работает event loop.
// ---------------------------------------------------------------------------
async function runStreamWorker(sourcePath, destinationPath) {
  const rssBefore = process.memoryUsage().rss;
  let rssPeak = rssBefore;

  const sampler = setInterval(() => {
    rssPeak = Math.max(rssPeak, process.memoryUsage().rss);
  }, 5);

  const startedAt = performance.now();
  try {
    await pipeline(
      fs.createReadStream(sourcePath),
      zlib.createGzip(),
      fs.createWriteStream(destinationPath),
    );
  } finally {
    clearInterval(sampler);
  }
  const durationMs = performance.now() - startedAt;
  const rssAfter = process.memoryUsage().rss;
  rssPeak = Math.max(rssPeak, rssAfter);
  const { size: gzSize } = await fsp.stat(destinationPath);

  return {
    mode: 'stream',
    rssBefore,
    rssAfter,
    rssPeak,
    durationMs,
    gzSize,
  };
}

// Запускает режим замера в отдельном дочернем процессе, чтобы большой Buffer
// буферизации не искажал стартовый RSS потокового замера.
function runWorker(mode, sourcePath, destinationPath) {
  return new Promise((resolve, reject) => {
    const child = spawn(
      process.execPath,
      [__filename, `--worker=${mode}`, sourcePath, destinationPath],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );

    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code !== 0) {
        reject(new Error(`Дочерний процесс ${mode} завершился с кодом ${code}: ${stderr}`));
        return;
      }
      try {
        resolve(JSON.parse(stdout));
      } catch (error) {
        reject(new Error(`Не удалось прочитать замер ${mode}: ${error.message}`));
      }
    });
  });
}

function printBufferResult(result) {
  console.log('\n[2/3] БУФЕРИЗАЦИЯ: readFile + gzipSync + writeFile');
  console.log(`      RSS до чтения:             ${formatMb(result.rssBefore)} МБ`);
  console.log(`      RSS после readFile:        ${formatMb(result.rssAfterRead)} МБ`);
  console.log(`      RSS после gzipSync:        ${formatMb(result.rssAfterGzip)} МБ`);
  console.log(`      RSS после writeFile:       ${formatMb(result.rssAfterWrite)} МБ`);
  console.log(`      ПИКОВЫЙ RSS:               ${formatMb(result.rssPeak)} МБ`);
  console.log(`      Прирост пикового RSS:      ${formatMb(result.rssPeak - result.rssBefore)} МБ`);
  console.log(`      Время сжатия:              ${result.durationMs.toFixed(1)} мс`);
  console.log(`      Размер big-buffer.gz:      ${formatMb(result.gzSize)} МБ (${result.gzSize} байт)`);
}

function printStreamResult(result) {
  console.log('\n[3/3] ПОТОКИ: pipeline(createReadStream -> createGzip -> createWriteStream)');
  console.log(`      RSS до запуска:            ${formatMb(result.rssBefore)} МБ`);
  console.log(`      ПИКОВЫЙ RSS:               ${formatMb(result.rssPeak)} МБ`);
  console.log(`      RSS после завершения:      ${formatMb(result.rssAfter)} МБ`);
  console.log(`      Прирост пикового RSS:      ${formatMb(result.rssPeak - result.rssBefore)} МБ`);
  console.log(`      Время сжатия:              ${result.durationMs.toFixed(1)} мс`);
  console.log(`      Размер big-stream.gz:      ${formatMb(result.gzSize)} МБ (${result.gzSize} байт)`);
}

async function main() {
  console.log('='.repeat(72));
  console.log(`BENCHMARK ПОТОКОВ: БУФЕРИЗАЦИЯ ПРОТИВ PIPELINE | Node.js ${process.version}`);
  console.log('='.repeat(72));

  console.log(`\n[1/3] ГЕНЕРАЦИЯ: tmp/big.log (цель — не менее ${formatMb(TARGET_BYTES)} МиБ)`);
  const generationStartedAt = performance.now();
  const generated = await generateBigLog(BIG_LOG, TARGET_BYTES);
  const generationMs = performance.now() - generationStartedAt;
  const sourceStats = await fsp.stat(BIG_LOG);

  if (sourceStats.size < 50 * MiB) {
    throw new Error(`Файл big.log слишком мал: ${sourceStats.size} байт.`);
  }

  console.log(
    `      Создано: ${formatMb(sourceStats.size)} МиБ (${sourceStats.size.toLocaleString('ru-RU')} байт), ` +
      `строк: ${generated.lineCount.toLocaleString('ru-RU')}`,
  );
  console.log(`      Время генерации: ${generationMs.toFixed(1)} мс (createWriteStream + drain)`);

  // Каждый режим запускается в собственном чистом процессе, иначе Buffer от
  // буферизации остался бы в куче и завышал стартовый RSS потокового замера.
  const bufferResult = await runWorker('buffer', BIG_LOG, BUFFER_GZ);
  const streamResult = await runWorker('stream', BIG_LOG, STREAM_GZ);

  printBufferResult(bufferResult);
  printStreamResult(streamResult);

  if (bufferResult.gzSize !== streamResult.gzSize) {
    throw new Error(
      `Размеры .gz не совпадают: buffer=${bufferResult.gzSize}, stream=${streamResult.gzSize}`,
    );
  }

  // Контрольная распаковка: оба архива должны восстанавливать исходный размер.
  for (const archivePath of [BUFFER_GZ, STREAM_GZ]) {
    const restored = zlib.gunzipSync(await fsp.readFile(archivePath));
    if (restored.length !== sourceStats.size) {
      throw new Error(`Архив ${path.basename(archivePath)} восстановился неверно.`);
    }
  }

  const peakDifference = bufferResult.rssPeak - streamResult.rssPeak;
  const peakSavedPercent = (peakDifference / bufferResult.rssPeak) * 100;
  const deltaDifference =
    bufferResult.rssPeak -
    bufferResult.rssBefore -
    (streamResult.rssPeak - streamResult.rssBefore);

  console.log('\n' + '-'.repeat(72));
  console.log('ИТОГ СРАВНЕНИЯ');
  console.log('-'.repeat(72));
  console.log(
    `Буферизация: пиковый RSS ${formatMb(bufferResult.rssPeak)} МБ, ` +
      `прирост ${formatMb(bufferResult.rssPeak - bufferResult.rssBefore)} МБ, ` +
      `время ${bufferResult.durationMs.toFixed(1)} мс`,
  );
  console.log(
    `Потоки:      пиковый RSS ${formatMb(streamResult.rssPeak)} МБ, ` +
      `прирост ${formatMb(streamResult.rssPeak - streamResult.rssBefore)} МБ, ` +
      `время ${streamResult.durationMs.toFixed(1)} мс`,
  );
  console.log(
    `Разница пикового RSS: ${peakDifference >= 0 ? '+' : ''}${formatMb(peakDifference)} МБ ` +
      `(потоки ниже на ${peakSavedPercent.toFixed(1)}%)`,
  );
  console.log(
    `Разница прироста RSS: ${deltaDifference >= 0 ? '+' : ''}${formatMb(deltaDifference)} МБ ` +
      '(буферизация минус потоки)',
  );
  console.log(
    `Оба .gz созданы и совпадают по размеру: ДА (${bufferResult.gzSize.toLocaleString('ru-RU')} байт)`,
  );
  console.log(`Контрольная gunzip-распаковка: ДА (исходный размер ${sourceStats.size.toLocaleString('ru-RU')} байт)`);
  console.log(`Файлы бенчмарка: ${path.relative(ROOT_DIR, TMP_DIR)}${path.sep}{big.log,big-buffer.gz,big-stream.gz}`);
}

const workerArgument = process.argv.find((argument) => argument.startsWith('--worker='));

if (workerArgument) {
  const mode = workerArgument.split('=')[1];
  const [, , , sourcePath, destinationPath] = process.argv;

  (async () => {
    if (mode === 'buffer') {
      return runBufferWorker(sourcePath, destinationPath);
    }
    if (mode === 'stream') {
      return runStreamWorker(sourcePath, destinationPath);
    }
    throw new Error(`Неизвестный режим замера: ${mode}`);
  })()
    .then((result) => {
      process.stdout.write(JSON.stringify(result));
    })
    .catch((error) => {
      console.error(error);
      process.exitCode = 1;
    });
} else {
  main().catch((error) => {
    console.error('\nОшибка benchmark.js:');
    console.error(error);
    process.exitCode = 1;
  });
}
