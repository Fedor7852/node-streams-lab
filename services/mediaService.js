const fs = require('node:fs');
const path = require('node:path');
const { once } = require('node:events');
const { pipeline } = require('node:stream/promises');
const { resolveSafePath } = require('./pathService');
const { listRegularFiles } = require('./fileService');
const { HttpError } = require('./httpError');

// Открытый Range bytes=start- отдаёт не больше 1 МиБ за один ответ.
// Явно указанный клиентом конец bytes=start-end уважается (с ограничением размером файла).
const CHUNK_SIZE = 1024 * 1024;

const MIME_TYPES = Object.freeze({
  '.mp4': 'video/mp4',
  '.m4v': 'video/mp4',
  '.webm': 'video/webm',
  '.mov': 'video/quicktime',
  '.mp3': 'audio/mpeg',
  '.m4a': 'audio/mp4',
  '.ogg': 'audio/ogg',
  '.wav': 'audio/wav',
});

function getMimeType(filename) {
  return MIME_TYPES[path.extname(filename).toLowerCase()] || 'application/octet-stream';
}

/**
 * Разбирает одиночный заголовок Range вида "bytes=START-" или
 * "bytes=START-END". Диапазон включительный с обеих сторон.
 * Возвращает null для любого некорректного или неудовлетворимого диапазона.
 */
function parseRangeHeader(rangeHeader, fileSize) {
  if (typeof rangeHeader !== 'string') {
    return null;
  }

  const match = /^bytes=(\d+)-(\d*)$/.exec(rangeHeader.trim());
  if (!match) {
    return null;
  }

  const start = Number(match[1]);
  const requestedEnd = match[2] ? Number(match[2]) : start + CHUNK_SIZE - 1;

  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(requestedEnd) ||
    start >= fileSize ||
    requestedEnd < start
  ) {
    return null;
  }

  const end = Math.min(requestedEnd, fileSize - 1);
  if (end < start) {
    return null;
  }

  return { start, end };
}

function isClientDisconnect(error) {
  return (
    error &&
    ['ERR_STREAM_PREMATURE_CLOSE', 'ERR_STREAM_DESTROYED', 'ECONNRESET', 'EPIPE'].includes(
      error.code,
    )
  );
}

async function listMediaFiles(mediaDirectory) {
  const files = await listRegularFiles(mediaDirectory);
  return files.map((file) => {
    const mimeType = getMimeType(file.name);
    return {
      ...file,
      mimeType,
      kind: mimeType.startsWith('audio/') ? 'audio' : 'video',
    };
  });
}

/**
 * Потоково отдаёт медиафайл: 200 целиком либо 206 для Range.
 * Файл никогда не читается в память целиком. pipeline() связывает
 * файловый ReadStream с HTTP-ответом и уничтожает поток при обрыве клиента.
 */
async function streamMediaFile(req, res, mediaDirectory) {
  const filename = req.params.filename;
  const filePath = resolveSafePath(mediaDirectory, filename);
  let stats;

  try {
    stats = await fs.promises.stat(filePath);
  } catch (error) {
    if (error.code === 'ENOENT' || error.code === 'ENOTDIR') {
      throw new HttpError(404, `Медиафайл «${filename}» не найден.`, {
        code: 'MEDIA_NOT_FOUND',
        cause: error,
      });
    }
    throw error;
  }

  if (!stats.isFile()) {
    throw new HttpError(404, `Медиафайл «${filename}» не найден.`, {
      code: 'MEDIA_NOT_FOUND',
    });
  }

  const fileSize = stats.size;
  const mimeType = getMimeType(filename);
  const rangeHeader = req.headers.range;
  let range = null;

  if (rangeHeader !== undefined) {
    range = parseRangeHeader(rangeHeader, fileSize);
    if (!range) {
      res
        .status(416)
        .set({
          'Content-Range': `bytes */${fileSize}`,
          'Accept-Ranges': 'bytes',
        })
        .end();
      return { status: 416 };
    }
  }

  const isPartial = range !== null;
  const start = isPartial ? range.start : 0;
  const end = isPartial ? range.end : Math.max(fileSize - 1, 0);
  const contentLength = fileSize === 0 ? 0 : end - start + 1;

  // Для пустого файла без Range нельзя передавать end: -1 в createReadStream.
  const source =
    fileSize === 0
      ? fs.createReadStream(filePath)
      : fs.createReadStream(filePath, { start, end });

  // Дожидаемся открытия файла до отправки заголовков: ошибку открытия ещё
  // можно превратить в корректный HTTP-статус.
  try {
    await once(source, 'open');
  } catch (error) {
    if (error.code === 'ENOENT') {
      throw new HttpError(404, `Медиафайл «${filename}» не найден.`, {
        code: 'MEDIA_NOT_FOUND',
        cause: error,
      });
    }
    throw error;
  }

  res.status(isPartial ? 206 : 200);
  res.set({
    'Accept-Ranges': 'bytes',
    'Content-Type': mimeType,
    'Content-Length': String(contentLength),
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
  });

  if (isPartial) {
    res.set('Content-Range', `bytes ${start}-${end}/${fileSize}`);
  }

  try {
    // pipeline сам обрабатывает backpressure и закрывает файловый дескриптор
    // при завершении, ошибке или обрыве соединения клиентом.
    await pipeline(source, res);
  } catch (error) {
    if (isClientDisconnect(error) || res.destroyed) {
      // Закрытие вкладки/отмена загрузки — штатная ситуация, не ошибка сервера.
      return { status: isPartial ? 206 : 200, aborted: true };
    }
    throw error;
  }

  return { status: isPartial ? 206 : 200, aborted: false };
}

module.exports = {
  CHUNK_SIZE,
  MIME_TYPES,
  getMimeType,
  parseRangeHeader,
  listMediaFiles,
  streamMediaFile,
  isClientDisconnect,
};
