const archiver = require('archiver');
const { resolveArchiveEntries } = require('./fileService');
const { HttpError } = require('./httpError');

function buildManifest(entries, builtAt) {
  const lines = [
    'Потоковый ZIP-архив node-streams-lab',
    `Дата сборки (UTC): ${builtAt}`,
    `Файлов упаковано: ${entries.length}`,
    '',
    'Состав архива:',
    ...entries.map((entry, index) => `${index + 1}. ${entry.name} (${entry.size} байт)`),
    '',
    'Служебный файл manifest.txt сгенерирован на лету и не существует на диске.',
    '',
  ];
  return lines.join('\n');
}

/**
 * Создаёт ZIP-поток archiver и направляет его напрямую в HTTP-ответ.
 * Никакие временные архивы на диск не записываются.
 */
function streamArchive(res, entries) {
  return new Promise((resolve, reject) => {
    const builtAt = new Date().toISOString();
    const archive = archiver('zip', { zlib: { level: 9 } });
    let settled = false;
    let responseFinished = false;

    const removeResponseListeners = () => {
      res.off('finish', onFinish);
      res.off('close', onClose);
      res.off('error', onResponseError);
    };

    const succeed = () => {
      if (settled) return;
      settled = true;
      removeResponseListeners();
      resolve();
    };

    const fail = (error) => {
      if (settled) return;
      settled = true;
      removeResponseListeners();
      if (!res.destroyed && !res.writableEnded) {
        // Уничтожаем ответ без передачи error, чтобы не вызвать необработанное
        // событие 'error' у уже отписанного HTTP-потока. Исходная ошибка
        // передаётся вызывающему коду через reject(error).
        res.destroy();
      }
      reject(error);
    };

    function onFinish() {
      responseFinished = true;
      succeed();
    }

    function onClose() {
      if (!responseFinished) {
        // Клиент закрыл соединение, не дождавшись конца архива.
        // Немедленно прекращаем чтение исходных файлов и генерацию ZIP.
        console.warn('[archive] Клиент прервал загрузку — вызываем archive.abort().');
        archive.abort();
        fail(
          new HttpError(499, 'Клиент прервал загрузку архива до её завершения.', {
            code: 'CLIENT_ABORTED',
          }),
        );
      }
    }

    function onResponseError(error) {
      fail(error);
    }

    // Ошибки архиватора не должны стать unhandled 'error' и уронить процесс.
    archive.on('warning', (error) => {
      fail(error);
    });
    archive.on('error', (error) => {
      fail(error);
    });

    res.on('finish', onFinish);
    res.on('close', onClose);
    res.on('error', onResponseError);

    // Все проверки уже выполнены до этой точки, поэтому заголовки можно отправлять.
    res.status(200);
    res.set({
      'Content-Type': 'application/zip',
      'Content-Disposition': 'attachment; filename="bundle.zip"',
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff',
    });

    // archiver — поток; подключаем его напрямую к HTTP-ответу.
    archive.pipe(res);

    // Виртуальный файл существует только в архиве, на диске его нет.
    archive.append(buildManifest(entries, builtAt), { name: 'manifest.txt' });

    for (const entry of entries) {
      archive.file(entry.fullPath, { name: entry.name });
    }

    // Без finalize() поток никогда не завершится и загрузка зависнет.
    archive.finalize().catch(fail);
  });
}

/**
 * Полный сценарий GET /api/archive.
 * 1) привести query.files к массиву; 2) проверить пустой список;
 * 3) проверить ВСЕ пути и существование файлов до отправки заголовков;
 * 4) только после успешной проверки запустить потоковую сборку ZIP.
 */
async function handleArchiveDownload(req, res, filesDirectory) {
  const entries = await resolveArchiveEntries(filesDirectory, req.query.files);
  await streamArchive(res, entries);
}

module.exports = {
  buildManifest,
  streamArchive,
  handleArchiveDownload,
};
