const path = require('node:path');
const express = require('express');
const { listFilesForDownload } = require('./services/fileService');
const { listMediaFiles, streamMediaFile, isClientDisconnect } = require('./services/mediaService');
const { handleArchiveDownload } = require('./services/archiveService');

const PUBLIC_DIR = path.resolve(__dirname, 'public');
const MEDIA_DIR = path.resolve(__dirname, 'media');
const FILES_DIR = path.resolve(__dirname, 'files');

const app = express();
app.disable('x-powered-by');

// Статические файлы веб-интерфейса: GET / отдаёт public/index.html.
app.use(
  express.static(PUBLIC_DIR, {
    index: 'index.html',
    redirect: false,
    maxAge: 0,
  }),
);

// Список медиа для плеера: имя, размер, MIME-тип и вид (video/audio).
app.get('/api/media', async (req, res) => {
  const media = await listMediaFiles(MEDIA_DIR);
  res.set('Cache-Control', 'no-store').json(media);
});

// Список обычных файлов для архиватора: только { name, size }.
app.get('/api/files', async (req, res) => {
  const files = await listFilesForDownload(FILES_DIR);
  res.set('Cache-Control', 'no-store').json(files);
});

// HTTP-стриминг медиа: 200 целиком / 206 Partial Content для Range /
// 416 при некорректном диапазоне / 400 при попытке Path Traversal / 404 если нет файла.
app.get('/api/stream/:filename', async (req, res) => {
  await streamMediaFile(req, res, MEDIA_DIR);
});

// Потоковый ZIP: GET /api/archive?files=a.txt&files=b.json.
app.get('/api/archive', async (req, res) => {
  await handleArchiveDownload(req, res, FILES_DIR);
});

// Единый JSON-ответ для неизвестных API-маршрутов.
app.use('/api', (req, res) => {
  res.status(404).json({ error: 'Маршрут API не найден.' });
});

// Централизованная обработка ошибок. Пока заголовки не отправлены, клиент
// получает корректный JSON со статусом 400/404/416/500. После отправки
// заголовков (например, при ошибке чтения посреди ZIP) ответ обрывается.
app.use((error, req, res, next) => {
  if (res.headersSent) {
    if (error.code !== 'CLIENT_ABORTED' && !isClientDisconnect(error)) {
      console.error('Ошибка потока после отправки заголовков:', error);
    }
    if (!res.writableEnded && !res.destroyed) {
      res.destroy();
    }
    return;
  }

  if (error.code === 'CLIENT_ABORTED' || res.destroyed) {
    return;
  }

  const statusCode =
    Number.isInteger(error.statusCode) && error.statusCode >= 400 && error.statusCode < 600
      ? error.statusCode
      : 500;

  if (statusCode >= 500) {
    console.error('Внутренняя ошибка сервера:', error);
  }

  res.status(statusCode).json({
    error: statusCode >= 500 ? 'Внутренняя ошибка сервера.' : error.message,
  });
});

if (require.main === module) {
  const HOST = process.env.HOST || '127.0.0.1';
  const PORT = Number(process.env.PORT) || 3000;
  const server = app.listen(PORT, HOST, () => {
    console.log(`Медиа- и файловый шлюз запущен: http://${HOST}:${PORT}`);
    console.log(`Медиа: /api/stream/:filename | Файлы: /api/files | Архив: /api/archive`);
  });

  const shutdown = (signal) => {
    console.log(`\nПолучен ${signal}, останавливаем HTTP-сервер...`);
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(1), 5000).unref();
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

module.exports = app;
