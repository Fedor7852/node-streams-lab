const fs = require('node:fs/promises');
const path = require('node:path');
const { resolveSafePath } = require('./pathService');
const { HttpError } = require('./httpError');

/**
 * Читает только обычные файлы непосредственного содержимого directory.
 * Подпапки и символические ссылки в список не попадают.
 */
async function listRegularFiles(directory) {
  const directoryUrl = path.resolve(directory);
  const entries = await fs.readdir(directoryUrl, { withFileTypes: true });
  const regularEntries = entries.filter((entry) => entry.isFile());

  const files = await Promise.all(
    regularEntries.map(async (entry) => {
      const stats = await fs.stat(path.join(directoryUrl, entry.name));
      return { name: entry.name, size: stats.size };
    }),
  );

  return files.sort((left, right) => left.name.localeCompare(right.name, 'en'));
}

async function listFilesForDownload(filesDirectory) {
  return listRegularFiles(filesDirectory);
}

/**
 * Приводит req.query.files к массиву имён. Express возвращает строку для
 * одного значения и массив для нескольких, поэтому оба варианта поддерживаются.
 */
function normalizeFilesQuery(rawFiles) {
  if (rawFiles === undefined) {
    return [];
  }

  const names = Array.isArray(rawFiles) ? rawFiles : [rawFiles];
  if (names.length === 0) {
    return [];
  }

  const uniqueNames = [];
  const seen = new Set();

  for (const name of names) {
    if (typeof name !== 'string' || name.trim() === '') {
      throw new HttpError(400, 'Параметр files должен содержать непустые имена файлов.', {
        code: 'INVALID_FILES_QUERY',
      });
    }
    if (!seen.has(name)) {
      seen.add(name);
      uniqueNames.push(name);
    }
  }

  return uniqueNames;
}

/**
 * Проверяет ВСЕ выбранные файлы до начала формирования ZIP:
 * безопасность имени, существование и то, что это обычный файл, а не каталог
 * или символическая ссылка. Любая ошибка здесь позволяет вернуть JSON 400/404
 * до отправки заголовков архива.
 */
async function resolveArchiveEntries(filesDirectory, rawFiles) {
  const names = normalizeFilesQuery(rawFiles);
  if (names.length === 0) {
    throw new HttpError(400, 'Не выбран ни один файл для архивации.', {
      code: 'EMPTY_SELECTION',
    });
  }

  const entries = [];
  for (const name of names) {
    const fullPath = resolveSafePath(filesDirectory, name);
    let stats;

    try {
      stats = await fs.lstat(fullPath);
    } catch (error) {
      if (error.code === 'ENOENT' || error.code === 'ENOTDIR') {
        throw new HttpError(404, `Файл «${name}» не найден.`, {
          code: 'FILE_NOT_FOUND',
          cause: error,
        });
      }
      throw error;
    }

    if (stats.isSymbolicLink() || !stats.isFile()) {
      throw new HttpError(400, `«${name}» не является обычным файлом в files/.`, {
        code: 'NOT_A_REGULAR_FILE',
      });
    }

    entries.push({ name, fullPath, size: stats.size });
  }

  return entries;
}

module.exports = {
  listRegularFiles,
  listFilesForDownload,
  normalizeFilesQuery,
  resolveArchiveEntries,
};
