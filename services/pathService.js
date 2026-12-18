const path = require('node:path');
const { HttpError } = require('./httpError');

/**
 * Возвращает абсолютный путь к файлу внутри baseDir.
 *
 * Имя от клиента должно быть только именем файла: любые каталоги, "../",
 * обратные слеши, абсолютные пути и NUL-байты отклоняются. Дополнительно
 * проверяется результат path.resolve через path.relative, чтобы итоговый
 * файл гарантированно оставался прямым потомком разрешённой директории.
 *
 * @param {string} baseDir разрешённая директория (например, media/ или files/)
 * @param {unknown} filename имя файла, полученное от клиента
 * @returns {string} безопасный абсолютный путь
 * @throws {HttpError} 400, если имя пытается выйти за пределы baseDir
 */
function resolveSafePath(baseDir, filename) {
  if (
    typeof filename !== 'string' ||
    filename.trim() === '' ||
    filename === '.' ||
    filename === '..' ||
    filename.includes('\0') ||
    filename.includes('/') ||
    filename.includes('\\') ||
    path.basename(filename) !== filename
  ) {
    throw new HttpError(
      400,
      'Недопустимое имя файла: ожидается имя без каталогов и символов перехода по директориям.',
      { code: 'INVALID_FILENAME' },
    );
  }

  const resolvedBaseDir = path.resolve(baseDir);
  const resolvedPath = path.resolve(resolvedBaseDir, filename);
  const relative = path.relative(resolvedBaseDir, resolvedPath);

  // relative не должен быть пустым, абсолютным или начинаться с перехода вверх.
  if (
    relative === '' ||
    relative === '..' ||
    relative.startsWith(`..${path.sep}`) ||
    path.isAbsolute(relative) ||
    relative.includes(path.sep) ||
    !resolvedPath.startsWith(resolvedBaseDir + path.sep)
  ) {
    throw new HttpError(400, 'Путь выходит за пределы разрешённой директории.', {
      code: 'PATH_TRAVERSAL',
    });
  }

  return resolvedPath;
}

module.exports = { resolveSafePath };
