class HttpError extends Error {
  constructor(statusCode, message, { code = 'HTTP_ERROR', cause } = {}) {
    super(message, { cause });
    this.name = 'HttpError';
    this.statusCode = statusCode;
    this.code = code;
  }
}

module.exports = { HttpError };
