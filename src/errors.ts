/** 带 HTTP 状态码的业务异常。 */
export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = 'HttpError';
  }
}

export const badRequest = (msg: string): HttpError => new HttpError(400, msg);
export const notFound = (msg: string): HttpError => new HttpError(404, msg);
export const conflict = (msg: string): HttpError => new HttpError(409, msg);
export const gone = (msg: string): HttpError => new HttpError(410, msg);
export const quotaExceeded = (msg: string): HttpError => new HttpError(507, msg);
