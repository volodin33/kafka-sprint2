using Chat.StreamWorker.Contracts;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace Chat.StreamWorker.Errors;

/// <summary>
/// Централизованный перехват необработанных исключений внутреннего маршрута: безопасный 500
/// с прежним телом {"error":"internal error"} без деталей сбоя. Обрыв соединения клиентом
/// (RequestAborted) сюда не доходит: middleware перехватывает его раньше и отвечает 499.
/// </summary>
internal sealed class InternalErrorExceptionHandler(ILogger<InternalErrorExceptionHandler> logger) : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(HttpContext httpContext, Exception exception, CancellationToken cancellationToken)
    {
        logger.LogError(exception, "необработанная ошибка внутреннего маршрута блокировок");
        httpContext.Response.StatusCode = StatusCodes.Status500InternalServerError;
        await httpContext.Response.WriteAsJsonAsync(new ErrorResponse("internal error"), CancellationToken.None);
        return true;
    }
}
