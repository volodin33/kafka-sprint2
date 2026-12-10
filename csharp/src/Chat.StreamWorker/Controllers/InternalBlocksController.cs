using Chat.StreamWorker.Application.Blocks.Queries;
using Chat.StreamWorker.Contracts;
using MediatR;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

namespace Chat.StreamWorker.Controllers;

/// <summary>
/// Внутренний приватный маршрут чтения применённых блокировок: GET /internal/blocks?recipient_id=&lt;id&gt;.
/// Маршрут анонимный: порт не публикуется наружу и остаётся в приватной сети стенда. Чтение состояния
/// выполняет <see cref="GetAppliedBlocksQuery"/>; контроллер только проверяет HTTP-вход и преобразует
/// результат в ответ с прежним JSON-контрактом ошибок. Неожиданные сбои обрабатывает
/// зарегистрированный IExceptionHandler (500 {"error":"internal error"}).
/// </summary>
[ApiController]
[Route("internal/blocks")]
public sealed class InternalBlocksController(ISender sender) : ControllerBase
{
    // Верхняя граница длины идентификатора получателя: типичные ID короткие, сверху ограничение закрывает
    // неограниченный рост параметра запроса. Отсутствие параметра, дубли, пустое/пробельное значение
    // и превышение лимита — контракт маршрута считает невалидным recipient_id (400).
    private const int MaxRecipientIdLength = 1024;

    [HttpGet]
    public async Task<ActionResult<BlockedSendersResponse>> GetAsync(CancellationToken cancellationToken)
    {
        if (!TryGetRecipientId(out var recipientId, out var invalidMessage))
            return JsonUtf8(new ErrorResponse(invalidMessage), StatusCodes.Status400BadRequest);

        var blockedSenderIds = await sender.Send(new GetAppliedBlocksQuery(recipientId), cancellationToken);
        if (blockedSenderIds is null)
            return JsonUtf8(new ErrorResponse("blocks store is not available"), StatusCodes.Status503ServiceUnavailable);

        return JsonUtf8(new BlockedSendersResponse([.. blockedSenderIds]), StatusCodes.Status200OK);
    }

    // Прежний контракт маршрута всегда отдавал application/json; charset=utf-8 независимо от заголовков
    // запроса. ObjectResult проходит content negotiation и мог бы выбрать text/json (Accept: text/json)
    // или перекодировать тело в UTF-16 (Accept-Charset: utf-16), поэтому ответ формируется штатным
    // JsonResult с явным content type — он пишет JSON напрямую, минуя выбор форматтера.
    private static JsonResult JsonUtf8(object value, int statusCode)
        => new(value) { StatusCode = statusCode, ContentType = "application/json; charset=utf-8" };

    // Типизированная привязка [FromQuery] не различает дубли параметра и не отклоняет индексные
    // псевдонимы (recipient_id[0]) с точными сообщениями контракта, поэтому значения выбираются
    // напрямую из строки запроса с прежней семантикой маршрута.
    private bool TryGetRecipientId(out string recipientId, out string errorMessage)
    {
        recipientId = string.Empty;
        errorMessage = string.Empty;

        var values = Request.Query["recipient_id"];
        if (values.Count != 1)
        {
            errorMessage = values.Count == 0
                ? "recipient_id is required"
                : "recipient_id must be provided exactly once";
            return false;
        }

        var candidate = values[0];
        if (string.IsNullOrWhiteSpace(candidate))
        {
            errorMessage = "recipient_id must not be empty";
            return false;
        }

        if (candidate.Length > MaxRecipientIdLength)
        {
            errorMessage = $"recipient_id exceeds {MaxRecipientIdLength} characters";
            return false;
        }

        // Count == 1 гарантирует непустой элемент; ?? покрывает nullable-аннотацию индексатора StringValues.
        recipientId = candidate ?? string.Empty;
        return true;
    }
}
