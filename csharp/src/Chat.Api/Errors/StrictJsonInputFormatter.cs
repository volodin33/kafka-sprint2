using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Formatters;

namespace Chat.Api.Errors;

internal sealed class StrictJsonInputFormatter : TextInputFormatter
{
    private static readonly Encoding StrictUtf8 = new UTF8Encoding(false, throwOnInvalidBytes: true);

    private readonly SystemTextJsonInputFormatter _formatter;
    private readonly JsonDocumentOptions _documentOptions;

    private StrictJsonInputFormatter(SystemTextJsonInputFormatter formatter)
    {
        _formatter = formatter;
        _documentOptions = new JsonDocumentOptions
        {
            AllowDuplicateProperties = formatter.SerializerOptions.AllowDuplicateProperties,
            AllowTrailingCommas = formatter.SerializerOptions.AllowTrailingCommas,
            CommentHandling = formatter.SerializerOptions.ReadCommentHandling,
            MaxDepth = formatter.SerializerOptions.MaxDepth
        };

        foreach (var encoding in formatter.SupportedEncodings)
        {
            SupportedEncodings.Add(encoding);
        }

        foreach (var mediaType in formatter.SupportedMediaTypes)
        {
            SupportedMediaTypes.Add(mediaType);
        }
    }

    internal static void Register(MvcOptions options)
    {
        var formatter = options.InputFormatters.OfType<SystemTextJsonInputFormatter>().Single();
        options.InputFormatters[options.InputFormatters.IndexOf(formatter)] = new StrictJsonInputFormatter(formatter);
    }

    public override async Task<InputFormatterResult> ReadRequestBodyAsync(InputFormatterContext context, Encoding encoding)
    {
        var httpContext = context.HttpContext;
        var request = httpContext.Request;
        var cancellationToken = httpContext.RequestAborted;
        request.EnableBuffering();
        var position = request.Body.Position;
        try
        {
            // Сохраняем прежний входной формат UTF-8 без BOM.
            var prefix = new byte[Encoding.UTF8.Preamble.Length];
            var prefixLength = await request.Body.ReadAtLeastAsync(prefix, prefix.Length, throwOnEndOfStream: false, cancellationToken);
            if (encoding.CodePage != StrictUtf8.CodePage
                || (prefixLength == prefix.Length && prefix.AsSpan().SequenceEqual(Encoding.UTF8.Preamble)))
            {
                return await InvalidBodyAsync(context);
            }

            request.Body.Position = position;
            // STJ пропускает дубликаты и некорректные имена внутри неизвестных полей DTO.
            // Строгий декодер и проверка всего документа дополняют привязку штатным форматтером.
            await using var utf8 = Encoding.CreateTranscodingStream(request.Body, StrictUtf8, StrictUtf8, leaveOpen: true);
            using var document = await JsonDocument.ParseAsync(utf8, _documentOptions, cancellationToken);
        }
        catch (Exception exception) when (exception is JsonException or DecoderFallbackException or InvalidOperationException)
        {
            return await InvalidBodyAsync(context);
        }
        finally
        {
            request.Body.Position = position;
        }

        return await _formatter.ReadRequestBodyAsync(context, encoding);
    }

    private static Task<InputFormatterResult> InvalidBodyAsync(InputFormatterContext context)
    {
        context.ModelState.TryAddModelError(context.ModelName, "тело запроса содержит некорректный JSON");
        return InputFormatterResult.FailureAsync();
    }
}
