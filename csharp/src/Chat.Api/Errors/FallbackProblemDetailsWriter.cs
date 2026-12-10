using Microsoft.AspNetCore.Http.Json;
using Microsoft.AspNetCore.Mvc.Infrastructure;
using Microsoft.Extensions.Options;

namespace Chat.Api.Errors;

internal sealed class FallbackProblemDetailsWriter(
    ProblemDetailsFactory factory,
    IOptions<JsonOptions> jsonOptions) : IProblemDetailsWriter
{
    // Последний writer сохраняет JSON для клиентов с Accept, который отклонили штатные writers.
    public bool CanWrite(ProblemDetailsContext context) => true;

    public ValueTask WriteAsync(ProblemDetailsContext context)
    {
        var httpContext = context.HttpContext;
        var details = context.ProblemDetails;
        var problem = factory.CreateProblemDetails(
            httpContext,
            details.Status ?? httpContext.Response.StatusCode,
            details.Title,
            details.Type,
            details.Detail,
            details.Instance);

        return new ValueTask(httpContext.Response.WriteAsJsonAsync(
            problem, jsonOptions.Value.SerializerOptions, "application/problem+json", httpContext.RequestAborted));
    }
}
