namespace Chat.Api.Errors;

internal static class ApiProblemDetails
{
    public static void Customize(ProblemDetailsContext context)
    {
        var problem = context.ProblemDetails;
        problem.Detail = problem.Status == StatusCodes.Status500InternalServerError
            ? "внутренняя ошибка сервера"
            : problem.Detail ?? problem.Status switch
            {
                StatusCodes.Status400BadRequest => "некорректный запрос: передайте идентификатор пользователя заголовком X-User-Id",
                StatusCodes.Status503ServiceUnavailable => "сервис временно недоступен",
                _ => problem.Title ?? "запрос завершился ошибкой"
            };
        problem.Extensions["error"] = problem.Detail;
    }
}
