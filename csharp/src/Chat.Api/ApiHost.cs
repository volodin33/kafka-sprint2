using System.Text.Json;
using System.Text.Json.Serialization;
using Chat.Api.Application.Blocks;
using Chat.Api.Application.Censorship;
using Chat.Api.Auth;
using Chat.Api.Data;
using Chat.Api.Errors;
using Chat.Api.Internal;
using Chat.Api.Messaging;
using Chat.Api.Realtime;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Chat.Api;

internal static class ApiHost
{
    internal static WebApplication Build(string[] args)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            Args = args,
            // Как и в Worker: appsettings.json читается из каталога приложения, а не из cwd запуска.
            ContentRootPath = AppContext.BaseDirectory
        });

        // Сохраняем прежние имена переменных для Compose и отдельных проверок доставки.
        ApplyEnvironmentOverride(builder.Configuration, "KAFKA_BOOTSTRAP_SERVERS", "Kafka:BootstrapServers");
        ApplyEnvironmentOverride(builder.Configuration, "KAFKA_FILTERED_MESSAGES_TOPIC", "Kafka:FilteredMessagesTopic");
        ApplyEnvironmentOverride(builder.Configuration, "KAFKA_DELIVERY_GROUP_ID", "Kafka:DeliveryGroupId");

        builder.Services.AddOptions<ApiOptions>().Bind(builder.Configuration).ValidateOnStart();
        builder.Services.AddSingleton<IValidateOptions<ApiOptions>, ApiOptionsValidator>();
        builder.Services.AddSingleton<ProfileIdAliases>();
        // После ValidateOnStart: база создаётся только после проверки конфигурации.
        builder.Services.AddHostedService<ProfileDatabaseInitializer>();

        var enableSwagger = builder.Configuration.GetValue<bool>("EnableSwagger");
        AddHttpApi(builder.Services);
        AddProfiles(builder.Services, builder.Configuration);
        AddMessaging(builder.Services);
        if (enableSwagger)
        {
            builder.Services.AddSwaggerGen();
        }

        var app = builder.Build();
        ConfigurePipeline(app, enableSwagger);
        return app;
    }

    private static void ApplyEnvironmentOverride(IConfiguration configuration, string variable, string key)
    {
        var value = Environment.GetEnvironmentVariable(variable);
        if (!string.IsNullOrWhiteSpace(value))
            configuration[key] = value.Trim();
    }

    private static void AddHttpApi(IServiceCollection services)
    {
        services.AddControllers().AddJsonOptions(options =>
        {
            options.AllowInputFormatterExceptionMessages = false;
            var json = options.JsonSerializerOptions;
            json.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower;
            json.PropertyNameCaseInsensitive = false;
            json.NumberHandling = JsonNumberHandling.Strict;
            json.AllowDuplicateProperties = false;
            json.MaxDepth = 32;
            json.ReadCommentHandling = JsonCommentHandling.Disallow;
            json.AllowTrailingCommas = false;
            json.UnmappedMemberHandling = JsonUnmappedMemberHandling.Skip;
        });
        services.PostConfigure<MvcOptions>(StrictJsonInputFormatter.Register);
        services.AddProblemDetails(options => options.CustomizeProblemDetails = ApiProblemDetails.Customize);
        // IProblemDetailsService проверяет writers в порядке регистрации. Резервный идёт после MVC и AddProblemDetails.
        services.AddSingleton<IProblemDetailsWriter, FallbackProblemDetailsWriter>();
        services.Configure<ExceptionHandlerOptions>(options =>
        {
            options.StatusCodeSelector = static exception => exception is KafkaPublishException
                ? StatusCodes.Status503ServiceUnavailable
                : StatusCodes.Status500InternalServerError;
        });
    }

    private static void AddProfiles(IServiceCollection services, IConfiguration configuration)
    {
        // SQLite с абсолютным путём: относительный Data Source резолвится в каталог приложения, а не в cwd.
        var profilesConnection = configuration.GetConnectionString("Profiles")
            ?? throw new InvalidOperationException("ConnectionStrings:Profiles не задан в конфигурации.");
        var sqliteConnection = new SqliteConnectionStringBuilder(profilesConnection);
        if (!Path.IsPathRooted(sqliteConnection.DataSource))
            sqliteConnection.DataSource = Path.GetFullPath(sqliteConnection.DataSource, AppContext.BaseDirectory);
        services.AddDbContext<AppDbContext>(options => options.UseSqlite(sqliteConnection.ConnectionString));
    }

    private static void AddMessaging(IServiceCollection services)
    {
        services.AddSingleton<ChatKafkaProducer>();
        services.AddMediatR(cfg => cfg.RegisterServicesFromAssemblyContaining<Program>());
        services.AddScoped<BlockWriter>();

        // Кэш текущего снимка словаря цензуры для GET /admin/censorship-rules.
        services.AddSingleton<CensorshipRulesCache>();
        services.AddHostedService(services => services.GetRequiredService<CensorshipRulesCache>());

        // Доставка: реестр живых WebSocket-подключений и фоновый потребитель filtered_messages.
        services.AddSingleton<ConnectionRegistry>();
        services.AddSingleton<FilteredMessagesDeliveryService>();
        services.AddHostedService(services => services.GetRequiredService<FilteredMessagesDeliveryService>());

        // Один внутренний HTTP-адрес Worker из конфигурации; таймаут ограничивает ожидание ответа хранилища.
        services.AddHttpClient<IWorkerBlocksClient, HttpWorkerBlocksClient>((services, client) =>
        {
            var internalWorker = services.GetRequiredService<IOptions<ApiOptions>>().Value.InternalWorker;
            client.BaseAddress = new Uri(internalWorker.BaseUrl!);
            client.Timeout = TimeSpan.FromSeconds(internalWorker.TimeoutSeconds);
        });
    }

    private static void ConfigurePipeline(WebApplication app, bool enableSwagger)
    {
        // Штатная остановка: ApplicationStopping срабатывает до ожидания Kestrel завершения upgraded-запросов.
        // Разрываем все WebSocket и запрещаем новые сразу — иначе живые recv держат StopAsync до таймаута
        // хоста (по факту прошлого прогона: SIGTERM → ожидание → SIGKILL, код 137). Повторный AbortAll
        // в finally потребителя идемпотентен.
        var applicationLifetime = app.Services.GetRequiredService<IHostApplicationLifetime>();
        applicationLifetime.ApplicationStopping.Register(
            static state => ((ConnectionRegistry)state!).AbortAll(),
            app.Services.GetRequiredService<ConnectionRegistry>());

        app.UseExceptionHandler();
        app.UseStatusCodePages();
        // Веб-клиент (wwwroot): страница доступна по корневому URL стенда.
        app.UseDefaultFiles();
        app.UseStaticFiles();
        app.UseRouting();
        app.UseMiddleware<UserIdHeaderMiddleware>();
        app.UseWebSockets();

        app.MapControllers();
        if (enableSwagger)
        {
            app.MapSwagger();
            app.MapSwaggerUI();
        }
    }
}
