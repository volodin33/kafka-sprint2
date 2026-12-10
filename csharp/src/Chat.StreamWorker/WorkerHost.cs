using Chat.StreamWorker.Errors;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Chat.StreamWorker;

internal static class WorkerHost
{
    internal static WebApplication Build()
    {
        // Сохраняем контракт запуска: файл рядом с приложением и два явных переопределения,
        // без загрузки настроек из рабочего каталога или аргументов командной строки.
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions
        {
            ContentRootPath = AppContext.BaseDirectory
        });

        var configuration = builder.Configuration;
        configuration.Sources.Clear();
        configuration.AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.json"), optional: false);
        ApplyEnvironmentOverride(configuration, "KAFKA_BOOTSTRAP_SERVERS", "Kafka:BootstrapServers");
        ApplyEnvironmentOverride(configuration, "INTERNAL_BLOCKS_LISTEN_URL", "InternalBlocks:ListenUrl");

        builder.WebHost.UseKestrel().UseUrls(
            configuration["InternalBlocks:ListenUrl"] ?? StreamWorkerOptions.InternalBlocksOptions.DefaultListenUrl);
        builder.Logging.AddConsole();

        builder.Services.AddOptions<StreamWorkerOptions>().Bind(configuration).ValidateOnStart();
        builder.Services.AddSingleton<IValidateOptions<StreamWorkerOptions>, StreamWorkerOptionsValidator>();
        builder.Services.AddOptions<HostOptions>()
            .Configure<IOptions<StreamWorkerOptions>>((host, worker) =>
                host.ShutdownTimeout = TimeSpan.FromSeconds(worker.Value.Worker.ShutdownTimeoutSeconds));
        builder.Services.AddSingleton<KafkaStreamWorker>();
        builder.Services.AddHostedService(services => services.GetRequiredService<KafkaStreamWorker>());
        builder.Services.AddControllers();
        builder.Services.AddMediatR(options => options.RegisterServicesFromAssemblyContaining<Program>());
        builder.Services.AddProblemDetails();
        builder.Services.AddExceptionHandler<InternalErrorExceptionHandler>();

        var app = builder.Build();
        app.UseExceptionHandler();
        app.MapControllers();
        return app;
    }

    private static void ApplyEnvironmentOverride(IConfiguration configuration, string variable, string key)
    {
        var value = Environment.GetEnvironmentVariable(variable);
        if (!string.IsNullOrWhiteSpace(value))
            configuration[key] = value.Trim();
    }
}
