using Chat.StreamWorker;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

IHostApplicationLifetime? lifetime = null;
try
{
    var app = WorkerHost.Build();
    lifetime = app.Lifetime;
    await app.RunAsync();
}
catch (OperationCanceledException) when (lifetime is not null
    && lifetime.ApplicationStopping.IsCancellationRequested
    && !lifetime.ApplicationStarted.IsCancellationRequested)
{
    // Сигнал остановки прервал запуск хоста до начала работы с Kafka.
}
catch (OptionsValidationException exception)
{
    foreach (var failure in exception.Failures)
        Console.Error.WriteLine(failure);
    Environment.ExitCode = 1;
}
catch (FileNotFoundException exception)
{
    Console.Error.WriteLine($"appsettings.json не прочитан ({exception.GetType().Name}: {exception.Message}). Ожидается файл рядом с приложением ({Path.Combine(AppContext.BaseDirectory, "appsettings.json")}), копируемый сборкой через CopyToOutputDirectory.");
    Environment.ExitCode = 1;
}
catch (InvalidDataException exception)
{
    Console.Error.WriteLine($"appsettings.json повреждён ({exception.Message}). Исправьте файл и перезапустите Worker.");
    Environment.ExitCode = 1;
}
catch (Exception exception)
{
    Console.Error.WriteLine($"фатальная ошибка запуска ({exception.GetType().Name}): {exception}");
    Environment.ExitCode = 1;
}
