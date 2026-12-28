namespace NpgsqlBulkHelper;

using Microsoft.Extensions.Logging;

internal sealed class CallbackLoggerFactory : ILoggerFactory, ILogger
{
    private readonly string eventName;

    private readonly Action callback;

    public CallbackLoggerFactory(string eventName, Action callback)
    {
        this.eventName = eventName;
        this.callback = callback;
    }

    public void Dispose()
    {
    }

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (eventId.Name == eventName)
        {
            callback();
        }
    }
}
