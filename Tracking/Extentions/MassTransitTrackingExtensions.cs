using MassTransit;
using MassTransit.RabbitMqTransport;
using System.Text.RegularExpressions;

/// <summary>
/// Provides extension methods for MassTransit to add tracking consumers and configure messaging behavior.
/// </summary>
public static class MassTransitTrackingExtensions
{
    #region Consumer Registration

    /// <summary>
    /// Adds tracking consumers for a given primary consumer type 'T'.
    /// Sets up consumers to monitor the _error, _skipped, and _timed_out queues.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="configurator">The bus registration configurator.</param>
    public static void AddTrackingConsumer<T>(this IBusRegistrationConfigurator configurator)
        where T : class, IConsumer
    {
        var baseQueueName = GetQueueName<T>();
        AddTrackingConsumersInternal<T>(configurator, baseQueueName);
    }

    /// <summary>
    /// Adds tracking consumers for a given primary consumer type 'T' directly in RabbitMQ configuration.
    /// Sets up consumers to monitor the _error, _skipped, and _timed_out queues.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="configurator">The RabbitMQ bus factory configurator.</param>
    /// <param name="context">The bus registration context.</param>
    public static void AddTrackingConsumer<T>(this IRabbitMqBusFactoryConfigurator configurator, IBusRegistrationContext context)
        where T : class, IConsumer
    {
        var baseQueueName = GetQueueName<T>();
        AddTrackingConsumersInternal<T>(configurator, context, baseQueueName);
    }

    /// <summary>
    /// Adds a consumer with dead letter exchange configuration.
    /// Sets up the main consumer endpoint with timeout and dead letter routing.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="configurator">The RabbitMQ bus factory configurator.</param>
    /// <param name="context">The bus registration context.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds (default: 10).</param>
    public static void AddDeadLetter<T>(this IRabbitMqBusFactoryConfigurator configurator, IBusRegistrationContext context, int timeoutSeconds = 10)
        where T : class, IConsumer
    {
        var queueName = GetQueueName<T>();
        configurator.ReceiveEndpoint(queueName, e =>
        {
            e.ConfigureConsumerDeadLetterExchange<T>(timeoutSeconds);
            e.ConfigureConsumer<T>(context);
        });
    }

    /// <summary>
    /// 🚀 ULTIMATE COMBINED METHOD: Adds both tracking consumers AND main consumer with dead letter exchange.
    /// This is the most comprehensive single-call method that sets up everything you need.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="configurator">The RabbitMQ bus factory configurator.</param>
    /// <param name="context">The bus registration context.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds (default: 30).</param>
    public static void AddConsumerWithFullTracking<T>(this IRabbitMqBusFactoryConfigurator configurator, IBusRegistrationContext context, int timeoutSeconds = 30)
        where T : class, IConsumer
    {
        // Add the main consumer with dead letter exchange
        configurator.AddDeadLetter<T>(context, timeoutSeconds);
        
        // Add tracking consumers for _error, _skipped, and _timed_out
        configurator.AddTrackingConsumer<T>(context);
    }

    /// <summary>
    /// Adds a consumer with tracking and automatically configures the receive endpoint with dead letter exchange.
    /// This is the most comprehensive method that sets up everything in one call using the consumer type name.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="configurator">The RabbitMQ bus factory configurator.</param>
    /// <param name="context">The registration context.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds (default: 30).</param>
    public static void AddConsumerWithTracking<T>(this IRabbitMqBusFactoryConfigurator configurator, 
        IBusRegistrationContext context, int timeoutSeconds = 30)
        where T : class, IConsumer
    {
        var queueName = GetQueueName<T>();
        
        configurator.ReceiveEndpoint(queueName, e =>
        {
            e.ConfigureConsumerDeadLetterExchange<T>(timeoutSeconds);
            e.ConfigureConsumer<T>(context);
        });
    }

    /// <summary>
    /// The ultimate convenience method: Adds both the main consumer and tracking consumers with dead letter exchange.
    /// This replaces the need for separate AddConsumer, AddTrackingConsumer, and endpoint configuration calls.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="configurator">The RabbitMQ bus factory configurator.</param>
    /// <param name="context">The registration context.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds (default: 30).</param>
    public static void AddConsumerWithCompleteTracking<T>(this IRabbitMqBusFactoryConfigurator configurator, 
        IBusRegistrationContext context, int timeoutSeconds = 30)
        where T : class, IConsumer
    {
        var queueName = GetQueueName<T>();
        
        // Add the main consumer with dead letter exchange
        configurator.ReceiveEndpoint(queueName, e =>
        {
            e.ConfigureConsumerDeadLetterExchange<T>(timeoutSeconds);
            e.ConfigureConsumer<T>(context);
        });

        // Add tracking consumers
        configurator.AddTrackingConsumer<T>(context);
    }

    private static void AddTrackingConsumersInternal<T>(IBusRegistrationConfigurator configurator, string baseQueueName)
        where T : class, IConsumer
    {
        configurator.AddConsumer<T>()
            .Endpoint(e => e.Name = baseQueueName);

        // Configure the error consumer
        configurator.AddConsumer<TrackedErrorConsumer<T>>()
            .Endpoint(e => e.Name = $"{baseQueueName}_error");

        // Configure the skipped message consumer
        configurator.AddConsumer<TrackedSkippedConsumer<T>>()
            .Endpoint(e => e.Name = $"{baseQueueName}_skipped");

        // Configure the timed-out message consumer (dead-letter)
        configurator.AddConsumer<TrackedTimedOutConsumer<T>>()
            .Endpoint(e => e.Name = $"{baseQueueName}_timed_out");
    }

    private static void AddTrackingConsumersInternal<T>(IRabbitMqBusFactoryConfigurator configurator, IBusRegistrationContext context, string baseQueueName)
        where T : class, IConsumer
    {
        // Configure the error consumer
        configurator.ReceiveEndpoint($"{baseQueueName}_error", e =>
        {
            e.ConfigureConsumer<TrackedErrorConsumer<T>>(context);
        });

        // Configure the skipped message consumer
        configurator.ReceiveEndpoint($"{baseQueueName}_skipped", e =>
        {
            e.ConfigureConsumer<TrackedSkippedConsumer<T>>(context);
        });

        // Configure the timed-out message consumer (dead-letter)
        configurator.ReceiveEndpoint($"{baseQueueName}_timed_out", e =>
        {
            e.ConfigureConsumer<TrackedTimedOutConsumer<T>>(context);
        });
    }

    #endregion

    #region Dead Letter Exchange Configuration

    /// <summary>
    /// Configuration options for dead letter exchange setup.
    /// </summary>
    public class DeadLetterConfig
    {
        public TimeSpan MessageTtl { get; set; } = TimeSpan.FromSeconds(30);
        public string? CustomDeadLetterQueue { get; set; }
        public string DeadLetterExchange { get; set; } = "";
    }

    /// <summary>
    /// Configures a RabbitMQ receive endpoint with dead letter exchange using default settings.
    /// This is the simplest way to set up dead letter exchange for a consumer.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="endpointConfigurator">The RabbitMQ receive endpoint configurator.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds (default: 30).</param>
    public static void ConfigureConsumerDeadLetterExchange<T>(this IRabbitMqReceiveEndpointConfigurator endpointConfigurator, int timeoutSeconds = 30)
        where T : class, IConsumer
    {
        var deadLetterQueue = $"{GetQueueName<T>()}_timed_out";
        var config = new DeadLetterConfig { MessageTtl = TimeSpan.FromSeconds(timeoutSeconds) };
        ConfigureDeadLetterExchangeInternal(endpointConfigurator, deadLetterQueue, config);
    }

    /// <summary>
    /// Configures a RabbitMQ receive endpoint with dead letter exchange for timeout handling.
    /// </summary>
    /// <typeparam name="T">The type of the primary consumer.</typeparam>
    /// <param name="endpointConfigurator">The RabbitMQ receive endpoint configurator.</param>
    /// <param name="config">Dead letter configuration options.</param>
    public static void ConfigureDeadLetterExchange<T>(this IRabbitMqReceiveEndpointConfigurator endpointConfigurator, DeadLetterConfig? config = null)
        where T : class, IConsumer
    {
        config ??= new DeadLetterConfig();
        var deadLetterQueue = config.CustomDeadLetterQueue ?? $"{GetQueueName<T>()}_timed_out";
        
        ConfigureDeadLetterExchangeInternal(endpointConfigurator, deadLetterQueue, config);
    }

    /// <summary>
    /// Configures dead letter exchange with a custom dead letter queue name.
    /// </summary>
    /// <param name="endpointConfigurator">The RabbitMQ receive endpoint configurator.</param>
    /// <param name="deadLetterQueueName">The name of the dead letter queue.</param>
    /// <param name="config">Dead letter configuration options.</param>
    public static void ConfigureDeadLetterExchange(this IRabbitMqReceiveEndpointConfigurator endpointConfigurator, 
        string deadLetterQueueName, DeadLetterConfig? config = null)
    {
        config ??= new DeadLetterConfig();
        ConfigureDeadLetterExchangeInternal(endpointConfigurator, deadLetterQueueName, config);
    }

    /// <summary>
    /// Configures dead letter exchange with timeout in seconds (backwards compatibility).
    /// </summary>
    /// <param name="endpointConfigurator">The RabbitMQ receive endpoint configurator.</param>
    /// <param name="deadLetterQueueName">The name of the dead letter queue.</param>
    /// <param name="messageTimeoutSeconds">Message timeout in seconds.</param>
    public static void ConfigureDeadLetterExchange(this IRabbitMqReceiveEndpointConfigurator endpointConfigurator, 
        string deadLetterQueueName, int messageTimeoutSeconds)
    {
        var config = new DeadLetterConfig { MessageTtl = TimeSpan.FromSeconds(messageTimeoutSeconds) };
        ConfigureDeadLetterExchangeInternal(endpointConfigurator, deadLetterQueueName, config);
    }

    private static void ConfigureDeadLetterExchangeInternal(IRabbitMqReceiveEndpointConfigurator endpointConfigurator, 
        string deadLetterQueueName, DeadLetterConfig config)
    {
        endpointConfigurator.SetQueueArgument("x-message-ttl", (int)config.MessageTtl.TotalMilliseconds);
        endpointConfigurator.SetQueueArgument("x-dead-letter-exchange", config.DeadLetterExchange);
        endpointConfigurator.SetQueueArgument("x-dead-letter-routing-key", deadLetterQueueName);
    }

    #endregion

    #region Message Publishing with Configuration

    /// <summary>
    /// Configuration options for message publishing.
    /// </summary>
    public class MessageConfig
    {
        public TimeSpan? TimeToLive { get; set; }
        public IDictionary<string, object>? Headers { get; set; }
        
        public static MessageConfig WithTimeout(TimeSpan timeout) => new() { TimeToLive = timeout };
        public static MessageConfig WithTimeout(int seconds) => new() { TimeToLive = TimeSpan.FromSeconds(seconds) };
        public static MessageConfig WithHeaders(IDictionary<string, object> headers) => new() { Headers = headers };
        public static MessageConfig WithTimeoutAndHeaders(TimeSpan timeout, IDictionary<string, object> headers) => 
            new() { TimeToLive = timeout, Headers = headers };
    }

    /// <summary>
    /// Publishes a message with advanced configuration options.
    /// </summary>
    /// <typeparam name="T">The message type.</typeparam>
    /// <param name="publishEndpoint">The publish endpoint.</param>
    /// <param name="message">The message to publish.</param>
    /// <param name="config">Message configuration options.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static Task PublishWithConfig<T>(this IPublishEndpoint publishEndpoint, T message, MessageConfig config, CancellationToken cancellationToken = default)
        where T : class
    {
        return publishEndpoint.Publish(message, context => ApplyMessageConfig(context, config), cancellationToken);
    }

    /// <summary>
    /// Sends a message with advanced configuration options.
    /// </summary>
    /// <typeparam name="T">The message type.</typeparam>
    /// <param name="sendEndpoint">The send endpoint.</param>
    /// <param name="message">The message to send.</param>
    /// <param name="config">Message configuration options.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static Task SendWithConfig<T>(this ISendEndpoint sendEndpoint, T message, MessageConfig config, CancellationToken cancellationToken = default)
        where T : class
    {
        return sendEndpoint.Send(message, context => ApplyMessageConfig(context, config), cancellationToken);
    }

    /// <summary>
    /// Publishes a message with a timeout (convenience method).
    /// </summary>
    /// <typeparam name="T">The message type.</typeparam>
    /// <param name="publishEndpoint">The publish endpoint.</param>
    /// <param name="message">The message to publish.</param>
    /// <param name="timeout">Message timeout.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static Task PublishWithTimeout<T>(this IPublishEndpoint publishEndpoint, T message, TimeSpan timeout, CancellationToken cancellationToken = default)
        where T : class
    {
        return publishEndpoint.PublishWithConfig(message, MessageConfig.WithTimeout(timeout), cancellationToken);
    }

    /// <summary>
    /// Publishes a message with a timeout in seconds (convenience method).
    /// </summary>
    /// <typeparam name="T">The message type.</typeparam>
    /// <param name="publishEndpoint">The publish endpoint.</param>
    /// <param name="message">The message to publish.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static Task PublishWithTimeout<T>(this IPublishEndpoint publishEndpoint, T message, int timeoutSeconds, CancellationToken cancellationToken = default)
        where T : class
    {
        return publishEndpoint.PublishWithTimeout(message, TimeSpan.FromSeconds(timeoutSeconds), cancellationToken);
    }

    /// <summary>
    /// Sends a message with a timeout (convenience method).
    /// </summary>
    /// <typeparam name="T">The message type.</typeparam>
    /// <param name="sendEndpoint">The send endpoint.</param>
    /// <param name="message">The message to send.</param>
    /// <param name="timeout">Message timeout.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static Task SendWithTimeout<T>(this ISendEndpoint sendEndpoint, T message, TimeSpan timeout, CancellationToken cancellationToken = default)
        where T : class
    {
        return sendEndpoint.SendWithConfig(message, MessageConfig.WithTimeout(timeout), cancellationToken);
    }

    /// <summary>
    /// Sends a message with a timeout in seconds (convenience method).
    /// </summary>
    /// <typeparam name="T">The message type.</typeparam>
    /// <param name="sendEndpoint">The send endpoint.</param>
    /// <param name="message">The message to send.</param>
    /// <param name="timeoutSeconds">Message timeout in seconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static Task SendWithTimeout<T>(this ISendEndpoint sendEndpoint, T message, int timeoutSeconds, CancellationToken cancellationToken = default)
        where T : class
    {
        return sendEndpoint.SendWithTimeout(message, TimeSpan.FromSeconds(timeoutSeconds), cancellationToken);
    }

    private static void ApplyMessageConfig<T>(SendContext<T> context, MessageConfig config) where T : class
    {
        if (config.TimeToLive.HasValue)
            context.TimeToLive = config.TimeToLive.Value;

        if (config.Headers != null)
        {
            foreach (var header in config.Headers)
            {
                context.Headers.Set(header.Key, header.Value);
            }
        }
    }

    #endregion

    #region Utility Methods

    /// <summary>
    /// Extracts a PascalCase queue name from the consumer type 'T'.
    /// Removes the "Consumer" suffix if it exists.
    /// </summary>
    /// <typeparam name="T">The consumer type.</typeparam>
    /// <returns>A PascalCase string representing the queue name.</returns>
    public static string GetQueueName<T>() where T : class, IConsumer
    {
        var consumerName = typeof(T).Name;
        var baseName = Regex.Replace(consumerName, "Consumer$", string.Empty);
        return ToPascalCase(baseName);
    }

    /// <summary>
    /// Extracts a queue name from any type (not just consumers).
    /// </summary>
    /// <param name="type">The type to extract name from.</param>
    /// <returns>A PascalCase string representing the queue name.</returns>
    public static string GetQueueName(Type type)
    {
        var typeName = type.Name;
        var baseName = Regex.Replace(typeName, "(Consumer|Message|Command|Event)$", string.Empty);
        return ToPascalCase(baseName);
    }

    /// <summary>
    /// Converts a string to PascalCase.
    /// </summary>
    /// <param name="str">The string to convert.</param>
    /// <returns>The PascalCased string.</returns>
    private static string ToPascalCase(string str)
    {
        if (string.IsNullOrEmpty(str))
            return str;

        var words = str.Split(new[] { '_', '-', ' ' }, StringSplitOptions.RemoveEmptyEntries);
        return string.Concat(words.Select(w => char.ToUpper(w[0]) + w[1..].ToLower()));
    }

    #endregion
}