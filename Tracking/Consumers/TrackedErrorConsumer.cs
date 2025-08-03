// See https://aka.ms/new-console-template for more information
using MassTransit;
/// <summary>
/// Consumes messages that have faulted (errored).
/// </summary>
/// <typeparam name="T">The original message type that faulted.</typeparam>
public class TrackedErrorConsumer<T> : TrackingConsumer<Fault<T>> where T : class
{
    public override Task Consume(ConsumeContext<Fault<T>> context)
    {
        Console.WriteLine($"[Error Tracker] Fault detected for message type {typeof(T).Name}. " +
                          $"Faulted at: {context.Message.FaultedMessageId}");
        // Add specific logic here, e.g., logging to a database, sending notifications.
        return base.Consume(context);
    }
}