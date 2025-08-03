// See https://aka.ms/new-console-template for more information
using MassTransit;
/// <summary>
/// Consumes messages that have been moved to the skipped queue.
/// Note: MassTransit moves messages to the _skipped queue.
/// </summary>
/// <typeparam name="T">The message type.</typeparam>
public class TrackedSkippedConsumer<T> : TrackingConsumer<T> where T : class
{
    public override Task Consume(ConsumeContext<T> context)
    {
        Console.WriteLine($"[Skipped Tracker] Message of type {typeof(T).Name} was skipped.");
        // Add specific logic for skipped messages.
        return base.Consume(context);
    }
}
