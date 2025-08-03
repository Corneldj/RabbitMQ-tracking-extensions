// See https://aka.ms/new-console-template for more information
using MassTransit;
/// <summary>
/// Consumes messages that have timed out and were sent to the dead-letter queue.
/// Note: This assumes the _timed_out queue is configured as the dead-letter queue.
/// </summary>
/// <typeparam name="T">The message type.</typeparam>
public class TrackedTimedOutConsumer<T> : TrackingConsumer<T> where T : class
{
    public override Task Consume(ConsumeContext<T> context)
    {
        Console.WriteLine($"[Timed Out Tracker] Message of type {typeof(T).Name} has timed out.");
        // Add specific logic for timed-out messages.
        return base.Consume(context);
    }
}