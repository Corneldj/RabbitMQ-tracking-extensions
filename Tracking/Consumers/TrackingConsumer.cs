// See https://aka.ms/new-console-template for more information
using MassTransit;
/// <summary>
/// A generic consumer for tracking messages from a specified queue.
/// This is intended to be a base for more specific tracking consumers.
/// </summary>
/// <typeparam name="T">The type of the message to consume.</typeparam>
public class TrackingConsumer<T> : IConsumer<T> where T : class
{
    /// <summary>
    /// Consumes the message. This implementation is a placeholder
    /// and should be overridden by specific tracking logic.
    /// </summary>
    /// <param name="context">The consume context.</param>
    public virtual Task Consume(ConsumeContext<T> context)
    {
        // Base implementation can be empty or log basic info.
        // Specific trackers will override this.
        Console.WriteLine($"[Tracker] Message received in {GetType().Name}: {context.Message}");
        return Task.CompletedTask;
    }
}