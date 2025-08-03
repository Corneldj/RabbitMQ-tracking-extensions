using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

// =============================================================================
// TOP-LEVEL PROGRAM EXECUTION
// =============================================================================

var builder = Host.CreateDefaultBuilder(args);

builder.ConfigureServices((context, services) =>
{
    // Configure MassTransit with RabbitMQ
    services.AddMassTransit(x =>
    {
        x.UsingRabbitMq((context, cfg) =>
        {
            // Configure RabbitMQ connection
            cfg.Host("localhost", h =>
            {
                h.Username("guest");
                h.Password("guest");
            });
            
            cfg.AddConsumerWithFullTracking<OrderConsumer>(context, timeoutSeconds: 10);
            cfg.AddConsumerWithFullTracking<PaymentConsumer>(context, timeoutSeconds: 5);
            cfg.AddConsumerWithFullTracking<InventoryConsumer>(context, timeoutSeconds: 30);

            cfg.ConfigureEndpoints(context);
        });
    });
});

var host = builder.Build();

// Start the bus
await host.StartAsync();

// Get the publish endpoint for sending messages
var publishEndpoint = host.Services.GetRequiredService<IPublishEndpoint>();

Console.WriteLine("🚀 MassTransit with Tracking Extensions Demo Started!");
Console.WriteLine("📋 This demo shows:");
Console.WriteLine("   • Auto-derived queue names using GetQueueName<T>():");
Console.WriteLine($"     - OrderConsumer   → '{MassTransitTrackingExtensions.GetQueueName<OrderConsumer>()}' queue");
Console.WriteLine($"     - PaymentConsumer → '{MassTransitTrackingExtensions.GetQueueName<PaymentConsumer>()}' queue");
Console.WriteLine($"     - InventoryConsumer → '{MassTransitTrackingExtensions.GetQueueName<InventoryConsumer>()}' queue");
Console.WriteLine("   • Tracking consumers for _error, _skipped, _timed_out queues");
Console.WriteLine("   • Dead letter exchange configuration for timeouts");
Console.WriteLine("   • Publishing messages with custom timeouts and headers");
Console.WriteLine("   • Random failures to demonstrate error tracking");
Console.WriteLine("\nPress any key to send test messages, 'q' to quit\n");

while (true)
{
    var key = Console.ReadKey(true);
    if (key.KeyChar == 'q' || key.KeyChar == 'Q')
        break;

    await SendTestMessages(publishEndpoint);
}

Console.WriteLine("\n👋 Shutting down...");
await host.StopAsync();

static async Task SendTestMessages(IPublishEndpoint publishEndpoint)
{
    var orderId = Random.Shared.Next(1000, 9999);
    var paymentId = Random.Shared.Next(5000, 9999);
    var productId = Random.Shared.Next(1, 100);

    Console.WriteLine($"\n📦 Sending messages for Order #{orderId}...");

    try
    {
        // Send order with normal timeout
        await publishEndpoint.PublishWithTimeout(
            new OrderCreated(orderId, "John Doe", 99.99m),
            timeoutSeconds: 15
        );
        Console.WriteLine($"✅ Order message sent (15s timeout)");

        // Send payment with custom headers and shorter timeout
        var headers = new Dictionary<string, object>
        {
            ["payment-method"] = "credit-card",
            ["customer-tier"] = "premium"
        };
        
        var paymentConfig = MassTransitTrackingExtensions.MessageConfig
            .WithTimeoutAndHeaders(TimeSpan.FromSeconds(8), headers);
            
        await publishEndpoint.PublishWithConfig(
            new PaymentProcessed(paymentId, orderId, 99.99m),
            paymentConfig
        );
        Console.WriteLine($"✅ Payment message sent (8s timeout, with headers)");

        // Send inventory reservation with longer timeout
        await publishEndpoint.PublishWithTimeout(
            new InventoryReserved(productId, 2, orderId),
            TimeSpan.FromSeconds(30)
        );
        Console.WriteLine($"✅ Inventory message sent (30s timeout)");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"❌ Error sending messages: {ex.Message}");
    }
}

// =============================================================================
// MESSAGE TYPES
// =============================================================================

public record OrderCreated(int OrderId, string CustomerName, decimal Amount);
public record PaymentProcessed(int PaymentId, int OrderId, decimal Amount);
public record InventoryReserved(int ProductId, int Quantity, int OrderId);

// =============================================================================
// CONSUMER IMPLEMENTATIONS
// =============================================================================

public class OrderConsumer : IConsumer<OrderCreated>
{
    public async Task Consume(ConsumeContext<OrderCreated> context)
    {
        Console.WriteLine($"🛒 Processing order {context.Message.OrderId} for {context.Message.CustomerName}");
        
        // Simulate processing time - might timeout if too long
        await Task.Delay(TimeSpan.FromSeconds(5));
        
        Console.WriteLine($"✅ Order {context.Message.OrderId} processed successfully");
    }
}

public class PaymentConsumer : IConsumer<PaymentProcessed>
{
    public async Task Consume(ConsumeContext<PaymentProcessed> context)
    {
        Console.WriteLine($"💳 Processing payment {context.Message.PaymentId} for order {context.Message.OrderId}");
        
        // Check for custom headers
        if (context.Headers.TryGetHeader("payment-method", out var paymentMethod))
        {
            Console.WriteLine($"   Payment method: {paymentMethod}");
        }
        
        // Simulate random failures for demo (25% failure rate)
        if (Random.Shared.Next(1, 5) == 1)
        {
            throw new InvalidOperationException("💥 Payment processing failed! This will go to _error queue.");
        }
        
        await Task.Delay(1000);
        Console.WriteLine($"✅ Payment {context.Message.PaymentId} processed successfully");
    }
}

public class InventoryConsumer : IConsumer<InventoryReserved>
{
    public async Task Consume(ConsumeContext<InventoryReserved> context)
    {
        Console.WriteLine($"📦 Reserving inventory: {context.Message.Quantity} units of product {context.Message.ProductId}");
        await Task.Delay(500);
        Console.WriteLine($"✅ Inventory reserved for order {context.Message.OrderId}");
    }
}

/* 
═══════════════════════════════════════════════════════════════════════════════════════
💡 FOUR APPROACHES TO CONFIGURE CONSUMERS WITH TRACKING:
═══════════════════════════════════════════════════════════════════════════════════════

🔧 APPROACH 1: Traditional (IBusRegistrationConfigurator)
services.AddMassTransit(x =>
{
    x.AddConsumer<OrderConsumer>();
    x.AddTrackingConsumer<OrderConsumer>();
    
    x.UsingRabbitMq((context, cfg) => {
        cfg.ReceiveEndpoint("Order", e => {
            e.ConfigureConsumerDeadLetterExchange<OrderConsumer>(10);
            e.ConfigureConsumer<OrderConsumer>(context);
        });
    });
});

🔥 APPROACH 2: Separate Methods in RabbitMQ Config
services.AddMassTransit(x =>
{
    x.UsingRabbitMq((context, cfg) => {
        cfg.AddDeadLetter<OrderConsumer>(context, timeoutSeconds: 10);
        cfg.AddTrackingConsumer<OrderConsumer>(context);
    });
});

⚡ APPROACH 3: Combined Method (Current - RECOMMENDED!)
services.AddMassTransit(x =>
{
    x.UsingRabbitMq((context, cfg) => {
        cfg.Host("localhost", h => { h.Username("guest"); h.Password("guest"); });

        // 🚀 ONE line per consumer does EVERYTHING!
        cfg.AddConsumerWithFullTracking<OrderConsumer>(context, timeoutSeconds: 10);
        cfg.AddConsumerWithFullTracking<PaymentConsumer>(context, timeoutSeconds: 5);
        cfg.AddConsumerWithFullTracking<InventoryConsumer>(context, timeoutSeconds: 30);

        cfg.ConfigureEndpoints(context);
    });
});

🌟 APPROACH 4: Legacy Ultra-Simplified (Alternative)
services.AddMassTransit(x =>
{
    x.UsingRabbitMq((context, cfg) => {
        cfg.AddConsumerWithCompleteTracking<OrderConsumer>(context, timeoutSeconds: 10);
        // ... (same as approach 3 but different method name)
    });
});

📋 AddConsumerWithFullTracking automatically does:
✅ Creates queue name from consumer type: OrderConsumer → "Order"
✅ Sets up main consumer with dead letter exchange and custom timeout
✅ Creates tracking consumers for _error, _skipped, _timed_out queues  
✅ Configures all endpoints and routing properly
✅ Combines AddDeadLetter + AddTrackingConsumer in one call

🎯 Components breakdown:
• AddDeadLetter<T>() = Main consumer + dead letter exchange
• AddTrackingConsumer<T>() = _error, _skipped, _timed_out consumers
• AddConsumerWithFullTracking<T>() = AddDeadLetter + AddTrackingConsumer

Total configuration: Just 3 lines for complete setup! 🚀
*/