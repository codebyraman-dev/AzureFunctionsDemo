using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Caching.Memory;

namespace Company.Function
{
    public class CreateOrderFunction
    {
        private readonly ILogger _logger;
        private readonly IConfiguration _configuration;
        private readonly IMemoryCache _cache;

        public CreateOrderFunction(ILoggerFactory loggerFactory, IConfiguration configuration, IMemoryCache cache)
        {
            _logger = loggerFactory.CreateLogger<CreateOrderFunction>();
            _configuration = configuration;
            _cache = cache;
        }

        [Function("CreateOrderFunction")]
        public async Task<HttpResponseData> Run(
            [HttpTrigger(AuthorizationLevel.Function, "get", "post")] HttpRequestData req,
            FunctionContext context)
        {
            var response = req.CreateResponse(System.Net.HttpStatusCode.OK);

            try
            {
                _logger.LogInformation("CreateOrderFunction triggered (isolated worker).");

                // Read request body (optional)
                string requestBody;
                using (var reader = new StreamReader(req.Body))
                {
                    requestBody = await reader.ReadToEndAsync();
                }

                object order = string.IsNullOrWhiteSpace(requestBody)
                    ? new { orderId = 1, product = "DemoProduct" }
                    : JsonSerializer.Deserialize<object>(requestBody);

                // Configuration
                string serviceBusConnection = _configuration["ServiceBusConnection"] ?? Environment.GetEnvironmentVariable("ServiceBusConnection");
                if (string.IsNullOrWhiteSpace(serviceBusConnection))
                {
                    _logger.LogError("ServiceBusConnection is not configured.");
                    response = req.CreateResponse(System.Net.HttpStatusCode.InternalServerError);
                    await response.WriteStringAsync(JsonSerializer.Serialize(new { error = "ServiceBusConnection not configured" }));
                    response.Headers.Add("Content-Type", "application/json");
                    return response;
                }

                string queueName = _configuration["OrderQueueName"] ?? "order-created-queue";

                // Caching keys
                string clientCacheKey = $"ServiceBusClient::{serviceBusConnection.GetHashCode()}";
                string senderCacheKey = $"ServiceBusSender::{queueName}";

                // Try get or create ServiceBusClient
                if (!_cache.TryGetValue<ServiceBusClient>(clientCacheKey, out var client))
                {
                    client = new ServiceBusClient(serviceBusConnection);
                    var clientCacheOptions = new MemoryCacheEntryOptions
                    {
                        SlidingExpiration = TimeSpan.FromHours(1)
                    };
                    _cache.Set(clientCacheKey, client, clientCacheOptions);
                    _logger.LogInformation("Created and cached new ServiceBusClient.");
                }

                // Try get or create ServiceBusSender
                if (!_cache.TryGetValue<ServiceBusSender>(senderCacheKey, out var sender))
                {
                    sender = client.CreateSender(queueName);
                    var senderCacheOptions = new MemoryCacheEntryOptions
                    {
                        SlidingExpiration = TimeSpan.FromHours(1)
                    };
                    _cache.Set(senderCacheKey, sender, senderCacheOptions);
                    _logger.LogInformation("Created and cached new ServiceBusSender for queue '{queue}'.", queueName);
                }

                string messageBody = JsonSerializer.Serialize(order);
                var message = new ServiceBusMessage(Encoding.UTF8.GetBytes(messageBody))
                {
                    ContentType = "application/json"
                };

                await sender.SendMessageAsync(message);

                _logger.LogInformation("OrderCreated event published to Service Bus queue '{queue}'.", queueName);

                var result = new
                {
                    status = "Order created",
                    eventPublished = true,
                    payload = order
                };

                response.Headers.Add("Content-Type", "application/json");
                await response.WriteStringAsync(JsonSerializer.Serialize(result));
                return response;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to create order or publish event.");
                response = req.CreateResponse(System.Net.HttpStatusCode.InternalServerError);
                response.Headers.Add("Content-Type", "application/json");
                await response.WriteStringAsync(JsonSerializer.Serialize(new { error = "internal_server_error", details = ex.Message }));
                return response;
            }
        }
    }
}
