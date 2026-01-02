using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

namespace Company.Function
{
    public class OrderNotificationFunction
    {
        private readonly ILogger _logger;

        public OrderNotificationFunction(ILoggerFactory loggerFactory)
        {
            _logger = loggerFactory.CreateLogger<OrderNotificationFunction>();
        }

        [Function("OrderNotificationFunction")]
        public void Run(
            [ServiceBusTrigger("order-created-queue", Connection = "ServiceBusConnection")] string message)
        {
            _logger.LogInformation("Order event received: {message}", message);
        }
    }
}
