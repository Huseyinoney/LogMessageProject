
namespace WebAPI.APIBackgroundService
{
    using Business.abstracts;
    using DataAccess.Dto;
    using Microsoft.Extensions.Hosting;
    using Microsoft.Extensions.Logging;
    using System.Diagnostics;

    public class HealthCheckBackgroundService : BackgroundService
    {
        private readonly IHealthStateService _healthState;
        private readonly IKafkaMetadataService _kafka;
        private readonly IElasticHealthService _elastic;
        private readonly IKibanaHealthService _kibana;
        private readonly ILogstashHealthService _logstash;
        private readonly ILogger<HealthCheckBackgroundService> _logger;

        private readonly TimeSpan _interval = TimeSpan.FromSeconds(10);

        public HealthCheckBackgroundService(
            IHealthStateService healthState,
            IKafkaMetadataService kafka,
            IElasticHealthService elastic,
            IKibanaHealthService kibana,
            ILogstashHealthService logstash,
            ILogger<HealthCheckBackgroundService> logger)
        {
            _healthState = healthState;
            _kafka = kafka;
            _elastic = elastic;
            _kibana = kibana;
            _logstash = logstash;
            _logger = logger;
        }

        protected override async Task ExecuteAsync(
            CancellationToken stoppingToken)
        {
            _logger.LogInformation("Health check background service started.");

            using var timer = new PeriodicTimer(_interval);

            try
            {
                do
                {
                    var stopwatch = Stopwatch.StartNew();

                    try
                    {
                        // Senkron Kafka kontrolü
                        var kafka = _kafka.IsKafkaAlive();

                        // Asenkron servis kontrolleri
                        var elasticTask = _elastic.IsElasticAlive();
                        var kibanaTask = _kibana.IsKibanaAlive();
                        var logstashTask = _logstash.IsLogstashAlive();

                        await Task.WhenAll(
                            elasticTask,
                            kibanaTask,
                            logstashTask);

                        var result = new HealthCheckResult
                        {
                            Kafka = kafka,
                            Elasticsearch = await elasticTask,
                            Kibana = await kibanaTask,
                            Logstash = await logstashTask,
                            Timestamp = DateTime.UtcNow
                        };

                        _healthState.Update(result);

                        stopwatch.Stop();

                        _logger.LogInformation(
                            "Health check completed in {Duration} ms. Status: {Status}",
                            stopwatch.ElapsedMilliseconds,
                            result.Status);
                    }
                    catch (OperationCanceledException)
                        when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Health check background service error.");
                    }
                }
                while (await timer.WaitForNextTickAsync(stoppingToken));
            }
            catch (OperationCanceledException)
                when (stoppingToken.IsCancellationRequested)
            {
                // Normal shutdown
            }

            _logger.LogInformation("Health check background service stopped.");
        }
    }
}
