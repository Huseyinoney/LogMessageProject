//using Business.abstracts;
//using Business.concreate.Json;
//using Confluent.Kafka;
//using DataAccess.Dto.BaseLog;
//using Microsoft.Extensions.Configuration;
//using Newtonsoft.Json;

//namespace Business.concreate
//{
//    public class ProducerService : IProducerService
//    {
//        private readonly IConfiguration _configuration;
//        private readonly IProducer<Null, BaseLogDTO> _producer;

//        public ProducerService(IConfiguration configuration)
//        {
//            try
//            {
//                _configuration = configuration;
//                var producerConfig = new ProducerConfig
//                {
//                    BootstrapServers = _configuration["Kafka:BootstrapServers"],
//                    Acks = Acks.All,
//                    MessageTimeoutMs = 5000,
//                    RequestTimeoutMs = 1000,
//                    SocketTimeoutMs = 1000,
//                    RetryBackoffMs = 500,
//                    EnableIdempotence = true,
//                    EnableDeliveryReports = true,
//                    DeliveryReportFields = "status",
//                    LingerMs = 5,

//                    CompressionType = CompressionType.Snappy
//                };

//                _producer = new ProducerBuilder<Null, BaseLogDTO>(producerConfig)
//                    .SetValueSerializer(new KafkaMessageSerializer())
//                    .Build();
//            }
//            catch (Exception ex)
//            {
//                Console.WriteLine($"Producer başlatma hatası: {ex.Message}");
//            }
//        }



//        public async Task<List<BaseLogDTO>> ProduceBatchAsync(string topic, List<BaseLogDTO> logs)
//        {
//            var failedLogs = new List<BaseLogDTO>();

//            try
//            {
//                var messages = logs.Select(log => new Message<Null, BaseLogDTO> { Value = log }).ToList();
//                var deliveryReports = new List<Task<DeliveryResult<Null, BaseLogDTO>>>();

//                foreach (var message in messages)
//                {
//                    deliveryReports.Add(_producer.ProduceAsync(topic, message));
//                }

//                var results = await Task.WhenAll(deliveryReports);

//                for (int i = 0; i < results.Length; i++)
//                {
//                    if (results[i].Status != PersistenceStatus.Persisted)
//                    {
//                        failedLogs.Add(logs[i]);
//                        // Console.WriteLine($"❌ Mesaj gönderilemedi: {JsonConvert.SerializeObject(logs[i])}");
//                    }
//                }
//            }
//            catch (Exception ex)
//            {
//                Console.WriteLine($"Kafka toplu gönderim hatası: {ex.Message}");
//                // Tüm batch başarısız olmuş sayılır
//                return logs;
//            }

//            return failedLogs;
//        }
//    }
//}



//test

using Business.abstracts;
using Confluent.Kafka;
using DataAccess.Dto.BaseLog;

namespace Business.concreate
{
    public class ProducerService : IProducerService
    {
        private readonly IProducer<Null, BaseLogDTO> _producer;

        private sealed record ProduceResult(
            BaseLogDTO Log,
            bool Success,
            string? Error);

        public ProducerService(
            IProducer<Null, BaseLogDTO> producer)
        {
            _producer = producer;
        }

        public async Task<List<BaseLogDTO>> ProduceBatchAsync(
            string topic,
            List<BaseLogDTO> logs)
        {
            var failedLogs = new List<BaseLogDTO>();

            if (logs.Count == 0)
                return failedLogs;

            var deliveryTasks =
                new List<Task<ProduceResult>>(logs.Count);

            foreach (var log in logs)
            {
                deliveryTasks.Add(
                    ProduceOneAsync(topic, log));
            }

            // Her mesaj kendi hatasını yakaladığı için
            // tek bir mesajın hatası diğer sonuçları kaybettirmez.
            var results = await Task.WhenAll(deliveryTasks);

            foreach (var result in results)
            {
                if (!result.Success)
                {
                    failedLogs.Add(result.Log);
                }
            }

            if (failedLogs.Count > 0)
            {
                Console.WriteLine(
                    $"Kafka: {failedLogs.Count}/{logs.Count} mesaj başarısız.");

                var firstError = results
                    .FirstOrDefault(x => !x.Success)?.Error;

                if (firstError != null)
                {
                    Console.WriteLine(
                        $"Kafka ilk hata: {firstError}");
                }
            }

            return failedLogs;
        }

        private async Task<ProduceResult> ProduceOneAsync(
            string topic,
            BaseLogDTO log)
        {
            try
            {
                var result = await _producer.ProduceAsync(
                    topic,
                    new Message<Null, BaseLogDTO>
                    {
                        Value = log
                    });

                bool success =
                    result.Status == PersistenceStatus.Persisted;

                return new ProduceResult(
                    log,
                    success,
                    success ? null : $"Delivery status: {result.Status}");
            }
            catch (Exception ex)
            {
                return new ProduceResult(
                    log,
                    false,
                    ex.Message);
            }
        }
    }
}
