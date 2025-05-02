using Business.abstracts;
using Business.concreate.Json;
using Confluent.Kafka;
using DataAccess.Dto.BaseLog;
using Microsoft.Extensions.Configuration;
using Newtonsoft.Json;

namespace Business.concreate
{
    //public class ProducerService : IProducerService
    //{
    //    private readonly IConfiguration _configuration;
    //    private readonly IProducer<Null, BaseLogDTO> _producer;

    //    public ProducerService(IConfiguration configuration)
    //    {
    //        try
    //        {
    //            _configuration = configuration;
    //            var producerconfig = new ProducerConfig
    //            {
    //                BootstrapServers = _configuration["Kafka:BootstrapServers"],
    //                Acks = Acks.Leader,//none yapılmıştı
    //                MessageTimeoutMs = 5000,   // Mesajın Kafka tarafından işlenme süresi (300 Msaniye)
    //                RequestTimeoutMs = 1000,   // Kafka'ya istek zaman aşımı (300 Msaniye)
    //                SocketTimeoutMs = 1000,    // Ağ (TCP) zaman aşımı (300 Msaniye)
    //                RetryBackoffMs = 500,     // Hata sonrası yeniden deneme süresi (500 Msaniye)
    //                EnableIdempotence = false,  // Mesajların çift gönderilmesini önler (Güvenli aktarım)
    //                EnableDeliveryReports = true,  // Teslimat raporlarını al
    //                DeliveryReportFields = "status", // Yalnızca durum bilgisini al
    //                LingerMs = 100,
    //                BatchSize = 1024 * 1024*10,
    //                CompressionType = CompressionType.Snappy

    //            };

    //            _producer = new ProducerBuilder<Null, BaseLogDTO>(producerconfig).SetValueSerializer(new KafkaMessageSerializer()).Build();
    //        }
    //        catch (Exception ex)
    //        {
    //            Console.WriteLine(ex.ToString());
    //            Console.WriteLine("bir hata olustu");
    //        }
    //    }

    //    public async Task<bool> ProduceAsync(string topic, BaseLogDTO baseLogDTO)
    //    {
    //        try
    //        {
    //            var kafkaMessage = new Message<Null, BaseLogDTO>
    //            {
    //                Value = baseLogDTO
    //            };

    //            var deliveryReport = await _producer.ProduceAsync(topic, kafkaMessage);

    //            // Mesaj başarılı bir şekilde gönderildi mi kontrol et
    //            if (deliveryReport.Status == PersistenceStatus.Persisted)
    //            {
    //                return true;
    //            }
    //            return false;
    //        }
    //        catch (Exception ex)
    //        {
    //            // Hata durumunda false döner
    //            Console.WriteLine($"Kafka'ya gönderim hatası: {ex.Message}");
    //            return false;
    //        }
    //    }
    //}



    public class ProducerService : IProducerService
    {
        private readonly IConfiguration _configuration;
        private readonly IProducer<Null, BaseLogDTO> _producer;

        public ProducerService(IConfiguration configuration)
        {
            try
            {
                _configuration = configuration;
                var producerConfig = new ProducerConfig
                {
                    BootstrapServers = _configuration["Kafka:BootstrapServers"],
                    Acks = Acks.Leader,
                    MessageTimeoutMs = 5000,
                    RequestTimeoutMs = 1000,
                    SocketTimeoutMs = 1000,
                    RetryBackoffMs = 500,
                    EnableIdempotence = false,
                    EnableDeliveryReports = true,
                    DeliveryReportFields = "status",
                    LingerMs = 5,

                    CompressionType = CompressionType.Snappy
                };

                _producer = new ProducerBuilder<Null, BaseLogDTO>(producerConfig)
                    .SetValueSerializer(new KafkaMessageSerializer())
                    .Build();
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Producer başlatma hatası: {ex.Message}");
            }
        }

        // Toplu gönderim için ProduceBatchAsync metodu
        //public async Task<bool> ProduceBatchAsync(string topic, List<BaseLogDTO> logs)
        //{
        //    try
        //    {
        //        // Kafka'ya toplu mesaj gönderimi
        //        var messages = logs.Select(log => new Message<Null, BaseLogDTO> { Value = log }).ToList();

        //        // Mesajları göndermek için görevler listesi
        //        var deliveryReports = new List<Task<DeliveryResult<Null, BaseLogDTO>>>();

        //        foreach (var message in messages)
        //        {
        //            var task = _producer.ProduceAsync(topic, message);
        //            deliveryReports.Add(task);
        //        }

        //        // Bütün teslim raporlarını bekle
        //        await Task.WhenAll(deliveryReports);

        //        // Tüm mesajların başarıyla gönderilip gönderilmediğini kontrol et
        //        var allMessagesPersisted = deliveryReports.All(report => report.Result.Status == PersistenceStatus.Persisted);

        //        return allMessagesPersisted;
        //    }
        //    catch (Exception ex)
        //    {
        //        Console.WriteLine($"Kafka'ya toplu gönderim hatası: {ex.Message}");
        //        return false;
        //    }
        //}

        public async Task<List<BaseLogDTO>> ProduceBatchAsync(string topic, List<BaseLogDTO> logs)
        {
            var failedLogs = new List<BaseLogDTO>();

            try
            {
                var messages = logs.Select(log => new Message<Null, BaseLogDTO> { Value = log }).ToList();
                var deliveryReports = new List<Task<DeliveryResult<Null, BaseLogDTO>>>();

                foreach (var message in messages)
                {
                    deliveryReports.Add(_producer.ProduceAsync(topic, message));
                }

                var results = await Task.WhenAll(deliveryReports);

                for (int i = 0; i < results.Length; i++)
                {
                    if (results[i].Status != PersistenceStatus.Persisted)
                    {
                        failedLogs.Add(logs[i]);
                        // Console.WriteLine($"❌ Mesaj gönderilemedi: {JsonConvert.SerializeObject(logs[i])}");
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Kafka toplu gönderim hatası: {ex.Message}");
                // Tüm batch başarısız olmuş sayılır
                return logs;
            }

            return failedLogs;
        }
    }
}